# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import sys
from contextlib import closing
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon.multimodal as pm
from pypaimon.multimodal.lerobot import aggregate
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.tests.lerobot_aggregate_test import LegacyMultiDataset, rows, source
from pypaimon.tests.lerobot_export_test import _export_to_disk

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")


@pytest.mark.parametrize("stop", ["frames", "episodes", "indexes"])
def test_append_only_published_sources(tmp_path, rest_client, stop):
    pytest.importorskip("av")
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    conn = pm.MultimodalConnection(rest_client)
    first, failed, last = [
        source(tmp_path / key, frames=n, value=value, video=True)
        for key, n, value in [("a", 5, 10), ("b", 7, 70), ("c", 9, 150)]
    ]
    conn.load_from_lerobot("robot", first)
    commit_messages = aggregate._commit_messages
    commits = 0

    def interrupt(commit, messages, **kwargs):
        nonlocal commits
        result = commit_messages(commit, messages, **kwargs)
        commits += 1
        if (stop == "frames" and commits == 1) or (stop == "episodes" and commits == 2):
            raise TimeoutError(stop)
        return result

    with patch.object(aggregate, "_commit_messages", interrupt), \
            patch.object(aggregate, "_append_arrow", side_effect=TimeoutError("indexes")), \
            pytest.raises(TimeoutError, match=stop):
        conn.append_to_lerobot("robot", failed)

    def check_training(expected):
        for cls in (pm.PaimonMultiLeRobotDataset, LegacyMultiDataset):
            with closing(cls(conn.get_table("robot_frames"), video_backend="pyav")) as dataset:
                assert len(dataset) == len(expected)
                if cls is LegacyMultiDataset:
                    assert dataset.meta.stats["index"]["count"].item() == len(expected)
                for i, value in enumerate(expected):
                    assert float(dataset[i]["camera"].mean()) * 255 == pytest.approx(value, abs=5)

    assert rows(conn, "robot_frames").num_rows == 12
    check_training(list(range(10, 25, 3)))
    datasets = conn.catalog.get_table(conn._identifier("robot_datasets"))
    before = datasets.latest_snapshot().id
    conn.append_to_lerobot("robot", last, dry_run=True)
    assert datasets.latest_snapshot().id == before
    conn.append_to_lerobot("robot", last)
    assert rows(conn, "robot_frames").num_rows == 21
    check_training(list(range(10, 25, 3)) + list(range(150, 177, 3)))
    ids = sorted(rows(conn, "robot_datasets")["id"].to_pylist())
    assert len(ids) == 2
    assert conn.scan_lerobot_episodes("robot", dataset_id=ids[-1]).to_arrow().num_rows == 2
    path = _export_to_disk(conn, "robot", tmp_path / "out", dataset_id=ids[-1])
    assert json.loads((path / "meta/info.json").read_text())["total_frames"] == 9
    conn.merge_lerobot_datasets("merged", "robot")
    assert rows(conn, "merged_frames").num_rows == 14


@pytest.mark.python_only
@pytest.mark.parametrize("timing", [
    "before_retry", "preflight", "before_fence", "during_fence", "after_fence",
])
def test_delayed_dataset_commit(tmp_path, rest_client, timing):
    conn = pm.MultimodalConnection(rest_client)
    first = source(tmp_path / "a")
    failed = source(tmp_path / "b", frames=7)
    conn.load_from_lerobot("robot", first)
    name = conn._identifier("robot_datasets")
    conn.catalog.alter_table(name, [SchemaChange.set_option("commit.max-retries", "0")])
    catalog_type = type(conn.catalog)
    original = catalog_type.commit_snapshot
    blocked = []

    def hold(catalog, *args):
        if args[0].get_full_name() == name:
            blocked.append((catalog, *args))
            raise TimeoutError("lost request")
        return original(catalog, *args)

    with patch.object(catalog_type, "commit_snapshot", hold), pytest.raises(RuntimeError):
        conn.append_to_lerobot("robot", failed)
    assert blocked
    snapshot = conn.catalog.get_table(name).latest_snapshot()
    assert snapshot.next_row_id == 1
    fence_dataset = aggregate._fence_dataset_commit
    commit_messages = aggregate._commit_messages
    load = aggregate._load_source_plan
    replayed = []

    def replay(stage):
        if stage == timing:
            replayed.append(original(*blocked[0]))

    def preflight(*args, **kwargs):
        replay("preflight")
        return load(*args, **kwargs)

    def fence(*args):
        replay("before_fence")
        return fence_dataset(*args)

    def commit_with_replay(commit, messages, **kwargs):
        if not messages:
            replay("during_fence")
        result = commit_messages(commit, messages, **kwargs)
        if not messages:
            replay("after_fence")
        return result

    replay("before_retry")
    with patch.object(aggregate, "_load_source_plan", preflight), \
            patch.object(aggregate, "_fence_dataset_commit", fence), \
            patch.object(aggregate, "_commit_messages", commit_with_replay):
        if timing == "after_fence":
            conn.append_to_lerobot("robot", failed, expected_datasets_snapshot_uuid=snapshot.uuid)
        elif timing == "before_retry":
            with pytest.raises(RuntimeError, match="Check Dataset IDs"):
                conn.load_from_lerobot("robot", failed, append=True, expected_datasets_snapshot_uuid=snapshot.uuid)
        else:
            with pytest.raises(RuntimeError, match="Check Dataset IDs"):
                conn.append_to_lerobot("robot", failed)
    assert replayed == [timing != "after_fence"]
    if timing in ("before_retry", "preflight", "before_fence"):
        assert conn.catalog.get_table(name).latest_snapshot().id == snapshot.id + 1
    published = rows(conn, "robot_datasets")
    assert published.num_rows == 2
    frames = rows(conn, "robot_frames")
    assert frames.num_rows == (19 if timing == "after_fence" else 12)
    assert sum(json.loads(info)["total_frames"] for info in published["info"].to_pylist()) == 12
    ids = set(published["id"].to_pylist())
    assert sum(key in ids for key in frames["dataset_id"].to_pylist()) == 12


def test_lost_dataset_response_keeps_published_source(tmp_path, rest_client):
    conn = pm.MultimodalConnection(rest_client)
    first, second, third = [source(tmp_path / key) for key in "abc"]
    conn.load_from_lerobot("robot", first)
    append = aggregate._append_arrow

    def lose_response(*args, **kwargs):
        append(*args, **kwargs)
        raise TimeoutError("lost response")

    with patch.object(aggregate, "_append_arrow", lose_response), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", second)
    published = set(rows(conn, "robot_datasets")["id"].to_pylist())
    assert len(published) == 2
    conn.append_to_lerobot("robot", third)
    assert published < set(rows(conn, "robot_datasets")["id"].to_pylist())
    assert rows(conn, "robot_frames").num_rows == 15


def test_append_snapshot_precondition(tmp_path, rest_client):
    conn = pm.MultimodalConnection(rest_client)
    first, second = [source(tmp_path / key) for key in "ab"]
    with pytest.raises(ValueError, match="requires append=True"):
        conn.load_from_lerobot("robot", first, expected_datasets_snapshot_uuid="unexpected")
    conn.load_from_lerobot("robot", first)
    with pytest.raises(ValueError, match="non-empty string"):
        conn.append_to_lerobot("robot", second, expected_datasets_snapshot_uuid="")
    snapshot = conn.catalog.get_table(conn._identifier("robot_datasets")).latest_snapshot()
    conn.append_to_lerobot("robot", second, expected_datasets_snapshot_uuid=snapshot.uuid)
    with pytest.raises(RuntimeError, match="Check Dataset IDs"):
        conn.append_to_lerobot("robot", second, expected_datasets_snapshot_uuid=snapshot.uuid)
    assert rows(conn, "robot_datasets").num_rows == 2


@pytest.mark.parametrize("combined", [False, True])
def test_unpublished_episodes_in_shared_file(tmp_path, combined):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    roots = [tmp_path / key for key in "abc"]
    uris = [source(root, frames=n) for root, n in zip(roots, [5, 7, 9])]
    ids = [aggregate._next_dataset_uuid() for _ in roots]
    ids.sort()
    with patch.object(aggregate, "_next_dataset_uuid", side_effect=ids[::2]):
        conn.load_from_lerobot("robot", uris[::2])

    # Store published and unpublished Episodes together using the legacy flat stats layout.
    parts = []
    for root, identifier in zip(roots, ids):
        data = pq.read_table(root / "meta/episodes/chunk-000/file-000.parquet")
        parts.append(data.append_column("dataset_id", pa.array([identifier] * data.num_rows)))
    conn.create_table("flat_episodes", data=pa.concat_tables(parts), options={
        "row-tracking.enabled": "true", "data-evolution.enabled": "true", "bucket": "-1"})
    table = conn.get_table("robot_frames").copy({"pypaimon.lerobot.episodes-table": "default.flat_episodes"})
    builder = type(conn.get_table("flat_episodes").raw_table.new_read_builder())
    cls = LegacyMultiDataset if combined else pm.PaimonMultiLeRobotDataset
    # Simulate a scan that cannot prune any rows in this file.
    with patch.object(builder, "with_filter", lambda self, predicate: self), closing(cls(table)) as dataset:
        assert len(dataset) == 14
        if combined:
            assert dataset.meta.stats["index"]["count"].item() == 14
