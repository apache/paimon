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
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import json
import sys
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon.multimodal as pm
from pypaimon.multimodal.lerobot import aggregate
from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.multimodal.lerobot.metadata import _append_arrow, _managed_table_options
from pypaimon.multimodal.table import _target_schema
from pypaimon.tests.lerobot_aggregate_test import assert_dataset_uuids, rows, source
from pypaimon.tests.lerobot_aggregate_test import ray_cluster  # noqa: F401


pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot requires Python 3.10+")


def precreated(tmp_path, video=False, empty_snapshots=False, timestamp_type=None, video_storage=True):
    uri = source(tmp_path / "source", video=video)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("reference", uri)
    for component in ("frames", "episodes", "datasets"):
        reference = conn.get_table("reference_" + component).raw_table
        schema = _target_schema(reference)
        options = {"bucket": "-1", "row-tracking.enabled": "true", "data-evolution.enabled": "true"}
        if component == "frames":
            options.update(_managed_table_options(conn._identifier("empty")))
            if video and video_storage:
                options["video-frame-field"] = "camera"
            if timestamp_type is not None:
                index = schema.get_field_index("timestamp")
                schema = schema.set(index, schema.field(index).with_type(timestamp_type))
        table = conn.create_table("empty_" + component, schema=schema, options=options)
        if empty_snapshots:
            _append_arrow(table.raw_table, pa.Table.from_batches([], schema=schema), allow_empty=True)
    return conn, uri


@pytest.mark.parametrize("video", [False, True])
@pytest.mark.parametrize("parallelism", [1, 2])
@pytest.mark.parametrize("empty_snapshots", [False, True])
def test_first_import_and_later_append(tmp_path, video, parallelism, empty_snapshots, request):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    if parallelism != 1:
        request.getfixturevalue("ray_cluster")
    conn, uri = precreated(tmp_path, video, empty_snapshots)
    original = {component: conn.get_table("empty_" + component).raw_table
                for component in ("frames", "episodes", "datasets")}
    conn.load_from_lerobot("empty", uri, append=True, schema_evolution=False,
                           parallelism=parallelism, tag_name="first")
    first = rows(conn, "empty_datasets").to_pylist()[0]
    assert json.loads(first["stats"]) == json.loads((Path(uri[7:]) / "meta/stats.json").read_text())
    other = source(tmp_path / "other", tasks=("place", "stack"), video=video, value=20)
    conn.load_from_lerobot("empty", other, append=True, schema_evolution=False, parallelism=parallelism)
    assert rows(conn, "empty_frames").num_rows == 10
    assert rows(conn, "empty_episodes").num_rows == 4
    datasets = assert_dataset_uuids(conn, "empty", 2).to_pylist()
    assert datasets[0] == first
    for component, before in original.items():
        after = conn.get_table("empty_" + component).raw_table
        assert after.table_path == before.table_path
        assert after.table_schema == before.table_schema
    for tag, count in (("first", 5), (None, 10)):
        reader = pm.PaimonLeRobotDataset(conn.get_table("empty_frames"), tag_name=tag, video_backend="pyav")
        try:
            assert len(reader) == count
            assert [int(reader[index]["index"]) for index in range(count)] == list(range(count))
            if video:
                assert tuple(reader[0]["camera"].shape) == (3, 16, 16)
        finally:
            reader.close()


def test_append_method_accepts_empty_group(tmp_path):
    conn, uri = precreated(tmp_path)
    conn.append_to_lerobot("empty", uri, schema_evolution=False)
    assert rows(conn, "empty_frames").num_rows == 5
    assert_dataset_uuids(conn, "empty", 1)


def test_module_load_accepts_empty_group(tmp_path):
    from pypaimon.multimodal.lerobot import load_from_lerobot

    conn, uri = precreated(tmp_path)
    load_from_lerobot(conn, "empty", uri, append=True, schema_evolution=False)
    assert rows(conn, "empty_frames").num_rows == 5
    assert_dataset_uuids(conn, "empty", 1)


def test_source_validation_failure_keeps_group_empty(tmp_path):
    conn, uri = precreated(tmp_path)
    path = Path(uri[7:]) / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("index"), "index", pa.array([9, 1, 2, 3, 4]))
    pq.write_table(data, path)
    with pytest.raises(ValueError, match="index"):
        conn.load_from_lerobot("empty", uri, append=True)
    for component in ("frames", "episodes", "datasets"):
        assert conn.get_table("empty_" + component).raw_table.snapshot_manager().get_latest_snapshot() is None


@pytest.mark.parametrize("empty_snapshots", [False, True])
def test_missing_video_storage_option_is_rejected_before_writing(tmp_path, empty_snapshots):
    conn, uri = precreated(tmp_path, video=True, video_storage=False, empty_snapshots=empty_snapshots)
    before = {name: conn.get_table("empty_" + name).raw_table.snapshot_manager().get_latest_snapshot()
              for name in ("frames", "episodes", "datasets")}
    with pytest.raises(ValueError, match="video-frame-field"):
        conn.load_from_lerobot("empty", uri, append=True, schema_evolution=False)
    for name, snapshot in before.items():
        table = conn.get_table("empty_" + name).raw_table
        current = table.snapshot_manager().get_latest_snapshot()
        assert (current.id if current else None) == (snapshot.id if snapshot else None)
        assert table.table_schema.id == 0
        assert rows(conn, "empty_" + name).num_rows == 0


@pytest.mark.parametrize("failure", ["episodes", "datasets"])
@pytest.mark.parametrize("manual", [False, True])
@pytest.mark.parametrize("parallelism", [1, 2])
def test_first_import_commit_failure_can_be_recovered_and_retried(tmp_path, failure, manual, parallelism, request):
    if parallelism > 1:
        request.getfixturevalue("ray_cluster")
    conn, uri = precreated(tmp_path, video=True)
    commit_messages, append_arrow = aggregate._commit_messages, aggregate._append_arrow
    calls = 0

    def fail_episodes(commit, messages):
        nonlocal calls
        calls += 1
        if failure == "episodes" and calls == 2:
            raise RuntimeError("injected initial commit failure")
        return commit_messages(commit, messages)

    def fail_datasets(table, data, **kwargs):
        if failure == "datasets" and table.identifier.get_full_name() == conn._identifier("empty_datasets"):
            raise RuntimeError("injected initial commit failure")
        return append_arrow(table, data, **kwargs)

    recovery = patch.object(aggregate, "_recover_incomplete_append", return_value=[]) if manual else nullcontext()
    with patch.object(aggregate, "_commit_messages", fail_episodes), \
            patch.object(aggregate, "_append_arrow", fail_datasets), recovery:
        with pytest.raises(RuntimeError, match="injected initial commit failure"):
            conn.load_from_lerobot("empty", uri, append=True, parallelism=parallelism)
    if manual:
        assert rows(conn, "empty_frames").num_rows == 5
        assert "frames" in conn.recover_lerobot_append("empty")
    for name in ("frames", "episodes", "datasets"):
        assert rows(conn, "empty_" + name).num_rows == 0
    assert conn.recover_lerobot_append("empty") == []
    conn.load_from_lerobot("empty", uri, append=True, parallelism=parallelism)
    assert rows(conn, "empty_frames").num_rows == 5
    assert rows(conn, "empty_episodes").num_rows == 2
    assert_dataset_uuids(conn, "empty", 1)
    reader = pm.PaimonLeRobotDataset(conn.get_table("empty_frames"), video_backend="pyav")
    try:
        assert tuple(reader[0]["camera"].shape) == (3, 16, 16)
    finally:
        reader.close()


def test_lost_dataset_commit_response_preserves_published_first_import(tmp_path):
    conn, uri = precreated(tmp_path)
    original = aggregate._append_arrow

    def lose_response(table, data, **kwargs):
        result = original(table, data, **kwargs)
        if table.identifier.get_full_name() == conn._identifier("empty_datasets"):
            raise OSError("injected lost Dataset response")
        return result

    with patch.object(aggregate, "_append_arrow", lose_response):
        with pytest.raises(OSError, match="injected lost Dataset response"):
            conn.load_from_lerobot("empty", uri, append=True)
    assert conn.recover_lerobot_append("empty") == []
    assert rows(conn, "empty_frames").num_rows == 5
    assert rows(conn, "empty_episodes").num_rows == 2
    assert_dataset_uuids(conn, "empty", 1)


@pytest.mark.parametrize("component", ["frames", "episodes"])
def test_nonempty_components_without_datasets_are_rejected(tmp_path, component):
    conn, uri = precreated(tmp_path)
    conn.get_table("empty_" + component).add(rows(conn, "reference_" + component).slice(0, 1))
    before = {name: rows(conn, "empty_" + name) for name in ("frames", "episodes", "datasets")}
    with pytest.raises(ValueError, match="incomplete " + component):
        conn.load_from_lerobot("empty", uri, append=True)
    for name, original in before.items():
        assert rows(conn, "empty_" + name).equals(original)


def test_incompatible_schema_is_rejected_before_writing(tmp_path):
    conn, uri = precreated(tmp_path, timestamp_type=pa.float64())
    with pytest.raises(ValueError, match="cannot be converted"):
        conn.load_from_lerobot("empty", uri, append=True, schema_evolution=False)
    for component in ("frames", "episodes", "datasets"):
        table = conn.get_table("empty_" + component).raw_table
        assert table.table_schema.id == 0
        assert table.snapshot_manager().get_latest_snapshot() is None


@pytest.mark.parametrize("missing", ["episodes", "datasets"])
def test_missing_companions_are_rejected(tmp_path, missing):
    conn, uri = precreated(tmp_path)
    conn.drop_table("empty_" + missing)
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(TableNotExistException):
        conn.load_from_lerobot("empty", uri, append=True)
    assert set(conn.catalog.list_tables("default")) == before


def test_empty_group_requires_explicit_append(tmp_path):
    conn, uri = precreated(tmp_path)
    with pytest.raises(ValueError, match="already exists"):
        conn.load_from_lerobot("empty", uri)
    assert rows(conn, "empty_datasets").num_rows == 0
