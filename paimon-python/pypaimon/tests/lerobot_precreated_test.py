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

import io
import json
import sys
from contextlib import closing, nullcontext
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon.multimodal as pm
from pypaimon import Schema as PaimonSchema
from pypaimon.multimodal.lerobot import aggregate
from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.multimodal.lerobot.dataset import _LegacyPaimonMultiLeRobotDataset
from pypaimon.multimodal.lerobot.metadata import (
    _COMPANION_OPTION_KEYS, _append_arrow, _managed_table_options,
)
from pypaimon.multimodal.table import _target_schema
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.table.row.blob import Blob
from pypaimon.tests.catalog_errors import raises_catalog_error
from pypaimon.tests.lerobot_aggregate_test import assert_dataset_uuids, rows, source
from pypaimon.tests.lerobot_aggregate_test import ray_cluster  # noqa: F401


pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot requires Python 3.10+")


def precreated(tmp_path, video=False, empty_snapshots=False, timestamp_type=None, video_storage=True,
               connection=None):
    uri = source(tmp_path / "source", video=video)
    conn = connection or pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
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
    table = conn.get_table("empty_frames")
    with closing(pm.PaimonLeRobotDataset(table, tag_name="first", video_backend="pyav")) as reader:
        assert len(reader) == 5
        assert [int(reader[i]["index"]) for i in range(5)] == list(range(5))
        if video:
            assert tuple(reader[0]["camera"].shape) == (3, 16, 16)
    with closing(pm.PaimonMultiLeRobotDataset(table, video_backend="pyav")) as reader:
        assert len(reader) == 10
        samples = [reader[i] for i in range(10)]
        indices = [int(sample["index"]) for sample in samples]
        if isinstance(reader, _LegacyPaimonMultiLeRobotDataset):
            assert indices == list(range(10))
        else:
            assert indices == list(range(5)) * 2
            assert [int(sample["dataset_index"]) for sample in samples] == [0] * 5 + [1] * 5
        if video:
            assert tuple(samples[5]["camera"].shape) == (3, 16, 16)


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


@pytest.mark.parametrize("empty_snapshots", [False, True])
def test_dry_run_preserves_empty_group(tmp_path, empty_snapshots):
    conn, uri = precreated(tmp_path, empty_snapshots=empty_snapshots)
    names = ["empty_" + component for component in ("frames", "episodes", "datasets")]
    before = [(conn.get_table(name).raw_table.table_schema,
               conn.get_table(name).raw_table.snapshot_manager().get_latest_snapshot()) for name in names]
    preview = conn.load_from_lerobot("empty", uri, append=True, schema_evolution=False,
                                     parallelism="auto", dry_run=True)
    assert preview["operation"] == "append"
    assert preview["total_frames"] == 5
    assert all(not table["changes"] for table in preview["tables"].values())
    for name, (schema, snapshot) in zip(names, before):
        table = conn.get_table(name).raw_table
        current = table.snapshot_manager().get_latest_snapshot()
        assert table.table_schema == schema
        assert (current.id if current else None) == (snapshot.id if snapshot else None)
        assert rows(conn, name).num_rows == 0


@pytest.mark.parametrize("empty_snapshots", [False, True])
def test_empty_dataset_metadata_adds_missing_nullable_columns(tmp_path, empty_snapshots):
    conn, uri = precreated(tmp_path, empty_snapshots=empty_snapshots)
    table = conn.get_table("empty_datasets").raw_table
    optional = [field.name for field in _target_schema(table) if field.nullable]
    conn.catalog.alter_table(table.identifier, [SchemaChange.drop_column(name) for name in optional])
    table = conn.get_table("empty_datasets").raw_table
    schema = table.table_schema
    snapshot = table.snapshot_manager().get_latest_snapshot()
    with pytest.raises(ValueError, match="schema_evolution disabled"):
        conn.load_from_lerobot("empty", uri, append=True, schema_evolution=False)
    preview = conn.load_from_lerobot("empty", uri, append=True, dry_run=True)
    assert len(preview["tables"]["datasets"]["changes"]) == len(optional)
    table = conn.get_table("empty_datasets").raw_table
    assert table.table_schema == schema
    current = table.snapshot_manager().get_latest_snapshot()
    assert (current.id if current else None) == (snapshot.id if snapshot else None)
    conn.load_from_lerobot("empty", uri, append=True)
    assert set(_target_schema(conn.get_table("empty_datasets").raw_table).names) == \
        set(aggregate._DATASETS_SCHEMA.names)
    assert rows(conn, "empty_frames").num_rows == 5
    assert_dataset_uuids(conn, "empty", 1)


@pytest.mark.parametrize("empty_snapshots", [False, True])
def test_empty_dataset_metadata_requires_id_column(tmp_path, empty_snapshots):
    conn, uri = precreated(tmp_path, empty_snapshots=empty_snapshots)
    conn.catalog.alter_table("default.empty_datasets", [SchemaChange.drop_column("id")])
    before = conn.get_table("empty_datasets").raw_table.table_schema
    with pytest.raises(ValueError, match="missing required fields.*id"):
        conn.load_from_lerobot("empty", uri, append=True)
    assert conn.get_table("empty_datasets").raw_table.table_schema == before
    assert rows(conn, "empty_frames").num_rows == 0


@pytest.mark.parametrize("components", [("episodes",), ("datasets",), ("episodes", "datasets")])
@pytest.mark.parametrize("other_database", [False, True])
@pytest.mark.parametrize("entrypoint", ["load", "append", "recover"])
def test_misdirected_companions_do_not_modify_either_group(tmp_path, components, other_database, entrypoint):
    conn, uri = precreated(tmp_path)
    foreign = "other.empty" if other_database else "victim"
    for component in ("frames", "episodes", "datasets"):
        original = conn.get_table("empty_" + component).raw_table
        options = dict(original.table_schema.options)
        if component == "frames":
            options.update(_managed_table_options(conn._identifier(foreign)))
        conn.create_table(foreign + "_" + component, schema=_target_schema(original), options=options)
    conn.catalog.alter_table("default.empty_frames", [SchemaChange.set_option(
        _COMPANION_OPTION_KEYS[component], conn._identifier(foreign + "_" + component))
        for component in components])
    names = [prefix + "_" + component for prefix in ("empty", foreign)
             for component in ("frames", "episodes", "datasets")]
    before = {name: (conn.get_table(name).raw_table.table_schema, rows(conn, name)) for name in names}
    with pytest.raises(ValueError, match="companion"):
        if entrypoint == "load":
            conn.load_from_lerobot("empty", uri, append=True)
        elif entrypoint == "append":
            conn.append_to_lerobot("empty", uri)
        else:
            aggregate._recover_incomplete_append(conn, "empty")
    for name, (schema, data) in before.items():
        table = conn.get_table(name).raw_table
        assert table.table_schema == schema
        assert table.snapshot_manager().get_latest_snapshot() is None
        assert rows(conn, name).equals(data)
    conn.load_from_lerobot(foreign, uri, append=True, schema_evolution=False)
    assert rows(conn, foreign + "_frames").num_rows == 5
    assert rows(conn, foreign + "_episodes").num_rows == 2
    assert_dataset_uuids(conn, foreign, 1)


def test_equivalent_quoted_companions_are_accepted(tmp_path):
    conn, uri = precreated(tmp_path)
    conn.catalog.alter_table("default.empty_frames", [SchemaChange.set_option(
        key, "`default`.`empty_%s`" % component) for component, key in _COMPANION_OPTION_KEYS.items()])
    conn.load_from_lerobot("default.empty", uri, append=True, schema_evolution=False)
    assert rows(conn, "empty_frames").num_rows == 5
    assert_dataset_uuids(conn, "empty", 1)


@pytest.mark.parametrize("component", ["episodes", "datasets"])
@pytest.mark.parametrize("entrypoint", ["load", "append", "recover"])
def test_initialized_group_accepts_renamed_companions(tmp_path, component, entrypoint):
    conn, uri = precreated(tmp_path)
    renamed = "reference_labels" if component == "episodes" else "reference_sources"
    conn.catalog.rename_table("default.reference_" + component, "default." + renamed)
    conn.catalog.alter_table("default.reference_frames", [SchemaChange.set_option(
        _COMPANION_OPTION_KEYS[component], conn._identifier(renamed))])
    if entrypoint == "load":
        conn.load_from_lerobot("reference", uri, append=True)
    elif entrypoint == "append":
        conn.append_to_lerobot("reference", uri)
    else:
        assert aggregate._recover_incomplete_append(conn, "reference") == []
    assert rows(conn, "reference_frames").num_rows == (5 if entrypoint == "recover" else 10)


@pytest.mark.parametrize("component", ["episodes", "datasets"])
@pytest.mark.parametrize("tracking", [None, "false"])
@pytest.mark.parametrize("entrypoint", ["load", "append", "recover"])
def test_untracked_companion_is_rejected_before_writing(tmp_path, component, tracking, entrypoint):
    conn, uri = precreated(tmp_path)
    name = "default.empty_" + component
    schema = _target_schema(conn.catalog.get_table(name))
    conn.catalog.drop_table(name, False)
    options = {"bucket": "-1"}
    if tracking is not None:
        options["row-tracking.enabled"] = tracking
    conn.catalog.create_table(name, PaimonSchema.from_pyarrow_schema(schema, options=options), False)
    before = {key: conn.catalog.get_table("default.empty_" + key).table_schema
              for key in ("frames", "episodes", "datasets")}
    with pytest.raises(ValueError, match="row-tracking.enabled"):
        if entrypoint == "load":
            conn.load_from_lerobot("empty", uri, append=True)
        elif entrypoint == "append":
            conn.append_to_lerobot("empty", uri)
        else:
            aggregate._recover_incomplete_append(conn, "empty")
    for key, original in before.items():
        table = conn.catalog.get_table("default.empty_" + key)
        assert table.table_schema == original
        assert table.snapshot_manager().get_latest_snapshot() is None


def test_row_tracked_append_only_companions_accept_later_appends(tmp_path):
    from pypaimon.multimodal.lerobot.dataset import _read_arrow

    conn, uri = precreated(tmp_path)
    for component in ("episodes", "datasets"):
        name = "default.empty_" + component
        schema = _target_schema(conn.catalog.get_table(name))
        conn.catalog.drop_table(name, False)
        conn.catalog.create_table(name, PaimonSchema.from_pyarrow_schema(
            schema, options={"bucket": "-1", "row-tracking.enabled": "true"}), False)
    conn.load_from_lerobot("empty", uri, append=True)
    conn.append_to_lerobot("empty", source(tmp_path / "later"))
    assert rows(conn, "empty_frames").num_rows == 10
    for component, count in (("episodes", 4), ("datasets", 2)):
        table = conn.catalog.get_table("default.empty_" + component)
        assert _read_arrow(table).num_rows == count
    assert aggregate._recover_incomplete_append(conn, "empty") == []


def test_frame_row_tracking_is_checked_before_writing(tmp_path):
    conn, uri = precreated(tmp_path)
    get_table = conn.get_table
    table = get_table("empty_frames")
    untracked = table.copy({"row-tracking.enabled": "false"})

    def resolve(name):
        return untracked if conn._identifier(name) == table.identifier else get_table(name)

    with patch.object(conn, "get_table", side_effect=resolve):
        with pytest.raises(ValueError, match="empty_frames.*row-tracking.enabled"):
            conn.load_from_lerobot("empty", uri, append=True)
    for component in ("frames", "episodes", "datasets"):
        assert get_table("empty_" + component).raw_table.snapshot_manager().get_latest_snapshot() is None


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
    with pytest.raises(ValueError, match="incompatible video storage.*camera"):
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

    def fail_episodes(commit, messages, **kwargs):
        nonlocal calls
        calls += 1
        if failure == "episodes" and calls == 2:
            raise RuntimeError("injected initial commit failure")
        return commit_messages(commit, messages, **kwargs)

    def fail_datasets(table, data, **kwargs):
        if failure == "datasets" and data.num_rows \
                and table.identifier.get_full_name() == conn._identifier("empty_datasets"):
            raise RuntimeError("injected initial commit failure")
        return append_arrow(table, data, **kwargs)

    recovery = patch.object(aggregate, "_recover_incomplete_append", return_value=[]) if manual else nullcontext()
    with patch.object(aggregate, "_commit_messages", fail_episodes), \
            patch.object(aggregate, "_append_arrow", fail_datasets), recovery:
        with pytest.raises(RuntimeError, match="injected initial commit failure"):
            conn.load_from_lerobot("empty", uri, append=True, parallelism=parallelism)
    if manual:
        assert rows(conn, "empty_frames").num_rows == 5
        with pytest.raises(ValueError, match="incomplete frames"):
            conn.load_from_lerobot("empty", uri, append=True, dry_run=True)
        assert rows(conn, "empty_frames").num_rows == 5
    else:
        for name in ("frames", "episodes", "datasets"):
            assert rows(conn, "empty_" + name).num_rows == 0
    conn.load_from_lerobot("empty", uri, append=True, parallelism=parallelism)
    assert rows(conn, "empty_frames").num_rows == 5
    assert rows(conn, "empty_episodes").num_rows == 2
    assert_dataset_uuids(conn, "empty", 1)
    descriptor = rows(conn, "empty_frames").sort_by("index")["camera"][0].as_py()
    payload = Blob.from_descriptor_bytes(
        descriptor, file_io=conn.get_table("empty_frames").raw_table.file_io).to_data()
    with pytest.importorskip("av").open(io.BytesIO(payload)) as container:
        frame = next(container.decode(video=0))
        assert (frame.width, frame.height) == (16, 16)


def test_lost_dataset_commit_response_preserves_published_first_import(tmp_path):
    conn, uri = precreated(tmp_path)
    original = aggregate._append_arrow

    def lose_response(table, data, **kwargs):
        result = original(table, data, **kwargs)
        if data.num_rows and table.identifier.get_full_name() == conn._identifier("empty_datasets"):
            raise OSError("injected lost Dataset response")
        return result

    with patch.object(aggregate, "_append_arrow", lose_response):
        with pytest.raises(OSError, match="injected lost Dataset response"):
            conn.load_from_lerobot("empty", uri, append=True)
    assert aggregate._recover_incomplete_append(conn, "empty") == []
    assert rows(conn, "empty_frames").num_rows == 5
    assert rows(conn, "empty_episodes").num_rows == 2
    assert_dataset_uuids(conn, "empty", 1)


@pytest.mark.python_only
@pytest.mark.parametrize("append_only", [False, True])
@pytest.mark.parametrize("outcome", [
    "delayed", "published", "published-retry", "fence-rejected", "fence-lost-response", "rollback-failed",
])
def test_initial_recovery_fences_delayed_dataset_commit(tmp_path, rest_client, append_only, outcome):
    from pypaimon.multimodal.connection import MultimodalConnection
    from pypaimon.multimodal.lerobot.dataset import _read_arrow

    conn, uri = precreated(tmp_path, connection=MultimodalConnection(rest_client))
    if append_only:
        for component in ("episodes", "datasets"):
            name = conn._identifier("empty_" + component)
            schema = _target_schema(conn.catalog.get_table(name))
            conn.catalog.drop_table(name, False)
            conn.catalog.create_table(name, PaimonSchema.from_pyarrow_schema(
                schema, options={"bucket": "-1", "row-tracking.enabled": "true"}), False)
    conn.catalog.alter_table(conn._identifier("empty_datasets"), [
        SchemaChange.set_option("commit.max-retries", "1" if outcome == "published-retry" else "0"),
    ])
    original = type(conn.catalog).commit_snapshot
    table_class = type(conn.catalog.get_table(conn._identifier("empty_episodes")))
    rollback_to = table_class.rollback_to
    pending = []

    def defer_dataset(catalog, *args):
        identifier, _, _, snapshot, _ = args
        if identifier.get_full_name() == conn._identifier("empty_datasets"):
            if snapshot.delta_record_count:
                pending.append((catalog, *args))
                raise TimeoutError("injected Dataset commit timeout")
            if pending:
                if outcome.startswith("published") and snapshot.id == pending[0][4].id:
                    assert original(*pending[0])
                elif outcome == "fence-rejected":
                    raise TimeoutError("injected recovery fence failure")
                elif outcome == "fence-lost-response":
                    assert original(catalog, *args)
                    raise TimeoutError("injected recovery fence response loss")
        return original(catalog, *args)

    def fail_rollback(table, snapshot_id):
        if outcome == "rollback-failed" and table.identifier.get_full_name() == conn._identifier("empty_episodes"):
            raise OSError("injected Episode rollback failure")
        return rollback_to(table, snapshot_id)

    with patch.object(type(conn.catalog), "commit_snapshot", defer_dataset), \
            patch.object(table_class, "rollback_to", fail_rollback):
        with pytest.raises(RuntimeError, match="Commit failed|automatic recovery failed"):
            conn.load_from_lerobot("empty", uri, append=True)
    assert len(pending) == (2 if outcome == "published-retry" else 1)
    actual = tuple(_read_arrow(conn.catalog.get_table(conn._identifier("empty_" + name))).num_rows
                   for name in ("frames", "episodes", "datasets"))
    expected = {"delayed": (0, 0, 0), "published": (5, 2, 1), "published-retry": (5, 2, 1),
                "fence-rejected": (5, 2, 0), "fence-lost-response": (5, 2, 0),
                "rollback-failed": (0, 2, 0)}
    assert actual == expected[outcome]
    aggregate._recover_incomplete_append(conn, "empty")
    # The server must reject a request still carrying the pre-recovery UUID.
    assert all(not original(*request) for request in pending)
    if not outcome.startswith("published"):
        conn.load_from_lerobot("empty", uri, append=True)
    for name, count in (("frames", 5), ("episodes", 2), ("datasets", 1)):
        assert _read_arrow(conn.catalog.get_table(conn._identifier("empty_" + name))).num_rows == count
    assert aggregate._recover_incomplete_append(conn, "empty") == []


@pytest.mark.parametrize("published", [False, True])
def test_dataset_baseline_failure_can_be_retried(tmp_path, published):
    conn, uri = precreated(tmp_path)
    append_arrow = aggregate._append_arrow

    def fail_baseline(table, data, **kwargs):
        if not data.num_rows and table.identifier.get_full_name() == conn._identifier("empty_datasets"):
            if published:
                append_arrow(table, data, **kwargs)
            raise OSError("injected Dataset baseline failure")
        return append_arrow(table, data, **kwargs)

    with patch.object(aggregate, "_append_arrow", fail_baseline):
        with pytest.raises(OSError, match="injected Dataset baseline failure"):
            conn.load_from_lerobot("empty", uri, append=True)
    assert aggregate._recover_incomplete_append(conn, "empty") == []
    for name in ("frames", "episodes", "datasets"):
        assert rows(conn, "empty_" + name).num_rows == 0
    conn.load_from_lerobot("empty", uri, append=True)
    assert rows(conn, "empty_frames").num_rows == 5
    assert rows(conn, "empty_episodes").num_rows == 2
    assert_dataset_uuids(conn, "empty", 1)


@pytest.mark.parametrize("component", ["frames", "episodes"])
def test_first_import_lost_component_response_can_be_recovered(tmp_path, component):
    conn, uri = precreated(tmp_path)
    commit_messages = aggregate._commit_messages

    def lose_response(commit, messages, **kwargs):
        result = commit_messages(commit, messages, **kwargs)
        if commit.table.identifier.get_full_name() == conn._identifier("empty_" + component):
            raise OSError("injected lost component response")
        return result

    with patch.object(aggregate, "_commit_messages", lose_response):
        with pytest.raises(OSError, match="injected lost component response"):
            conn.load_from_lerobot("empty", uri, append=True)
    assert aggregate._recover_incomplete_append(conn, "empty") == []
    for name in ("frames", "episodes", "datasets"):
        assert rows(conn, "empty_" + name).num_rows == 0
    conn.load_from_lerobot("empty", uri, append=True)
    assert rows(conn, "empty_frames").num_rows == 5
    assert_dataset_uuids(conn, "empty", 1)


def test_initial_recovery_rejects_expired_boundary(tmp_path):
    conn, uri = precreated(tmp_path)
    commit_messages = aggregate._commit_messages

    def fail_episodes(commit, messages, **kwargs):
        if commit.table.identifier.get_full_name() == conn._identifier("empty_episodes"):
            raise OSError("injected Episode failure")
        return commit_messages(commit, messages, **kwargs)

    with patch.object(aggregate, "_commit_messages", fail_episodes), \
            patch.object(aggregate, "_recover_incomplete_append", return_value=[]):
        with pytest.raises(OSError, match="injected Episode failure"):
            conn.load_from_lerobot("empty", uri, append=True)
    table = conn.get_table("empty_frames").raw_table
    boundary = json.loads(table.snapshot_manager().get_latest_snapshot().properties[
        aggregate._INITIAL_APPEND_PROPERTY])["snapshots"]["frames"]
    table.file_io.delete(table.snapshot_manager().get_snapshot_path(boundary["id"]))
    before = rows(conn, "empty_frames")
    with pytest.raises(RuntimeError, match="initial import boundary"):
        aggregate._recover_incomplete_append(conn, "empty")
    assert rows(conn, "empty_frames").equals(before)


@pytest.mark.parametrize("component", ["frames", "episodes"])
def test_nonempty_components_without_datasets_are_rejected(tmp_path, component):
    conn, uri = precreated(tmp_path)
    conn.get_table("empty_" + component).add(rows(conn, "reference_" + component).slice(0, 1))
    before = {name: rows(conn, "empty_" + name) for name in ("frames", "episodes", "datasets")}
    with pytest.raises(ValueError, match="incomplete " + component) as error:
        conn.load_from_lerobot("empty", uri, append=True)
    assert "inspect existing data manually" in str(error.value)
    for name, original in before.items():
        assert rows(conn, "empty_" + name).equals(original)


@pytest.mark.parametrize("component", ["frames", "episodes"])
def test_initial_recovery_preserves_independent_writes(tmp_path, component):
    conn, uri = precreated(tmp_path, empty_snapshots=True)
    conn.get_table("empty_" + component).add(rows(conn, "reference_" + component).slice(0, 1))
    before = {name: rows(conn, "empty_" + name) for name in ("frames", "episodes", "datasets")}
    with pytest.raises(ValueError, match="incomplete " + component) as error:
        conn.load_from_lerobot("empty", uri, append=True)
    assert "inspect existing data manually" in str(error.value)
    with pytest.raises(RuntimeError, match="initial import boundary"):
        aggregate._recover_incomplete_append(conn, "empty")
    for name, original in before.items():
        assert rows(conn, "empty_" + name).equals(original)


@pytest.mark.parametrize("empty_snapshots", [False, True])
def test_initial_recovery_preserves_data_after_dataset_truncate(tmp_path, empty_snapshots):
    conn, uri = precreated(tmp_path, empty_snapshots=empty_snapshots)
    conn.load_from_lerobot("empty", uri, append=True)
    datasets = conn.get_table("empty_datasets").raw_table
    with closing(datasets.new_batch_write_builder().new_commit()) as commit:
        commit.truncate_table()
    assert rows(conn, "empty_datasets").num_rows == 0
    names = ["empty_" + name for name in ("frames", "episodes", "datasets")]
    before = {name: rows(conn, name) for name in names}
    snapshots = {name: conn.get_table(name).raw_table.snapshot_manager().get_latest_snapshot().id
                 for name in names}
    with pytest.raises(RuntimeError, match="initial import boundary"):
        aggregate._recover_incomplete_append(conn, "empty")
    for name in names:
        assert rows(conn, name).equals(before[name])
        assert conn.get_table(name).raw_table.snapshot_manager().get_latest_snapshot().id == snapshots[name]


@pytest.mark.parametrize("empty_snapshots", [False, True])
@pytest.mark.parametrize("replacement_snapshot", [False, True])
def test_initial_recovery_preserves_data_after_dataset_recreation(tmp_path, empty_snapshots, replacement_snapshot):
    conn, uri = precreated(tmp_path, empty_snapshots=empty_snapshots)
    conn.load_from_lerobot("empty", uri, append=True)
    datasets = conn.get_table("empty_datasets").raw_table
    schema, options = _target_schema(datasets), dict(datasets.table_schema.options)
    conn.drop_table("empty_datasets")
    replacement = conn.create_table("empty_datasets", schema=schema, options=options).raw_table
    if replacement_snapshot:
        _append_arrow(replacement, pa.Table.from_batches([], schema=schema), allow_empty=True)
    names = ["empty_" + name for name in ("frames", "episodes")]
    before = {name: rows(conn, name) for name in names}
    snapshots = {name: conn.get_table(name).raw_table.snapshot_manager().get_latest_snapshot().id
                 for name in names}
    with pytest.raises(RuntimeError, match="initial import boundary"):
        aggregate._recover_incomplete_append(conn, "empty")
    for name in names:
        assert rows(conn, name).equals(before[name])
        assert conn.get_table(name).raw_table.snapshot_manager().get_latest_snapshot().id == snapshots[name]


@pytest.mark.parametrize("component", ["frames", "episodes", "datasets"])
def test_initial_recovery_validates_all_components_before_rollback(tmp_path, component):
    conn, uri = precreated(tmp_path)
    append_arrow = aggregate._append_arrow

    def fail_datasets(table, data, **kwargs):
        if data.num_rows and table.identifier.get_full_name() == conn._identifier("empty_datasets"):
            raise OSError("injected Dataset failure")
        return append_arrow(table, data, **kwargs)

    with patch.object(aggregate, "_append_arrow", fail_datasets), \
            patch.object(aggregate, "_recover_incomplete_append", return_value=[]):
        with pytest.raises(OSError, match="injected Dataset failure"):
            conn.load_from_lerobot("empty", uri, append=True)
    table = conn.get_table("empty_" + component)
    if component == "datasets":
        _append_arrow(table.raw_table, rows(conn, "reference_datasets").slice(0, 0), allow_empty=True)
    else:
        table.add(rows(conn, "reference_" + component).slice(0, 1))
    before = {name: rows(conn, "empty_" + name) for name in ("frames", "episodes", "datasets")}
    with pytest.raises(ValueError, match="inspect existing data manually"):
        conn.load_from_lerobot("empty", uri, append=True)
    with pytest.raises(RuntimeError, match="initial import boundary"):
        aggregate._recover_incomplete_append(conn, "empty")
    for name, original in before.items():
        assert rows(conn, "empty_" + name).equals(original)


def test_incompatible_schema_is_rejected_before_writing(tmp_path):
    conn, uri = precreated(tmp_path, timestamp_type=pa.float64())
    with pytest.raises(ValueError, match="incompatible type.*timestamp"):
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
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.load_from_lerobot("empty", uri, append=True)
    assert set(conn.catalog.list_tables("default")) == before


def test_empty_group_requires_explicit_append(tmp_path):
    conn, uri = precreated(tmp_path)
    with pytest.raises(ValueError, match="already exists"):
        conn.load_from_lerobot("empty", uri)
    assert rows(conn, "empty_datasets").num_rows == 0
