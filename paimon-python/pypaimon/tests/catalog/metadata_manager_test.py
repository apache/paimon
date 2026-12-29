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

from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.changelog.changelog import Changelog
from pypaimon.consumer.consumer import Consumer
from pypaimon.execution.native.runtime import native_runtime_available


pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(), reason="Requires the Rust backend")]


def _write_table(tmp_path, data, **schema_options):
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), "native.enabled": True})
    catalog.create_database("db", True)
    catalog.create_table("db.t", Schema.from_pyarrow_schema(data.schema, **schema_options), False)
    table = catalog.get_table("db.t")
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


@pytest.fixture
def table(tmp_path):
    return _write_table(tmp_path, pa.table({"id": [1]}))


def test_dropping_value_stats_preserves_readable_key_stats(tmp_path):
    data = pa.table({"pt": ["p", "p"], "id": [10, 20], "v": [1, 2]})
    table = _write_table(tmp_path, data, partition_keys=["pt"], primary_keys=["pt", "id"], options={"bucket": "1"})
    snapshot = table.latest_snapshot()
    manifest = table.manifest_list_reader().read_all(snapshot)[0]
    reader = table.manifest_file_reader()
    for read, source in ((reader.read, manifest.file_name), (reader.read_snapshot, snapshot)):
        for drop_stats in (True, False):
            stats = read(source, drop_stats=drop_stats)[0].file.key_stats
            assert [field.name for field in stats.min_values.fields] == ["id"]
            assert stats.min_values.get_field(0) == 10
            assert stats.max_values.get_field(0) == 20
            assert stats.null_counts == [0]


def test_manifest_stats_are_optional_on_both_entry_paths(table):
    from pypaimon.manifest.schema.data_file_meta import DataFileMeta
    from pypaimon.manifest.schema.simple_stats import SimpleStats

    snapshot = table.snapshot_manager().get_latest_snapshot()
    manifest = table.manifest_list_reader().read_all(snapshot)[0]
    reader = table.manifest_file_reader()
    for read, source in ((reader.read, manifest.file_name), (reader.read_snapshot, snapshot)):
        with patch.object(DataFileMeta, 'copy_without_stats', side_effect=AssertionError('extra metadata copy')):
            stripped = read(source)[0].file
        assert stripped.value_stats is SimpleStats.empty_stats()
        assert stripped.value_stats_cols == []
        full = read(source, drop_stats=False)[0].file
        assert full.file_name == stripped.file_name
        assert [field.name for field in full.value_stats.min_values.fields] == ['id']


def test_managers_share_native_storage(table):
    with ExitStack() as stack:
        for method in ("exists", "list_status", "read_file_utf8", "write_file", "overwrite_file_utf8"):
            stack.enter_context(patch.object(
                type(table.file_io), method, side_effect=AssertionError("Python FileIO." + method)))
        snapshots = table.snapshot_manager()
        snapshot = snapshots.get_latest_snapshot()
        assert snapshots.try_get_earliest_snapshot().id == snapshot.id
        assert snapshots.get_snapshot_by_id(snapshot.id).id == snapshot.id
        assert snapshots.list_snapshot_ids() == [snapshot.id]
        assert snapshots.get_snapshots_batch([snapshot.id, snapshot.id + 1])[snapshot.id + 1] is None
        tags = table.tag_manager()
        tags.create_tag(snapshot, "saved")
        assert tags.get_or_throw("saved").id == snapshot.id
        tags.rename_tag("saved", "renamed")
        assert tags.list_tags() == ["renamed"]
        assert tags.delete_tag("renamed")
        consumers = table.consumer_manager()
        consumers.reset_consumer("job", Consumer(snapshot.id))
        assert consumers.consumer("job").next_snapshot == consumers.min_next_snapshot() == snapshot.id
        assert consumers.consumers() == {"job": snapshot.id}
        consumers.delete_consumer("job")
        assert consumers.list_all_ids() == []
        logs = table.changelog_manager()
        logs.commit_changelog(Changelog.from_snapshot(snapshot), snapshot.id)
        logs.commit_long_lived_changelog_earliest_hint(snapshot.id)
        logs.commit_long_lived_changelog_latest_hint(snapshot.id)
        assert logs.latest_long_lived_changelog_id() == logs.earliest_long_lived_changelog_id() == snapshot.id
        assert logs.changelog(snapshot.id).id == snapshot.id
        assert [log.id for log in logs.safely_get_all_changelogs()] == [snapshot.id]
        logs.delete_earliest_hint()
        logs.delete_latest_hint()


def test_overlapping_selectors_resolve_in_core(table):
    table.create_tag("one", 1)
    with patch.object(type(table), "tag_manager", side_effect=AssertionError("Re-resolved tag in Python")):
        view = table.copy({"scan.tag-name": "one", "scan.version": "one"})
        assert view.new_read_builder().new_scan().plan().splits()


def test_explicit_empty_consumer_pattern_does_not_clear_progress(table):
    manager = table.consumer_manager()
    manager.reset_consumer("job", Consumer(2))
    manager.reset_consumer("job-backup", Consumer(3))
    for pattern in ("", "  "):
        manager.clear_consumers(pattern)
    with pytest.raises(TypeError):
        manager.clear_consumers(None)
    assert manager.consumers() == {"job": 2, "job-backup": 3}
    manager.clear_consumers(".*", "job")
    assert manager.consumers() == {"job": 2}


def test_tag_manager_keeps_the_supplied_snapshot_across_branches(tmp_path):
    from pypaimon.tests.read.stream_consumer_branch_test import _append, _tables
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), "native.enabled": True})
    catalog.create_database("default", True)
    main, dev, _ = _tables(catalog, 1)
    _append(dev, 12)
    source = dev.latest_snapshot()
    current = main.latest_snapshot()
    assert source.id == current.id
    assert source.delta_manifest_list != current.delta_manifest_list
    source.operation = "INSERT"
    source.refresh_state = {"sourceSnapshots": {"db.source": 42}}
    source.log_offsets = {"1": 123}
    tags = main.tag_manager()
    tags.create_tag(source, "selected")
    assert tags.get("selected").trim_to_snapshot() == source
    tags.create_tag(current, "replaced")
    tags.replace_tag(source, "replaced", time_retained="1d")
    assert tags.get("replaced").trim_to_snapshot() == source
