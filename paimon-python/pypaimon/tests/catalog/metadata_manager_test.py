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

import pickle
from contextlib import ExitStack
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.split_utils import python_split
from pypaimon.table.source.split import split_files, split_partition
from pypaimon.consumer.consumer import Consumer
from pypaimon.execution.native.runtime import native_runtime_available


pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(), reason="Requires the Rust backend")]


def _write_table(tmp_path, data, callback=None, **schema_options):
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), "native.enabled": True})
    catalog.create_database("db", True)
    catalog.create_table("db.t", Schema.from_pyarrow_schema(data.schema, **schema_options), False)
    table = catalog.get_table("db.t")
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        if callback is not None:
            commit.add_commit_callback(callback)
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


@pytest.fixture
def table(tmp_path):
    return _write_table(tmp_path, pa.table({"id": [1]}))


def test_callback_preserves_escaped_file_path_after_commit_close(tmp_path):
    callback = Mock()
    table = _write_table(tmp_path.as_uri(), pa.table({"pt": ["a/b"], "id": [1]}),
                         callback=callback, partition_keys=["pt"])
    context, = callback.call.call_args.args
    with patch.object(table, "_native_table", side_effect=AssertionError("callback reopened the table")):
        entry, = context.commit_entries
    assert entry.partition_spec == {"pt": "a/b"}
    assert entry.file.file_path.startswith(str(tmp_path))
    assert "/pt=a%2Fb/bucket-0/" in entry.file.file_path
    assert table.file_io.exists(entry.file.file_path)
    with table.file_io.new_input_stream(entry.file.file_path) as stream:
        assert stream.read(4) == b"PAR1"


def test_native_partition_spec_and_bucket_paths_use_the_captured_schema(tmp_path):
    from datetime import datetime
    from decimal import Decimal

    data = pa.table({'id': [1], 'created': [datetime(2024, 1, 2, 3, 4, 5, 123456)],
                     'amount': [Decimal('2.30')], 'pt': ['a/b']})
    callback = Mock()
    table = _write_table(tmp_path, data, callback=callback, partition_keys=['pt', 'amount', 'created'],
                         options={'data-file.path-directory': 'data', 'partition.legacy-name': 'false'})
    entry, = callback.call.call_args.args[0].commit_entries
    from pypaimon_rust import FileStorePathFactory
    paths = table.path_factory()
    assert type(paths) is FileStorePathFactory
    split, = table.new_read_builder().new_scan().plan().splits()
    row = split_partition(split)
    assert split.partition_bytes() == entry.partition
    assert paths.partition_spec(row.values) == entry.partition_spec
    assert list(paths.partition_spec(row.values).items()) == [
        ('pt', 'a/b'), ('amount', '2.30'), ('created', '2024-01-02 03:04:05.123456')]
    partition = tuple(row.values)
    assert paths.relative_bucket_path(partition, entry.bucket) == (
        'data/pt=a%2Fb/amount=2.30/created=2024-01-02 03%3A04%3A05.123456/bucket-0')
    assert paths.bucket_path(partition, entry.bucket) == entry.file.file_path.rsplit('/', 1)[0]


def test_native_prefilters_follow_raw_splits_after_edits(table):
    from pypaimon_rust import RawVectorSearchSplit, VectorScanPlan
    import pickle

    native = VectorScanPlan([RawVectorSearchSplit([(0, 9)])], table._native_table().latest_snapshot(),
                            scalar_prefilter_ranges=[(2, 7)])
    raw, = native.splits()
    selected = RawVectorSearchSplit([(3, 9)], scalar_only_ranges=raw.scalar_only_ranges())
    rebuilt = VectorScanPlan([RawVectorSearchSplit([(5, 6)]), selected], native.snapshot())
    assert rebuilt.scalar_prefilter_ranges() == [(3, 4), (7, 7)]
    assert native.scalar_prefilter_ranges() == [(2, 7)]
    copied = pickle.loads(pickle.dumps(rebuilt))
    edited = RawVectorSearchSplit([(4, 9)], scalar_only_ranges=copied.splits()[1].scalar_only_ranges())
    assert VectorScanPlan([edited], copied.snapshot()).scalar_prefilter_ranges() == [(4, 7)]


def test_default_reader_does_not_serialize_a_full_projection(table):
    from pypaimon.schema.data_types import DataField
    read = table.new_read_builder()
    with patch.object(DataField, 'to_dict', side_effect=AssertionError('serialized full projection')):
        reader = read.new_read()
        assert reader._read_options.read_type is None
        assert reader.to_arrow(read.new_scan().plan()).to_pylist() == [{"id": 1}]
        stream = table.new_stream_read_builder()
        scan = stream.new_streaming_scan()
        try:
            assert stream.new_read().to_arrow(scan.plan()).to_pylist() == [{"id": 1}]
        finally:
            scan.close()
    read.with_read_type(table.fields)
    reader = read.new_read()
    assert reader._read_options.read_type == table.fields
    assert reader.to_arrow(read.new_scan().plan()).to_pylist() == [{"id": 1}]


def test_native_plan_and_split_list_go_straight_to_rust(table):
    snapshot = table.snapshot_manager().get_snapshot_by_id(1)
    view = table.copy_with_snapshot(snapshot)
    builder = view.new_read_builder().with_filter("id = 1").with_projection({"identifier": "id"})
    plan = builder.new_scan().plan()
    splits = plan.splits()[:1]
    reader = builder.new_read()
    with patch.object(view._read, 'read_split', side_effect=AssertionError('adapted a native split')):
        for source in (plan, splits, tuple(splits), iter(splits)):
            assert reader.to_arrow(source).to_pydict() == {"identifier": [1]}
        assert reader.to_pandas(splits).to_dict('list') == {"identifier": [1]}
        view._row_id_index(iter(splits))


def test_native_reader_and_row_id_index_only_convert_selected_split(tmp_path):
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.utils.range import Range

    table = _write_table(tmp_path, pa.table({"id": [1, 2, 3]}), options={
        "row-tracking.enabled": "true", "data-evolution.enabled": "true"})
    builder = table.new_read_builder()
    split, = builder.new_scan().plan().splits()
    selected = IndexedSplit(split, [Range(1, 1)])
    reader = builder.new_read()
    with patch.object(table._read, 'read_split', wraps=table._read.read_split) as adapt:
        assert reader.to_arrow(iter([split, selected]))['id'].to_pylist() == [1, 2, 3, 2]
        adapt.assert_called_once_with(table, selected)
        adapt.reset_mock()
        index = table._row_id_index(iter([selected]))
        assert 1 in index and 0 not in index and 2 not in index
        adapt.assert_called_once_with(table, selected)


def test_split_preserves_readable_key_stats(tmp_path):
    data = pa.table({"pt": ["p", "p"], "id": [10, 20], "v": [1, 2]})
    table = _write_table(tmp_path, data, partition_keys=["pt"], primary_keys=["pt", "id"], options={"bucket": "1"})
    split, = table.new_read_builder().new_scan().plan().splits()
    file, = split_files(split)
    stats = file.key_stats
    assert [field.name for field in stats.min_values.fields] == ["id"]
    assert stats.min_values.get_field(0) == 10
    assert stats.max_values.get_field(0) == 20
    assert stats.null_counts == [0]


def test_native_implicit_value_fields_use_file_schema(tmp_path):
    data = pa.table({"id": [1], "payload": pa.array([b"abc"], type=pa.large_binary())})
    table = _write_table(tmp_path, data, options={
        "row-tracking.enabled": "true", "data-evolution.enabled": "true",
        "data-evolution.write-cols-optimization.enabled": "true"})
    split, = table.new_read_builder().new_scan().plan().splits()
    values = next(file for file in split_files(split) if file.write_cols is None)
    assert values.physical_columns == ["id"]
    base = next(file for file in split.data_files() if file.write_cols is None)
    assert base.physical_columns == ["id"]
    assert values.value_stats_cols == base.value_stats_cols
    assert [field.name for field in values.value_stats.min_values.fields] == ["id"]
    assert values.value_stats.min_values.get_field(0) == 1


def test_native_split_decodes_partition_and_key_bounds_without_a_table(tmp_path):
    from pypaimon_rust import Split

    table = _write_table(tmp_path, pa.table({"pt": [2, 2], "id": [7, 9], "v": ["x", "y"]}),
                         partition_keys=["pt"], primary_keys=["pt", "id"], options={"bucket": "1"})
    plan = table.new_read_builder().new_scan().plan()
    with patch.object(type(table), '__reduce_ex__', side_effect=AssertionError("serialized split table")):
        split, = pickle.loads(pickle.dumps(plan)).splits()
    wire = split.serialize()
    restored = Split.deserialize(wire, schema=table._native_table().schema())
    for current in (split, pickle.loads(pickle.dumps(split)), restored):
        assert isinstance(current, Split)
        assert split_partition(current).to_dict() == {"pt": 2}
        file, = split_files(current)
        assert file.min_key.to_dict() == {"id": 7}
        assert file.max_key.to_dict() == {"id": 9}
        assert [field.name for field in file.key_stats.min_values.fields] == ["id"]


def test_row_id_plan_restores_typed_partition_after_split_materialization(tmp_path):
    from datetime import date
    from pypaimon.execution.common.row_id import capture_row_id_plan

    day = date(2025, 1, 1)
    data = pa.table({"id": [7, 9], "pt": pa.array([None, None], pa.int32()), "dt": [day, day]})
    table = _write_table(tmp_path, data, partition_keys=["dt", "pt"],
                         options={"row-tracking.enabled": "true", "data-evolution.enabled": "true"})
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    split, = plan.splits()
    with pytest.raises(AttributeError):
        split.total_buckets = 17
    routing = pickle.loads(pickle.dumps(capture_row_id_plan(table, plan)))
    (_, _, restored), = routing.groups()
    assert restored.total_buckets() == split.total_buckets()
    assert split_partition(restored).values == [day, None]
    assert split_partition(restored).to_dict() == {"dt": day, "pt": None}


def test_native_layout_uses_each_files_schema_version(tmp_path):
    from pypaimon.schema.data_types import AtomicType
    from pypaimon.schema.schema_change import SchemaChange

    original = _write_table(tmp_path, pa.table({"id": [1]}))
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), "native.enabled": True})
    catalog.alter_table("db.t", [SchemaChange.add_column("v", AtomicType("INT"))], False)
    current = catalog.get_table("db.t")
    assert current.schema().id != original.schema().id
    with patch.object(type(current.schema_manager), 'get_schema', side_effect=AssertionError("extra schema lookup")):
        split, = current.new_read_builder().new_scan().plan().splits()
        planned, = split_files(split)
        restored = pickle.loads(pickle.dumps(split))
        file, = split_files(restored)
    for metadata in (planned, file):
        assert metadata.physical_columns == ["id"]
        assert [f.name for f in metadata.value_stats.min_values.fields] == ["id"]
        assert metadata.value_stats.min_values.get_field(0) == 1


def test_native_sparse_metadata_is_not_a_logical_column(tmp_path):
    from pypaimon.table.special_fields import SpecialFields

    table = _write_table(tmp_path, pa.table({"id": [1], "v": [5]}), primary_keys=["id"],
                         options={"bucket": "1", "merge-engine": "sparse-update"})
    assert table.field_names == ["id", "v"]
    split, = table.new_read_builder().new_scan().plan().splits()
    file, = split_files(split)
    assert file.physical_columns == ["id", "v", SpecialFields.SPARSE_UPDATE.name]
    assert file.write_cols is None


def test_callback_resolves_all_partition_paths(tmp_path):
    data = pa.table({"pt": ["a/b", "plain"], "id": [1, 2]})
    callback = Mock()
    _write_table(tmp_path, data, callback=callback, partition_keys=["pt"], options={"bucket": "-1"})
    context, = callback.call.call_args.args
    entries = context.commit_entries
    assert len(entries) == 2
    for entry in entries:
        partition = entry.partition_spec["pt"].replace("/", "%2F")
        assert entry.file.file_path.endswith(f"/pt={partition}/bucket-0/{entry.file.file_name}")


def test_managers_share_native_storage(table):
    import pypaimon_rust as sdk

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
        assert isinstance(tags.get("saved"), sdk.Tag)
        assert tags.get_or_throw("saved").id == snapshot.id
        tags.rename_tag("saved", "renamed")
        assert tags.list_tags() == ["renamed"]
        assert tags.delete_tag("renamed")
        consumers = table.consumer_manager()
        consumers.reset_consumer("job", Consumer(snapshot.id))
        assert isinstance(consumers.consumer("job"), sdk.Consumer)
        assert consumers.consumer("job").next_snapshot == consumers.min_next_snapshot() == snapshot.id
        assert consumers.consumers() == {"job": snapshot.id}
        consumers.delete_consumer("job")
        assert consumers.list_all_ids() == []
        logs = table.changelog_manager()
        logs.commit_changelog(snapshot, snapshot.id)
        assert isinstance(logs.changelog(snapshot.id), sdk.Snapshot)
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
    source = source.from_dict(dict(source.to_dict(), operation="INSERT", logOffsets={1: 123},
                                   refreshState={"sourceSnapshots": {"db.source": 42}}))
    tags = main.tag_manager()
    tags.create_tag(source, "selected")
    assert tags.get("selected").trim_to_snapshot() == source
    tags.create_tag(current, "replaced")
    tags.replace_tag(source, "replaced", time_retained="1d")
    assert tags.get("replaced").trim_to_snapshot() == source


def test_explain_expands_splits_only_for_details(tmp_path):
    from pypaimon.execution.python.read.explain import summarize_splits

    table = _write_table(tmp_path, pa.table({"id": [10, 20, 30]}))
    builder = table.new_read_builder()
    with patch('pypaimon_rust.Plan.splits',
               side_effect=AssertionError("materialized Python splits")):
        result = builder.explain()
    expected = summarize_splits([python_split(s) for s in builder.new_scan().plan().splits()])
    verbose = builder.explain(verbose=True)
    for field, value in expected.items():
        assert getattr(result, field) == getattr(verbose, field) == value
    assert result.splits is None
    assert verbose.splits[0].data_files


def test_format_explain_details_keep_unknown_row_counts(tmp_path):
    table = _write_table(tmp_path, pa.table({"pt": ["a", "b"], "id": [1, 2]}),
                         partition_keys=["pt"], options={"type": "format-table", "file.format": "parquet"})
    result = table.new_read_builder().explain(verbose=True)
    assert result.file_count == sum(s.file_count for s in result.splits) == 2
    assert result.estimated_merged_row_count is None
    assert result.estimated_row_count is None
    assert table.new_read_builder().explain().estimated_row_count is None
    assert "Estimated rows: unknown" in " ".join(str(result).split())
    assert sorted(s.partition["pt"] for s in result.splits) == ["a", "b"]
    assert all(s.merged_row_count is None and len(s.file_paths) == 1 for s in result.splits)


def test_torch_prefetch_uses_one_ordered_reader_with_a_shared_limit(tmp_path):
    pytest.importorskip('torch')
    from pypaimon.tests.split_utils import observe_reads
    from pypaimon.execution.python.read import torch_prefetch

    table = _write_table(tmp_path, pa.table({"id": [10, 20, 30, 40], "pt": [1, 2, 3, 4]}),
                         partition_keys=["pt"])
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    expected = builder.new_read().to_arrow(plan)["id"].to_pylist()[:2]
    reader = builder.with_limit(2).new_read()
    dataset = reader.to_torch(plan, streaming=True, prefetch_concurrency=3)
    with patch.object(torch_prefetch, 'prefetch_rows', side_effect=AssertionError("Python prefetch")), \
            observe_reads() as read:
        assert [row['id'] for row in dataset] == expected
        read.assert_called_once()
        assert read.call_args.args[-1] == 3


def test_unsorted_and_overlapping_row_ranges_are_frozen_at_selection(tmp_path):
    from pypaimon.utils.range import Range

    table = _write_table(tmp_path, pa.table({"id": [10, 20, 30, 40, 50]}), options={
        "data-evolution.enabled": "true", "row-tracking.enabled": "true", "bucket": "-1"})
    builder = table.new_read_builder()
    ranges = [Range(3, 3), Range(1, 2), Range(0, 1)]
    scan = builder.new_scan().with_row_ranges(ranges)
    ranges.clear()
    assert builder.new_read().to_arrow(scan.plan())["id"].to_pylist() == [10, 20, 30, 40]
    assert not builder.new_scan().with_row_ranges([]).plan().splits()


def test_changed_row_ranges_apply_to_reads_and_pickled_plans(tmp_path):
    import pickle

    from pypaimon.utils.range import Range

    table = _write_table(tmp_path, pa.table({"id": [10, 20, 30]}), options={
        "data-evolution.enabled": "true", "row-tracking.enabled": "true", "bucket": "-1"})
    builder = table.new_read_builder()
    plan = builder.new_scan().with_row_ranges([Range(0, 1)]).plan()
    reader = builder.new_read()
    with patch('pypaimon_rust.Plan.splits',
               side_effect=AssertionError("materialized Python splits")):
        restored = pickle.loads(pickle.dumps(plan))
        assert reader.to_arrow(restored)["id"].to_pylist() == [10, 20]
        with reader.to_arrow_batch_reader(restored) as batches:
            assert next(batches)["id"].to_pylist() == [10, 20]
    assert restored.stats().to_dict() == plan.stats().to_dict()
    splits = restored.splits()
    from pypaimon.ray.split_provider import estimate_split_size
    assert estimate_split_size(splits[0]) == (2 * splits[0].total_size() + 2) // 3
    splits[0].row_ranges().clear()
    assert splits[0].row_ranges() == [(0, 1)]
    splits[:] = builder.new_scan().with_row_ranges([Range(1, 1)]).plan().splits()
    assert splits[0].row_count() == 1
    assert reader.to_arrow(splits)["id"].to_pylist() == [20]
    assert reader.to_arrow(restored)["id"].to_pylist() == [10, 20]
    assert reader.to_arrow(pickle.loads(pickle.dumps(splits)))["id"].to_pylist() == [20]
    index = table._row_id_index(splits)
    from pypaimon_rust import RowIdReadIndex
    assert isinstance(index, RowIdReadIndex)
    assert index.row_ids_at([0]).equals(pa.array([1]))
    with patch('pypaimon.execution.native.read.split_adapter.read_split',
               side_effect=AssertionError("converted already selected native splits")):
        indexed_read = builder.with_projection(["id", "_ROW_ID"]).new_read()
        ids = index.row_ids_at([0])
        data = indexed_read._read_row_ids(index.select(ids), ids)
        assert data.to_pylist() == [{"id": 20, "_ROW_ID": 1}]


def test_snapshot_publication_uses_the_table_branch_and_rejects_pinned_reads(table):
    snapshot = table.latest_snapshot()
    with patch('pypaimon.execution.python.catalog.catalog_environment.CatalogEnvironment.snapshot_commit',
               side_effect=AssertionError("Python publisher")):
        with table.new_snapshot_commit() as publisher:
            assert not publisher.commit(None, snapshot, [])
    assert table.snapshot_manager().list_snapshots(limit=0) == []
    assert [s.id for s in table.snapshot_manager().list_snapshots(limit=1)] == [1]
    for selected in (snapshot, None):
        with pytest.raises(ValueError, match="pinned"):
            table.copy_with_snapshot(selected).new_snapshot_commit()
    with pytest.raises(ValueError, match="historical"):
        table.copy({'scan.snapshot-id': str(snapshot.id)}).new_snapshot_commit()


def test_blob_reads_keep_the_source_file_io(table, tmp_path):
    from pypaimon.common.uri_reader import UriReader
    from pypaimon.table.row.blob import BlobData, BlobDescriptor, BlobRef

    path = tmp_path / "sample"
    path.write_bytes(b'012345')
    io = table.file_io
    reader = io.uri_reader_factory.create(path.as_uri())
    assert reader.file_io is io
    blobs = [BlobRef(reader, BlobDescriptor(path.as_uri(), 2, 3)), None, BlobData(b'inline'),
             BlobRef(reader, BlobDescriptor(path.as_uri(), 0, 2))]
    with patch('pypaimon.execution.python.file_io.PythonFileIO.read_blobs_concurrent',
               side_effect=AssertionError("Python BLOB scheduler")):
        assert io.read_blobs_concurrent(blobs, 2) == [b'234', None, b'inline', b'01']

    descriptor = BlobDescriptor("https://example.invalid/test", 2, 3)
    with patch.object(io, '_read_blob_batch', return_value=[b'234']) as read:
        assert io.read_blobs_concurrent([BlobRef(UriReader.from_http(), descriptor)], 2) == [b'234']
    read.assert_called_once_with([descriptor.serialize()], 2)


def test_loader_keeps_the_original_catalog_when_options_change(tmp_path):
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), "native.enabled": True})
    loader = catalog.catalog_loader()
    context = catalog.context
    other = tmp_path / "other"
    context.options.to_map()["warehouse"] = str(other)
    assert loader.context().options.to_map() == catalog._native.options()
    loader.context().options.to_map()["warehouse"] = str(other)
    loaded = loader.load()
    assert loaded._native is catalog._native is catalog.file_io._owner
    assert loaded.warehouse == catalog.warehouse == str(tmp_path)
    assert loaded.file_io.properties.to_map()['warehouse'] == str(tmp_path)
    assert loader.context().options.to_map() == catalog._native.options()
    assert loaded.context.options is not catalog.context.options
    loaded.create_database("db", False)
    assert "db" in catalog.list_databases()
    assert not other.exists()


def test_empty_copy_resolves_inherited_snapshot_schema(tmp_path):
    from pypaimon.schema.data_types import AtomicType
    from pypaimon.schema.schema_change import SchemaChange

    _write_table(tmp_path, pa.table({"id": [1, 2]}))
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), "native.enabled": True})
    catalog.alter_table("db.t", [SchemaChange.add_column("v", AtomicType("INT"))], False)
    latest = catalog.get_table("db.t")
    deferred = latest.copy_without_time_travel({"scan.snapshot-id": "1"})
    assert deferred.field_names == ["id", "v"]
    historical = deferred.copy({})
    assert historical.schema().id == 0
    builder = historical.new_read_builder()
    assert builder.new_read().to_arrow(builder.new_scan().plan()).to_pydict() == {"id": [1, 2]}
    assert latest.copy({}).field_names == ["id", "v"]


def test_tag_reflects_nested_refresh_state_changes(table):
    from uuid import uuid4

    previous = table.latest_snapshot()
    snapshot = previous.from_dict(dict(previous.to_dict(), id=2, commitIdentifier=2, uuid=str(uuid4()),
                                       refreshState={"sourceSnapshots": {"db.source": 42}}))
    commit = table.new_snapshot_commit()
    try:
        assert commit.commit(previous.uuid, snapshot, [])
    finally:
        commit.close()

    current = table.latest_snapshot()
    current.refresh_state["sourceSnapshots"]["db.source"] = 43
    table.tag_manager().create_tag(current, "updated")
    assert table.get_tag("updated").refresh_state == {"sourceSnapshots": {"db.source": 43}}
    assert table.latest_snapshot().refresh_state == {"sourceSnapshots": {"db.source": 42}}
