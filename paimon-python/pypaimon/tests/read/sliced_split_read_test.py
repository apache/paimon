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

"""Python-planned file slices remain selectors when read with Native."""

from pypaimon.tests.split_utils import split_raw
from pypaimon.table.source.split import DataSplit, split_files, split_partition
from pypaimon.tests.table_utils import python_table
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
import json
from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import Schema
from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.common.identifier import Identifier
from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
from pypaimon.execution.python.read.scan_distribution import normalize_file_slices
from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.execution.native.read.split_adapter import plan_split, read_split
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.table.source.query_auth_split import QueryAuthSplit
from pypaimon.execution.python.read.reader.data_file_batch_reader import (DataFileBatchReader)
from pypaimon.table.source.sliced_split import SlicedSplit
from pypaimon.common.split_serializer import deserialize_split_v1, serialize_split_v1
from pypaimon.schema.data_types import AtomicType
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.special_fields import SpecialFields
from pypaimon.table.source.deletion_file import DeletionFile
from pypaimon.utils.range import Range
from pypaimon.execution.common.commit_message import CommitMessage


_SCHEMA = pa.schema([('id', pa.int32()), ('p', pa.string()), ('text', pa.string())])


def _append(table, start, partition):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': list(range(start, start + 4)), 'p': [partition] * 4,
                                     'text': ['raw'] * 4}, schema=_SCHEMA))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _table(catalog, tracked, deleted=False):
    catalog.create_table('default.sliced', Schema.from_pyarrow_schema(_SCHEMA, partition_keys=['p'], options={
        'row-tracking.enabled': str(tracked).lower(), 'deletion-vectors.enabled': str(deleted).lower(),
        'source.split.target-size': '1gb', 'read.batch-size': '2',
    }), False)
    table = catalog.get_table('default.sliced')
    # Partition a's files have nonconsecutive row IDs (0..3 and 8..11).
    for start, partition in [(0, 'a'), (4, 'b'), (8, 'a')]:
        _append(table, start, partition)
    if deleted:
        read = table.new_read_builder()
        plan = read.with_filter(read.new_predicate_builder().equal('p', 'a')).new_scan().plan()
        files = split_files(plan.splits()[0])
        vector = BitmapDeletionVector()
        vector.delete(0)
        entry = PythonTableDeleteByRowId(table)._write_deletion_vector_index(
            split_partition(plan.splits()[0]), 0, {files[1].file_name: vector})
        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.commit([CommitMessage(partition=('a',), bucket=0, new_files=[], index_adds=[entry])])
        finally:
            commit.close()
    return table


def _plan(table, selection):
    builder = python_table(table).new_read_builder()
    builder.with_filter(builder.new_predicate_builder().equal('p', 'a'))
    scan = builder.new_scan()
    if selection == 'slice':
        scan.with_row_position_slice(2, 7)
    else:
        scan.with_shard(1, 3)
    splits = scan.plan().splits()
    assert len(splits) == 1
    sliced = splits[0].split if isinstance(splits[0], QueryAuthSplit) else splits[0]
    assert isinstance(sliced, SlicedSplit)
    assert len(sliced.files) == 2
    return splits


def _read(table, splits, projection, limit=2, predicate=None):
    builder = table.new_read_builder().with_projection(projection).with_limit(limit)
    if predicate is None:
        predicate = table.new_read_builder().new_predicate_builder().greater_or_equal('id', 8)
    read = builder.with_filter(predicate).new_read()
    with ExitStack() as guard:
        if isinstance(table, RustTable):
            guard.enter_context(patch(
                'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                side_effect=AssertionError('Python sliced-reader fallback')
            ))
        return read.to_arrow(splits, parallelism=1)


@pytest.mark.parametrize('tracked', [False, True], ids=['positions', 'row-ids'])
@pytest.mark.parametrize('indexed_outside', [False, True])
@pytest.mark.parametrize('deleted', [False, True], ids=['ordinary', 'dv'])
def test_slice_and_index_count_the_same_intersection_as_the_reader(rest_catalog, tracked, indexed_outside, deleted):
    from pypaimon.ray.split_provider import _chunk_metadata

    catalog, _ = rest_catalog
    table = _table(catalog, tracked, deleted)
    sliced, = _plan(table, 'slice')
    # The slice keeps ids 2, 3, 8, 9, 10. The index keeps 0, 1, 2, 3, 8, 11.
    second = 8 if tracked else 4
    ranges = [Range(0, 3), Range(second, second), Range(second + 3, second + 3)]
    split = (IndexedSplit(sliced, ranges) if indexed_outside else
             SlicedSplit(IndexedSplit(sliced.data_split(), ranges), sliced.shard_file_idx_map()))
    # Split metadata alone doesn't tell us which coordinate system the reader uses.
    assert split.merged_row_count() is None
    rows = table.new_read_builder().with_projection(['id']).new_read().to_arrow([split])
    assert rows.column('id').to_pylist() == ([2, 3] if deleted else [2, 3, 8])
    # A file-wide deletion count can't tell which selected rows were removed.
    assert _chunk_metadata([split], table)[0] == (None if deleted else rows.num_rows)


@pytest.mark.parametrize("tracked", [False, True], ids=["positions", "row-ids"])
@pytest.mark.parametrize("kind", ["index", "slice", "mixed"])
def test_nested_selection_counts_match_reader_and_row_id_index(rest_catalog, tracked, kind):
    from pypaimon.ray.split_provider import _chunk_metadata

    table = _table(rest_catalog[0], tracked)
    [sliced] = _plan(table, 'slice')
    data = sliced.data_split()
    first, second = split_files(data)
    start = 8 if tracked else 4
    if kind == "index":
        inner = IndexedSplit(data, [Range(start + 1, start + 1)])
        selected = IndexedSplit(inner, [Range(0, start + 3)])
    else:
        inner = SlicedSplit(data, {first.file_name: (0, 0), second.file_name: (1, 2)})
        if kind == "mixed":
            inner = IndexedSplit(inner, [Range(start, start + 2), Range(0, 2)])
        selected = SlicedSplit(inner, {second.file_name: (0, 4)})
    assert selected.merged_row_count() is None
    rows = table.new_read_builder().with_projection(['id']).new_read().to_arrow([selected])
    assert rows.column('id').to_pylist() == [9]
    assert _chunk_metadata([selected], table)[0] == rows.num_rows
    if tracked:
        index = table._row_id_index([selected])
        assert 9 in index and 8 not in index
        assert pa.array(index.row_ids_at([0])).to_pylist() == [9]


def test_nested_selection_does_not_apply_split_positions_to_each_primary_key_run(rest_catalog):
    from pypaimon.ray.split_provider import _chunk_metadata

    catalog, _ = rest_catalog
    catalog.create_table('default.sliced', Schema.from_pyarrow_schema(
        _SCHEMA, primary_keys=['id'], options={'bucket': '1', 'write-only': 'true'}), False)
    table = catalog.get_table('default.sliced')
    _append(table, 0, 'a')
    _append(table, 0, 'b')
    builder = table.new_read_builder()
    [data] = builder.new_scan().plan().splits()
    first, second = split_files(data)
    assert not split_raw(data)
    sliced = SlicedSplit(data, {first.file_name: (0, 0), second.file_name: (0, 1)})
    selected = IndexedSplit(sliced, [Range(0, 7)])
    for selection in [sliced, selected, IndexedSplit(data, [Range(4, 4)])]:
        with pytest.raises(NotImplementedError, match='primary-key merge'):
            builder.new_read().to_arrow([selection])
        assert _chunk_metadata([selection], table)[0] is None
    assert builder.new_read().to_arrow([data]).column('p').to_pylist() == ['b'] * 4


@pytest.mark.skipif(not native_runtime_available(), reason='requires native split selection')
def test_reselecting_scored_split_preserves_wire_scores():
    from pypaimon_rust import Split

    data = IndexedSplit(_data_split(), [Range(100, 102)], [0.25, 0.5, 0.75])
    original = Split.deserialize(serialize_split_v1(data))
    table = _test_table(True)._native_table()
    for start, scores in [(100, [0.25, 0.5, 0.75]), (101, [0.5, 0.75])]:
        selected = table.select_split(original, row_ranges=[(start, 102)])
        restored = deserialize_split_v1(selected.serialize(), [])
        assert restored.row_ranges() == [Range(start, 102)]
        assert restored.scores() == scores


@pytest.mark.skipif(not native_runtime_available(), reason='requires native split selection')
@pytest.mark.parametrize('authorized', [False, True])
def test_python_wrappers_narrow_captured_scores_without_reencoding(authorized):

    table = _test_table(True)
    data = IndexedSplit(_data_split(), [Range(100, 102)], [0.25, 0.5, 0.75])
    if authorized:
        data = QueryAuthSplit(data, TableQueryAuthResult(None, {'value': '{}'}))
    native = plan_split(data)
    selected = IndexedSplit(SlicedSplit(native, {'first.parquet': (1, 4)}), [Range(100, 101)])
    with patch('pypaimon.common.split_serializer.serialize_split_v1', side_effect=AssertionError('re-encoded split')):
        result = read_split(table, selected)
    assert result.row_ranges() == [(101, 101)]
    assert result.scores() == [0.5]
    assert native.scores() == [0.25, 0.5, 0.75]
    if authorized:
        assert result.auth_result().column_masking == {'value': '{}'}


@pytest.mark.parametrize('tracked', [False, True], ids=['positions', 'row-ids'])
@pytest.mark.parametrize('deleted', [False, True], ids=['ordinary', 'dv'])
@pytest.mark.parametrize('selection', ['slice', 'shard'])
def test_python_planned_append_slices_read_natively_without_changing_selected_rows(
        rest_catalog, tracked, deleted, selection):
    catalog, _ = rest_catalog
    table = _table(catalog, tracked, deleted)
    splits = _plan(table, selection)
    assert splits[0].merged_row_count() == (None if deleted else splits[0].row_count)
    expected = ([9, 10] if selection == 'slice' else [9]) if deleted else [8, 9]
    columns = ['id', 'p'] + (['_ROW_ID'] if tracked else [])
    result = _read(table, splits, columns)
    rows = [{'id': key, 'p': 'a', **({'_ROW_ID': key} if tracked else {})} for key in expected]
    assert result.to_pylist() == rows
    assert _read(table, splits, []).num_rows == len(expected)

    # Exercise the actual existing indexed selector with the Python reader too,
    # so its file offsets, deletion-vector positions and predicate/LIMIT order
    # are checked even when the local Native extension is unavailable.
    converted = [deserialize_split_v1(serialize_split_v1(normalize_file_slices(split, tracked)),
                                      table.partition_keys_fields) for split in splits]
    assert _read(table, converted, columns).to_pylist() == rows
    assert converted[0].data_split().snapshot_id == splits[0].snapshot_id
    assert converted[0].data_deletion_files == splits[0].data_deletion_files

    # A Rust selection can be transported back to a Python reader.
    if not native_runtime_available():
        return
    native_table = _test_table(tracked)
    converted = [deserialize_split_v1(read_split(native_table, split).serialize(), table.partition_keys_fields)
                 for split in splits]
    assert _read(python_table(table), converted, columns).to_pylist() == rows
    assert converted[0].data_split().snapshot_id == splits[0].snapshot_id
    assert converted[0].data_deletion_files == splits[0].data_deletion_files


@pytest.mark.parametrize('tracked', [False, True], ids=['positions', 'row-ids'])
def test_sliced_transport_preserves_rest_row_filters_and_masks(rest_catalog, tracked):
    catalog, server = rest_catalog
    table = _table(catalog, tracked)
    catalog.alter_table(table.identifier, [SchemaChange.set_option('query-auth.enabled', 'true')])
    table = catalog.get_table(table.identifier)
    rule = json.dumps({'kind': 'LEAF', 'transform': {
        'name': 'FIELD_REF', 'fieldRef': {'name': 'id', 'type': 'INT', 'index': 0}},
        'function': 'GREATER_THAN', 'literals': [8]})
    mask = json.dumps({'name': 'CONCAT', 'inputs': ['masked']})
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[rule], column_masking={'text': mask})
    splits = _plan(table, 'slice')
    assert isinstance(splits[0], QueryAuthSplit)
    adapted = normalize_file_slices(splits[0], tracked)
    assert isinstance(adapted, QueryAuthSplit)
    assert adapted.auth_result is splits[0].auth_result
    assert isinstance(adapted.split, IndexedSplit)

    if native_runtime_available():
        adapted = read_split(_test_table(tracked), splits[0])
        assert adapted.auth_result().filter == [rule]
        assert adapted.auth_result().column_masking == {'text': mask}
        assert adapted.row_ranges() is not None
    predicate = table.new_read_builder().new_predicate_builder().equal('text', 'masked')
    assert _read(table, splits, ['id', 'text'], predicate=predicate).to_pylist() == [
        {'id': 9, 'text': 'masked'}, {'id': 10, 'text': 'masked'}]


@pytest.mark.parametrize('tracked', [False, True], ids=['positions', 'row-ids'])
@pytest.mark.parametrize('view', ['historical', 'branch'])
def test_sliced_transport_keeps_the_selected_snapshot_and_schema(rest_catalog, tracked, view):
    catalog, _ = rest_catalog
    table = _table(catalog, tracked)
    catalog.create_tag(table.identifier, 'before_schema_change', 3)
    catalog.create_branch(table.identifier, 'dev', tag_name='before_schema_change')
    catalog.alter_table(table.identifier, [SchemaChange.add_column('extra', AtomicType('INT'))])
    table = (catalog.get_table(table.identifier).copy({'scan.snapshot-id': '3'}) if view == 'historical' else
             catalog.get_table(Identifier('default', 'sliced', branch='dev')))
    assert table.table_schema.id == 0
    splits = _plan(table, 'slice')
    assert splits[0].snapshot_id == 3
    assert _read(table, splits, ['id']).to_pylist() == [{'id': 8}, {'id': 9}]


def _test_table(tracked):
    from pypaimon_rust import Table
    from pypaimon.schema.table_schema import TableSchema
    schema = {'version': 3, 'id': 0, 'fields': [{'id': 0, 'name': 'id', 'type': 'INT'}],
              'highestFieldId': 0, 'primaryKeys': [], 'partitionKeys': [], 'timeMillis': 1,
              'options': {'row-tracking.enabled': str(tracked).lower()}}
    native = Table.from_resolved_schema('memory:/table', json.dumps(schema))
    return RustTable(None, Identifier('default', 'table'), 'memory:/table',
                     TableSchema.from_json(native.schema_json()), native=native)


def _data_split():
    row = GenericRow([], [])
    stats = SimpleStats.empty_stats()
    files = [DataFileMeta(name, 1, 4, row, row, stats, stats, 0, 0, 0, 0, [], first_row_id=first)
             for name, first in [('first.parquet', 100), ('second.parquet', 200)]]
    return DataSplit(files, row, 0, snapshot_id=7, bucket_path='/table/bucket-0')


def test_slice_counts_are_clipped_and_respect_unknown_deletions():
    data = _data_split()
    data.raw_convertible = True
    sliced = SlicedSplit(data, {'first.parquet': (-1, -1), 'second.parquet': (1, 8)})
    assert sliced.row_count == sliced.merged_row_count() == 3
    data.data_deletion_files = [None, DeletionFile('/dv', 0, 10, 1)]
    assert sliced.merged_row_count() is None
    assert SlicedSplit(data, {}).merged_row_count() == 7
    data.data_deletion_files = [None, DeletionFile('/dv', 0, 10, None)]
    assert SlicedSplit(data, {'first.parquet': (0, 4)}).merged_row_count() is None


@pytest.mark.parametrize('tracked', [False, True], ids=['positions', 'row-ids'])
@pytest.mark.parametrize('indexed_outside', [False, True])
def test_slice_conversion_intersects_an_existing_selector_and_preserves_authorization(tracked, indexed_outside):
    data = _data_split()
    existing = [Range(100, 102), Range(201, 203)] if tracked else [Range(0, 2), Range(5, 7)]
    selected = {'first.parquet': (1, 4), 'second.parquet': (0, 2)}
    split = (IndexedSplit(SlicedSplit(data, selected), existing) if indexed_outside else
             SlicedSplit(IndexedSplit(data, existing), selected))
    rules = TableQueryAuthResult(None, {'value': '{}'})
    result = normalize_file_slices(QueryAuthSplit(split, rules), tracked)
    assert isinstance(result, QueryAuthSplit)
    assert result.auth_result is rules
    assert result.split.data_split() is data
    expected = [Range(101, 102), Range(201, 201)] if tracked else [Range(1, 2), Range(5, 5)]
    assert result.split.row_ranges() == expected

    if not native_runtime_available():
        return
    with patch.object(Range, 'and_', side_effect=AssertionError('Python range intersection')):
        result = read_split(_test_table(tracked), QueryAuthSplit(split, rules))
    assert result.auth_result().column_masking == rules.column_masking
    assert result.snapshot_id() == 7
    assert result.row_ranges() == ([(101, 102), (201, 201)] if tracked else [(1, 2), (5, 5)])


def test_slice_conversion_requires_the_readers_coordinate_system():
    split = SlicedSplit(_data_split(), {'first.parquet': (1, 3), 'second.parquet': (-1, -1)})
    with pytest.raises(ValueError, match='reader row-tracking mode'):
        normalize_file_slices(split, None)
    # A read option can disable metadata even when a file has first_row_id.
    assert normalize_file_slices(split, False).row_ranges() == [Range(1, 2)]
    assert normalize_file_slices(split, True).row_ranges() == [Range(101, 102)]


@pytest.mark.skipif(not native_runtime_available(), reason='requires native slice conversion')
def test_file_slices_reuse_captured_files_and_the_readers_coordinate_system():
    native = plan_split(_data_split())
    sliced = SlicedSplit(native, {'first.parquet': (-1, -1), 'second.parquet': (1, 3)})
    with patch('pypaimon.common.split_serializer.serialize_split_v1', side_effect=AssertionError('re-encoded split')):
        local = read_split(_test_table(False), sliced)
        tracked = read_split(_test_table(True), sliced)
        assert local.row_ranges() == [(5, 6)]
        assert tracked.row_ranges() == [(201, 202)]
    table = _test_table(True)
    with patch.object(type(table._native_table()), 'new_read_builder',
                      side_effect=AssertionError('constructed a table reader to build the index')):
        index = table._row_id_index([sliced])
        assert index.row_ids_at([0, 1]).to_pylist() == [201, 202]
    with patch.object(table, '_native_table', side_effect=AssertionError('resolved an already selected split')):
        assert read_split(table, tracked) is tracked
        assert table._row_id_index([tracked]).row_ids_at([1, 0]).to_pylist() == [202, 201]
    assert native.row_ranges() is None


@pytest.mark.skipif(not native_runtime_available(), reason='requires native selection')
@pytest.mark.parametrize('tracked, expected', [
    (False, [(0, 7)]), (True, [(100, 103), (200, 203)])])
def test_native_range_count_excludes_positions_outside_the_captured_files(tracked, expected):
    native_table = _test_table(tracked)
    split = read_split(native_table, IndexedSplit(_data_split(), [Range(-1, 204)]))
    assert split.row_ranges() == expected
    assert split.merged_row_count() == 8
    assert read_split(native_table, IndexedSplit(_data_split(), [])).merged_row_count() == 0


@pytest.mark.skipif(not native_runtime_available(), reason='requires native selection')
def test_repeated_native_selectors_intersect_instead_of_overwriting():
    split = IndexedSplit(_data_split(), [Range(1, 5)])
    split = SlicedSplit(split, {'second.parquet': (0, 1)})
    split = IndexedSplit(split, [Range(0, 7)])
    split = SlicedSplit(split, {'first.parquet': (0, 3)})
    assert read_split(_test_table(False), split).row_ranges() == [(1, 2), (4, 4)]


@pytest.mark.python_only
@pytest.mark.parametrize('count', [0, 2])
def test_assigning_row_metadata_preserves_empty_batches_and_schema(count):
    schema = pa.schema([
        pa.field('id', pa.int32(), metadata={b'field-id': b'0'}),
        pa.field('_ROW_ID', pa.int64(), nullable=False, metadata={b'tracking': b'row'}),
        pa.field('_SEQUENCE_NUMBER', pa.int64(), metadata={b'tracking': b'sequence'}),
    ], metadata={b'reader': b'original'})
    reader = DataFileBatchReader.__new__(DataFileBatchReader)
    reader.system_fields = {SpecialFields.ROW_ID.name: 1, SpecialFields.SEQUENCE_NUMBER.name: 2}
    reader.first_row_id = 100
    reader.row_id_offsets = None
    reader._row_id_range_cursor = None
    reader.max_sequence_number = 7
    batch = pa.RecordBatch.from_arrays([
        pa.array(list(range(count)), type=pa.int32()),
        pa.nulls(count, type=pa.int64()), pa.nulls(count, type=pa.int64()),
    ], schema=schema)
    result = reader._assign_row_tracking(batch)
    assert result.num_rows == count
    assert result.schema.equals(schema, check_metadata=True)
    assert result.column('_ROW_ID').to_pylist() == list(range(100, 100 + count))
    assert result.column('_SEQUENCE_NUMBER').to_pylist() == [7] * count


@pytest.mark.parametrize('outer', ['slice', 'index'])
def test_equivalent_nested_selectors_are_the_same_dictionary_key(outer):
    data = _data_split()

    def select(start):
        inner = SlicedSplit(data, {'first.parquet': (0, 4)})
        if outer == 'slice':
            return SlicedSplit(inner, {'first.parquet': (start, 3)})
        return IndexedSplit(inner, [Range(start, 2)], [0.5] * (3 - start))

    assert {select(1): 'first', select(1): 'last', select(2): 'other'} == {
        select(1): 'last', select(2): 'other'}
