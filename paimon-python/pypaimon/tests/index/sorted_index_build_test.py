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

"""Build Rust index files on REST tables and consume them through Python APIs."""

from datetime import date, datetime, time, timezone
from decimal import Decimal
import struct
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon import Schema
from pypaimon.tests.commit_utils import python_messages
from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse, ErrorResponse, GetTableSnapshotResponse
from pypaimon.catalog.catalog_exception import TableNoPermissionException
from pypaimon.globalindex.create_global_index import GlobalIndexBuilder
from pypaimon.execution.python.globalindex.create_global_index import PythonGlobalIndexBuilder
from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import DataEvolutionGlobalIndexScanner
from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
from pypaimon.execution.native.table import (_native_table)
from pypaimon.execution.native.read.builder import (_predicate_to_native)
from pypaimon.read.scan_request import ScanRequest
from pypaimon.execution.native.read.plan import create_scan
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.snapshot.table_snapshot import TableSnapshot
from pypaimon.schema.schema_change import SchemaChange

pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(),
    reason='pypaimon-rust not installed')]

SCHEMA = pa.schema([('id', pa.int32()), ('name', pa.string()), ('pt', pa.int32())])
ROWS = [
    {'id': 3, 'name': 'c', 'pt': 0}, {'id': 1, 'name': 'a', 'pt': 1},
    {'id': 2, 'name': None, 'pt': None}, {'id': 4, 'name': 'b', 'pt': 0},
    {'id': 5, 'name': 'a', 'pt': 1},
]


def _create(catalog, *, schema=SCHEMA, partitioned=False, options=None):
    settings = {
        'file.format': 'parquet', 'bucket': '-1', 'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true', 'global-index.enabled': 'true',
        'sorted-index.records-per-range': '2', 'read.batch-size': '1',
        'global-index.search-mode': 'full',
    }
    settings.update(options or {})
    catalog.create_table('default.indexes', Schema.from_pyarrow_schema(
        schema, partition_keys=['pt'] if partitioned else [], options=settings), False)
    return catalog.get_table('default.indexes')


def _python_table(table):
    from pypaimon import CatalogFactory
    context = table.catalog_loader.context()
    python = CatalogFactory.create({**context.options.to_map(), 'native.enabled': False})
    return python.get_table(table.identifier)


def _append(table, rows, schema=SCHEMA):
    # Keep the fixture's physical partition order stable for row-ID assertions.
    source = _python_table(table)
    builder = source.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _commit(table, messages):
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()


def _files(table):
    return [entry.index_file for entry in IndexManifestFile(table).read_snapshot(table.latest_snapshot())]


def _assert_index_source(files, snapshot_id, schema_id):
    for file in files:
        source = DataEvolutionIndexSourceMeta.deserialize(file.global_index_meta.source_meta)
        assert source.scan_snapshot_id == snapshot_id
        assert source.source_schema_id == schema_id


def _message_files(messages):
    return [entry.index_file for message in python_messages(messages) for entry in message.index_adds]


def _path(table, file):
    return table.path_factory().index_file_path(file)


def _ids(table, predicate=None):
    builder = table.new_read_builder().with_projection(['id'])
    if predicate is not None:
        builder.with_filter(predicate)
    rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    return sorted(rows.column('id').to_pylist())


def _build(table, kind, column='name', **kwargs):
    # A native build must never materialize or sort rows in Python.
    with patch.object(PythonGlobalIndexBuilder, '_build_sorted_index',
                      side_effect=AssertionError('Python index build ran')):
        return GlobalIndexBuilder(table, column, index_type=kind, **kwargs).build()


def _delete(table, ids):
    builder = table.new_batch_write_builder()
    _commit(table, builder.new_update().delete_by_row_id(ids))


@pytest.mark.python_only
@pytest.mark.parametrize('policy', ['unrestricted', 'filtered', 'masked', 'denied'])
def test_query_auth_keeps_python_index_build_authorization(rest_catalog, policy):
    catalog, server = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    catalog.alter_table(table.identifier, [SchemaChange.set_option('query-auth.enabled', 'true')])
    table = catalog.get_table(table.identifier)
    if policy == 'denied':
        reply = server._mock_response(ErrorResponse('TABLE', 'indexes', 'index build denied', 403), 403)
    else:
        response = AuthTableQueryResponse(
            filter=['{"kind":"LEAF","transform":{"name":"FIELD_REF",'
                    '"fieldRef":{"name":"id","index":0,"type":"INT"}},'
                    '"function":"GREATER_THAN","literals":[1]}'] if policy == 'filtered' else None,
            column_masking={'name': '{"name":"NULL"}'} if policy == 'masked' else None)
        reply = server._mock_response(response, 200)
    with patch.object(server, '_table_query_auth_handle', return_value=reply) as authorize:
        request = GlobalIndexBuilder(table, 'name')
        if policy == 'unrestricted':
            files = _message_files(request.build())
            assert sum(file.row_count for file in files) == len(ROWS)
            assert all(table.file_io.exists(_path(table, file)) for file in files)
        else:
            with pytest.raises(TableNoPermissionException):
                request.build()
        authorize.assert_called()
    assert _files(table) == []
    assert table.snapshot_manager().get_latest_snapshot().id == 1


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('deleted', [[0, 2], [0, 1, 2, 3]])
def test_deletion_vectors_do_not_change_physical_index_coverage(rest_catalog, kind, deleted):
    catalog, _ = rest_catalog
    table = _create(catalog, options={'deletion-vectors.enabled': 'true'})
    rows = [{'id': i + 1, 'name': 'b' if i % 2 else 'a', 'pt': 0} for i in range(4)]
    _append(table, rows)
    _delete(table, deleted)
    before = table.snapshot_manager().get_latest_snapshot().id
    messages = _build(table, kind)
    files = _message_files(messages)
    assert sum(file.row_count for file in files) == 4
    assert sorted((file.global_index_meta.row_range_start,
                   file.global_index_meta.row_range_end) for file in files) == [(0, 1), (2, 3)]
    classic = GlobalIndexBuilder(table, 'name', index_type=kind).build()
    assert sum(file.row_count for file in _message_files(classic)) == 4
    assert table.snapshot_manager().get_latest_snapshot().id == before
    _commit(table, messages)
    predicate = table.new_read_builder().new_predicate_builder().equal('name', 'b')

    def assert_readers(expected, source=table):
        reader = source
        assert _ids(reader, predicate) == expected

    expected = [2, 4] if len(deleted) == 2 else []
    assert_readers(expected)
    indexed_snapshot = table.snapshot_manager().get_latest_snapshot().id
    assert _build(table, kind) == []
    _append(table, [{'id': 5, 'name': 'b', 'pt': 0}, {'id': 6, 'name': None, 'pt': 0}])
    messages = _build(table, kind)
    files = _message_files(messages)
    assert sum(file.row_count for file in files) == 2
    assert all(file.global_index_meta.row_range_start == 4 for file in files)
    # A concurrent deletion changes live rows, not the staged index's source values.
    _delete(table, [1, 4])
    _commit(table, messages)
    assert_readers([4] if len(deleted) == 2 else [])
    assert_readers(expected, table.copy({'scan.snapshot-id': str(indexed_snapshot)}))
    assert _build(table, kind) == []


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('partitioned', [False, True])
def test_build_is_unpublished_and_messages_work_with_either_committer(rest_catalog, kind, partitioned):
    catalog, _ = rest_catalog
    table = _create(catalog, partitioned=partitioned)
    _append(table, ROWS)
    before = table.snapshot_manager().get_latest_snapshot()
    messages = _build(table, kind)
    assert messages and all(not message.written_files() and message.added_index_count() for message in messages)
    assert table.snapshot_manager().get_latest_snapshot().id == before.id
    assert _files(table) == []
    for file in _message_files(messages):
        assert file.index_type == kind
        assert file.global_index_meta.index_field_id == table.field_dict['name'].id
        assert table.file_io.exists(_path(table, file))
    _commit(table, messages)
    assert table.snapshot_manager().get_latest_snapshot().id == before.id + 1
    predicate = table.new_read_builder().new_predicate_builder().equal('name', 'a')
    with DataEvolutionGlobalIndexScanner.create(table, predicate=predicate) as scanner:
        result = scanner.scan(predicate)
        assert result is not None and result.is_exact()
        assert result.results().cardinality() == 2
    assert _ids(table, predicate) == [1, 5]
    nulls = table.new_read_builder().new_predicate_builder().is_null('name')
    assert _ids(table, nulls) == [2]
    after = table.snapshot_manager().get_latest_snapshot().id
    assert _build(table, kind) == []
    assert table.create_global_index('name', index_type=kind) == 0
    assert table.snapshot_manager().get_latest_snapshot().id == after


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('selection', ['spec', 'predicate', 'null', 'union'])
def test_partition_selection_and_incremental_coverage(rest_catalog, kind, selection):
    catalog, _ = rest_catalog
    table = _create(catalog, partitioned=True)
    _append(table, ROWS)
    predicates = table.new_read_builder().new_predicate_builder()
    kwargs = ({'partition_filter': predicates.equal('pt', 1)} if selection == 'predicate' else
              {'partitions': {'pt': None}} if selection == 'null' else
              {'partitions': [{'pt': 0}, {'pt': 1}]} if selection == 'union' else {'partitions': {'pt': 1}})
    first = _build(table, kind, column='id', **kwargs)
    expected_partitions = {(None,)} if selection == 'null' else {(0,), (1,)} if selection == 'union' else {(1,)}
    assert {message.partition for message in python_messages(first)} == expected_partitions
    _commit(table, first)
    assert _build(table, kind, column='id', **kwargs) == []
    _append(table, [{'id': 6, 'name': 'a', 'pt': 1}, {'id': 7, 'name': 'z', 'pt': 0}])
    added = _build(table, kind, column='id', **kwargs)
    assert sum(file.row_count for file in _message_files(added)) == (
        0 if selection == 'null' else 2 if selection == 'union' else 1)
    if added:
        _commit(table, added)
    remaining = _build(table, kind, column='id')
    assert sum(file.row_count for file in _message_files(remaining)) == (
        6 if selection == 'null' else 1 if selection == 'union' else 4)
    _commit(table, remaining)
    assert _build(table, kind, column='id') == []
    assert _ids(table, predicates.greater_or_equal('id', 5)) == [5, 6, 7]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_external_paths_remain_readable_and_explicit_abort_removes_only_private_files(rest_catalog, tmp_path, kind):
    catalog, _ = rest_catalog
    root = (tmp_path / 'external-indexes').as_uri()
    table = _create(catalog, options={'global-index.external-path': root})
    _append(table, ROWS)
    messages = _build(table, kind)
    private = _message_files(messages)
    assert all(file.external_path.startswith(root + '/') for file in private)
    assert all(table.file_io.exists(file.external_path) for file in private)
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.abort(messages)
    finally:
        commit.close()
    assert all(not table.file_io.exists(file.external_path) for file in private)
    assert table.snapshot_manager().get_latest_snapshot().id == 1
    replacement = _build(table, kind)
    _commit(table, replacement)
    assert {file.file_name for file in private}.isdisjoint(file.file_name for file in _files(table))
    table = table.copy({'global-index.external-path': (tmp_path / 'changed-root').as_uri()})
    assert _ids(table, table.new_read_builder().new_predicate_builder().equal('name', 'a')) == [1, 5]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('response', ['first', 'empty'])
def test_rest_snapshot_response_controls_build_instead_of_newer_disk_snapshot(rest_catalog, kind, response):
    catalog, server = rest_catalog
    table = _create(catalog)
    _append(table, ROWS[:2])
    first = table.snapshot_manager().get_latest_snapshot()
    _append(table, ROWS[2:])
    reply = (GetTableSnapshotResponse(TableSnapshot(first, 1, 0, 1, first.time_millis)) if response == 'first'
             else GetTableSnapshotResponse())
    with patch.object(server, '_table_snapshot_handle', return_value=server._mock_response(reply, 200)):
        messages = _build(table, kind)
    count = sum(file.row_count for file in _message_files(messages))
    assert count == (2 if response == 'first' else 0)
    assert table.snapshot_manager().get_latest_snapshot().id == 2


@pytest.mark.parametrize('code', [403, 500, 503])
def test_rest_snapshot_errors_propagate_without_starting_python_build(rest_catalog, code):
    catalog, server = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    reply = ErrorResponse('TABLE', 'indexes', 'snapshot unavailable', code)
    with patch.object(server, '_table_snapshot_handle', return_value=server._mock_response(reply, code)):
        with pytest.raises(Exception, match='snapshot unavailable|permission'):
            _build(table, 'btree')
    assert table.snapshot_manager().get_latest_snapshot().id == 1
    assert _files(table) == []
    index_directory = table.path_factory().index_path()
    assert not table.file_io.exists(index_directory) or not table.file_io.list_status(index_directory)


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('column, data_type, values, literal', [
    ('value', pa.int64(), [-2, 3, None, -2], -2),
    ('value', pa.bool_(), [True, False, None, True], True),
    ('value', pa.date32(), [date(2025, 1, 1), date(2025, 1, 2), None, date(2025, 1, 1)], date(2025, 1, 1)),
    ('value', pa.decimal128(12, 2), [Decimal('1.25'), Decimal('2.50'), None, Decimal('1.25')], Decimal('1.25')),
    ('value', pa.time32('ms'), [time(1, 2, 3), time(2, 3, 4), None, time(1, 2, 3)], time(1, 2, 3)),
    ('value', pa.timestamp('us'), [datetime(2025, 1, 1), datetime(2025, 1, 2), None, datetime(2025, 1, 1)],
     datetime(2025, 1, 1)),
    ('value', pa.timestamp('us', tz='UTC'),
     [datetime(2025, 1, 1, tzinfo=timezone.utc), datetime(2025, 1, 2, tzinfo=timezone.utc), None,
      datetime(2025, 1, 1, tzinfo=timezone.utc)], datetime(2025, 1, 1, tzinfo=timezone.utc)),
])
def test_typed_keys_match_python_scalar_readers(rest_catalog, kind, column, data_type, values, literal):
    catalog, _ = rest_catalog
    schema = pa.schema([('id', pa.int32()), (column, data_type)])
    table = _create(catalog, schema=schema)
    _append(table, [{'id': i, column: value} for i, value in enumerate(values)], schema)
    _commit(table, _build(table, kind, column))
    predicate = table.new_read_builder().new_predicate_builder().equal(column, literal)
    with DataEvolutionGlobalIndexScanner.create(table, predicate=predicate) as scanner:
        result = scanner.scan(predicate)
        assert list(result.results()) == [0, 3]
    assert _ids(table, predicate) == [0, 3]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_binding_partition_conjunction_and_rejection_are_core_semantics(rest_catalog, kind):
    catalog, _ = rest_catalog
    table = _create(catalog, partitioned=True)
    _append(table, ROWS)
    predicates = table.new_read_builder().new_predicate_builder()
    native = _native_table(table).new_global_index_build_builder().with_index_column('id').with_index_type(kind)
    # Python partition predicates carry partition-row indices; bindings resolve by field name.
    native.with_partition_filter(_predicate_to_native(predicates.equal('pt', 0)))
    native.with_partition_filter(_predicate_to_native(predicates.equal('pt', 1)))
    assert native.build() == []
    assert native.execute() == 0
    with pytest.raises(Exception, match='only partition keys'):
        native.with_partition_filter(_predicate_to_native(predicates.equal('id', 1)))
    assert table.snapshot_manager().get_latest_snapshot().id == 1


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_empty_table_build_is_a_noop(rest_catalog, kind):
    catalog, _ = rest_catalog
    table = _create(catalog)
    assert _build(table, kind) == []
    assert table.create_global_index('name', index_type=kind) == 0
    assert _native_table(table).new_global_index_build_builder().with_index_column('name').execute() == 0
    assert table.snapshot_manager().get_latest_snapshot() is None


def test_binding_can_build_and_execute_separate_indexes(rest_catalog):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    native = _native_table(table)
    builder = native.new_global_index_build_builder().with_index_column('name')
    prepared = builder.build()
    assert all(message.serialize() for message in prepared)
    _commit(table, prepared)
    assert builder.execute() == 0
    builder.with_index_type('bitmap').with_options({'sorted-index.records-per-range': '100'})
    assert builder.execute() == 1
    assert {file.index_type for file in _files(table)} == {'btree', 'bitmap'}
    assert table.snapshot_manager().get_latest_snapshot().id == 3


def test_both_index_types_can_share_one_explicit_commit(rest_catalog):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    messages = _build(table, 'btree') + _build(table, 'bitmap')
    assert table.snapshot_manager().get_latest_snapshot().id == 1
    _commit(table, messages)
    assert table.snapshot_manager().get_latest_snapshot().id == 2
    assert {file.index_type for file in _files(table)} == {'btree', 'bitmap'}
    assert _ids(table, table.new_read_builder().new_predicate_builder().equal('name', 'a')) == [1, 5]


@pytest.mark.parametrize('native_writer', [False, True])
@pytest.mark.parametrize('block_size', ['16 kb', '1 b'])
@pytest.mark.parametrize('dtype,values', [
    # Little-endian byte order is 256, 1, 2.
    (pa.int32(), [1, 2, 256]),
    # The first two keys differ by one nanosecond.
    (pa.timestamp('ns'), [255000000, 255000001, 256000000]),
])
def test_bitmap_dictionary_order_across_backends(rest_catalog, native_writer, block_size, dtype, values):
    catalog, _ = rest_catalog
    schema = pa.schema([('id', pa.int32()), ('value', dtype)])
    table = _create(catalog, schema=schema, options={
        'sorted-index.records-per-range': '100',
        'bitmap-index.dictionary-block-size': block_size,
        'bitmap-index.compression': 'none',
    })
    first, second, third = pa.array(values, type=dtype).to_pylist()
    _append(table, [{'id': i, 'value': v} for i, v in enumerate([first, second, third, first])], schema)
    python = _python_table(table)
    writer = table if native_writer else python
    assert writer.create_global_index('value', 'bitmap') == 1
    _assert_index_source(_files(table), 1, table.table_schema.id)
    unindexed = table.copy({'global-index.enabled': 'false'})
    predicates = table.new_read_builder().new_predicate_builder()
    for predicate, expected in [
        (predicates.equal('value', first), [0, 3]),
        (predicates.equal('value', second), [1]),
        (predicates.equal('value', third), [2]),
        (predicates.less_than('value', second), [0, 3]),
    ]:
        assert _ids(unindexed, predicate) == expected
        plan = create_scan(table, ScanRequest(read_predicate=predicate)).plan()
        assert any(split.row_ranges() is not None for split in plan.splits())
        assert _ids(table, predicate) == expected
        assert _ids(python, predicate) == expected


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('source_schema_id', [0, -1])
def test_query_reads_index_with_version_two_source_meta(rest_catalog, kind, source_schema_id):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    messages = python_messages(_build(table, kind))
    for file in _message_files(messages):
        meta = file.global_index_meta
        source = DataEvolutionIndexSourceMeta.deserialize(meta.source_meta)
        meta.source_meta = DataEvolutionIndexSourceMeta(
            source.scan_snapshot_id, source_schema_id).serialize()
    _commit(table, messages)

    files = _files(table)
    assert files
    assert all(file.global_index_meta.source_meta == struct.pack('>iiqq', 0x44454958, 2, 1, source_schema_id)
               for file in files)
    predicate = table.new_read_builder().new_predicate_builder().equal('name', 'a')
    plan = create_scan(table, ScanRequest(read_predicate=predicate)).plan()
    # Ordered bitmap probes need the build schema to verify the dictionary
    # ordering. With an unknown schema Core scans the original rows instead.
    assert any(split.row_ranges() is not None for split in plan.splits()) == (
        kind != 'bitmap' or source_schema_id >= 0)
    assert _ids(table, predicate) == [1, 5]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_commit_response_failure_keeps_published_index_files(rest_catalog, kind):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    from pypaimon.execution.native.write import native_index_build
    original = native_index_build.build_native_global_index

    def publish_then_raise(*args, **kwargs):
        original(*args, **kwargs)
        raise OSError('commit response lost')

    with patch.object(native_index_build, 'build_native_global_index', publish_then_raise):
        with pytest.raises(OSError, match='commit response lost'):
            table.create_global_index('name', index_type=kind)
    published = _files(table)
    assert published and all(table.file_io.exists(_path(table, file)) for file in published)
    assert table.snapshot_manager().get_latest_snapshot().id == 2
    assert _ids(table, table.new_read_builder().new_predicate_builder().equal('name', 'a')) == [1, 5]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_invalid_native_options_do_not_fall_back_or_publish_files(rest_catalog, kind):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    with pytest.raises(Exception, match='greater than 0'):
        _build(table, kind, options={'sorted-index.records-per-range': 0})
    assert table.snapshot_manager().get_latest_snapshot().id == 1
    index_directory = table.path_factory().index_path()
    assert not table.file_io.exists(index_directory) or not table.file_io.list_status(index_directory)


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_java_records_per_file_option_overrides_table_alias(rest_catalog, kind):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    messages = _build(table, kind, options={'sorted-index.records-per-file': 100})
    files = _message_files(messages)
    assert len(files) == 1
    assert files[0].row_count == len(ROWS)
    _commit(table, messages)
    assert _ids(table, table.new_read_builder().new_predicate_builder().equal('name', 'a')) == [1, 5]


@pytest.mark.parametrize('options', [{}])
@pytest.mark.python_only
def test_ineligible_tables_choose_python_before_building(rest_catalog, options):
    catalog, _ = rest_catalog
    table = _create(catalog, options=options)
    _append(table, ROWS)
    original = PythonGlobalIndexBuilder._build_sorted_index
    with patch.object(PythonGlobalIndexBuilder, '_build_sorted_index', autospec=True, side_effect=original) as build:
        assert table.create_global_index('name') > 0
    build.assert_called_once()
    assert _ids(table, table.new_read_builder().new_predicate_builder().equal('name', 'a')) == [1, 5]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('same_commit', [False, True])
def test_target_column_changes_reject_staged_indexes_without_deleting_files(
        rest_catalog, kind, same_commit):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    messages = _build(table, kind)
    private = _message_files(messages)
    updater = table.new_batch_write_builder().new_update()
    updated = updater.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [0], 'name': ['changed']}))
    if not same_commit:
        _commit(table, updated)
    before = table.snapshot_manager().get_latest_snapshot().id
    with pytest.raises(Exception, match='Global index source conflict'):
        _commit(table, messages + updated if same_commit else messages)
    assert table.snapshot_manager().get_latest_snapshot().id == before
    assert all(table.file_io.exists(_path(table, file)) for file in private)
    if not same_commit:
        assert _ids(table, table.new_read_builder().new_predicate_builder().equal('name', 'changed')) == [3]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_append_and_unrelated_column_changes_do_not_invalidate_staged_index(rest_catalog, kind):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    messages = _build(table, kind)
    _assert_index_source(_message_files(messages), 1, table.table_schema.id)
    updater = table.new_batch_write_builder().new_update()
    _commit(table, updater.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [0], 'id': pa.array([10], pa.int32())})))
    _append(table, [{'id': 6, 'name': 'a', 'pt': 0}])
    _commit(table, messages)
    assert _ids(table, table.new_read_builder().new_predicate_builder().equal('name', 'a')) == [1, 5, 6]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('method, literals, partitions', [
    ('in', [], set()), ('notIn', [], {(0,), (1,)}),
    ('in', [None, 0], {(0,)}), ('notIn', [None, 0], set()),
])
def test_partition_set_predicates_follow_java_null_semantics(rest_catalog, kind, method, literals, partitions):
    catalog, _ = rest_catalog
    table = _create(catalog, partitioned=True)
    _append(table, ROWS)
    from pypaimon.common.predicate import Predicate
    predicate = Predicate(method, 2, 'pt', literals)
    messages = _build(table, kind, partition_filter=predicate)
    assert {message.partition for message in python_messages(messages)} == partitions


@pytest.mark.execution_defaults
def test_authorized_index_operations_keep_empty_native_results(rest_catalog):
    from pypaimon.globalindex.drop_global_index import GlobalIndexDropper

    catalog, _ = rest_catalog
    table = _create(catalog).copy({'query-auth.enabled': 'true'})
    with patch('pypaimon.execution.native.write.native_index_build._native_table') as resolve:
        native = resolve.return_value.new_global_index_build_builder.return_value
        native.build.return_value = []
        assert GlobalIndexBuilder(table, 'name').build() == []
        native.build.assert_called_once_with()
    with patch('pypaimon.execution.native.table._native_table') as resolve:
        native = resolve.return_value.new_global_index_drop_builder.return_value
        native.build.return_value = []
        assert GlobalIndexDropper(table, 'name').build() == []
        native.build.assert_called_once_with()


@pytest.mark.execution_defaults
@pytest.mark.parametrize('kind', ['btree', 'bitmap', 'full-text'])
@pytest.mark.parametrize('restricted', [False, True])
def test_index_maintenance_authorizes_build_and_drop(rest_catalog, kind, restricted):
    catalog, server = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    catalog.alter_table(table.identifier, [SchemaChange.set_option('query-auth.enabled', 'true')])
    table = catalog.get_table(table.identifier)
    name = table.identifier.get_full_name()
    server.table_query_auth_store[name] = AuthTableQueryResponse()
    with patch.object(PythonGlobalIndexBuilder, '_build_sorted_index',
                      side_effect=AssertionError('unexpected Python index build')):
        if restricted:
            server.table_query_auth_store[name] = AuthTableQueryResponse(column_masking={'name': '{"name":"NULL"}'})
            with pytest.raises(RuntimeError, match='unrestricted'):
                table.create_global_index('name', index_type=kind)
            assert not table.latest_snapshot().index_manifest
            server.table_query_auth_store[name] = AuthTableQueryResponse()
        assert table.create_global_index('name', index_type=kind)
        assert table.latest_snapshot().index_manifest
        if restricted:
            server.table_query_auth_store[name] = AuthTableQueryResponse(column_masking={'name': '{"name":"NULL"}'})
            with pytest.raises(RuntimeError, match='unrestricted'):
                table.drop_global_index('name', index_type=kind)
            assert table.latest_snapshot().index_manifest
        else:
            assert table.drop_global_index('name', index_type=kind)
            assert not table.latest_snapshot().index_manifest


@pytest.mark.parametrize('restricted', [False, True])
@pytest.mark.execution_defaults
def test_build_error_does_not_retry_python_authorization(rest_catalog, restricted):
    from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse
    from pypaimon.catalog.catalog_exception import TableNoPermissionException

    catalog, server = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    table = table.copy({'query-auth.enabled': 'true'})
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        column_masking={'name': '{"name":"NULL"}'} if restricted else None)
    original = PythonGlobalIndexBuilder._build_sorted_index
    with patch('pypaimon.execution.native.write.native_index_build._native_table',
               side_effect=NotImplementedError('unsupported index authorization')) as native, \
            patch.object(PythonGlobalIndexBuilder, '_build_sorted_index', autospec=True, side_effect=original) as build:
        with pytest.raises(NotImplementedError, match='native.enabled=false'):
            GlobalIndexBuilder(table, 'name').build()
        native.assert_called_once()
        build.assert_not_called()
        table = _python_table(table).copy({'query-auth.enabled': 'true'})
        if restricted:
            with pytest.raises(TableNoPermissionException):
                GlobalIndexBuilder(table, 'name').build()
            build.assert_not_called()
        else:
            assert GlobalIndexBuilder(table, 'name').build()
            build.assert_called_once()


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('remove_all', [False, True])
def test_deleted_column_deltas_and_removed_source_ranges_reject_staged_index(
        rest_catalog, kind, remove_all):
    from pypaimon.execution.common.commit_message import CommitMessage

    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    updates = table.new_batch_write_builder().new_update().update_by_arrow_with_row_id(
        pa.table({'_ROW_ID': [0], 'name': ['changed']}))
    _commit(table, updates)
    messages = _build(table, kind)
    if remove_all:
        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.truncate_table()
        finally:
            commit.close()
    else:
        deletions = [CommitMessage(partition=message.partition, bucket=message.bucket, new_files=[],
                                   deleted_files=message.new_files) for message in python_messages(updates)]
        _commit(table, deletions)
    with pytest.raises(Exception, match='Global index (source|row ID existence) conflict'):
        _commit(table, messages)
    assert all(table.file_io.exists(_path(table, file)) for file in _message_files(messages))


@pytest.mark.parametrize('source', [b'DEIX', struct.pack('>iiq', 0x44454958, 1, 99)])
def test_malformed_or_future_index_source_is_rejected(rest_catalog, source):
    catalog, _ = rest_catalog
    table = _create(catalog)
    _append(table, ROWS)
    messages = python_messages(_build(table, 'btree'))
    for file in _message_files(messages):
        file.global_index_meta.source_meta = source
    with pytest.raises(Exception, match='source metadata|source snapshot'):
        _commit(table, messages)
    assert table.snapshot_manager().get_latest_snapshot().id == 1
    assert all(table.file_io.exists(_path(table, file)) for file in _message_files(messages))
