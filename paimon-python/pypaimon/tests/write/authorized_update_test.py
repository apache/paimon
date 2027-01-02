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

"""Read-based Native mutations require unrestricted REST table authorization."""

import json
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import unquote, urlparse
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from pypaimon import Schema
from pypaimon.execution.common.row_id import message_snapshot
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse, ErrorResponse
from pypaimon.catalog.catalog_exception import TableNoPermissionException
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.table.data_evolution_merge_into import WhenMatched, WhenNotMatched, source_col
from pypaimon.table.row.generic_row import GenericRow
from pypaimon_rust import ShardTableUpdator as RustShardTableUpdator


native = pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
_SCHEMA = pa.schema([('id', pa.int32()), ('value', pa.int32()), ('name', pa.string())])
_ROWS = [dict(id=1, value=10, name='a'), dict(id=2, value=20, name='b'), dict(id=3, value=30, name='c')]
_OPERATIONS = ['row-id', 'grouped', 'incremental', 'predicate', 'upsert', 'row-upsert',
               'row-delete', 'predicate-delete', 'shard', 'merge']


def _files(table, pattern='*'):
    root = Path(unquote(urlparse(table.table_path).path))
    assert root.is_dir(), table.table_path
    return set(root.rglob(pattern))


def _append(table, rows):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=_SCHEMA))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _table(catalog, deletion_vectors=True, partitioned=False, seed=True):
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        _SCHEMA, partition_keys=['name'] if partitioned else [], options={
            'query-auth.enabled': 'true', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
            'deletion-vectors.enabled': str(deletion_vectors).lower(),
        }), False)
    table = catalog.get_table('default.t')
    # Separate anchor files permit grouped updates of the same column.
    if seed:
        _append(table, _ROWS[:2])
        _append(table, _ROWS[2:])
    return table


def _rows(table):
    builder = table.new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan().splits()).sort_by('id').to_pylist()


def _native_only(stack, table):
    if isinstance(table, RustTable):
        for method in (
                'pypaimon.execution.python.write.table_update_by_row_id.'
                'PythonTableUpdateByRowId._load_existing_files_info',
                'pypaimon.execution.python.write.table_upsert_by_key.PythonTableUpsert._upsert_partition',
                'pypaimon.execution.python.write.table_delete.PythonTableDeleteByRowId._scan_anchor_ranges',
                'pypaimon.execution.python.write.table_update.ShardTableUpdator',
                'pypaimon.execution.python.write.merge_into._build_tables',
                'pypaimon.execution.python.read.table_read.PythonReader.to_arrow'):
            stack.enter_context(patch(method, side_effect=AssertionError('Python mutation fallback')))


def _operate(update, operation, stream=False, assignment=None):
    kwargs = {'commit_identifier': 27} if stream else {}
    if operation == 'row-id':
        return update.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [0], 'value': [11]}), **kwargs)
    if operation == 'grouped':
        return update.update_by_arrow_batches_with_row_id(iter([
            pa.table({'_ROW_ID': [0], 'value': [11]}), pa.table({'_ROW_ID': [2], 'value': [33]})]))
    if operation == 'incremental':
        updater = update.new_update_by_row_id(**kwargs)
        updater.update_columns(pa.table({'_ROW_ID': [0], 'value': [11]}), ['value'])
        return updater.update_columns(pa.table({'_ROW_ID': [1], 'name': ['B']}), ['name'])
    predicate = update.new_predicate_builder().equal('id', 1)
    if operation == 'predicate':
        assignment = assignment or (lambda batch: pc.add(batch['value'], 1))
        return update.update_by_predicate(predicate, {'value': assignment}, read_columns=['value'], **kwargs)
    if operation in ('upsert', 'row-upsert'):
        rows = [dict(id=1, value=11, name='A'), dict(id=4, value=40, name='d')]
        if operation == 'row-upsert':
            return update.upsert_by_key([
                GenericRow([row['id'], row['value'], row['name']], update.table.fields) for row in rows
            ], ['id'], **kwargs)
        return update.upsert_by_key(pa.Table.from_pylist(rows, schema=_SCHEMA), ['id'], **kwargs)
    if operation == 'row-delete':
        return update.delete_by_row_id([0, 0], **kwargs)
    if operation == 'predicate-delete':
        return update.delete_by_predicate(predicate, **kwargs)
    if operation == 'shard':
        update.with_update_type(['value'])
        update.with_read_projection(['id'])
        updater = update.new_shard_updator(0, 1)
        try:
            with updater.arrow_reader() as reader:
                for batch in reader:
                    updater.update_by_arrow_batch(pa.record_batch([pc.multiply(batch['id'], 100)], names=['value']))
            return updater.prepare_commit()
        finally:
            if isinstance(updater, RustShardTableUpdator):
                updater.close()
    if operation == 'merge':
        source = pa.Table.from_pylist([dict(id=1, value=11, name='A'), dict(id=4, value=40, name='d')],
                                      schema=_SCHEMA)
        assignment = assignment or (lambda batch: pc.add(batch['s.value'], 1))
        return update.merge_into(source, on=['id'], when_matched=[WhenMatched.update({'value': assignment})],
                                 when_not_matched=[WhenNotMatched('*')], **kwargs)
    raise AssertionError(operation)


def _expected(operation):
    rows = [dict(row) for row in _ROWS]
    if operation in ('row-delete', 'predicate-delete'):
        return rows[1:]
    if operation == 'shard':
        return [dict(row, value=row['id'] * 100) for row in rows]
    rows[0]['value'] = 12 if operation == 'merge' else 11
    if operation == 'grouped':
        rows[2]['value'] = 33
    if operation == 'incremental':
        rows[1]['name'] = 'B'
    if operation in ('upsert', 'row-upsert', 'merge'):
        rows.append(dict(id=4, value=40, name='d'))
        if operation != 'merge':
            rows[0]['name'] = 'A'
    return rows


@pytest.mark.parametrize('operation', _OPERATIONS)
def test_unrestricted_rest_updates_share_python_semantics(rest_catalog, operation):
    catalog, server = rest_catalog
    table = _table(catalog)
    builder = table.new_batch_write_builder()
    with patch.object(server, '_table_query_auth_handle', wraps=server._table_query_auth_handle) as authorize:
        with ExitStack() as stack:
            _native_only(stack, table)
            messages = _operate(builder.new_update(), operation)
        assert messages
        builder.new_commit().commit(messages)
        assert authorize.call_count >= 1
        assert any(json.loads(call.args[1]).get('select') is None for call in authorize.call_args_list)
    assert _rows(table) == _expected(operation)


@pytest.mark.parametrize('operation', ['update', 'delete'])
@pytest.mark.parametrize('policy', ['whole', 'denied', 'filter', 'mask'])
@pytest.mark.parametrize('metadata', ['_ROW_ID', '_SEQUENCE_NUMBER'])
def test_metadata_predicate_mutations_require_whole_table_authorization(
        rest_catalog, operation, policy, metadata):
    catalog, server = rest_catalog
    table = _table(catalog)
    read = table.new_read_builder().with_projection(_SCHEMA.names + [metadata])
    predicate = read.new_predicate_builder().equal(metadata, 0 if metadata == '_ROW_ID' else 1)
    builder = table.new_batch_write_builder()
    assignment = Mock(side_effect=lambda batch: pc.add(batch['value'], 1))
    before = _files(table)
    snapshot_id = table.snapshot_manager().get_latest_snapshot().id

    def mutate():
        update = builder.new_update()
        if operation == 'delete':
            return update.delete_by_predicate(predicate)
        return update.update_by_predicate(predicate, {'value': assignment}, read_columns=['value'])

    with ExitStack() as stack:
        authorize = stack.enter_context(
            patch.object(server, '_table_query_auth_handle', wraps=server._table_query_auth_handle)
            if policy == 'whole' else _restricted(server, table, policy))
        _native_only(stack, table)
        if policy == 'whole':
            messages = mutate()
            assert messages
        else:
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                mutate()
            assignment.assert_not_called()
            assert _files(table) == before
            assert table.snapshot_manager().get_latest_snapshot().id == snapshot_id
        assert authorize.call_count >= 1
        assert all(json.loads(call.args[1]).get('select') is None for call in authorize.call_args_list)
    if policy == 'whole':
        assert assignment.call_count == (1 if operation == 'update' else 0)
        builder.new_commit().commit(messages)
        matched = 1 if metadata == '_ROW_ID' else 2
        expected = ([dict(row, value=row['value'] + 1) for row in _ROWS[:matched]] + _ROWS[matched:]
                    if operation == 'update' else _ROWS[matched:])
        assert _rows(table) == expected


@pytest.mark.parametrize('operation', ['row-id', 'incremental', 'predicate', 'upsert', 'row-delete', 'merge'])
def test_stream_rest_updates_keep_commit_identifier(rest_catalog, operation):
    catalog, _ = rest_catalog
    table = _table(catalog)
    builder = table.new_stream_write_builder()
    with ExitStack() as stack:
        _native_only(stack, table)
        messages = _operate(builder.new_update(), operation, stream=True)
    commit = builder.new_commit()
    try:
        commit.commit(messages, 27)
    finally:
        commit.close()
    assert table.snapshot_manager().get_latest_snapshot().commit_identifier == 27
    assert _rows(table) == _expected(operation)


def _restricted(server, table, policy):
    if policy == 'denied':
        return patch.object(server, '_table_query_auth_handle', return_value=server._mock_response(
            ErrorResponse('TABLE', 't', 'SELECT denied', 403), 403))
    field = {'name': 'id', 'type': 'INT', 'index': 0}
    response = (AuthTableQueryResponse(filter=[json.dumps({
        'kind': 'LEAF', 'transform': {'name': 'FIELD_REF', 'fieldRef': field},
        'function': 'EQUAL', 'literals': [1]})]) if policy == 'filter' else
        AuthTableQueryResponse(column_masking={'name': json.dumps({'name': 'CONCAT', 'inputs': ['masked']})}))
    server.table_query_auth_store[table.identifier.get_full_name()] = response
    return patch.object(server, '_table_query_auth_handle', wraps=server._table_query_auth_handle)


def _new_update_executor(table, entrypoint):
    from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
    from pypaimon.execution.common.row_id import create_shard_update_execution

    builder = table.new_stream_write_builder() if entrypoint == 'stream' else table.new_batch_write_builder()
    if entrypoint == 'direct-update':
        return table._write.create_row_id_update(table, builder.commit_user, BATCH_COMMIT_IDENTIFIER, None)
    if entrypoint == 'direct-delete':
        return builder.new_update().delete_by_row_id([0])
    if entrypoint == 'direct-shard':
        return create_shard_update_execution(table, ['id'], ['value'], builder.commit_user, 0, 1)
    update = builder.new_update().with_update_type(['value'])
    update.with_read_projection(['id'])
    return update.new_shard_updator(0, 1)


@pytest.mark.parametrize('entrypoint', ['batch', 'stream', 'direct-shard', 'direct-update', 'direct-delete'])
@pytest.mark.parametrize('policy', ['denied', 'filter', 'mask'])
def test_update_authorization_precedes_io(rest_catalog, entrypoint, policy):
    catalog, server = rest_catalog
    table = _table(catalog, seed=False)
    before = _files(table)
    with ExitStack() as stack:
        authorize = stack.enter_context(_restricted(server, table, policy))
        if isinstance(table, RustTable):
            stack.enter_context(patch('pypaimon.execution.python.read.auth_support.authorize',
                                      side_effect=AssertionError('Python authorization ran')))
        snapshot = stack.enter_context(patch.object(table, 'snapshot_manager',
                                                    side_effect=AssertionError('Unauthorized snapshot read')))
        with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
            executor = _new_update_executor(table, entrypoint)
            if entrypoint == 'direct-delete':
                executor.delete([0])
        snapshot.assert_not_called()
        authorize.assert_called_once()
        assert json.loads(authorize.call_args.args[1]).get('select') is None
    assert _files(table) == before


@pytest.mark.parametrize('entrypoint,native_factory', [
    ('batch', 'shard_updator'), ('stream', 'shard_updator'),
    ('direct-shard', 'shard_updator'), ('direct-update', 'worker_update'),
    ('direct-delete', 'delete_by_row_id')])
@pytest.mark.execution_defaults
def test_preparation_permission_refusal_is_not_retried_in_python(rest_catalog, entrypoint, native_factory):
    catalog, server = rest_catalog
    table = _table(catalog, seed=False)
    failure = TableNoPermissionException(table.identifier)
    before = _files(table)
    with ExitStack() as stack:
        authorize = stack.enter_context(patch.object(
            server, '_table_query_auth_handle', wraps=server._table_query_auth_handle))
        native = stack.enter_context(patch(
            ('pypaimon_rust.BatchTableUpdate.' if entrypoint == 'direct-delete' else
             'pypaimon.execution.native.write.native_update.') + native_factory, side_effect=failure))
        python = [stack.enter_context(patch(
            'pypaimon.execution.python.write.' + name,
            side_effect=AssertionError('Permission refusal selected Python')))
            for name in ('table_update.ShardTableUpdator',
                         'table_update_by_row_id.PythonTableUpdateByRowId',
                         'table_delete.PythonTableDeleteByRowId')]
        snapshot = stack.enter_context(patch.object(table, 'snapshot_manager',
                                                    side_effect=AssertionError('Unauthorized snapshot read')))
        with pytest.raises(TableNoPermissionException) as raised:
            _new_update_executor(table, entrypoint)
        assert raised.value is failure
        native.assert_called_once()
        for factory in python:
            factory.assert_not_called()
        snapshot.assert_not_called()
        authorize.assert_not_called()
    assert _files(table) == before


@pytest.mark.parametrize('policy', ['denied', 'filter', 'mask'])
@pytest.mark.parametrize('operation', _OPERATIONS)
def test_restricted_target_refuses_before_callable_or_staging(rest_catalog, policy, operation):
    catalog, server = rest_catalog
    table = _table(catalog)
    before = _files(table)
    snapshot_id = table.snapshot_manager().get_latest_snapshot().id
    assignment = Mock(side_effect=AssertionError('assignment ran before authorization'))
    with _restricted(server, table, policy) as authorize:
        with ExitStack() as stack:
            _native_only(stack, table)
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                _operate(table.new_batch_write_builder().new_update(), operation, assignment=assignment)
        assert authorize.call_count >= 1
    assignment.assert_not_called()
    assert _files(table) == before
    assert table.snapshot_manager().get_latest_snapshot().id == snapshot_id


@pytest.mark.parametrize('operation', ['row-delete', 'predicate-delete'])
def test_authorized_delete_still_requires_deletion_vectors(rest_catalog, operation):
    catalog, _ = rest_catalog
    table = _table(catalog, deletion_vectors=False)
    before = _files(table)
    with pytest.raises(NotImplementedError, match='deletion-vectors.enabled'):
        _operate(table.new_batch_write_builder().new_update(), operation)
    assert _files(table) == before


@native
@pytest.mark.execution_defaults
def test_guarded_native_update_resolves_the_rest_table_instead_of_switching_to_python(rest_catalog):
    catalog, _ = rest_catalog
    table = _table(catalog)
    with patch.object(table, '_native') as native:
        update = table.new_batch_write_builder().with_commit_user('test').new_update().with_update_type(['value'])
    native.new_batch_write_builder.return_value.with_commit_user.assert_called_once_with('test')
    update._update.with_update_type.assert_called_once_with(['value'])


@pytest.mark.parametrize('policy', ['whole', 'denied', 'filter', 'mask'])
def test_partition_delete_optimization_keeps_whole_table_authorization(rest_catalog, policy):
    catalog, server = rest_catalog
    table = _table(catalog, partitioned=True)
    builder = table.new_batch_write_builder()
    predicate = builder.new_update().new_predicate_builder().equal('name', 'a')
    before = _files(table)
    with ExitStack() as stack:
        authorize = stack.enter_context(
            patch.object(server, '_table_query_auth_handle', wraps=server._table_query_auth_handle)
            if policy == 'whole' else _restricted(server, table, policy))
        _native_only(stack, table)
        if policy == 'whole':
            messages = builder.new_update().delete_by_predicate(predicate)
            assert messages
        else:
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                builder.new_update().delete_by_predicate(predicate)
            assert _files(table) == before
        assert authorize.call_count >= 1
    if policy == 'whole':
        builder.new_commit().commit(messages)
        assert _rows(table) == _ROWS[1:]


@pytest.mark.parametrize('policy', ['denied', 'filter', 'mask'])
def test_empty_target_merge_authorizes_before_insert_callable(rest_catalog, policy):
    catalog, server = rest_catalog
    table = _table(catalog, seed=False)
    assignment = Mock(side_effect=AssertionError('insert ran before target authorization'))
    source = pa.Table.from_pylist(_ROWS[:1], schema=_SCHEMA)
    before = _files(table)
    with _restricted(server, table, policy) as authorize:
        with ExitStack() as stack:
            _native_only(stack, table)
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                table.new_batch_write_builder().new_update().merge_into(
                    source, on=['id'], when_not_matched=[
                        WhenNotMatched({'value': assignment, 'name': 'insert'})])
        assert authorize.call_count >= 1
    assignment.assert_not_called()
    assert _files(table) == before
    assert table.snapshot_manager().get_latest_snapshot() is None


@native
@pytest.mark.execution_defaults
def test_native_update_uses_only_rust_authorization(rest_catalog):
    catalog, _ = rest_catalog
    table = _table(catalog)
    with patch('pypaimon.execution.python.catalog.catalog_environment.CatalogEnvironment.table_query_auth',
               side_effect=AssertionError('Python authorization')):
        from pypaimon_rust import BatchTableUpdate as RustBatchTableUpdate
        update = table.new_batch_write_builder().with_commit_user('test').new_update().with_update_type(['value'])
        assert isinstance(update._update, RustBatchTableUpdate)
        assert update.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [0], 'value': [11]}))


def test_unrestricted_empty_target_merge_evaluates_insert_in_rust_or_python(rest_catalog):
    catalog, _ = rest_catalog
    table = _table(catalog, seed=False)
    builder = table.new_batch_write_builder()
    source = pa.Table.from_pylist(_ROWS[:1], schema=_SCHEMA)
    assignment = Mock(side_effect=lambda batch: pc.add(batch['s.value'], 1))
    with ExitStack() as stack:
        _native_only(stack, table)
        messages = builder.new_update().merge_into(
            source, on=['id'], when_not_matched=[WhenNotMatched({'value': assignment, 'name': source_col('name')})])
    assert assignment.call_count == 1
    builder.new_commit().commit(messages)
    assert _rows(table) == [dict(id=1, value=11, name='a')]


@pytest.mark.parametrize('restricted_side,policy', [
    ('source', 'whole'), ('source', 'denied'), ('source', 'filter'), ('source', 'mask'),
    ('target', 'denied'), ('target', 'filter'), ('target', 'mask'),
])
def test_merge_keeps_source_and_target_grants_separate(rest_catalog, restricted_side, policy):
    catalog, server = rest_catalog
    table = _table(catalog)
    catalog.create_table('default.source', Schema.from_pyarrow_schema(_SCHEMA, options={
        'query-auth.enabled': 'true',
    }), False)
    source = catalog.get_table('default.source')
    _append(source, _ROWS[:1])
    assignment = Mock(side_effect=lambda batch: pc.add(batch['s.value'], 1))
    before = _files(table)
    original = server._table_query_auth_handle
    guarded = source if restricted_side == 'source' else table

    def authorization(method, data, identifier):
        if policy == 'denied' and identifier == guarded.identifier:
            return server._mock_response(ErrorResponse('TABLE', restricted_side, 'SELECT denied', 403), 403)
        return original(method, data, identifier)

    builder = table.new_batch_write_builder()
    with ExitStack() as stack:
        if policy in ('filter', 'mask'):
            stack.enter_context(_restricted(server, guarded, policy))
        authorize = stack.enter_context(
            patch.object(server, '_table_query_auth_handle', side_effect=authorization))
        _native_only(stack, table)
        if policy == 'whole':
            messages = builder.new_update().merge_into(
                source, on=['id'], when_matched=[WhenMatched.update({'value': assignment})])
            assert messages
        else:
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                builder.new_update().merge_into(
                    source, on=['id'], when_matched=[WhenMatched.update({'value': assignment})])
            assignment.assert_not_called()
            assert _files(table) == before
        assert any(call.args[2] == guarded.identifier for call in authorize.call_args_list)
    if policy == 'whole':
        assert assignment.call_count == 1
        builder.new_commit().commit(messages)
        assert _rows(table) == [dict(id=1, value=11, name='a')] + _ROWS[1:]


def test_authorized_update_keeps_physical_positions_after_deletion_vectors(rest_catalog):
    catalog, _ = rest_catalog
    table = _table(catalog)
    # Rows 1 and 2 share an anchor; deleting the first physical slot must not
    # shift the second slot when a column file is subsequently materialized.
    for operation in ('delete', 'update'):
        builder = table.new_batch_write_builder()
        with ExitStack() as stack:
            _native_only(stack, table)
            update = builder.new_update()
            messages = (update.delete_by_row_id([0]) if operation == 'delete' else
                        update.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [1], 'value': [22]})))
        builder.new_commit().commit(messages)
    assert _rows(table) == [dict(id=2, value=22, name='b'), _ROWS[2]]


def _blob_table(catalog):
    from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser

    fields = Schema.from_pyarrow_schema(_SCHEMA).fields + [DataField(3, 'payload', AtomicType('BLOB'))]
    catalog.create_table('default.t', Schema(fields, options={
        'query-auth.enabled': 'true', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        'blob.target-file-size': '32 B',
    }), False)
    table = catalog.get_table('default.t')
    schema = PyarrowFieldParser.from_paimon_schema(fields)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    original = [dict(row, payload=payload) for row, payload in zip(_ROWS, [b'a' * 40, b'b' * 60, None])]
    try:
        writer.write_arrow(pa.Table.from_pylist(original, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table, original


@pytest.mark.parametrize('column', ['value', 'payload'])
@pytest.mark.parametrize('policy', ['whole', 'mask'])
def test_authorized_blob_row_id_updates_preserve_untouched_payload_references(
        rest_catalog, column, policy):
    from pypaimon.table.row.blob import BlobDescriptor

    catalog, server = rest_catalog
    table, original = _blob_table(catalog)
    descriptors = _rows(table.copy({'blob-as-descriptor': 'true'}))
    assert BlobDescriptor.is_blob_descriptor(descriptors[0]['payload'])
    assert BlobDescriptor.is_blob_descriptor(descriptors[1]['payload'])
    data = pa.table({'_ROW_ID': [0], column: pa.array(
        [b'changed' * 15] if column == 'payload' else [111],
        type=pa.large_binary() if column == 'payload' else pa.int32())})
    builder = table.new_batch_write_builder()
    before = _files(table)
    with ExitStack() as stack:
        if policy == 'mask':
            stack.enter_context(_restricted(server, table, policy))
        _native_only(stack, table)
        if policy == 'mask':
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                builder.new_update().update_by_arrow_with_row_id(data)
            assert _files(table) == before
            return
        messages = builder.new_update().update_by_arrow_with_row_id(data)
    builder.new_commit().commit(messages)
    expected = [dict(row) for row in original]
    expected[0][column] = b'changed' * 15 if column == 'payload' else 111
    assert _rows(table) == expected
    after = _rows(table.copy({'blob-as-descriptor': 'true'}))
    assert after[1]['payload'] == descriptors[1]['payload']
    if column == 'value':
        assert [row['payload'] for row in after] == [row['payload'] for row in descriptors]
    else:
        assert after[0]['payload'] != descriptors[0]['payload']


def _merge_source_view(catalog, view):
    catalog.create_table('default.source', Schema.from_pyarrow_schema(_SCHEMA, options={
        'query-auth.enabled': 'true',
    }), False)
    source = catalog.get_table('default.source')
    captured_empty = source.copy_with_snapshot(None, full_scan=True)
    _append(source, [dict(id=1, value=11, name='source-old')])
    first = source.snapshot_manager().get_latest_snapshot()
    if view == 'snapshot-id':
        selected = source.copy({'scan.snapshot-id': str(first.id)})
    elif view == 'captured':
        selected = source.copy_with_snapshot(first, full_scan=True)
    elif view == 'captured-empty':
        selected = captured_empty
    else:
        assert view == 'loaded-branch'
        catalog.create_tag(source.identifier, 'first', first.id)
        catalog.create_branch(source.identifier, 'dev', tag_name='first')
        selected = catalog.get_table('default.source$branch_dev')
    _append(source, [dict(id=4, value=40, name='source-latest')])
    return selected


@pytest.mark.parametrize('view', ['snapshot-id', 'captured', 'captured-empty', 'loaded-branch'])
def test_authorized_merge_keeps_selected_source_view(rest_catalog, view):
    from urllib.parse import unquote

    catalog, server = rest_catalog
    table = _table(catalog)
    source = _merge_source_view(catalog, view)
    builder = table.new_batch_write_builder()
    with patch.object(server, '_route_request', wraps=server._route_request) as requests:
        with ExitStack() as stack:
            _native_only(stack, table)
            messages = builder.new_update().merge_into(
                source, on=['id'], when_matched=[WhenMatched.update({'value': source_col('value')})],
                when_not_matched=[WhenNotMatched('*')])
        expected_path = '/source$branch_dev/auth' if view == 'loaded-branch' else '/source/auth'
        assert any(unquote(call.args[1]).endswith(expected_path) for call in requests.call_args_list)
    if view == 'captured-empty':
        assert messages == []
        assert _rows(table) == _ROWS
    else:
        assert messages
        builder.new_commit().commit(messages)
        assert _rows(table) == [dict(id=1, value=11, name='a')] + _ROWS[1:]


@pytest.mark.parametrize('policy', ['denied', 'mask'])
def test_authorized_merge_branch_source_checks_its_own_grant(rest_catalog, policy):
    from urllib.parse import unquote

    catalog, server = rest_catalog
    table = _table(catalog)
    source = _merge_source_view(catalog, 'loaded-branch')
    before = _files(table)
    assignment = Mock(side_effect=AssertionError('branch source was read without authorization'))
    original = server._table_query_auth_handle

    def authorize(method, data, identifier):
        # RESTCatalogServer resolves branch metadata before passing the base
        # identifier here. Verify the branch-bearing HTTP path separately.
        if identifier.get_full_name() == 'default.source':
            if policy == 'denied':
                return server._mock_response(ErrorResponse('TABLE', 'source', 'SELECT denied', 403), 403)
            return server._mock_response(AuthTableQueryResponse(column_masking={
                'name': json.dumps({'name': 'CONCAT', 'inputs': ['masked']})}), 200)
        return original(method, data, identifier)

    with patch.object(server, '_table_query_auth_handle', side_effect=authorize), \
            patch.object(server, '_route_request', wraps=server._route_request) as requests:
        with ExitStack() as stack:
            _native_only(stack, table)
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                table.new_batch_write_builder().new_update().merge_into(
                    source, on=['id'], when_matched=[WhenMatched.update({'value': assignment})])
        assert any(unquote(call.args[1]).endswith('/source$branch_dev/auth')
                   for call in requests.call_args_list)
    assignment.assert_not_called()
    assert _files(table) == before


@pytest.mark.parametrize('policy', ['whole', 'denied', 'filter', 'mask'])
@pytest.mark.parametrize('operation', [
    'row-id', 'predicate', 'predicate-delete', 'shard', 'matched-merge', 'upsert', 'row-upsert', 'merge'])
def test_historical_schema_updates_keep_whole_table_authorization(
        rest_catalog, policy, operation):
    from pypaimon.schema.data_types import AtomicType
    from pypaimon.schema.schema_change import SchemaChange

    catalog, server = rest_catalog
    original = _table(catalog)
    snapshot = original.snapshot_manager().get_snapshot_by_id(1)
    catalog.alter_table('default.t', [SchemaChange.add_column('extra', AtomicType('INT'))])
    latest = catalog.get_table('default.t')
    historical = latest.copy({'scan.snapshot-id': str(snapshot.id), 'query-auth.enabled': 'on'})
    historical = historical.copy_with_snapshot(snapshot, full_scan=True)
    assert historical.table_schema.id != latest.table_schema.id
    before = _files(latest)
    builder = historical.new_batch_write_builder()
    assignment = Mock(side_effect=lambda batch: pc.add(batch['s.value'], 1))

    def operate():
        if operation != 'matched-merge':
            return _operate(builder.new_update(), operation, assignment=assignment if operation == 'merge' else None)
        return builder.new_update().merge_into(
            pa.Table.from_pylist(_ROWS[:1], schema=_SCHEMA), on=['id'], when_matched=[
                WhenMatched.update({'value': assignment})])

    with ExitStack() as stack:
        authorize = stack.enter_context(
            patch.object(server, '_table_query_auth_handle', wraps=server._table_query_auth_handle)
            if policy == 'whole' else _restricted(server, historical, policy))
        _native_only(stack, historical)
        if policy == 'whole':
            messages = operate()
            assert messages
            assert all(message_snapshot(message) in (None, snapshot.id) for message in messages)
            assert any(message_snapshot(message) == snapshot.id for message in messages)
            if operation in ('upsert', 'row-upsert', 'merge'):
                assert any(message_snapshot(message) is None for message in messages)
        else:
            with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|restrict|[Mm]ask|query.auth'):
                operate()
            assignment.assert_not_called()
            assert _files(latest) == before
        assert authorize.call_count >= 1
        assert all(json.loads(call.args[1]).get('select') is None for call in authorize.call_args_list)
    if policy == 'whole':
        latest.new_batch_write_builder().new_commit().commit(messages)
        expected = [dict(row, extra=None) for row in _ROWS]
        if operation == 'predicate-delete':
            expected.pop(0)
        else:
            expected[0]['value'] = 100 if operation == 'shard' else 12 if operation == 'merge' else 11
            if operation == 'shard':
                expected[1]['value'] = 200
            if operation in ('upsert', 'row-upsert', 'merge'):
                expected.append(dict(id=4, value=40, name='d', extra=None))
                if operation != 'merge':
                    expected[0]['name'] = 'A'
        assert _rows(latest) == expected
