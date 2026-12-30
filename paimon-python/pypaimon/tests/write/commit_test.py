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

from unittest.mock import Mock, patch

import sys

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
from pypaimon.execution.native.write.commit import NativeTableCommit
from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.options.options import Options
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.write.commit_message import CommitMessage
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.write.native_commit import (
    create_native_commit,
    validate_file_store_messages,
)
from pypaimon.write.table_write import StreamTableWrite


def requires_native(test):
    test = pytest.mark.execution_defaults(test)
    return pytest.mark.skipif(
        not native_runtime_available(), reason='pypaimon-rust not installed')(test)


def _table(tmp_path, mode='append', backend='filesystem', catalog=None, data_directory=None):
    options = {'warehouse': str(tmp_path / 'warehouse')}
    if backend == 'jdbc':
        options.update({'metastore': 'jdbc',
                        'uri': 'jdbc:sqlite:' + str(tmp_path / 'catalog.db')})
    if catalog is None:
        catalog = CatalogFactory.create(options)
        catalog.create_database('default', True)
    options = {'file.format': 'parquet'}
    if data_directory is not None:
        options['data-file.path-directory'] = str(data_directory)
    if mode == 'pk':
        options['bucket'] = '1'
    elif mode in ('de', 'dv'):
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})
    if mode == 'dv':
        options['deletion-vectors.enabled'] = 'true'
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('pt', pa.string())]),
        options=options, primary_keys=['id'] if mode == 'pk' else [],
        partition_keys=[] if mode in ('pk', 'unpartitioned') else ['pt']), False)
    table = catalog.get_table('default.t')
    if backend == 'path':
        from pypaimon.table.table import Table
        table = Table.from_path(table.table_path)
    return table


def _prepare(builder, rows, identifier=None):
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.Table.from_pylist(
            rows, schema=pa.schema([('id', pa.int64()), ('pt', pa.string())])))
        return writer.prepare_commit() if identifier is None else writer.prepare_commit(identifier)
    finally:
        writer.close()


def _rows(table):
    builder = table.new_read_builder()
    return sorted(builder.new_read().to_arrow(
        builder.new_scan().plan().splits()).to_pylist(), key=lambda row: row['id'])


def _must_not_fallback(commit, method='commit'):
    return patch('pypaimon.execution.python.write.file_store_commit.'
                 'FileStoreCommit.' + method,
                 side_effect=AssertionError('Python fallback'))


@requires_native
def test_bulk_filter_keeps_original_messages_and_respects_overrides(tmp_path):
    from pypaimon.execution.native.write.native_commit import _PreparedMessage, to_native_commit_messages
    from pypaimon.write.table_commit import messages_for_commit

    table = _table(tmp_path)
    message, = _prepare(table.new_batch_write_builder(), [{'id': 1, 'pt': 'a'}])
    native, = to_native_commit_messages(table, [CommitMessage(message.partition, 0, [])])
    empty = _PreparedMessage.from_native(table, native)
    with patch.object(_PreparedMessage, 'is_empty', side_effect=AssertionError('per-message call')):
        filtered = messages_for_commit(table, [empty, message])
        assert len(filtered) == 1 and filtered[0] is message
        assert messages_for_commit(table, filtered) is filtered
    with patch.object(message, 'is_empty', return_value=True) as overridden:
        assert messages_for_commit(table, [message, empty]) == []
        overridden.assert_called_once_with()


@requires_native
@pytest.mark.parametrize("transport", ["direct", "pickle", "inspect"])
def test_commit_rejects_a_different_partition_directory(tmp_path, transport):
    import pickle

    target = _table(tmp_path)
    source = target.copy({"partition.default-name": "other"})
    messages = _prepare(source.new_batch_write_builder(), [{"id": 1, "pt": None}])
    if transport == "inspect":
        assert messages[0].new_files
    if transport != "direct":
        messages = pickle.loads(pickle.dumps(messages))
    with pytest.raises(ValueError, match="different.*path"):
        target.new_batch_write_builder().new_commit().commit(messages)
    assert target.latest_snapshot() is None
    source.new_batch_write_builder().new_commit().commit(messages)
    assert _rows(source) == [{"id": 1, "pt": None}]


@requires_native
@pytest.mark.parametrize("transport", ["direct", "pickle", "inspect"])
def test_commit_accepts_equivalent_file_uris(tmp_path, transport):
    import pickle
    from pathlib import Path
    from pypaimon.table.table import Table

    uri = Path(_table(tmp_path).location()).as_uri()
    source = Table.from_path(uri)
    target = Table.from_path(uri.replace("file:///", "file:/", 1))
    rows = [{"id": 3, "pt": "a"}]
    messages = _prepare(source.new_batch_write_builder(), rows)
    if transport == "inspect":
        assert messages[0].new_files
    if transport != "direct":
        messages = pickle.loads(pickle.dumps(messages))
    target.new_batch_write_builder().new_commit().commit(messages)
    assert _rows(target) == rows


@requires_native
@pytest.mark.parametrize("inspect_files", [False, True])
def test_shared_data_directory_does_not_allow_cross_table_commits(tmp_path, inspect_files):
    import pickle

    source, target = [_table(tmp_path / name, data_directory=tmp_path / 'shared') for name in ('src', 'dst')]
    rows = [{'id': 3, 'pt': 'a'}]
    messages = _prepare(source.new_batch_write_builder(), rows)
    if inspect_files:
        assert messages[0].new_files
    transported = pickle.loads(pickle.dumps(messages))
    with pytest.raises(ValueError, match='different table'):
        target.new_batch_write_builder().new_commit().commit(transported)
    assert target.latest_snapshot() is None
    source.new_batch_write_builder().new_commit().commit(transported)
    assert _rows(source) == rows


@requires_native
@pytest.mark.parametrize("transport", ["direct", "before", "after"])
def test_inspecting_index_only_commit_keeps_origin(tmp_path, transport):
    import pickle

    source, target = [_table(tmp_path / name, mode='dv') for name in ('src', 'dst')]
    rows = [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'a'}]
    for table in (source, target):
        builder = table.new_batch_write_builder()
        builder.new_commit().commit(_prepare(builder, rows))
    messages = source.new_batch_write_builder().new_update().delete_by_row_id([0])
    if transport == "before":
        messages = pickle.loads(pickle.dumps(messages))
    assert messages[0].index_adds and not messages[0].new_files
    if transport == "after":
        messages = pickle.loads(pickle.dumps(messages))
    with pytest.raises(ValueError, match='different table'):
        target.new_batch_write_builder().new_commit().commit(messages)
    assert target.latest_snapshot().id == 1
    assert _rows(target) == rows
    source.new_batch_write_builder().new_commit().commit(messages)
    assert _rows(source) == rows[1:]


@requires_native
def test_commit_keeps_prepared_messages_until_access(tmp_path):
    import pickle
    from pypaimon.execution.native.write import native_commit

    table = _table(tmp_path)
    messages = _prepare(table.new_batch_write_builder(), [{'id': 1, 'pt': 'a'}])
    commit = table.new_batch_write_builder().new_commit()
    try:
        with patch('pypaimon.execution.common.commit_rows.serialize_commit_message',
                   side_effect=AssertionError('serialized')), \
                patch('pypaimon.write.commit_message_serializer.deserialize_commit_message',
                      side_effect=AssertionError('decoded')):
            from pypaimon.write.commit_message_serializer import serialize_commit_message
            assert serialize_commit_message(messages[0], table.partition_keys_fields) == messages[0]._native.serialize()
            assert messages[0].partition == ('a',)
            assert messages[0].bucket == 0
            assert not messages[0].is_empty()
            assert messages[0].written_files()
            with patch('pypaimon.table.row.generic_row.GenericRowDeserializer.from_bytes',
                       side_effect=AssertionError('decoded partition during transport')):
                transported = pickle.loads(pickle.dumps(messages))
                assert messages[0]._native is not None
                assert transported[0]._native is not None
                assert transported[0]._table is None
                assert native_commit.to_native_commit_messages(table, transported) == [transported[0]._native]
            target = _table(tmp_path / 'other')
            with pytest.raises(ValueError, match='different table'):
                native_commit.to_native_commit_messages(target, transported)
            other = target.new_batch_write_builder().new_commit()
            try:
                with pytest.raises(ValueError, match='different table'):
                    other.commit(messages)
            finally:
                other.close()
            commit.commit(transported)
    finally:
        commit.close()

    message = pickle.loads(pickle.dumps(messages[0]))
    assert message.partition == messages[0].partition
    assert message.new_files[0].row_count == 1
    assert message._native is None
    message.new_files[0].file_path = '/wrong/path'
    message = pickle.loads(pickle.dumps(message))
    assert message.new_files[0].file_path == '/wrong/path'
    with pytest.raises(NotImplementedError, match='non-canonical'):
        native_commit.to_native_commit_messages(table, [message])


@requires_native
def test_inspected_commit_reuses_serialized_partition_for_target_and_files(tmp_path):
    import pickle
    from pypaimon.execution.native.metadata import RustTablePaths
    from pypaimon.execution.native.write import native_commit

    table = _table(tmp_path)
    [message] = _prepare(table.new_batch_write_builder(), [{"id": 1, "pt": "a/b"}])
    assert message.new_files
    message = pickle.loads(pickle.dumps(message))
    with patch.object(RustTablePaths, '_partition_bytes', side_effect=AssertionError('re-encoded partition')), \
            patch.object(native_commit, '_native_bucket_path', wraps=native_commit._native_bucket_path) as bucket:
        [native] = native_commit.to_native_commit_messages(table, [message])
        bucket.assert_called_once_with(table, native)
        message.new_files[0].file_path = '/other/data.parquet'
        with pytest.raises(NotImplementedError, match='non-canonical'):
            native_commit.to_native_commit_messages(table, [message])


@requires_native
def test_transported_partition_cannot_commit_to_unpartitioned_table_with_same_bucket_path(tmp_path):
    import pickle

    source = _table(tmp_path)
    messages = _prepare(source.new_batch_write_builder(), [{'id': 1, 'pt': 'a'}])
    transported = pickle.loads(pickle.dumps(messages))
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'other')})
    catalog.create_database('default', True)
    options = {'data-file.path-directory': source.location() + '/pt=a'}
    catalog.create_table('default.target', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('pt', pa.string())]), options=options), False)
    target = catalog.get_table('default.target')
    assert target.path_factory().bucket_path((), 0, True) == source.path_factory().bucket_path(('a',), 0, True)
    commit = target.new_batch_write_builder().new_commit()
    try:
        with pytest.raises(ValueError, match='different table'):
            commit.commit(transported)
    finally:
        commit.close()
    assert target.latest_snapshot() is None


@requires_native
def test_commit_increment_metadata_matches_v14(tmp_path):
    from dataclasses import replace
    from pypaimon_rust import CommitMessage as NativeMessage
    from pypaimon.execution.native.write.native_commit import from_native_commit_messages
    from pypaimon.tests.commit_message_serializer_test import _JAVA_RICH_INDEXED
    from pypaimon.write.commit_message_serializer import deserialize_commit_message, serialize_commit_message

    table = _table(tmp_path, 'unpartitioned')
    prepared, = _prepare(table.new_batch_write_builder(), [{'id': 1, 'pt': 'a'}])
    file, = prepared.new_files
    message = deserialize_commit_message(_JAVA_RICH_INDEXED, [])
    for field in ('new_files', 'deleted_files', 'changelog_files',
                  'compact_before', 'compact_after', 'compact_changelog_files'):
        setattr(message, field, [replace(file, file_name=field + '.parquet')])
    entry, = message.index_adds
    for field in ('index_deletes', 'compact_index_adds', 'compact_index_deletes'):
        index = replace(entry.index_file, file_name=field)
        setattr(message, field, [replace(entry, kind=int(field.endswith('deletes')), index_file=index)])

    body = serialize_commit_message(message, [])
    native = Mock(wraps=NativeMessage.deserialize(body))
    native.serialize.side_effect = AssertionError('reading metadata should not serialize the message')
    converted, = from_native_commit_messages(table, [native])
    from pypaimon.execution.native.write.native_commit import to_native_commit_messages
    assert converted._added_index_count() == converted._deleted_index_count() == 1
    assert to_native_commit_messages(table, [converted])[0] is native
    assert converted.index_adds == message.index_adds
    assert converted.compact_index_deletes == message.compact_index_deletes
    assert serialize_commit_message(converted, []) == body


@requires_native
def test_native_commit_rebuilds_python_and_edited_messages_with_java_v14(tmp_path):
    from pypaimon.execution.native.write.native_commit import to_native_commit_messages
    from pypaimon.tests.commit_message_serializer_test import _JAVA_RICH_INDEXED
    from pypaimon.write.commit_message_serializer import deserialize_commit_message, serialize_commit_message

    table = _table(tmp_path, 'unpartitioned')
    message, = _prepare(table.new_batch_write_builder(), [{'id': 1, 'pt': 'a'}])
    file, = message.new_files
    message.deleted_files = [file]
    message.changelog_files = [file]
    indexed = deserialize_commit_message(_JAVA_RICH_INDEXED, [])
    message.index_adds = indexed.index_adds
    message.index_deletes = message.index_adds
    message.check_from_snapshot = 7
    message.total_buckets = 5
    with patch.dict(sys.modules, {'pypaimon.execution.python.write.commit_message_serializer': None}):
        imported, rebuilt = to_native_commit_messages(table, [indexed, message], conflict_check=True)
        assert imported.serialize() == _JAVA_RICH_INDEXED
        assert rebuilt.serialize() == serialize_commit_message(message, [])
    assert rebuilt.total_buckets() == 5
    assert rebuilt.check_from_snapshot() == 7


def _seed(table):
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    try:
        commit.commit(_prepare(builder, [
            {'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}, {'id': 3, 'pt': None}]))
    finally:
        commit.close()


@pytest.mark.execution_defaults
def test_commit_is_default_and_can_be_disabled():
    assert Options({}).get(CatalogOptions.NATIVE_ENABLED) == (sys.version_info >= (3, 10))
    assert not Options({'native.enabled': 'false'}).get(CatalogOptions.NATIVE_ENABLED)


@pytest.mark.parametrize('backend', ['filesystem', 'path', 'jdbc'])
@pytest.mark.execution_defaults
def test_commit_follows_table_backend(tmp_path, backend):
    table = _table(tmp_path, backend=backend)
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    try:
        commit.commit(_prepare(builder, [{'id': 1, 'pt': 'a'}]))
        assert isinstance(commit._execution, NativeTableCommit) == isinstance(table, RustTable)
        assert _rows(table) == [{'id': 1, 'pt': 'a'}]
    finally:
        commit.close()


def test_overwrite_builder_api_is_batch_only(tmp_path):
    table = _table(tmp_path)
    batch = table.new_batch_write_builder()
    assert batch.overwrite({'pt': 'a'}) is batch
    assert batch.static_partition == {'pt': 'a'}
    stream = table.new_stream_write_builder()
    with pytest.raises(AttributeError):
        stream.overwrite({'pt': 'a'})
    with pytest.raises(TypeError):
        StreamTableWrite(table, stream.commit_user, {'pt': 'a'})


@requires_native
@pytest.mark.parametrize('mode', ['append', 'pk'])
def test_batch_roundtrip_preserves_identity(tmp_path, rest_client, mode):
    table = _table(tmp_path, mode, catalog=rest_client)
    builder = table.new_batch_write_builder()
    rows = [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': None}]
    messages = _prepare(builder, rows)
    commit = builder.new_commit()
    try:
        with _must_not_fallback(commit):
            commit.commit(messages)
        snapshot = table.snapshot_manager().get_latest_snapshot()
        assert snapshot.commit_user == builder.commit_user
        assert snapshot.commit_identifier == BATCH_COMMIT_IDENTIFIER
        assert _rows(table) == rows
        with pytest.raises(RuntimeError, match='one-time'):
            commit.commit(messages)
    finally:
        commit.close()


@requires_native
def test_native_commit_sends_captured_uuid(tmp_path, rest_catalog):
    import json

    catalog, server = rest_catalog
    table = _table(tmp_path, catalog=catalog)
    expected = table.uuid()
    builder = table.new_batch_write_builder()
    messages = _prepare(builder, [{'id': 1, 'pt': 'a'}])
    commit = builder.new_commit()
    try:
        with patch.object(server, '_table_commit_handle', wraps=server._table_commit_handle) as publish:
            commit.commit(messages)
        assert json.loads(publish.call_args.args[1])['tableId'] == expected
    finally:
        commit.close()


@requires_native
def test_stream_reuses_commit_user_and_identifiers(tmp_path, rest_client):
    table = _table(tmp_path, catalog=rest_client)
    builder = table.new_stream_write_builder()
    commit = builder.new_commit()
    try:
        with _must_not_fallback(commit):
            for identifier in (7, 8):
                commit.commit(_prepare(builder, [{'id': identifier, 'pt': None}], identifier), identifier)
                snapshot = table.snapshot_manager().get_latest_snapshot()
                assert snapshot.commit_user == builder.commit_user
                assert snapshot.commit_identifier == identifier
        assert _rows(table) == [{'id': 7, 'pt': None}, {'id': 8, 'pt': None}]
    finally:
        commit.close()


@requires_native
@pytest.mark.parametrize('mode,dynamic,spec', [
    ('append', True, {'pt': 'ignored'}),
    ('append', False, {'pt': 'a'}),
    ('pk', True, {}),
    ('unpartitioned', True, {}),
])
def test_overwrite_replaces_only_target_rows(
        tmp_path, rest_client, mode, dynamic, spec):
    table = _table(tmp_path, mode, catalog=rest_client).copy({
        'dynamic-partition-overwrite': str(dynamic).lower(), 'commit.user-prefix': 'python'})
    _seed(table)
    builder = table.new_batch_write_builder().overwrite(spec)
    commit = builder.new_commit()
    try:
        messages = _prepare(builder, [{'id': 4, 'pt': 'a'}])
        with _must_not_fallback(commit, 'overwrite'):
            commit.commit(messages)
        expected = [{'id': 4, 'pt': 'a'}]
        if table.partition_keys:
            expected = [{'id': 2, 'pt': 'b'}, {'id': 3, 'pt': None}] + expected
        assert _rows(table) == expected
        snapshot = table.snapshot_manager().get_latest_snapshot()
        assert snapshot.commit_user == builder.commit_user
        assert snapshot.commit_identifier == BATCH_COMMIT_IDENTIFIER
        assert snapshot.commit_kind == 'OVERWRITE'
        with pytest.raises(RuntimeError, match='one-time'):
            commit.commit(messages)
    finally:
        commit.close()


@requires_native
@pytest.mark.parametrize('mode,dynamic,spec,remaining', [
    ('append', True, {}, [1, 2, 3]),
    ('append', False, {'pt': 'a'}, [2, 3]),
    ('append', False, {'pt': None}, [1, 2]),
    ('append', False, {'pt': '__DEFAULT_PARTITION__'}, [1, 2]),
    ('append', False, {}, []),
    ('unpartitioned', True, {}, []),
    ('pk', True, {}, []),
])
def test_empty_overwrite_semantics(
        tmp_path, rest_client, mode, dynamic, spec, remaining):
    table = _table(tmp_path, mode, catalog=rest_client).copy({
        'dynamic-partition-overwrite': str(dynamic).lower()})
    _seed(table)
    builder = table.new_batch_write_builder().overwrite(spec)
    commit = builder.new_commit()
    try:
        with _must_not_fallback(commit, 'overwrite'):
            commit.commit([])
        assert [row['id'] for row in _rows(table)] == remaining
        snapshot = table.snapshot_manager().get_latest_snapshot()
        if remaining == [1, 2, 3]:
            assert snapshot.id == 1
        else:
            assert snapshot.id == 2
            assert snapshot.commit_user == builder.commit_user
            assert snapshot.commit_kind == 'OVERWRITE'
    finally:
        commit.close()


@requires_native
@pytest.mark.parametrize('value', ['off', '0', ' false '])
def test_overwrite_normalizes_python_boolean_option(tmp_path, rest_client, value):
    table = _table(tmp_path, catalog=rest_client).copy({
        'dynamic-partition-overwrite': value, 'snapshot.ignore-empty-commit': value})
    _seed(table)
    commit = table.new_batch_write_builder().overwrite({'pt': 'a'}).new_commit()
    try:
        with _must_not_fallback(commit, 'overwrite'):
            commit.commit([])
        assert [row['id'] for row in _rows(table)] == [2, 3]
    finally:
        commit.close()


@pytest.mark.parametrize('case', ['unpartitioned', 'static-empty', 'static-missing', 'dynamic-empty'])
def test_empty_overwrite_records_java_snapshot(tmp_path, rest_client, case):
    if isinstance(rest_client, RustCatalog) and not native_runtime_available():
        pytest.skip('pypaimon-rust not installed')
    table = _table(tmp_path, 'unpartitioned' if case == 'unpartitioned' else 'append',
                   catalog=rest_client).copy({
                       'dynamic-partition-overwrite': str(case == 'dynamic-empty').lower(),
                   })
    if case == 'static-missing':
        _seed(table)
    builder = table.new_batch_write_builder().overwrite(
        {'pt': 'missing'} if case.startswith('static') else {})
    commit = builder.new_commit()
    try:
        if isinstance(rest_client, RustCatalog):
            with _must_not_fallback(commit, 'overwrite'):
                commit.commit([])
        else:
            commit.commit([])
        snapshot = table.snapshot_manager().get_latest_snapshot()
        if case == 'dynamic-empty':
            assert snapshot is None
        else:
            assert snapshot.id == (2 if case == 'static-missing' else 1)
            assert snapshot.commit_user == builder.commit_user
            assert snapshot.commit_kind == 'OVERWRITE'
            assert snapshot.total_record_count == (3 if case == 'static-missing' else 0)
        assert [row['id'] for row in _rows(table)] == ([1, 2, 3] if case == 'static-missing' else [])
    finally:
        commit.close()


@requires_native
@pytest.mark.parametrize('mode', ['batch', 'stream'])
@pytest.mark.parametrize('ignore', [True, False])
def test_only_batch_commits_honor_ignore_empty(
        tmp_path, rest_client, mode, ignore):
    table = _table(tmp_path, catalog=rest_client).copy({
        'snapshot.ignore-empty-commit': str(ignore).lower()})
    commit = getattr(table, 'new_' + mode + '_write_builder')().new_commit()
    try:
        with _must_not_fallback(commit):
            if mode == 'batch':
                commit.commit([])
            else:
                commit.commit([], 7)
        snapshot = table.snapshot_manager().get_latest_snapshot()
        if mode == 'batch' and ignore:
            assert snapshot is None
        else:
            assert snapshot.commit_identifier == (BATCH_COMMIT_IDENTIFIER if mode == 'batch' else 7)
            assert snapshot.total_record_count == 0
    finally:
        commit.close()


@requires_native
@pytest.mark.parametrize('overwrite', [False, True])
def test_abort_removes_uncommitted_files(tmp_path, rest_client, overwrite):
    table = _table(tmp_path, catalog=rest_client)
    builder = table.new_batch_write_builder()
    if overwrite:
        builder.overwrite()
    messages = _prepare(builder, [{'id': 1, 'pt': None}])
    files = list(tmp_path.rglob('data-*.parquet'))
    assert files
    commit = builder.new_commit()
    try:
        with patch('pypaimon.execution.python.write.file_store_commit.'
                   'FileStoreCommit.abort',
                   side_effect=AssertionError('Python fallback')):
            commit.abort(messages)
        assert not any(path.exists() for path in files)
        assert table.snapshot_manager().get_latest_snapshot() is None
    finally:
        commit.close()


@requires_native
@pytest.mark.parametrize('serialized', [False, True])
def test_python_written_escaped_partition_supports_native_abort(
        tmp_path, rest_client, serialized):
    from pypaimon.write.commit_message_serializer import deserialize_commit_message, serialize_commit_message

    table = _table(tmp_path, catalog=rest_client)
    builder = table.new_batch_write_builder()
    messages = _prepare(builder, [{'id': 1, 'pt': 'a/b'}])
    file = messages[0].new_files[0]
    assert table.file_io.exists(file.file_path)
    assert '/pt=a%2Fb/' in file.file_path
    if serialized:
        messages = [deserialize_commit_message(serialize_commit_message(message, table.partition_keys_fields),
                                               table.partition_keys_fields) for message in messages]
    validate_file_store_messages(table, messages)

    commit = builder.new_commit()
    try:
        with patch('pypaimon.execution.python.write.file_store_commit.'
                   'FileStoreCommit.abort',
                   side_effect=AssertionError('Python fallback')):
            commit.abort(messages)
        assert not table.file_io.exists(file.file_path)
        assert table.snapshot_manager().get_latest_snapshot() is None
    finally:
        commit.close()


@pytest.mark.parametrize('failure', ['construction', 'conversion'])
@pytest.mark.execution_defaults
def test_commit_preparation_error_does_not_publish(tmp_path, failure):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    messages = _prepare(builder, [{'id': 1, 'pt': 'a'}])
    commit = builder.new_commit()
    native = Mock()
    try:
        with patch('pypaimon.execution.native.write.native_commit.create_native_commit', return_value=native) as create:
            if failure == 'construction':
                create.side_effect = RuntimeError('unsupported FileIO')
            with patch('pypaimon.execution.native.write.native_commit.to_native_commit_messages',
                       side_effect=ValueError('unsupported payload')):
                with pytest.raises(RuntimeError if failure == 'construction' else ValueError, match='unsupported'):
                    commit.commit(messages)
        if failure == 'construction':
            assert commit._execution is None
        else:
            assert isinstance(commit._execution, NativeTableCommit)
        native.commit.assert_not_called()
        native.abort.assert_not_called()
        assert _rows(table) == []
    finally:
        commit.close()


@pytest.mark.parametrize('method', ['commit', 'abort'])
@pytest.mark.parametrize('overwrite', [False, True])
@pytest.mark.execution_defaults
def test_mutation_failure_never_falls_back_or_aborts(tmp_path, method, overwrite):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    if overwrite:
        builder.overwrite()
    messages = _prepare(builder, [{'id': 1, 'pt': 'a'}])
    commit = builder.new_commit()
    native = Mock()
    getattr(native, method).side_effect = OSError('outcome unknown')
    with patch('pypaimon.execution.native.write.native_commit.create_native_commit', return_value=native), \
            patch('pypaimon.execution.native.write.native_commit.to_native_commit_messages', return_value=['wire']), \
            patch('pypaimon.execution.python.write.file_store_commit.'
                  'FileStoreCommit.commit') as fallback, \
            patch('pypaimon.execution.python.write.file_store_commit.'
                  'FileStoreCommit.overwrite') as fallback_overwrite, \
            patch('pypaimon.execution.python.write.file_store_commit.'
                  'FileStoreCommit.abort') as abort:
        with pytest.raises(OSError, match='outcome unknown'):
            getattr(commit, method)(messages)
        fallback.assert_not_called()
        fallback_overwrite.assert_not_called()
        abort.assert_not_called()
        if method == 'commit':
            native.abort.assert_not_called()
            with pytest.raises(RuntimeError, match='one-time'):
                commit.commit(messages)
    assert list(tmp_path.rglob('data-*.parquet'))
    commit.close()


@requires_native
@pytest.mark.parametrize('overwrite', [False, True])
def test_publication_response_loss_does_not_duplicate_or_delete_files(
        tmp_path, rest_client, overwrite):
    table = _table(tmp_path, catalog=rest_client)
    builder = table.new_batch_write_builder()
    if overwrite:
        builder.overwrite()
    messages = _prepare(builder, [{'id': 1, 'pt': None}])
    native = create_native_commit(table, builder.commit_user, builder.static_partition, batch=True)
    proxy = Mock(wraps=native)

    def publish_then_fail(*args):
        native.commit(*args)
        raise OSError('response lost')

    proxy.commit.side_effect = publish_then_fail
    commit = builder.new_commit()
    try:
        with patch('pypaimon.execution.native.write.native_commit.create_native_commit', return_value=proxy), \
                _must_not_fallback(commit, 'overwrite' if overwrite else 'commit'), \
                patch('pypaimon.execution.python.write.file_store_commit.'
                      'FileStoreCommit.abort',
                      side_effect=AssertionError('abort')):
            with pytest.raises(OSError, match='response lost'):
                commit.commit(messages)
        assert table.snapshot_manager().get_latest_snapshot().id == 1
        assert _rows(table) == [{'id': 1, 'pt': None}]
        proxy.abort.assert_not_called()
    finally:
        commit.close()


@pytest.mark.parametrize('properties', [{}, {'source': 'python'}])
@pytest.mark.parametrize('overwrite', [False, True])
@pytest.mark.execution_defaults
def test_filesystem_snapshot_properties_follow_backend(tmp_path, properties, overwrite):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    if overwrite:
        builder.overwrite()
    commit = builder.new_commit()
    with patch('pypaimon.execution.native.write.native_commit.create_native_commit',
               wraps=create_native_commit) as create:
        commit.commit(_prepare(builder, [{'id': 1, 'pt': None}]), snapshot_properties=properties)
        assert create.call_count == int(isinstance(table, RustTable))
        assert isinstance(commit._execution, NativeTableCommit) == isinstance(table, RustTable)
    assert table.snapshot_manager().get_latest_snapshot().properties == (properties or None)
    commit.close()


@requires_native
@pytest.mark.parametrize('warmup', [False, True])
def test_callbacks_added_after_construction_use_native(
        tmp_path, rest_client, warmup):
    if warmup and not native_runtime_available():
        pytest.skip('native warmup requires the commit bindings')
    table = _table(tmp_path, catalog=rest_client)
    builder = table.new_stream_write_builder()
    commit = builder.new_commit()
    if warmup:
        with _must_not_fallback(commit):
            commit.commit(_prepare(builder, [{'id': 6, 'pt': None}], 6), 6)
    callback = Mock()
    commit.add_commit_callback(callback)
    with _must_not_fallback(commit):
        commit.commit(_prepare(builder, [{'id': 1, 'pt': None}], 7), 7)
    callback.call.assert_called_once()
    context = callback.call.call_args[0][0]
    assert context.identifier == 7
    assert context.snapshot.id == (2 if warmup else 1)
    assert sum(entry.file.row_count for entry in context.commit_entries) == 1
    commit.close()
    callback.close.assert_called_once()


@pytest.mark.execution_defaults
def test_truncate_fails_when_native_publication_is_unavailable(tmp_path):
    table = _table(tmp_path)
    _seed(table)
    with patch('pypaimon.execution.native.write.native_commit.create_native_commit',
               side_effect=NotImplementedError) as create:
        for method, args in [('truncate_partitions', ([{'pt': 'a'}],)), ('truncate_table', ())]:
            commit = table.new_batch_write_builder().new_commit()
            try:
                with pytest.raises(NotImplementedError, match='native.enabled=false'):
                    getattr(commit, method)(*args)
                assert commit._execution is None
            finally:
                commit.close()
        assert create.call_count == 2
    assert _rows(table)


@pytest.mark.execution_defaults
def test_overwrite_conversion_failure_leaves_all_partitions_unchanged(tmp_path):
    table = _table(tmp_path).copy({'dynamic-partition-overwrite': 'false'})
    _seed(table)
    builder = table.new_batch_write_builder().overwrite({'pt': 'a'})
    commit = builder.new_commit()
    native = Mock()
    try:
        messages = _prepare(builder, [{'id': 4, 'pt': 'a'}])
        with patch('pypaimon.execution.native.write.native_commit.create_native_commit', return_value=native), \
                patch('pypaimon.execution.native.write.native_commit.to_native_commit_messages',
                      side_effect=ValueError('unsupported payload')):
            with pytest.raises(ValueError, match='unsupported payload'):
                commit.commit(messages)
        assert isinstance(commit._execution, NativeTableCommit)
        native.commit.assert_not_called()
        native.abort.assert_not_called()
        assert _rows(table) == [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}, {'id': 3, 'pt': None}]
    finally:
        commit.close()


@pytest.mark.execution_defaults
def test_filesystem_overwrite_callbacks_follow_backend(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder().overwrite()
    commit = builder.new_commit()
    callback = Mock()
    commit.add_commit_callback(callback)
    with patch(
            'pypaimon.execution.native.write.native_commit.create_native_commit',
            wraps=create_native_commit) as create:
        commit.commit(_prepare(builder, [{'id': 1, 'pt': 'a'}]))
        assert create.call_count == int(isinstance(table, RustTable))
        assert isinstance(commit._execution, NativeTableCommit) == isinstance(table, RustTable)
    assert _rows(table) == [{'id': 1, 'pt': 'a'}]
    callback.call.assert_called_once()
    commit.close()
    callback.close.assert_called_once()


@pytest.mark.python_only
def test_disabled_option_never_initializes_native(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    with patch('pypaimon.execution.native.write.native_commit.create_native_commit') as create:
        commit.commit(_prepare(builder, [{'id': 1, 'pt': None}]))
        create.assert_not_called()
    assert _rows(table) == [{'id': 1, 'pt': None}]
    commit.close()


@requires_native
def test_native_commit_does_not_load_catalog_context(tmp_path, rest_client):
    table = _table(tmp_path, catalog=rest_client)
    with patch.object(table.catalog_loader, 'context', side_effect=AssertionError('loaded context')):
        builder = table.new_batch_write_builder()
        commit = builder.new_commit()
        with _must_not_fallback(commit):
            commit.commit(_prepare(builder, [{'id': 1, 'pt': 'a'}]))
        commit.close()


@pytest.mark.parametrize('write_cols', [None, ['id']])
def test_preassigned_row_id_messages_use_native_publication(
        tmp_path, rest_client, write_cols):
    table = _table(tmp_path, 'de', catalog=rest_client)
    validate_file_store_messages(table, [CommitMessage((), 0, [])])
    validate_file_store_messages(table, [CommitMessage((), 0, [], check_from_snapshot=7)])
    messages = _prepare(table.new_batch_write_builder(), [{'id': 1, 'pt': 'a'}])
    messages[0].new_files[0].first_row_id = 1
    messages[0].new_files[0].write_cols = write_cols
    messages[0].check_from_snapshot = 7
    validate_file_store_messages(table, messages)
    messages[0].check_from_snapshot = None
    validate_file_store_messages(table, messages)
    with pytest.raises(NotImplementedError, match='native.enabled=false'):
        validate_file_store_messages(table, [CommitMessage((), 0, [], compact_after=[Mock()])])


@requires_native
@pytest.mark.parametrize('mode', ['append', 'de'])
def test_custom_manifest_target_uses_native_commit(tmp_path, rest_client, mode):
    from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager

    table = _table(tmp_path, mode, catalog=rest_client).copy({
        'manifest.target-file-size': '1 B'})
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    try:
        messages = _prepare(builder, [{'id': 4, 'pt': 'a'}, {'id': 5, 'pt': 'b'}])
        with _must_not_fallback(commit):
            commit.commit(messages)
        assert _rows(table) == [{'id': 4, 'pt': 'a'}, {'id': 5, 'pt': 'b'}]
        snapshot = table.snapshot_manager().get_latest_snapshot()
        metas = ManifestListManager(table).read_delta(snapshot)
        assert len(metas) == 1  # Java checks only at multiples of 1000 records.
        assert metas[0].num_added_files == 2
    finally:
        commit.close()


def test_close_releases_callbacks_once_even_if_executor_close_fails(tmp_path):
    commit = _table(tmp_path).new_batch_write_builder().new_commit()
    callback = Mock()
    commit.add_commit_callback(callback)
    commit._execution = Mock()
    commit._execution.close.side_effect = OSError('close failure')
    with pytest.raises(OSError, match='close failure'):
        commit.close()
    commit.close()
    commit._execution.close.assert_called_once_with()
    callback.close.assert_called_once_with()


@requires_native
@pytest.mark.parametrize('mode', ['append', 'pk', 'de'])
@pytest.mark.parametrize('overwrite', [False, True])
def test_callbacks_keep_python_context_and_allow_native_read(
        tmp_path, rest_client, mode, overwrite):
    from pypaimon.manifest.schema.manifest_entry import ManifestEntry
    from pypaimon.table.row.generic_row import GenericRow
    from pypaimon.write.commit_callback import CommitCallback, CommitCallbackContext

    table = _table(tmp_path, mode, catalog=rest_client)
    table = table.copy({
        'dynamic-partition-overwrite': 'false'})
    builder = table.new_batch_write_builder()
    if overwrite:
        _seed(table)
        builder.overwrite()
    calls = []

    class ReadingCallback(CommitCallback):
        def call(self, context):
            assert isinstance(context, CommitCallbackContext)
            assert all(isinstance(entry, ManifestEntry) for entry in context.commit_entries)
            assert all(isinstance(entry.partition, GenericRow) for entry in context.commit_entries)
            # Re-enter Rust's runtime from the Python callback after publication.
            with patch(
                'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                side_effect=AssertionError('callback read fell back')
            ):
                calls.append((context, _rows(table)))

    commit = builder.new_commit()
    callback = ReadingCallback()
    follower = Mock()
    commit.add_commit_callback(callback)
    commit.add_commit_callback(follower)
    rows = [{'id': 9, 'pt': 'a/b%'}]
    messages = _prepare(builder, rows)
    paths = [file.file_path for message in messages for file in message.new_files]
    try:
        with _must_not_fallback(commit, 'overwrite' if overwrite else 'commit'):
            commit.commit(messages, snapshot_properties={'source': 'callback-test'})
        assert len(calls) == 1
        context, actual_rows = calls[0]
        assert actual_rows == rows
        assert context.identifier == BATCH_COMMIT_IDENTIFIER
        assert context.snapshot.properties == {'source': 'callback-test'}
        assert context.snapshot == table.snapshot_manager().get_latest_snapshot()
        adds = [entry for entry in context.commit_entries if entry.kind == 0]
        assert [entry.file.file_path for entry in adds] == paths
        assert all(table.file_io.exists(file_path) for file_path in paths)
        if mode == 'de':
            assert all(entry.file.first_row_id is not None for entry in adds)
            assert all(entry.file.min_sequence_number == context.snapshot.id for entry in adds)
        if overwrite:
            deletes = [entry for entry in context.commit_entries if entry.kind == 1]
            assert deletes
            assert all(entry.file.file_path for entry in deletes)
        follower.call.assert_called_once_with(context)
    finally:
        commit.close()
    follower.close.assert_called_once()


@requires_native
@pytest.mark.parametrize('lose_response', [False, True])
@pytest.mark.parametrize('callback_fails', [False, True])
def test_callback_recovery_and_error_preserve_files(
        tmp_path, rest_client, lose_response, callback_fails):
    from pypaimon.tests.rest.rest_server import RESTCatalogServer

    table = _table(tmp_path, 'de', catalog=rest_client)
    table = table.copy({'commit.min-retry-wait': '0 ms', 'commit.max-retry-wait': '0 ms'})
    builder = table.new_batch_write_builder()
    messages = _prepare(builder, [{'id': 1, 'pt': 'a/b%'}])
    paths = [file.file_path for message in messages for file in message.new_files]
    commit = builder.new_commit()
    callback = Mock()
    if callback_fails:
        callback.call.side_effect = LookupError('notification failed')
    commit.add_commit_callback(callback)
    follower = Mock()
    commit.add_commit_callback(follower)
    publish = RESTCatalogServer._table_commit_handle
    attempts = []

    def publish_then_lose_response(server, *args, **kwargs):
        result = publish(server, *args, **kwargs)
        attempts.append(result[1])
        assert result[1] == 200
        # A malformed successful response leaves publication outcome uncertain.
        return ('not-json', 200) if lose_response else result

    try:
        with patch.object(RESTCatalogServer, '_table_commit_handle', publish_then_lose_response), \
                _must_not_fallback(commit), \
                patch('pypaimon.execution.python.write.file_store_commit.'
                      'FileStoreCommit.abort',
                      side_effect=AssertionError('abort')):
            if callback_fails:
                with pytest.raises(LookupError, match='notification failed'):
                    commit.commit(messages)
            else:
                commit.commit(messages)
        assert attempts == [200], 'notification failure must not republish the snapshot'
        context = callback.call.call_args[0][0]
        assert context.snapshot.id == 1
        assert context.snapshot.next_row_id == 1
        assert context.commit_entries[0].file.first_row_id == 0
        assert context.commit_entries[0].file.file_path == paths[0]
        assert tuple(context.commit_entries[0].partition.values) == ('a/b%',)
        assert _rows(table) == [{'id': 1, 'pt': 'a/b%'}]
        assert all(table.file_io.exists(file_path) for file_path in paths)
        callback.call.assert_called_once()
        if callback_fails:
            follower.call.assert_not_called()
        else:
            follower.call.assert_called_once_with(context)
    finally:
        commit.close()
    callback.close.assert_called_once()
    follower.close.assert_called_once()


@requires_native
def test_callback_empty_commit_and_prepublication_failure(tmp_path, rest_client):
    table = _table(tmp_path, catalog=rest_client).copy({'snapshot.ignore-empty-commit': 'false'})
    builder = table.new_stream_write_builder()
    commit = builder.new_commit()
    callback = Mock()
    commit.add_commit_callback(callback)
    try:
        with _must_not_fallback(commit):
            commit.commit([], 1)
        context = callback.call.call_args[0][0]
        assert context.snapshot.id == 1
        assert context.identifier == 1
        assert context.commit_entries == []
        bad = _prepare(builder, [{'id': 1, 'pt': None}], 2)
        # A repeated file entry must fail before publication and notification.
        with _must_not_fallback(commit), pytest.raises(ValueError, match='Duplicate'):
            commit.commit(bad + bad, 2)
        callback.call.assert_called_once()
        assert table.snapshot_manager().get_latest_snapshot().id == 1
    finally:
        commit.close()


@requires_native
def test_callbacks_added_between_commits_share_context_and_close_once(
        tmp_path, rest_client):
    table = _table(tmp_path, catalog=rest_client)
    builder = table.new_stream_write_builder()
    commit = builder.new_commit()
    first, second = Mock(), Mock()
    events = []

    def first_call(context):
        events.append(('first', context.identifier, context))
        # Preserve Python's shared Context contract between registered callbacks.
        context.observed = True

    def second_call(context):
        assert context.observed
        events.append(('second', context.identifier, context))

    first.call.side_effect = first_call
    second.call.side_effect = second_call
    first.close.side_effect = OSError('close failed')
    commit.add_commit_callback(first)
    try:
        with _must_not_fallback(commit):
            commit.commit(_prepare(builder, [{'id': 1, 'pt': None}], 1), 1)
            commit.add_commit_callback(second)
            commit.commit(_prepare(builder, [{'id': 2, 'pt': None}], 2), 2)
            commit.commit(_prepare(builder, [{'id': 3, 'pt': None}], 3), 3)
        assert [(name, identifier) for name, identifier, _ in events] == [
            ('first', 1), ('first', 2), ('second', 2), ('first', 3), ('second', 3)]
        assert events[1][2] is events[2][2]
        assert events[3][2] is events[4][2]
    finally:
        commit.close()
    first.close.assert_called_once()
    second.close.assert_called_once()


@requires_native
@pytest.mark.parametrize('close', [False, True])
def test_commit_callback_cycle_is_collected(tmp_path, rest_client, close):
    import gc
    import weakref

    table = _table(tmp_path, catalog=rest_client)
    builder = table.new_stream_write_builder()
    commit = builder.new_commit()
    callback = Mock()
    callback.owner = commit
    reference = weakref.ref(callback)
    commit.add_commit_callback(callback)
    with _must_not_fallback(commit):
        commit.commit(_prepare(builder, [{'id': 1, 'pt': None}], 1), 1)
    if close:
        commit.close()
    del callback, commit
    gc.collect()
    assert reference() is None
