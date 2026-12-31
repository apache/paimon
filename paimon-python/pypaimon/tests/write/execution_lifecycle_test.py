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

"""Execution selection must not allocate resources for an unused backend."""

from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from pypaimon.execution.common import commit_options
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.native.write.native_commit import NativeTableCommit
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.table.table import Table
from pypaimon.execution.common.commit_message import CommitMessage
from pypaimon.write.table_commit import BatchTableCommit, StreamTableCommit


def _table():
    options = CoreOptions.from_dict({"snapshot.ignore-empty-commit": "false"})
    from pypaimon.execution.native.write import builder
    return SimpleNamespace(options=options, identifier='test', new_snapshot_commit=Mock(),
                           _table_type_name=Table._table_type_name, _write=builder, _native_table=Mock())


def _message():
    return CommitMessage((), 0, [], deleted_files=[Mock()])


@pytest.fixture
def native_bridge():
    native = Mock()
    with patch('pypaimon.execution.native.write.native_commit.create_native_commit', return_value=native), \
            patch('pypaimon.execution.native.write.native_commit.to_native_commit_messages',
                  return_value=['wire-message']):
        yield native


@pytest.mark.parametrize('operation', ['commit', 'overwrite', 'abort', 'truncate', 'partitions', 'close'])
def test_commit_never_constructs_python_resources(native_bridge, operation):
    table = _table()
    table.new_snapshot_commit.side_effect = AssertionError('Python snapshot committer was constructed')
    callback = Mock()
    with patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit',
               side_effect=AssertionError('Python file committer was constructed')):
        commit = BatchTableCommit(table, 'user', {} if operation == 'overwrite' else None)
        commit.add_commit_callback(callback)
        if operation in ('commit', 'overwrite'):
            commit.commit([_message()])
            native_bridge.commit.assert_called_once_with(['wire-message'])
        elif operation == 'abort':
            commit.abort([_message()])
            native_bridge.abort.assert_called_once_with(['wire-message'])
        elif operation == 'truncate':
            commit.truncate_table()
            native_bridge.truncate_table.assert_called_once_with()
        elif operation == 'partitions':
            commit.truncate_partitions([{'pt': 'a'}])
            native_bridge.truncate_partitions.assert_called_once_with([{'pt': 'a'}])
        commit.close()
        commit.close()
    table.new_snapshot_commit.assert_not_called()
    callback.close.assert_called_once_with()
    if operation != 'close':
        native_bridge.close.assert_called_once_with()


def test_unsupported_messages_do_not_switch_committers(native_bridge):
    table = _table()
    pure = Mock()
    callback = Mock()
    with patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit', return_value=pure) as create:
        commit = StreamTableCommit(table, 'user')
        commit.add_commit_callback(callback)
        create.assert_not_called()
        table.new_snapshot_commit.assert_not_called()
        commit.commit([_message()], 1)
        create.assert_not_called()
        with patch('pypaimon.execution.native.write.native_commit.to_native_commit_messages',
                   side_effect=NotImplementedError('native.enabled=false')):
            with pytest.raises(NotImplementedError, match='native.enabled=false'):
                commit.commit([_message()], 2)
        commit.commit([_message()], 3)
        assert isinstance(commit._execution, NativeTableCommit)
        assert native_bridge.commit.call_count == 2
        create.assert_not_called()
        table.new_snapshot_commit.assert_not_called()
        commit.close()
        commit.close()
    callback.close.assert_called_once_with()
    pure.close.assert_not_called()
    native_bridge.close.assert_called_once_with()


@pytest.mark.parametrize('operation', ['commit', 'overwrite', 'truncate', 'partitions'])
def test_publication_failure_never_constructs_python_or_aborts(native_bridge, operation, tmp_path):
    table = _table()
    table.new_snapshot_commit.side_effect = AssertionError('Python fallback after publication')
    prepared_file = tmp_path / 'prepared.parquet'
    prepared_file.write_bytes(b'prepared data')
    callback = Mock()
    failure = TimeoutError('publication outcome is unknown')
    method = {'overwrite': 'commit', 'truncate': 'truncate_table', 'partitions': 'truncate_partitions'}.get(
        operation, 'commit')
    getattr(native_bridge, method).side_effect = failure
    with patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit',
               side_effect=AssertionError('Python fallback after publication')):
        commit = BatchTableCommit(table, 'user', {} if operation == 'overwrite' else None)
        commit.add_commit_callback(callback)
        with pytest.raises(TimeoutError) as raised:
            if operation in ('commit', 'overwrite'):
                commit.commit([_message()])
            elif operation == 'truncate':
                commit.truncate_table()
            else:
                commit.truncate_partitions([{'pt': 'a'}])
        assert raised.value is failure
        assert prepared_file.read_bytes() == b'prepared data'
        native_bridge.abort.assert_not_called()
        if operation != 'partitions':
            with pytest.raises(RuntimeError, match='one-time'):
                commit.commit([_message()])
        commit.close()
    table.new_snapshot_commit.assert_not_called()
    callback.close.assert_called_once_with()


def test_ignored_empty_commit_and_close_do_not_allocate_either_backend():
    table = _table()
    table.options.set(commit_options.SNAPSHOT_IGNORE_EMPTY_COMMIT, True)
    table.new_snapshot_commit.side_effect = AssertionError('unused Python snapshot')
    callback = Mock()
    with patch('pypaimon.execution.native.write.native_commit.create_native_commit',
               side_effect=AssertionError('unused Native committer')):
        commit = BatchTableCommit(table, 'user', None)
        commit.add_commit_callback(callback)
        commit.commit([])
        commit.close()
        commit.close()
    table.new_snapshot_commit.assert_not_called()
    callback.close.assert_called_once_with()


def test_commit_executor_attribute_inspection_does_not_allocate_a_backend():
    table = _table()
    with patch('pypaimon.execution.native.write.native_commit.create_native_commit',
               side_effect=AssertionError('attribute inspection selected Native')), \
            patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit',
                  side_effect=AssertionError('attribute inspection selected Python')):
        commit = BatchTableCommit(table, 'user', None)
        assert not hasattr(commit, 'file_store_commit')
        with pytest.raises(AttributeError):
            _ = commit.file_store_commit
        assert commit._execution is None
        table.new_snapshot_commit.assert_not_called()
        commit.close()


def test_callback_closure_is_owned_once_even_if_native_close_fails(native_bridge):
    table = _table()
    callback = Mock()
    native_bridge.close.side_effect = OSError('Native close failed')
    commit = BatchTableCommit(table, 'user', None)
    commit.add_commit_callback(callback)
    commit.commit([_message()])
    with pytest.raises(OSError, match='Native close failed'):
        commit.close()
    commit.close()
    callback.close.assert_called_once_with()
    table.new_snapshot_commit.assert_not_called()


def _data_evolution_table(tmp_path, native=True):
    import pyarrow as pa
    from pypaimon import CatalogFactory, Schema

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('value', pa.int64())]), options={
            'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        }), False)
    return catalog.get_table('default.t')


def test_native_coordinator_needs_only_the_exact_snapshot_id(tmp_path):
    import pyarrow as pa
    from pypaimon.execution.common.commit import _SnapshotIdRecorder

    table = _data_evolution_table(tmp_path)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    recorder = _SnapshotIdRecorder()
    try:
        writer.write_arrow(pa.table({'id': [1], 'value': [10]}))
        commit.add_commit_callback(recorder)
        retained = Mock()
        commit.add_commit_callback(retained)
        with patch('pypaimon.execution.native.read.file_scan.manifest_entries',
                   side_effect=AssertionError('converted unused manifest entries')), \
                patch('pypaimon.execution.native.write.native_commit.JSON.from_json',
                      side_effect=AssertionError('decoded unused snapshot')):
            commit.commit(writer.prepare_commit())
        assert recorder.snapshot_id == 1
        context = retained.call.call_args[0][0]
        assert context.snapshot.id == context.snapshot_id == 1
        assert context.commit_entries is context.commit_entries
        assert len(context.commit_entries) == 1
    finally:
        writer.close()
        commit.close()


def test_native_pandas_follows_reconfigured_writer_schema(tmp_path):
    import pyarrow as pa
    table = _data_evolution_table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    frame = pa.table({'id': [1], 'value': [10]}).to_pandas()
    batches = []
    try:
        for name in ('id', 'value'):
            writer.with_write_type([name])
            with patch.object(writer, "write_arrow_batch", side_effect=batches.append):
                writer.write_pandas(frame)
    finally:
        writer.close()
    assert [batch.to_pydict() for batch in batches] == [{'id': [1]}, {'value': [10]}]


def test_native_arrow_projection_defers_python_schema(tmp_path):
    import pyarrow as pa
    from pypaimon.schema.data_types import PyarrowFieldParser
    table = _data_evolution_table(tmp_path)
    builder = table.new_batch_write_builder()
    with patch.object(PyarrowFieldParser, 'from_paimon_schema', side_effect=AssertionError('eager schema')):
        writer = builder.new_write()
        try:
            writer.with_write_type(['value'])
            writer.write_arrow(pa.table({'value': [10]}))
            assert writer._input_schema.names == ['value']
        finally:
            writer.close()


def _core_builder():
    table = Mock()
    builder = table.new_batch_write_builder.return_value
    builder.with_commit_user.return_value = builder
    return table, builder


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('option', [
    'commit.max-retries', 'commit.timeout', 'commit.min-retry-wait',
    'commit.max-retry-wait', 'manifest.target-file-size',
    'data-evolution.row-id-conflict-rewrite.max-size', 'manifest.compression',
])
def test_invalid_commit_configuration_fails_before_publishing(tmp_path, native, option):
    table = _data_evolution_table(tmp_path, native=native).copy({option: 'typo'})
    commit = table.new_batch_write_builder().overwrite().new_commit()
    try:
        with pytest.raises(ValueError):
            commit.commit([])
        assert table.snapshot_manager().get_latest_snapshot() is None
    finally:
        commit.close()


@pytest.mark.execution_defaults
def test_writer_does_not_construct_python_writer_or_file_index(
        tmp_path):
    import pyarrow as pa
    from pypaimon.execution.native.write.native_write import NativeBatchTableWrite

    table = _data_evolution_table(tmp_path)
    native_table, builder = _core_builder()
    expected = [object()]
    builder.new_write.return_value.prepare_commit.return_value = expected
    with patch('pypaimon.execution.native.table._native_table',
               return_value=native_table), \
            patch('pypaimon.execution.python.write.table_write.PythonTableWrite.__init__',
                  side_effect=AssertionError('Python data writer was constructed')), \
            patch('pypaimon.execution.python.write.row_id_file_index.RowIdFileIndex.from_table',
                  side_effect=AssertionError('Python file index was built')):
        writer = table.new_batch_write_builder().new_write()
        assert isinstance(writer, NativeBatchTableWrite)
        writer.write_arrow_batch(pa.record_batch([[1], [10]], names=['id', 'value']))
        assert writer.prepare_commit() is expected
        writer.close()
    builder.new_write.return_value.write_arrow.assert_called_once()
    builder.new_write.return_value.close.assert_called_once_with()


@pytest.mark.execution_defaults
@pytest.mark.parametrize('stream', [False, True])
def test_native_builder_shares_one_configuration_and_rebuilds_it_on_workers(tmp_path, stream):
    import pickle

    table = _data_evolution_table(tmp_path).copy({'commit.user-prefix': 'producer'})
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    assert builder.commit_user.startswith('producer_')
    commit = builder.new_commit()
    worker = pickle.loads(pickle.dumps(builder))
    writer = worker.new_write()
    try:
        assert writer.commit_user == builder.commit_user == commit.commit_user
        assert worker._context is not builder._context
        assert commit._write_context is builder._context
        builder.with_commit_user('another')
        assert builder.new_commit().commit_user == 'another'
        assert commit._write_context.user == writer.commit_user
    finally:
        writer.close()
        commit.close()


@pytest.mark.execution_defaults
@pytest.mark.parametrize('identifier', [7, BATCH_COMMIT_IDENTIFIER])
def test_stream_mutations_keep_stream_builder_without_an_update_projection(tmp_path, identifier):
    import pyarrow as pa

    table = _data_evolution_table(tmp_path)
    update = table.new_stream_write_builder().new_update()
    native = Mock()
    builder = native.new_stream_write_builder.return_value
    builder.with_commit_user.return_value = builder
    writer = builder.new_update.return_value
    batch = pa.record_batch({'id': [1], 'value': [10]})
    with patch('pypaimon.execution.native.write.native_update._native_table', return_value=native):
        update.update_by_arrow_with_row_id(batch, identifier)
        writer.update_by_arrow_with_row_id.assert_called_once_with(batch, identifier)
        update.new_update_by_row_id(identifier)
        writer.new_update_by_row_id.assert_called_once_with(identifier, blob_row_encoder=None)
        update.update_by_predicate(None, {'value': 12}, identifier)
        writer.update_by_predicate.assert_called_once_with(None, {'value': 12}, identifier, read_columns=[])
        update.delete_by_predicate(None, identifier)
        writer.delete_by_predicate.assert_called_once_with(None, identifier)
        update.delete_by_row_id([1], identifier)
        assert writer.delete_by_row_id.call_args.args[-1] == identifier
        update.upsert_by_key(batch, ['id'], identifier)
        assert writer.upsert_by_key.call_args.args[0] is batch
        row = {'id': 2, 'value': 20}
        update.upsert_by_key(row, ['id'], identifier)
        assert writer.upsert_by_key.call_args.args[0] is row
    native.new_batch_write_builder.assert_not_called()


@pytest.mark.execution_defaults
def test_row_id_updater_does_not_construct_python_updater_or_file_index(tmp_path):
    import pyarrow as pa

    table = _data_evolution_table(tmp_path)
    native_table, builder = _core_builder()
    expected = [object()]
    builder.new_update.return_value.new_update_by_row_id.return_value.update_columns.return_value = expected
    with patch('pypaimon.execution.native.write.native_update._native_table', return_value=native_table), \
            patch('pypaimon.execution.python.write.table_update_by_row_id.PythonTableUpdateByRowId.__init__',
                  side_effect=AssertionError('Python row-id updater was constructed')), \
            patch('pypaimon.execution.python.write.row_id_file_index.RowIdFileIndex.from_table',
                  side_effect=AssertionError('Python file index was built')):
        updater = table.new_batch_write_builder().new_update().new_update_by_row_id()
        assert updater is builder.new_update.return_value.new_update_by_row_id.return_value
        updates = pa.table({'_ROW_ID': [0], 'value': [11]})
        assert updater.update_columns(updates, ['value']) is expected
    builder.new_update.return_value.new_update_by_row_id.return_value.update_columns.assert_called_once_with(
        updates, ['value'])


@pytest.mark.execution_defaults
def test_merge_does_not_construct_python_writer_or_file_index(tmp_path):
    import pyarrow as pa
    from pypaimon.table.data_evolution_merge_into import WhenMatched, source_col

    table = _data_evolution_table(tmp_path)
    _, builder = _core_builder()
    expected = [object()]
    builder.new_update.return_value.merge_prepared.return_value = expected
    prepared = Mock(on=[('id', 'id')], self_merge=False)
    with patch('pypaimon.execution.native.write.native_update.create_native_update',
               return_value=builder.new_update.return_value), \
            patch('pypaimon_rust.datafusion.MergePlan.prepare',
                  return_value=prepared), \
            patch('pypaimon.execution.python.write.table_write.PythonTableWrite.__init__',
                  side_effect=AssertionError('Python writer was constructed')), \
            patch('pypaimon.execution.python.write.row_id_file_index.RowIdFileIndex.from_table',
                  side_effect=AssertionError('Python file index was built')):
        result = table.new_batch_write_builder().new_update().merge_into(
            pa.table({'id': [1], 'value': [11]}), on=['id'],
            when_matched=[WhenMatched.update({'value': source_col('value')})])
        assert result is expected
    builder.new_update.return_value.merge_prepared.assert_called_once()
    assert builder.new_update.return_value.merge_prepared.call_args.args[1] is prepared


def test_failed_python_construction_closes_snapshot_and_preserves_original_error():
    table = _table()
    from pypaimon.execution.python.write import builder
    table._write = builder
    snapshot = table.new_snapshot_commit.return_value
    snapshot.close.side_effect = OSError('cleanup failed')
    callback = Mock()
    failure = ValueError('Python constructor failed')
    with patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit', side_effect=failure):
        commit = BatchTableCommit(table, 'user', None)
        commit.add_commit_callback(callback)
        table.new_snapshot_commit.assert_not_called()
        with pytest.raises(ValueError) as caught:
            commit.commit([_message()])
        assert caught.value is failure
        snapshot.close.assert_called_once_with()
        callback.close.assert_not_called()
        commit.close()
        commit.close()
    callback.close.assert_called_once_with()


def test_python_close_failure_still_closes_callbacks_once():
    table = _table()
    from pypaimon.execution.python.write import builder
    table._write = builder
    pure = Mock()
    pure.close.side_effect = OSError('Python close failed')
    callback = Mock()
    with patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit', return_value=pure):
        commit = StreamTableCommit(table, 'user')
        commit.add_commit_callback(callback)
        commit.commit([_message()], 1)
        with pytest.raises(OSError, match='Python close failed'):
            commit.close()
        commit.close()
    pure.close.assert_called_once_with()
    callback.close.assert_called_once_with()


def test_abort_error_does_not_repeat_cleanup_through_python(native_bridge):
    table = _table()
    table.new_snapshot_commit.side_effect = AssertionError('Python cleanup was constructed')
    failure = OSError('native cleanup failed after deleting some files')
    native_bridge.abort.side_effect = failure
    commit = StreamTableCommit(table, 'user')
    with pytest.raises(OSError) as caught:
        commit.abort([_message()])
    assert caught.value is failure
    table.new_snapshot_commit.assert_not_called()
    native_bridge.abort.assert_called_once_with(['wire-message'])
    commit.close()


def test_callback_error_keeps_publication_outside_fallback_and_closes_once(native_bridge):
    from pypaimon.common.json_util import JSON
    from pypaimon.snapshot.snapshot import Snapshot

    table = _table()
    table.new_snapshot_commit.side_effect = AssertionError('callback failure must not select Python')
    callback = Mock()
    failure = LookupError('notification failed after publication')
    callback.call.side_effect = failure
    follower = Mock()
    follower.close.side_effect = RuntimeError('callback close failed')
    snapshot = Snapshot(
        version=3, id=7, schema_id=0, base_manifest_list='', delta_manifest_list='',
        total_record_count=0, delta_record_count=0, commit_user='user',
        commit_identifier=BATCH_COMMIT_IDENTIFIER, commit_kind='APPEND', time_millis=0)
    context = SimpleNamespace(
        commit_entries=[], identifier=BATCH_COMMIT_IDENTIFIER,
        _snapshot_json=lambda: JSON.to_json(snapshot))

    def publish(*args, **kwargs):
        native_bridge.add_commit_callback.call_args[0][0](context)

    native_bridge.commit.side_effect = publish
    commit = BatchTableCommit(table, 'user', None)
    commit.add_commit_callback(callback)
    commit.add_commit_callback(follower)
    with pytest.raises(LookupError) as caught:
        commit.commit([_message()])
    assert caught.value is failure
    assert callback.call.call_args[0][0].snapshot.id == 7
    callback.call.assert_called_once()
    follower.call.assert_not_called()
    native_bridge.abort.assert_not_called()
    table.new_snapshot_commit.assert_not_called()
    commit.close()
    commit.close()
    callback.close.assert_called_once_with()
    follower.close.assert_called_once_with()


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('written', [False, True])
def test_writer_attribute_queries_never_select_python(tmp_path, stream, written):
    import pyarrow as pa
    from pypaimon.execution.native.write.native_write import NativeBatchTableWrite, NativeStreamTableWrite
    from pypaimon.table.sink import BatchTableWrite

    table = _data_evolution_table(tmp_path)
    core = Mock()
    writer_type = NativeStreamTableWrite if stream else NativeBatchTableWrite
    writer = writer_type(table, 'user', None, core)
    with patch('pypaimon.execution.python.write.table_write.PythonTableWrite.__init__',
               side_effect=AssertionError('attribute query constructed Python writer')):
        if written:
            writer.write_arrow_batch(pa.record_batch([[1], [2]], names=['id', 'value']))
        for name in ('flush', 'missing_attribute', 'file_store_write', 'row_key_extractor',
                     'table_pyarrow_schema', 'restore_snapshot_id', 'batch_committed'):
            assert not hasattr(writer, name)
            with pytest.raises(AttributeError):
                getattr(writer, name)
        # Every declared TableWrite method is explicit on the Native adapter.
        for name in dir(BatchTableWrite):
            if name != 'prepare_for_task' and not name.startswith('_') and callable(getattr(BatchTableWrite, name)):
                assert callable(getattr(writer, name))
        assert writer._native_writer is not None
        core.close.assert_not_called()
        writer.close()
    core.close.assert_called_once_with()


@pytest.mark.parametrize('failed', [False, True])
def test_preparation_is_one_attempt_without_exposing_executor_state(tmp_path, failed):
    from pypaimon.execution.native.write.native_write import NativeBatchTableWrite

    writer = _data_evolution_table(tmp_path).new_batch_write_builder().new_write()
    assert isinstance(writer, NativeBatchTableWrite)
    try:
        if failed:
            # A closed SDK writer fails inside prepare, after consuming the attempt.
            writer._native_writer.close()
            with pytest.raises(RuntimeError, match='closed'):
                writer.prepare_commit()
        else:
            assert writer.prepare_commit() == []
        for attribute in ('file_store_write', 'row_key_extractor', 'batch_committed', '_batch_committed'):
            with pytest.raises(AttributeError):
                getattr(writer, attribute)
        with pytest.raises(RuntimeError, match='one-time committing'):
            writer.prepare_commit()
    finally:
        writer.close()


def test_importing_native_write_does_not_initialize_python_group_by_kernels():
    import os
    import subprocess
    import sys
    from pathlib import Path

    script = '''
from unittest.mock import patch
import pyarrow as pa
with patch.object(pa, 'table', wraps=pa.table) as arrow_table:
    import pypaimon.execution.native.write.native_write
    import pypaimon.execution.python.write.row_key_extractor as pure
    assert pure._ARROW_GROUP_BY_SUPPORTED is None
    arrow_table.assert_not_called()
'''
    environment = os.environ.copy()
    environment['PYTHONPATH'] = str(Path(__file__).resolve().parents[3])
    result = subprocess.run([sys.executable, '-c', script], env=environment,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize('supported', [False, True])
def test_python_grouping_probes_capability_only_when_selected_and_caches_result(supported):
    from pypaimon.execution.python.write import row_key_extractor

    with patch.object(row_key_extractor, '_ARROW_GROUP_BY_SUPPORTED', None), \
            patch.object(row_key_extractor, '_probe_arrow_group_by', return_value=supported) as probe:
        probe.assert_not_called()
        assert row_key_extractor._arrow_group_by_supported() is supported
        assert row_key_extractor._arrow_group_by_supported() is supported
        probe.assert_called_once_with()
