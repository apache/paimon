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

"""Writer executors share operations and keep mode-specific public boundaries."""

import inspect
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.commit_utils import message_files, python_messages
from pypaimon.execution.python.write.table_write import PythonBatchTableWrite, PythonStreamTableWrite, PythonTableWrite
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.write.table_write import BatchTableWrite, StreamTableWrite
from pypaimon.execution.native.write.native_write import (
    NativeBatchTableWrite, NativePostponeFixedBucketTableWrite,
    NativeStreamTableWrite, NativeTableWrite, create_native_write,
)

pytestmark = pytest.mark.python_only


def _parameters(method):
    return [parameter.replace(annotation=inspect.Parameter.empty)
            for parameter in inspect.signature(method).parameters.values()]


@pytest.mark.parametrize('operation', [
    'write_arrow', 'write_arrow_batch', 'write_row', 'write_pandas',
    'with_write_type', 'with_blob_consumer', 'with_blob_uri_reader_factory',
    'roll_before_group_if_needed', 'prepare_commit', 'close', 'abort',
])
def test_bound_writer_executors_share_operation_parameters(operation):
    assert _parameters(getattr(PythonStreamTableWrite, operation)) == _parameters(
        getattr(NativeStreamTableWrite, operation))


@pytest.mark.parametrize('python, native', [
    (BatchTableWrite, NativeBatchTableWrite),
    (StreamTableWrite, NativeStreamTableWrite),
])
def test_public_writer_prepare_signatures_match(python, native):
    assert inspect.signature(python.prepare_commit) == inspect.signature(native.prepare_commit)
    assert inspect.signature(NativePostponeFixedBucketTableWrite.prepare_commit) == inspect.signature(
        BatchTableWrite.prepare_commit)


def _table(tmp_path, native=False):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    catalog.create_database('default', True)
    catalog.create_table('default.writer', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32())])), False)
    return catalog.get_table('default.writer')


@pytest.mark.parametrize('stream', [False, True])
def test_python_builder_returns_the_concrete_writer_once(tmp_path, stream):
    table = _table(tmp_path)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        assert type(writer) is (PythonStreamTableWrite if stream else PythonBatchTableWrite)
        assert isinstance(writer, StreamTableWrite if stream else BatchTableWrite)
        assert not hasattr(writer, '_execution')
        assert writer.with_write_type(['id']) is writer
    finally:
        writer.close()


@pytest.mark.parametrize('stream', [False, True])
def test_writer_factory_selects_a_concrete_mode_without_python_execution(tmp_path, stream):
    table = _table(tmp_path, native=True)
    core = Mock()
    with patch('pypaimon.execution.python.write.table_write.PythonTableWrite.__init__',
               side_effect=AssertionError('Native constructed Python execution')):
        with patch('pypaimon.execution.native.write.native_write._native_table') as load:
            handle = load.return_value
            builder = handle.new_stream_write_builder if stream else handle.new_batch_write_builder
            builder.return_value.with_commit_user.return_value.new_write.return_value = core
            writer = create_native_write(table, 'writer', stream=stream)
        assert not hasattr(writer, '_execution')
        assert type(writer) is (NativeStreamTableWrite if stream else NativeBatchTableWrite)
        assert isinstance(writer, NativeTableWrite)
        assert writer._native_writer is not None
        writer.close()
    core.close.assert_called_once_with()


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('args, kwargs', [
    ((None,), {}), ((1,), {}), ((), {'commit_identifier': None}),
    ((), {'commit_identifier': BATCH_COMMIT_IDENTIFIER}), ((1, 2), {}),
])
def test_batch_prepare_rejects_every_argument_before_mutating_either_backend(
        tmp_path, native, args, kwargs):
    table = _table(tmp_path, native)
    core = Mock()
    writer = (NativeBatchTableWrite(table, 'writer', None, core) if native else
              table.new_batch_write_builder().new_write())
    try:
        prepare = Mock(side_effect=AssertionError('invalid prepare started'))
        if native:
            core.prepare_commit = prepare
        else:
            writer._prepare_commit = prepare
        with pytest.raises(TypeError):
            writer.prepare_commit(*args, **kwargs)
        prepare.assert_not_called()
        assert not hasattr(writer, 'batch_committed')
    finally:
        writer.close()


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('args', [(), (None,), ('1',), (1.5,), (1 << 63,), (1, 2)])
def test_stream_prepare_requires_one_signed_identifier_before_io(tmp_path, native, args):
    table = _table(tmp_path, native)
    core = Mock()
    writer = (NativeStreamTableWrite(table, 'writer', None, core) if native else
              table.new_stream_write_builder().new_write())
    try:
        with pytest.raises((TypeError, OverflowError)):
            writer.prepare_commit(*args)
        core.prepare_commit.assert_not_called()
        if not native:
            assert not writer.file_store_write.data_writers
    finally:
        writer.close()


def test_bound_python_writer_uses_executor_helpers_and_live_context():
    batches = []
    original = pa.record_batch([pa.array([1], pa.int32())], names=['id'])
    replacement = pa.record_batch([pa.array([2], pa.int32())], names=['id'])
    owner = SimpleNamespace()

    class SelectingWriter(PythonTableWrite):
        def _prepare_arrow_schema(self, data):
            return self.data

    owner.write_arrow_batch = lambda batch, bucket=None: batches.append((batch, bucket))
    execution = object.__new__(SelectingWriter)
    execution.data = original
    execution.write_arrow('first', 1, write_batch=owner.write_arrow_batch)
    execution.data = replacement
    execution.write_arrow('second', 2, write_batch=owner.write_arrow_batch)
    assert batches == [(original, 1), (replacement, 2)]
    assert not hasattr(execution, 'public_writer')
    assert not hasattr(owner, 'data')
    assert not hasattr(execution, 'writer')
    assert not hasattr(execution, '__getattr__')


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('identifier', [None, '1', 1.5, 1 << 63])
def test_internal_prepare_validates_the_identifier_before_file_preparation(native, identifier):
    source = Mock()
    if native:
        execution = object.__new__(NativeStreamTableWrite)
        execution._native_writer = source
    else:
        execution = object.__new__(PythonStreamTableWrite)
        execution.file_store_write = source
    with pytest.raises((TypeError, OverflowError)):
        execution.prepare_commit(identifier)
    source.prepare_commit.assert_not_called()
    source._prepare_commit_messages.assert_not_called()


@pytest.fixture
def row_table(tmp_path):
    schema = pa.schema([('pt', pa.int32()), ('id', pa.int32()),
                        pa.field('value', pa.int32(), nullable=False), ('unused', pa.large_binary())])
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('default', True)
    catalog.create_table('default.rows', Schema.from_pyarrow_schema(schema, partition_keys=['pt'], options={
        'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        'ignore-update-before': 'true',
    }), False)
    return catalog.get_table('default.rows')


def _named_row(table, values, kind=None):
    from pypaimon.table.row.generic_row import GenericRow
    row = GenericRow(list(values.values()), [table.field_dict[name] for name in values])
    if kind is not None:
        row.row_kind = kind
    return row


@pytest.mark.parametrize('columns', [['id'], ['id', 'pt'], ['pt', 'id']])
@pytest.mark.parametrize('full_row', [False, True])
def test_named_row_writes_selected_columns_and_leaves_unused_blob_untouched(row_table, columns, full_row):
    from pypaimon.table.row.blob import Blob
    blob = Mock(spec=Blob)
    blob.new_input_stream.side_effect = AssertionError('unwritten Blob was opened')
    blob.to_descriptor.side_effect = AssertionError('unwritten Blob was encoded')
    builder = row_table.new_stream_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.with_write_type(columns)
        values = {'pt': 1, 'id': 222}
        if full_row:
            values.update(unused=blob, value=333)
        writer.write_row(_named_row(row_table, values))
        messages = writer.prepare_commit(1)
        assert [message.partition for message in python_messages(messages)] == [(1,)]
        assert [file.write_cols for message in messages for file in message_files(message)] == [columns]
        commit.commit(messages, 1)
        blob.new_input_stream.assert_not_called()
        blob.to_descriptor.assert_not_called()
    finally:
        writer.close()
        commit.close()
    read = row_table.new_read_builder().with_projection(['id', 'pt'])
    assert read.new_read().to_arrow(read.new_scan().plan().splits()).to_pydict() == {'id': [222], 'pt': [1]}


def test_type_change_rejected_by_core_preserves_adapter_configuration(row_table):
    writer = row_table.new_stream_write_builder().new_write()
    try:
        writer.with_write_type(['id'])
        writer.write_row(_named_row(row_table, {'pt': 1, 'id': 111}))
        with pytest.raises(RuntimeError, match='before any write'):
            writer.with_write_type(['value'])
        writer.write_row(_named_row(row_table, {'pt': 1, 'id': 222}))
        files = [file for message in writer.prepare_commit(1) for file in message_files(message)]
        assert [(file.write_cols, file.row_count) for file in files] == [(['id'], 2)]
    finally:
        writer.close()


@pytest.mark.parametrize('values, missing', [
    ({'pt': 1, 'value': None}, 'value'),
    ({'pt': 1, 'value': 333}, 'id'),
])
def test_invalid_row_fails_before_encoding_or_staging(row_table, values, missing):
    writer = row_table.new_stream_write_builder().new_write()
    try:
        writer.with_write_type(['unused', 'value', 'id'])
        with patch.object(writer._blob_rows, 'to_batch', side_effect=AssertionError('payload was encoded')):
            with pytest.raises(ValueError, match=missing):
                writer.write_row(_named_row(row_table, dict(values, unused=b'payload')))
        assert writer.prepare_commit(1) == []
    finally:
        writer.close()


def test_ignored_row_does_not_encode_or_stage_payloads(row_table):
    from pypaimon.table.row.row_kind import RowKind
    writer = row_table.new_stream_write_builder().new_write()
    try:
        writer.with_write_type(['id', 'unused'])
        with patch.object(writer._blob_rows, 'to_batch', side_effect=AssertionError('ignored payload was encoded')):
            writer.write_row(_named_row(row_table, {'pt': 1, 'id': 222, 'unused': b'payload'}, RowKind.UPDATE_BEFORE))
        assert writer.prepare_commit(1) == []
    finally:
        writer.close()


def test_unpartitioned_rows_only_call_the_write_interface(tmp_path):
    table = _table(tmp_path, True)
    core = Mock(spec_set=['with_write_type', 'input_schema', 'write_row', 'close'])
    core.input_schema.return_value = pa.schema([('id', pa.int32())])
    writer = NativeStreamTableWrite(table, 'rows', None, core)
    try:
        writer.with_write_type(['id'])
        writer.write_row(_named_row(table, {'id': 1}))
        writer.write_row(_named_row(table, {'id': 2}))
        core.with_write_type.assert_called_once_with(['id'])
        core.input_schema.assert_called_once_with()
        assert core.write_row.call_args_list == [call({'id': 1}, 0), call({'id': 2}, 0)]
    finally:
        writer.close()


@pytest.mark.parametrize('postpone', [False, True])
@pytest.mark.parametrize('input_', ['table', 'batch', 'row', 'pandas'])
def test_python_executor_writes_without_private_writer_hooks(tmp_path, postpone, input_):
    """Routing and prepare stay in the executor, including postpone overrides."""
    from pypaimon.execution.python.write.postpone_fixed_bucket_write import PythonPostponeFixedBucketWrite
    from pypaimon.table.row.generic_row import GenericRow

    schema = pa.schema([
        pa.field('id', pa.int32(), nullable=False),
        pa.field('pt', pa.string(), nullable=False),
        ('value', pa.int32()),
    ])
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.input', Schema.from_pyarrow_schema(
        schema, primary_keys=['id', 'pt'] if postpone else [], partition_keys=['pt'], options={
            'bucket': '-2' if postpone else '1',
            'postpone.target-row-num-per-bucket': '1',
        }), False)
    table = catalog.get_table('default.input')
    builder = table.new_batch_write_builder()
    execution = (PythonPostponeFixedBucketWrite if postpone else PythonBatchTableWrite)(table, builder.commit_user)
    assert execution.table is table
    assert not hasattr(execution, 'public_writer')
    commit = builder.new_commit()
    rows = [{'id': 1, 'pt': 'a', 'value': 10}, {'id': 2, 'pt': 'b', 'value': 20}]
    data = pa.Table.from_pylist(rows, schema=schema)
    try:
        if input_ == 'table':
            execution.write_arrow(data)
        elif input_ == 'batch':
            execution.write_arrow_batch(data.to_batches()[0])
        elif input_ == 'row':
            for row in rows:
                execution.write_row(GenericRow([row[name] for name in schema.names], table.fields))
        else:
            execution.write_pandas(data.to_pandas())
        messages = execution.prepare_commit()
        assert len(messages) == 2
        assert {tuple(message.partition) for message in messages} == {('a',), ('b',)}
        assert all(message.bucket == 0 for message in messages)
        commit.commit(messages)
    finally:
        execution.close()
        commit.close()
    read = table.new_read_builder()
    actual = read.new_read().to_arrow(read.new_scan().plan().splits()).to_pylist()
    assert sorted(actual, key=lambda row: row['id']) == rows
