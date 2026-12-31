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

"""Execution ownership and public writer hook contracts."""

import builtins
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.commit_utils import writer_with_core
from pypaimon.write.table_write import BatchTableWrite


def _table(tmp_path, options=None, *, native=False, partition_keys=None):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    catalog.create_database('default', True)
    catalog.create_table('default.data', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32()), ('value', pa.string())]),
        options=options or {}, partition_keys=partition_keys or []), False)
    return catalog.get_table('default.data')


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('stream', [False, True])
def test_explicit_none_cannot_replace_the_builder_identity(tmp_path, native, stream):
    table = _table(tmp_path, native=native)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    user = builder.commit_user
    with pytest.raises(TypeError, match='commit_user'):
        builder.with_commit_user(None)
    assert builder.commit_user == user


@pytest.mark.parametrize('native', [False, True])
def test_overwrite_rejects_updates_before_staging(tmp_path, native):
    table = _table(tmp_path, {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'},
                   native=native, partition_keys=['value'])
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.table({'id': pa.array([1, 2], type=pa.int32()), 'value': ['a', 'b']}))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    before = table.latest_snapshot().id
    files = set(tmp_path.rglob('*.parquet'))
    for spec in (None, {}, {'value': 'a'}):
        with pytest.raises(ValueError, match='does not support overwrite'):
            table.new_batch_write_builder().overwrite(spec).new_update()
    assert table.latest_snapshot().id == before
    assert set(tmp_path.rglob('*.parquet')) == files


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('stream', [False, True])
def test_empty_upsert_projection_rejected_before_consuming_any_input(tmp_path, native, stream):
    table = _table(tmp_path, {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}, native=native)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update().with_update_type([])
    source = pa.table({'id': pa.array([1], type=pa.int32()), 'value': ['a']})

    def unread():
        raise AssertionError('consumed rows before validating projection')
        yield

    for data in (source, source.to_batches()[0], source.to_pylist()[0], unread()):
        with pytest.raises(ValueError, match='column_names cannot be empty'):
            update.upsert_by_key(data, ['id'], **({'commit_identifier': 2} if stream else {}))
    assert table.latest_snapshot() is None
    assert not list(tmp_path.rglob('*.parquet'))


@pytest.mark.parametrize('as_iterator', [True, False])
def test_native_upsert_forwards_batches_without_copying_or_draining(tmp_path, as_iterator):

    table = _table(tmp_path, {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}, native=True)
    batches = pa.table({'id': [1, 2], 'value': ['a', 'b']}).to_batches(max_chunksize=1)
    consumed = []

    def source():
        for batch in batches:
            consumed.append(batch)
            yield batch

    def receive(data, keys):
        if as_iterator:
            assert consumed == []
        else:
            assert data is batches
        assert list(data) == batches
        return []

    with patch('pypaimon.execution.native.write.native_update.create_native_update') as create:
        create.return_value.upsert_by_key.side_effect = receive
        operation = table.new_batch_write_builder().new_update()
        assert operation.upsert_by_key(source() if as_iterator else batches, ['id']) == []
        create.return_value.upsert_by_key.assert_called_once()


@pytest.mark.parametrize('native', [False, True])
def test_update_selection_is_validated_before_modifying_configuration(tmp_path, native):
    table = _table(tmp_path, native=native)
    update = table.new_batch_write_builder().new_update()
    assert update.with_update_type(iter(['value', 'value'])) is update
    assert update.update_cols == ['value']
    with pytest.raises(ValueError, match='missing'):
        update.with_update_type(['missing'])
    assert update.update_cols == ['value']
    assert update.with_update_type(['value', 'id']).update_cols is None
    assert update.with_update_type([]).update_cols == []


@pytest.mark.parametrize('stream', [False, True])
def test_native_update_reuses_builder_and_isolates_each_projection(tmp_path, stream):
    import pickle
    from pypaimon_rust import BatchTableUpdate, StreamTableUpdate
    from pypaimon.execution.native.write import builder as native_builder

    table = _table(tmp_path, {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}, native=True)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    expected = StreamTableUpdate if stream else BatchTableUpdate
    assert isinstance(table._write.row_update(builder.new_update()), expected)
    with patch.object(native_builder, '_WriteContext', wraps=native_builder._WriteContext) as create:
        update = builder.new_update().with_update_type(['value', 'value'])
        first = table._write.row_update(update)
        second = table._write.row_update(update)
        assert isinstance(first, expected) and isinstance(second, expected)
        assert first is second
        assert first.update_columns == second.update_columns == ['value']
        assert update._write_context.context is builder._context
        create.assert_not_called()
        update.update_cols.append('id')
        assert table._write.row_update(update).update_columns is None
        assert first.update_columns == ['value']
        update.update_cols.pop()
        restored = pickle.loads(pickle.dumps(update))
        worker = restored.table._write.row_update(restored)
        assert isinstance(worker, expected)
        assert worker.update_columns == ['value']


def test_python_writer_reuses_only_the_current_row_projection(tmp_path):
    from pypaimon.schema.data_types import PyarrowFieldParser
    from pypaimon.table.row.generic_row import GenericRow
    table = _table(tmp_path)
    row = GenericRow([7, 'saved'], table.fields)
    builder = table.new_batch_write_builder()
    with patch.object(PyarrowFieldParser, 'from_paimon_schema', side_effect=AssertionError('eager schema')):
        writer = builder.new_write()
        try:
            writer.with_write_type(['value'])
            execution = writer._execution
            with patch.object(execution, '_write_routing_columns', wraps=execution._write_routing_columns) as routing:
                assert execution._row_input_values(row) == {'value': 'saved'}
                assert execution._row_input_values(row) == {'value': 'saved'}
                routing.assert_called_once()
            writer.with_write_type(['id'])
            assert execution._row_input_values(row) == {'id': 7}
        finally:
            writer.close()


def test_native_simple_shard_projects_in_core(tmp_path):
    table = _table(tmp_path, {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}, native=True)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.table({'id': pa.array([7], pa.int32()), 'value': ['a']}))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    update = builder.new_update()
    update.with_update_type(['value'])
    update.with_read_projection(['_ROW_ID', 'id'])
    with patch.object(table, 'new_read_builder', side_effect=AssertionError('Python projection')):
        shard = update.new_shard_updator(0, 1)
        try:
            assert shard.arrow_reader().read_all().to_pydict() == {'_ROW_ID': [0], 'id': [7]}
        finally:
            shard.close()


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('evolution', [False, True])
def test_projected_row_does_not_fetch_unused_values(tmp_path, native, evolution):
    from pypaimon.table.row.generic_row import GenericRow

    class ProjectedRow(GenericRow):
        def get_field(self, pos):
            assert self.fields[pos].name == 'value'
            return super().get_field(pos)

    options = {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'} if evolution else {}
    table = _table(tmp_path, options, native=native)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.with_write_type(['value'])
        writer.write_row(ProjectedRow(['saved', 7], list(reversed(table.fields))))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    read = table.new_read_builder()
    assert read.new_read().to_arrow(read.new_scan().plan(all_files=True).splits()).to_pylist() == [
        {'id': None, 'value': 'saved'}]


@pytest.mark.parametrize('native', [False, True])
def test_dedicated_writer_reuses_row_values(tmp_path, native):
    from pypaimon.schema.data_types import AtomicType, DataField
    from pypaimon.table.row.generic_row import GenericRow

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema(
        fields=[DataField(0, 'id', AtomicType('INT')), DataField(1, 'payload', AtomicType('BLOB'))],
        options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}), False)
    table = catalog.get_table('default.t')
    reads = []

    class CountedRow(GenericRow):
        def get_field(self, pos):
            reads.append(pos)
            return super().get_field(pos)

    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_row(CountedRow([1, b'payload'], table.fields))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    assert reads == [0, 1]


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('input_method', ['write_arrow', 'write_pandas'])
@pytest.mark.parametrize('override', ['subclass', 'instance'])
def test_public_writer_keeps_dynamic_batch_hooks(tmp_path, input_method, override, native):
    table = _table(tmp_path, native=native)
    builder = table.new_batch_write_builder()
    batches = []

    class ObservedWriter(BatchTableWrite):
        def write_arrow_batch(self, data, bucket=None):
            batches.append(data)
            return super().write_arrow_batch(data, bucket)

    if override == 'subclass':
        writer = ObservedWriter(table, builder.commit_user)
    else:
        writer = builder.new_write()
        original = writer.write_arrow_batch

        def observed(data, bucket=None):
            batches.append(data)
            return original(data, bucket)

        writer.write_arrow_batch = observed
    data = pa.table({'id': pa.array([1, 2], pa.int32()), 'value': ['one', 'two']})
    getattr(writer, input_method)(data if input_method == 'write_arrow' else data.to_pandas())
    assert len(batches) == 1
    assert isinstance(batches[0], pa.RecordBatch)
    assert batches[0].to_pydict() == data.to_pydict()
    commit = builder.new_commit()
    try:
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    read = table.new_read_builder()
    assert read.new_read().to_arrow(read.new_scan().plan().splits()).to_pylist() == data.to_pylist()


@pytest.mark.parametrize('direct', [False, True])
def test_chunked_table_crosses_the_native_writer_boundary_once(tmp_path, direct):
    table = _table(tmp_path, native=True)
    builder = table.new_batch_write_builder()
    writer = BatchTableWrite(table, builder.commit_user) if direct else builder.new_write()
    data = pa.table({'id': pa.array([1], pa.int32()), 'value': ['one']})
    data = pa.concat_tables([data] * 8)
    core = writer._execution
    commit = builder.new_commit()
    try:
        writer._execution = Mock(wraps=core)
        writer.write_arrow(data)
        writer._execution.write_arrow.assert_called_once_with(data, None)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    read = table.new_read_builder()
    assert read.new_read().to_arrow(read.new_scan().plan().splits()).equals(data)


def test_adapter_owns_only_one_backend(tmp_path):
    core = Mock()
    writer = writer_with_core(_table(tmp_path, native=True), core)
    for name in ('_python_writer', '_new_python_writer', '_switch_to_python',
                 'file_store_write', 'row_key_extractor'):
        assert not hasattr(writer, name)
    writer.write_arrow_batch(pa.record_batch(
        [pa.array([1], pa.int32()), ['one']], names=['id', 'value']))
    core.write_arrow_batch.assert_called_once()
    writer.close()
    core.close.assert_called_once_with()


@pytest.mark.python_only
def test_invalid_blob_configuration_keeps_the_configured_consumer(tmp_path):
    table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    consumer = Mock()
    factory = Mock()
    try:
        assert writer.with_blob_consumer(consumer) is writer
        assert writer.with_blob_uri_reader_factory(factory) is writer
        with pytest.raises(TypeError, match='blob_consumer must be callable'):
            writer.with_blob_consumer(42)
        with pytest.raises(TypeError, match='factory must provide callable create'):
            writer.with_blob_uri_reader_factory(42)
        assert writer._execution.file_store_write.blob_consumer is consumer
        assert writer._execution.file_store_write.blob_uri_reader_factory is factory
        assert writer.with_blob_consumer(None) is writer
        assert writer.with_blob_uri_reader_factory(None) is writer
        assert writer._execution.file_store_write.blob_consumer is None
        assert writer._execution.file_store_write.blob_uri_reader_factory is None
    finally:
        writer.close()


def test_uri_reader_factory_validation_precedes_core_configuration(tmp_path):
    core = Mock()
    writer = writer_with_core(_table(tmp_path, native=True), core)
    factory = Mock()
    try:
        assert writer.with_blob_uri_reader_factory(factory) is writer
        core.with_blob_uri_reader_factory.assert_called_once_with(factory)
        core.with_blob_uri_reader_factory.reset_mock()
        with pytest.raises(TypeError, match='factory must provide callable create'):
            writer.with_blob_uri_reader_factory(42)
        core.with_blob_uri_reader_factory.assert_not_called()
    finally:
        writer.close()


@pytest.mark.parametrize('attribute', [
    'file_store_write', 'row_key_extractor', 'table_pyarrow_schema',
    'restore_snapshot_id', 'batch_committed',
])
def test_facade_does_not_expose_execution_state(tmp_path, attribute):
    core = Mock()
    writer = writer_with_core(_table(tmp_path, native=True), core)
    try:
        with patch('pypaimon.execution.python.write.table_write.PythonTableWrite.__init__',
                   side_effect=AssertionError('attribute inspection selected Python')):
            assert not hasattr(writer, attribute)
            with pytest.raises(AttributeError):
                getattr(writer, attribute)
            core.close.assert_not_called()
            assert writer._execution is core
    finally:
        writer.close()
    core.close.assert_called_once_with()


@pytest.mark.python_only
def test_python_delete_matching_uses_python_reader(tmp_path):
    table = _table(tmp_path, {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
                              'deletion-vectors.enabled': 'true'})
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': pa.array([1, 2], pa.int32()), 'value': ['one', 'two']}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()

    updater = table.new_batch_write_builder().new_update()
    predicate = table.new_read_builder().new_predicate_builder().equal('id', 2)
    original_import = builtins.__import__

    def no_native(name, *args, **kwargs):
        if name.startswith(('pypaimon.execution.native', 'pypaimon_rust')):
            raise AssertionError('Python delete matching selected Native execution: ' + name)
        return original_import(name, *args, **kwargs)

    with patch('builtins.__import__', side_effect=no_native):
        from pypaimon.execution.python.write.table_update import PythonTableUpdate
        assert PythonTableUpdate(updater)._matched_delete_row_ids(predicate) == [1]


@pytest.mark.parametrize("stream", [False, True])
def test_update_owns_one_sdk_request_and_restores_it_after_pickle(tmp_path, stream):
    import pickle
    from pypaimon.execution.native.write.builder import row_update

    table = _table(tmp_path, {"row-tracking.enabled": "true", "data-evolution.enabled": "true"}, native=True)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    sdk = type(builder._context.builder)
    new_update = sdk.new_update
    created = []

    def capture(*args, **kwargs):
        created.append(new_update(*args, **kwargs))
        return created[-1]

    with patch.object(sdk, "new_update", capture):
        update = builder.new_update().with_update_type(["value"])
        assert row_update(update) is created[0]
        assert len(created) == 1
        other = builder.new_update()
        assert row_update(other) is not row_update(update)
        assert row_update(other).update_columns is None
        restored = pickle.loads(pickle.dumps(update))
        assert row_update(restored).update_columns == ["value"]
        assert row_update(restored) is created[2]
        assert len(created) == 3
