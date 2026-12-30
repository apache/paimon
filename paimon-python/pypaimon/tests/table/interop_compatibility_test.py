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

"""Native defaults preserve the physical contracts shared with Java."""

import json
from unittest.mock import patch
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.commit_utils import message_files
from pypaimon.execution.python.schema.map_shared_shredding import is_shared_shredding
from pypaimon.data.generic_variant import GenericVariant
from pypaimon.execution.native.read.table_read import NativeTableRead, native_read
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.write.native_write import NativeTableWrite


pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(), reason='pypaimon-rust is required')]
_SCHEMA = pa.schema([('id', pa.int32()), ('metrics', pa.map_(pa.string(), pa.int64()))])
_ROWS = [{'id': 1, 'metrics': [('hot', 10), ('warm', 20), ('overflow', 30)]},
         {'id': 2, 'metrics': [('hot', None), ('new', 40)]},
         {'id': 3, 'metrics': []}, {'id': 4, 'metrics': None}]


def _table(tmp_path, layout, **options):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    options.update({'fields.metrics.map.storage-layout': layout,
                    'fields.metrics.map.shared-shredding.max-columns': '2'})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(_SCHEMA, options=options), False)
    return catalog.get_table('default.t')


def _write(table):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(_ROWS, schema=_SCHEMA))
        messages = writer.prepare_commit()
        commit.commit(messages)
        return messages
    finally:
        writer.close()
        commit.close()


@pytest.mark.parametrize('layout', ['default', 'shared-shredding'])
@pytest.mark.parametrize('selected', [False, True])
def test_defaults_read_python_physical_map_files(tmp_path, layout, selected):
    table = _table(tmp_path, layout)
    messages = _write(CatalogFactory.create(
        {'warehouse': str(tmp_path), 'native.enabled': False}).get_table('default.t'))
    physical = pq.read_schema(message_files(messages[0])[0].file_path).field('metrics')
    assert is_shared_shredding(physical) == (layout == 'shared-shredding')
    builder = table.new_read_builder()
    if selected:
        builder.with_projection(['id', "metrics['hot']", "metrics['overflow']"])
    with patch('pypaimon.execution.native.read.table_read.native_read', wraps=native_read) as native:
        result = builder.new_read().to_arrow(builder.new_scan().plan().splits(), parallelism=1).sort_by('id')
    native.assert_called_once()
    if selected:
        assert result.to_pydict() == {
            'id': [1, 2, 3, 4], 'metrics_hot': [10, None, None, None],
            'metrics_overflow': [30, None, None, None]}
    else:
        assert result.to_pylist() == _ROWS


@pytest.mark.parametrize('layout', ['default', 'shared-shredding'])
def test_default_writer_preserves_configured_map_layout(tmp_path, layout):
    table = _table(tmp_path, layout)
    messages = _write(table)
    physical = pq.read_schema(message_files(messages[0])[0].file_path).field('metrics')
    assert is_shared_shredding(physical) == (layout == 'shared-shredding')


def test_default_update_preserves_shared_shredding_map_layout(tmp_path):
    table = _table(tmp_path, 'shared-shredding', **{
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})
    _write(CatalogFactory.create(
        {'warehouse': str(tmp_path), 'native.enabled': False}).get_table('default.t'))
    builder = table.new_batch_write_builder()
    messages = builder.new_update().with_update_type(['metrics']).update_by_arrow_with_row_id(
        pa.table({'_ROW_ID': pa.array([0], type=pa.int64()),
                  'metrics': pa.array([[('hot', 99)]], type=_SCHEMA.field('metrics').type)}))
    physical = pq.read_schema(message_files(messages[0])[0].file_path).field('metrics')
    assert is_shared_shredding(physical)
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    reader = table.new_read_builder()
    actual = reader.new_read().to_arrow(reader.new_scan().plan().splits()).sort_by('id').to_pylist()
    assert actual == [dict(_ROWS[0], metrics=[('hot', 99)])] + _ROWS[1:]


@pytest.mark.parametrize('layout', ['default', 'shared-shredding'])
@pytest.mark.parametrize('overrides', [
    {}, {'file.format': 'parquet'}, {'fields.metrics.map.storage-layout': 'default'}])
def test_read_accepts_orc_map_files_after_option_changes(tmp_path, layout, overrides):
    table = _table(tmp_path, layout, **{'file.format': 'orc'}).copy(overrides)
    split = SimpleNamespace(files=[SimpleNamespace(file_name='data.orc', schema_id=0)], _native_split=object())
    with patch('pypaimon.execution.native.read.table_read.native_read', return_value=[]) as native:
        result = NativeTableRead(table.new_read_builder().new_read()).read_batches([split])
        assert list(result) == []
        native.assert_called_once()


@pytest.mark.parametrize('stream', [False, True])
def test_default_bucketed_append_restores_advancing_sequence_ranges(rest_client, stream):
    catalog = rest_client
    schema = pa.schema([('id', pa.int32()), ('seq', pa.int32())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, options={'bucket': '1', 'bucket-key': 'id'}), False)
    table = catalog.get_table('default.t')
    ranges = []
    for seq in range(6):
        builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            assert isinstance(writer, NativeTableWrite)
            writer.write_arrow(pa.Table.from_pydict({'id': [1], 'seq': [seq]}, schema=schema))
            messages = writer.prepare_commit(seq) if stream else writer.prepare_commit()
            ranges.extend((f.min_sequence_number, f.max_sequence_number)
                          for message in messages for f in message_files(message))
            commit.commit(messages, seq) if stream else commit.commit(messages)
            assert commit._execution is not None
        finally:
            writer.close()
            commit.close()
    # Java starts at maxSequenceNumber + 1, with -1 for an empty bucket.
    assert ranges == [(seq, seq) for seq in range(6)]


@pytest.mark.parametrize('kind', ['ordinary', 'fork', 'cause', 'context'])
def test_orc_native_read_propagates_errors(tmp_path, kind):
    from pypaimon_rust import ForkSafetyError

    table = _table(tmp_path, 'default', **{'file.format': 'orc'})
    split = SimpleNamespace(files=[SimpleNamespace(file_name='data.orc', schema_id=0)], _native_split=object())
    error = OSError('native read failed')
    if kind != 'ordinary':
        fork = ForkSafetyError('Native runtime cannot be reused after fork')
        if kind == 'fork':
            error = fork
        elif kind == 'cause':
            error.__cause__ = fork
        else:
            error.__context__ = fork
    with patch('pypaimon.execution.native.read.table_read.native_read', side_effect=error) as native:
        read = NativeTableRead(table.new_read_builder().new_read())
        if kind == 'ordinary':
            with pytest.raises(OSError, match='native read failed'):
                read.read_batches([split])
        else:
            with pytest.raises(ForkSafetyError):
                read.read_batches([split])
    native.assert_called_once()


@pytest.mark.parametrize('option', ['variant.shreddingSchema', 'parquet.variant.shreddingSchema'])
def test_default_shredded_variant_retains_java_field_ids(tmp_path, option):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    values = [GenericVariant.from_python({'age': 30, 'city': 'Beijing'}),
              GenericVariant.from_python([1, 2, 3]), None]
    payload = GenericVariant.to_arrow_array(values)
    schema = pa.schema([('id', pa.int32()), ('payload', payload.type)])
    shredding = json.dumps({'type': 'ROW', 'fields': [
        {'name': 'payload', 'type': {'type': 'ROW', 'fields': [
            {'name': 'age', 'type': 'BIGINT'}, {'name': 'city', 'type': 'STRING'}]}}]})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        option: shredding, 'variant.shredding.enabled': 'false'}), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_arrays([pa.array([1, 2, 3], type=pa.int32()), payload], schema=schema))
        messages = writer.prepare_commit()
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()

    def check_ids(fields):
        for field in fields:
            assert field.metadata and b'PARQUET:field_id' in field.metadata
            if pa.types.is_struct(field.type):
                check_ids(field.type)

    physical = pq.read_schema(message_files(messages[0])[0].file_path).field('payload')
    assert 'typed_value' in physical.type.names
    check_ids(physical.type)
    reader = table.new_read_builder()
    actual = reader.new_read().to_arrow(reader.new_scan().plan().splits()).sort_by('id')['payload'].to_pylist()
    assert [None if value is None else GenericVariant.from_arrow_struct(value).to_python()
            for value in actual] == [{'age': 30, 'city': 'Beijing'}, [1, 2, 3], None]
