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

from dataclasses import replace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon.utils.arrow_utils import convert_rows_to_arrow_batch
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.read.table_read import PythonReader
from pypaimon.execution.python.read import builder as python_builder
from pypaimon.execution.python.read.projection import extract_array, reader_adapter
from pypaimon.common.read_projection import OutputProjection
from pypaimon.schema.variant_read_type import with_variant_extractions
from pypaimon.schema.data_types import AtomicType, DataField


@pytest.mark.parametrize('rows,names,expected', [
    ([(1, 2), (3, 4)], ['id', 'id'], [[1, 3], [2, 4]]),
    ([(), ()], [], []),
    ([], ['id'], [[]]),
])
def test_convert_rows_preserves_positional_columns_and_shape(rows, names, expected):
    schema = pa.schema([(name, pa.int32()) for name in names], metadata={'source': 'test'})
    batch = convert_rows_to_arrow_batch(rows, schema)
    assert batch.schema.equals(schema, check_metadata=True)
    assert batch.num_rows == len(rows)
    assert [column.to_pylist() for column in batch.columns] == expected


class _Split:
    def __init__(self, file_name='data.parquet', file_size=1):
        self.files = [Mock(file_name=file_name, file_size=file_size, row_count=1, extra_files=[], write_cols=None)]


def _table_read(limit=None):
    read = PythonReader(Mock(_read=python_builder), None, [DataField(0, 'id', AtomicType('INT'))], limit=limit)
    read.table.is_primary_key_table = False
    read.table.options.get.side_effect = CoreOptions.from_dict({}).get
    read.table.options.file_format.return_value = 'parquet'
    read.table.options.blob_descriptor_fields.return_value = set()
    read.table.options.blob_view_fields.return_value = set()
    read.table.fields = read.read_type
    return read


def _id_batch(values):
    return pa.record_batch(
        [pa.array(values, type=pa.int32())], names=['id'])


def test_extract_array_skips_mask_for_valid_parent():
    parent = pa.array([
        {'value': 1},
        {'value': None},
        {'value': 3},
    ], type=pa.struct([('value', pa.int32())]))
    batch = pa.record_batch([parent.slice(1)], names=['payload'])

    with patch('pypaimon.execution.python.read.projection.pc.is_null',
               side_effect=AssertionError('unneeded parent null mask')):
        assert extract_array(batch, ['payload', 'value']).to_pylist() == [None, 3]


def test_extract_array_preserves_null_parent():
    parent = pa.array([
        {'value': 1},
        None,
        {'value': 3},
    ], type=pa.struct([('value', pa.int32())]))
    batch = pa.record_batch([parent], names=['payload'])

    assert extract_array(batch, ['payload', 'value']).to_pylist() == [1, None, 3]


def test_variant_fields_never_silently_falls_back_to_python():
    read = _table_read()
    read = replace(read, read_type=with_variant_extractions(
        [DataField(0, 'payload', AtomicType('VARIANT'))],
        {'payload': {
            'paths': ['$.ratio'],
            'target_type': pa.float32(),
            'fail_on_error': False,
        }}))
    read.table.fields = read.read_type
    read._adapter_read_type, _ = reader_adapter(read.read_type, read.table.fields)
    read._scan_read_type = read._adapter_read_type
    read._output_column_names = ['payload']
    read = replace(read, output_projection=OutputProjection([('ratio', ['payload', '0'])], True))

    with pytest.raises(RuntimeError, match='native.enabled is false'):
        read.to_arrow([_Split()])


def test_python_batch_reader_closes_retained_batch_iterator():
    from pypaimon.execution.python.read.table_read import PythonTableRead

    read = _table_read()
    read._read_parallelism = 2
    closed = []

    def batches():
        try:
            yield _id_batch([1])
            yield _id_batch([2])
        finally:
            closed.append(True)

    iterator = batches()
    with patch.object(PythonTableRead, '_arrow_batch_generator', return_value=iterator):
        with read.to_arrow_batch_reader([_Split(), _Split()]) as reader:
            assert reader.read_next_batch().column('id').to_pylist() == [1]
    assert closed == [True]


@pytest.mark.parametrize('method_name', ['to_arrow', 'to_arrow_batch_reader'])
@pytest.mark.parametrize('parallelism', [None, 16])
def test_default_blob_parallelism_stays_serial_on_python(method_name, parallelism):
    read = _table_read()
    read._read_parallelism = None
    split = _Split()
    schema = pa.schema([('id', pa.int32())])
    python_path = 'pypaimon.execution.python.read.table_read.PythonTableRead.'
    batch = _id_batch([1])
    with patch('pypaimon_rust.TableRead.to_arrow',
               side_effect=RuntimeError('setup failed')) as native, \
            patch(python_path + '_arrow_batch_generator', return_value=iter([batch])) as python_read:
        result = getattr(read, method_name)([split], parallelism=parallelism)
        if method_name != 'to_arrow':
            result = result.read_all()
    assert result.to_pydict() == {'id': [1]}
    python_read.assert_called_once_with([split], schema, 1)
    native.assert_not_called()


def test_python_batch_reader_preserves_blob_worker_cap():
    read = _table_read()
    splits = [_Split() for _ in range(16)]
    schema = pa.schema([('id', pa.int32())])
    with patch('pypaimon.execution.python.read.table_read.PythonTableRead._arrow_batch_generator',
               return_value=iter([_id_batch([1])])) as python_read:
        result = read.to_arrow_batch_reader(splits, parallelism=16, blob_parallelism=16).read_all()
    assert result.to_pydict() == {'id': [1]}
    python_read.assert_called_once_with(splits, schema, 4)


@pytest.fixture(params=[True, False], ids=['native', 'python'])
def builder(tmp_path, request):
    from pypaimon.tests.read_execution_protocol_test import _table
    return _table(tmp_path, request.param).new_read_builder()


@pytest.mark.parametrize('parallelism', [None, 1, 4])
@pytest.mark.parametrize('limit', [0, 1, 4, None])
def test_read_applies_one_limit_in_input_order(builder, parallelism, limit):
    scan = builder.new_scan()
    splits = [split for i in (2, 0, 1) for split in scan.with_row_position_slice(i, i + 1).plan().splits()]
    if limit is not None:
        builder.with_limit(limit)
    read = builder.new_read()
    result = read.to_arrow(splits, parallelism=parallelism, blob_parallelism=2)
    assert result.to_pydict() == {'id': [3, 1, 2][:limit]}
    with read.to_arrow_batch_reader(splits, parallelism=parallelism, blob_parallelism=2) as reader:
        assert reader.schema.equals(result.schema)
        assert reader.read_all().num_rows == result.num_rows


@pytest.mark.parametrize('method', ['to_arrow', 'to_arrow_batch_reader'])
@pytest.mark.parametrize('split_count', [0, 1])
@pytest.mark.parametrize('workers', [0, -1])
def test_read_rejects_invalid_blob_parallelism_before_core(builder, method, split_count, workers):
    read = builder.new_read()
    with pytest.raises(ValueError, match='blob_parallelism must be >= 1'):
        getattr(read, method)([_Split()] * split_count, blob_parallelism=workers)


def test_empty_read_uses_projected_schema(builder):
    read = builder.with_projection({'key': 'id'}).new_read()
    result = read.to_arrow([])
    assert result.to_pydict() == {'key': []}
    with read.to_arrow_batch_reader([]) as reader:
        assert reader.schema.equals(result.schema, check_metadata=True)
        assert list(reader) == []


def test_read_conversions_preserve_aliases_and_limit(builder):
    pytest.importorskip('pandas')
    reader = builder.with_projection({'key': 'id'}).with_limit(2).new_read()
    plan = builder.new_scan().plan()
    assert reader.to_pandas(plan, parallelism=2)['key'].tolist() == [1, 2]
    assert [row.get_field(0) for row in reader.to_iterator(plan)] == [1, 2]


def test_duckdb_registration(builder):
    duckdb = pytest.importorskip('duckdb')
    reader = builder.new_read()
    with duckdb.connect() as con:
        reader.to_duckdb(builder.new_scan().plan(), 'items', connection=con)
        assert con.sql('select sum(id) from items').fetchone() == (6,)


def test_native_rejects_unserializable_splits(tmp_path):
    from pypaimon.tests.read_execution_protocol_test import _table
    reader = _table(tmp_path, True).new_read_builder().new_read()
    with pytest.raises((TypeError, ValueError)):
        reader.to_arrow([_Split()])
