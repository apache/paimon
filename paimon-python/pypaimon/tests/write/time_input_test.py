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


"""TIME columns are stored in milliseconds, whatever time unit the input uses."""

import datetime

import pandas as pd
import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.schema.arrow_schema import normalize_arrow_times

UNITS = [pa.time32('s'), pa.time32('ms'), pa.time64('us'), pa.time64('ns')]
TIMES = [datetime.time(1, 2, 3), None, datetime.time(23, 59, 59)]


def _table(tmp_path, schema, **kwargs):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.times', Schema.from_pyarrow_schema(schema, **kwargs), False)
    return catalog.get_table('default.times')


def _write(table, data, method='write_arrow'):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        getattr(writer, method)(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _read(table):
    builder = table.new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan().splits()).sort_by('id')


@pytest.mark.parametrize('file_format', ['parquet', 'orc', 'avro'])
@pytest.mark.parametrize('unit', UNITS, ids=str)
def test_write_every_time_unit(tmp_path, unit, file_format):
    data = pa.table({'id': [1, 2, 3], 't': pa.array(TIMES, unit)})
    table = _table(tmp_path, data.schema, options={'file.format': file_format})
    _write(table, data)
    _write(table, data.slice(1).to_batches()[0], 'write_arrow_batch')
    result = _read(table)
    assert result.schema.field('t').type == pa.time32('ms')
    assert result.to_pydict() == {
        'id': [1, 2, 2, 3, 3], 't': [TIMES[0], None, None, TIMES[2], TIMES[2]]}


def test_write_table_inferred_from_pandas(tmp_path):
    data = pa.Table.from_pandas(pd.DataFrame({'id': [1, 2, 3], 't': TIMES}))
    assert data.schema.field('t').type == pa.time64('us')
    table = _table(tmp_path, data.schema)
    _write(table, data)
    assert _read(table).column('t').to_pylist() == TIMES


@pytest.mark.parametrize('unit', UNITS, ids=str)
def test_time_primary_and_partition_keys(tmp_path, unit):
    schema = pa.schema([pa.field('id', pa.int64(), nullable=False), pa.field('t', unit, nullable=False),
                        ('v', pa.string())])
    table = _table(tmp_path, schema, primary_keys=['id', 't'], partition_keys=['t'], options={'bucket': '1'})
    times = [TIMES[0], TIMES[2]]
    _write(table, pa.table({'id': [1, 2], 't': pa.array(times, unit), 'v': ['a', 'b']}, schema=schema))
    _write(table, pa.table({'id': [1], 't': pa.array(times[:1], unit), 'v': ['c']}, schema=schema))
    assert _read(table).to_pydict() == {'id': [1, 2], 't': times, 'v': ['c', 'b']}


@pytest.mark.parametrize('unit', UNITS, ids=str)
def test_nested_times(tmp_path, unit):
    schema = pa.schema([('id', pa.int64()), ('items', pa.list_(unit)), ('row', pa.struct([('t', unit)])),
                        ('by_name', pa.map_(pa.string(), unit))])
    rows = {'id': [1, 2], 'items': [TIMES, None], 'row': [{'t': TIMES[0]}, None],
            'by_name': [[('a', TIMES[2]), ('b', None)], None]}
    table = _table(tmp_path, schema)
    _write(table, pa.table(rows, schema=schema))
    assert _read(table).to_pydict() == rows


@pytest.mark.parametrize('values', [
    pa.array([1_234], pa.time64('us')), pa.array([1_000_001], pa.time64('ns')),
    pa.array([[1_234]], pa.list_(pa.time64('us'))),
], ids=['us', 'ns', 'nested'])
def test_more_precise_times_are_rejected(tmp_path, values):
    data = pa.table({'id': [1], 't': values})
    table = _table(tmp_path, data.schema)
    with pytest.raises(ValueError, match="Cannot convert column 't' to TIME.*would lose data"):
        _write(table, data)


def test_time_is_not_written_to_other_types(tmp_path):
    table = _table(tmp_path, pa.schema([('id', pa.int64()), ('t', pa.int32())]))
    with pytest.raises(ValueError, match="Input schema isn't consistent"):
        _write(table, pa.table({'id': [1], 't': pa.array(TIMES[:1], pa.time64('us'))}))


@pytest.mark.parametrize('factory', [pa.Table, pa.RecordBatch])
def test_normalization_keeps_schema_and_other_columns(factory):
    schema = pa.schema([pa.field('id', pa.int64(), nullable=False),
                        pa.field('t', pa.time64('us'), metadata={b'description': b'start'})], metadata={b'a': b'b'})
    data = factory.from_arrays([pa.array([1, 2, 3]), pa.array(TIMES, pa.time64('us'))], schema=schema)
    result = normalize_arrow_times(data)
    assert isinstance(result, factory)
    assert result.schema.equals(schema.set(1, schema[1].with_type(pa.time32('ms'))), check_metadata=True)
    assert result.to_pydict() == data.to_pydict()
    assert normalize_arrow_times(result) is result
