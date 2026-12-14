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

"""Public format writes preserve behavior while backend I/O stays in execution."""

import inspect
import itertools
import json
import posixpath
import re
import shutil
from collections import defaultdict
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path
import subprocess
import sys
import time as system_time
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.write.format_table_write import PythonFormatTableWrite
from pypaimon.execution.python.write.partition_spec import _UNREPRESENTABLE_PARTITION_VALUE, _partition_spec_value
from pypaimon.table.format import Format, FormatTable, FormatTableCommit, FormatTableWrite


def _table(tmp_path, options=None, pa_schema=None, partition_keys=None):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    schema = Schema.from_pyarrow_schema(
        pa_schema or pa.schema([('id', pa.int32()), ('pt', pa.string())]),
        partition_keys=partition_keys or ['pt'], options=options or {})
    catalog.create_table('default.data', schema, False)
    table = catalog.get_table('default.data')
    return FormatTable(table.file_io, table.identifier, table.table_schema,
                       str(tmp_path / 'format'), Format.PARQUET)


def _rows(paths):
    return sorted(
        row['id']
        for path in paths
        for row in pq.ParquetFile(path).read().to_pylist())


@pytest.mark.parametrize('format_option', ['file.format', 'vector.file.format'])
def test_removed_lance_format_cannot_publish_data(tmp_path, format_option):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32(), 2))])
    options = {
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        format_option: 'lance',
    }
    table = None
    writer = None
    try:
        with pytest.raises(ValueError, match='[Uu]nsupported.*lance'):
            catalog.create_table('default.removed', Schema.from_pyarrow_schema(schema, options=options), False)
            table = catalog.get_table('default.removed')
            writer = table.new_batch_write_builder().new_write()
            writer.write_arrow(pa.Table.from_pylist([{'id': 1, 'embedding': [1.0, 2.0]}], schema=schema))
            writer.prepare_commit()
    finally:
        if writer is not None:
            writer.abort()
            writer.close()
    if table is not None:
        assert table.snapshot_manager().get_latest_snapshot() is None


def test_public_format_import_does_not_import_python_execution():
    code = """
import sys
from pypaimon.table.format import FormatTableWrite, FormatTableCommit
assert FormatTableWrite.__module__ == 'pypaimon.table.format.format_table_write'
assert FormatTableCommit.__module__ == 'pypaimon.table.format.format_table_commit'
for name in ('format_table_write', 'format_table_commit'):
    assert 'pypaimon.execution.python.write.' + name not in sys.modules
"""
    subprocess.run([sys.executable, '-c', code], check=True)


def test_format_write_public_types_and_partitioned_rolling(tmp_path):
    table = _table(tmp_path, {'target-file-row-num': '2'})
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    assert type(writer) is FormatTableWrite
    assert type(commit) is FormatTableCommit
    assert writer.table is table
    assert commit.table is table

    writer.write_arrow(pa.table({'id': [1, 2, 3, 4, 5], 'pt': ['a', 'a', 'b', 'b', 'b']}))
    messages = writer.prepare_commit()
    paths = messages[0].written_paths
    assert sorted(pq.ParquetFile(path).metadata.num_rows for path in paths) == [1, 2, 2]
    assert _rows(paths) == [1, 2, 3, 4, 5]
    assert writer.prepare_commit() == messages
    commit.commit(messages)
    with pytest.raises(RuntimeError, match='only one commit'):
        commit.commit(messages)
    writer.close()
    commit.close()


@pytest.mark.parametrize('only_value', [False, True])
@pytest.mark.parametrize('legacy', [False, True])
def test_format_partition_paths_round_trip(tmp_path, only_value, legacy):
    schema = pa.schema([('pt/key', pa.string()), ('id', pa.int32()), ('flag', pa.bool_()),
                        ('day', pa.date32()), ('amount', pa.decimal128(10, 9))])
    keys = ['pt/key', 'flag', 'day', 'amount']
    table = _table(tmp_path, {'partition.legacy-name': str(legacy).lower(),
                              'partition.default-name': '__NULL/VALUE__',
                              'format-table.partition-path-only-value': str(only_value).lower()}, schema, keys)
    data = pa.Table.from_pydict({'pt/key': ['a/b=% 中', None], 'id': [1, 2], 'flag': [True, False],
                                'day': [date(1970, 1, 2)] * 2, 'amount': [Decimal('0E-9')] * 2}, schema=schema)
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_arrow(data)
        paths = writer.prepare_commit()[0].written_paths
    finally:
        writer.close()
    for path, string, flag in zip(paths, ['a%2Fb%3D%25 中', '__NULL%2FVALUE__'], ['true', 'false']):
        values = [string, flag, '1' if legacy else '1970-01-02', '0.000000000']
        parts = values if only_value else [k + '=' + v for k, v in zip(['pt%2Fkey'] + keys[1:], values)]
        assert Path(path).parent.relative_to(table.location()).as_posix() == '/'.join(parts)
        assert pq.ParquetFile(path).schema_arrow.names == ['id']
    result = _read(table)
    assert sorted(result.to_pylist(), key=lambda row: row['id']) == data.to_pylist()


@pytest.mark.parametrize('root_name', ['with space', 'with%20space'])
def test_format_file_uri_root_preserves_partition_escapes(tmp_path, root_name):
    table = _table(tmp_path)
    root = tmp_path / root_name / 'table'
    table._location = root.as_uri()
    directory = root / 'pt=a%2Fb'
    directory.mkdir(parents=True)
    pq.write_table(pa.table({'id': [1]}, schema=pa.schema([('id', pa.int32())])), str(directory / 'old.parquet'))
    # Directories of another key, or without '=', are not partitions of this table and are skipped.
    for row_id, name in [(98, 'other=c'), (99, 'nokey')]:
        (root / name).mkdir()
        pq.write_table(pa.table({'id': [row_id]}, schema=pa.schema([('id', pa.int32())])),
                       str(root / name / 'old.parquet'))
    assert _read(table).to_pylist() == [{'id': 1, 'pt': 'a/b'}]
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_pandas(pd.DataFrame({'id': [2], 'pt': ['a/b']}))
    finally:
        writer.close()
    assert len(list(directory.glob('*.parquet'))) == 2
    assert _read_values(table) == [{'id': 1, 'pt': 'a/b'}, {'id': 2, 'pt': 'a/b'}]


@pytest.mark.parametrize('data_type,value,text', [
    (pa.bool_(), True, 'TRUE'), (pa.date32(), date(1970, 1, 2), '1970-1-2'),
    (pa.timestamp('us'), datetime(2024, 1, 2, 12, 34), '2024-01-02 12:34:00'),
    (pa.time32('ms'), time(12, 34), '12:34:00'), (pa.binary(), b'a/b', 'a/b'),
])
def test_format_partition_equality_filters(tmp_path, data_type, value, text):
    schema = pa.schema([('id', pa.int32()), ('pt', data_type)])
    table = _table(tmp_path, pa_schema=schema)
    _write(table, pa.Table.from_pydict({'id': [1, 2], 'pt': [value, None]}, schema=schema))
    assert _ids(table, equal=('pt', value)) == _ids(table, {'pt': text}) == [1]


@pytest.mark.skipif(not hasattr(system_time, 'tzset'), reason='requires POSIX timezone support')
@pytest.mark.parametrize('legacy', [False, True])
@pytest.mark.parametrize('unit', ['us', 'ns'])
def test_format_ltz_partitions_in_local_timezone(tmp_path, legacy, unit):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.timestamp(unit, tz='UTC'))])
    table = _table(tmp_path, {'partition.legacy-name': str(legacy).lower()}, schema)
    data = pa.Table.from_pydict({'id': [1, 2], 'pt': [
        pd.Timestamp('2024-01-02T12:00:00.123456789Z'), pd.Timestamp('2024-07-02T12:00:00.123456789Z')]}, schema)
    try:
        with patch.dict('os.environ', {'TZ': 'America/New_York'}):
            system_time.tzset()
            _write(table, data)
            for result in _reads(table):
                assert sorted(result.to_pylist(), key=lambda row: row['id']) == data.to_pylist()
            value = data['pt'][0].as_py()
            local = pd.Timestamp(value).tz_convert('America/New_York').tz_localize(None).isoformat(sep=' ')
            assert _ids(table, equal=('pt', value)) == _ids(table, {'pt': local}) == [1]
    finally:
        system_time.tzset()


@pytest.mark.skipif(not hasattr(system_time, 'tzset'), reason='requires POSIX timezone support')
@pytest.mark.parametrize('legacy', [False, True])
def test_format_static_overwrite_of_ltz_takes_local_time(tmp_path, legacy):
    # A static LTZ value is a local time, as a partition filter's is, also where legacy names keep UTC fields.
    schema = pa.schema([('id', pa.int32()), ('pt', pa.timestamp('us', tz='UTC'))])
    table = _table(tmp_path, {'partition.legacy-name': str(legacy).lower()}, schema)
    value = datetime(2024, 1, 2, 12, tzinfo=timezone.utc)
    try:
        with patch.dict('os.environ', {'TZ': 'America/New_York'}):
            system_time.tzset()
            _write_rows(table, [{'id': 1, 'pt': value}], schema)
            assert [row[0] for row in _read_rows(table, {'pt': '2024-01-02 07:00:00'})] == [1]
            _write_rows(table, [{'id': 2, 'pt': value}], schema, overwrite={'pt': '2024-01-02 07:00:00'})
            assert [row[0] for row in _read_rows(table)] == [2]
    finally:
        system_time.tzset()


@pytest.mark.parametrize('data_type,value,literal', [
    # 0.1000000001 spells no FLOAT, though 0.1f is the nearest.
    (pa.int32(), 1, 1.5), (pa.int32(), 1, None), (pa.float32(), 0.1, 0.1000000001),
    (pa.decimal128(4, 2), Decimal('1.00'), '99999'),
    (pa.timestamp('us'), datetime(2024, 1, 2), pd.Timestamp('2024-01-02 00:00:00.000000001')),
])
def test_format_equality_does_not_narrow_literals(tmp_path, data_type, value, literal):
    schema = pa.schema([('id', pa.int32()), ('pt', data_type)])
    table = _table(tmp_path, pa_schema=schema)
    _write(table, pa.Table.from_pydict({'id': [1, 2], 'pt': [value, None]}, schema))
    reader = table.new_read_builder()
    predicate = reader.new_predicate_builder().equal('pt', literal)
    assert reader.with_filter(predicate).new_scan().plan().splits() == []
    assert _read(table, {'pt': None})['id'].to_pylist() == [2]


def test_format_float_literal_selects_the_float_it_spells(tmp_path):
    # Python has no single-precision literal: 0.1 is 0.1f, in this version's directory and in Java's, as '0.1' is.
    schema = pa.schema([('id', pa.int32()), ('pt', pa.float32())])
    table = _table(tmp_path, pa_schema=schema)
    _write_rows(table, [{'id': 1, 'pt': 0.1}], schema)
    java = Path(table.location()) / 'pt=0.1'
    java.mkdir()
    pq.write_table(pa.table({'id': pa.array([2], pa.int32())}), str(java / 'data-java.parquet'))
    for literal in (0.1, '0.1'):
        assert _ids(table, {'pt': literal}) == _ids(table, equal=('pt', literal)) == [1, 2]


@pytest.mark.parametrize('data_type,value,other,literal', [
    # An element of a pandas Series or of its array is a NumPy scalar, such as numpy.bool_, which is no Python bool.
    (pa.bool_(), True, False, pd.Series([True]).iloc[0]),
    (pa.int32(), 1, 2, pd.Series([1]).iloc[0]),
    (pa.float32(), 0.1, 0.2, pd.Series([0.1], dtype='float32').iloc[0]),
    (pa.timestamp('us'), datetime(2024, 1, 2), datetime(2024, 1, 3),
     pd.Series([pd.Timestamp('2024-01-02')]).to_numpy()[0]),
])
def test_format_partition_values_of_numpy_scalars(tmp_path, data_type, value, other, literal):
    schema = pa.schema([('id', pa.int32()), ('pt', data_type)])
    table = _table(tmp_path, pa_schema=schema)
    _write_rows(table, [{'id': 1, 'pt': value}, {'id': 2, 'pt': other}], schema)
    assert [row[0] for row in _read_rows(table, {'pt': literal})] == [1]
    assert _read(table, equal=('pt', literal))['id'].to_pylist() == [1]
    _write_rows(table, [{'id': 3, 'pt': value}], schema, overwrite={'pt': literal})
    assert [row[0] for row in _read_rows(table)] == [2, 3]


@pytest.mark.parametrize('data_type,value,missing', [
    # Only None and the default partition name select the null partition, not a missing value of pandas or NumPy.
    (pa.timestamp('us'), datetime(2024, 1, 2), pd.NaT),
    (pa.timestamp('us'), datetime(2024, 1, 2), pd.Series([pd.NaT], dtype='datetime64[ns]').to_numpy()[0]),
    (pa.int32(), 1, pd.NA),
    (pa.string(), 'a', pd.NA),
])
def test_format_partition_values_refuse_missing_values(tmp_path, data_type, value, missing):
    schema = pa.schema([('id', pa.int32()), ('pt', data_type)])
    table = _table(tmp_path, pa_schema=schema)
    _write_rows(table, [{'id': 1, 'pt': value}, {'id': 2, 'pt': None}], schema)
    with pytest.raises(ValueError, match='cannot be represented as'):
        table.new_read_builder().with_partition_filter({'pt': missing})
    with pytest.raises(ValueError, match='cannot be represented as'):
        _write_rows(table, [{'id': 3, 'pt': None}], schema, overwrite={'pt': missing})
    assert [row[0] for row in _read_rows(table)] == [1, 2]


@pytest.mark.parametrize('data_type', [pa.float32(), pa.float64()])
def test_format_filter_skips_unparseable_partition_names(tmp_path, data_type):
    schema = pa.schema([('id', pa.int32()), ('pt', data_type)])
    table = _table(tmp_path, pa_schema=schema)
    for i, name in enumerate(['1.0', 'inf', '-inf', 'nan']):
        directory = Path(table.location()) / ('pt=' + name)
        directory.mkdir(parents=True)
        pq.write_table(pa.Table.from_pydict({'id': [i], 'pt': [float(name)]}, schema), str(directory / 'old.parquet'))
    assert _read(table, equal=('pt', 1.0))['id'].to_pylist() == [0]
    with pytest.raises(ValueError, match='Invalid floating partition value'):
        table.new_read_builder().with_partition_filter({'pt': 'inf'})


def test_format_reads_float_partition_names_of_either_jdk(tmp_path):
    # Float.toString names 268873285632f 2.68873286E11 before JDK 19 and 2.6887329E11 since.
    schema = pa.schema([('id', pa.int32()), ('pt', pa.float32())])
    table = _table(tmp_path, pa_schema=schema)
    for i, name in enumerate(['2.68873286E11', '2.6887329E11', '1.0']):
        directory = Path(table.location()) / ('pt=' + name)
        directory.mkdir(parents=True)
        pq.write_table(pa.Table.from_pydict({'id': [i]}, pa.schema([('id', pa.int32())])),
                       str(directory / 'data.parquet'))
    assert _ids(table) == [0, 1, 2]
    assert _ids(table, equal=('pt', 268873285632.0)) == _ids(table, {'pt': '2.6887329E11'}) == [0, 1]


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.CSV, Format.JSON])
@pytest.mark.parametrize('nullable', [False, True])
def test_format_reads_old_and_new_partitioned_files(tmp_path, file_format, nullable):
    schema = pa.schema([pa.field('pt', pa.int32(), nullable), ('id', pa.int64())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = file_format
    directory = Path(table.location()) / 'pt=1'
    directory.mkdir(parents=True)
    # The old file's own value differs from its directory, whose value a read takes, as Java does.
    old = pa.Table.from_pydict({'pt': [5], 'id': [1]}, schema=pa.schema([
        pa.field('pt', pa.int64(), not nullable), ('id', pa.int64())]))
    path = str(directory / ('old.' + file_format.value))
    if file_format == Format.PARQUET:
        pq.write_table(old, path)
    elif file_format == Format.CSV:
        import pyarrow.csv as csv
        csv.write_csv(old, path)
    else:
        Path(path).write_text('{"pt":5,"id":1}\n')
    _write(table, pa.Table.from_pydict({'pt': [1], 'id': [2]}, schema=schema))
    result = _read(table)
    assert result.schema == schema
    assert sorted(result.to_pylist(), key=lambda row: row['id']) == [{'pt': 1, 'id': 1}, {'pt': 1, 'id': 2}]


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.CSV, Format.JSON])
def test_format_reads_earlier_files_without_a_nullable_column(tmp_path, file_format):
    # Earlier versions wrote the columns of the input; this version writes a nullable column it leaves out as null.
    schema = pa.schema([('id', pa.int32()), ('c', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = file_format
    _write_earlier_version_file(table, 'pt=a', {'id': 1, 'pt': 'a'}, _STRING_SCHEMA,
                                f'data-old.{file_format.value}', file_format)
    _write_rows(table, [{'id': 2, 'pt': 'a'}], _STRING_SCHEMA)
    assert _read_values(table) == [{'id': 1, 'c': None, 'pt': 'a'}, {'id': 2, 'c': None, 'pt': 'a'}]
    assert _read_rows(table, {'pt': 'a'}) == [(1, 'a'), (2, 'a')]


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.CSV, Format.JSON])
def test_format_reads_earlier_values_of_another_type_by_their_directory(tmp_path, file_format):
    # Earlier versions wrote the DOUBLE 1.0 of a STRING partition to pt=1.0. A read and a filter take the directory's
    # value, as Java does, though the file keeps 1.0, which casts to '1', so an overwrite of '1.0' is refused.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    table._format = file_format
    doubles = pa.schema([('id', pa.int32()), ('pt', pa.float64())])
    _write_earlier_version_file(table, 'pt=1.0', {'id': 1, 'pt': 1.0}, doubles, f'data-old.{file_format.value}',
                                file_format)
    assert _read_rows(table) == [(1, '1.0')]
    assert _read_rows(table, {'pt': '1.0'}) == [(1, '1.0')]
    assert _read_rows(table, {'pt': '1'}) == []
    _write_rows(table, [{'id': 2, 'pt': '1'}], _STRING_SCHEMA, overwrite={})
    assert _read_rows(table) == [(1, '1.0'), (2, '1')]
    _assert_overwrite_refused(table, [{'id': 3, 'pt': '1.0'}], _STRING_SCHEMA, {})


def test_format_overwrite_replaces_the_files_below_the_partition_directory(tmp_path):
    # Java reads the files below a partition's directory as the partition's, but not those of hidden directories.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    directory = Path(table.location()) / 'pt=a'
    [old] = directory.glob('data-*')
    for name in ('subdir', '_temporary'):
        (directory / name).mkdir()
        shutil.copy(old, directory / name / old.name)
    _write_rows(table, [{'id': 2, 'pt': 'a'}], _STRING_SCHEMA, overwrite={'pt': 'a'})
    assert _read_rows(table) == [(2, 'a')]
    assert not (directory / 'subdir' / old.name).exists()
    assert (directory / '_temporary' / old.name).exists()


def test_format_csv_reads_partition_values_that_spell_the_null_literal(tmp_path):
    # A table of only partition columns keeps them in its CSV files, where 1 spells the null literal; a read takes
    # the directory's value.
    schema = pa.schema([('pt', pa.int32())])
    table = _table(tmp_path, {'csv.null-literal': '1'}, schema)
    table._format = Format.CSV
    _write_rows(table, [{'pt': 1}, {'pt': None}], schema)
    assert _read_values(table) == [{'pt': 1}, {'pt': None}]
    assert _read_values(table, {'pt': '1'}) == [{'pt': 1}]


@pytest.mark.parametrize('projection', [['id'], ['id', 'pt']])
def test_format_reads_retained_csv_time_partition(tmp_path, projection):
    schema = pa.schema([('id', pa.int64()), ('pt', pa.time32('ms'))])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    directory = Path(table.location()) / 'pt=45296789'
    directory.mkdir(parents=True)
    (directory / 'old.csv').write_text('id,pt\n1,12:34:56.789\n')
    reader = table.new_read_builder().with_projection(projection)
    result = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    expected = {'id': [1], 'pt': [time(12, 34, 56, 789000)]}
    assert result.to_pydict() == {key: expected[key] for key in projection}
    assert result.schema == pa.schema([schema.field(key) for key in projection])


@pytest.mark.parametrize('data_type,values,static,expected', [
    # A static value selects the partition of its value in the partition type, also as text, as Java casts it.
    (pa.bool_(), [True], 'true', [99]), (pa.bool_(), [True], True, [99]),
    (pa.decimal128(4, 2), [Decimal('1.00')], '1.0', [99]),
    # Rows of DECIMAL(4, 2) name the directory 1.00, which Decimal('1.0') selects.
    (pa.decimal128(4, 2), [Decimal('1.00')], Decimal('1.0'), [99]),
    (pa.float64(), [1.0], '1', [99]), (pa.date32(), [date(2024, 1, 2)], '2024-01-02', [99]),
    (pa.float64(), [float('nan')], 'NaN', [99]),
    (pa.string(), [None], '__DEFAULT_PARTITION__', [99]), (pa.string(), ['  '], '__DEFAULT_PARTITION__', [99]),
    (pa.string(), [''], '', [99]),
    # A float is also the FLOAT that it spells.
    (pa.float32(), [0.1, 0.2], 0.1, [2, 99]),
    # 0.0 and -0.0 are equal in Python but name different directories, as in Java.
    (pa.float64(), [-0.0], '0.0', [1, 99]),
])
def test_format_static_overwrite_replaces_the_partition_of_its_value(tmp_path, data_type, values, static, expected):
    schema = pa.schema([('id', pa.int32()), ('pt', data_type)])
    table = _table(tmp_path, pa_schema=schema)
    for rows, overwrite in [(list(enumerate(values, 1)), None), ([(99, values[0])], {'pt': static})]:
        builder = table.new_batch_write_builder()
        builder = builder.overwrite(overwrite) if overwrite else builder
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(pa.Table.from_pylist([{'id': i, 'pt': v} for i, v in rows], schema=schema))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()
    assert [row[0] for row in _read_rows(table)] == expected


@pytest.mark.parametrize('data_type,values,static,message', [
    # A static value names the partition whose value it is, not the one it rounds to,
    (pa.int32(), [1], 1.5, 'cannot be represented as'),
    (pa.timestamp('ms'), [datetime(2024, 1, 2)], datetime(2024, 1, 2, 0, 0, 0, 1), 'cannot be represented as'),
    (pa.float32(), [0.1], 0.1000000001, 'cannot be represented as'),
    (pa.decimal128(4, 2), [Decimal('1.23')], Decimal('1.234'), 'cannot be represented as'),
    # nor the null partition where it overflows,
    (pa.decimal128(4, 2), [None, Decimal('1.00')], '99999', "'99999' cannot be represented"),
    # nor a value whose directory it shares: b'\xff' and b'\xef\xbf\xbd' both name the directory of U+FFFD.
    (pa.binary(), [b'\xef\xbf\xbd'], b'\xff', r"Partition value b'\\xff' of 'pt' cannot be written"),
])
def test_format_static_overwrite_refuses_value_of_no_partition(tmp_path, data_type, values, static, message):
    schema = pa.schema([('id', pa.int32()), ('pt', data_type)])
    table = _table(tmp_path, pa_schema=schema)
    _write_rows(table, [{'id': i, 'pt': v} for i, v in enumerate(values, 1)], schema)
    with pytest.raises(ValueError, match=message):
        table.new_batch_write_builder().overwrite({'pt': static}).new_write()
    assert [row[0] for row in _read_rows(table)] == list(range(1, len(values) + 1))


def _decimal_table_with_null_partition(tmp_path):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.decimal128(4, 2))])
    table = _table(tmp_path, pa_schema=schema)
    _write(table, pa.Table.from_pydict({'id': [1, 2], 'pt': [None, Decimal('1.00')]}, schema=schema))
    return table


def test_format_partition_filter_rejects_unconvertible_value(tmp_path):
    table = _decimal_table_with_null_partition(tmp_path)
    with pytest.raises(ValueError, match="'99999' cannot be represented"):
        table.new_read_builder().with_partition_filter({'pt': '99999'})
    for spec in ({'pt': None}, {'pt': '__DEFAULT_PARTITION__'}):
        assert _read(table, spec)['id'].to_pylist() == [1]


@pytest.mark.parametrize('value,message', [
    ('_hidden', 'cannot be written in a value-only partition'),
    ('.hidden', 'cannot be written in a value-only partition'),
    ('.', 'cannot be used as a partition path component'),
    ('..', 'cannot be used as a partition path component'),
])
def test_format_value_only_layout_rejects_hidden_values(tmp_path, value, message):
    table = _table(tmp_path, options={'format-table.partition-path-only-value': 'true'})
    with pytest.raises(ValueError, match=message):
        _write(table, pa.Table.from_pydict({'id': [1], 'pt': [value]}, schema=_STRING_SCHEMA))


@pytest.mark.parametrize('key', ['', '_pt', './pt', '.pt'])
def test_format_write_refuses_partition_keys_that_reads_do_not_take(tmp_path, key):
    # =a names no key, as Java requires one, and scans skip directories whose names start with '_' or '.', such as
    # .%2Fpt=a of the key './pt'.
    schema = pa.schema([('id', pa.int32()), (key, pa.string())])
    table = _table(tmp_path, pa_schema=schema, partition_keys=[key])
    with pytest.raises(ValueError, match=f"Partition key '{re.escape(key)}' cannot be written"):
        _write(table, pa.Table.from_pylist([{'id': 1, key: 'a'}], schema=schema))
    assert _table_files(table) == []


def test_format_text_write_rejects_table_with_only_partition_columns(tmp_path):
    table = _table(tmp_path, pa_schema=pa.schema([('pt', pa.string())]))
    table._format = Format.TEXT
    with pytest.raises(ValueError, match='at least one non-partition column'):
        table.new_batch_write_builder().new_write()


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.ORC, Format.CSV, Format.JSON])
def test_format_writes_table_with_only_partition_columns(tmp_path, file_format):
    # Files keep the partition columns of such a table, as earlier versions' do, so its rows are not lost, and
    # this version takes on such a table that an earlier version wrote.
    schema = pa.schema([('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = file_format
    earlier = ['a'] if file_format != Format.ORC else []
    if earlier:
        _write_earlier_version_file(table, 'pt=a', {'pt': 'a'}, schema, f'data-old.{file_format.value}', file_format)
    _write_rows(table, [{'pt': 'a'}, {'pt': 'b'}, {'pt': 'b'}], schema)
    assert sorted(_read_values(table, {'pt': 'a'}), key=str) == [{'pt': 'a'}] * (1 + len(earlier))
    _write_rows(table, [{'pt': 'b'}], schema, overwrite={'pt': 'b'})
    assert sorted(row['pt'] for row in _read_values(table)) == earlier + ['a', 'b']


@pytest.mark.parametrize('schema,keys', [
    (pa.schema([('v', pa.string()), ('pt', pa.string())]), ['pt']),
    (pa.schema([('v', pa.int32()), ('pt', pa.string())]), ['pt']),
    (pa.schema([('v', pa.string())]), ['v']),
])
def test_format_csv_keeps_rows_whose_file_columns_are_null(tmp_path, schema, keys):
    # Such a row is an empty line in the CSV file, which must not be skipped as blank.
    table = _table(tmp_path, pa_schema=schema, partition_keys=keys)
    table._format = Format.CSV
    values = ['', 'x', None] if pa.types.is_string(schema.field('v').type) else [1, None]
    data = pa.Table.from_pydict(
        {name: values if name == 'v' else ['a'] * len(values) for name in schema.names}, schema=schema)
    _write(table, data)
    result = _read(table)
    expected = data.to_pylist()
    if keys == ['v']:
        # A blank partition value names the default partition, which reads as null, as in Java.
        expected = [dict(row, v=row['v'] or None) for row in expected]
    elif pa.types.is_string(schema.field('v').type):
        # CSV writes a null and an empty string alike, and reads a null STRING back as an empty string, as before.
        expected = [dict(row, v=row['v'] or '') for row in expected]
    assert sorted(result.to_pylist(), key=str) == sorted(expected, key=str)


@pytest.mark.parametrize('skip_empty_lines,expected', [(None, [1, None, 2]), ('false', [1, None, 2]),
                                                       ('true', [1, 2])])
def test_format_csv_reads_empty_lines_like_java(tmp_path, skip_empty_lines, expected):
    options = {} if skip_empty_lines is None else {'csv.skip-empty-lines': skip_empty_lines}
    table = _table(tmp_path, options)
    table._format = Format.CSV
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    (directory / 'data-1.csv').write_text('id\n1\n\n2\n')
    for result in _reads(table):
        assert result['id'].to_pylist() == expected


def test_format_csv_reads_unquoted_null_words_as_strings(tmp_path):
    schema = pa.schema([('id', pa.int32()), ('v', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    # A writer that quotes only when needed, such as Java's, leaves these strings unquoted.
    (directory / 'data-1.csv').write_text('id,v\n1,NA\n2,NULL\n3,nan\n4,N/A\n5,x\n')
    result = _read(table)
    assert sorted(result.to_pylist(), key=lambda row: row['id']) == [
        {'id': i, 'v': v, 'pt': 'a'} for i, v in enumerate(['NA', 'NULL', 'nan', 'N/A', 'x'], 1)]


def test_format_csv_with_null_literal_keeps_values(tmp_path):
    # A non-null value that equals csv.null-literal, and an empty Java string, keep their values.
    schema = pa.schema([('id', pa.int32()), ('v', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, {'csv.null-literal': '1'}, schema)
    table._format = Format.CSV
    _write(table, pa.Table.from_pydict({'id': [1, None], 'v': ['x', 'y'], 'pt': ['a', 'a']}, schema=schema))
    (Path(table.location()) / 'pt=a' / 'data-java.csv').write_text('id,v\n3,\n4,z\n')
    result = _read(table)
    assert sorted(result.to_pylist(), key=lambda row: row['v']) == [
        {'id': 3, 'v': '', 'pt': 'a'}, {'id': 1, 'v': 'x', 'pt': 'a'}, {'id': None, 'v': 'y', 'pt': 'a'},
        {'id': 4, 'v': 'z', 'pt': 'a'}]


@pytest.mark.parametrize('default_name', [None, 'missing'])
@pytest.mark.parametrize('file_format,schema', [
    (Format.PARQUET, pa.schema([('id', pa.int32()), ('pt', pa.string())])),
    # Files keep the partition columns of such a table, but the value would still share the null directory.
    (Format.CSV, pa.schema([('pt', pa.string())])),
    (Format.JSON, pa.schema([('pt', pa.string())])),
])
def test_format_write_rejects_partition_value_equal_to_default_name(tmp_path, default_name, file_format, schema):
    options = {} if default_name is None else {'partition.default-name': default_name}
    table = _table(tmp_path, options, schema)
    table._format = file_format
    value = default_name or '__DEFAULT_PARTITION__'
    with pytest.raises(ValueError, match='equals the default partition name'):
        _write(table, pa.Table.from_pydict(
            {name: [None, value] if name == 'pt' else [1, 2] for name in schema.names}, schema=schema))
    assert _table_files(table) == []


@pytest.mark.parametrize('file_format', [Format.CSV, Format.JSON])
def test_format_partition_columns_kept_in_files_read_like_their_directories(tmp_path, file_format):
    # Blank values name the default partition, which reads and filters as null, so their files store null.
    schema = pa.schema([('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = file_format
    _write(table, pa.Table.from_pydict({'pt': ['', ' ', None, 'a']}, schema=schema))

    def read(partition_filter=None):
        return sorted(_read(table, partition_filter)['pt'].to_pylist(), key=lambda value: (value is not None, value))

    assert read() == [None, None, None, 'a']
    assert read({'pt': None}) == [None, None, None]
    assert read({'pt': 'a'}) == ['a']


def _write_earlier_version_file(table, directory, row, schema, name='data-old.parquet', file_format=Format.PARQUET):
    # Earlier versions named directories with str() of the values, without escaping, stopped the path at the
    # first null value, and kept the partition columns in the files. File systems resolve location + '/' + path.
    path = Path(table.location()) / directory.lstrip('/')
    path.mkdir(parents=True, exist_ok=True)
    data = pa.Table.from_pylist([row], schema=schema) if file_format != Format.TEXT else None
    if file_format == Format.TEXT:
        # A TEXT file holds only its text column, also in earlier versions.
        (path / name).write_text(str(next(v for k, v in row.items() if k not in table.partition_keys)) + '\n')
    elif file_format == Format.CSV:
        pa_csv.write_csv(data, str(path / name))
    elif file_format == Format.JSON:
        (path / name).write_text(json.dumps(data.to_pylist()[0]) + '\n')
    elif file_format == Format.ORC:
        import pyarrow.orc as orc
        orc.write_table(data, str(path / name))
    else:
        pq.write_table(data, str(path / name))
    return path / name


def _write(table, data, overwrite=None):
    """Write an Arrow table and commit it."""
    builder = table.new_batch_write_builder()
    builder = builder.overwrite(overwrite) if overwrite is not None else builder
    writer = builder.new_write()
    try:
        writer.write_arrow(data)
        messages = writer.prepare_commit()
    finally:
        writer.close()
    builder.new_commit().commit(messages)


def _write_rows(table, rows, schema, overwrite=None):
    _write(table, pa.Table.from_pylist(rows, schema=schema), overwrite)


def _read(table, partition_filter=None, equal=None):
    """A read of the table, of a partition filter or of an equality predicate (key, value)."""
    reader = table.new_read_builder()
    if partition_filter is not None:
        reader = reader.with_partition_filter(partition_filter)
    if equal is not None:
        reader.with_filter(reader.new_predicate_builder().equal(*equal))
    return reader.new_read().to_arrow(reader.new_scan().plan().splits())


def _reads(table):
    """The table read with to_arrow and with to_iterator."""
    reader = table.new_read_builder()
    splits = reader.new_scan().plan().splits()
    return [reader.new_read().to_arrow(splits), pa.Table.from_batches(list(reader.new_read().to_iterator(splits)))]


def _read_values(table, partition_filter=None, equal=None):
    return sorted(_read(table, partition_filter, equal).to_pylist(), key=str)


def _ids(table, partition_filter=None, equal=None):
    return sorted(_read(table, partition_filter, equal)['id'].to_pylist(), key=lambda v: (v is None, v))


def _read_rows(table, partition_filter=None, keys=('pt',)):
    return sorted((row['id'],) + tuple(row[key] for key in keys) for row in _read(table, partition_filter).to_pylist())


_STRING_SCHEMA = pa.schema([('id', pa.int32()), ('pt', pa.string())])


def _table_files(table):
    root = Path(table.location())
    return sorted((str(path.relative_to(root)), path.stat().st_size) for path in root.rglob('*') if path.is_file())


def _assert_overwrite_refused(table, rows, schema, overwrite, match='is not where this version writes'):
    # The overwrite fails before it writes or deletes any file, so the table keeps its rows.
    files = _table_files(table)
    before = _read(table).to_pylist()
    with pytest.raises(ValueError, match='Cannot overwrite format table .* ' + match):
        _write_rows(table, rows, schema, overwrite=overwrite)
    assert _table_files(table) == files
    assert _read(table).to_pylist() == before


@pytest.mark.parametrize('arrow_type,options,key,directory,value,other', [
    # Java names the FLOAT 0.1f pt=0.1, and 268873285632f otherwise before and since Java 19 (#11164); this version
    # writes the exact value, which every Java reads.
    (pa.float32(), {}, 'pt', 'pt=0.1', 0.1, 0.5),
    (pa.float32(), {}, 'pt', 'pt=2.68873286E11', 268873285632.0, 0.5),
    (pa.float32(), {}, 'pt', 'pt=2.6887329E11', 268873285632.0, 0.5),
    # Earlier versions named directories with str() of the values, and did not escape keys.
    (pa.date32(), {'partition.legacy-name': 'true'}, 'pt', 'pt=2024-01-01', date(2024, 1, 1), date(2024, 1, 2)),
    (pa.string(), {}, 'a=b', 'a=b=x', 'x', 'y'),
    (pa.string(), {}, 'a=b', 'a=b=__DEFAULT_PARTITION__', None, 'y'),
    (pa.string(), {}, 'a=b', 'a%3Db=%5F_DEFAULT_PARTITION__', None, 'y'),
])
@pytest.mark.parametrize('static', [False, True])
def test_format_overwrite_replaces_directories_that_name_its_partition_otherwise(
        tmp_path, arrow_type, options, key, directory, value, other, static):
    # A read takes such a directory as the partition that it names, so an overwrite of the partition replaces it,
    # and one of another partition keeps it.
    schema = pa.schema([('id', pa.int32()), (key, arrow_type)])
    table = _table(tmp_path, options, schema, partition_keys=[key])
    _write_earlier_version_file(table, directory, {'id': 1, key: value}, schema)
    _write_rows(table, [{'id': 2, key: value}, {'id': 3, key: other}], schema)
    _write_rows(table, [{'id': 4, key: other}], schema, overwrite={key: other} if static else {})
    assert _ids(table) == [1, 2, 4]
    _write_rows(table, [{'id': 5, key: value}], schema, overwrite={key: value} if static else {})
    assert _ids(table) == [4, 5]
    assert not (Path(table.location()) / directory).exists() or not list((Path(table.location()) / directory).iterdir())


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.ORC, Format.CSV, Format.JSON])
@pytest.mark.parametrize('directory,value', [
    ('pt=a%3Ab', 'a:b'), ('pt=a%3ab', 'a:b'), ('pt=__DEFAULT_PARTITION__', None),
])
def test_format_overwrite_refuses_directories_of_earlier_values_that_read_otherwise(
        tmp_path, file_format, directory, value):
    # Earlier versions did not escape values, so they wrote 'a%3Ab' to pt=a%3Ab, which names 'a:b', and
    # '__DEFAULT_PARTITION__' to the directory of null, in files that keep them.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    table._format = file_format
    _write_earlier_version_file(table, directory, {'id': 1, 'pt': directory[len('pt='):]}, _STRING_SCHEMA,
                                f'data-old.{file_format.value}', file_format)
    _write_rows(table, [{'id': 2, 'pt': 'c'}], _STRING_SCHEMA)
    # Before it writes any partition, here c.
    _assert_overwrite_refused(table, [{'id': 3, 'pt': 'c'}, {'id': 3, 'pt': value}], _STRING_SCHEMA, {})
    _assert_overwrite_refused(table, [{'id': 3, 'pt': value}], _STRING_SCHEMA, {'pt': value})
    _write_rows(table, [{'id': 4, 'pt': 'c'}], _STRING_SCHEMA, overwrite={})
    assert _ids(table) == [1, 4]


@pytest.mark.parametrize('blank', ['\n', ' \n', '\u00a0\n', '\r\n\n'])
def test_format_overwrite_refuses_earlier_json_file_that_starts_with_a_blank_line(tmp_path, blank):
    # Reads skip the lines that str.strip() leaves empty, so the first other record names the columns of the file.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    table._format = Format.JSON
    path = _write_earlier_version_file(table, 'pt=__DEFAULT_PARTITION__', {'id': 1, 'pt': '__DEFAULT_PARTITION__'},
                                       _STRING_SCHEMA, 'data-old.json', Format.JSON)
    path.write_bytes(blank.encode('utf-8') + path.read_bytes())
    _assert_overwrite_refused(table, [{'id': 2, 'pt': None}], _STRING_SCHEMA, {})


@pytest.mark.parametrize('columns', [['id', 'pt'], ['pt']])
def test_format_overwrite_refuses_earlier_csv_file_of_some_columns(tmp_path, columns):
    # An earlier file names the columns of its input, such as without a nullable column, and pyarrow quotes them.
    schema = pa.schema([('id', pa.int32()), ('note', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    _write_earlier_version_file(table, 'pt=a%3Ab', {'id': 1, 'pt': 'a%3Ab'},
                                pa.schema([schema.field(name) for name in columns]), 'data-old.csv', Format.CSV)
    _assert_overwrite_refused(table, [{'id': 2, 'note': 'n', 'pt': 'a:b'}], schema, {})


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.ORC, Format.CSV, Format.JSON])
@pytest.mark.parametrize('value', ['a:b', 'x', None])
def test_format_overwrite_replaces_empty_files(tmp_path, file_format, value):
    # Java and Hive write empty data files, which hold no rows, and some formats cannot read.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    table._format = file_format
    _write_rows(table, [{'id': 1, 'pt': value}], _STRING_SCHEMA)
    [directory] = {path.parent for path in Path(table.location()).rglob('data-*')}
    (directory / f'data-empty.{file_format.value}').write_bytes(b'')
    _write_rows(table, [{'id': 2, 'pt': value}], _STRING_SCHEMA, overwrite={})
    assert [path.name for path in directory.iterdir() if path.name.startswith('data-empty')] == []


@pytest.mark.parametrize('columns,text', [(['v'], 'pt\nhello\n'), (['v', 'w'], 'pt,v\nx,y\n')])
def test_format_overwrite_replaces_java_csv_file_without_a_header(tmp_path, columns, text):
    # Java writes no CSV header by default, and quotes a value only where it must, so a first row that holds a
    # partition key is a row.
    schema = pa.schema([(name, pa.string()) for name in columns] + [('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    java = Path(table.location()) / 'pt=a%3Ab'
    java.mkdir(parents=True)
    (java / 'data-java.csv').write_text(text)
    row = dict({name: 'new' for name in columns}, pt='a:b')
    _write_rows(table, [row], schema, overwrite={})
    assert _read_values(table) == [row]


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.CSV, Format.JSON])
def test_format_overwrite_replaces_escaped_directory_of_a_table_of_only_partition_columns(tmp_path, file_format):
    # The files of such a table keep the partition columns, here the value that the directory names.
    schema = pa.schema([('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = file_format
    _write_rows(table, [{'pt': 'a:b'}, {'pt': 'c'}], schema)
    _write_rows(table, [{'pt': 'a:b'}], schema, overwrite={})
    assert _read_values(table) == [{'pt': 'a:b'}, {'pt': 'c'}]


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.ORC, Format.CSV, Format.JSON])
def test_format_overwrite_reads_no_rows_of_files_of_this_version(tmp_path, file_format):
    # An overwrite takes the partitions from the directory names. In one with an escape, here pt=x%2Fy, it reads
    # only the footer, header or first record of a file, which shows that the file keeps no partition columns.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    table._format = file_format
    _write_rows(table, [{'id': 1, 'pt': 'x/y'}], _STRING_SCHEMA)

    def fail(*args, **kwargs):
        raise AssertionError('read the rows of a file')

    with patch('pypaimon.execution.python.read.format_table_read._read_file_to_arrow', fail), \
            patch.object(pq.ParquetFile, 'read', fail):
        _write_rows(table, [{'id': 2, 'pt': 'x/y'}], _STRING_SCHEMA, overwrite={})
    assert _read_rows(table) == [(2, 'x/y')]


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.ORC, Format.CSV])
@pytest.mark.parametrize('overwrite', [None, {}])
def test_format_write_holds_the_rows_of_a_batch_without_data_columns(tmp_path, file_format, overwrite):
    # Files leave the partition columns out; a nullable column that the batch leaves out is null.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    table._format = file_format
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    builder = table.new_batch_write_builder()
    builder = builder.overwrite(overwrite) if overwrite is not None else builder
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.table({'pt': ['a', 'a']}))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    expected = [{'id': None, 'pt': 'a'}] * 2 + ([{'id': 1, 'pt': 'a'}] if overwrite is None else [])
    assert _read_values(table) == sorted(expected, key=str)


def test_format_csv_files_hold_the_columns_in_table_order(tmp_path):
    # Java's CSV reader takes the columns by position.
    schema = pa.schema([('id', pa.int32()), ('note', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_arrow(pa.table({'note': ['n'], 'pt': ['a'], 'id': pa.array([1], pa.int32())}))
        writer.write_arrow(pa.table({'note': ['m'], 'pt': ['a']}))
    finally:
        writer.close()
    files = sorted((Path(table.location()) / 'pt=a').iterdir())
    assert sorted(path.read_text().splitlines()[0] for path in files) == ['"id","note"'] * 2
    assert _read_values(table) == [{'id': 1, 'note': 'n', 'pt': 'a'}, {'id': None, 'note': 'm', 'pt': 'a'}]


def test_format_write_refuses_a_batch_without_a_not_null_column(tmp_path):
    schema = pa.schema([pa.field('id', pa.int32(), nullable=False), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], schema)
    writer = table.new_batch_write_builder().overwrite().new_write()
    try:
        with pytest.raises(ValueError, match="no value for NOT NULL column 'id'"):
            writer.write_arrow(pa.table({'pt': ['a']}))
    finally:
        writer.close()
    assert _read_rows(table) == [(1, 'a')]


def test_format_write_refuses_a_batch_with_duplicate_columns(tmp_path):
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    batch = pa.RecordBatch.from_arrays([pa.array([1], pa.int32()), pa.array(['a']), pa.array([2], pa.int32())],
                                       names=['id', 'pt', 'id'])
    writer = table.new_batch_write_builder().new_write()
    try:
        with pytest.raises(ValueError, match='duplicate columns'):
            writer.write_arrow_batch(batch)
    finally:
        writer.close()
    assert not list(Path(table.location()).rglob('*.parquet'))


def test_format_overwrite_checks_the_files_of_the_table_without_holding_them(tmp_path):
    # A table can have millions of files: the check takes them one at a time.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    _write_rows(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}], _STRING_SCHEMA)

    def fail(*args, **kwargs):
        raise AssertionError('listed the files of the table at once')

    with patch('pypaimon.execution.python.read.format_table_scan._list_data_files_recursive', fail):
        _write_rows(table, [{'id': 3, 'pt': 'a'}], _STRING_SCHEMA, overwrite={'pt': 'a'})
    assert _read_rows(table) == [(2, 'b'), (3, 'a')]


def test_format_overwrite_refuses_before_it_writes_any_partition(tmp_path):
    # Only earlier versions wrote pt=a=b, for 'a=b'; the overwrite refuses the table before it replaces pt=b.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    _write_rows(table, [{'id': 1, 'pt': 'b'}], _STRING_SCHEMA)
    _write_earlier_version_file(table, 'pt=a=b', {'id': 2, 'pt': 'a=b'}, _STRING_SCHEMA)
    _assert_overwrite_refused(table, [{'id': 3, 'pt': 'b'}, {'id': 4, 'pt': 'a=b'}], _STRING_SCHEMA, {})


@pytest.mark.parametrize('arrow_type,value', [
    (pa.binary(), b'ab'), (pa.float64(), float('inf')), (pa.float32(), float('-inf')),
    (pa.timestamp('us', tz='UTC'), datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)),
])
def test_format_filters_earlier_version_directories_as_a_read_takes_them(tmp_path, arrow_type, value):
    # Earlier versions named these directories pt=b'ab', pt=inf and pt=2024-01-02 03:04:05+00:00, which a read takes
    # as Java does: b"b'ab'" for BINARY.
    schema = pa.schema([('id', pa.int32()), ('pt', arrow_type)])
    table = _table(tmp_path, pa_schema=schema)
    _write_earlier_version_file(table, 'pt=' + str(value), {'id': 1, 'pt': value}, schema)
    _write_rows(table, [{'id': 2, 'pt': value}], schema)
    rows = _read(table).to_pylist()
    assert _ids(table, equal=('pt', value)) == sorted(row['id'] for row in rows if row['pt'] == value)
    assert 2 in [row['id'] for row in rows if row['pt'] == value]


def test_format_names_float_partitions_for_every_java(tmp_path):
    # Float.toString differs between JDKs, and Java rejects the other JDK's name (#11164). Every Java reads the exact
    # value, also of powers of two, whose neighbors are not evenly spaced.
    schema = pa.schema([('id', pa.int32()), ('pt', pa.float32())])
    table = _table(tmp_path, pa_schema=schema)
    values = [0.1, 268873285632.0, 1e23, 2.0 ** 90, -2.0 ** 90, 2.0 ** 87, 2.0 ** -96, float('inf'), float('nan')]
    _write_rows(table, [{'id': i, 'pt': value} for i, value in enumerate(values)], schema)
    names = [path.name[len('pt='):] for path in Path(table.location()).iterdir() if path.name.startswith('pt=')]
    assert {'Infinity', 'NaN', '0.10000000149011612', '268873285632.0'} <= set(names)
    for name in names:
        if name != 'NaN':
            assert float(name) == pa.array([float(name)], pa.float32())[0].as_py()
    assert [row[0] for row in _read_rows(table)] == list(range(len(values)))


def test_format_overwrite_of_float_partitions_lists_each_directory_once(tmp_path):
    # The directories of FLOAT and DOUBLE values are parsed once per write, not once per partition.
    import pypaimon.execution.python.write.format_table_write as format_table_write
    schema = pa.schema([('id', pa.int32()), ('pt', pa.float64())])
    table = _table(tmp_path, pa_schema=schema)
    rows = [{'id': i, 'pt': i + 0.5} for i in range(60)]
    _write_rows(table, rows, schema)
    parse, parsed = format_table_write._partition_spec_value, []

    def counting_parse(*args, **kwargs):
        parsed.append(args[0])
        return parse(*args, **kwargs)

    with patch.object(format_table_write, '_partition_spec_value', counting_parse):
        _write_rows(table, rows, schema, overwrite={})
    assert len(parsed) <= 5 * len(rows)
    assert sorted(_read_rows(table)) == sorted((row['id'], row['pt']) for row in rows)


@pytest.mark.parametrize('arrow_type', [pa.float32(), pa.float64()])
@pytest.mark.parametrize('only_value', ['false', 'true'])
def test_format_overwrite_of_float_keeps_default_partition_named_as_number(tmp_path, arrow_type, only_value):
    # pt=0 names the null partition, not another name of 0.0.
    schema = pa.schema([('id', pa.int32()), ('pt', arrow_type)])
    options = {'partition.default-name': '0', 'format-table.partition-path-only-value': only_value}
    table = _table(tmp_path, options, schema)
    _write_rows(table, [{'id': 1, 'pt': None}], schema)
    _write_rows(table, [{'id': 2, 'pt': 0.0}], schema, overwrite={'pt': '0.0'})
    assert _read_rows(table) == [(1, None), (2, 0.0)]


@pytest.mark.parametrize('file_format,arrow_type,value', [
    (Format.JSON, pa.string(), ''), (Format.CSV, pa.binary(), b' '),
])
def test_format_overwrite_of_blank_value_replaces_its_null_rows(tmp_path, file_format, arrow_type, value):
    # A blank value names the default partition, so a file of only partition columns stores null for it.
    schema = pa.schema([('pt', arrow_type)])
    table = _table(tmp_path, options={'partition.default-name': '__NULL/VALUE__'}, pa_schema=schema)
    table._format = file_format
    _write_rows(table, [{'pt': value}], schema)
    _write_rows(table, [{'pt': value}], schema, overwrite={'pt': value})
    assert _read(table)['pt'].to_pylist() == [None]


@pytest.mark.parametrize('value,replaced', [('x', True), ('x/y', False), (None, False)])
def test_format_text_overwrite_replaces_partition(tmp_path, value, replaced):
    # A TEXT file holds only its text column, not the partition columns, so a directory that earlier releases read
    # as another value, pt=x%2Fy as 'x%2Fy' and pt=__DEFAULT_PARTITION__ as that text, is not replaced.
    schema = pa.schema([('v', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.TEXT
    _write_rows(table, [{'v': 'old', 'pt': value}], schema)
    if replaced:
        _write_rows(table, [{'v': 'new', 'pt': value}], schema, overwrite={'pt': value})
        assert _read(table)['v'].to_pylist() == ['new']
    else:
        _assert_overwrite_refused(table, [{'v': 'new', 'pt': value}], schema, {'pt': value},
                                  'is a TEXT file.*Delete or move the files of the directory')


def test_format_csv_reads_partition_columns_as_text(tmp_path):
    # CSV would infer 001 as the number 1 in the partition columns that files keep.
    schema = pa.schema([('v', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    _write_rows(table, [{'v': 'x', 'pt': 'a'}], schema)
    old = Path(table.location()) / 'pt=001'
    old.mkdir(parents=True)
    pa_csv.write_csv(pa.Table.from_pylist([{'v': 'y', 'pt': '001'}], schema=schema), str(old / 'data-old.csv'))
    result = _read(table)
    assert sorted(zip(result['v'].to_pylist(), result['pt'].to_pylist())) == [('x', 'a'), ('y', '001')]
    assert _read(table, {'pt': '001'})['v'].to_pylist() == ['y']

    only_partitions = pa.schema([('pt', pa.string())])
    table = _table(tmp_path / 'only', pa_schema=only_partitions)
    table._format = Format.CSV
    _write_rows(table, [{'pt': '001'}, {'pt': ''}], only_partitions)
    result = _read(table)['pt'].to_pylist()
    assert sorted(result, key=lambda v: (v is None, v)) == ['001', None]
    assert _read(table, {'pt': '001'})['pt'].to_pylist() == ['001']


def test_format_csv_keeps_null_string_of_earlier_file(tmp_path):
    # A STRING column of only nulls reads as null, as before.
    schema = pa.schema([('id', pa.int32()), ('v', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    old = Path(table.location()) / 'pt=a'
    old.mkdir(parents=True)
    pa_csv.write_csv(pa.Table.from_pylist([{'id': 1, 'v': None, 'pt': 'a'}], schema=schema), str(old / 'data-old.csv'))
    assert _read(table)['v'].to_pylist() == [None]


@pytest.mark.parametrize('declared,given,value', [
    (pa.timestamp('ns'), pa.timestamp('us'), datetime(2024, 1, 2, 3, 4, 5, 678000)),
    (pa.timestamp('us'), pa.timestamp('ms'), datetime(2024, 1, 2, 3, 4, 5, 678000)),
    (pa.string(), pa.large_string(), 'a'), (pa.int32(), pa.int64(), 1), (pa.decimal128(6, 2), pa.decimal128(4, 2),
                                                                         Decimal('1.00')),
    (pa.float32(), pa.float64(), 0.5), (pa.date32(), pa.date64(), date(2024, 1, 2)),
])
@pytest.mark.parametrize('overwrite', [None, {}])
def test_format_write_takes_partition_values_of_a_narrower_type(tmp_path, declared, given, value, overwrite):
    table = _table(tmp_path, pa_schema=pa.schema([('id', pa.int32()), ('pt', declared)]))
    _write_rows(table, [{'id': 1, 'pt': value}], pa.schema([('id', pa.int32()), ('pt', given)]), overwrite=overwrite)
    assert _read_rows(table)[0][1] == value


@pytest.mark.parametrize('declared,given,value', [
    (pa.timestamp('us', tz='UTC'), pa.timestamp('us'), datetime(2024, 1, 2)), (pa.int8(), pa.int64(), 300),
    (pa.timestamp('us'), pa.timestamp('us', tz='UTC'), datetime(2024, 1, 2, tzinfo=timezone.utc)),
])
def test_format_write_refuses_partition_values_of_another_type(tmp_path, declared, given, value):
    table = _table(tmp_path, pa_schema=pa.schema([('id', pa.int32()), ('pt', declared)]))
    with pytest.raises(ValueError):
        _write_rows(table, [{'id': 1, 'pt': value}], pa.schema([('id', pa.int32()), ('pt', given)]))
    assert not list(Path(table.location()).rglob('*.parquet'))


def test_format_write_formats_each_partition_value_once(tmp_path, monkeypatch):
    table = _table(tmp_path, pa_schema=pa.schema([('id', pa.int32()), ('pt', pa.float64())]))
    checked = []
    check = PythonFormatTableWrite._check_partition_value_round_trips
    monkeypatch.setattr(PythonFormatTableWrite, '_check_partition_value_round_trips',
                        lambda self, key, value, text, parsed: checked.append(value) or check(
                            self, key, value, text, parsed))
    values = [0.0, -0.0, 1.5, None] * 1000
    data = pa.table({'id': pa.array(range(4000), pa.int32()), 'pt': pa.array(values, pa.float64())})
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(data)
    writer.close()
    assert len(checked) == 3
    assert sorted(path.name for path in Path(table.location()).iterdir()) == [
        'pt=-0.0', 'pt=0.0', 'pt=1.5', 'pt=__DEFAULT_PARTITION__']
    rows = _read_rows(table)
    assert [repr(row[1]) for row in rows] == [repr(value) for value in values]


@pytest.mark.parametrize('written', [None, '', ' '])
@pytest.mark.parametrize('old_value', [None, '', ' '])
def test_format_overwrite_of_default_partition_clears_all_its_values(tmp_path, written, old_value):
    # This version writes null and blank values to the default partition.
    table = _table(tmp_path, pa_schema=_STRING_SCHEMA)
    _write_rows(table, [{'id': 1, 'pt': old_value}], _STRING_SCHEMA)
    _write_rows(table, [{'id': 2, 'pt': written}], _STRING_SCHEMA, overwrite={'pt': None})
    assert [row[0] for row in _read_rows(table)] == [2]


class _FailingStream:
    """Writes the first bytes of a file, then fails, as a short write to storage does."""

    def __init__(self, stream):
        self._stream = stream

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._stream.close()

    def write(self, data):
        self._stream.write(data[:5])
        raise OSError('short write')


def test_format_failed_overwrite_keeps_the_old_files(tmp_path):
    # The new files are written before the old ones are deleted; a failure deletes the new and partial files.
    table = _table(tmp_path, {'target-file-row-num': '1'}, pa_schema=_STRING_SCHEMA)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    old = sorted((Path(table.location()) / 'pt=a').iterdir())
    file_io = table.file_io
    open_stream, opened = file_io.new_output_stream, []

    def new_output_stream(path):
        opened.append(path)
        return _FailingStream(open_stream(path)) if len(opened) == 2 else open_stream(path)

    with patch.object(file_io, 'new_output_stream', new_output_stream):
        with pytest.raises(OSError, match='short write'):
            _write_rows(table, [{'id': 2, 'pt': 'a'}, {'id': 3, 'pt': 'a'}], _STRING_SCHEMA, overwrite={})
    assert sorted((Path(table.location()) / 'pt=a').iterdir()) == old
    assert [row[0] for row in _read_rows(table)] == [1]


@pytest.mark.parametrize('files', [1, 2])
def test_format_failed_write_keeps_the_files_it_cannot_delete_for_the_abort(tmp_path, files):
    # The last file fails to write, and neither it nor any before is deleted while the storage fails.
    table = _table(tmp_path, {'target-file-row-num': '1'}, pa_schema=_STRING_SCHEMA)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    old = _table_files(table)
    file_io = table.file_io
    open_stream, opened = file_io.new_output_stream, []

    def new_output_stream(path):
        opened.append(path)
        return _FailingStream(open_stream(path)) if len(opened) == files else open_stream(path)

    builder = table.new_batch_write_builder().overwrite({})
    writer = builder.new_write()
    with patch.object(file_io, 'new_output_stream', new_output_stream), \
            patch.object(file_io, 'delete', lambda path, recursive=False: False):
        with pytest.raises(OSError, match='short write'):
            writer.write_arrow(pa.Table.from_pylist([{'id': i, 'pt': 'a'} for i in range(2, 2 + files)],
                                                    schema=_STRING_SCHEMA))
    # A retry would write the rows again next to the files that stay, so the writer refuses it.
    with pytest.raises(RuntimeError, match='abort the write'):
        writer.write_arrow(pa.Table.from_pylist([{'id': 2, 'pt': 'a'}], schema=_STRING_SCHEMA))
    messages = writer.prepare_commit()
    writer.close()
    assert sorted(messages[0].written_paths) == sorted(opened)
    builder.new_commit().abort(messages)
    assert _table_files(table) == old


@pytest.mark.parametrize('partition_type,directory,value', [
    (pa.float64(), 'pt=inf', float('inf')),
    (pa.timestamp('us', tz='UTC'), 'pt=2024-01-02 03:04:05+00:00',
     datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)),
])
def test_format_text_reads_earlier_version_directories(tmp_path, partition_type, directory, value):
    schema = pa.schema([('v', pa.string()), ('pt', partition_type)])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.TEXT
    _write_earlier_version_file(table, directory, {'v': 'old'}, schema, 'data-old.txt', Format.TEXT)
    assert _read(table).to_pylist() == [{'v': 'old', 'pt': value}]
    assert _read(table, equal=('pt', value))['v'].to_pylist() == ['old']


@pytest.mark.parametrize('arrow_type,options,text,expected', [
    # An empty field, or one that is csv.null-literal, is null; a quoted field is its text.
    (pa.int32(), {'csv.null-literal': 'NULL'}, '1,NULL\n2,\n3,7\n', [None, None, 7]),
    (pa.int32(), {'nullvalue': 'NULL'}, '1,NULL\n2,7\n', [None, 7]),
    (pa.string(), {'csv.null-literal': 'NULL'}, '1,NULL\n2,"NULL"\n3,""\n4,a\n', [None, 'NULL', '', 'a']),
    (pa.string(), {}, '1,NULL\n2,\n3,""\n', ['NULL', None, '']),
])
def test_format_csv_reads_null_partition_values_of_files_that_keep_them(tmp_path, arrow_type, options, text,
                                                                        expected):
    # Earlier versions kept the partition columns in the files, here one above the partition depth.
    table = _table(tmp_path, options, pa.schema([('id', pa.int32()), ('pt', arrow_type)]))
    table._format = Format.CSV
    root = Path(table.location())
    root.mkdir(parents=True)
    (root / 'data-old.csv').write_text('id,pt\n' + text)
    rows = _read(table).to_pylist()
    assert [row['pt'] for row in sorted(rows, key=lambda row: row['id'])] == expected


def test_format_text_reads_earlier_version_file_above_partition_depth(tmp_path):
    # Earlier versions wrote the files of a null value to the table root, where they have no partition values.
    table = _table(tmp_path, pa_schema=pa.schema([('pt', pa.string()), ('text', pa.string())]))
    table._format = Format.TEXT
    _write_earlier_version_file(table, '', {'text': 'hello'}, None, 'data-old.txt', Format.TEXT)
    # Its partition columns read as null, so that it concatenates with the other files.
    for result in _reads(table):
        assert result.to_pylist() == [{'pt': None, 'text': 'hello'}]
    _write_rows(table, [{'pt': 'x', 'text': 'new'}], pa.schema([('pt', pa.string()), ('text', pa.string())]))
    result = _read(table).to_pylist()
    assert sorted(result, key=str) == [{'pt': 'x', 'text': 'new'}, {'pt': None, 'text': 'hello'}]
    # A filter takes the values that the read takes.
    assert _read(table, {'pt': None}).to_pylist() == [{'pt': None, 'text': 'hello'}]


@pytest.mark.parametrize('literal,expected', [
    (0.0, [0]), (-0.0, [1]), (float('nan'), [2]), (None, [3]), (1.5, [4]), (2.0, []), ('-0.0', [1]), ('NaN', [2]),
])
def test_format_filter_matches_rows_of_earlier_files_by_their_values(tmp_path, literal, expected):
    # An earlier file keeps its partition columns; 0.0 and -0.0 name different partitions, and NaNs one.
    schema = pa.schema([('id', pa.int32()), ('a', pa.string()), ('f', pa.float64())])
    table = _table(tmp_path, pa_schema=schema, partition_keys=['a', 'f'])
    values = [0.0, -0.0, float('nan'), None, 1.5]
    _write_earlier_version_file(table, '', {'id': 0, 'a': None, 'f': 0.0}, schema)
    path = Path(table.location()) / 'data-old.parquet'
    pq.write_table(pa.table({'id': pa.array(range(5), pa.int32()), 'a': pa.nulls(5, pa.string()),
                             'f': pa.array(values, pa.float64())}), str(path))
    assert sorted(row['id'] for row in _read_values(table, {'f': literal})) == expected


def test_format_filter_matches_rows_of_earlier_files_of_types_that_do_not_encode(tmp_path):
    # Earlier versions wrote the null of an ARRAY partition to the table root, in a file that keeps the column.
    schema = pa.schema([('id', pa.int32()), ('pt', pa.list_(pa.int32()))])
    table = _table(tmp_path, pa_schema=schema)
    _write_earlier_version_file(table, '', {'id': 1, 'pt': None}, schema)
    assert _read_values(table, {'pt': None}) == [{'id': 1, 'pt': None}]


@pytest.mark.parametrize('file_format', [Format.CSV, Format.JSON])
def test_format_reads_file_with_only_nulls_in_declared_type(tmp_path, file_format):
    # Such a file infers the null type, which cannot be concatenated with the other files.
    schema = pa.schema([('v', pa.int32()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = file_format
    for values in ([None, None], [1]):
        _write(table, pa.Table.from_pydict({'v': values, 'pt': ['a'] * len(values)}, schema=schema))
    for result in _reads(table):
        assert result.schema == schema
        assert sorted(result['v'].to_pylist(), key=lambda v: (v is None, v)) == [1, None, None]


@pytest.mark.parametrize('batches', [[['a', '_hidden']], [['a'], ['_hidden']]])
def test_format_rejected_overwrite_keeps_existing_files(tmp_path, batches):
    table = _table(tmp_path, options={'format-table.partition-path-only-value': 'true'})
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({'id': pa.array([1], pa.int32()), 'pt': ['a']}))
    old_paths = writer.prepare_commit()[0].written_paths
    writer.close()

    schema = pa.schema([('id', pa.int32()), ('pt', pa.string())])
    data = pa.Table.from_batches(
        [pa.record_batch([pa.array([2] * len(pts), pa.int32()), pts], schema=schema) for pts in batches])
    overwrite = table.new_batch_write_builder().overwrite().new_write()
    try:
        with pytest.raises(ValueError, match='cannot be written in a value-only partition'):
            overwrite.write_arrow(data)
        assert overwrite.prepare_commit()[0].written_paths == []
    finally:
        overwrite.close()
    assert _rows(old_paths) == [1]


@pytest.mark.parametrize('legacy', [False, True])
def test_format_write_rejects_partition_values_that_do_not_round_trip(tmp_path, legacy):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.binary())])
    table = _table(tmp_path, {'partition.legacy-name': str(legacy).lower()}, schema)
    writer = table.new_batch_write_builder().new_write()
    try:
        # BINARY partition directories are named by UTF-8 text. The batch is rejected before any of it is written.
        with pytest.raises(ValueError, match=r"Partition value b'\\xff' of 'pt' cannot be written"):
            writer.write_arrow(pa.Table.from_pydict({'id': [1, 2], 'pt': [b'ok', b'\xff']}, schema=schema))
        writer.write_arrow(pa.Table.from_pydict({'id': [3], 'pt': ['中'.encode()]}, schema=schema))
    finally:
        writer.close()
    result = _read(table)
    assert result.to_pylist() == [{'id': 3, 'pt': '中'.encode()}]


@pytest.mark.skipif(not hasattr(system_time, 'tzset'), reason='requires POSIX timezone support')
def test_format_write_rejects_ltz_partition_in_dst_overlap(tmp_path):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.timestamp('us', tz='UTC'))])
    table = _table(tmp_path, {'partition.legacy-name': 'false'}, schema)
    try:
        with patch.dict('os.environ', {'TZ': 'America/New_York'}):
            system_time.tzset()
            writer = table.new_batch_write_builder().new_write()
            try:
                # 05:30Z and 06:30Z are both 01:30 in New York, which names a single partition directory.
                for hour in (5, 6):
                    value = pd.Timestamp(f'2024-11-03T0{hour}:30:00Z')
                    data = pa.Table.from_pydict({'id': [hour], 'pt': [value]}, schema)
                    if hour == 5:
                        writer.write_arrow(data)
                    else:
                        with pytest.raises(ValueError, match="'2024-11-03 01:30:00.000000' would read back as"):
                            writer.write_arrow(data)
            finally:
                writer.close()
    finally:
        system_time.tzset()


def _overwrite_messages(table, batches, overwrite=None):
    builder = table.new_batch_write_builder().overwrite(overwrite)
    messages = []
    for rows in batches:
        writer = builder.new_write()
        try:
            writer.write_arrow(pa.Table.from_pylist(rows, schema=_STRING_SCHEMA))
            messages.extend(writer.prepare_commit())
        finally:
            writer.close()
    return builder, messages


def test_format_overwrite_deletes_the_old_files_at_commit_and_abort_keeps_them(tmp_path):
    table = _table(tmp_path)
    _write_rows(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}], _STRING_SCHEMA)
    marker = Path(table.location()) / 'pt=a' / '_retained_metadata'
    marker.write_text('keep')
    old = _table_files(table)
    for finish in ('abort', 'commit'):
        builder, messages = _overwrite_messages(table, [[{'id': 3, 'pt': 'a'}, {'id': 4, 'pt': 'a'}]], {'pt': 'a'})
        # The old files are kept until the commit.
        assert len(messages[0].replaced_paths) == 1
        assert _read_rows(table) == [(1, 'a'), (2, 'b'), (3, 'a'), (4, 'a')]
        commit = builder.new_commit()
        getattr(commit, finish)(messages)
        commit.close()
        assert marker.read_text() == 'keep'
        if finish == 'abort':
            assert _table_files(table) == old
        else:
            assert _read_rows(table) == [(2, 'b'), (3, 'a'), (4, 'a')]


def test_format_overwrite_that_fails_in_a_later_batch_keeps_the_old_files(tmp_path):
    table = _table(tmp_path)
    _write_rows(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}], _STRING_SCHEMA)
    old = _table_files(table)
    builder = table.new_batch_write_builder().overwrite({})
    writer = builder.new_write()
    writer.write_arrow(pa.Table.from_pylist([{'id': 3, 'pt': 'a'}], schema=_STRING_SCHEMA))
    file_io = table.file_io
    open_stream = file_io.new_output_stream
    with patch.object(file_io, 'new_output_stream', lambda path: _FailingStream(open_stream(path))):
        with pytest.raises(OSError, match='short write'):
            writer.write_arrow(pa.Table.from_pylist([{'id': 4, 'pt': 'a'}], schema=_STRING_SCHEMA))
    assert _read_rows(table) == [(1, 'a'), (2, 'b'), (3, 'a')]
    builder.new_commit().abort(writer.prepare_commit())
    writer.close()
    assert _table_files(table) == old


@pytest.mark.parametrize('listed_with_scheme', [False, True])
def test_format_overwrite_commit_keeps_the_new_files_of_every_writer(tmp_path, listed_with_scheme):
    # Writers of one overwrite each list the partition, one after the other has written to it, as the workers of a
    # distributed write can. A listing can name files otherwise than the writer, such as bucket/key for
    # oss://bucket/key.
    table = _table(tmp_path)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    list_status = table.file_io.list_status

    def listed(path):
        infos = list_status(path)
        if not listed_with_scheme:
            return infos
        return [pafs.FileInfo('file://' + info.path, info.type, size=info.size) for info in infos]

    with patch.object(table.file_io, 'list_status', listed):
        builder, messages = _overwrite_messages(table, [[{'id': 2, 'pt': 'a'}], [{'id': 3, 'pt': 'a'}]], {})
    assert set(messages[0].written_paths) <= set(messages[1].replaced_paths)
    builder.new_commit().commit(messages)
    assert _read_rows(table) == [(2, 'a'), (3, 'a')]


@pytest.mark.parametrize('retry_with_new_commit', [False, True])
def test_format_overwrite_commit_fails_when_an_old_file_stays(tmp_path, retry_with_new_commit):
    table = _table(tmp_path)
    _write_rows(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}], _STRING_SCHEMA)
    builder, messages = _overwrite_messages(table, [[{'id': 3, 'pt': 'a'}, {'id': 4, 'pt': 'b'}]], {})
    commit = builder.new_commit()
    delete = table.file_io.delete
    # The commit deletes the old file of pt=a, then fails on the one of pt=b.
    with patch.object(table.file_io, 'delete',
                      lambda path, recursive=False: '/pt=b/' not in path and delete(path, recursive)):
        with pytest.raises(RuntimeError, match='Failed to delete'):
            commit.commit(messages)
    assert _read_rows(table) == [(2, 'b'), (3, 'a'), (4, 'b')]
    # An abort, by any commit, keeps the new files, which replace the deleted ones.
    for aborting in (commit, builder.new_commit()):
        with pytest.raises(RuntimeError, match='Commit again with the same messages'):
            aborting.abort(messages)
    assert _read_rows(table) == [(2, 'b'), (3, 'a'), (4, 'b')]
    # A retry with the same messages, by the same commit or another, deletes the files that remain.
    (builder.new_commit() if retry_with_new_commit else commit).commit(messages)
    assert _read_rows(table) == [(3, 'a'), (4, 'b')]
    builder.new_commit().commit(messages)
    # Committed messages are not aborted; an abort that finds the replaced files deleted keeps every file.
    with pytest.raises(RuntimeError, match='Commit again with the same messages'):
        builder.new_commit().abort(messages)
    assert _read_rows(table) == [(3, 'a'), (4, 'b')]


def test_format_abort_keeps_every_file_after_another_overwrite_deleted_the_replaced_ones(tmp_path):
    # Overwrites of a partition that run at once are not supported: the abort of one cannot tell whether a commit of
    # its own messages deleted the files it replaces, so it deletes none.
    table = _table(tmp_path)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    first, first_messages = _overwrite_messages(table, [[{'id': 2, 'pt': 'a'}]], {})
    second, second_messages = _overwrite_messages(table, [[{'id': 3, 'pt': 'a'}]], {})
    second.new_commit().commit(second_messages)
    files = _table_files(table)
    with pytest.raises(RuntimeError, match='Commit again with the same messages'):
        first.new_commit().abort(first_messages)
    assert _table_files(table) == files


def test_format_abort_after_a_commit_keeps_the_new_files_of_a_new_partition(tmp_path):
    # The overwrite replaces no file, so only the commit knows that it committed.
    table = _table(tmp_path)
    builder, messages = _overwrite_messages(table, [[{'id': 1, 'pt': 'a'}]], {})
    commit = builder.new_commit()
    commit.commit(messages)
    commit.abort(messages)
    assert _read_rows(table) == [(1, 'a')]


def test_format_abort_after_a_commit_that_deleted_nothing_restores_the_table(tmp_path):
    table = _table(tmp_path)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    old = _table_files(table)
    builder, messages = _overwrite_messages(table, [[{'id': 2, 'pt': 'a'}]], {})
    commit = builder.new_commit()
    with patch.object(table.file_io, 'delete', lambda path, recursive=False: False):
        with pytest.raises(RuntimeError, match='Failed to delete'):
            commit.commit(messages)
    commit.abort(messages)
    assert _table_files(table) == old


@pytest.mark.parametrize('keys,row,directory', [
    # File systems resolve p/./key=v of the key 'p/./key' to p/key=v.
    (['p/./key'], {'p/./key': 'v'}, 'p/./key=v'),
    # A file between the levels of a key is above the partition depth.
    (['pt/key', 'tail'], {'pt/key': 'val', 'tail': None}, 'pt'),
])
def test_format_reads_earlier_directories_of_keys_with_a_slash(tmp_path, keys, row, directory):
    # Earlier versions wrote the key 'pt/key' unescaped, as the levels pt and key=val, which reads take as the
    # values the file keeps, and an overwrite refuses.
    schema = pa.schema([('id', pa.int32())] + [(key, pa.string()) for key in keys])
    table = _table(tmp_path, pa_schema=schema, partition_keys=keys)
    _write_earlier_version_file(table, directory, dict(row, id=1), schema)
    assert _read_values(table) == [dict(row, id=1)]
    assert _read_values(table, {keys[0]: row[keys[0]]}) == [dict(row, id=1)]
    _assert_overwrite_refused(table, [dict(row, id=2)], schema, {})


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.TEXT])
@pytest.mark.parametrize('keys,row,directory,earlier_read', [
    (['p', 'tail'], {'p': 'x/y', 'tail': None}, 'p=x/y', {'p': 'x', 'tail': 'y'}),
    # Earlier releases did not unescape a directory name.
    (['p', 'tail'], {'p': 'a%3Ab/y', 'tail': None}, 'p=a%3Ab/y', {'p': 'a%3Ab', 'tail': 'y'}),
    # a of p=x/a spells no key 'a/b', and earlier releases read it as the value of the key.
    (['p', 'a/b'], {'p': 'x/a', 'a/b': None}, 'p=x/a', {'p': 'x', 'a/b': 'a'}),
    # p=x/a/b=y also spells ('x', 'y', None) for the keys p, a/b and tail, but earlier releases read its levels.
    (['p', 'a/b', 'tail'], {'p': 'x', 'a/b': 'y', 'tail': None}, 'p=x/a/b=y', {'p': 'x', 'a/b': 'a', 'tail': 'y'}),
])
def test_format_reads_earlier_directories_that_name_no_key_as_earlier_releases(
        tmp_path, file_format, keys, row, directory, earlier_read):
    # Earlier versions wrote ('x/y', None) to p=x/y. A Parquet file keeps those values; a TEXT file keeps none, so
    # it reads ('x', 'y') from the directories, as earlier releases did.
    schema = pa.schema([('v', pa.string())] + [(key, pa.string()) for key in keys])
    table = _table(tmp_path, pa_schema=schema, partition_keys=keys)
    table._format = file_format
    _write_earlier_version_file(table, directory, dict(row, v='row one'), schema,
                                f'data-old.{file_format.value}', file_format)
    expected = dict(row if file_format == Format.PARQUET else earlier_read, v='row one')
    assert _read_values(table) == [expected]
    for key in keys:
        assert _read_values(table, {key: expected[key]}) == [expected]
    _assert_overwrite_refused(table, [dict(expected, v='two')], schema, {})


def test_format_abort_fails_when_a_new_file_stays(tmp_path):
    table = _table(tmp_path)
    _write_rows(table, [{'id': 1, 'pt': 'a'}], _STRING_SCHEMA)
    builder, messages = _overwrite_messages(table, [[{'id': 2, 'pt': 'a'}]], {})
    commit = builder.new_commit()
    with patch.object(table.file_io, 'delete', lambda path, recursive=False: False):
        with pytest.raises(RuntimeError, match='abort again'):
            commit.abort(messages)
    commit.abort(messages)
    assert _read_rows(table) == [(1, 'a')]


@pytest.mark.parametrize('partitioned', [True, False])
def test_format_overwrite_fails_when_it_cannot_list_the_replaced_files(tmp_path, partitioned):
    # Below the partition depth, and in a table without partitions, the listing of the replaced files is the only
    # one; a failure would otherwise keep the old files next to the new ones.
    base = _table(tmp_path)
    schema = _STRING_SCHEMA if partitioned else pa.schema([('id', pa.int32())])
    if not partitioned:
        catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
        catalog.create_table('default.flat', Schema.from_pyarrow_schema(schema), False)
        base = catalog.get_table('default.flat')
    table = FormatTable(base.file_io, base.identifier, base.table_schema, str(tmp_path / 'flat'), Format.PARQUET) \
        if not partitioned else base
    rows = [{'id': 1, 'pt': 'a'}] if partitioned else [{'id': 1}]
    _write_rows(table, rows, schema)
    directory = Path(table.location()) / ('pt=a' if partitioned else '')
    [old] = directory.glob('data-*')
    (directory / 'subdir').mkdir()
    shutil.copy(old, directory / 'subdir' / old.name)
    list_status = table.file_io.list_status

    def fail(path):
        if path.rstrip('/').endswith('subdir'):
            raise OSError('unavailable')
        return list_status(path)

    with patch.object(table.file_io, 'list_status', fail), pytest.raises(OSError, match='unavailable'):
        _write_rows(table, [dict(row, id=2) for row in rows], schema, overwrite={})
    assert [row['id'] for row in _read_values(table)] == [1]


@pytest.mark.parametrize('value', ['0', '-1', str(2 ** 63)])
def test_format_writer_retains_eager_row_limit_validation(tmp_path, value):
    table = _table(tmp_path)
    table.options()['target-file-row-num'] = value
    with pytest.raises(ValueError, match='target-file-row-num'):
        FormatTableWrite(table)
    assert not Path(table.location()).exists()


def test_format_writer_checks_parquet_options_at_construction(tmp_path):
    table = _table(tmp_path, {'parquet.write-page-index.enabled': 'true'})
    with patch.object(pa, '__version__', '12.0.1'):
        with pytest.raises(ValueError, match='PyArrow >= 13'):
            FormatTableWrite(table, overwrite=True)
    assert not Path(table.location()).exists()


def test_format_public_method_parameter_defaults_are_unchanged():
    parameters = inspect.signature(FormatTableWrite.__init__).parameters
    assert list(parameters) == ['self', 'table', 'overwrite', 'static_partitions']
    assert parameters['table'].default is inspect.Parameter.empty
    assert parameters['overwrite'].default is False
    assert parameters['static_partitions'].default is None
    assert list(inspect.signature(FormatTableCommit.commit).parameters) == ['self', 'commit_messages']
    assert list(inspect.signature(FormatTableCommit.abort).parameters) == ['self', 'commit_messages']


@pytest.mark.parametrize('input_method', ['write_arrow', 'write_pandas'])
@pytest.mark.parametrize('override', ['subclass', 'instance'])
def test_format_batch_write_public_overrides_are_honored(tmp_path, input_method, override):
    table = _table(tmp_path)
    batches = []

    class ObservedWriter(FormatTableWrite):
        def write_arrow_batch(self, data):
            batches.append(data)
            return super().write_arrow_batch(data)

    if override == 'subclass':
        writer = ObservedWriter(table)
    else:
        writer = FormatTableWrite(table)
        original = writer.write_arrow_batch

        def observed(data):
            batches.append(data)
            return original(data)

        writer.write_arrow_batch = observed
    data = pa.table({'id': [1, 2], 'pt': ['a', 'b']})
    value = data if input_method == 'write_arrow' else data.to_pandas()
    getattr(writer, input_method)(value)
    assert len(batches) == 1
    assert batches[0].to_pydict() == data.to_pydict()
    assert _rows(writer.prepare_commit()[0].written_paths) == [1, 2]
    writer.close()


@pytest.mark.parametrize('file_format, content', [
    (Format.PARQUET, b'not a data file'), (Format.ORC, b'not a data file'), (Format.CSV, b'a,b\n1,2,3\n')])
def test_format_read_raises_on_unreadable_file(tmp_path, file_format, content):
    table = _table(tmp_path)
    table._format = file_format
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    (directory / ('bad.' + file_format.value)).write_bytes(content)
    reader = table.new_read_builder()
    with pytest.raises(RuntimeError, match='Failed to read .*bad'):
        reader.new_read().to_arrow(reader.new_scan().plan().splits())


@pytest.mark.parametrize('file_format, readable', [(Format.PARQUET, False), (Format.ORC, True), (Format.CSV, True)])
def test_format_reads_zero_byte_files_like_java(tmp_path, file_format, readable):
    table = _table(tmp_path)
    table._format = file_format
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    (directory / ('empty.' + file_format.value)).write_bytes(b'')
    reader = table.new_read_builder()
    splits = reader.new_scan().plan().splits()
    if readable:
        assert reader.new_read().to_arrow(splits).num_rows == 0
    else:
        with pytest.raises(RuntimeError, match='Failed to read .*empty'):
            reader.new_read().to_arrow(splits)


def test_format_scan_raises_listing_errors(tmp_path):
    table = _table(tmp_path)
    with patch.object(type(table.file_io), 'list_status', side_effect=OSError('connection reset')):
        with pytest.raises(OSError, match='connection reset'):
            table.new_read_builder().new_scan().plan()


def test_format_scan_skips_directory_that_vanishes_after_listing(tmp_path):
    table = _table(tmp_path)
    for pt in ('a', 'b'):
        directory = Path(table.location()) / f'pt={pt}'
        directory.mkdir(parents=True)
        pq.write_table(pa.table({'id': [1]}), str(directory / 'data.parquet'))
    file_io_type = type(table.file_io)
    list_status = file_io_type.list_status

    def list_status_while_pt_b_vanishes(self, path):
        if path.rstrip('/').endswith('pt=b'):
            raise FileNotFoundError(path)
        return list_status(self, path)

    with patch.object(file_io_type, 'list_status', list_status_while_pt_b_vanishes):
        splits = table.new_read_builder().new_scan().plan().splits()
    assert [split.partition for split in splits] == [{'pt': 'a'}]


_PAIR_SCHEMA = pa.schema([('id', pa.int32()), ('a', pa.string()), ('pt', pa.string())])


@pytest.mark.parametrize('old,given', [(16777216.0, 16777217.0), (float('inf'), 1e50), (1.0, 1.00000001)])
def test_format_overwrite_refuses_values_that_round_to_another_partition(tmp_path, old, given):
    # A DOUBLE input of a FLOAT partition converts as a static partition's value does, before any file is deleted.
    schema = pa.schema([('id', pa.int32()), ('pt', pa.float32())])
    doubles = pa.schema([('id', pa.int32()), ('pt', pa.float64())])
    table = _table(tmp_path, pa_schema=schema)
    _write_rows(table, [{'id': 1, 'pt': old}], schema)
    files = _table_files(table)
    for overwrite in ({}, {'pt': old}):
        with pytest.raises(ValueError, match='cannot be represented as FLOAT'):
            _write_rows(table, [{'id': 2, 'pt': given}], doubles, overwrite=overwrite)
        assert _table_files(table) == files
        assert _read_rows(table) == [(1, old)]
    # Cast to FLOAT by the caller, the converted value overwrites its partition.
    _write_rows(table, [{'id': 6, 'pt': old}], schema)
    builder = table.new_batch_write_builder().overwrite({})
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.Table.from_pylist([{'id': 7, 'pt': given}], schema=doubles).cast(schema, safe=False))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    assert _read_rows(table) == [(7, pa.scalar(given, pa.float32()).as_py())]
    # A double that spells a FLOAT, such as 0.1 of 0.1f, is that FLOAT.
    _write_rows(table, [{'id': 3, 'pt': 0.1}], schema)
    _write_rows(table, [{'id': 4, 'pt': old}, {'id': 5, 'pt': 0.1}], doubles, overwrite={})
    assert _read_rows(table) == sorted([(4, old), (5, pa.scalar(0.1, pa.float32()).as_py())])


def test_format_pandas_overwrite_refuses_values_that_round_to_another_partition(tmp_path):
    # The conversion of a DataFrame to the table's schema rounds 16777217.0 to the FLOAT 16777216.0, as a cast does.
    schema = pa.schema([('id', pa.int32()), ('pt', pa.float32())])
    table = _table(tmp_path, pa_schema=schema)
    _write_rows(table, [{'id': 1, 'pt': 16777216.0}], schema)
    builder = table.new_batch_write_builder().overwrite({})
    writer = builder.new_write()
    try:
        with pytest.raises(ValueError, match='cannot be represented as FLOAT'):
            writer.write_pandas(pd.DataFrame({'id': pd.array([2], dtype='int32'), 'pt': [16777217.0]}))
        assert _read_rows(table) == [(1, 16777216.0)]
        writer.write_pandas(pd.DataFrame({'id': pd.array([3], dtype='int32'), 'pt': [16777216.0]}))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    assert _read_rows(table) == [(3, 16777216.0)]


@pytest.mark.parametrize('only_value', [False, True])
def test_format_filter_reads_only_files_that_can_hold_its_rows(tmp_path, only_value):
    # A filter reads only the files of the directories that it selects.
    options = {'format-table.partition-path-only-value': 'true'} if only_value else {}
    table = _table(tmp_path, options, _PAIR_SCHEMA, partition_keys=['a', 'pt'])
    _write_rows(table, [{'id': 1, 'a': 'x', 'pt': 'y'}, {'id': 2, 'a': 'x', 'pt': None},
                        {'id': 3, 'a': 'z', 'pt': 'y'}], _PAIR_SCHEMA)
    read_table = pq.read_table
    for spec, ids in (({'pt': None}, [2]), ({'a': 'x', 'pt': None}, [2]), ({'a': 'x'}, [1, 2]), ({'pt': 'y'}, [1, 3])):
        read = []
        with patch.object(pq, 'read_table', lambda source, **kw: read.append(1) or read_table(source, **kw)):
            assert [row[0] for row in _read_rows(table, spec, keys=('a', 'pt'))] == ids
        assert len(read) == len(ids), spec


def _check_every_earlier_layout(tmp_path, schema, keys, values, options, file_format):
    """Every combination of values, written as earlier versions wrote them, next to partitions of this version: one
    of other values and one of the partition that this version reads from the earlier directory. Filters of some or
    all keys select the rows that a read of the whole table takes for them, and an overwrite of either partition or
    of another one is refused and keeps every file, or replaces exactly the rows of its partition."""
    only_value = options.get('format-table.partition-path-only-value') == 'true'
    ident = str if pa.types.is_string(schema.field('id').type) else int
    other = {'id': ident(10), **{key: values[key][0] for key in keys}}

    def blank_as_null(value):
        return None if value is None or isinstance(value, (str, bytes)) and not value.strip() else value

    def earlier_directory(row):
        parts = []
        for key in keys:
            if row[key] is None:
                break
            parts.append(str(row[key]) if only_value else f"{key}={row[key]}")
        return '/'.join(parts)

    def earlier_read(row):
        """The values that earlier releases read from the directories of a file at the partition depth: a name's
        text after its first '=', or all of it, without unescaping, also where the levels spell a key with a slash,
        such as pt and key=val of the key 'pt/key'; None where they did not read the file."""
        names = [s for s in posixpath.normpath('/' + earlier_directory(row)).split('/') if s]
        if len(names) != len(keys) or any(name.startswith(('.', '_')) for name in names):
            return None
        return tuple(name if only_value else name.split('=', 1)[-1] for name in names)

    base = _table(tmp_path, options, schema, partition_keys=list(keys))

    def new_table(name, row=None, named=(), template=None):
        table = FormatTable(base.file_io, base.identifier, base.table_schema, str(tmp_path / name), file_format)
        if template is not None:
            shutil.copytree(template.location(), table.location())
            return table
        _write_earlier_version_file(table, earlier_directory(row), dict(row, id=ident(1)), schema,
                                    f'data-old.{file_format.value}', file_format)
        _write_rows(table, [other] + [dict(n, id=ident(20)) for n in named], schema)
        return table

    outcomes = defaultdict(int)
    for i, combination in enumerate(itertools.product(*[values[key] for key in keys])):
        earlier = dict(zip(keys, combination))
        probe = new_table(f'probe{i}', earlier)
        old = (Path(probe.location()) / earlier_directory(earlier).lstrip('/') / f'data-old.{file_format.value}')
        # The partition that this version reads from the earlier directory, where it names one.
        types = {field.name: field.type for field in probe.fields}
        named = []
        legacy = False
        for split in probe.new_read_builder().new_scan().plan().splits():
            legacy = legacy or Path(split.file_path) == old and split.legacy_directory
            if Path(split.file_path) == old and not split.legacy_directory:
                parsed = {k: _partition_spec_value(split.partition[k], types[k], directory=True) for k in keys}
                if _UNREPRESENTABLE_PARTITION_VALUE not in parsed.values():
                    named.append(parsed)
        cases = list(itertools.product([earlier] + named, ['dynamic', 'static'])) + [
            ({k: other[k] for k in keys}, 'dynamic')]
        template = new_table(f'template{i}', earlier, named)
        old = Path(template.location()) / old.relative_to(probe.location())
        for j, (target, overwrite) in enumerate(cases):
            table = new_table(f'case{i}-{j}', template=template)
            old_copy = Path(table.location()) / old.relative_to(template.location())
            before = _read_rows(table, keys=keys)
            # Earlier releases read every file within the partition depth, by the values it keeps or, in TEXT, by
            # its directories; this version reads it too.
            if len([s for s in earlier_directory(earlier).split('/') if s]) <= len(keys):
                assert any(row[0] == ident(1) for row in before), (earlier, 'not read')
            # A TEXT file where only earlier versions wrote one reads as earlier releases read it.
            if file_format == Format.TEXT and legacy and earlier_read(earlier) is not None:
                assert [row[1:] for row in before if row[0] == ident(1)] == [earlier_read(earlier)], earlier
            # As a read gives the values, such as 0.1 as the FLOAT 0.1f. The default partition name selects null.
            literal = {k: None if target[k] == '__DEFAULT_PARTITION__'
                       else pa.scalar(target[k], schema.field(k).type).as_py() for k in keys}
            partition = tuple(blank_as_null(literal[k]) for k in keys)
            # An overwrite replaces the rows of the default partition for a blank value; a filter of a blank value
            # selects that value.
            selected = [row for row in before if tuple(map(blank_as_null, row[1:])) == partition]

            def filtered(filter_keys):
                return [row for row in before if all(
                    blank_as_null(row[1 + keys.index(k)]) is None if literal[k] is None else row[1 + keys.index(k)]
                    == literal[k] for k in filter_keys)]

            case = (earlier, target, overwrite)
            for filter_keys in [keys] + [(key,) for key in keys]:
                assert _read_rows(table, {k: target[k] for k in filter_keys}, keys=keys) == filtered(filter_keys), \
                    (case, filter_keys)
            files = _table_files(table)
            try:
                _write_rows(table, [dict(target, id=ident(99))], schema,
                            overwrite={} if overwrite == 'dynamic' else target)
            except ValueError:
                assert _table_files(table) == files, case
                assert _read_rows(table, keys=keys) == before, case
                outcomes['refused'] += 1
                continue
            expected = [row for row in before if row not in selected] + [(ident(99),) + partition]
            assert _read_rows(table, keys=keys) == sorted(expected, key=repr), case
            # A file that reads skip is kept, unless it is below the replaced directory, whose partition Java reads
            # it as.
            replaced = {(Path(table.location()) / path).parent for path, _ in set(_table_files(table)) - set(files)}
            assert old_copy.exists() or any(row[0] == ident(1) for row in selected) or any(
                directory in old_copy.parents for directory in replaced), case
            outcomes['replaced'] += 1
    return outcomes


@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.CSV, Format.JSON, Format.TEXT])
@pytest.mark.parametrize('only_value', [False, True])
def test_format_overwrite_and_filter_of_every_earlier_layout(tmp_path, only_value, file_format):
    values = ['x', 'x/y', 'pt=y', 'x/pt=y', 'a=b', 'a%3Ab', '__DEFAULT_PARTITION__', '', ' ', None]
    options = {'format-table.partition-path-only-value': 'true'} if only_value else {}
    schema = _PAIR_SCHEMA if file_format != Format.TEXT else pa.schema(
        [('id', pa.string()), ('a', pa.string()), ('pt', pa.string())])
    outcomes = _check_every_earlier_layout(tmp_path, schema, ('a', 'pt'), {'a': values, 'pt': values},
                                           options, file_format)
    assert outcomes['refused'] and outcomes['replaced']


@pytest.mark.parametrize('values', [
    {'p': ['x', 'x/a/z', 'a/b=y'], 'a/b': ['v', 'v/w', None], 'tail': ['t', None]},
    {'pt//key': ['val', 'v/w', None], 'tail': ['t', 'key=u', None]},
])
@pytest.mark.parametrize('file_format', [Format.PARQUET, Format.TEXT])
def test_format_overwrite_and_filter_of_every_earlier_layout_of_keys_with_a_slash(tmp_path, values, file_format):
    # Earlier versions wrote such keys unescaped, so a key spans levels, as a value can, and p//key spans p/key.
    keys = tuple(values)
    id_type = pa.string() if file_format == Format.TEXT else pa.int32()
    schema = pa.schema([('id', id_type)] + [(key, pa.string()) for key in keys])
    outcomes = _check_every_earlier_layout(tmp_path, schema, keys, values, {}, file_format)
    assert outcomes['refused'] and outcomes['replaced']


@pytest.mark.parametrize('arrow_type,values', [
    (pa.int32(), [1, -1, None]),
    (pa.float64(), [0.5, 1e23, float('inf'), None]),
    (pa.float32(), [0.5, 0.1, None]),
    (pa.bool_(), [True, False, None]),
    (pa.date32(), [date(2024, 1, 2), None]),
    (pa.decimal128(4, 2), [Decimal('1.50'), None]),
    (pa.binary(), [b'ab', b'x/y', b' ', None]),
])
@pytest.mark.parametrize('only_value', [False, True])
def test_format_overwrite_and_filter_of_every_earlier_typed_layout(tmp_path, only_value, arrow_type, values):
    schema = pa.schema([('id', pa.int32()), ('a', arrow_type), ('pt', pa.string())])
    options = {'format-table.partition-path-only-value': 'true'} if only_value else {}
    outcomes = _check_every_earlier_layout(tmp_path, schema, ('a', 'pt'), {'a': values, 'pt': ['y', 'x/y', '', None]},
                                           options, Format.PARQUET)
    assert outcomes['refused'] or outcomes['replaced']
