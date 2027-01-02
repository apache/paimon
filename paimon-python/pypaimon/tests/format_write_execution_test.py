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

import binascii
import inspect
import math
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.common.where_parser import parse_where_clause
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField
from pypaimon.table.format import Format
from pypaimon.execution.python.table.format.format_data_split import FormatDataSplit
from pypaimon.execution.python.table.format.format_table import FormatTable
from pypaimon.execution.python.table.format.format_table_commit import FormatTableCommit
from pypaimon.execution.python.table.format.format_table_write import FormatTableWrite


def _table(tmp_path, options=None, pa_schema=None, schema=None):
    # This fixture builds the Python FormatTable directly.
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse'), 'native.enabled': False})
    catalog.create_database('default', True)
    schema = schema or Schema.from_pyarrow_schema(
        pa_schema or pa.schema([('id', pa.int32()), ('pt', pa.string())]),
        partition_keys=['pt'], options=options or {})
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
        with pytest.raises((ValueError, NotImplementedError), match='[Uu]nsupported.*lance'):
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


def test_public_format_types_do_not_load_python_execution():
    code = """
import sys
from pypaimon.table.format import Format
if sys.version_info >= (3, 7):
    assert not any(name.startswith('pypaimon.execution.python.table.format') for name in sys.modules)
"""
    subprocess.run([sys.executable, '-c', code], check=True)


@pytest.mark.parametrize('only_value', [False, True])
def test_format_partition_entries_include_empty_directories(tmp_path, only_value):
    from pypaimon.execution.python.catalog.catalog import list_partitions_from_file_system

    table = _table(tmp_path, {'format-table.partition-path-only-value': str(only_value).lower()})
    for value in ('a', 'b'):
        Path(table.partition_directory({'pt': value})).mkdir(parents=True)
    (Path(table.location()) / '_temporary').mkdir()
    parts = list_partitions_from_file_system(table).elements
    assert sorted(p.spec['pt'] for p in parts) == ['a', 'b']
    for part in parts:
        assert part.record_count == part.file_count == part.file_size_in_bytes == -1
        assert part.last_file_creation_time == part.total_buckets == -1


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


def test_format_overwrite_and_explicit_abort_keep_other_files(tmp_path):
    table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    writer.write_pandas(pd.DataFrame({'id': [1, 2], 'pt': ['a', 'b']}))
    old_paths = writer.prepare_commit()[0].written_paths
    writer.close()
    partition_a = Path(old_paths[0]).parent
    marker = partition_a / '_retained_metadata'
    marker.write_text('keep')

    builder = table.new_batch_write_builder().overwrite({'pt': 'a'})
    overwrite = builder.new_write()
    overwrite.write_arrow_batch(pa.record_batch([[3], ['a']], names=['id', 'pt']))
    overwrite.write_arrow_batch(pa.record_batch([[4], ['a']], names=['id', 'pt']))
    messages = overwrite.prepare_commit()
    assert marker.read_text() == 'keep'
    # Pending overwrite files are hidden and abort leaves the previous view intact.
    assert Path(old_paths[0]).exists()
    reader = table.new_read_builder()
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits())["id"].to_pylist()) == [1, 2]
    assert Path(old_paths[1]).exists()
    assert _rows(messages[0].written_paths) == [3, 4]
    overwrite.close()

    commit = builder.new_commit()
    commit.abort(messages)
    assert all(not Path(path).exists() for path in messages[0].written_paths)
    assert Path(old_paths[0]).exists()
    assert marker.read_text() == 'keep'
    assert Path(old_paths[1]).exists()
    commit.close()


@pytest.mark.parametrize('only_value', [False, True])
def test_format_overwrite_multiple_keys_and_null(tmp_path, only_value):
    schema = Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32()), ('pt', pa.string()), ('region', pa.string())]),
        partition_keys=['pt', 'region'],
        options={'partition.default-name': '__NULL__',
                 'format-table.partition-path-only-value': str(only_value).lower()})
    table = _table(tmp_path, schema=schema)
    writer = FormatTableWrite(table)
    writer.write_arrow(pa.table({'id': [1, 2, 3], 'pt': [None, None, 'a'], 'region': ['x', 'y', 'x']}))
    writer.close()
    writer = FormatTableWrite(table, overwrite=True)
    writer.write_arrow(pa.table({'id': [4], 'pt': pa.array([None], pa.string()), 'region': ['x']}))
    messages = writer.prepare_commit()
    writer.close()
    assert '__NULL__' in messages[0].written_paths[0]
    FormatTableCommit(table).commit(messages)
    assert _rows(messages[0].written_paths) == [4]
    reader = table.new_read_builder()
    splits = reader.new_scan().plan().splits()
    assert len(splits) == 3
    assert all(isinstance(s, FormatDataSplit) for s in splits)
    assert {'pt': None, 'region': 'x'} in [split.partition for split in splits]
    assert sorted(reader.new_read().to_arrow(splits)['id'].to_pylist()) == [2, 3, 4]
    table.new_batch_write_builder().overwrite({'pt': None, 'region': 'x'}).new_commit().commit([])
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist()) == [2, 3]


def test_legacy_null_overwrite_checks_files_in_parent(tmp_path):
    table = _table(tmp_path)
    root = Path(table.location())
    root.mkdir()
    legacy = root / 'legacy.parquet'
    pq.write_table(pa.table({'id': [1], 'pt': pa.array([None], pa.string())}), legacy)
    pq.write_table(pa.table({'id': [2], 'pt': ['other']}), root / 'other.parquet')
    builder = table.new_batch_write_builder().overwrite({'pt': None})
    writer = builder.new_write()
    writer.write_arrow(pa.table({'id': [3], 'pt': pa.array([None], pa.string())}))
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()
    assert not legacy.exists()
    reader = table.new_read_builder()
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist()) == [2, 3]
    pq.write_table(pa.table({'id': [4, 5], 'pt': [None, 'other']}), legacy)
    with pytest.raises(ValueError, match='mixed partitions'):
        builder.new_commit().commit([])
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist()) == [2, 3, 4, 5]


@pytest.mark.parametrize('only_value', [False, True])
def test_null_overwrite_rejects_old_literal_default_name(tmp_path, only_value):
    table = _table(tmp_path, {'partition.default-name': 'unknown',
                              'format-table.partition-path-only-value': str(only_value).lower()})
    # Older writers stored the literal in the file as well as the directory.
    directory = Path(table.location()) / ('unknown' if only_value else 'pt=unknown')
    directory.mkdir(parents=True)
    pq.write_table(pa.table({'id': [1], 'pt': ['unknown']}), directory / 'data-old.parquet')
    reader = table.new_read_builder()
    reader.with_filter(reader.new_predicate_builder().equal('pt', 'unknown'))
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist() == [1]
    for value, expected in [('unknown', [1]), (None, [])]:
        reader = table.new_read_builder().with_partition_filter({'pt': value}).with_projection(['id'])
        assert reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist() == expected
    builder = table.new_batch_write_builder().overwrite()
    writer = builder.new_write()
    writer.write_arrow(pa.table({'id': [2], 'pt': pa.array([None], pa.string())}))
    with pytest.raises(ValueError, match='partition.default-name'):
        builder.new_commit().commit(writer.prepare_commit())
    writer.close()
    with pytest.raises(ValueError, match='partition.default-name'):
        table.new_batch_write_builder().overwrite({'pt': None}).new_commit().commit([])
    assert _rows(list(directory.iterdir())) == [1]


def test_legacy_text_marker_is_a_literal_in_python_writer_files(tmp_path):
    table = _table(tmp_path, {'partition.default-name': 'unknown'},
                   pa_schema=pa.schema([('data', pa.string()), ('pt', pa.string())]))
    table._format = Format.TEXT
    directory = Path(table.location()) / 'pt=unknown'
    directory.mkdir(parents=True)
    (directory / ('data-' + 'a' * 32 + '.txt')).write_text('legacy\n')
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({'data': ['new'], 'pt': pa.array([None], pa.string())}))
    writer.close()
    reader = table.new_read_builder()
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pylist(),
                  key=lambda row: row['data']) == [{'data': 'legacy', 'pt': 'unknown'}, {'data': 'new', 'pt': None}]
    for value, expected in [('unknown', ['legacy']), (None, ['new'])]:
        reader = table.new_read_builder().with_partition_filter({'pt': value}).with_projection(['data'])
        assert reader.new_read().to_arrow(reader.new_scan().plan().splits())['data'].to_pylist() == expected


def test_binary_partition_equality_keeps_both_directory_encodings(tmp_path):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.binary())])
    table = _table(tmp_path, pa_schema=schema)
    directory = Path(table.location()) / 'pt=abc'
    directory.mkdir(parents=True)
    pq.write_table(pa.table({'id': pa.array([1], pa.int32())}), directory / 'data.parquet')

    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({'id': [2, 3], 'pt': [b'abc', b'xyz']}, schema=schema))
    writer.close()

    predicate = parse_where_clause("pt = 'abc'", table.fields)
    reader = table.new_read_builder().with_filter(predicate).with_projection(['id'])
    splits = reader.new_scan().plan().splits()
    assert sorted(reader.new_read().to_arrow(splits)['id'].to_pylist()) == [1, 2]


@pytest.mark.parametrize('dtype,value', [(pa.binary(), b'abc'), (pa.time64('ns'), 123456789)])
def test_format_partition_directory_filter_round_trip(tmp_path, dtype, value):
    if sys.platform == 'win32' and pa.types.is_time(dtype):
        pytest.skip('Windows disallows colons in directory names')
    table = _table(tmp_path, pa_schema=pa.schema([('id', pa.int32()), ('pt', dtype)]))
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({'id': [1], 'pt': pa.array([value], type=dtype)}))
    writer.close()
    split, = table.new_read_builder().new_scan().plan().splits()
    reader = table.new_read_builder().with_partition_filter(split.partition).with_projection(['id'])
    splits = reader.new_scan().plan().splits()
    assert reader.new_read().to_arrow(splits).to_pydict() == {'id': [1]}
    assert [row.to_pydict() for row in reader.new_read().to_iterator(splits)] == [{'id': [1]}]


def test_text_legacy_null_partition_projection_and_overwrite(tmp_path):
    table = _table(tmp_path, pa_schema=pa.schema([('data', pa.string()), ('pt', pa.string())]))
    table._format = Format.TEXT
    root = Path(table.location())
    root.mkdir()
    (root / 'data-old.txt').write_text('hello\n')
    projected = table.new_read_builder().with_projection(['pt'])
    assert projected.new_read().to_arrow(projected.new_scan().plan().splits()).to_pydict() == {'pt': [None]}
    for value in ['new', 'again']:
        builder = table.new_batch_write_builder().overwrite()
        writer = builder.new_write()
        writer.write_arrow(pa.table({'data': [value], 'pt': pa.array([None], pa.string())}))
        builder.new_commit().commit(writer.prepare_commit())
        writer.close()
        reader = table.new_read_builder()
        assert reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pydict() == {
            'data': [value], 'pt': [None]}


def test_text_legacy_partial_partition_retains_known_keys(tmp_path):
    schema = Schema.from_pyarrow_schema(
        pa.schema([('data', pa.string()), ('pt', pa.string()), ('dt', pa.string())]),
        partition_keys=['pt', 'dt'])
    table = _table(tmp_path, schema=schema)
    table._format = Format.TEXT
    for pt in ['A', 'B']:
        directory = Path(table.location()) / f'pt={pt}'
        directory.mkdir(parents=True)
        (directory / 'data-old.txt').write_text('hello\n')
    reader = table.new_read_builder()
    reader.with_filter(reader.new_predicate_builder().equal('pt', 'A'))
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pydict() == {
        'data': ['hello'], 'pt': ['A'], 'dt': [None]}
    table.new_batch_write_builder().overwrite({'pt': 'A', 'dt': None}).new_commit().commit([])
    reader = table.new_read_builder()
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pydict() == {
        'data': ['hello'], 'pt': ['B'], 'dt': [None]}


def test_static_overwrite_rejects_reserved_or_mismatched_partition(tmp_path):
    table = _table(tmp_path, {'format-table.partition-path-only-value': 'true'})
    for name in ('schema', '_schema', 'SCHEMA', '..'):
        with pytest.raises(ValueError, match='partition directory'):
            table.new_batch_write_builder().overwrite({'pt': name}).new_commit().commit([])
    with pytest.raises(ValueError, match='partition directory'):
        table.copy({'partition.default-name': 'schema'}).new_read_builder().new_scan().plan()
    writer = table.new_batch_write_builder().overwrite({'pt': 'None'}).new_write()
    with pytest.raises(ValueError, match='static overwrite'):
        writer.write_arrow(pa.table({'id': [1], 'pt': [None]}))
    writer.close()


def test_static_overwrite_rejects_different_nanosecond(tmp_path):
    data = pa.table({'id': [1], 'pt': pa.array([1], type=pa.timestamp('ns'))})
    table = _table(tmp_path, pa_schema=data.schema)
    writer = table.new_batch_write_builder().overwrite({'pt': '1970-01-01 00:00:00'}).new_write()
    with pytest.raises(ValueError, match='static overwrite'):
        writer.write_arrow(data)
    writer.close()


def test_format_overwrite_captures_static_partition(tmp_path):
    table = _table(tmp_path)
    writer = FormatTableWrite(table)
    writer.write_arrow(pa.table({'id': [1, 2], 'pt': ['a', 'b']}))
    writer.close()
    spec = {'pt': 'a'}
    builder = table.new_batch_write_builder().overwrite(spec)
    writer = builder.new_write()
    writer.write_arrow(pa.table({'id': [3], 'pt': ['a']}))
    spec['pt'] = 'b'
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()
    reader = table.new_read_builder()
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist()) == [2, 3]


def test_format_overwrite_failed_publish_keeps_old_files(tmp_path):
    table = _table(tmp_path, {'target-file-row-num': '1'})
    writer = FormatTableWrite(table)
    writer.write_arrow(pa.table({'id': [1, 2], 'pt': ['a', 'b']}))
    writer.close()
    builder = table.new_batch_write_builder().overwrite()
    writer = builder.new_write()
    writer.write_arrow(pa.table({'id': [3, 4], 'pt': ['a', 'b']}))
    messages = writer.prepare_commit()
    writer.close()
    commit = builder.new_commit()
    rename = table.file_io.rename

    def fail_second(src, dst):
        return False if src == messages[0].written_paths[1] else rename(src, dst)

    with patch.object(table.file_io, 'rename', side_effect=fail_second):
        with pytest.raises(IOError, match='Failed to publish'):
            commit.commit(messages)
    commit.abort(messages)
    commit.close()
    reader = table.new_read_builder()
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist()) == [1, 2]
    assert not list(Path(table.location()).rglob('.data-*'))


@pytest.mark.parametrize('empty', [True, False])
def test_format_overwrite_failed_retirement_restores_previous_files(tmp_path, empty):
    table = _table(tmp_path, {'target-file-row-num': '1'})
    writer = FormatTableWrite(table)
    writer.write_arrow(pa.table({'id': [1, 2], 'pt': ['a', 'a']}))
    old_paths = set(writer.prepare_commit()[0].written_paths)
    writer.close()
    builder = table.new_batch_write_builder().overwrite({'pt': 'a'})
    writer = builder.new_write()
    if not empty:
        writer.write_arrow(pa.table({'id': [3], 'pt': ['a']}))
    messages = writer.prepare_commit()
    writer.close()
    rename = table.file_io.rename
    retired = []

    def fail_second(src, dst):
        if src in old_paths:
            retired.append(src)
            if len(retired) == 2:
                return False
        return rename(src, dst)

    with patch.object(table.file_io, 'rename', side_effect=fail_second):
        with pytest.raises(IOError, match='old format file'):
            builder.new_commit().commit(messages)
    assert set(str(p) for p in (Path(table.location()) / 'pt=a').iterdir()) == old_paths
    assert _rows(old_paths) == [1, 2]


@pytest.mark.parametrize('during_publish', [True, False])
@pytest.mark.parametrize('raises', [True, False])
def test_format_overwrite_checks_uncertain_rename(tmp_path, during_publish, raises):
    table = _table(tmp_path)
    writer = FormatTableWrite(table)
    writer.write_arrow(pa.table({'id': [1], 'pt': ['a']}))
    writer.close()
    builder = table.new_batch_write_builder().overwrite()
    writer = builder.new_write()
    writer.write_arrow(pa.table({'id': [2], 'pt': ['a']}))
    messages = writer.prepare_commit()
    writer.close()
    rename = table.file_io.rename

    def lose_ack(src, dst):
        assert rename(src, dst)
        if ('/.data-' in src) == during_publish:
            if raises:
                raise TimeoutError('lost rename acknowledgement')
            return False
        return True

    with patch.object(table.file_io, 'rename', side_effect=lose_ack):
        builder.new_commit().commit(messages)
    reader = table.new_read_builder()
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist() == [2]


def test_format_overwrite_cleanup_failure_leaves_only_new_rows_visible(tmp_path):
    table = _table(tmp_path, {'target-file-row-num': '1'})
    writer = FormatTableWrite(table)
    writer.write_arrow(pa.table({'id': [1, 2], 'pt': ['a', 'a']}))
    writer.close()
    builder = table.new_batch_write_builder().overwrite()
    writer = builder.new_write()
    writer.write_arrow(pa.table({'id': [3], 'pt': ['a']}))
    messages = writer.prepare_commit()
    writer.close()
    with patch.object(table.file_io, 'delete', return_value=False):
        builder.new_commit().commit(messages)
    reader = table.new_read_builder()
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits())['id'].to_pylist() == [3]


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


def _table_with_partition(tmp_path, pa_schema, fmt):
    table = _table(tmp_path, pa_schema=pa_schema)
    table._format = fmt
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    return table, directory


@pytest.fixture
def partitioned_format_table(tmp_path):
    schema = pa.schema([('id', pa.int32()), ('tags', pa.list_(pa.string())), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    for pt, ids, tags in [('a', [1, 2], [None, ['red', None]]), ('b', [3, 4], [['blue'], ['red', 'blue']])]:
        directory = Path(table.location()) / ('pt=' + pt)
        directory.mkdir(parents=True)
        data = pa.table({'id': pa.array(ids, type=pa.int32()), 'tags': tags})
        pq.write_table(data, directory / 'data.parquet')
    return table


def test_format_read_applies_full_predicate(partitioned_format_table):
    table = partitioned_format_table
    pb = table.new_read_builder().new_predicate_builder()
    a, b = pb.equal('pt', 'a'), pb.equal('pt', 'b')
    missing = pb.equal('id', 99)
    red = pb.array_contains('tags', 'red')
    for predicate, expected in [
        (pb.always_true(), [1, 2, 3, 4]),
        (pb.always_false(), []),
        (a, [1, 2]),
        (pb.greater_than('pt', 'a'), [3, 4]),
        (pb.is_in('pt', ['a', 'c']), [1, 2]),
        (missing, []),
        (pb.and_predicates([a, missing]), []),
        (pb.and_predicates([a, b]), []),
        (pb.and_predicates([b, a]), []),
        (pb.or_predicates([a, pb.equal('id', 4)]), [1, 2, 4]),
        (pb.like('pt', 'b%'), [3, 4]),
        (red, [2, 4]),
        (pb.arrays_overlap('tags', ['blue', 'green']), [3, 4]),
        (pb.array_contains_all('tags', ['red', 'blue']), [4]),
        (pb.and_predicates([a, red]), [2]),
        (pb.or_predicates([a, red]), [1, 2, 4]),
        (pb.is_in('id', [pa.scalar(1), pa.scalar(3)]), [1, 3]),
        (pb.and_predicates([pb.equal('pt', pa.scalar('a')), pb.like('pt', 'a%')]), [1, 2]),
    ]:
        builder = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        splits = builder.new_scan().plan().splits()
        reader = builder.new_read()
        result = reader.to_arrow(splits)
        assert result.schema == pa.schema([('id', pa.int32())])
        assert sorted(result['id'].to_pylist()) == expected
        assert sorted(row.column(0)[0].as_py() for row in reader.to_iterator(splits)) == expected


@pytest.mark.parametrize('kind', ['float', 'nan', 'struct'])
def test_format_read_mixed_predicate_preserves_matches(tmp_path, kind):
    values = {
        'float': pa.array([0.1, 0.2], type=pa.float32()),
        'nan': pa.array([float('nan'), 0.2]),
        'struct': pa.array([{'v': 'a'}, None]),
    }
    data = pa.table({'id': [1, 2], 'value': values[kind]})
    table = _table(tmp_path, pa_schema=data.schema.append(pa.field('pt', pa.string())))
    directory = Path(table.location()) / 'pt=abc'
    directory.mkdir(parents=True)
    pq.write_table(data, directory / 'data.parquet')
    pb = table.new_read_builder().new_predicate_builder()
    match = (pb.is_not_null('value') if kind == 'struct' else
             pb.is_in('value', [0.1 if kind == 'float' else float('nan')]))
    for predicate in [match, pb.and_predicates([match, pb.like('pt', 'a%')]),
                      pb.or_predicates([match, pb.like('pt', 'z%')])]:
        builder = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pydict() == {'id': [1]}


def test_format_read_float_partition_literal(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('value', pa.float32()), ('pt', pa.float32())])
    table = _table(tmp_path, pa_schema=schema)
    for i in (1, 2):
        directory = Path(table.location()) / f'pt=0.{i}'
        directory.mkdir(parents=True)
        pq.write_table(pa.table({'id': [i], 'value': pa.array([i / 10], type=pa.float32())}),
                       directory / 'data.parquet')
    for where in ['pt = 0.1', 'pt IN (0.1)', 'value = 0.1', 'value <= 0.1', 'value BETWEEN 0.1 AND 0.1']:
        predicate = parse_where_clause(where, table.fields)
        builder = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        splits = builder.new_scan().plan().splits()
        assert builder.new_read().to_arrow(splits).to_pydict() == {'id': [1]}
        if where == 'pt = 0.1':
            assert predicate.literals == [0.1]
            assert [s.partition for s in builder.new_scan().plan().splits()] == [{'pt': '0.1'}]


@pytest.mark.skipif(sys.platform == 'win32', reason='Windows does not allow colons in partition directory names')
@pytest.mark.parametrize('unit,tz,year,suffix', [
    ('us', None, 2024, ''), ('ms', None, 2024, '.123'),
    ('us', 'UTC', 2024, '+00:00'), ('us', 'UTC', 2024, '+08:00'),
    ('ms', 'UTC', 2024, '.123Z'), ('ms', 'UTC', 2024, '.123+08:00'), ('ms', 'UTC', 9999, '.999Z'),
])
def test_format_read_timestamp_partition_literal(tmp_path, unit, tz, year, suffix):
    schema = pa.schema([('id', pa.int64()), ('pt', pa.timestamp(unit, tz=tz))])
    table = _table(tmp_path, pa_schema=schema)
    for day in [1, 2]:
        directory = Path(table.location()) / f'pt={year}-01-0{day} 00:00:00{suffix}'
        directory.mkdir(parents=True)
        pq.write_table(pa.table({'id': [day]}), directory / 'data.parquet')
    builder = table.new_read_builder()
    all_splits = builder.new_scan().plan().splits()
    literal = f'{year}-01-01 00:00:00{suffix}'
    predicate = parse_where_clause(f"pt = '{literal}'", table.fields)
    builder.with_filter(predicate).with_projection(['id'])
    assert builder.new_read().to_arrow(all_splits).to_pydict() == {'id': [1]}
    micros = int(suffix[1:4]) * 1000 if suffix.startswith('.') else 0
    zone = timezone(timedelta(hours=8 if suffix.endswith('+08:00') else 0)) if tz else None
    assert predicate.literals == [datetime(year, 1, 1, microsecond=micros, tzinfo=zone)]
    assert [s.partition for s in builder.new_scan().plan().splits()] == [{'pt': literal}]


def test_format_read_legacy_timestamp_marker(tmp_path):
    marker = '2024-01-01'
    schema = pa.schema([('id', pa.int64()), ('pt', pa.timestamp('ms'))])
    table = _table(tmp_path, {'partition.default-name': marker}, pa_schema=schema)
    directory = Path(table.location()) / f'pt={marker}'
    directory.mkdir(parents=True)
    data = pa.table({'id': [1, 2], 'pt': [pd.Timestamp(marker), None]}, schema=schema)
    pq.write_table(data, directory / 'data.parquet')
    predicate = parse_where_clause(f"pt = '{marker}'", table.fields)
    builder = table.new_read_builder().with_filter(predicate).with_projection(['id'])
    assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pydict() == {'id': [1]}


@pytest.mark.skipif(sys.platform == 'win32', reason='Windows does not allow colons in partition directory names')
def test_format_read_nanosecond_partition_literal(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('pt', pa.timestamp('ns'))])
    table = _table(tmp_path, pa_schema=schema)
    for i in (0, 1):
        directory = Path(table.location()) / f'pt=1970-01-01T00:00:00.00000000{i}'
        directory.mkdir(parents=True)
        pq.write_table(pa.table({'id': [i]}), directory / 'data.parquet')
    builder = table.new_read_builder()
    builder.with_filter(builder.new_predicate_builder().equal('pt', pd.Timestamp(1, unit='ns')))
    splits = builder.new_scan().plan().splits()
    assert len(splits) == 1
    assert builder.new_read().to_arrow(splits)['id'].to_pylist() == [1]


@pytest.mark.parametrize('unit,ticks', [('ns', -(2 ** 63)), ('ms', 253402300800000), ('ns', 1001)])
def test_format_read_timestamp_scalar(tmp_path, unit, ticks):
    ts = pa.timestamp(unit)
    data = pa.table({'id': [1, 2, 3], 'ts': pa.array([0, ticks, None], type=ts)})
    table = _table(tmp_path, pa_schema=data.schema.append(pa.field('pt', pa.string())))
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    pq.write_table(data, directory / 'data.parquet', version='2.6')
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    match = pb.is_in('ts', [pa.scalar(ticks, type=ts)])
    builder.with_filter(pb.and_predicates([match, pb.like('pt', 'a%')])).with_projection(['id'])
    assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pydict() == {'id': [2]}


def test_format_read_csv_preserves_string_fields(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('code', pa.string()), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = Format.CSV
    writer = table.new_batch_write_builder().new_write()
    codes = ['001', '101', None, '', 'NULL']
    writer.write_arrow(pa.table({'id': [1, 2, 3, 4, 5], 'code': codes, 'pt': ['01'] * 5}))
    writer.close()
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    assert builder.new_read().to_arrow(splits)['code'].to_pylist() == codes
    builder.with_filter(parse_where_clause('code IS NULL', table.fields))
    assert builder.new_read().to_arrow(splits)['id'].to_pylist() == [3]
    builder.with_filter(parse_where_clause("pt = '01' AND code LIKE '0%'", table.fields))
    result = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert result.to_pydict() == {'id': [1], 'code': ['001'], 'pt': ['01']}


def test_format_read_csv_binary(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('v', pa.binary()), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.CSV)
    # NULL is also valid Base64 for the three bytes 35 42 cb.
    (directory / 'data.csv').write_text('id,v\n1,AQID\n2,/w==\n3,\n4,""\n5,NULL\n')
    quoted = directory / 'data-0123456789abcdef0123456789abcdef.csv'
    quoted.write_text('"id","v"\n6,"QVFJRA=="\n7,"/g=="\n8,\n9,""\n')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    assert dict(zip(result['id'].to_pylist(), result['v'].to_pylist())) == {
        1: b'\x01\x02\x03', 2: b'\xff', 3: None, 4: b'', 5: b'\x35\x42\xcb',
        6: b'AQID', 7: b'\xfe', 8: None, 9: b''}

    # Renaming a file must not change how its binary columns are decoded.
    quoted.rename(directory / 'renamed.csv')
    splits = builder.new_scan().plan().splits()
    pb = builder.new_predicate_builder()
    builder.with_projection(['id'])
    for value, expected in [(b'\x01\x02\x03', [1]), (b'AQID', [6]), (b'\xff', [2])]:
        builder.with_filter(pb.equal('v', value))
        assert builder.new_read().to_arrow(splits)['id'].to_pylist() == expected


@pytest.mark.parametrize('ts', ['2025-01-01 00:00:00.123Z', '2025-01-01 08:00:00.123+08:00'])
def test_format_read_csv_timestamp_ltz(tmp_path, ts):
    schema = pa.schema([('id', pa.int64()), ('ts', pa.timestamp('ms', tz='UTC')), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.CSV)
    (directory / 'data.csv').write_text(
        f'id,ts\n1,2025-01-01 00:00:00.123\n2,{ts}\n3,2025-01-01 00:00:00.124Z\n4,\n')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    assert result['ts'].cast(pa.int64()).to_pylist() == [1735689600123, 1735689600123, 1735689600124, None]
    builder.with_filter(parse_where_clause("ts = '2025-01-01 00:00:00.123Z'", table.fields)).with_projection(['id'])
    assert builder.new_read().to_arrow(splits)['id'].to_pylist() == [1, 2]


def test_format_read_csv_double(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('v', pa.float64()), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.CSV)
    (directory / 'data.csv').write_text('id,v\n1,1\n2,2\n')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    builder.with_filter(parse_where_clause('v IN (1.0, 1.5)', table.fields))
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    assert result.to_pydict() == {'id': [1], 'v': [1.0], 'pt': ['a']}


@pytest.mark.parametrize('data_type', [pa.float32(), pa.float64()])
def test_format_read_csv_nan(tmp_path, data_type):
    schema = pa.schema([('id', pa.int64()), ('v', data_type), ('code', pa.string()),
                        ('price', pa.decimal128(10, 2)), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.CSV)
    (directory / 'data.csv').write_text(
        'id,v,code,price\n1,NaN,NaN,NaN\n2,nan,NULL,0.35\n3,1.5,,\n4,,a,1\n5,NULL,b,2\n')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    values = result['v'].to_pylist()
    assert math.isnan(values[0]) and math.isnan(values[1])
    assert values[2:] == [1.5, None, None]
    assert result['code'].to_pylist() == ['NaN', 'NULL', None, 'a', 'b']
    assert result['price'].to_pylist() == [None, Decimal('0.35'), None, Decimal('1'), Decimal('2')]

    pb = builder.new_predicate_builder()
    builder.with_projection(['id'])
    for predicate, expected in [(pb.is_nan('v'), [1, 2]), (pb.is_null('v'), [4, 5]),
                                (pb.is_not_null('v'), [1, 2, 3])]:
        builder.with_filter(predicate)
        assert builder.new_read().to_arrow(splits).to_pydict() == {'id': expected}


def test_format_read_csv_decimal(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('price', pa.decimal128(18, 2)), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.CSV)
    # Arrow 6 can read decimal CSV columns but cannot write them.
    (directory / 'data.csv').write_text('id,price\n1,0.35\n2,1000000000000000.01\n3,1000000000000000.02\n')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    assert result['price'].to_pylist() == [Decimal('0.35'), Decimal('1000000000000000.01'),
                                           Decimal('1000000000000000.02')]
    for where, expected in [('price = 0.35', [1]), ('price IN (0.35, 1000000000000000.02)', [1, 3]),
                            ('price < 1000000000000000.02', [1, 2])]:
        builder.with_filter(parse_where_clause(where, table.fields)).with_projection(['id'])
        assert builder.new_read().to_arrow(splits)['id'].to_pylist() == expected


@pytest.mark.parametrize('rows,codes', [
    ('1,NA,0.35\nNA,NULL,NULL\n2,,\n', ['NA', 'NULL', None]),
    ('"1","001","0.35"\n"","",""\n"2",,\n', ['001', '', None]),
])
def test_format_read_csv_null_markers(tmp_path, rows, codes):
    schema = pa.schema([('id', pa.int64()), ('code', pa.string()), ('price', pa.decimal128(10, 2)),
                        ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.CSV)
    (directory / 'data.csv').write_text('id,code,price\n' + rows)
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    result = builder.new_read().to_arrow(splits)
    assert result.to_pydict() == {
        'id': [1, None, 2], 'code': codes, 'price': [Decimal('0.35'), None, None], 'pt': ['a'] * 3}
    builder.with_filter(parse_where_clause('id IS NULL', table.fields)).with_projection(['code'])
    assert builder.new_read().to_arrow(splits).to_pydict() == {'code': [codes[1]]}


@pytest.mark.parametrize('fmt', [Format.CSV, Format.JSON, Format.PARQUET])
@pytest.mark.parametrize('clock', [time(1, 2, 3, 123000), time(1, 2, 3, 123456)])
def test_format_read_date_and_time(tmp_path, fmt, clock):
    time_type = pa.time64('us') if clock.microsecond % 1000 else pa.time32('ms')
    schema = pa.schema([('id', pa.int64()), ('d', pa.date32()), ('t', time_type), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    table._format = fmt
    if fmt == Format.JSON:
        directory = Path(table.location()) / 'pt=a'
        directory.mkdir(parents=True)
        (directory / 'data.json').write_text('{"id":1,"d":"2024-01-01","t":"%s"}\n{"id":2}\n' % clock)
    else:
        writer = table.new_batch_write_builder().new_write()
        writer.write_arrow(pa.table({'id': [1, 2], 'd': [date(2024, 1, 1), None],
                                     't': [clock, None], 'pt': ['a', 'a']}, schema=schema))
        writer.close()
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    assert builder.new_read().to_arrow(splits)['t'].to_pylist() == [clock, None]
    builder.with_projection(['id'])
    for where in ["d = '2024-01-01'", f"t = '{clock}'", f"t IN ('{clock}')", "t < '01:02:03.123457'"]:
        builder.with_filter(parse_where_clause(where, table.fields))
        assert builder.new_read().to_arrow(splits).to_pydict() == {'id': [1]}


@pytest.mark.parametrize('fmt', [Format.CSV, Format.JSON, Format.PARQUET])
def test_format_read_date_and_time_scalars(tmp_path, fmt):
    schema = Schema([DataField(0, 'id', AtomicType('BIGINT')), DataField(1, 't', AtomicType('TIME(9)')),
                     DataField(2, 'd', AtomicType('DATE')), DataField(3, 'pt', AtomicType('STRING'))],
                    partition_keys=['pt'])
    table = _table(tmp_path, schema=schema)
    table._format = fmt
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    ticks = [1000000, 1000001, None]
    days = [-719163, 0, None]
    if fmt == Format.CSV:
        (directory / 'data.csv').write_text(
            'id,t,d\n1,00:00:00.001000000,0000-12-31\n2,00:00:00.001000001,1970-01-01\n3,,\n')
    elif fmt == Format.JSON:
        (directory / 'data.json').write_text(
            '{"id":1,"t":"00:00:00.001000000","d":"0000-12-31"}\n'
            '{"id":2,"t":"00:00:00.001000001","d":"1970-01-01"}\n{"id":3}\n')
    else:
        data = pa.table({'id': [1, 2, 3], 't': pa.array(ticks, type=pa.time64('ns')),
                         'd': pa.array(days, type=pa.date32())})
        pq.write_table(data, directory / 'data.parquet', version='2.6')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    result = builder.new_read().to_arrow(splits)
    assert result['t'].cast(pa.int64()).to_pylist() == ticks
    assert result['d'].cast(pa.int32()).to_pylist() == days
    pb = builder.new_predicate_builder()
    literal = pa.scalar(1000001, type=pa.time64('ns'))
    first = pa.scalar(-719163, type=pa.date32())
    builder.with_projection(['id'])
    for predicate in [pb.equal('t', literal), pb.is_in('t', [literal, None]), pb.greater_than('d', first),
                      pb.and_predicates([pb.greater_than('t', time(0, 0, 0, 1000)), pb.less_or_equal('t', literal)])]:
        reader = builder.with_filter(predicate).new_read()
        assert reader.to_arrow(splits).to_pydict() == {'id': [2]}
    assert builder.with_filter(pb.is_in('d', [first])).new_read().to_arrow(splits).to_pydict() == {'id': [1]}


@pytest.mark.skipif(sys.platform == 'win32', reason='Windows does not allow colons in partition directory names')
def test_format_read_json_time_array(tmp_path):
    schema = Schema([DataField(0, 'id', AtomicType('BIGINT')),
                     DataField(1, 'times', ArrayType(True, AtomicType('TIME(6)'))),
                     DataField(2, 'pt', AtomicType('TIME(6)'))], partition_keys=['pt'])
    table = _table(tmp_path, schema=schema)
    table._format = Format.JSON
    directory = Path(table.location()) / 'pt=12:34:56.123456'
    directory.mkdir(parents=True)
    (directory / 'data.json').write_text('{"id":1,"times":["12:34:56.123456",null],"pt":"12:34:56.123456"}\n')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    clock = time(12, 34, 56, 123456)
    result = builder.new_read().to_arrow(splits)
    assert result['times'].to_pylist() == [[clock, None]]
    assert result['pt'].to_pylist() == [clock]
    pb = builder.new_predicate_builder()
    builder.with_projection(['id'])
    for value, ids in [(clock, [1]), (time(12, 34, 56, 123000), [])]:
        reader = builder.with_filter(pb.array_contains('times', value)).new_read()
        assert reader.to_arrow(splits).to_pydict() == {'id': ids}


@pytest.mark.parametrize('fmt', [Format.JSON, Format.PARQUET])
def test_format_read_time_array_nanoseconds(tmp_path, fmt):
    schema = Schema([DataField(0, 'id', AtomicType('BIGINT')),
                     DataField(1, 'times', ArrayType(True, AtomicType('TIME(9)')))])
    table = _table(tmp_path, schema=schema)
    table._format = fmt
    directory = Path(table.location())
    directory.mkdir()
    if fmt == Format.JSON:
        (directory / 'data.json').write_text(
            '{"id":1,"times":["00:00:00.001000001"]}\n{"id":2,"times":[null,"00:00:00.001000000"]}\n'
            '{"id":3,"times":[]}\n{"id":4,"times":null}\n')
    else:
        times = pa.array([[1000001], [None, 1000000], [], None], type=pa.list_(pa.time64('ns')))
        pq.write_table(pa.table({'id': [1, 2, 3, 4], 'times': times}), directory / 'data.parquet', version='2.6')

    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    pb = builder.new_predicate_builder()
    clock = time(0, 0, 0, 1000)
    builder.with_projection(['id'])
    for predicate in (pb.array_contains('times', clock), pb.arrays_overlap('times', [None, clock]),
                      pb.array_contains_all('times', [clock])):
        reader = builder.with_filter(predicate).new_read()
        assert reader.to_arrow(splits).to_pydict() == {'id': [2]}


def test_format_read_json_skips_unused_fields(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('d', pa.date32()), ('b', pa.binary()), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.JSON)
    (directory / 'data.json').write_text('{"id":1,"d":"2025-01-01","b":"!"}\n{"id":2,"b":"!"}\n')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    pb = builder.new_predicate_builder()
    assert builder.with_projection(['pt']).new_read().to_arrow(splits).to_pydict() == {'pt': ['a', 'a']}
    builder.with_projection(['id']).with_filter(pb.equal('d', date(2025, 1, 1)))
    assert builder.new_read().to_arrow(splits).to_pydict() == {'id': [1]}
    with pytest.raises(binascii.Error):
        builder.with_projection(['b']).new_read().to_arrow(splits)


def test_format_read_json_nested_and_unknown_fields(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('tags', pa.list_(pa.int32())),
                        ('info', pa.struct([('n', pa.int32()), ('d', pa.date32()),
                                            ('ratios', pa.list_(pa.float64()))])),
                        ('price', pa.decimal128(18, 2)), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.JSON)
    (directory / 'a.json').write_text(
        '{"id":1}\n{"id":2,"tags":[1],"info":{"n":42,"d":"2024-01-01","ratios":[0.35]},'
        '"price":1000000000000000.01,"old":"x"}\n')
    (directory / 'b.json').write_text('{"id":3}\n')
    builder = table.new_read_builder()
    splits = sorted(builder.new_scan().plan().splits(), key=lambda s: s.file_path)
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    assert result.to_pydict() == {
        'id': [1, 2, 3], 'tags': [None, [1], None],
        'info': [None, {'n': 42, 'd': date(2024, 1, 1), 'ratios': [0.35]}, None],
        'price': [None, Decimal('1000000000000000.01'), None], 'pt': ['a'] * 3}
    builder.with_filter(builder.new_predicate_builder().array_contains('tags', 1)).with_projection(['id'])
    assert builder.new_read().to_arrow(splits).to_pydict() == {'id': [2]}


def test_format_read_json_java_quoted_values(tmp_path):
    schema = pa.schema([('id', pa.int32()), ('active', pa.bool_()), ('tags', pa.list_(pa.int32())),
                        ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.JSON)
    # Older Java writers quoted booleans and numbers, including array elements.
    (directory / 'data.json').write_text(
        '{"id":"1","active":"true","tags":["1",null]}\n'
        '{"id":"2","active":"false","tags":["2","-3"]}\n'
        '{"id":3,"active":true,"tags":[3]}\n')
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    splits = builder.new_scan().plan().splits()
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    assert result.to_pydict() == {
        'id': [1, 2, 3], 'active': [True, False, True], 'tags': [[1, None], [2, -3], [3]], 'pt': ['a'] * 3}
    builder.with_projection(['id'])
    assert builder.new_read().to_arrow(splits).to_pydict() == {'id': [1, 2, 3]}
    for predicate, expected in [(pb.equal('active', False), [2]), (pb.array_contains('tags', 1), [1])]:
        builder.with_filter(predicate)
        assert builder.new_read().to_arrow(splits).to_pydict() == {'id': expected}


@pytest.mark.parametrize('data_type,raw,expected', [
    (pa.map_(pa.int32(), pa.int32()), '{"7":"42"}', [(7, 42)]),
    (pa.binary(), '"AQID"', b'\x01\x02\x03'),
    (pa.binary(), '"AQI"', b'\x01\x02'),
    (pa.list_(pa.timestamp('ns')), '["2025-01-02 03:04:05.123456789"]',
     [pd.Timestamp('2025-01-02 03:04:05.123456789')]),
    (pa.timestamp('ms', tz='UTC'), '"2025-01-02 03:04:05.123"',
     pd.Timestamp('2025-01-02 03:04:05.123', tz='UTC')),
    (pa.timestamp('ms', tz='UTC'), '"2025-01-02 11:04:05.123+08:00"',
     pd.Timestamp('2025-01-02 03:04:05.123', tz='UTC')),
])
def test_format_read_json_java_types(tmp_path, data_type, raw, expected):
    schema = pa.schema([('v', data_type), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.JSON)
    (directory / 'data.json').write_text('{"v":' + raw + '}\n')
    builder = table.new_read_builder()
    result = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert result.schema == schema
    assert result['v'].to_pylist() == [expected]


@pytest.mark.parametrize('fmt', [Format.JSON, Format.PARQUET])
def test_format_read_missing_nullable_field(tmp_path, fmt):
    schema = pa.schema([('id', pa.int64()), ('note', pa.string()), ('score', pa.int32()), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, fmt)
    if fmt == Format.JSON:
        (directory / 'data.json').write_text('{"id":1}\n{"id":2,"note":"ok","score":42}\n')
        (directory / 'extra.json').write_text('{"id":3,"note":null}\n')
    else:
        pq.write_table(pa.table({'id': [1]}), directory / 'data.parquet')
        data = pa.table({'id': [2, 3], 'note': ['ok', None], 'score': pa.array([42, None], type=pa.int32())})
        pq.write_table(data, directory / 'extra.parquet')
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    splits = sorted(builder.new_scan().plan().splits(), key=lambda s: s.file_path)
    missing, present = pb.is_null('note'), pb.equal('note', 'ok')
    builder.with_filter(pb.or_predicates([missing, present]))
    result = builder.new_read().to_arrow(splits)
    assert result.schema == schema
    assert result.to_pydict() == {
        'id': [1, 2, 3], 'note': [None, 'ok', None], 'score': [None, 42, None], 'pt': ['a'] * 3}
    builder.with_projection(['id'])
    for predicate, expected in [(missing, [1, 3]), (present, [2])]:
        builder.with_filter(predicate)
        assert builder.new_read().to_arrow(splits).to_pydict() == {'id': expected}


def test_format_read_dataset_field_name_collision(tmp_path):
    schema = pa.schema([('id', pa.int64()), ('__filename', pa.string()), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.JSON)
    (directory / 'data.json').write_text('{"id":1,"__filename":"one"}\n{"id":2,"__filename":"two"}\n')
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    splits = builder.new_scan().plan().splits()
    for predicate in [pb.equal('id', 1), pb.equal('__filename', 'one')]:
        builder.with_filter(predicate).with_projection(['__filename', 'id'])
        assert builder.new_read().to_arrow(splits).to_pydict() == {'__filename': ['one'], 'id': [1]}


def test_format_read_filters_before_projection_and_limit(partitioned_format_table):
    builder = partitioned_format_table.new_read_builder()
    splits = sorted(builder.new_scan().plan().splits(), key=lambda s: s.partition['pt'])
    predicate = builder.new_predicate_builder().greater_than('id', 2)
    reader = builder.with_filter(predicate).with_projection(['pt']).with_limit(1).new_read()
    assert reader.to_arrow(splits).to_pydict() == {'pt': ['b']}
    assert [row.to_pydict() for row in reader.to_iterator(splits)] == [{'pt': ['b']}]


def test_format_read_empty_result_preserves_projection_order(partitioned_format_table):
    builder = partitioned_format_table.new_read_builder().with_projection(['pt', 'id'])
    pb = builder.new_predicate_builder()
    for predicate in [pb.equal('id', 99), pb.equal('pt', 'missing')]:
        builder.with_filter(predicate)
        result = builder.new_read().to_arrow(builder.new_scan().plan().splits())
        assert result.num_rows == 0
        assert result.schema == pa.schema([('pt', pa.string()), ('id', pa.int32())])


def test_format_read_replaces_filter_and_respects_explicit_partitions(partitioned_format_table):
    builder = partitioned_format_table.new_read_builder()
    pb = builder.new_predicate_builder()
    builder.with_filter(pb.equal('pt', 'a')).with_filter(pb.equal('pt', 'b'))
    splits = builder.new_scan().plan().splits()
    assert [s.partition for s in splits] == [{'pt': 'b'}]
    assert builder.new_read().to_pandas(splits)['id'].tolist() == [3, 4]

    builder.with_partition_filter({'pt': 'a'})
    splits = builder.new_scan().plan().splits()
    assert [s.partition for s in splits] == [{'pt': 'a'}]
    assert builder.new_read().to_pandas(splits).empty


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


@pytest.mark.skipif(int(pa.__version__.split('.')[0]) < 16, reason="Requires nested MAP cast support")
def test_format_task_casts_map_after_take(tmp_path):
    target = pa.map_(pa.string(), pa.list_(pa.string()))
    schema = pa.schema([('m', target), ('pt', pa.string())])
    table = _table(tmp_path, pa_schema=schema)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    row = [('key', ['value', None])]
    source = pa.map_(pa.large_string(), pa.list_(pa.large_string()))
    values = pa.array([row], type=source).take([0, 0])
    try:
        writer.prepare_for_task()
        writer.write_arrow(pa.table({'m': values, 'pt': ['a', 'a']}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()

    path, = (tmp_path / 'format').rglob('*.parquet')
    result = pq.ParquetFile(path).read().column('m')
    assert result.type == target
    assert result.to_pylist() == [row, row]
