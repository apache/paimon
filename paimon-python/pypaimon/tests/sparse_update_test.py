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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from datetime import date, time
from decimal import Decimal
from struct import pack
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.read.reader.sparse_update_merge_function import (
    SparseUpdateMergeFunction, sparse_update_metadata)
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.row.key_value import KeyValue
from pypaimon.table.row.row_kind import RowKind


def _create_table(tmp_path, options=None, partitioned=False):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    opts = {'bucket': '1', 'file.format': 'parquet', 'merge-engine': 'sparse-update'}
    opts.update(options or {})
    fields = [DataField(0, 'id', AtomicType('INT')), DataField(1, 'a', AtomicType('INT')),
              DataField(2, 'b', AtomicType('INT'), default_value='7'),
              DataField(3, 'c', AtomicType('INT', nullable=False), default_value='8')]
    partitions = ['pt'] if partitioned else []
    if partitioned:
        fields.append(DataField(4, 'pt', AtomicType('STRING')))
    catalog.create_table('default.t', Schema(fields, partitions, ['id'] + partitions, opts), False)
    return catalog, catalog.get_table('default.t')


def _batch(**columns):
    return pa.RecordBatch.from_arrays([pa.array(values, type=pa.int32()) for values in columns.values()],
                                      names=list(columns))


def _write(table, data):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.with_write_type(data.schema.names).write_arrow_batch(data)
        messages = writer.prepare_commit()
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()


def _read(builder, scan=None):
    if scan is None:
        scan = builder.new_scan()
    return builder.new_read().to_arrow(scan.plan().splits())


@pytest.mark.parametrize('file_format,deletion_vectors', [('parquet', False), ('orc', False), ('parquet', True)])
def test_sparse_update_batch_and_stream(tmp_path, file_format, deletion_vectors):
    _, table = _create_table(tmp_path, {
        'file.format': file_format, 'deletion-vectors.enabled': str(deletion_vectors).lower(),
        'deletion-vectors.merge-on-read': 'true',
    })
    _write(table, _batch(id=[1], a=[10], b=[99], c=[88]))

    stream = table.new_stream_write_builder()
    writer, commit = stream.new_write(), stream.new_commit()
    try:
        writer.with_write_type(['a', 'id']).write_row(GenericRow([11, 1], None, RowKind.UPDATE_AFTER))
        writer.write_pandas(pd.DataFrame({'id': [2, 4], 'a': [21, 41]}))
        writer.with_write_type(['id', 'b']).write_arrow_batch(_batch(id=[2, 3], b=[None, None]))
        commit.commit(writer.prepare_commit(1), 1)
    finally:
        writer.close()
        commit.close()

    expected = {'id': [1, 2, 3, 4], 'a': [11, 21, None, 41], 'b': [99, None, None, 7], 'c': [88, 8, 8, 8]}
    assert _read(table.new_read_builder()).sort_by('id').to_pydict() == expected
    projection = table.new_read_builder().with_projection(['b', 'id'])
    assert _read(projection).sort_by('id').to_pydict() == {'b': expected['b'], 'id': expected['id']}

    filtered = table.new_read_builder()
    predicates = filtered.new_predicate_builder()
    filtered.with_filter(predicates.and_predicates([predicates.equal('a', 11), predicates.equal('b', 99)]))
    filtered.with_projection(['id']).with_limit(1)
    assert _read(filtered, filtered.new_scan().with_shard(0, 32)).to_pydict() == {'id': [1]}
    assert _read(filtered, filtered.new_scan().with_shard(1, 32)).num_rows == 0


def test_sparse_update_changelog_projects_logical_columns(tmp_path):
    _, table = _create_table(tmp_path, {'changelog-producer': 'input'})
    _write(table, _batch(id=[1], a=[10]))
    start = table.snapshot_manager().get_latest_snapshot().id
    _write(table, _batch(id=[1], b=[30]))
    end = table.snapshot_manager().get_latest_snapshot().id

    assert _read(table.new_read_builder()).to_pydict() == {'id': [1], 'a': [10], 'b': [30], 'c': [8]}
    builder = table.copy({
        'incremental-between': '{},{}'.format(start, end),
        'incremental-between-scan-mode': 'changelog',
    }).new_read_builder()
    rows = builder.new_read().to_iterator(builder.new_scan().plan().splits())
    assert [(row.get_row_kind(), tuple(row.get_field(i) for i in range(len(row)))) for row in rows] == [
        (RowKind.INSERT, (1, None, 30, 8)),
    ]


def test_sparse_update_keeps_original_defaults_across_schema_changes(tmp_path):
    catalog, table = _create_table(tmp_path)
    _write(table, _batch(id=[1, 2], a=[10, 20]))
    _write(table, _batch(id=[2], b=[None]))

    catalog.alter_table('default.t', [SchemaChange.rename_column('b', 'renamed'),
                                      SchemaChange.update_column_default_value(['renamed'], '70')])
    table = catalog.get_table('default.t')
    _write(table, _batch(id=[1, 2, 3], a=[11, 21, 30]))
    assert _read(table.new_read_builder().with_projection(['id', 'renamed'])).sort_by('id').to_pydict() == {
        'id': [1, 2, 3], 'renamed': [7, None, 70],
    }


def test_sparse_update_write_type_requires_routing_columns(tmp_path):
    catalog, _ = _create_table(tmp_path, partitioned=True)
    table_name = 'default.t'
    catalog.alter_table(table_name, [SchemaChange.update_column_default_value(['c'], None)])
    builder = catalog.get_table(table_name).new_batch_write_builder()
    writer = builder.new_write()
    try:
        for missing in ('c', 'id', 'pt'):
            with pytest.raises(ValueError, match=f"'{missing}'"):
                writer.with_write_type([name for name in ('pt', 'id', 'c') if name != missing])
        writer.with_write_type(['pt', 'id', 'c'])
        with pytest.raises(ValueError, match=r'Cannot write null to non-null column\(c\)'):
            writer.write_row(GenericRow(['part', 1, None], None))
        assert not writer.prepare_commit()
    finally:
        writer.close()


def test_sparse_update_named_row_validates_only_selected_columns(tmp_path):
    _, table = _create_table(tmp_path)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        fields = [table.field_dict[name] for name in ('id', 'a', 'c')]
        writer.with_write_type(['id', 'a']).write_row(GenericRow([1, 21, None], fields))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()

    assert _read(table.new_read_builder()).to_pydict() == {'id': [1], 'a': [21], 'b': [7], 'c': [8]}


@pytest.mark.native_plan
@pytest.mark.parametrize('postpone', [False, True])
def test_native_sparse_update_keeps_one_writer_across_projections(tmp_path, postpone):
    from pypaimon.write.write_dispatch import NativeTableWrite

    _, table = _create_table(tmp_path, {'bucket': '-2' if postpone else '1', 'write.native.enabled': 'true'})
    builder = (table.new_postpone_fixed_bucket_write_builder() if postpone else table.new_batch_write_builder())
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        assert isinstance(writer, NativeTableWrite)
        with patch.object(writer, '_switch_to_python', side_effect=AssertionError('Python write selected')):
            writer.with_write_type(['a', 'id']).write_row(GenericRow([11, 1], None))
            writer.with_write_type(['id', 'b']).write_arrow_batch(_batch(id=[1], b=[None]))
            writer.with_write_type(['c', 'b', 'id', 'a']).write_row(GenericRow([50, 40, 2, 30], None))
            commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    assert _read(table.new_read_builder()).sort_by('id').to_pydict() == {
        'id': [1, 2], 'a': [11, 30], 'b': [None, 40], 'c': [8, 50],
    }


def test_sparse_update_postpone_buffers_each_input_projection(tmp_path):
    _, table = _create_table(tmp_path, {'bucket': '-2'}, partitioned=True)
    builder = table.new_postpone_fixed_bucket_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.with_write_type(['pt', 'id', 'a']).write_row(GenericRow(['part', 1, 10], None))
        writer.with_write_type(['id', 'b', 'pt']).write_arrow(pa.table({
            'id': pa.array([1], type=pa.int32()), 'b': pa.array([None], type=pa.int32()), 'pt': ['part'],
        }))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    assert _read(table.new_read_builder()).to_pydict() == {
        'id': [1], 'a': [10], 'b': [None], 'c': [8], 'pt': ['part'],
    }


@pytest.mark.parametrize('file_format', ['parquet', 'row'])
def test_sparse_update_materializes_typed_defaults(tmp_path, file_format):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    defaults = [
        ('str', 'CHAR(4)', "'ab'"), ('bytes', 'BINARY(3)', "'x'"), ('bool', 'BOOLEAN', 'yes'),
        ('dec', 'DECIMAL(4, 2)', '1.235'), ('day', 'DATE', '2024-02-29'),
        ('time', 'TIME(3)', '12:00:00.1237'), ('timestamp', 'TIMESTAMP(6)', '2024-01-01 00:00:00.123456'),
    ]
    fields = [DataField(0, 'id', AtomicType('INT'))] + [
        DataField(i, name, AtomicType(type_name), default_value=value)
        for i, (name, type_name, value) in enumerate(defaults, 1)
    ]
    catalog.create_table('default.t', Schema(fields, primary_keys=['id'], options={
        'bucket': '1', 'file.format': file_format, 'merge-engine': 'sparse-update',
    }), False)
    table = catalog.get_table('default.t')
    _write(table, _batch(id=[1, 1]))
    result = _read(table.new_read_builder())
    assert result.drop(['timestamp']).to_pydict() == {
        'id': [1], 'str': ['ab  '], 'bytes': [b'x\0\0'], 'bool': [True],
        'dec': [Decimal('1.24')], 'day': [date(2024, 2, 29)], 'time': [time(12, 0, 0, 124000)],
    }
    assert result['timestamp'].cast(pa.int64()).to_pylist() == [1704067200123456]


def test_sparse_update_replaces_entire_row_column(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    profile_type = pa.struct([('city', pa.string()), ('score', pa.int32())])
    schema = Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32()), ('profile', profile_type)]),
        primary_keys=['id'], options={'bucket': '1', 'merge-engine': 'sparse-update'},
    )
    catalog.create_table('default.t', schema, False)
    table = catalog.get_table('default.t')
    _write(table, _batch(id=[1]).append_column('profile', pa.array([{'city': 'London', 'score': 10}], profile_type)))
    _write(table, _batch(id=[1, 2]))
    _write(table, _batch(id=[1]).append_column('profile', pa.array([{'city': 'Paris', 'score': None}], profile_type)))
    assert _read(table.new_read_builder()).sort_by('id').to_pydict() == {
        'id': [1, 2], 'profile': [{'city': 'Paris', 'score': None}, None],
    }


@pytest.mark.parametrize('draft', [False, True])
def test_sparse_update_interleaved_versions_match_java(draft):
    # The value layout is projected and has an ID above the first bitmap byte.
    assert sparse_update_metadata([0, 9]) == pack('>q', -1) + b'\x01\x02'
    merged = pack('>qiqiq', 10, 9, 10, 0, 30)
    raw = pack('>q', -1) + b'\x01\x02'
    if draft:
        merged = pack('>qqqqiqqqiqqq', -3, 10, 7, 11, 9, 10, 7, 11, 0, 30, 7, 11)
        raw = pack('>qqq', -2, 7, 11) + b'\x01\x02'
    merger = SparseUpdateMergeFunction(1, [9, 0, 15])
    kv = KeyValue(1, 4)  # The input object is reused by both the file reader and write buffer.
    merger.add(kv.replace((1, 20, RowKind.UPDATE_AFTER.value, 20, 20, 9, raw)))
    merger.add(kv.replace((1, 30, RowKind.INSERT.value, 10, None, 8, merged)))
    result = merger.get_result()
    assert result.sequence_number == 30
    assert result.value_row_kind_byte == RowKind.INSERT.value
    assert result.value.row_tuple[result.value.offset:] == (20, None, 8, pack('>qiqiq', 10, 9, 20, 0, 30))
