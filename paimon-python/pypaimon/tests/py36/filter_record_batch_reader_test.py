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

import sys
import unittest
from datetime import datetime, timedelta, timezone, tzinfo
from decimal import Decimal
from unittest.mock import patch

import pandas as pd
import polars
import pyarrow as pa
import pytest
from parameterized import parameterized

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.execution.python.read.reader.filter_record_batch_reader import (FilterRecordBatchReader)
from pypaimon.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField


class _Batches(RecordBatchReader):
    def __init__(self, batches):
        self.batches = iter(batches)

    def read_arrow_batch(self, start_idx=None, end_idx=None):
        return next(self.batches, None)

    def close(self):
        pass


class FilterRecordBatchReaderTest(unittest.TestCase):
    def test_array_or_preserves_arrow_scalar_membership(self):
        fields = [DataField(0, 'a', ArrayType(True, AtomicType('INT'))), DataField(1, 'x', AtomicType('DOUBLE'))]
        pb = PredicateBuilder(fields)
        predicate = pb.or_predicates([pb.array_contains('a', 1), pb.is_in('x', [float('nan')])])
        batch = pa.RecordBatch.from_arrays([pa.array([[0], [1], []]), pa.array([float('nan'), 0., 7.])],
                                           names=['a', 'x'])
        reader = FilterRecordBatchReader(_Batches([batch]), predicate, schema_fields=fields)
        self.assertEqual(reader.read_arrow_batch().column(0).to_pylist(), [[0], [1]])

    def test_array_membership_uses_masked_values_with_scalar_or(self):
        fields = [DataField(0, 'amounts', ArrayType(True, AtomicType('DECIMAL(8,2)'))),
                  DataField(1, '_paimon_array_filter_0', AtomicType('STRING'))]
        builder = PredicateBuilder(fields)
        predicate = builder.or_predicates([builder.array_contains('amounts', Decimal('1.25')),
                                           builder.contains('_paimon_array_filter_0', 'keep')])
        amounts = pa.list_(pa.decimal128(8, 2))
        batch = pa.RecordBatch.from_arrays([pa.array([[Decimal('1.25')], [], None], type=amounts),
                                            pa.array(['miss', 'hit', 'keep'])],
                                           names=[f.name for f in fields])

        def masked_view(source):
            return pa.RecordBatch.from_arrays([pa.array([None, [Decimal('1.25')], []], type=amounts),
                                               source.column(1)], schema=source.schema)

        reader = FilterRecordBatchReader(_Batches([batch]), predicate, schema_fields=fields, filter_view=masked_view)
        try:
            result = reader.read_arrow_batch()
            self.assertEqual(result.schema, batch.schema)
            self.assertEqual(result.column(0).to_pylist(), [[], None])
            self.assertEqual(result.column(1).to_pylist(), ['hit', 'keep'])
        finally:
            reader.close()

    def test_wide_integer_compound_uses_arrow_filtering(self):
        schema = pa.schema([
            ('id', pa.int64()), ('name', pa.string()), ('n', pa.int64()),
        ], metadata={b'source': b'numeric-filter'})
        batch = pa.RecordBatch.from_arrays([
            pa.array([1, 2, 3, 4]), pa.array(['hit', 'hit', 'miss', None]),
            pa.array([1, 2, 3, None]),
        ], schema=schema)
        predicate = Predicate('and', None, None, [
            Predicate('equal', 1, 'name', ['hit']), Predicate('lessThan', 2, 'n', [2 ** 63]),
        ])
        reader = FilterRecordBatchReader(_Batches([batch]), predicate)
        with patch.object(reader, '_filter_batch_by_row', side_effect=AssertionError('Unexpected row fallback')):
            try:
                result = reader.read_arrow_batch()
                self.assertEqual([1, 2], result.column(0).to_pylist())
                self.assertTrue(result.schema.equals(schema, check_metadata=True))
                self.assertIsNone(reader.read_arrow_batch())
            finally:
                reader.close()

    def test_row_filter_uses_logical_field_order_and_preserves_metadata(self):
        schema = pa.schema([
            ('_row_kind', pa.string()), ('id', pa.int64()), ('behavior', pa.string()),
        ], metadata={b'source': b'row-filter'})
        batch = pa.RecordBatch.from_arrays([
            pa.array(['+I', '-U', '+U', '-D']), pa.array([1, 2, 3, 4]),
            pa.array(['apple', None, 'pear', 'apricot']),
        ], schema=schema)
        # The empty first result must not terminate the reader.
        source = _Batches([batch.slice(2, 1), batch])
        predicate = Predicate('or', None, None, [
            Predicate('startsWith', 0, 'behavior', ['a']),
            Predicate('isNull', 0, 'behavior', []),
        ])
        fields = [DataField(0, 'behavior', AtomicType('STRING')), DataField(1, 'id', AtomicType('BIGINT'))]
        reader = FilterRecordBatchReader(source, predicate, schema_fields=fields)
        try:
            result = reader.read_arrow_batch()
            self.assertTrue(result.schema.equals(schema, check_metadata=True))
            self.assertEqual(result.column(0).to_pylist(), ['+I', '-U', '-D'])
            self.assertEqual(result.column(1).to_pylist(), [1, 2, 4])
            self.assertEqual(result.column(2).to_pylist(), ['apple', None, 'apricot'])
            self.assertIsNone(reader.read_arrow_batch())
        finally:
            reader.close()


class RecordBatchReaderTest(unittest.TestCase):
    @parameterized.expand([
        (name + '_' + api, api, tz)
        for name, tz in [('timestamp', None), ('timestamp_ltz', 'UTC'), ('shanghai', 'Asia/Shanghai')]
        for api in ['tuple_iterator', 'read_batch']
    ])
    def test_row_iteration_preserves_nanoseconds(self, name, api, tz):
        ticks = [-(2 ** 63), -(2 ** 63) + 1, -2, -1, None, 1001, 1002, 2 ** 63 - 1]
        column = pa.array(ticks, type=pa.timestamp('ns', tz=tz))
        reader = _Batches([pa.RecordBatch.from_arrays([column], names=['ts'])])
        values = [row[0] for row in self._read_rows(reader, api)]
        self.assertEqual([None if v is None else v.value for v in values], ticks)
        self.assertEqual(values[0].type, column.type)
        self.assertEqual(values[-2], pd.Timestamp(1002, unit='ns', tz=tz))

    def test_nanosecond_sequence_boundaries(self):
        from pypaimon.execution.python.read.reader.data_file_batch_reader import DataFileBatchReader
        from pypaimon.execution.python.read.reader.sort_merge_reader import builtin_seq_comparator
        from pypaimon.execution.python.read.table_read import PythonTableRead
        from pypaimon.read.reader.iface.record_batch_reader import RowPositionReader
        from pypaimon.table.row.offset_row import OffsetRow

        # The minimum int64 timestamp is a valid sequence value, distinct from NULL.
        ticks = [None, -(2 ** 63), -(2 ** 63) + 1, -2, -1, 2 ** 63 - 1]
        batch = pa.RecordBatch.from_arrays([pa.array(ticks, type=pa.timestamp('ns'))], names=['ts'])
        fields = [DataField(0, 'ts', AtomicType('TIMESTAMP(9)'))]
        reader = DataFileBatchReader(_Batches([batch]), None, None, ['ts'], fields, 0, 0, False, {})
        iterator = RowPositionReader(reader).tuple_iterator()
        rows = [OffsetRow(row, 0, 1) for row in iter(iterator.next, None)]
        compare = builtin_seq_comparator(fields, ['ts'], True)
        for left, right in zip(rows, rows[1:]):
            self.assertLess(compare(left, right), 0)
            self.assertGreater(compare(right, left), 0)

        values = {'ts': [row.get_field(0) for row in rows]}
        self.assertEqual(values['ts'], ticks)
        result, = PythonTableRead._emit_overflow_safe_batches(values, len(rows), batch.schema)
        self.assertTrue(result.equals(batch))

    @parameterized.expand([
        (name + '_' + api, api, data_type, values, expected)
        for name, data_type, values, expected in [
            ('decimal_array', pa.list_(pa.decimal128(8, 2)),
             [[Decimal('1.25')], [], None], [[Decimal('1.25')], [], None]),
            ('binary_array', pa.list_(pa.binary()),
             [[b'vip'], [], None], [[b'vip'], [], None]),
            ('row_with_array', pa.struct([('tags', pa.list_(pa.string()))]),
             [{'tags': ['vip']}, {'tags': []}, None], [{'tags': ['vip']}, {'tags': []}, None]),
            ('row_with_null_field', pa.struct([('tags', pa.list_(pa.string()))]),
             [None, {'tags': None}, {'tags': []}], [None, {'tags': None}, {'tags': []}]),
            ('string_array', pa.list_(pa.string()),
             [['vip'], [], None], [['vip'], [], None]),
            ('map', pa.map_(pa.string(), pa.int64()),
             [[('a', None), ('a', 2)], [], None],
             [[{'key': 'a', 'value': None}, {'key': 'a', 'value': 2}], [], None]),
            ('row_with_map', pa.struct([('m', pa.map_(pa.string(), pa.int64()))]),
             [{'m': [('a', None), ('a', 2)]}, {'m': []}, {'m': None}],
             [{'m': [{'key': 'a', 'value': None}, {'key': 'a', 'value': 2}]}, {'m': []}, {'m': None}]),
        ]
        for api in ['tuple_iterator', 'read_batch']
    ])
    def test_nested_row_iteration(self, name, api, data_type, values, expected):
        schema = pa.schema([
            ('id', pa.int64()), pa.field('value', data_type, metadata={b'field': b'kept'}),
        ], metadata={b'schema': b'kept'})
        array = pa.array([None] + values + [None], type=data_type).slice(1, len(values))
        batch = pa.RecordBatch.from_arrays([pa.array([1, 2, 3]), array], schema=schema)
        reader = _Batches([batch])
        try:
            actual = self._read_rows(reader, api)
            self.assertEqual(actual, [(1, expected[0]), (2, expected[1]), (3, expected[2])])
            self.assertIsInstance(actual[0][1], type(expected[0]))
            if name.startswith('decimal_array'):
                self.assertIsInstance(actual[0][1][0], Decimal)
            self.assertIsNone(self._read_rows(reader, api))
            self.assertTrue(batch.schema.equals(schema, check_metadata=True))
            self.assertEqual(batch.column(1).to_pylist(), values)
        finally:
            reader.close()

    @parameterized.expand([
        (name + '_' + api, api, data_type, values)
        for name, data_type, values in [
            ('timestamp_ns', pa.timestamp('ns'), [-9223372036854775808, 0, None]),
            ('timestamp_ltz', pa.timestamp('us', tz='UTC'), [0, 1000000, None]),
        ]
        for api in ['tuple_iterator', 'read_batch']
    ])
    def test_nested_columns_preserve_scalar_timestamps(self, name, api, data_type, values):
        if data_type.tz and sys.version_info < (3, 9) and hasattr(polars.DataFrame, 'iter_rows'):
            try:
                import backports.zoneinfo  # noqa: F401
            except ImportError:
                self.skipTest('Install polars[timezone] to test timezone-aware row conversion')
        ids = pa.array([1, 2, 3])
        timestamps = pa.array(values, type=data_type)
        tags = [['vip'], [], None]
        scalar = pa.RecordBatch.from_arrays([ids, timestamps], names=['id', 'ts'])
        nested = pa.RecordBatch.from_arrays([
            ids, pa.array(tags, type=pa.list_(pa.string())), timestamps,
        ], names=['id', 'tags', 'ts'])
        scalar_reader = _Batches([scalar])
        reader = _Batches([nested.slice(0, 0), nested])
        try:
            expected = self._read_rows(scalar_reader, api)
            self.assertEqual(self._read_rows(reader, api), [])
            actual = self._read_rows(reader, api)
            # Adding an array must not change timestamp values or their Python types.
            self.assertEqual(actual, [(row[0], tag, row[1]) for row, tag in zip(expected, tags)])
            for row, original in zip(actual, expected):
                self.assertIs(type(row[2]), type(original[1]))
            self.assertIsNone(self._read_rows(reader, api))
        finally:
            scalar_reader.close()
            reader.close()

    @parameterized.expand([
        (name + '_' + api, api, data_type, values)
        for name, data_type, values in [
            ('scalar', pa.int64(), [10, None, 20]),
            ('nested', pa.list_(pa.decimal128(8, 2)), [[Decimal('1.25')], [], None]),
        ]
        for api in ['tuple_iterator', 'read_batch']
    ])
    def test_empty_and_successive_batches(self, name, api, data_type, values):
        batch = pa.RecordBatch.from_arrays([pa.array(values, type=data_type)], names=['value'])
        batches = [batch.slice(0, 1), batch.slice(1)]
        if name.startswith('nested'):
            batches.insert(0, batch.slice(0, 0))
        reader = _Batches(batches)
        try:
            if name.startswith('nested'):
                self.assertEqual(self._read_rows(reader, api), [])
            self.assertEqual(self._read_rows(reader, api), [(values[0],)])
            self.assertEqual(self._read_rows(reader, api), [(values[1],), (values[2],)])
            self.assertIsNone(self._read_rows(reader, api))
        finally:
            reader.close()

    def test_read_batch_preserves_row_metadata(self):
        batch = pa.RecordBatch.from_arrays([
            pa.array([1]), pa.array([['vip']], type=pa.list_(pa.string())),
        ], names=['id', 'tags'])
        reader = _Batches([batch])
        reader.file_io = object()
        reader.blob_field_indices = [0]
        reader.vector_field_indices = [1]
        reader.descriptor_field_indices = [0]
        reader.blob_view_lookup = object()
        try:
            iterator = reader.read_batch()
            row = iterator.next()
            self.assertEqual(len(row), 2)
            self.assertIs(row._file_io, reader.file_io)
            self.assertEqual(row._blob_field_indices, frozenset([0]))
            self.assertEqual(row._vector_field_indices, frozenset([1]))
            self.assertEqual(row._descriptor_field_indices, frozenset([0]))
            self.assertIs(row._blob_view_lookup, reader.blob_view_lookup)
            self.assertIsNone(iterator.next())
            self.assertIsNone(reader.read_batch())
        finally:
            reader.close()

    @unittest.skipIf(hasattr(polars.DataFrame, 'iter_rows'), 'Only old Polars accepts duplicate column names')
    def test_read_batch_uses_materialized_width(self):
        batch = pa.RecordBatch.from_arrays([pa.array([3]), pa.array([3])], names=['id', 'id'])
        reader = _Batches([batch])
        try:
            iterator = reader.read_batch()
            row = iterator.next()
            # Old Polars materializes duplicate names as one column.
            self.assertEqual(len(row), 1)
            self.assertEqual(row.get_field(0), 3)
            self.assertIsNone(iterator.next())
        finally:
            reader.close()

    @unittest.skipIf(hasattr(polars.DataFrame, 'iter_rows'), 'Only old Polars accepts duplicate column names')
    def test_duplicate_columns_preserve_nanosecond_positions(self):
        ids = pa.array([3, 4])
        ts = pa.array([1001, None], type=pa.timestamp('ns'))
        other = pa.array([1002, 2002], type=ts.type)
        for names, columns, expected in [
            (['ts', 'ts', 'v'], [other, ts, ids], [(pd.Timestamp(1001), 3), (None, 4)]),
            (['id', 'id', 'ts'], [ids, ids, ts], [(3, pd.Timestamp(1001)), (4, None)]),
            (['v', 'v'], [ts, ids], [(3,), (4,)]),
        ]:
            batch = pa.RecordBatch.from_arrays(columns, names=names)
            for api in ['tuple_iterator', 'read_batch']:
                with self.subTest(names=names, api=api):
                    self.assertEqual(self._read_rows(_Batches([batch]), api), expected)

    @staticmethod
    def _read_rows(reader, api):
        iterator = getattr(reader, api)()
        if iterator is None:
            return None
        if api == 'tuple_iterator':
            return list(iterator)
        result = []
        while True:
            row = iterator.next()
            if row is None:
                return result
            # The iterator reuses its row, so copy fields before reading again.
            result.append(tuple(row.get_field(i) for i in range(len(row))))


@pytest.fixture
def timestamp_batch():
    start = pd.Timestamp('2026-01-01').value
    return pa.RecordBatch.from_arrays([
        pa.array(['+I', '+I', '-U', '+I']), pa.array([1, 2, 3, 4]),
        pa.array(['keep', 'keep', 'drop', 'keep']),
        pa.array([start, start + 1, start + 1000, None], type=pa.timestamp('ns')),
    ], schema=pa.schema([
        ('_row_kind', pa.string()), ('id', pa.int64()), ('name', pa.string()),
        ('ts', pa.timestamp('ns')),
    ], metadata={b'source': b'timestamp-filter'}))


@pytest.mark.parametrize('method,offsets,expected', [
    ('equal', [0], [1]), ('equal', [1], [2]), ('notEqual', [1], [1]),
    ('lessThan', [1], [1]), ('lessOrEqual', [0], [1]),
    ('greaterThan', [0], [2]), ('greaterOrEqual', [1], [2]),
    ('in', [1, None], [2]), ('notIn', [1], [1]), ('notIn', [1, None], []),
    ('between', [1, 999], [2]), ('notBetween', [1, 999], [1]),
    ('isNull', [], [4]), ('isNotNull', [], [1, 2]),
])
def test_row_filter_timestamp_comparisons(timestamp_batch, method, offsets, expected):
    literals = [None if offset is None else pd.Timestamp('2026-01-01') + pd.Timedelta(offset, unit='ns')
                for offset in offsets]
    leaf = Predicate(method, 2, 'ts', literals)
    children = [Predicate('like', 1, 'name', ['k%p']), leaf]
    predicate = Predicate('and', None, None, children)
    reader = FilterRecordBatchReader(_Batches([timestamp_batch]), predicate)
    try:
        result = reader.read_arrow_batch()
        assert ([] if result is None else result.column('id').to_pylist()) == expected
        if result is not None:
            assert result.equals(timestamp_batch.take(pa.array([i - 1 for i in expected])))
            assert result.schema.equals(timestamp_batch.schema, check_metadata=True)
        assert predicate.literals is children
        assert leaf.literals is literals
        assert all(value is None or isinstance(value, pd.Timestamp) for value in literals)
        assert reader.read_arrow_batch() is None
    finally:
        reader.close()


@pytest.mark.parametrize('method,pattern', [
    ('like', 'keep'), ('like', 'k%p'), ('startsWith', 'k'),
    ('endsWith', 'p'), ('contains', 'ee'),
])
def test_row_filter_timestamp_string_predicates(timestamp_batch, method, pattern):
    predicate = Predicate('and', None, None, [
        Predicate(method, 1, 'name', [pattern]),
        Predicate('equal', 2, 'ts', [datetime(2026, 1, 1)]),
    ])
    reader = FilterRecordBatchReader(_Batches([timestamp_batch]), predicate)
    assert reader.read_arrow_batch().column('id').to_pylist() == [1]
    reader.close()


@pytest.mark.parametrize('unit,raw,literal', [
    ('ns', -(2 ** 63), pa.scalar(-(2 ** 63), type=pa.timestamp('ns'))),
    ('ns', -(2 ** 63) + 1, pa.scalar(-(2 ** 63) + 1, type=pa.timestamp('ns'))),
    ('ns', 2 ** 63 - 2, pa.scalar(2 ** 63 - 2, type=pa.timestamp('ns'))),
    ('ns', -1, pd.Timestamp(-1, unit='ns')),
    ('s', -62135596800, datetime(1, 1, 1)),
    ('ms', 253402300798000, datetime(9999, 12, 31, 23, 59, 58)),
    ('us', 253402300799999998, datetime(9999, 12, 31, 23, 59, 59, 999998)),
])
def test_row_filter_timestamp_boundaries(unit, raw, literal):
    batch = pa.RecordBatch.from_arrays([
        pa.array(['keep', 'keep', 'keep']), pa.array([raw, raw + 1, None], type=pa.timestamp(unit)),
    ], ['name', 'ts'])
    predicate = Predicate('and', None, None, [
        Predicate('like', 0, 'name', ['k%p']), Predicate('equal', 1, 'ts', [literal]),
    ])
    reader = FilterRecordBatchReader(_Batches([batch]), predicate)
    result = reader.read_arrow_batch()
    assert result is not None
    assert result.column('ts').cast(pa.int64()).to_pylist() == [raw]
    reader.close()


@pytest.mark.parametrize('unit', ['s', 'ms', 'us', 'ns'])
@pytest.mark.parametrize('tz', [None, 'UTC'])
def test_row_filter_timestamp_units_and_timezones(unit, tz):
    batch = pa.RecordBatch.from_arrays([
        pa.array(['keep'] * 4), pa.array([-1, 0, 1, None], type=pa.timestamp(unit, tz=tz)),
    ], ['name', 'ts'])
    instant = pd.Timestamp(1, unit='ns', tz=tz)
    if tz is not None:
        instant = instant.tz_convert('Asia/Shanghai')
    predicate = Predicate('and', None, None, [
        Predicate('like', 0, 'name', ['keep']), Predicate('lessThan', 1, 'ts', [instant]),
    ])
    reader = FilterRecordBatchReader(_Batches([batch]), predicate)
    assert reader.read_arrow_batch().column('ts').cast(pa.int64()).to_pylist() == [-1, 0]
    reader.close()


@pytest.mark.parametrize('literal', [
    pa.scalar(1, type=pa.timestamp('s')), pa.scalar(1000, type=pa.timestamp('ms')),
    pa.scalar(1000000, type=pa.timestamp('us')), pa.scalar(1000000000, type=pa.timestamp('ns')),
    pa.scalar(None, type=pa.timestamp('ns')),
    datetime(1970, 1, 1, 8, 0, 1, tzinfo=timezone(timedelta(hours=8))),
])
def test_row_filter_timestamp_literal_units_and_null(literal):
    batch = pa.RecordBatch.from_arrays([
        pa.array(['keep'] * 3), pa.array([1000000000, 1000000001, None], type=pa.timestamp('ns', tz='UTC')),
    ], ['name', 'ts'])
    if isinstance(literal, pa.TimestampScalar):
        literal = pa.scalar(literal.value if literal.is_valid else None,
                            type=pa.timestamp(literal.type.unit, tz='Asia/Shanghai'))
    predicate = Predicate('and', None, None, [
        Predicate('like', 0, 'name', ['keep']), Predicate('in', 1, 'ts', [literal]),
    ])
    reader = FilterRecordBatchReader(_Batches([batch]), predicate)
    result = reader.read_arrow_batch()
    if isinstance(literal, pa.TimestampScalar) and not literal.is_valid:
        assert result is None
    else:
        assert result.column('ts').cast(pa.int64()).to_pylist() == [1000000000]
    reader.close()


@pytest.mark.parametrize('large', [False, True])
def test_row_filter_timestamp_or_and_large_tree(timestamp_batch, large):
    literal = pd.Timestamp('2026-01-01') + pd.Timedelta(1, unit='ns')
    leaf = Predicate('equal', 2, 'ts', [literal])
    children = ([leaf] * 257 if large else [
        Predicate('and', None, None, [Predicate('like', 1, 'name', ['k%p']), leaf]),
        Predicate('isNull', 2, 'ts', []),
    ])
    reader = FilterRecordBatchReader(_Batches([timestamp_batch]), Predicate('or', None, None, children))
    assert reader.read_arrow_batch().column('id').to_pylist() == ([2] if large else [2, 4])
    assert leaf.literals == [literal]
    reader.close()


def test_row_filter_timestamp_filter_view_and_field_order(timestamp_batch):
    start = pd.Timestamp('2026-01-01').value
    view = pa.RecordBatch.from_arrays([
        timestamp_batch.column('name'),
        pa.array([start + 1, start + 2, start + 1001, None], type=pa.timestamp('ns')),
        timestamp_batch.column('id'),
    ], ['name', 'ts', 'id'])
    predicate = Predicate('and', None, None, [
        Predicate('like', 1, 'name', ['keep']),
        Predicate('equal', 0, 'ts', [pd.Timestamp(start + 1, unit='ns')]),
    ])
    source = _Batches([timestamp_batch.slice(2, 1), timestamp_batch])
    reader = FilterRecordBatchReader(source, predicate, field_names=['ts', 'name', 'id'],
                                     filter_view=lambda batch: view.slice(2, 1) if batch.num_rows == 1 else view)
    assert reader.read_arrow_batch().equals(timestamp_batch.slice(0, 1))
    assert reader.read_arrow_batch() is None
    reader.close()


@pytest.mark.parametrize('literal', ['2026-01-01', 0, pd.NaT,
                                     datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=8)))])
def test_row_filter_timestamp_incompatible_literals_keep_short_circuit(timestamp_batch, literal):
    # One incompatible leaf must keep the whole field on its original comparison path.
    predicate = Predicate('or', None, None, [
        Predicate('like', 1, 'name', ['keep']),
        Predicate('and', None, None, [
            Predicate('equal', 2, 'ts', [literal]),
            Predicate('greaterThan', 2, 'ts', [datetime(2026, 1, 1)]),
        ]),
    ])
    reader = FilterRecordBatchReader(_Batches([timestamp_batch]), predicate)
    assert reader.read_arrow_batch().column('id').to_pylist() == [1, 2, 4]
    reader.close()


def test_row_filter_timestamp_offset_failure_keeps_short_circuit(timestamp_batch):
    class UnrepresentableOffset(tzinfo):
        def utcoffset(self, value):
            # Real local time zones can overflow while evaluating datetime.min.
            raise OverflowError('date value out of range')

    literal = datetime.min.replace(tzinfo=UnrepresentableOffset())
    predicate = Predicate('or', None, None, [
        Predicate('like', 1, 'name', ['keep']),
        Predicate('equal', 2, 'ts', [literal]),
    ])
    reader = FilterRecordBatchReader(_Batches([timestamp_batch.slice(0, 2)]), predicate)
    assert reader.read_arrow_batch().column('id').to_pylist() == [1, 2]
    reader.close()
    # When the branch is reached, preserve the original comparison error.
    reader = FilterRecordBatchReader(_Batches([timestamp_batch.slice(2, 1)]), predicate)
    with pytest.raises(OverflowError, match='date value out of range'):
        reader.read_arrow_batch()
    reader.close()


def test_row_filter_reuses_timestamp_literals_across_batches():
    offsets = []

    class CountingDatetime(datetime):
        def utcoffset(self):
            offsets.append(self)
            return None

    predicate = Predicate('and', None, None, [
        Predicate('like', 0, 'name', ['k%p']),
        Predicate('in', 1, 'ts', [CountingDatetime(1970, 1, 1, microsecond=1)]),
    ])
    batches = [pa.RecordBatch.from_arrays([
        pa.array(['keep', 'keep']), pa.array([1, 1000], type=pa.timestamp(unit)),
        pa.array([0, 0], type=pa.timestamp(extra_unit)),
    ], ['name', 'ts', 'unused']) for unit, extra_unit in (('ns', 'ms'), ('ns', 'us'), ('us', 'us'), ('ns', 'ms'))]
    reader = FilterRecordBatchReader(_Batches(batches), predicate)
    calls = []
    for expected in (1000, 1000, 1, 1000):
        assert reader.read_arrow_batch().column('ts').cast(pa.int64()).to_pylist() == [expected]
        calls.append(len(offsets))
    assert calls[1] == calls[0]
    assert calls[3] == calls[2]
    reader.close()


@pytest.mark.parametrize('method,literals,expected', [
    ('greaterOrEqual', [pa.scalar(1000, type=pa.time32('ms'))], [2, 3]),
    ('greaterOrEqual', [pa.scalar(1, type=pa.time64('us'))], [2, 3]),
    ('greaterOrEqual', [pa.scalar(1, type=pa.time64('ns'))], [2, 3]),
    ('in', [pa.scalar(1, type=pa.time64('ns')), pa.scalar(1000, type=pa.time32('ms'))], [2]),
    ('notIn', [pa.scalar(1, type=pa.time64('ns')), None], []),
])
def test_time_scalar_filter_on_millisecond_column(method, literals, expected):
    from pypaimon.read.read_builder import _normalize_filter

    batch = pa.RecordBatch.from_arrays([
        pa.array([1, 2, 3, 4]), pa.array([0, 1000, 2000, None], type=pa.time32('ms')),
    ], ['id', 'tm'])
    predicate = _normalize_filter(Predicate(method, 1, 'tm', literals), [])
    reader = FilterRecordBatchReader(_Batches([batch]), predicate)
    result = reader.read_arrow_batch()
    assert ([] if result is None else result.column('id').to_pylist()) == expected
    reader.close()


@pytest.mark.parametrize('method,has_null,expected', [
    ('in', True, [1]), ('notIn', False, [-1, 0]), ('notIn', True, []),
])
@pytest.mark.parametrize('arrow_literal', [False, True])
def test_row_filter_skips_subunit_membership_literals(monkeypatch, method, has_null, expected, arrow_literal):
    from pypaimon.read.read_builder import _normalize_filter

    batch = pa.RecordBatch.from_arrays([
        pa.array(['keep'] * 4), pa.array([-1, 0, 1, None], type=pa.timestamp('us')),
    ], ['name', 'ts'])
    values = [pd.Timestamp(-1, unit='ns'), pd.Timestamp(1, unit='ns'), pd.Timestamp(1000, unit='ns')]
    if arrow_literal:
        values = [pa.scalar(value.value, type=pa.timestamp('ns')) for value in values]
    if has_null:
        values.append(None)
    predicate = Predicate('and', None, None, [
        Predicate('like', 0, 'name', ['k%p']), Predicate(method, 1, 'ts', values),
    ])
    tester = Predicate.testers[method]
    compare = tester.test_by_value

    def check_candidates(value, literals):
        assert len(literals) == 1 + has_null
        return compare(value, literals)

    monkeypatch.setattr(tester, 'test_by_value', check_candidates)
    reader = FilterRecordBatchReader(_Batches([batch]), _normalize_filter(predicate, []))
    result = reader.read_arrow_batch()
    assert ([] if result is None else result.column('ts').cast(pa.int64()).to_pylist()) == expected
    reader.close()


def test_row_filter_ignores_unreferenced_timestamp(timestamp_batch, monkeypatch):
    predicate = Predicate('like', 1, 'name', ['k%p'])
    reader = FilterRecordBatchReader(_Batches([timestamp_batch]), predicate)

    def unexpected_copy(*args):
        pytest.fail('A projected timestamp outside the predicate should not cause a predicate copy')

    monkeypatch.setattr(Predicate, 'new_literals', unexpected_copy)
    assert reader.read_arrow_batch().column('id').to_pylist() == [1, 2, 4]
    reader.close()


@pytest.mark.parametrize('unit,method,literals,expected', [
    ('ns', 'equal', [datetime(1970, 1, 1)], [0]),
    ('us', 'isNotNull', [], [0, 1]),
])
def test_row_filter_timestamp_keeps_indexed_row_access(monkeypatch, unit, method, literals, expected):
    class IndexedRow(tuple):
        def __iter__(self):
            pytest.fail('Timestamp filtering should only access the fields used by the predicate')

    batch = pa.RecordBatch.from_arrays([
        pa.array(['keep'] * 3), pa.array([0, 1, None], type=pa.timestamp(unit)),
    ], ['name', 'ts'])
    predicate = Predicate('and', None, None, [
        Predicate('like', 0, 'name', ['k%p']), Predicate(method, 1, 'ts', literals),
    ])
    reader = FilterRecordBatchReader(_Batches([batch]), predicate)
    monkeypatch.setattr(reader, '_iter_df_rows', lambda df: map(IndexedRow, df.rows()))
    assert reader.read_arrow_batch().column('ts').cast(pa.int64()).to_pylist() == expected
    reader.close()
