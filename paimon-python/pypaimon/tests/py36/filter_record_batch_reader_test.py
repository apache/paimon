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
from decimal import Decimal
from unittest.mock import patch

import polars
import pyarrow as pa
from parameterized import parameterized

from pypaimon.common.predicate import Predicate
from pypaimon.execution.python.read.reader.filter_record_batch_reader import (FilterRecordBatchReader)
from pypaimon.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.schema.data_types import AtomicType, DataField


class _Batches(RecordBatchReader):
    def __init__(self, batches):
        self.batches = iter(batches)

    def read_arrow_batch(self, start_idx=None, end_idx=None):
        return next(self.batches, None)

    def close(self):
        pass


class FilterRecordBatchReaderTest(unittest.TestCase):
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
