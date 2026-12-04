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

import unittest
from decimal import Decimal
from unittest.mock import patch

import pyarrow as pa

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
