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

import math
import os
import random
import shutil
import tempfile
import unittest
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pytest
import pyarrow.dataset as ds
from dateutil.tz import gettz

from pypaimon import CatalogFactory, Schema
from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, PyarrowFieldParser
from pypaimon.table.row.binary_row import BinaryRow
from pypaimon.table.row.generic_row import GenericRow, GenericRowDeserializer, GenericRowSerializer
from pypaimon.table.row.offset_row import OffsetRow
from pypaimon.table.row.projected_row import ProjectedRow


def _filter_array(predicate, column):
    from pypaimon.execution.python.read.reader.filter_record_batch_reader import FilterRecordBatchReader
    from pypaimon.read.reader.iface.record_batch_reader import EmptyRecordBatchReader

    batch = pa.RecordBatch.from_arrays([pa.array(range(len(column))), column], names=['id', predicate.field])
    reader = FilterRecordBatchReader(EmptyRecordBatchReader(), predicate)
    result = reader._filter_batch(batch)
    return [] if result is None else result.column(0).to_pylist()


@pytest.mark.parametrize('element,stored,candidate,expected', [
    ('STRING', 'vip', 'vip', True), ('VARCHAR(9)', 'VIP', 'vip', False),
    ('BOOLEAN', True, False, False), ('TINYINT', -1, -1, True),
    ('SMALLINT', 1234, 1234, True), ('INT', 42, 42, True),
    ('BIGINT', 2 ** 60 + 1, 2 ** 60, False),
    ('VARBINARY(8)', b'vip', bytearray(b'vip'), True),
    ('DECIMAL(6,2)', Decimal('2.40'), Decimal('2.400'), True),
    ('DECIMAL(6,2)', Decimal('2.40'), Decimal('2.401'), False),
    ('FLOAT', 0.1, 0.1, True), ('FLOAT', float('inf'), 1e40, True),
    ('DOUBLE', float('nan'), float('nan'), True), ('DOUBLE', -0.0, 0, False),
    ('DATE', date(2024, 2, 29), date(2024, 2, 29), True),
    ('TIME(3)', time(10, 20, 30, 123000), time(10, 20, 30, 123001), False),
    ('TIMESTAMP(6)', datetime(2024, 2, 29, 12, 30, 0, 123456), datetime(2024, 2, 29, 12, 30, 0, 123456), True),
    ('TIMESTAMP(6)', datetime(2024, 2, 29, 12), datetime(2024, 2, 29, 13), False),
    ('TIMESTAMP_LTZ(6)', datetime(2024, 2, 29, tzinfo=timezone.utc),
     datetime(2024, 2, 29, tzinfo=timezone.utc), True),
    ('TIMESTAMP_LTZ(6)', datetime(2024, 2, 29, tzinfo=timezone.utc),
     datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=1))), False),
    ('TIMESTAMP_LTZ(6)', datetime(2024, 2, 29, tzinfo=timezone.utc),
     datetime(9999, 12, 31, 23, 59, tzinfo=timezone(timedelta(hours=-1))), False),
])
def test_array_element_equality(element, stored, candidate, expected):
    field = DataField(0, 'a', ArrayType(True, AtomicType(element)))
    pb = PredicateBuilder([field])
    column = pa.array([[None], [stored, None], None, [], [stored]], type=PyarrowFieldParser.from_paimon_type(
        field.type)).slice(1, 3)
    for pred in (pb.array_contains('a', candidate), pb.arrays_overlap('a', [None, candidate]),
                 pb.array_contains_all('a', [candidate, candidate])):
        assert _filter_array(pred, column) == ([0] if expected else [])
        assert pred.test(OffsetRow(([stored, None],), 0, 1)) == expected
        assert pred.test_by_simple_stats(None, 3)


@pytest.mark.parametrize('arrow_literal', [False, True])
def test_array_timestamp_ltz_repeated_local_time(arrow_literal):
    local = [datetime(2024, 11, 3, 1, 30, tzinfo=gettz('America/New_York'), fold=fold)
             for fold in (0, 1)]
    utc = [datetime(2024, 11, 3, hour, 30, tzinfo=timezone.utc) for hour in (5, 6)]
    timestamp_type = pa.timestamp('us', 'UTC')
    column = pa.array([[utc[0]], [utc[1]], utc, None, []], type=pa.list_(timestamp_type))
    pb = PredicateBuilder([DataField(0, 'a', ArrayType(True, AtomicType('TIMESTAMP_LTZ(6)')))])
    candidates = [pa.scalar(value, type=timestamp_type) if arrow_literal else value for value in local]
    for fold, candidate in enumerate(candidates):
        for pred in (pb.array_contains('a', candidate), pb.arrays_overlap('a', [candidate]),
                     pb.array_contains_all('a', [candidate])):
            assert _filter_array(pred, column) == [fold, 2]
            assert pred.test(OffsetRow(([local[fold]],), 0, 1))
            assert not pred.test(OffsetRow(([local[1 - fold]],), 0, 1))
    assert _filter_array(pb.array_contains_all('a', candidates), column) == [2]


def test_array_builder_validation_and_rebinding():
    ints = ArrayType(True, AtomicType('INT'))
    builder = PredicateBuilder([DataField(0, 'a', ints), DataField(1, 's', AtomicType('STRING')),
                                DataField(2, 'nested', ArrayType(True, ints))])
    for field, literal in [('missing', 1), ('s', 'v'), ('nested', [1]), ('a', True), ('a', '1')]:
        with pytest.raises(ValueError, match=field):
            builder.array_contains(field, literal)
    with pytest.raises(TypeError):
        builder.arrays_overlap('a', '123')
    candidates = [1]
    pred = builder.array_contains_all('a', candidates)
    candidates.append(2)
    row = OffsetRow((None, [1]), 0, 2)
    assert pred.to_arrow() is None
    assert builder.or_predicates([pred, builder.equal('s', 'x')]).to_arrow() is None
    assert pred.new_index(1).test(row)
    assert not pred.new_literals([2]).new_index(1).test(row)
    floats = PredicateBuilder([DataField(0, 'a', ArrayType(True, AtomicType('FLOAT')))])
    column = pa.array([[0.1], [0.2]], type=pa.list_(pa.float32()))
    assert _filter_array(floats.array_contains('a', 0.2).new_literals([0.1]), column) == [0]
    for pred in (builder.array_contains('a', None), builder.arrays_overlap('a', []),
                 builder.array_contains_all('a', [None])):
        assert not pred.new_index(1).test(row)


def _check_filtered_result(read_builder, expected_df):
    scan = read_builder.new_scan()
    read = read_builder.new_read()
    actual_df = read.to_pandas(scan.plan().splits())
    pd.testing.assert_frame_equal(
        actual_df.reset_index(drop=True), expected_df.reset_index(drop=True))


def _random_format():
    return random.choice(['parquet', 'avro', 'orc'])


@pytest.mark.parametrize('value', [True, False])
def test_constant_predicate(value):
    from pypaimon.read.push_down_utils import predicate_field_names

    pred = PredicateBuilder.always_true() if value else PredicateBuilder.always_false()
    assert predicate_field_names(pred) == set()
    assert pred.test(GenericRow([], [])) is value
    assert pred.test_by_simple_stats(SimpleStats.empty_stats(), 3) is value
    data = pa.table({'id': [1, 2, None]})
    assert ds.dataset(data).to_table(filter=pred.to_arrow()).num_rows == (3 if value else 0)


@pytest.mark.parametrize('method,value,expected', [
    ('and', True, None), ('and', False, False),
    ('or', False, None), ('or', True, True),
])
@pytest.mark.parametrize('reverse', [False, True])
def test_combine_constant_predicates(method, value, expected, reverse):
    fields = [DataField(0, 'id', AtomicType('INT'))]
    pb = PredicateBuilder(fields)
    constant = pb.always_true() if value else pb.always_false()
    equal = pb.equal('id', 2)
    children = [equal, constant] if reverse else [constant, equal]
    original = list(children)
    combine = pb.and_predicates if method == 'and' else pb.or_predicates
    predicate = combine(children)
    if expected is None:
        assert predicate is equal
        assert [predicate.test(GenericRow([i], fields)) for i in (1, 2)] == [False, True]
    else:
        assert predicate.constant_value() is expected
        assert predicate.test(None) is expected
    assert children == original


@pytest.mark.parametrize('method,value', [('and', True), ('or', False)])
def test_combine_constant_predicates_preserves_children(method, value):
    pb = PredicateBuilder([DataField(0, 'id', AtomicType('INT'))])
    combine = pb.and_predicates if method == 'and' else pb.or_predicates
    constant = pb.always_true() if value else pb.always_false()
    first, second = pb.equal('id', 1), pb.equal('id', 2)
    children = [constant, first, constant, second]
    predicate = combine(children)
    assert predicate.method == method
    assert predicate.literals == [first, second]
    assert predicate.literals[0] is first
    assert predicate.literals[1] is second
    assert children == [constant, first, constant, second]
    assert combine([]) is None
    assert combine([first]) is first
    assert combine([constant]).constant_value() is value
    assert combine([constant, constant]).constant_value() is value
    assert combine([pb.always_true(), pb.always_false()]).constant_value() is (not value)


@pytest.mark.parametrize('data_type', ['FLOAT', 'DOUBLE'])
@pytest.mark.parametrize('method,arity,finite_result', [
    ('equal', 1, True), ('notEqual', 1, False),
    ('lessThan', 1, False), ('lessOrEqual', 1, True),
    ('greaterThan', 1, False), ('greaterOrEqual', 1, True),
    ('in', 2, True), ('notIn', 2, False),
    ('between', 2, True), ('notBetween', 2, False),
])
def test_by_simple_stats_with_nan(data_type, method, arity, finite_result):
    fields = [DataField(0, 'd', AtomicType(data_type))]
    cases = [([-0.0, -0.0] + [0.0] * arity, finite_result),
             ([float('nan')] * (arity + 2), True)]
    for index in range(arity + 2):
        values = [0.0, 1.0] + [0.0] * arity
        values[index] = float('nan')
        cases.append((values, True))
    for values, expected in cases:
        min_row, max_row = (
            BinaryRow(GenericRowSerializer.to_bytes(GenericRow([v], fields)), fields) for v in values[:2])
        stats = SimpleStats(min_row, max_row, [0])
        predicate = Predicate(method, 0, 'd', values[2:])
        assert predicate.test_by_simple_stats(stats, 1) == expected, values


@pytest.mark.python_plan
@pytest.mark.parametrize('upper_bound', [3.0, float('nan')])
def test_append_read_with_nan_stats(tmp_path, upper_bound):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', False)
    pa_schema = pa.schema([('d', pa.float64())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa_schema, options={'file.format': 'avro', 'metadata.stats-mode': 'full'}), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    write, commit = builder.new_write(), builder.new_commit()
    try:
        write.write_arrow(pa.Table.from_pydict({'d': [1.0, float('nan'), 3.0]}, schema=pa_schema))
        messages = write.prepare_commit()
        # Java's full stats collector includes NaN as the maximum.
        # A collector that ignores NaN records the finite upper bound instead.
        messages[0].new_files[0].value_stats = SimpleStats(
            GenericRow([1.0], table.fields), GenericRow([upper_bound], table.fields), [0])
        commit.commit(messages)
    finally:
        write.close()
        commit.close()

    read = table.new_read_builder()
    read.with_filter(read.new_predicate_builder().greater_than('d', 2.0))
    splits = read.new_scan().plan().splits()
    assert len(splits) == 1
    assert read.new_read().to_arrow(splits).column('d').to_pylist() == [3.0]

    read.with_filter(read.new_predicate_builder().is_nan('d'))
    splits = read.new_scan().plan().splits()
    assert sum(len(split.files) for split in splits) == 1
    values = read.new_read().to_arrow(splits).column('d').to_pylist()
    assert len(values) == 1 and math.isnan(values[0])


@pytest.mark.parametrize('mode,score_type', [
    ('append', pa.float32()), ('pk', pa.float64()), ('data-evolution', pa.float64())])
def test_not_like_and_is_nan_read(tmp_path, mode, score_type):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', False)
    schema = pa.schema([('id', pa.int64()), ('name', pa.string()), ('score', score_type)])
    options = {'file.format': 'parquet', 'metadata.stats-mode': 'full'}
    if mode == 'pk':
        options['bucket'] = '1'
    elif mode == 'data-evolution':
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, primary_keys=['id'] if mode == 'pk' else [], options=options), False)
    table = catalog.get_table('default.t')
    current = pa.Table.from_pydict({
        'id': [1, 2, 3, 4], 'name': ['pro-1', 'misc', None, 'pro-\n'],
        'score': [float('nan'), None, 0.0, float('inf')]}, schema=schema)
    batches = [current]
    if mode != 'append':
        # Both predicates change for id 1 when its latest values replace this row.
        previous = pa.Table.from_pydict({'id': [1], 'name': ['old'], 'score': [1.0]}, schema=schema)
        batches = [pa.concat_tables([previous, current.slice(1)])]
        if mode == 'pk':
            batches.append(current.slice(0, 1))
    for batch in batches:
        builder = table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(batch)
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()
    if mode == 'data-evolution':
        builder = table.new_batch_write_builder()
        commit = builder.new_commit()
        try:
            update = builder.new_update().with_update_type(['name', 'score'])
            row = current.slice(0, 1).select(['name', 'score']).append_column('_ROW_ID', pa.array([0]))
            commit.commit(update.update_by_arrow_with_row_id(row))
        finally:
            commit.close()

    pb = table.new_read_builder().new_predicate_builder()
    not_like, is_nan = pb.not_like('name', 'pro-%'), pb.is_nan('score')
    all_splits = table.new_read_builder().new_scan().plan().splits()
    for predicate, ids in [
            (not_like, [2]), ("name NOT LIKE 'pro-%'", [2]), (is_nan, [1]),
            (pb.is_null('score'), [2]), (pb.is_nan('name'), []),
            (pb.or_predicates([not_like, is_nan]), [1, 2]),
            (pb.and_predicates([not_like, is_nan]), [])]:
        builder = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        splits = builder.new_scan().plan().splits()
        if mode == 'append' and ids:
            assert sum(len(split.files) for split in splits) == 1
        assert sorted(builder.new_read().to_arrow(splits).column('id').to_pylist()) == ids
        assert sorted(row.get_field(0) for row in builder.new_read().to_iterator(all_splits)) == ids


@pytest.mark.parametrize('data_type', [pa.int8(), pa.int16(), pa.int32(), pa.int64()])
@pytest.mark.parametrize('method', [
    'equal', 'notEqual', 'lessThan', 'lessOrEqual', 'greaterThan', 'greaterOrEqual',
    'in', 'notIn', 'between', 'notBetween',
])
def test_integer_arrow_filter_with_wide_literals(data_type, method):
    minimum = -(2 ** (data_type.bit_width - 1))
    maximum = 2 ** (data_type.bit_width - 1) - 1
    values = [minimum, 0, 1, maximum, None]
    table = pa.table({'n': pa.array(values, type=data_type), 'id': range(len(values))})
    for value in [0, minimum, maximum, 2 ** 63, -2 ** 63 - 1, 2 ** 100, -2 ** 100, None]:
        cases = [[value]]
        if method in ('in', 'notIn'):
            cases += [[1, value], [None, value], []]
        elif method in ('between', 'notBetween'):
            cases = [[0, value], [value, 1], [None, value], [value, None]]
        for literals in cases:
            predicate = Predicate(method, 0, 'n', literals)
            expected = [index for index, value in enumerate(values)
                        if predicate.test(OffsetRow([value], 0, 1))]
            actual = ds.dataset(table).to_table(filter=predicate.to_arrow(table.schema))
            assert actual.column('id').to_pylist() == expected, (data_type, method, literals)


def test_wide_integer_membership_rejects_boolean_literal():
    predicate = Predicate('in', 0, 'n', [True, 2 ** 63])
    with pytest.raises(pa.ArrowInvalid):
        predicate.to_arrow(pa.schema([('n', pa.int64())]))


@pytest.mark.python_plan
@pytest.mark.python_read
@pytest.mark.python_write
@pytest.mark.parametrize('source', ['equal-sdk', 'equal-sql', 'like-sdk', 'like-sql'])
@pytest.mark.parametrize('combine', ['and', 'or'])
def test_append_numeric_compound_filters(tmp_path, source, combine):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', False)
    data = pa.table({
        'id': [1, 2, 3, 4, 5], 'name': ['hit', 'hit', 'miss', None, 'miss'],
        'n': pa.array([1, 2, 1, None, 3], type=pa.int32()),
    })
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        data.schema, options={'file.format': 'parquet', 'metadata.stats-mode': 'full'}), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    write, commit = builder.new_write(), builder.new_commit()
    try:
        write.write_arrow(data)
        commit.commit(write.prepare_commit())
    finally:
        write.close()
        commit.close()

    pb = table.new_read_builder().new_predicate_builder()
    first = pb.equal('name', 'hit') if source.startswith('equal') else pb.like('name', 'hit')
    first_sql = "name = 'hit'" if source.startswith('equal') else "name LIKE 'hit'"
    for companion, sql, expected_and, expected_or in [
        (None, None, [1, 2], [1, 2]),
        (pb.less_than('n', 2 ** 63), 'n < 9223372036854775808', [1, 2], [1, 2, 3, 5]),
        (pb.is_in('n', [1, 2 ** 63]), 'n IN (1, 9223372036854775808)', [1], [1, 2, 3]),
    ]:
        if source.endswith('sql'):
            predicate = first_sql if companion is None else '{} {} {}'.format(first_sql, combine, sql)
        else:
            predicate = first if companion is None else getattr(pb, combine + '_predicates')([first, companion])
        read = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        result = read.new_read().to_arrow(read.new_scan().plan().splits())
        assert result.schema.names == ['id']
        assert sorted(result.column('id').to_pylist()) == (expected_and if combine == 'and' else expected_or)


class PredicateTest(unittest.TestCase):

    def test_large_boolean_arrow_expression_is_balanced(self):
        class Expression:
            def __init__(self, depth=1):
                self.depth = depth

            def __or__(self, other):
                return Expression(max(self.depth, other.depth) + 1)

        predicates = []
        for _ in range(2000):
            predicate = Predicate('equal', 0, 'id', [1])
            predicate.to_arrow = lambda: Expression()
            predicates.append(predicate)

        expression = Predicate(
            'or', None, None, predicates,
        ).to_arrow()

        self.assertLessEqual(expression.depth, 12)

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        cls.catalog = CatalogFactory.create({'warehouse': cls.warehouse})
        cls.catalog.create_database('default', False)
        pa_schema = pa.schema([
            ('f0', pa.int64()),
            ('f1', pa.string()),
        ])
        cls.catalog.create_table('default.test_append', Schema.from_pyarrow_schema(
            pa_schema, options={'file.format': _random_format(), 'metadata.stats-mode': 'full'}), False)
        cls.catalog.create_table('default.test_pk', Schema.from_pyarrow_schema(
            pa_schema, primary_keys=['f0'], options={'bucket': '1', 'file.format': _random_format()}), False)

        df = pd.DataFrame({
            'f0': [1, 2, 3, 4, 5],
            'f1': ['abc', 'abbc', 'bc', 'd', None],
        })

        append_table = cls.catalog.get_table('default.test_append')
        write_builder = append_table.new_batch_write_builder()
        write = write_builder.new_write()
        commit = write_builder.new_commit()
        write.write_pandas(df)
        commit.commit(write.prepare_commit())
        write.close()
        commit.close()

        pk_table = cls.catalog.get_table('default.test_pk')
        write_builder = pk_table.new_batch_write_builder()
        write = write_builder.new_write()
        commit = write_builder.new_commit()
        write.write_pandas(df)
        commit.commit(write.prepare_commit())
        write.close()
        commit.close()

        cls.df = df

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def test_wrong_field_name(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        with self.assertRaises(ValueError) as e:
            predicate_builder.equal('f2', 'a')
        self.assertEqual(str(e.exception), "The field f2 is not in field list ['f0', 'f1'].")

    def test_constant_reader_on_unfiltered_splits(self):
        for name in ('default.test_append', 'default.test_pk'):
            table = self.catalog.get_table(name)
            for columns in (['f1'], []):
                rb = table.new_read_builder().with_projection(columns)
                splits = rb.new_scan().plan().splits()
                self.assertTrue(splits)
                expected = rb.new_read().to_arrow(splits)
                expected_rows = sum(1 for _ in rb.new_read().to_iterator(splits))
                for predicate, value in ((PredicateBuilder.always_true(), True),
                                         (PredicateBuilder.always_false(), False),
                                         ('FALSE OR FALSE', False),
                                         ('f0 = 2 AND FALSE', False),
                                         ('f0 = 2 OR TRUE', True)):
                    read = rb.with_filter(predicate).new_read()
                    planned = rb.new_scan().plan().splits()
                    result = expected if value else expected.slice(0, 0)
                    self.assertTrue(read.to_arrow(planned).equals(result))
                    self.assertTrue(read.to_arrow(splits).equals(result))
                    self.assertEqual(sum(1 for _ in read.to_iterator(splits)), expected_rows if value else 0)
                    batches = read.to_arrow_batch_reader(splits)
                    self.assertTrue(batches.read_all().equals(result))

    def test_exclude_predicate_with_fields(self):
        from pypaimon.read.push_down_utils import exclude_predicate_with_fields
        pb = self.catalog.get_table('default.test_append').new_read_builder().new_predicate_builder()
        f0 = pb.is_null('f0')
        f1 = pb.is_null('f1')

        self.assertIsNone(exclude_predicate_with_fields(f0, {'f0'}))
        self.assertIs(exclude_predicate_with_fields(f1, {'f0'}), f1)
        self.assertIs(exclude_predicate_with_fields(pb.and_predicates([f0, f1]), {'f0'}), f1)
        self.assertIsNone(exclude_predicate_with_fields(pb.or_predicates([f0, f1]), {'f0'}))

    def test_append_with_duplicate(self):
        pa_schema = pa.schema([
            ('f0', pa.int64()),
            ('f1', pa.string()),
        ])
        self.catalog.create_table('default.test_append_with_duplicate', Schema.from_pyarrow_schema(pa_schema), False)

        df = pd.DataFrame({
            'f0': [1, 1, 2, 2],
            'f1': ['a', 'b', 'c', 'd'],
        })

        table = self.catalog.get_table('default.test_append_with_duplicate')
        write_builder = table.new_batch_write_builder()
        write = write_builder.new_write()
        commit = write_builder.new_commit()
        write.write_pandas(df)
        commit.commit(write.prepare_commit())
        write.close()
        commit.close()

        predicate_builder = table.new_read_builder().new_predicate_builder()

        predicate = predicate_builder.equal('f0', 1)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[0:1])

        predicate = predicate_builder.equal('f0', 0)
        read_builder = table.new_read_builder().with_filter(predicate)
        scan = read_builder.new_scan()
        read = read_builder.new_read()
        actual_df = read.to_pandas(scan.plan().splits())
        self.assertEqual(len(actual_df), 0)

    def test_all_field_types_with_equal(self):
        pa_schema = pa.schema([
            # int
            ('_tinyint', pa.int8()),
            ('_smallint', pa.int16()),
            ('_int', pa.int32()),
            ('_bigint', pa.int64()),
            # float
            ('_float16', pa.float32()),  # NOTE: cannot write pa.float16() data into Paimon
            ('_float32', pa.float32()),
            ('_double', pa.float64()),
            # string
            ('_string', pa.string()),
            # bool
            ('_boolean', pa.bool_())
        ])
        self.catalog.create_table('default.test_all_field_types',
                                  Schema.from_pyarrow_schema(pa_schema, options={'file.format': _random_format()}),
                                  False)
        table = self.catalog.get_table('default.test_all_field_types')
        write_builder = table.new_batch_write_builder()
        write = write_builder.new_write()
        commit = write_builder.new_commit()

        df = pd.DataFrame({
            '_tinyint': pd.Series([1, 2], dtype='int8'),
            '_smallint': pd.Series([10, 20], dtype='int16'),
            '_int': pd.Series([100, 200], dtype='int32'),
            '_bigint': pd.Series([1000, 2000], dtype='int64'),
            '_float16': pd.Series([1.0, 2.0], dtype='float16'),
            '_float32': pd.Series([1.00, 2.00], dtype='float32'),
            '_double': pd.Series([1.000, 2.000], dtype='double'),
            '_string': pd.Series(['A', 'B'], dtype='object'),
            '_boolean': [True, False]
        })
        record_batch = pa.RecordBatch.from_pandas(df, schema=pa_schema)
        # prepare for assertion
        df['_float16'] = df['_float16'].astype('float32')

        write.write_arrow_batch(record_batch)
        commit.commit(write.prepare_commit())
        write.close()
        commit.close()

        predicate_builder = table.new_read_builder().new_predicate_builder()

        predicate = predicate_builder.equal('_tinyint', 1)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[0]])

        predicate = predicate_builder.equal('_smallint', 20)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[1]])

        predicate = predicate_builder.equal('_int', 100)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[0]])

        predicate = predicate_builder.equal('_bigint', 2000)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[1]])

        predicate = predicate_builder.equal('_float16', 1.0)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[0]])

        predicate = predicate_builder.equal('_float32', 2.00)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[1]])

        predicate = predicate_builder.equal('_double', 1.000)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[0]])

        predicate = predicate_builder.equal('_string', 'B')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[1]])

        predicate = predicate_builder.equal('_boolean', True)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), df.loc[[0]])

    def test_equal_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.equal('f0', 1)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[0]])

    def test_not_equal_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.not_equal('f0', 1)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[1:4])

    def test_not_equal_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.not_equal('f0', 1)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[1:4])

    def test_less_than_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.less_than('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:1])

    def test_less_than_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.less_than('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:1])

    def test_less_or_equal_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.less_or_equal('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:2])

    def test_less_or_equal_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.less_or_equal('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:2])

    def test_greater_than_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.greater_than('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[3:4])

    def test_greater_than_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.greater_than('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[3:4])

    def test_greater_or_equal_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.greater_or_equal('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[2:4])

    def test_greater_or_equal_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.greater_or_equal('f0', 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[2:4])

    def test_is_null_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_null('f1')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[4]])

    def test_is_null_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_null('f1')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[4]])

    def test_is_not_null_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_not_null('f1')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:3])

    def test_is_not_null_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_not_null('f1')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:3])

    def test_startswith_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.startswith('f1', 'ab')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:1])

    def test_startswith_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.startswith('f1', 'ab')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:1])

    def test_endswith_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.endswith('f1', 'bc')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:2])

    def test_endswith_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.endswith('f1', 'bc')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:2])

    def test_contains_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.contains('f1', 'bb')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[1]])

    def test_contains_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.contains('f1', 'bb')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[1]])

    def test_is_in_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_in('f0', [1, 2])
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:1])

    def test_is_in_with_null_literal_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()

        predicate = predicate_builder.is_in('f1', [None])
        _check_filtered_result(
            table.new_read_builder().with_filter(predicate), self.df.iloc[0:0])

        predicate = predicate_builder.is_in('f1', ['abc', None])
        _check_filtered_result(
            table.new_read_builder().with_filter(predicate), self.df.loc[[0]])

    def test_is_in_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_in('f1', ['abc', 'd'])
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[0, 3]])

    def test_is_not_in_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_not_in('f0', [1, 2])
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[2:4])

    def test_is_not_in_with_null_literal_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_not_in('f1', ['abc', None])
        _check_filtered_result(
            table.new_read_builder().with_filter(predicate), self.df.iloc[0:0])

    def test_is_not_in_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.is_not_in('f1', ['abc', 'abbc'])
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[2, 3]])

    def test_between_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.between('f0', 1, 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:2])

    def test_between_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.between('f0', 1, 3)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:2])

    def test_not_between_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.not_between('f0', 2, 4)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[0, 4]])

    def test_not_between_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.not_between('f0', 2, 4)
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[0, 4]])

    def test_like_append(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.like('f1', 'ab%')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:1])

    @pytest.mark.python_plan
    def test_like_prefix_file_pruning(self):
        schema = pa.schema([('dt', pa.string()), ('id', pa.int32()), ('name', pa.string())])
        self.catalog.create_table('default.like_prefix', Schema.from_pyarrow_schema(
            schema, partition_keys=['dt'], options={
                'file.format': 'parquet', 'write-only': 'true',
                'scan.native-plan.enabled': 'false', 'read.native.enabled': 'false',
            }), False)
        table = self.catalog.get_table('default.like_prefix')
        for dt, ids, names in [
            ('A', [1, 2, 3, 4], ['pro-1', 'pro-2', 'free-3', None]),
            ('A', [5, 6], ['misc-5', 'misc-6']),
            ('B', [7, 8], ['pro-7', 'pro-8']),
        ]:
            builder = table.new_batch_write_builder()
            write, commit = builder.new_write(), builder.new_commit()
            try:
                write.write_arrow(pa.table({'dt': [dt] * len(ids), 'id': ids, 'name': names}, schema=schema))
                commit.commit(write.prepare_commit())
            finally:
                write.close()
                commit.close()

        splits = table.new_read_builder().new_scan().plan().splits()
        self.assertEqual(sum(len(split.files) for split in splits), 3)
        pb = table.new_read_builder().new_predicate_builder()
        for condition in ("name LIKE 'pro-%'", pb.like('name', 'pro-%'), pb.startswith('name', 'pro-')):
            with self.subTest(condition=condition):
                read = table.new_read_builder().with_filter(condition).with_projection(['id'])
                splits = read.new_scan().plan().splits()
                self.assertEqual(sum(len(split.files) for split in splits), 2)
                ids = read.new_read().to_arrow(splits).column('id').to_pylist()
                self.assertEqual(sorted(ids), [1, 2, 7, 8])

    def test_like_operand_types(self):
        for type_name, pattern, method, literal in [
            ('CHAR(8)', 'a\n%', 'startsWith', 'a\n'), ('VARCHAR(20)', '%x', 'endsWith', 'x'),
            ('INT', '42', 'like', '42'), ('INT', '4%', 'like', '4%'),
            ('STRING', 42, 'like', 42), ('STRING', b'a', 'like', b'a'), ('STRING', None, 'like', None),
        ]:
            builder = PredicateBuilder([DataField(0, 'v', AtomicType(type_name, nullable=False))])
            with self.subTest(type_name=type_name, pattern=pattern):
                self.assertEqual(builder.like('v', pattern), Predicate(method, 0, 'v', [literal]))

    def test_not_like_patterns(self):
        table = self.catalog.get_table('default.test_append')
        pb = table.new_read_builder().new_predicate_builder()
        for value, pattern, expected in [
                ('', '', False), ('a', '', True), ('\n', '_', False),
                ('x%_', r'x\%\_', False), ('xab', r'x\%\_', True),
                (None, '%', False), ('misc', None, False), (42, 'pro-%', False)]:
            with self.subTest(value=value, pattern=pattern):
                predicate = pb.not_like('f1', pattern)
                self.assertEqual(predicate.test(GenericRow([1, value], table.fields)), expected)
        with self.assertRaisesRegex(ValueError, 'Invalid escape sequence'):
            pb.not_like('f1', r'x\q').test(GenericRow([1, 'xq'], table.fields))

    def test_is_nan_values(self):
        fields = [DataField(0, 'score', AtomicType('DOUBLE'))]
        predicate = Predicate('isNaN', 0, 'score')
        for value in (None, 0.0, float('-inf'), float('inf'), 'NaN'):
            with self.subTest(value=value):
                self.assertFalse(predicate.test(GenericRow([value], fields)))
        self.assertTrue(predicate.test(GenericRow([float('nan')], fields)))

    def test_like_pk(self):
        table = self.catalog.get_table('default.test_pk')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.like('f1', '%bc')
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[0:2])

    @pytest.mark.python_plan
    def test_like_newline_pk_merge(self):
        pa_schema = pa.schema([('f0', pa.int64()), ('f1', pa.string())])
        self.catalog.create_table('default.test_like_newline', Schema.from_pyarrow_schema(
            pa_schema, primary_keys=['f0'], options={
                'bucket': '1', 'file.format': 'parquet',
                'scan.native-plan.enabled': 'false', 'read.native.enabled': 'false',
            }), False)
        table = self.catalog.get_table('default.test_like_newline')
        df = pd.DataFrame({
            'f0': [1, 2, 3, 4, 5],
            'f1': ['a\nc', 'abc', 'a\r\nc', 'ac', None],
        })
        # A second commit overlaps the first file and requires row-by-row filtering.
        for data in (df, df.loc[[0]]):
            builder = table.new_batch_write_builder()
            write, commit = builder.new_write(), builder.new_commit()
            try:
                write.write_pandas(data)
                commit.commit(write.prepare_commit())
            finally:
                write.close()
                commit.close()
            read_builder = table.new_read_builder()
            predicate = read_builder.new_predicate_builder().like('f1', 'a_c')
            _check_filtered_result(read_builder.with_filter(predicate), df.loc[[0, 1]])

    def test_null_literal_matches_nothing(self):
        pa_schema = pa.schema([('f0', pa.int64()), ('f1', pa.string())])
        # without stats no file is pruned, so the Arrow filter decides
        self.catalog.create_table('default.test_append_no_stats', Schema.from_pyarrow_schema(
            pa_schema, options={'metadata.stats-mode': 'none'}), False)
        # two commits to one bucket, so the read merges and filters row by row
        self.catalog.create_table('default.test_pk_merge', Schema.from_pyarrow_schema(
            pa_schema, primary_keys=['f0'], options={'bucket': '1'}), False)
        for table_name, dfs in (('default.test_append_no_stats', [self.df]),
                                ('default.test_pk_merge', [self.df, self.df.loc[[0]]])):
            table = self.catalog.get_table(table_name)
            for df in dfs:
                write_builder = table.new_batch_write_builder()
                write = write_builder.new_write()
                commit = write_builder.new_commit()
                write.write_pandas(df)
                commit.commit(write.prepare_commit())
                write.close()
                commit.close()

        for table_name in ('default.test_append', 'default.test_append_no_stats',
                           'default.test_pk', 'default.test_pk_merge'):
            table = self.catalog.get_table(table_name)
            predicate_builder = table.new_read_builder().new_predicate_builder()
            predicates = [
                predicate_builder.equal('f1', None),
                predicate_builder.not_equal('f1', None),
                predicate_builder.less_than('f1', None),
                predicate_builder.less_or_equal('f1', None),
                predicate_builder.greater_than('f1', None),
                predicate_builder.greater_or_equal('f1', None),
                predicate_builder.between('f1', None, 'b'),
                predicate_builder.not_between('f1', 'b', None),
                predicate_builder.startswith('f1', None),
                predicate_builder.endswith('f1', None),
                predicate_builder.contains('f1', None),
                predicate_builder.like('f1', None),
            ]
            for predicate in predicates:
                with self.subTest(table=table_name, method=predicate.method):
                    _check_filtered_result(
                        table.new_read_builder().with_filter(predicate), self.df.iloc[0:0])

    def test_null_literal_by_value_stats_and_arrow(self):
        fields = [DataField(0, 'f0', 'STRING')]
        record = GenericRow(['None'], fields)
        stats = SimpleStats(
            min_values=GenericRow(['a'], fields),
            max_values=GenericRow(['z'], fields),
            null_counts=[0],
        )
        batch = pa.table({'f0': ['None', 'a', 'z', None]})
        for method, literals in (('equal', [None]), ('notEqual', [None]), ('lessThan', [None]),
                                 ('lessOrEqual', [None]), ('greaterThan', [None]),
                                 ('greaterOrEqual', [None]), ('between', [None, 'z']),
                                 ('notBetween', ['a', None]), ('startsWith', [None]),
                                 ('endsWith', [None]), ('contains', [None]), ('like', [None])):
            predicate = Predicate(method=method, index=0, field='f0', literals=literals)
            with self.subTest(method=method):
                # like must not read a null pattern as the string 'None'
                self.assertFalse(predicate.test(record))
                self.assertFalse(predicate.test_by_simple_stats(stats, 10))
                self.assertEqual(0, ds.dataset(batch).to_table(
                    filter=predicate.to_arrow(batch.schema)).num_rows)

    def test_and_predicates(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate1 = predicate_builder.greater_than('f0', 1)
        predicate2 = predicate_builder.startswith('f1', 'ab')
        predicate = predicate_builder.and_predicates([predicate1, predicate2])
        _check_filtered_result(table.new_read_builder().with_filter(predicate), self.df.loc[[1]])

    def test_or_predicates(self):
        table = self.catalog.get_table('default.test_append')
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate1 = predicate_builder.greater_than('f0', 3)
        predicate2 = predicate_builder.less_than('f0', 2)
        predicate = predicate_builder.or_predicates([predicate1, predicate2])
        _check_filtered_result(table.new_read_builder().with_filter(predicate),
                               self.df.loc[[0, 3, 4]])

    def test_is_null(self):
        stat_no_count = SimpleStats(
            min_values=GenericRow([], []),
            max_values=GenericRow([], []),
            null_counts=[None],
        )
        pred = Predicate(method="isNull", index=0, field="c", literals=None)
        self.assertTrue(
            pred.test_by_simple_stats(stat_no_count, 10),
            "isNull must keep file when null_count is missing",
        )
        # null_count == 0 -> can prune
        stat_zero = SimpleStats(
            min_values=GenericRow([], []),
            max_values=GenericRow([], []),
            null_counts=[0],
        )
        self.assertFalse(pred.test_by_simple_stats(stat_zero, 10))
        # null_count > 0 -> keep
        stat_positive = SimpleStats(
            min_values=GenericRow([], []),
            max_values=GenericRow([], []),
            null_counts=[3],
        )
        self.assertTrue(pred.test_by_simple_stats(stat_positive, 10))

    def test_by_simple_stats_with_incomplete_fields(self):
        fields = [DataField(0, 'f0', 'INT'), DataField(1, 'f1', 'INT')]
        predicate = Predicate(method='equal', index=1, field='f1', literals=[15])
        stats = [
            SimpleStats(
                min_values=GenericRow([1], fields[:1]),
                max_values=GenericRow([10, 20], fields),
                null_counts=[0, 0],
            ),
            SimpleStats(
                min_values=GenericRow([1, 2], fields),
                max_values=GenericRow([10], fields[:1]),
                null_counts=[0, 0],
            ),
            SimpleStats(
                min_values=GenericRow([1], fields[:1]),
                max_values=GenericRow([10], fields[:1]),
                null_counts=[0],
            ),
        ]

        for stat in stats:
            with self.subTest(stat=stat):
                self.assertTrue(predicate.test_by_simple_stats(stat, 10))

    def test_by_simple_stats_without_null_counts(self):
        fields = [DataField(0, 'f0', 'INT')]
        predicate = Predicate(method='equal', index=0, field='f0', literals=[20])
        for null_counts in (None, []):
            stat = SimpleStats(
                min_values=GenericRow([1], fields),
                max_values=GenericRow([10], fields),
                null_counts=null_counts,
            )
            with self.subTest(null_counts=null_counts):
                self.assertFalse(predicate.test_by_simple_stats(stat, 10))

    def test_by_simple_stats_with_invalid_index(self):
        fields = [DataField(0, 'f0', 'INT')]
        stat = SimpleStats(
            min_values=GenericRow([1], fields),
            max_values=GenericRow([10], fields),
            null_counts=[0],
        )
        for index in (None, -1):
            predicate = Predicate(
                method='equal', index=index, field='_ROW_ID', literals=[5])
            with self.subTest(index=index):
                self.assertTrue(predicate.test_by_simple_stats(stat, 10))

    def test_by_simple_stats_null_predicate_without_null_counts(self):
        fields = [DataField(0, 'f0', 'INT')]
        stat = SimpleStats(
            min_values=GenericRow([1], fields),
            max_values=GenericRow([10], fields),
            null_counts=None,
        )
        for method in ('isNull', 'isNotNull'):
            predicate = Predicate(method=method, index=0, field='f0')
            with self.subTest(method=method):
                self.assertTrue(predicate.test_by_simple_stats(stat, 10))

    def test_by_simple_stats_with_projected_rows(self):
        fields = [DataField(0, 'f0', 'INT'), DataField(1, 'f1', 'INT')]
        row = GenericRow([1, 2], fields)
        min_values = ProjectedRow.from_index_mapping([0]).replace_row(row)
        max_values = ProjectedRow.from_index_mapping([0]).replace_row(row)
        stat = SimpleStats(min_values, max_values, [0, 0])
        predicate = Predicate(method='equal', index=1, field='f1', literals=[2])

        self.assertEqual(len(min_values), 1)
        self.assertTrue(predicate.test_by_simple_stats(stat, 10))

    def test_filter_with_null_and_or(self):
        p_gt = Predicate(method='greaterThan', index=1, field='score', literals=[10])
        p_null = Predicate(method='isNull', index=1, field='score', literals=[])
        predicate = Predicate(method='or', index=None, field=None, literals=[p_gt, p_null])

        record_null = OffsetRow([1, None], 0, 2)  # id=1, score=None
        self.assertTrue(predicate.test(record_null))

        record_ok = OffsetRow([1, 15], 0, 2)
        self.assertTrue(predicate.test(record_ok))

        predicate_safe = Predicate(method='or', index=None, field=None, literals=[p_null, p_gt])
        self.assertTrue(predicate_safe.test(record_null))

    def test_like_pattern_matching(self):
        predicate = Predicate(method='like', index=0, field='name', literals=['a%c'])
        self.assertTrue(predicate.test(OffsetRow(['abc'], 0, 1)))
        self.assertTrue(predicate.test(OffsetRow(['aXYZc'], 0, 1)))
        self.assertFalse(predicate.test(OffsetRow(['aXYZd'], 0, 1)))

        underscore_pred = Predicate(method='like', index=0, field='name', literals=['a_c'])
        self.assertTrue(underscore_pred.test(OffsetRow(['abc'], 0, 1)))
        self.assertFalse(underscore_pred.test(OffsetRow(['aXYc'], 0, 1)))

    def test_like_single_character_wildcard_matches_line_terminators(self):
        predicate = Predicate(method='like', index=0, field='name', literals=['a_c'])
        for terminator in ('\n', '\r', '\u0085', '\u2028', '\u2029'):
            with self.subTest(terminator=terminator):
                self.assertTrue(predicate.test(OffsetRow(['a' + terminator + 'c'], 0, 1)))

        self.assertFalse(predicate.test(OffsetRow(['a\r\nc'], 0, 1)))
        two_characters = predicate.new_literals(['a__c'])
        self.assertTrue(two_characters.test(OffsetRow(['a\r\nc'], 0, 1)))
        escaped = predicate.new_literals([r'a\_c'])
        self.assertTrue(escaped.test(OffsetRow(['a_c'], 0, 1)))
        self.assertFalse(escaped.test(OffsetRow(['a\nc'], 0, 1)))

    def test_not_between_value(self):
        predicate = Predicate(method='notBetween', index=0, field='val', literals=[3, 7])
        self.assertTrue(predicate.test(OffsetRow([1], 0, 1)))
        self.assertTrue(predicate.test(OffsetRow([10], 0, 1)))
        self.assertFalse(predicate.test(OffsetRow([5], 0, 1)))
        self.assertFalse(predicate.test(OffsetRow([3], 0, 1)))
        self.assertFalse(predicate.test(OffsetRow([None], 0, 1)))

    def test_not_in_arrow_filter_excludes_nulls(self):
        predicate = Predicate(method='notIn', index=0, field='val', literals=[1, 2])
        table = pa.table({"val": [None, 1, 3]})
        scanner = ds.InMemoryDataset(table).scanner(filter=predicate.to_arrow())

        self.assertEqual(scanner.to_table().to_pydict(), {"val": [3]})

    def test_in_and_not_in_null_literal_semantics(self):
        table = pa.table({"val": [None, 1, 2]})

        in_predicate = Predicate(
            method='in', index=0, field='val', literals=[1, None])
        scanner = ds.InMemoryDataset(table).scanner(
            filter=in_predicate.to_arrow())
        self.assertEqual(scanner.to_table().to_pydict(), {"val": [1]})

        not_in_predicate = Predicate(
            method='notIn', index=0, field='val', literals=[1, None])
        scanner = ds.InMemoryDataset(table).scanner(
            filter=not_in_predicate.to_arrow())
        self.assertEqual(scanner.to_table().to_pydict(), {"val": []})
        self.assertFalse(not_in_predicate.test(OffsetRow([2], 0, 1)))

        fields = [DataField(0, 'val', 'INT')]
        stats = SimpleStats(
            min_values=GenericRow([1], fields),
            max_values=GenericRow([2], fields),
            null_counts=[0],
        )
        self.assertFalse(Predicate(
            method='in', index=0, field='val', literals=[None]
        ).test_by_simple_stats(stats, 2))
        self.assertFalse(not_in_predicate.test_by_simple_stats(stats, 2))

    @pytest.mark.python_plan
    def test_pk_reader_with_filter(self):
        pa_schema = pa.schema([
            pa.field('key1', pa.int32(), nullable=False),
            pa.field('key2', pa.string(), nullable=False),
            ('behavior', pa.string()),
            pa.field('dt1', pa.string(), nullable=False),
            pa.field('dt2', pa.int32(), nullable=False)
        ])
        schema = Schema.from_pyarrow_schema(pa_schema,
                                            partition_keys=['dt1', 'dt2'],
                                            primary_keys=['key1', 'key2'],
                                            options={'bucket': '1'})
        self.catalog.create_table('default.test_pk_filter', schema, False)
        table = self.catalog.get_table('default.test_pk_filter')

        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        data1 = {
            'key1': [1, 2, 3, 4],
            'key2': ['h', 'g', 'f', 'e'],
            'behavior': ['a', 'b', 'c', None],
            'dt1': ['p1', 'p1', 'p2', 'p1'],
            'dt2': [2, 2, 1, 2],
        }
        pa_table = pa.Table.from_pydict(data1, schema=pa_schema)
        table_write.write_arrow(pa_table)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        data1 = {
            'key1': [5, 2, 7, 8],
            'key2': ['d', 'g', 'b', 'a'],
            'behavior': ['e', 'b-new', 'g', 'h'],
            'dt1': ['p2', 'p1', 'p1', 'p2'],
            'dt2': [2, 2, 1, 2]
        }
        pa_table = pa.Table.from_pydict(data1, schema=pa_schema)
        table_write.write_arrow(pa_table)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        # test filter by partition
        predicate_builder = table.new_read_builder().new_predicate_builder()
        p1 = predicate_builder.startswith('dt1', "p1")
        p2 = predicate_builder.is_in('dt1', ["p2"])
        p3 = predicate_builder.or_predicates([p1, p2])
        p4 = predicate_builder.equal('dt2', 2)
        g1 = predicate_builder.and_predicates([p3, p4])
        # (dt1 startswith 'p1' or dt1 is_in ["p2"]) and dt2 == 2
        read_builder = table.new_read_builder().with_filter(g1)
        splits = read_builder.new_scan().plan().splits()
        self.assertEqual(len(splits), 2)
        self.assertEqual(splits[0].partition.to_dict()["dt2"], 2)
        self.assertEqual(splits[1].partition.to_dict()["dt2"], 2)

        # test filter by stats
        predicate_builder = table.new_read_builder().new_predicate_builder()
        p1 = predicate_builder.equal('key1', 7)
        p2 = predicate_builder.is_in('key2', ["e", "f"])
        p3 = predicate_builder.or_predicates([p1, p2])
        p4 = predicate_builder.greater_than('key1', 3)
        g1 = predicate_builder.and_predicates([p3, p4])
        # (key1 == 7 or key2 is_in ["e", "f"]) and key1 > 3
        read_builder = table.new_read_builder().with_filter(g1)
        splits = read_builder.new_scan().plan().splits()
        # initial splits meta:
        # p1, 2 -> 2g, 2g; 1e, 4h
        # p2, 1 -> 3f, 3f
        # p2, 2 -> 5a, 8d
        # p1, 1 -> 7b, 7b
        self.assertEqual(len(splits), 3)
        # expect to filter out `p1, 2 -> 2g, 2g` and `p2, 1 -> 3f, 3f`
        count = 0
        for split in splits:
            if split.partition.values == ["p1", 2]:
                count += 1
                self.assertEqual(len(split.files), 1)
                min_values = GenericRowDeserializer.from_bytes(split.files[0].key_stats.min_values.data,
                                                               table.primary_keys_fields).to_dict()
                max_values = GenericRowDeserializer.from_bytes(split.files[0].key_stats.max_values.data,
                                                               table.primary_keys_fields).to_dict()
                self.assertTrue(min_values["key1"] == 1 and min_values["key2"] == "e"
                                and max_values["key1"] == 4 and max_values["key2"] == "h")
            elif split.partition.values == ["p2", 2]:
                count += 1
                min_values = GenericRowDeserializer.from_bytes(split.files[0].key_stats.min_values.data,
                                                               table.primary_keys_fields).to_dict()
                max_values = GenericRowDeserializer.from_bytes(split.files[0].key_stats.max_values.data,
                                                               table.primary_keys_fields).to_dict()
                self.assertTrue(min_values["key1"] == 5 and min_values["key2"] == "a"
                                and max_values["key1"] == 8 and max_values["key2"] == "d")
            elif split.partition.values == ["p1", 1]:
                count += 1
                min_values = GenericRowDeserializer.from_bytes(split.files[0].key_stats.min_values.data,
                                                               table.primary_keys_fields).to_dict()
                max_values = GenericRowDeserializer.from_bytes(split.files[0].key_stats.max_values.data,
                                                               table.primary_keys_fields).to_dict()
                self.assertTrue(min_values["key1"] == max_values["key1"] == 7
                                and max_values["key2"] == max_values["key2"] == "b")
        self.assertEqual(count, 3)
