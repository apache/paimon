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

import datetime
import decimal
import os
import shutil
import tempfile
import time
import unittest
from unittest.mock import patch

import pyarrow as pa
from parameterized import parameterized

from pypaimon import CatalogFactory, Schema
from pypaimon.common.predicate import Predicate
from pypaimon.common.where_parser import parse_where_clause, _tokenize, _cast_literal
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField


class WhereParserTokenizeTest(unittest.TestCase):
    """Tests for the tokenizer."""

    def test_simple_comparison(self):
        tokens = _tokenize("age > 18")
        self.assertEqual(tokens, ['age', '>', '18'])

    def test_string_literal(self):
        tokens = _tokenize("name = 'Alice'")
        self.assertEqual(tokens, ['name', '=', "'Alice'"])

    def test_double_quoted_string(self):
        tokens = _tokenize('city = "Beijing"')
        self.assertEqual(tokens, ['city', '=', '"Beijing"'])

    def test_multi_char_operators(self):
        tokens = _tokenize("age >= 18 AND age <= 30")
        self.assertEqual(tokens, ['age', '>=', '18', 'AND', 'age', '<=', '30'])

    def test_not_equal_operators(self):
        tokens = _tokenize("status != 'active'")
        self.assertEqual(tokens, ['status', '!=', "'active'"])

        tokens = _tokenize("status <> 'active'")
        self.assertEqual(tokens, ['status', '<>', "'active'"])

    def test_in_list(self):
        tokens = _tokenize("id IN (1, 2, 3)")
        self.assertEqual(tokens, ['id', 'IN', '(', '1', ',', '2', ',', '3', ')'])

    def test_parenthesized_group(self):
        tokens = _tokenize("(age > 18 OR name = 'Bob')")
        self.assertEqual(tokens, ['(', 'age', '>', '18', 'OR', 'name', '=', "'Bob'", ')'])

    def test_between(self):
        tokens = _tokenize("score BETWEEN 60 AND 100")
        self.assertEqual(tokens, ['score', 'BETWEEN', '60', 'AND', '100'])

    def test_is_null(self):
        tokens = _tokenize("deleted_at IS NULL")
        self.assertEqual(tokens, ['deleted_at', 'IS', 'NULL'])

    def test_is_not_null(self):
        tokens = _tokenize("name IS NOT NULL")
        self.assertEqual(tokens, ['name', 'IS', 'NOT', 'NULL'])


class WhereParserCastLiteralTest(unittest.TestCase):
    """Tests for literal type casting."""

    def test_cast_int(self):
        self.assertEqual(_cast_literal('42', 'INT'), 42)
        self.assertEqual(_cast_literal('42', 'INTEGER'), 42)
        self.assertEqual(_cast_literal('42', 'BIGINT'), 42)
        self.assertEqual(_cast_literal('42', 'TINYINT'), 42)
        self.assertEqual(_cast_literal('42', 'SMALLINT'), 42)

    def test_cast_float(self):
        self.assertAlmostEqual(_cast_literal('3.14', 'FLOAT'), 3.14)
        self.assertAlmostEqual(_cast_literal('3.14', 'DOUBLE'), 3.14)

    def test_cast_decimal(self):
        # A DECIMAL literal must stay exact (decimal.Decimal); a float would never
        # compare equal to the Decimal a DECIMAL column reads back as.
        value = _cast_literal('99.99', 'DECIMAL(10,2)')
        self.assertIsInstance(value, decimal.Decimal)
        self.assertEqual(value, decimal.Decimal('99.99'))

    def test_cast_decimal_high_precision_rescales(self):
        # A DECIMAL(38, 2) literal in integer form exceeds the default decimal
        # context (precision 28); without a column-wide context the rescale would
        # be dropped and the literal would bind at scale 0.
        value = _cast_literal('123456789012345678901234567890123456',
                              'DECIMAL(38, 2)')
        self.assertEqual(value.as_tuple().exponent, -2)
        self.assertEqual(
            value, decimal.Decimal('123456789012345678901234567890123456.00'))

    def test_cast_date(self):
        value = _cast_literal('2024-01-01', 'DATE')
        self.assertEqual(value, datetime.date(2024, 1, 1))

    def test_cast_time(self):
        value = _cast_literal('12:30:00', 'TIME(0)')
        self.assertEqual(value, datetime.time(12, 30, 0))

    def test_cast_time_with_fraction(self):
        value = _cast_literal('12:30:00.5', 'TIME(3)')
        self.assertEqual(value, datetime.time(12, 30, 0, 500000))

    def test_cast_time_rejects_offset(self):
        # A Paimon TIME has no time zone; an offset-bearing literal must not
        # silently drop the offset and match the wall-clock value.
        with self.assertRaises(ValueError):
            _cast_literal('12:30:00+01:00', 'TIME(0)')

    def test_cast_time_rejects_malformed(self):
        with self.assertRaises(ValueError):
            _cast_literal('25:00:00', 'TIME(0)')

    def test_cast_timestamp_fraction(self):
        for width, micros in enumerate((100000, 120000, 123000, 123400, 123450, 123456), 1):
            value = _cast_literal('2024-01-02 03:04:05.' + '123456'[:width], 'TIMESTAMP(6)')
            self.assertEqual(value, datetime.datetime(2024, 1, 2, 3, 4, 5, micros))

    def test_sub_microsecond_timestamp_literals(self):
        for precision in (7, 8, 9):
            literal = '2025-01-01 00:00:00.' + '123456789'[:precision]
            self.assertEqual(_cast_literal(literal, 'TIMESTAMP({})'.format(precision)), literal)
        for literal in ('2025-01-01 00:00:00.1234567890', '2025-01-01 25:00:00.123456789',
                        '2025-01-01 00:00:00.12345678Z'):
            with self.assertRaisesRegex(ValueError, 'Invalid TIMESTAMP literal'):
                _cast_literal(literal, 'TIMESTAMP(9)')

    def test_cast_boolean(self):
        for literal in ('t', 'true', 'True', 'y', 'yes', '1'):
            with self.subTest(literal=literal):
                self.assertIs(_cast_literal(literal, 'BOOLEAN'), True)
        for literal in ('f', 'false', 'False', 'n', 'no', '0'):
            with self.subTest(literal=literal):
                self.assertIs(_cast_literal(literal, 'BOOLEAN'), False)

    def test_cast_boolean_rejects_malformed(self):
        for literal in ('ture', 'on', '2', ''):
            with self.subTest(literal=literal), self.assertRaises(ValueError):
                _cast_literal(literal, 'BOOLEAN')

    def test_cast_binary(self):
        for type_name in ('BLOB', 'BINARY(3)', 'VARBINARY(32)', 'BYTES'):
            self.assertEqual('汉'.encode('utf-8'), _cast_literal('汉', type_name))
            self.assertEqual(b'', _cast_literal('', type_name))
            self.assertIsNone(_cast_literal(None, type_name))

    def test_cast_string(self):
        self.assertEqual(_cast_literal('hello', 'STRING'), 'hello')
        self.assertEqual(_cast_literal('hello', 'VARCHAR(100)'), 'hello')


class WhereParserParseTest(unittest.TestCase):
    """Tests for the full WHERE clause parser."""

    @classmethod
    def setUpClass(cls):
        cls.fields = [
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'name', AtomicType('STRING')),
            DataField(2, 'age', AtomicType('INT')),
            DataField(3, 'score', AtomicType('DOUBLE')),
            DataField(4, 'city', AtomicType('STRING')),
            DataField(5, 'active', AtomicType('BOOLEAN')),
        ]

    def test_large_in_list_followed_by_negated_range(self):
        values = list(range(4000))
        clause = 'id IN (' + ','.join(map(str, values)) + ') AND age NOT BETWEEN NULL AND 20'
        predicate = parse_where_clause(clause, self.fields)
        self.assertEqual(predicate.method, 'and')
        self.assertEqual(predicate.literals[0], Predicate('in', 0, 'id', values))
        self.assertEqual(predicate.literals[1], Predicate('greaterThan', 2, 'age', [20]))

    def test_empty_string(self):
        result = parse_where_clause('', self.fields)
        self.assertIsNone(result)

    def test_whitespace_only(self):
        result = parse_where_clause('   ', self.fields)
        self.assertIsNone(result)

    def test_boolean_constants(self):
        self.assertIs(parse_where_clause('(TrUe OR FALSE) AND FALSE', []).constant_value(), False)
        self.assertEqual(parse_where_clause('FALSE OR id = 2', self.fields), Predicate('equal', 0, 'id', [2]))
        fields = self.fields + [DataField(6, 'TRUE', AtomicType('INT'))]
        self.assertEqual(parse_where_clause('TRUE = 1', fields).field, 'TRUE')
        for clause in ('FALSE AND missing = 1', 'TRUE OR age >', 'TRUE FALSE', 'FALSE OR', "TRUE '", 'FALSE !'):
            with self.subTest(clause=clause), self.assertRaises(ValueError):
                parse_where_clause(clause, self.fields)

    def test_equal_int(self):
        predicate = parse_where_clause("id = 1", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'equal')
        self.assertEqual(predicate.field, 'id')
        self.assertEqual(predicate.literals, [1])

    def test_equal_string(self):
        predicate = parse_where_clause("name = 'Alice'", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'equal')
        self.assertEqual(predicate.field, 'name')
        self.assertEqual(predicate.literals, ['Alice'])

    def test_not_equal(self):
        predicate = parse_where_clause("id != 5", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'notEqual')
        self.assertEqual(predicate.field, 'id')
        self.assertEqual(predicate.literals, [5])

    def test_not_equal_diamond(self):
        predicate = parse_where_clause("id <> 5", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'notEqual')
        self.assertEqual(predicate.literals, [5])

    def test_less_than(self):
        predicate = parse_where_clause("age < 30", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'lessThan')
        self.assertEqual(predicate.field, 'age')
        self.assertEqual(predicate.literals, [30])

    def test_less_or_equal(self):
        predicate = parse_where_clause("age <= 30", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'lessOrEqual')
        self.assertEqual(predicate.literals, [30])

    def test_greater_than(self):
        predicate = parse_where_clause("age > 18", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'greaterThan')
        self.assertEqual(predicate.field, 'age')
        self.assertEqual(predicate.literals, [18])

    def test_greater_or_equal(self):
        predicate = parse_where_clause("age >= 18", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'greaterOrEqual')
        self.assertEqual(predicate.literals, [18])

    def test_is_null(self):
        predicate = parse_where_clause("city IS NULL", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'isNull')
        self.assertEqual(predicate.field, 'city')

    def test_is_not_null(self):
        predicate = parse_where_clause("name IS NOT NULL", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'isNotNull')
        self.assertEqual(predicate.field, 'name')

    def test_in_int_list(self):
        predicate = parse_where_clause("id IN (1, 2, 3)", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'in')
        self.assertEqual(predicate.field, 'id')
        self.assertEqual(predicate.literals, [1, 2, 3])

    def test_in_string_list(self):
        predicate = parse_where_clause("city IN ('Beijing', 'Shanghai')", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'in')
        self.assertEqual(predicate.field, 'city')
        self.assertEqual(predicate.literals, ['Beijing', 'Shanghai'])

    def test_in_string_list_with_doubled_quote(self):
        predicate = parse_where_clause("city IN ('it''s', 'Shanghai')", self.fields)
        self.assertEqual(predicate.method, 'in')
        self.assertEqual(predicate.literals, ["it's", 'Shanghai'])

    def test_null_literals(self):
        for clause, expected in [
            ("name IN ('NULL', NULL, \"null\")", ['NULL', None, 'null']),
            ("id NOT IN (1, nUlL)", [1, None]),
            ("active = NULL", [None]),
            ("age BETWEEN NULL AND 5", [None, 5]),
            ("name LIKE NULL", [None]),
        ]:
            with self.subTest(clause=clause):
                self.assertEqual(parse_where_clause(clause, self.fields).literals, expected)

    @parameterized.expand([
        ('malformed', '2024-01-02 03:04:05 UTC'),
        ('invalid_date', '2024-02-30 03:04:05'),
        ('positive_offset', '2024-01-02T03:04:05+01:00'),
        ('utc_suffix', '2024-01-02T03:04:05Z'),
        ('seven_fractional_digits', '2024-01-02 03:04:05.1234567'),
    ])
    def test_invalid_timestamp_literal(self, name, literal):
        field = DataField(0, 'ts', AtomicType('TIMESTAMP(6)'))
        with self.assertRaisesRegex(ValueError, 'Invalid TIMESTAMP literal') as context:
            parse_where_clause("ts = '{}'".format(literal), [field])
        self.assertIn(repr(literal), str(context.exception))

    def test_timestamp_without_time_zone(self):
        for name in ('timestamp', 'TIMESTAMP WITHOUT TIME ZONE', 'timestamp( 6 )  without time zone not null'):
            field = DataField.from_dict({'id': 0, 'name': 'ts', 'type': name})
            predicate = parse_where_clause("ts = '2024-01-02T03:04'", [field])
            self.assertEqual(predicate.literals, [datetime.datetime(2024, 1, 2, 3, 4)])

    def test_timestamp_ltz_literal_with_offset(self):
        schema = Schema.from_pyarrow_schema(pa.schema([('ts', pa.timestamp('us', tz='UTC'))]))
        self.assertEqual(schema.fields[0].type.type, 'TIMESTAMP_LTZ(6)')
        expected = datetime.datetime(2024, 1, 2, 3, 4, 5, 120000, tzinfo=datetime.timezone.utc)
        for name in (schema.fields[0].type.type, 'timestamp_ltz', 'TIMESTAMP_LTZ( 6 ) NOT NULL',
                     'TIMESTAMP(6) WITH LOCAL TIME ZONE', 'TIMESTAMP(6) WITH LOCAL TIME ZONE NOT NULL',
                     'TIMESTAMP WITH LOCAL TIME ZONE'):
            field = DataField.from_dict({'id': 0, 'name': 'ts', 'type': name})
            for literal in ('2024-01-02 03:04:05.12Z', '2024-01-02T03:04:05.12+00:00', '2024-01-02 04:04:05.12+01:00',
                            '2024-01-02 08:34:05.12+0530', '2024-01-01 22:04:05.12-05'):
                with self.subTest(type_name=name, literal=literal):
                    value, = parse_where_clause("ts = '{}'".format(literal), [field]).literals
                    self.assertEqual(value, expected)
                    self.assertEqual(value.utcoffset(), datetime.timedelta())

    @unittest.skipUnless(hasattr(time, 'tzset'), 'Requires time.tzset')
    def test_timestamp_ltz_literal_without_offset_is_local(self):
        try:
            with patch.dict(os.environ, {'TZ': 'America/New_York'}):
                time.tzset()
                for literal, expected in [
                    ('2024-01-02', (2024, 1, 2, 5)),
                    ('2024-07-02 03:04:05.000006', (2024, 7, 2, 7, 4, 5, 6)),
                    # Java moves a time in a DST gap forward and uses the earlier of two repeated times.
                    ('2024-03-10 02:30:00', (2024, 3, 10, 7, 30)),
                    ('2024-11-03 01:30:00', (2024, 11, 3, 5, 30)),
                ]:
                    with self.subTest(literal=literal):
                        self.assertEqual(_cast_literal(literal, 'TIMESTAMP_LTZ(6)'),
                                         datetime.datetime(*expected, tzinfo=datetime.timezone.utc))
        finally:
            time.tzset()

    def test_sub_microsecond_timestamp_ltz_literals(self):
        for precision in (7, 8, 9):
            fraction = '123456789'[:precision]
            value = _cast_literal('1969-12-31 23:00:00.' + fraction + '-01:00', 'TIMESTAMP_LTZ({})'.format(precision))
            self.assertEqual(value.value, int(fraction.ljust(9, '0')))
            self.assertEqual(value.utcoffset(), datetime.timedelta())

    @parameterized.expand([
        ('text', 'yesterday'),
        ('zone_name', '2024-01-02 03:04:05 UTC'),
        ('date_with_offset', '2024-01-02+01:00'),
        ('invalid_date', '2024-02-30 03:04:05Z'),
        ('invalid_offset', '2024-01-02 03:04:05+24:00'),
        ('seven_fractional_digits', '2024-01-02 03:04:05.1234567Z'),
        ('before_year_one', '0001-01-01 00:00:00+01:00'),
    ])
    def test_invalid_timestamp_ltz_literal(self, name, literal):
        field = DataField(0, 'ts', AtomicType('TIMESTAMP_LTZ(6)'))
        with self.assertRaisesRegex(ValueError, 'Invalid TIMESTAMP_LTZ literal') as context:
            parse_where_clause("ts = '{}'".format(literal), [field])
        self.assertIn(repr(literal), str(context.exception))

    def test_not_in(self):
        predicate = parse_where_clause("id NOT IN (4, 5)", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'notIn')
        self.assertEqual(predicate.field, 'id')
        self.assertEqual(predicate.literals, [4, 5])

    def test_between(self):
        predicate = parse_where_clause("age BETWEEN 20 AND 30", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'between')
        self.assertEqual(predicate.field, 'age')
        self.assertEqual(predicate.literals, [20, 30])

    def test_between_float(self):
        predicate = parse_where_clause("score BETWEEN 60.0 AND 100.0", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'between')
        self.assertEqual(predicate.field, 'score')
        self.assertAlmostEqual(predicate.literals[0], 60.0)
        self.assertAlmostEqual(predicate.literals[1], 100.0)

    def test_not_between(self):
        predicate = parse_where_clause("age NOT BETWEEN 20 AND 30", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'notBetween')
        self.assertEqual(predicate.field, 'age')
        self.assertEqual(predicate.literals, [20, 30])

    def test_not_between_float(self):
        predicate = parse_where_clause("score NOT BETWEEN 60.0 AND 100.0", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'notBetween')
        self.assertEqual(predicate.field, 'score')
        self.assertAlmostEqual(predicate.literals[0], 60.0)
        self.assertAlmostEqual(predicate.literals[1], 100.0)

    def test_not_between_case_insensitive(self):
        predicate = parse_where_clause("age not between 20 and 30", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'notBetween')
        self.assertEqual(predicate.literals, [20, 30])

    def test_not_between_with_and_connector(self):
        predicate = parse_where_clause(
            "age NOT BETWEEN 20 AND 30 AND name = 'Alice'", self.fields
        )
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'and')
        self.assertEqual(predicate.literals[0].method, 'notBetween')
        self.assertEqual(predicate.literals[0].field, 'age')
        self.assertEqual(predicate.literals[0].literals, [20, 30])
        self.assertEqual(predicate.literals[1].method, 'equal')
        self.assertEqual(predicate.literals[1].field, 'name')

    def test_error_not_between_missing_and(self):
        with self.assertRaises(ValueError):
            parse_where_clause("age NOT BETWEEN 20 30", self.fields)

    def test_like(self):
        for pattern, method, literal in [
            ('A', 'equal', 'A'), ('A%', 'startsWith', 'A'),
            ('%A', 'endsWith', 'A'), ('%文件%', 'contains', '文件'),
        ]:
            with self.subTest(pattern=pattern):
                predicate = parse_where_clause(f"name LIKE '{pattern}'", self.fields)
                self.assertEqual(predicate, Predicate(method, 1, 'name', [literal]))

        for pattern in ('', '%', '%%', 'A%%', '%A%%', 'A%B', 'A_B', r'A\%', r'A\q'):
            with self.subTest(pattern=pattern):
                predicate = parse_where_clause(f"name LIKE '{pattern}'", self.fields)
                self.assertEqual(predicate, Predicate('like', 1, 'name', [pattern]))

    def test_not_like(self):
        predicate = parse_where_clause("name not LiKe 'pro-%' AND age > 0", self.fields)
        self.assertEqual(predicate.literals[0].method, 'notLike')
        self.assertEqual(predicate.literals[0].literals, ['pro-%'])
        with self.assertRaisesRegex(ValueError, 'literal'):
            parse_where_clause('name NOT LIKE', self.fields)

    def test_and_connector(self):
        predicate = parse_where_clause("age > 18 AND name = 'Alice'", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'and')
        self.assertEqual(len(predicate.literals), 2)
        self.assertEqual(predicate.literals[0].method, 'greaterThan')
        self.assertEqual(predicate.literals[0].field, 'age')
        self.assertEqual(predicate.literals[1].method, 'equal')
        self.assertEqual(predicate.literals[1].field, 'name')

    def test_or_connector(self):
        predicate = parse_where_clause("age < 20 OR age > 30", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'or')
        self.assertEqual(len(predicate.literals), 2)
        self.assertEqual(predicate.literals[0].method, 'lessThan')
        self.assertEqual(predicate.literals[1].method, 'greaterThan')

    def test_and_has_higher_precedence_than_or(self):
        # "a = 1 OR b = 2 AND c = 3" should be parsed as "a = 1 OR (b = 2 AND c = 3)"
        predicate = parse_where_clause("id = 1 OR age = 25 AND name = 'Alice'", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'or')
        self.assertEqual(len(predicate.literals), 2)
        self.assertEqual(predicate.literals[0].method, 'equal')
        self.assertEqual(predicate.literals[0].field, 'id')
        self.assertEqual(predicate.literals[1].method, 'and')
        self.assertEqual(len(predicate.literals[1].literals), 2)

    def test_parenthesized_group(self):
        predicate = parse_where_clause("(id = 1 OR id = 2) AND age > 18", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'and')
        self.assertEqual(len(predicate.literals), 2)
        self.assertEqual(predicate.literals[0].method, 'or')
        self.assertEqual(predicate.literals[1].method, 'greaterThan')

    def test_nested_parentheses(self):
        predicate = parse_where_clause(
            "(age > 18 AND (name = 'Alice' OR name = 'Bob'))", self.fields
        )
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'and')
        self.assertEqual(predicate.literals[0].method, 'greaterThan')
        self.assertEqual(predicate.literals[1].method, 'or')

    def test_multiple_and_conditions(self):
        predicate = parse_where_clause(
            "id > 0 AND age >= 20 AND name IS NOT NULL", self.fields
        )
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'and')
        self.assertEqual(len(predicate.literals), 3)

    def test_complex_expression(self):
        predicate = parse_where_clause(
            "age > 18 OR (name = 'Bob' AND city IN ('Beijing', 'Shanghai'))",
            self.fields
        )
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'or')
        self.assertEqual(predicate.literals[0].method, 'greaterThan')
        and_part = predicate.literals[1]
        self.assertEqual(and_part.method, 'and')
        self.assertEqual(and_part.literals[0].method, 'equal')
        self.assertEqual(and_part.literals[1].method, 'in')

    def test_case_insensitive_keywords(self):
        predicate = parse_where_clause("age between 20 and 30", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'between')

        predicate = parse_where_clause("name is null", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'isNull')

        predicate = parse_where_clause("name is not null", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'isNotNull')

        predicate = parse_where_clause("id in (1, 2)", self.fields)
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate.method, 'in')

    def test_type_casting_int_field(self):
        predicate = parse_where_clause("age = 25", self.fields)
        self.assertIsInstance(predicate.literals[0], int)

    def test_type_casting_double_field(self):
        predicate = parse_where_clause("score > 3.14", self.fields)
        self.assertIsInstance(predicate.literals[0], float)

    def test_type_casting_string_field(self):
        predicate = parse_where_clause("name = 'Alice'", self.fields)
        self.assertIsInstance(predicate.literals[0], str)

    def test_error_missing_closing_paren(self):
        with self.assertRaises(ValueError):
            parse_where_clause("(age > 18", self.fields)

    def test_error_unexpected_end(self):
        with self.assertRaises(ValueError):
            parse_where_clause("age", self.fields)

    def test_error_missing_in_paren(self):
        with self.assertRaises(ValueError):
            parse_where_clause("id IN 1, 2, 3", self.fields)

    def test_invalid_in_list_separators(self):
        for operator in ("IN", "NOT IN"):
            clauses = [f"id {operator} {items}" for items in ("(1,)", "(,1)", "(1,,2)", "(,)", "(1 2)")]
            clauses.append(f"name {operator} ('a' 'b')")
            for clause in clauses:
                with self.subTest(clause=clause), self.assertRaisesRegex(ValueError, "IN list"):
                    parse_where_clause(clause, self.fields)

    def test_in_list_quoted_separators(self):
        predicate = parse_where_clause("name IN ('a,b', ',', ')', 'it''s', NULL)", self.fields)
        self.assertEqual(predicate.literals, ['a,b', ',', ')', "it's", None])

    def test_error_between_missing_and(self):
        with self.assertRaises(ValueError):
            parse_where_clause("age BETWEEN 20 30", self.fields)

    def test_error_unexpected_trailing_tokens(self):
        with self.assertRaises(ValueError):
            parse_where_clause("age > 18 extra_token", self.fields)

    def test_error_is_without_null(self):
        with self.assertRaises(ValueError):
            parse_where_clause("age IS SOMETHING", self.fields)

    def test_error_unknown_field(self):
        with self.assertRaises(ValueError) as context:
            parse_where_clause("nonexistent = 1", self.fields)
        self.assertIn("Unknown field", str(context.exception))
        self.assertIn("nonexistent", str(context.exception))

    def test_error_non_atomic_type_field(self):
        fields_with_array = self.fields + [
            DataField(6, 'tags', ArrayType(True, AtomicType('STRING'))),
        ]
        with self.assertRaises(ValueError) as context:
            parse_where_clause("tags = 'foo'", fields_with_array)
        self.assertIn("non-atomic type", str(context.exception))
        self.assertIn("tags", str(context.exception))


class WhereParserScanTest(unittest.TestCase):
    """End-to-end: a WHERE clause on DECIMAL/DATE/TIME columns returns the row."""

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.catalog = CatalogFactory.create(
            {'warehouse': os.path.join(cls.tempdir, 'warehouse')})
        cls.catalog.create_database('default', False)
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('price', pa.decimal128(10, 2)),
            ('big', pa.decimal128(38, 2)),
            ('d', pa.date32()),
            ('t', pa.time32('ms')),
            ('payload', pa.binary()),
        ])
        cls.catalog.create_table(
            'default.where_literal_types', Schema.from_pyarrow_schema(pa_schema), False)
        cls.table = cls.catalog.get_table('default.where_literal_types')
        data = pa.table({
            'id': pa.array([1, 2], pa.int32()),
            'price': pa.array(
                [decimal.Decimal('99.99'), decimal.Decimal('50.00')], pa.decimal128(10, 2)),
            'big': pa.array(
                [decimal.Decimal('123456789012345678901234567890123456.00'),
                 decimal.Decimal('1.00')], pa.decimal128(38, 2)),
            'd': pa.array(
                [datetime.date(2024, 1, 1), datetime.date(2020, 1, 1)], pa.date32()),
            't': pa.array(
                [datetime.time(12, 30, 0), datetime.time(1, 0, 0)], pa.time32('ms')),
            'payload': pa.array([b'abc', '汉'.encode('utf-8')], pa.binary()),
        })
        wb = cls.table.new_batch_write_builder()
        writer = wb.new_write()
        commit = wb.new_commit()
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
        writer.close()
        commit.close()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _scan_ids(self, where):
        predicate = parse_where_clause(where, self.table.table_schema.fields)
        read_builder = self.table.new_read_builder().with_filter(predicate)
        splits = read_builder.new_scan().plan().splits()
        return read_builder.new_read().to_arrow(splits).column('id').to_pylist()

    def test_decimal_equality_returns_matching_row(self):
        # DECIMAL(10,2) reads back as Decimal; the old float literal dropped the row.
        self.assertEqual(self._scan_ids("price = 99.99"), [1])

    def test_decimal_literal_rescaled_to_column_scale(self):
        # The pushed-down filter binds the literal's own scale, so an integer or
        # trailing-zero literal must be rescaled to the column scale to match.
        self.assertEqual(self._scan_ids("price = 50"), [2])
        self.assertEqual(self._scan_ids("price = 99.990"), [1])

    def test_decimal_literal_finer_than_column_matches_nothing(self):
        # A literal too precise for the column (99.999 on DECIMAL(10,2)) cannot equal
        # any stored value; it must return no rows rather than round into a match.
        self.assertEqual(self._scan_ids("price = 99.999"), [])

    def test_decimal_fractional_range_uses_column_scale(self) -> None:
        self.assertEqual(self._scan_ids("price < 50.001"), [2])

    def test_high_precision_decimal_integer_literal_matches(self):
        # A DECIMAL(38, 2) integer-form literal exceeds the default decimal
        # context; it must still rescale and match the stored scale-2 value.
        self.assertEqual(
            self._scan_ids("big = 123456789012345678901234567890123456"), [1])

    def test_malformed_decimal_raises_value_error(self):
        # parse_where_clause documents ValueError; a bad decimal must not leak
        # decimal.InvalidOperation past the CLI's `except ValueError`.
        with self.assertRaises(ValueError):
            parse_where_clause("price = abc", self.table.table_schema.fields)

    def test_date_equality_returns_matching_row(self):
        # DATE literal left as str raised in the arrow comparison kernel.
        self.assertEqual(self._scan_ids("d = '2024-01-01'"), [1])

    def test_bytes_filter(self):
        self.assertEqual(self._scan_ids("payload = '汉'"), [2])
        self.assertEqual(self._scan_ids("payload IN ('abc', 'missing')"), [1])

    def test_time_equality_returns_matching_row(self):
        self.assertEqual(self._scan_ids("t = '12:30:00'"), [1])


class ReadBuilderStringFilterTest(unittest.TestCase):
    """End-to-end: ReadBuilder.with_filter accepts a WHERE string directly."""

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.catalog = CatalogFactory.create(
            {'warehouse': os.path.join(cls.tempdir, 'warehouse')})
        cls.catalog.create_database('default', False)
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('name', pa.string()),
            ('age', pa.int32()),
            ('city', pa.string()),
        ])
        cls.catalog.create_table(
            'default.where_string_filter', Schema.from_pyarrow_schema(pa_schema), False)
        cls.table = cls.catalog.get_table('default.where_string_filter')
        data = pa.table({
            'id': pa.array([1, 2, 3, 4], pa.int32()),
            'name': pa.array(['Alice', 'Bob', None, 'Carol'], pa.string()),
            'age': pa.array([30, 15, 45, 8], pa.int32()),
            'city': pa.array(['Beijing', 'Shanghai', 'Beijing', 'Shenzhen'], pa.string()),
        })
        wb = cls.table.new_batch_write_builder()
        writer = wb.new_write()
        commit = wb.new_commit()
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
        writer.close()
        commit.close()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _scan_ids(self, where, projection=None):
        read_builder = self.table.new_read_builder().with_filter(where)
        if projection is not None:
            read_builder = read_builder.with_projection(projection)
        splits = read_builder.new_scan().plan().splits()
        return sorted(read_builder.new_read().to_arrow(splits).column('id').to_pylist())

    def test_string_filter_matches_predicate_builder(self):
        # with_filter("age > 18") must be equivalent to building the same
        # predicate through new_predicate_builder().
        read_builder = self.table.new_read_builder()
        predicate = read_builder.new_predicate_builder().greater_than('age', 18)
        splits = read_builder.with_filter(predicate).new_scan().plan().splits()
        expected = sorted(
            read_builder.new_read().to_arrow(splits).column('id').to_pylist())
        self.assertEqual(self._scan_ids("age > 18"), expected)
        self.assertEqual(expected, [1, 3])

    def test_and_or_combinations(self):
        self.assertEqual(self._scan_ids("age > 10 AND city = 'Beijing'"), [1, 3])
        self.assertEqual(self._scan_ids("age > 40 OR age < 10"), [3, 4])
        self.assertEqual(
            self._scan_ids("city = 'Shanghai' OR (age < 10 AND name IS NOT NULL)"),
            [2, 4])

    def test_in_between_like_is_null(self):
        self.assertEqual(self._scan_ids("name IN ('Alice', 'Carol')"), [1, 4])
        self.assertEqual(self._scan_ids("age BETWEEN 10 AND 40"), [1, 2])
        self.assertEqual(self._scan_ids("city LIKE 'Bei%'"), [1, 3])
        self.assertEqual(self._scan_ids("name IS NULL"), [3])

    def test_in_with_null_literal(self):
        self.assertEqual(self._scan_ids("name NOT IN ('Alice', NULL)"), [])
        self.assertEqual(self._scan_ids("name NOT IN ('Alice', 'NULL')"), [2, 4])
        self.assertEqual(self._scan_ids("age IN (15, nULl)", projection=['id']), [2])

    def test_not_between_with_null_bound(self):
        self.assertEqual(self._scan_ids("id NOT BETWEEN NULL AND 3"), [4])
        self.assertEqual(self._scan_ids("id NOT BETWEEN 2 AND NULL"), [1])
        self.assertEqual(self._scan_ids("id NOT BETWEEN NULL AND NULL"), [])

    def test_not_like_null_pattern(self):
        self.assertEqual(self._scan_ids("name NOT LIKE nUlL"), [])
        self.assertEqual(self._scan_ids("name NOT LIKE 'NULL'"), [1, 2, 4])

    def test_filter_on_unprojected_column(self):
        # Like PyIceberg's row_filter, the string binds to the table schema,
        # not the projection: 'age' is not projected but still filters. This
        # holds for both with_filter/with_projection call orders.
        self.assertEqual(
            self._scan_ids("age > 18", projection=['id', 'name']), [1, 3])
        read_builder = self.table.new_read_builder().with_projection(['id', 'name'])
        read_builder.with_filter("age < 10")
        splits = read_builder.new_scan().plan().splits()
        ids = sorted(read_builder.new_read().to_arrow(splits).column('id').to_pylist())
        self.assertEqual(ids, [4])

    def test_unknown_field_raises_value_error(self):
        with self.assertRaises(ValueError):
            self.table.new_read_builder().with_filter("nope > 1")

    def test_empty_string_clears_filter(self):
        # parse_where_clause returns None for blank input; the CLI relies on
        # the same behavior to skip filtering.
        self.assertEqual(self._scan_ids(""), [1, 2, 3, 4])
        self.assertEqual(self._scan_ids("   "), [1, 2, 3, 4])

    def test_stream_read_builder_normalizes_string(self):
        # StreamReadBuilder.new_read() passes the stored predicate straight to
        # TableRead, so a string must be parsed before it is stored.
        table_read = self.table.new_stream_read_builder() \
            .with_filter("age > 18").new_read()
        self.assertIsInstance(table_read.predicate, Predicate)


class ReadBuilderTimestampFilterTest(unittest.TestCase):
    """Timestamp WHERE filters on primary-key and append tables."""

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        catalog = CatalogFactory.create({'warehouse': cls.tempdir})
        catalog.create_database('default', False)
        cls.target = datetime.datetime(2020, 1, 1, microsecond=123456)
        later = datetime.datetime(2021, 1, 1)
        latest = datetime.datetime(2022, 1, 1)

        pk_schema = pa.schema([pa.field('id', pa.int32(), nullable=False), ('ts', pa.timestamp('us'))])
        catalog.create_table(
            'default.where_timestamp_pk',
            Schema.from_pyarrow_schema(pk_schema, primary_keys=['id'], options={'bucket': '1'}), False)
        cls.pk_table = catalog.get_table('default.where_timestamp_pk')
        cls._write(cls.pk_table, pk_schema, {
            'id': [1, 2, 3, 4],
            'ts': [datetime.datetime(2019, 1, 1), later, latest, None],
        })
        # Update id 1 and insert id 5, leaving overlapping key ranges.
        cls._write(cls.pk_table, pk_schema, {'id': [1, 5], 'ts': [cls.target, cls.target]})

        append_schema = pa.schema([('id', pa.int32()), ('name', pa.string()), ('ts', pa.timestamp('us'))])
        catalog.create_table('default.where_timestamp_append', Schema.from_pyarrow_schema(append_schema), False)
        cls.append_table = catalog.get_table('default.where_timestamp_append')
        cls._write(cls.append_table, append_schema, {
            'id': [1, 2, 3, 4],
            'name': ['abc', 'abd', 'xyz', 'xyw'],
            'ts': [cls.target, later, latest, None],
        })

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    @staticmethod
    def _write(table, schema, data):
        builder = table.new_batch_write_builder()
        writer = builder.new_write()
        commit = builder.new_commit()
        try:
            writer.write_arrow(pa.Table.from_pydict(data, schema=schema))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()

    def _scan_ids(self, table, where):
        builder = table.new_read_builder().with_filter(where)
        splits = builder.new_scan().plan().splits()
        return sorted(builder.new_read().to_arrow(splits).column('id').to_pylist())

    @parameterized.expand([
        ('equal', "ts = '2020-01-01 00:00:00.123456'", [1, 5]),
        ('not_equal', "ts != '2020-01-01 00:00:00.123456'", [2, 3]),
        ('less_than', "ts < '2021-01-01'", [1, 5]),
        ('greater_than', "ts > '2020-01-01T00:00:00.123456'", [2, 3]),
        ('in', "ts IN ('2020-01-01 00:00:00.123456', '2021-01-01 00:00:00')", [1, 2, 5]),
        ('not_in', "ts NOT IN ('2020-01-01 00:00:00.123456', '2021-01-01 00:00:00')", [3]),
        ('between', "ts BETWEEN '2020-01-01T00:00:00.123456' AND '2021-01-01 00:00:00'", [1, 2, 5]),
        ('date_only', "ts = '2021-01-01'", [2]),
    ])
    def test_timestamp_where_after_primary_key_merge(self, name, where, expected):
        self.assertEqual(self._scan_ids(self.pk_table, where), expected)

    def test_typed_timestamp_after_primary_key_merge(self):
        predicate = self.pk_table.new_read_builder().new_predicate_builder().equal('ts', self.target)
        self.assertEqual(self._scan_ids(self.pk_table, predicate), [1, 5])

    def test_timestamp_where_with_like_residual(self):
        where = "name LIKE 'zz%' OR ts NOT IN ('2020-01-01 00:00:00.123456', '2021-01-01 00:00:00')"
        self.assertEqual(self._scan_ids(self.append_table, where), [3])

    @parameterized.expand([(file_format, pk) for file_format in ('parquet', 'orc', 'avro') for pk in (False, True)])
    def test_timestamp_ltz_where(self, file_format, primary_key):
        schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False), ('name', pa.string()), ('ts', pa.timestamp('us', tz='UTC'))])
        name = 'default.where_ltz_{}_{}'.format(file_format, primary_key)
        options = {'file.format': file_format}
        if file_format == 'orc':
            # The native engine only supports the non-legacy ORC type.
            options['orc.timestamp-ltz.legacy.type'] = 'false'
        if primary_key:
            options['bucket'] = '1'
        catalog = CatalogFactory.create({'warehouse': self.tempdir})
        catalog.create_table(name, Schema.from_pyarrow_schema(
            schema, primary_keys=['id'] if primary_key else None, options=options), False)
        table = catalog.get_table(name)
        start = datetime.datetime(2024, 3, 1, microsecond=123456, tzinfo=datetime.timezone.utc)
        hour = datetime.timedelta(hours=1)
        self._write(table, schema, {
            'id': [1, 2, 3, 4], 'name': ['a'] * 4, 'ts': [start, start + hour, start + 2 * hour, None]})
        first, second = "'2024-03-01 00:00:00.123456Z'", "'2024-03-01T02:00:00.123456+01:00'"
        for where, expected in [
            ('ts = ' + second, [2]), ('ts != ' + second, [1, 3]), ('ts < ' + second, [1]), ('ts <= ' + second, [1, 2]),
            ('ts > ' + second, [3]), ('ts >= ' + second, [2, 3]),
            ('ts IN ({}, {})'.format(first, second), [1, 2]), ('ts NOT IN ({}, {})'.format(first, second), [3]),
            ('ts BETWEEN {} AND {}'.format(first, second), [1, 2]),
            ('ts NOT BETWEEN {} AND {}'.format(first, second), [3]),
            ('ts IS NULL', [4]), ('ts IS NOT NULL', [1, 2, 3]),
            ("name LIKE 'a%' AND ts > " + first, [2, 3]),
        ]:
            with self.subTest(where=where):
                self.assertEqual(self._scan_ids(table, where), expected)


if __name__ == '__main__':
    unittest.main()
