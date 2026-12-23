################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Unit tests for the built-in :class:`FieldAggregator` subclasses.

Drives each aggregator directly to pin down the value semantics
(reset behaviour, null handling, type validation) without going
through the merge function or the read pipeline. End-to-end coverage
on real PK tables lives in ``test_aggregation_e2e.py``.
"""

import datetime
import math
import unittest
from decimal import Decimal as BigDecimal
from functools import reduce
from typing import List

from _datasketches import hll_sketch, update_theta_sketch

from pypaimon.common.options import CoreOptions, Options
from pypaimon.data import Timestamp, Decimal
from pypaimon.execution.python.read.reader.aggregate import (create_field_aggregator)
from pypaimon.execution.python.read.reader.aggregate.aggregators import (
    FieldBoolAndAgg,
    FieldBoolOrAgg,
    FieldFirstNonNullValueAgg,
    FieldFirstValueAgg,
    FieldLastNonNullValueAgg,
    FieldLastValueAgg,
    FieldMaxAgg,
    FieldMinAgg,
    FieldPrimaryKeyAgg,
    FieldSumAgg,
    FieldProductAgg,
    FieldListaggAgg,
    FieldNestedUpdateAgg,
    FieldNestedPartialUpdateAgg,
    FieldCollectAgg,
    FieldMergeMapWithKeyTimeAgg,
    FieldMergeMapAgg,
    FieldThetaSketchAgg,
    FieldHllSketchAgg,
    FieldRoaringBitmap32Agg,
)
from pypaimon.schema.data_types import AtomicType, DataField, RowType, ArrayType, MapType
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.row.internal_row import InternalRow
from pypaimon.utils.roaring_bitmap import RoaringBitmap


def _make(identifier, sql_type, options: CoreOptions = None):
    """Build an aggregator through the public registry path so we also
    exercise the registered factory (including its type validation).
    """
    if options is None:
        options = CoreOptions(Options.from_none())

    return create_field_aggregator(
        AtomicType(sql_type), "field0", identifier, options=options
    )


def _fail_on_overflow(function):
    """Java's fail-on-overflow option. The default is false (wrap)."""
    return CoreOptions(Options({
        "fields.field0.{}.fail-on-overflow".format(function): True,
    }))


class FieldPrimaryKeyAggTest(unittest.TestCase):

    def test_returns_input_field(self):
        agg = _make("primary_key", "BIGINT")
        self.assertIsInstance(agg, FieldPrimaryKeyAgg)
        self.assertEqual(agg.agg(None, 5), 5)
        self.assertEqual(agg.agg(99, 5), 5)
        self.assertIsNone(agg.agg(5, None))


class FieldLastValueAggTest(unittest.TestCase):

    def test_last_value_wins_including_null(self):
        agg = _make("last_value", "VARCHAR")
        self.assertIsInstance(agg, FieldLastValueAgg)
        self.assertEqual(agg.agg(None, "a"), "a")
        self.assertEqual(agg.agg("a", "b"), "b")
        # Crucially: a later null replaces the accumulator (unlike
        # last_non_null_value).
        self.assertIsNone(agg.agg("a", None))


class FieldLastNonNullValueAggTest(unittest.TestCase):

    def test_null_inputs_are_absorbed(self):
        agg = _make("last_non_null_value", "INT")
        self.assertIsInstance(agg, FieldLastNonNullValueAgg)
        self.assertEqual(agg.agg(None, 1), 1)
        self.assertEqual(agg.agg(1, 2), 2)
        self.assertEqual(agg.agg(2, None), 2)
        self.assertIsNone(agg.agg(None, None))


class FieldFirstValueAggTest(unittest.TestCase):

    def test_first_value_locks_after_first_add(self):
        agg = _make("first_value", "VARCHAR")
        self.assertIsInstance(agg, FieldFirstValueAgg)
        # First add returns input, even if input is None.
        self.assertIsNone(agg.agg(None, None))
        # Subsequent adds preserve the accumulator (None) regardless of input.
        self.assertIsNone(agg.agg(None, "later"))

    def test_reset_re_arms_first_value(self):
        agg = _make("first_value", "INT")
        self.assertEqual(agg.agg(None, 5), 5)
        self.assertEqual(agg.agg(5, 9), 5)  # locked
        agg.reset()
        # After reset the next add is treated as the first again.
        self.assertEqual(agg.agg(None, 42), 42)


class FieldFirstNonNullValueAggTest(unittest.TestCase):

    def test_first_non_null_skips_nulls(self):
        agg = _make("first_non_null_value", "INT")
        self.assertIsInstance(agg, FieldFirstNonNullValueAgg)
        # Initial null does not lock — accumulator stays None.
        self.assertIsNone(agg.agg(None, None))
        # First non-null locks.
        self.assertEqual(agg.agg(None, 7), 7)
        # Subsequent values do not replace the locked first.
        self.assertEqual(agg.agg(7, 99), 7)
        self.assertEqual(agg.agg(7, None), 7)

    def test_reset_re_arms_first_non_null(self):
        agg = _make("first_non_null_value", "INT")
        self.assertEqual(agg.agg(None, 1), 1)
        self.assertEqual(agg.agg(1, 2), 1)
        agg.reset()
        self.assertEqual(agg.agg(None, 9), 9)


class FieldSumAggTest(unittest.TestCase):

    def test_null_inputs_return_non_null_operand(self):
        agg = _make("sum", "INT")
        self.assertEqual(agg.agg(None, 5), 5)
        self.assertEqual(agg.agg(5, None), 5)
        self.assertIsNone(agg.agg(None, None))

    def test_non_numeric_type_rejected_at_construction(self):
        with self.assertRaises(ValueError) as ctx:
            _make("sum", "VARCHAR")
        self.assertIn("numeric", str(ctx.exception))

    def test_int_sum(self):
        agg = _make("sum", "INT")
        self.assertIsInstance(agg, FieldSumAgg)

        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 11)
        self.assertEqual(agg.retract(10, 5), 5)
        self.assertEqual(agg.retract(None, 5), -5)

    def test_byte_sum(self):
        agg = _make("sum", "TINYINT")
        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 11)
        self.assertEqual(agg.retract(10, 5), 5)
        self.assertEqual(agg.retract(None, 5), -5)

    def test_short_sum(self):
        agg = _make("sum", "SMALLINT")
        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 11)
        self.assertEqual(agg.retract(10, 5), 5)
        self.assertEqual(agg.retract(None, 5), -5)

    def test_long_sum(self):
        agg = _make("sum", "BIGINT")
        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 11)
        self.assertEqual(agg.retract(10, 5), 5)
        self.assertEqual(agg.retract(None, 5), -5)

    def test_byte_overflow(self):
        agg = _make("sum", "TINYINT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.agg(127, 1)

        with self.assertRaises(ArithmeticError):
            agg.agg(-128, -1)

    def test_short_overflow(self):
        agg = _make("sum", "SMALLINT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.agg(32767, 1)

        with self.assertRaises(ArithmeticError):
            agg.agg(-32768, -1)

    def test_int_overflow(self):
        agg = _make("sum", "INT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.agg(2147483647, 1)

        with self.assertRaises(ArithmeticError):
            agg.agg(-2147483648, -1)

    def test_long_overflow(self):
        agg = _make("sum", "BIGINT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.agg(9223372036854775807, 1)

        with self.assertRaises(ArithmeticError):
            agg.agg(-9223372036854775808, -1)

    def test_byte_retract_overflow(self):
        agg = _make("sum", "TINYINT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-128, 1)

        with self.assertRaises(ArithmeticError):
            agg.retract(127, -1)

        with self.assertRaises(ArithmeticError):
            agg.retract(None, -128)

    def test_short_retract_overflow(self):
        agg = _make("sum", "SMALLINT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-32768, 1)

        with self.assertRaises(ArithmeticError):
            agg.retract(32767, -1)

        with self.assertRaises(ArithmeticError):
            agg.retract(None, -32768)

    def test_int_retract_overflow(self):
        agg = _make("sum", "INT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-2147483648, 1)

        with self.assertRaises(ArithmeticError):
            agg.retract(2147483647, -1)

        with self.assertRaises(ArithmeticError):
            agg.retract(None, -2147483648)

    def test_long_retract_overflow(self):
        agg = _make("sum", "BIGINT", _fail_on_overflow("sum"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-9223372036854775808, 1)

        with self.assertRaises(ArithmeticError):
            agg.retract(9223372036854775807, -1)

        with self.assertRaises(ArithmeticError):
            agg.retract(None, -9223372036854775808)

    def test_integer_overflow_wraps_by_default(self):
        cases = (
            ("TINYINT", 127, 1, -128, -128, -1, 127),
            ("SMALLINT", 32767, 1, -32768, -32768, -1, 32767),
            ("INT", 2147483647, 1, -2147483648, -2147483648, -1, 2147483647),
            ("BIGINT", 9223372036854775807, 1, -9223372036854775808,
             -9223372036854775808, -1, 9223372036854775807),
        )
        for sql_type, high, one, wrapped_high, low, minus_one, wrapped_low in cases:
            agg = _make("sum", sql_type)
            self.assertEqual(agg.agg(high, one), wrapped_high)
            self.assertEqual(agg.agg(low, minus_one), wrapped_low)
            self.assertEqual(agg.retract(low, one), wrapped_low)
            self.assertEqual(agg.retract(high, minus_one), wrapped_high)
            self.assertEqual(agg.retract(None, low), low)

    def test_float_sum(self):
        agg = _make("sum", "FLOAT")

        self.assertEqual(agg.agg(None, 10.0), 10.0)
        self.assertEqual(agg.agg(1.0, 10.0), 11.0)
        self.assertEqual(agg.retract(10.0, 5.0), 5.0)
        self.assertEqual(agg.retract(None, 5.0), -5.0)

    def test_double_sum(self):
        agg = _make("sum", "DOUBLE")

        self.assertEqual(agg.agg(1.5, 2.25), 3.75)
        self.assertEqual(agg.agg(None, 10.0), 10.0)
        self.assertEqual(agg.agg(1.0, 10.0), 11.0)
        self.assertEqual(agg.retract(10.0, 5.0), 5.0)
        self.assertEqual(agg.retract(None, 5.0), -5.0)

    def test_decimal_sum(self):
        agg = _make("sum", "DECIMAL(10,2)")

        self.assertEqual(agg.agg(None, BigDecimal("10.00")), BigDecimal("10.00"))
        self.assertEqual(agg.agg(BigDecimal("1.23"), BigDecimal("4.56")), BigDecimal("5.79"))
        self.assertEqual(agg.retract(BigDecimal("10.00"), BigDecimal("5.00")), BigDecimal("5.00"))
        self.assertEqual(agg.retract(None, BigDecimal("5.00")), BigDecimal("-5.00"))

    def test_decimal_high_precision_sum(self):
        agg = _make("sum", "DECIMAL(38,0)")

        result = agg.agg(
            BigDecimal("12345678901234567890123456789012345678"),
            BigDecimal("1"),
        )

        self.assertEqual(
            result,
            BigDecimal("12345678901234567890123456789012345679"),
        )


class FieldProductAggTest(unittest.TestCase):

    @staticmethod
    def to_decimal(value, precision: int = 10, scale: int = 0) -> "BigDecimal":
        return Decimal.from_big_decimal(BigDecimal(str(value)), precision, scale).to_big_decimal()

    def test_int(self):
        agg = _make("product", "INT")
        self.assertIsInstance(agg, FieldProductAgg)

        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 10)
        self.assertEqual(agg.retract(10, 5), 2)
        self.assertIsNone(agg.retract(None, 5))

    def test_byte(self):
        agg = _make("product", "TINYINT")

        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 10)
        self.assertEqual(agg.retract(10, 5), 2)
        self.assertIsNone(agg.retract(None, 5))

    def test_short(self):
        agg = _make("product", "SMALLINT")

        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 10)
        self.assertEqual(agg.retract(10, 5), 2)
        self.assertIsNone(agg.retract(None, 5))

    def test_long(self):
        agg = _make("product", "BIGINT")

        self.assertEqual(agg.agg(None, 10), 10)
        self.assertEqual(agg.agg(1, 10), 10)
        self.assertEqual(agg.retract(10, 5), 2)
        self.assertIsNone(agg.retract(None, 5))

    def test_float(self):
        agg = _make("product", "FLOAT")

        self.assertEqual(agg.agg(None, 10.0), 10.0)
        self.assertEqual(agg.agg(1.0, 10.0), 10.0)
        self.assertEqual(agg.retract(10.0, 5.0), 2.0)
        self.assertIsNone(agg.retract(None, 5.0))

    def test_double(self):
        agg = _make("product", "DOUBLE")

        self.assertEqual(agg.agg(None, 10.0), 10.0)
        self.assertEqual(agg.agg(1.0, 10.0), 10.0)
        self.assertEqual(agg.retract(10.0, 5.0), 2.0)
        self.assertIsNone(agg.retract(None, 5.0))

    def test_decimal_no_precision_scale(self):
        agg = _make("product", "DECIMAL")

        self.assertEqual(agg.agg(None, self.to_decimal(10)), self.to_decimal(10))
        self.assertEqual(agg.agg(self.to_decimal(1), self.to_decimal(10)), self.to_decimal(10))
        self.assertEqual(agg.agg(self.to_decimal(1.3), self.to_decimal(10)), self.to_decimal(10))
        self.assertEqual(agg.agg(self.to_decimal(1.5), self.to_decimal(10)), self.to_decimal(20))
        self.assertEqual(agg.retract(self.to_decimal(10), self.to_decimal(5)), self.to_decimal(2))
        self.assertIsNone(agg.retract(None, self.to_decimal(5)))

    def test_decimal(self):
        agg = _make("product", "DECIMAL(8,2)")

        self.assertEqual(agg.agg(BigDecimal("1.50"), BigDecimal("2.00")), BigDecimal("3.00"))
        self.assertEqual(agg.agg(BigDecimal("1.50"), BigDecimal("2.01")), BigDecimal("3.02"))
        self.assertEqual(agg.retract(BigDecimal("3.00"), BigDecimal("2.00")), BigDecimal("1.50"))
        self.assertEqual(agg.agg(None, self.to_decimal(10.15)), self.to_decimal(10.15))
        self.assertIsNone(agg.retract(None, self.to_decimal(5.02)))

    def test_numeric(self):
        agg = _make("product", "NUMERIC(12,2)")

        self.assertEqual(agg.agg(None, self.to_decimal(10, 12, 2)), self.to_decimal(10, 12, 2))
        self.assertEqual(agg.agg(self.to_decimal(1), self.to_decimal(10, 12, 2)), self.to_decimal(10, 12, 2))
        self.assertEqual(agg.retract(self.to_decimal(10), self.to_decimal(5, 12, 2)), self.to_decimal(2, 12, 2))
        self.assertIsNone(agg.retract(None, self.to_decimal(5, 12, 2)))

    def test_dec(self):
        agg = _make("product", "DEC(12)")

        self.assertEqual(agg.agg(None, self.to_decimal(10, 12)), self.to_decimal(10, 12))
        self.assertEqual(agg.agg(self.to_decimal(1), self.to_decimal(10, 12)), self.to_decimal(10, 12))
        self.assertEqual(agg.retract(self.to_decimal(10), self.to_decimal(5, 12)), self.to_decimal(2, 12))
        self.assertIsNone(agg.retract(None, self.to_decimal(5, 12)))

    def test_byte_overflow(self):
        agg = _make("product", "TINYINT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.agg(64, 2)

        with self.assertRaises(ArithmeticError):
            agg.agg(-64, 4)

    def test_short_overflow(self):
        agg = _make("product", "SMALLINT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.agg(1000, 100)

        with self.assertRaises(ArithmeticError):
            agg.agg(-32768, 2)

    def test_int_overflow(self):
        agg = _make("product", "INT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.agg(100000, 100000)

        with self.assertRaises(ArithmeticError):
            agg.agg(-2147483648, -1)

    def test_long_overflow(self):
        agg = _make("product", "BIGINT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.agg(9223372036854775807, 2)

        with self.assertRaises(ArithmeticError):
            agg.agg(-9223372036854775808, -1)

    def test_byte_retract_overflow(self):
        agg = _make("product", "TINYINT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-128, -1)

    def test_short_retract_overflow(self):
        agg = _make("product", "SMALLINT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-32768, -1)

    def test_int_retract_overflow(self):
        agg = _make("product", "INT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-2147483648, -1)

    def test_long_retract_overflow(self):
        agg = _make("product", "BIGINT", _fail_on_overflow("product"))

        with self.assertRaises(ArithmeticError):
            agg.retract(-9223372036854775808, -1)

    def test_integer_overflow_wraps_by_default(self):
        agg = _make("product", "TINYINT")
        self.assertEqual(agg.agg(64, 2), -128)
        self.assertEqual(agg.agg(-64, 4), 0)
        self.assertEqual(agg.retract(-128, -1), -128)

        agg = _make("product", "SMALLINT")
        self.assertEqual(agg.agg(1000, 100), -31072)
        self.assertEqual(agg.agg(-32768, 2), 0)
        self.assertEqual(agg.retract(-32768, -1), -32768)

        agg = _make("product", "INT")
        self.assertEqual(agg.agg(100000, 100000), 1410065408)
        self.assertEqual(agg.agg(-2147483648, -1), -2147483648)
        self.assertEqual(agg.retract(-2147483648, -1), -2147483648)
        self.assertEqual(agg.retract(-7, 2), -3)

        agg = _make("product", "BIGINT")
        self.assertEqual(agg.agg(9223372036854775807, 2), -2)
        self.assertEqual(agg.agg(-9223372036854775808, -1), -9223372036854775808)
        self.assertEqual(agg.retract(-9223372036854775808, -1), -9223372036854775808)

    def test_null_inputs(self):
        agg = _make("product", "INT")

        self.assertEqual(agg.agg(None, 5), 5)
        self.assertEqual(agg.agg(5, None), 5)
        self.assertIsNone(agg.agg(None, None))

        self.assertEqual(agg.retract(5, None), 5)
        self.assertIsNone(agg.retract(None, 5))
        self.assertIsNone(agg.retract(None, None))

    def test_long_boundary_product(self):
        agg = _make("product", "BIGINT")

        self.assertEqual(
            agg.agg(3037000499, 3037000499),
            9223372030926249001,
        )
        self.assertEqual(
            agg.agg(3037000500, 3037000500),
            -9223372036709301616,
        )

        failing = _make("product", "BIGINT", _fail_on_overflow("product"))
        with self.assertRaises(ArithmeticError):
            failing.agg(3037000500, 3037000500)

    def test_non_numeric_type_rejected_at_construction(self):
        with self.assertRaises(ValueError) as ctx:
            _make("product", "VARCHAR")

        self.assertIn("numeric", str(ctx.exception))

    def test_decimal_high_precision_product(self):
        agg = _make("product", "DECIMAL(38,0)")

        left = BigDecimal("1234567890123456789")
        right = BigDecimal("1000000000000000001")

        result = agg.agg(left, right)

        self.assertEqual(
            result,
            BigDecimal("1234567890123456790234567890123456789"),
        )

        result = agg.agg(
            BigDecimal("9999999999999999999"),
            BigDecimal("9999999999999999999"),
        )

        self.assertEqual(
            result,
            BigDecimal("99999999999999999980000000000000000001"),
        )

        # with scale
        agg = _make("product", "DECIMAL(38,18)")

        result = agg.agg(
            BigDecimal("1.234567890123456789"),
            BigDecimal("2.000000000000000001"),
        )
        self.assertEqual(
            result,
            BigDecimal("2.469135780246913579"),
        )

    def test_decimal_product_precision_overflow(self):
        agg = _make("product", "DECIMAL(38,0)")

        # digits > precision, so return None
        self.assertIsNone(agg.agg(
            BigDecimal("99999999999999999999999999999999999999"),
            BigDecimal("10"),
        ))

        self.assertIsNone(agg.agg(
            BigDecimal("9999999999999999999"),
            BigDecimal("99999999999999999991"),
        ))

    def test_decimal_divide_requires_exact_result(self):
        agg = _make("product", "DECIMAL(38,0)")

        with self.assertRaises(ArithmeticError):
            agg.retract(
                BigDecimal("1"),
                BigDecimal("3"),
            )

        agg = _make("product", "DECIMAL(38,18)")

        with self.assertRaises(ArithmeticError):
            agg.retract(
                BigDecimal("1.000000000000000000"),
                BigDecimal("3.000000000000000000"),
            )

    def test_decimal_divide_high_precision_exact(self):
        agg = _make("product", "DECIMAL(38,0)")

        result = agg.retract(
            BigDecimal("99999999999999999999999999999999999998"),
            BigDecimal("2"),
        )

        self.assertEqual(
            result,
            BigDecimal("49999999999999999999999999999999999999"),
        )

    def test_float_divide_by_zero(self):
        agg = _make("product", "FLOAT")

        self.assertTrue(math.isnan(agg.retract(0.0, 0.0)))
        self.assertTrue(math.isinf(agg.retract(1.0, 0.0)))
        self.assertEqual(agg.retract(1.0, 0.0),  float("inf"))
        self.assertEqual(agg.retract(-1.0, 0.0), float("-inf"))


class FieldMaxAggTest(unittest.TestCase):

    def test_numeric_max(self):
        agg = _make("max", "INT")
        self.assertIsInstance(agg, FieldMaxAgg)
        self.assertEqual(agg.agg(3, 7), 7)
        self.assertEqual(agg.agg(7, 3), 7)
        self.assertEqual(agg.agg(5, 5), 5)

    def test_string_max(self):
        agg = _make("max", "VARCHAR")
        self.assertEqual(agg.agg("apple", "banana"), "banana")
        self.assertEqual(agg.agg("banana", "apple"), "banana")

    def test_date_max(self):
        agg = _make("max", "DATE")
        d1 = datetime.date(2020, 1, 1)
        d2 = datetime.date(2025, 6, 15)
        self.assertEqual(agg.agg(d1, d2), d2)
        self.assertEqual(agg.agg(d2, d1), d2)

    def test_null_inputs_return_non_null_operand(self):
        agg = _make("max", "INT")
        self.assertEqual(agg.agg(None, 5), 5)
        self.assertEqual(agg.agg(5, None), 5)
        self.assertIsNone(agg.agg(None, None))


class FieldMinAggTest(unittest.TestCase):

    def test_numeric_min(self):
        agg = _make("min", "INT")
        self.assertIsInstance(agg, FieldMinAgg)
        self.assertEqual(agg.agg(3, 7), 3)
        self.assertEqual(agg.agg(7, 3), 3)
        self.assertEqual(agg.agg(5, 5), 5)

    def test_string_min(self):
        agg = _make("min", "VARCHAR")
        self.assertEqual(agg.agg("apple", "banana"), "apple")

    def test_null_inputs_return_non_null_operand(self):
        agg = _make("min", "INT")
        self.assertEqual(agg.agg(None, 5), 5)
        self.assertEqual(agg.agg(5, None), 5)
        self.assertIsNone(agg.agg(None, None))


class FieldBoolOrAggTest(unittest.TestCase):

    def test_truth_table(self):
        agg = _make("bool_or", "BOOLEAN")
        self.assertIsInstance(agg, FieldBoolOrAgg)
        self.assertTrue(agg.agg(True, True))
        self.assertTrue(agg.agg(True, False))
        self.assertTrue(agg.agg(False, True))
        self.assertFalse(agg.agg(False, False))

    def test_null_inputs_return_non_null_operand(self):
        agg = _make("bool_or", "BOOLEAN")
        self.assertTrue(agg.agg(None, True))
        self.assertFalse(agg.agg(False, None))
        self.assertIsNone(agg.agg(None, None))

    def test_non_boolean_type_rejected_at_construction(self):
        with self.assertRaises(ValueError) as ctx:
            _make("bool_or", "INT")
        self.assertIn("BOOLEAN", str(ctx.exception))


class FieldBoolAndAggTest(unittest.TestCase):

    def test_truth_table(self):
        agg = _make("bool_and", "BOOLEAN")
        self.assertIsInstance(agg, FieldBoolAndAgg)
        self.assertTrue(agg.agg(True, True))
        self.assertFalse(agg.agg(True, False))
        self.assertFalse(agg.agg(False, True))
        self.assertFalse(agg.agg(False, False))

    def test_null_inputs_return_non_null_operand(self):
        agg = _make("bool_and", "BOOLEAN")
        self.assertTrue(agg.agg(None, True))
        self.assertFalse(agg.agg(False, None))
        self.assertIsNone(agg.agg(None, None))

    def test_non_boolean_type_rejected_at_construction(self):
        with self.assertRaises(ValueError) as ctx:
            _make("bool_and", "VARCHAR")
        self.assertIn("BOOLEAN", str(ctx.exception))


class FieldListaggAggTest(unittest.TestCase):

    def test_default_delimiter(self):
        agg = _make("listagg", "STRING")
        self.assertIsInstance(agg, FieldListaggAgg)

        self.assertEqual(
            agg.agg("user1", "user2"),
            "user1,user2",
        )

    def test_default_delimiter_distinct(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({'fields.field0.distinct': True}))
        )

        result = reduce(
            agg.agg,
            [
                "user1",
                "user2",
                "user1",
                "user3",
            ],
        )

        self.assertEqual(result, "user1,user2,user3")

    def test_whitespace_delimiter_distinct(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({
                'fields.field0.list-agg-delimiter': '',
                'fields.field0.distinct': True,
            }))
        )

        result = reduce(
            agg.agg,
            [
                "AB",
                "AB C",
                "D",
                "EF",
                "G ",
            ],
        )
        self.assertEqual(result, "ABCDEFG")

    def test_custom_delimiter_empty_strings(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({
                'fields.field0.list-agg-delimiter': ';',
                'fields.field0.distinct': True
            })),
        )

        result = reduce(
            agg.agg,
            [
                "",
                "",
            ],
        )

        self.assertEqual(result, "")

    def test_default_delimiter_distinct_multi_user(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({'fields.field0.distinct': True})),
        )

        result = reduce(
            agg.agg,
            [
                "user1",
                "user2",
                "user1,user3",
            ],
        )

        self.assertEqual(result, "user1,user2,user3")

    def test_default_delimiter_distinct_empty_left(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({'fields.field0.distinct': True})),
        )

        result = reduce(
            agg.agg,
            [
                "",
                "user2",
                "user1,user3",
            ],
        )

        self.assertEqual(result, "user2,user1,user3")

    def test_custom_delimiter_distinct_multi_kv(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({
                'fields.field0.list-agg-delimiter': ';',
                'fields.field0.distinct': True
            }))
        )

        result = reduce(
            agg.agg,
            [
                "k1=v1;k2=v2",
                "k1=v1;k3=v3",
                "",
            ],
        )

        self.assertEqual(result, "k1=v1;k2=v2;k3=v3")

    def test_custom_delimiter_whitespace(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({
                'fields.field0.list-agg-delimiter': ' ',
                'fields.field0.distinct': True
            })),
        )

        result = reduce(
            agg.agg,
            [
                "k1=v1 k2=v2",
                " k1=v1  k3=v3",
                " ",
            ],
        )

        self.assertEqual(result, "k1=v1 k2=v2 k3=v3")

    def test_default_delimiter_distinct_multi_duplicate_kv(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({'fields.field0.distinct': True}))
        )

        result = reduce(
            agg.agg,
            [
                "k1=v1,k2=v2",
                "k1=v1,k2=v3",
                "",
            ],
        )

        self.assertEqual(result, "k1=v1,k2=v2,k2=v3")

    def test_custom_delimiter(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({'fields.field0.list-agg-delimiter': '-'})),
        )

        self.assertEqual(
            agg.agg("user1", "user2"),
            "user1-user2",
        )

    def test_distinct_should_not_match_substring(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({'fields.field0.distinct': True})),
        )

        result = agg.agg(
            "abc,def,asd",
            "ab,xy",
        )

        self.assertEqual(
            result,
            "abc,def,asd,ab,xy",
        )

    def test_distinct_substring_custom_delimiter(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({
                'fields.field0.list-agg-delimiter': ';',
                'fields.field0.distinct': True
            })),
        )

        result = agg.agg(
            "abc;def;asd",
            "ab;xy;def",
        )

        self.assertEqual(
            result,
            "abc;def;asd;ab;xy",
        )

    def test_ignore_blank_values(self):
        agg = _make("listagg", "STRING")

        result = reduce(
            agg.agg,
            [
                "user1",
                "",
                " ",
                "   ",
                "\t",
                "\n",
                "\r",
                "\r\n",
                " \t\n ",
                " \t\n\r\n \u3000 ",
                "user2",
                "\u3000",
                "\u2000",
            ],
        )

        self.assertEqual(
            result,
            "user1,user2",
        )

    def test_distinct_ignore_blank_values(self):
        agg = _make(
            "listagg",
            "STRING",
            CoreOptions(Options({'fields.field0.distinct': True})),
        )

        result = reduce(
            agg.agg,
            [
                "user1",
                "user2",
                "user1",
                "user3",
                "",
                " ",
                "   ",
                "\t",
                "\n",
                "\r",
                "\r\n",
                " \t\n ",
                " \t\n\r\n \u3000 ",
                "user2",
                "user3",
                "\u3000",
                "\u2000",
            ],
        )

        self.assertEqual(
            result,
            "user1,user2,user3",
        )

    def test_first_non_blank_value_without_leading_delimiter(self):
        agg = _make("listagg", "STRING")

        acc = None
        acc = agg.agg(acc, " ")
        acc = agg.agg(acc, "first line")

        self.assertEqual(
            acc,
            "first line",
        )


class FieldCollectAggTest(unittest.TestCase):

    def _make(self, distinct, element_type=None, count_limit=None):
        if element_type is None:
            element_type = AtomicType("INT")

        raw = {"fields.field0.distinct": distinct}
        if count_limit is not None:
            raw["fields.field0.count-limit"] = count_limit
        options = CoreOptions(Options(raw))

        return create_field_aggregator(
            ArrayType(True, element_type),
            "field0",
            "collect",
            options=options,
        )

    def row(self, *values, fields: List[DataField]):
        return GenericRow(list(values), fields)

    def test_field_collect_agg_with_distinct(self):
        agg = self._make(distinct=True)
        self.assertIsInstance(agg, FieldCollectAgg)

        self.assertIsNone(agg.agg(None, None))

        result = agg.agg(None, [1, 1, 2])
        self.assertEqual(result, [1, 2])

        result = agg.agg([1, 1, 2], [2, 3])
        self.assertEqual(result, [1, 2, 3])

    def test_field_collect_agg_without_distinct(self):
        agg = self._make(distinct=False)

        self.assertIsNone(agg.agg(None, None))

        result = agg.agg(None, [1, 1, 2])
        self.assertEqual(result, [1, 1, 2])

        result = agg.agg([1, 1, 2], [2, 3])
        self.assertEqual(result, [1, 1, 2, 2, 3])

    def test_field_collect_agg_retract(self):
        agg = self._make(distinct=True)

        result = agg.retract([1, 2, 3], [1])
        self.assertEqual(result, [2, 3])
        self.assertIsNone(agg.retract(None, [1]))
        self.assertEqual(agg.retract([1, 2], None), [1, 2])

    def test_field_collect_agg_retract_duplicate_elements(self):
        # primitive type
        agg = self._make(distinct=True)

        self.assertEqual(
            agg.retract([1, 1, 2, 2, 3], [1, 2, 3]),
            [1, 2],
        )

        # row type
        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "name", AtomicType("STRING")),
        ]
        agg = self._make(
            distinct=True,
            element_type=RowType(True, fields),
        )

        self.assertEqual(
            agg.retract(
                [
                    self.row(1, "A", fields=fields),
                    self.row(1, "A", fields=fields),
                    self.row(1, "B", fields=fields),
                    self.row(2, "B", fields=fields),
                ],
                [
                    self.row(1, "A", fields=fields),
                    self.row(2, "B", fields=fields),
                ],
            ),
            [
                self.row(1, "A", fields=fields),
                self.row(1, "B", fields=fields),
            ],
        )

        # array type
        agg = self._make(
            distinct=True,
            element_type=ArrayType(True, AtomicType("INT")),
        )

        self.assertEqual(
            agg.retract(
                [[1, 1], [1, 1], [1, 2], [2, 1]],
                [[1, 1], [1, 2]],
            ),
            [[1, 1], [2, 1]],
        )

        # map type
        agg = self._make(
            distinct=True,
            element_type=MapType(True, AtomicType("INT"), AtomicType("STRING")),
        )

        self.assertEqual(
            agg.retract(
                [{1: "A"}, {1: "A"}, {1: "A", 2: "B"}, {1: "C"}],
                [{1: "A"}, {2: "B", 1: "A"}],
            ),
            [{1: "A"}, {1: "C"}],
        )

    def test_field_collect_agg_with_row_type(self):
        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "name", AtomicType("STRING")),
        ]
        agg = self._make(
            distinct=True,
            element_type=RowType(True, fields),
        )

        input1 = [
            self.row(1, "A", fields=fields),
            self.row(1, "B", fields=fields),
        ]

        result = agg.agg(None, input1)
        self.assertEqual(result, input1)

        input2 = [
            self.row(1, "A", fields=fields),
            self.row(2, "A", fields=fields),
        ]

        result = agg.agg(input1, input2)
        self.assertEqual(result, [
            self.row(1, "A", fields=fields),
            self.row(1, "B", fields=fields),
            self.row(2, "A", fields=fields),
        ])

        # retract
        result = agg.retract(
            [
                self.row(1, "A", fields=fields),
                self.row(1, "B", fields=fields),
                self.row(2, "B", fields=fields),
            ],
            [
                self.row(1, "A", fields=fields),
                self.row(2, "B", fields=fields),
            ],
        )
        self.assertEqual(result, [self.row(1, "B", fields=fields)])

    def test_field_collect_agg_with_array_type(self):
        agg = self._make(
            distinct=True,
            element_type=ArrayType(True, AtomicType("INT")),
        )

        input1 = [[1, 1], [1, 2]]
        acc = agg.agg(None, input1)
        self.assertEqual(acc, input1)

        input2 = [[1, 1], [1, 2], [2, 1]]
        acc = agg.agg(acc, input2)
        self.assertEqual(acc, [[1, 1], [1, 2], [2, 1]])

        # retract
        acc = agg.retract(
            [[1, 1], [1, 2], [2, 1]],
            [[1, 1], [1, 2]],
        )
        self.assertEqual(acc, [[2, 1]])

    def test_field_collect_agg_with_map_type(self):
        agg = self._make(
            distinct=True,
            element_type=MapType(
                True,
                AtomicType("INT"),
                AtomicType("STRING"),
            ),
        )

        input1 = [{1: "A"}, {1: "A", 2: "B"}]
        acc = agg.agg(None, input1)
        self.assertEqual(acc, input1)

        input2 = [{1: "A"}, {2: "B", 1: "A"}, {1: "C"}]
        acc = agg.agg(acc, input2)
        self.assertEqual(acc, [{1: "A"}, {1: "A", 2: "B"}, {1: "C"}])

        # retract
        acc = agg.retract(
            [{1: "A"}, {1: "A", 2: "B"}, {1: "C"}],
            [{1: "A"}, {2: "B", 1: "A"}],
        )
        self.assertEqual(acc, [{1: "C"}])

    def test_field_collect_agg_count_limit_positive(self):
        agg = self._make(distinct=False, count_limit=2)

        acc = agg.agg(None, [1, 2])
        self.assertEqual(acc, [1, 2])

        acc = agg.agg(acc, [3, 4])
        self.assertEqual(acc, [1, 2])

    def test_field_collect_agg_count_limit_negative(self):
        agg = self._make(distinct=False, count_limit=-2)

        acc = agg.agg(None, [1, 2])
        self.assertEqual(acc, [1, 2])

        acc = agg.agg(acc, [3, 4])
        self.assertEqual(acc, [3, 4])

        acc = agg.agg(acc, [5])
        self.assertEqual(acc, [4, 5])

    def test_field_collect_agg_count_limit_with_distinct(self):
        # The example from the Java docs.
        agg = self._make(distinct=True, count_limit=2)
        self.assertEqual(agg.agg(None, [1, 2, 1, 3]), [1, 2])

        agg = self._make(distinct=True, count_limit=-2)
        self.assertEqual(agg.agg(None, [1, 2, 1, 3]), [1, 3])

    def test_field_collect_agg_count_limit_with_distinct_across_inputs(self):
        agg = self._make(distinct=True, count_limit=2)

        acc = agg.agg(None, [1, 1, 2])
        self.assertEqual(acc, [1, 2])

        acc = agg.agg(acc, [2, 3])
        self.assertEqual(acc, [1, 2])

        agg = self._make(distinct=True, count_limit=-2)

        acc = agg.agg(None, [1, 1, 2])
        self.assertEqual(acc, [1, 2])

        acc = agg.agg(acc, [2, 3])
        self.assertEqual(acc, [2, 3])

    def test_field_collect_agg_count_limit_without_distinct_keeps_duplicates(self):
        agg = self._make(distinct=False, count_limit=3)

        self.assertEqual(agg.agg(None, [1, 1, 2, 3]), [1, 1, 2])

        agg = self._make(distinct=False, count_limit=-3)
        self.assertEqual(agg.agg(None, [1, 1, 2, 3]), [1, 2, 3])

    def test_field_collect_agg_count_limit_zero_returns_empty(self):
        for limit in (0, -0):
            agg = self._make(distinct=False, count_limit=limit)
            self.assertEqual(agg.agg(None, [1, 2]), [])

    def _assert_collect_forward_equals_reversed(
            self, distinct, count_limit, older, newer, expected
    ):
        agg = self._make(distinct=distinct, count_limit=count_limit)
        forward = agg.agg(agg.agg(None, older), newer)
        reversed_result = agg.agg_reversed(agg.agg_reversed(None, newer), older)
        self.assertEqual(forward, expected)
        self.assertEqual(reversed_result, expected)

    def test_field_collect_agg_forward_vs_reversed_reviewer_repro(self):
        older = [1, 2]
        newer = [3, 4]
        self._assert_collect_forward_equals_reversed(
            False, 2, older, newer, [1, 2]
        )
        self._assert_collect_forward_equals_reversed(
            False, -2, older, newer, [3, 4]
        )

    def test_field_collect_agg_forward_vs_reversed_java_matrix(self):
        older = [2, 1, 2]
        newer = [3, 3, 1]
        cases = [
            (False, 3, [2, 1, 2]),
            (True, 3, [2, 1, 3]),
            (False, -3, [3, 3, 1]),
            (True, -3, [2, 3, 1]),
            (False, 0, []),
            (True, 0, []),
        ]
        for distinct, count_limit, expected in cases:
            self._assert_collect_forward_equals_reversed(
                distinct, count_limit, older, newer, expected
            )

    def test_field_collect_agg_set_dedupe_for_atomic_types(self):
        for sql_type in (
                "INT", "STRING", "BOOLEAN", "DECIMAL(10, 2)",
                "DATE", "VARBINARY(8)", "TIMESTAMP(6)",
        ):
            agg = self._make(distinct=True, element_type=AtomicType(sql_type))
            self.assertTrue(agg._set_dedupe, sql_type)

        agg = self._make(distinct=False)
        self.assertFalse(agg._set_dedupe)

        agg = self._make(distinct=True, element_type=AtomicType("BLOB"))
        self.assertFalse(agg._set_dedupe)

    def test_field_collect_agg_set_dedupe_across_inputs(self):
        agg = self._make(distinct=True)
        self.assertTrue(agg._set_dedupe)

        acc = agg.agg(None, [1, 2, 2])
        acc = agg.agg(acc, [2, 3, 3])
        self.assertEqual(acc, [1, 2, 3])

    def test_field_collect_agg_set_dedupe_with_count_limit(self):
        agg = self._make(distinct=True, count_limit=2)
        self.assertTrue(agg._set_dedupe)
        self.assertEqual(agg.agg(None, [1, 1, 2, 3]), [1, 2])

        agg = self._make(distinct=True, count_limit=-2)
        self.assertEqual(agg.agg(None, [1, 2, 1, 3]), [1, 3])

        agg = self._make(distinct=True, count_limit=0)
        self.assertEqual(agg.agg(None, [1, 2]), [])

    def test_field_collect_agg_list_dedupe_for_array_and_map(self):
        agg = self._make(
            distinct=True,
            element_type=ArrayType(True, AtomicType("INT")),
        )
        self.assertFalse(agg._set_dedupe)
        self.assertEqual(agg.agg(None, [[1], [1], [2]]), [[1], [2]])

        acc = agg.agg([[1], [2]], [[2], [3]])
        self.assertEqual(acc, [[1], [2], [3]])

        agg = self._make(
            distinct=True,
            element_type=MapType(True, AtomicType("INT"), AtomicType("STRING")),
        )
        self.assertFalse(agg._set_dedupe)
        self.assertEqual(
            agg.agg(None, [{1: "A"}, {1: "A"}, {2: "B"}]),
            [{1: "A"}, {2: "B"}],
        )

    def test_field_collect_agg_row_same_value_different_field_name(self):
        fields_a = [DataField(0, "id", AtomicType("INT"))]
        fields_b = [DataField(0, "other", AtomicType("INT"))]
        agg = self._make(
            distinct=True,
            element_type=RowType(True, fields_a),
        )
        self.assertFalse(agg._set_dedupe)

        left = self.row(1, fields=fields_a)
        right = self.row(1, fields=fields_b)
        self.assertEqual(agg.agg(None, [left, right]), [left])

    def test_field_collect_agg_float_nan_signed_zero_and_binary(self):
        agg = self._make(distinct=True, element_type=AtomicType("DOUBLE"))
        self.assertTrue(agg._set_dedupe)

        nan = float("nan")
        result = agg.agg(None, [nan, float("nan"), 1.0])
        self.assertEqual(len(result), 3)
        self.assertTrue(math.isnan(result[0]))
        self.assertTrue(math.isnan(result[1]))
        self.assertEqual(result[2], 1.0)

        self.assertEqual(agg.agg(None, [0.0, -0.0, 1.0]), [0.0, 1.0])

        agg = self._make(distinct=True, element_type=AtomicType("VARBINARY(8)"))
        self.assertEqual(
            agg.agg(None, [b"\x01\x02", bytes([1, 2]), b"\x03"]),
            [b"\x01\x02", b"\x03"],
        )


class FieldNestedUpdateAggTest(unittest.TestCase):
    IDENTIFIER = "nested_update"

    DEFAULT_FIELDS = [
        DataField(0, "k0", AtomicType("INT")),
        DataField(1, "k1", AtomicType("INT")),
        DataField(2, "v", AtomicType("STRING")),
    ]

    SEQUENCE_FIELDS = [
        DataField(0, "k0", AtomicType("INT")),
        DataField(1, "k1", AtomicType("INT")),
        DataField(2, "v", AtomicType("STRING")),
        DataField(3, "seq", AtomicType("INT")),
    ]

    def _make_data_type(self, fields: List[DataField] = None):
        if fields is None:
            fields = self.DEFAULT_FIELDS
        return ArrayType(
            True,
            RowType(True, fields)
        )

    def _make(self, data_type, options: CoreOptions = None):
        """Build an aggregator through the public registry path so we also
        exercise the registered factory (including its type validation).
        """
        if options is None:
            options = CoreOptions(Options.from_none())

        return create_field_aggregator(
            data_type, "field0", self.IDENTIFIER, options=options
        )

    def row(self, *values, fields: List[DataField] = None):
        if fields is None:
            fields = self.DEFAULT_FIELDS
        return GenericRow(list(values), fields)

    def test_field_nested_update(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(Options(
                {
                    'fields.field0.nested-key': 'k0,k1'
                }
            ))
        )
        self.assertIsInstance(agg, FieldNestedUpdateAgg)

        accumulator = None

        current: InternalRow = self.row(0, 0, "A")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [self.row(0, 0, "A")])

        current = self.row(0, 1, "B")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 0, "A"),
            self.row(0, 1, "B"),
        ])

        current = self.row(0, 1, "b")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 0, "A"),
            self.row(0, 1, "b"),
        ])

        accumulator = agg.retract(accumulator, [self.row(0, 1, "b")])
        self.assertCountEqual(accumulator, [self.row(0, 0, "A")])

    def test_field_nested_append(self):
        agg = self._make(self._make_data_type())

        accumulator = None

        current = self.row(0, 1, "B")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B")])

        current = self.row(0, 1, "b")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B"),
            self.row(0, 1, "b"),
        ])

        accumulator = agg.retract(accumulator, [self.row(0, 1, "b")])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B")])

    def test_field_nested_append_retract_removes_one_copy(self):
        agg = self._make(self._make_data_type())

        accumulator = agg.agg(None, [self.row(0, 1, "B")])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B")])
        accumulator = agg.agg(accumulator, [self.row(0, 2, "C")])

        accumulator = agg.retract(accumulator, [self.row(0, 1, "B")])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B"), self.row(0, 2, "C")])

        accumulator = agg.retract(accumulator, [self.row(0, 1, "B")])
        self.assertCountEqual(accumulator, [self.row(0, 2, "C")])

    def test_field_nested_update_with_sequence_field_prerequisite(self):
        # nested-sequence-field without nested-key should fail
        with self.assertRaisesRegex(
                ValueError,
                "Option 'fields.<field-name>.nested-sequence-field' requires "
                "'fields.<field-name>.nested-key' to be configured.",
        ):
            self._make(
                self._make_data_type(fields=self.SEQUENCE_FIELDS),
                CoreOptions(
                    Options(
                        {
                            "fields.field0.nested-sequence-field": "seq"
                        }
                    )
                )
            )

        seq_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                    }
                )
            )
        )

        self.assertIsInstance(seq_agg, FieldNestedUpdateAgg)

        accumulator = None

        accumulator = seq_agg.agg(accumulator, [self.row(0, 1, "A", 1)])
        accumulator = seq_agg.agg(accumulator, [self.row(0, 1, "B", 2)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B", 2)])

        # older sequence value should be ignored
        accumulator = seq_agg.agg(accumulator, [self.row(0, 1, "b_Late", 1)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B", 2)])

    def test_field_nested_update_with_nested_key_null_strategy_prerequisite(self):
        # nested-key-null-strategy requires nested-key
        with self.assertRaisesRegex(
                ValueError,
                "Option 'fields.<field-name>.nested-key-null-strategy' requires "
                "'fields.<field-name>.nested-key' to be configured.",
        ):
            self._make(
                self._make_data_type(fields=self.SEQUENCE_FIELDS),
                CoreOptions(
                    Options(
                        {
                            "fields.field0.nested-key-null-strategy": "merge"
                        }
                    )
                )
            )

        # merge strategy
        merge_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "merge",
                    }
                )
            )
        )

        merge_accumulator = None

        merge_accumulator = merge_agg.agg(merge_accumulator, [self.row(0, None, "A", 1)])
        self.assertCountEqual(merge_accumulator, [self.row(0, None, "A", 1)])

        # ignore strategy
        ignore_agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "ignore",
                    }
                )
            )
        )

        ignore_accumulator = None

        ignore_accumulator = ignore_agg.agg(ignore_accumulator, [self.row(0, 1, "A", 1)])
        ignore_accumulator = ignore_agg.agg(ignore_accumulator, [self.row(0, None, "B", 2)])
        self.assertCountEqual(ignore_accumulator, [self.row(0, 1, "A", 1)])

        # error strategy
        error_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "error",
                    }
                )
            )
        )

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            error_agg.agg(None, [self.row(0, None, "B", 2)])

    def test_field_nested_append_with_count_limit(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.count-limit": "2"
                    }
                )
            )
        )

        accumulator = None

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B")])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B")])

        accumulator = agg.agg(accumulator, [self.row(0, 1, "b")])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B"),
            self.row(0, 1, "b"),
        ])

        # count limit = 2
        # third element should be dropped
        accumulator = agg.agg(accumulator, [self.row(0, 1, "C")])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B"),
            self.row(0, 1, "b"),
        ])

    def test_field_nested_append_with_count_limit_on_first_input_array(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.count-limit": "2"
                    }
                )
            )
        )

        accumulator = agg.agg(
            None,
            [
                self.row(0, 1, "B"),
                None,
                self.row(0, 1, "b"),
                self.row(0, 1, "C"),
            ],
        )

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B"),
            self.row(0, 1, "b"),
        ])

    def test_field_nested_update_with_count_limit_updates_existing_key_at_limit_without_sequence(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.count-limit": "2"
                    }
                )
            )
        )

        accumulator = None

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B")])
        accumulator = agg.agg(accumulator, [self.row(1, 2, "C")])

        # update existing key when count limit reached
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B_updated")])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated"),
            self.row(1, 2, "C"),
        ])

        # new key exceeds limit, should be ignored
        accumulator = agg.agg(accumulator, [self.row(2, 3, "D")])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated"),
            self.row(1, 2, "C"),
        ])

    def test_field_nested_update_with_count_limit_on_first_input_array_without_sequence(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.count-limit": "2",
                    }
                )
            )
        )

        accumulator = agg.agg(
            None,
            [
                self.row(0, 1, "B"),
                self.row(1, 2, "C"),
                self.row(2, 3, "D"),
                self.row(0, 1, "B_updated"),
            ],
        )

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated"),
            self.row(1, 2, "C"),
        ])

    def test_field_nested_update_with_sequence_field(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                    }
                )
            )
        )

        accumulator = None

        current = self.row(0, 0, "A", 1)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [current])

        current = self.row(0, 1, "B", 2)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 0, "A", 1),
            self.row(0, 1, "B", 2),
        ])

        current = self.row(0, 1, "b", 3)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 0, "A", 1),
            self.row(0, 1, "b", 3),
        ])

        # lower sequence should be ignored
        current = self.row(0, 1, "B_late", 2)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 0, "A", 1),
            self.row(0, 1, "b", 3),
        ])

        accumulator = agg.retract(accumulator, [self.row(0, 1, "b", 3)])
        self.assertCountEqual(accumulator, [self.row(0, 0, "A", 1), ])

    def test_field_nested_update_with_multiple_sequence_fields(self):
        fields = self.DEFAULT_FIELDS + [
            DataField(3, "seq", AtomicType("INT")),
            DataField(4, "ts", AtomicType("TIMESTAMP(3)"))
        ]
        agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq,ts",
                    }
                )
            )
        )

        accumulator = None

        ts1 = Timestamp.from_epoch_millis(1000)
        ts2 = Timestamp.from_epoch_millis(2000)
        ts3 = Timestamp.from_epoch_millis(3000)

        accumulator = agg.agg(accumulator, [self.row(1, 0, "A", 1, ts2)])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 2, ts1)])
        self.assertCountEqual(accumulator, [
            self.row(1, 0, "A", 1, ts2),
            self.row(0, 1, "B", 2, ts1),
        ])

        accumulator = agg.agg(accumulator, [self.row(1, 1, "C", 1, ts2)])
        self.assertCountEqual(accumulator, [
            self.row(1, 0, "A", 1, ts2),
            self.row(0, 1, "B", 2, ts1),
            self.row(1, 1, "C", 1, ts2),
        ])

        # smaller second sequence should be ignored
        accumulator = agg.agg(accumulator, [self.row(1, 0, "A_late_updated_by_ts", 1, ts1)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(1, 0, "A", 1, ts2),
                self.row(0, 1, "B", 2, ts1),
                self.row(1, 1, "C", 1, ts2),
            ]
        )

        # same seq, larger ts should update
        accumulator = agg.agg(accumulator, [self.row(1, 0, "A_updated_by_ts", 1, ts3)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(1, 0, "A_updated_by_ts", 1, ts3),
                self.row(0, 1, "B", 2, ts1),
                self.row(1, 1, "C", 1, ts2),
            ]
        )

        # smaller first sequence ignored even with larger ts
        accumulator = agg.agg(accumulator, [self.row(0, 1, "b_ignored", 1, ts3)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(1, 0, "A_updated_by_ts", 1, ts3),
                self.row(0, 1, "B", 2, ts1),
                self.row(1, 1, "C", 1, ts2),
            ]
        )

        # same seq, larger ts
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B_updated_by_ts", 2, ts2)])

        self.assertCountEqual(
            accumulator,
            [
                self.row(1, 0, "A_updated_by_ts", 1, ts3),
                self.row(0, 1, "B_updated_by_ts", 2, ts2),
                self.row(1, 1, "C", 1, ts2),
            ]
        )

        # larger first sequence wins
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B_updated_by_seq", 3, ts1)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(1, 0, "A_updated_by_ts", 1, ts3),
                self.row(0, 1, "B_updated_by_seq", 3, ts1),
                self.row(1, 1, "C", 1, ts2),
            ]
        )

        accumulator = agg.retract(accumulator, [self.row(0, 1, "B_updated_by_seq", 3, ts1)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(1, 0, "A_updated_by_ts", 1, ts3),
                self.row(1, 1, "C", 1, ts2),
            ]
        )

    def test_field_nested_update_overwrite_on_equal_sequence(self):
        # Without sequence-field: always overwrite.
        no_seq_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(Options({"fields.field0.nested-key": "k0,k1"})),
        )
        accumulator = no_seq_agg.agg(None, [self.row(0, 1, "A", 1)])
        accumulator = no_seq_agg.agg(accumulator, [self.row(0, 1, "A_overwrite", 1)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_overwrite", 1)])

        # Default overwrite-on-equal (true).
        default_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                    }
                )
            ),
        )
        accumulator = default_agg.agg(None, [self.row(0, 1, "A", 2)])
        accumulator = default_agg.agg(accumulator, [self.row(0, 1, "A_eq", 2)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_eq", 2)])
        accumulator = default_agg.agg(accumulator, [self.row(0, 1, "A_greater", 3)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_greater", 3)])
        accumulator = default_agg.agg(accumulator, [self.row(0, 1, "A_late", 2)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_greater", 3)])

        # Explicit true.
        explicit_true_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "true",
                    }
                )
            ),
        )
        accumulator = explicit_true_agg.agg(None, [self.row(0, 1, "A", 5)])
        accumulator = explicit_true_agg.agg(accumulator, [self.row(0, 1, "A_eq", 5)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_eq", 5)])

        # Explicit false.
        false_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "false",
                    }
                )
            ),
        )
        accumulator = false_agg.agg(None, [self.row(0, 1, "A", 2)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_eq", 2)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A", 2)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_greater", 3)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_greater", 3)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_late", 2)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_greater", 3)])

        # NULL sequence (nulls first).
        accumulator = false_agg.agg(None, [self.row(0, 1, "A", None)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_null_eq", None)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A", None)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_from_null", 1)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_from_null", 1)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_to_null", None)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_from_null", 1)])

        true_null_agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "true",
                    }
                )
            ),
        )
        accumulator = true_null_agg.agg(None, [self.row(0, 1, "A", None)])
        accumulator = true_null_agg.agg(accumulator, [self.row(0, 1, "A_null_eq", None)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_null_eq", None)])

    def test_field_nested_update_overwrite_on_equal_with_multi_sequence_and_count_limit(self):
        fields = self.DEFAULT_FIELDS + [
            DataField(3, "seq", AtomicType("INT")),
            DataField(4, "ts", AtomicType("INT")),
        ]
        agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq,ts",
                        "fields.field0.nested-sequence-overwrite-on-equal": "false",
                        "fields.field0.count-limit": "2",
                    }
                )
            ),
        )

        accumulator = agg.agg(None, [self.row(0, 1, "A", 1, 10, fields=fields)])
        accumulator = agg.agg(accumulator, [self.row(1, 2, "B", 1, 10, fields=fields)])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "A_eq", 1, 10, fields=fields)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 1, "A", 1, 10, fields=fields),
                self.row(1, 2, "B", 1, 10, fields=fields),
            ],
        )

        accumulator = agg.agg(accumulator, [self.row(0, 1, "A_gt", 1, 11, fields=fields)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 1, "A_gt", 1, 11, fields=fields),
                self.row(1, 2, "B", 1, 10, fields=fields),
            ],
        )

        accumulator = agg.agg(accumulator, [self.row(2, 3, "C", 5, 1, fields=fields)])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "A_gt2", 2, 1, fields=fields)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 1, "A_gt2", 2, 1, fields=fields),
                self.row(1, 2, "B", 1, 10, fields=fields),
            ],
        )

    def test_field_nested_update_overwrite_on_equal_prerequisite(self):
        for overwrite in ("false", "true"):
            with self.assertRaisesRegex(
                    ValueError,
                    "Option 'fields.<field-name>.nested-sequence-overwrite-on-equal' requires "
                    "'fields.<field-name>.nested-sequence-field' to be configured.",
            ):
                self._make(
                    self._make_data_type(fields=self.SEQUENCE_FIELDS),
                    CoreOptions(
                        Options(
                            {
                                "fields.field0.nested-key": "k0,k1",
                                "fields.field0.nested-sequence-overwrite-on-equal":
                                    overwrite,
                            }
                        )
                    ),
                )

        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "false",
                    }
                )
            ),
        )
        self.assertIsInstance(agg, FieldNestedUpdateAgg)

    def test_field_nested_update_overwrite_on_equal_with_string_sequence(self):
        fields = [
            DataField(0, "k0", AtomicType("INT")),
            DataField(1, "k1", AtomicType("INT")),
            DataField(2, "v", AtomicType("STRING")),
            DataField(3, "seq", AtomicType("STRING")),
        ]

        true_agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "true",
                    }
                )
            ),
        )
        accumulator = true_agg.agg(None, [self.row(0, 1, "A", "b", fields=fields)])
        accumulator = true_agg.agg(accumulator, [self.row(0, 1, "A_eq", "b", fields=fields)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_eq", "b", fields=fields)])

        false_agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "false",
                    }
                )
            ),
        )
        accumulator = false_agg.agg(None, [self.row(0, 1, "A", "b", fields=fields)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_eq", "b", fields=fields)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A", "b", fields=fields)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_gt", "c", fields=fields)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_gt", "c", fields=fields)])
        accumulator = false_agg.agg(accumulator, [self.row(0, 1, "A_lt", "a", fields=fields)])
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_gt", "c", fields=fields)])

    def test_field_nested_update_overwrite_on_equal_with_multi_sequence_nulls(self):
        fields = self.DEFAULT_FIELDS + [
            DataField(3, "seq", AtomicType("INT")),
            DataField(4, "ts", AtomicType("INT")),
        ]

        false_agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq,ts",
                        "fields.field0.nested-sequence-overwrite-on-equal": "false",
                    }
                )
            ),
        )

        # NULLS FIRST on first sequence field: null < non-null, do not overwrite.
        accumulator = false_agg.agg(None, [self.row(0, 1, "A", 1, 10, fields=fields)])
        accumulator = false_agg.agg(
            accumulator, [self.row(0, 1, "A_null_first", None, 99, fields=fields)]
        )
        self.assertCountEqual(accumulator, [self.row(0, 1, "A", 1, 10, fields=fields)])

        # First field equal, second null < non-null: do not overwrite.
        accumulator = false_agg.agg(
            accumulator, [self.row(0, 1, "A_null_second", 1, None, fields=fields)]
        )
        self.assertCountEqual(accumulator, [self.row(0, 1, "A", 1, 10, fields=fields)])

        # Non-null first field replaces null first field.
        accumulator = false_agg.agg(None, [self.row(0, 1, "A", None, 10, fields=fields)])
        accumulator = false_agg.agg(
            accumulator, [self.row(0, 1, "A_from_null", 1, 1, fields=fields)]
        )
        self.assertCountEqual(
            accumulator, [self.row(0, 1, "A_from_null", 1, 1, fields=fields)]
        )

        # Fully equal multi-field sequence including nulls.
        accumulator = false_agg.agg(None, [self.row(0, 1, "A", None, None, fields=fields)])
        accumulator = false_agg.agg(
            accumulator, [self.row(0, 1, "A_eq_nulls", None, None, fields=fields)]
        )
        self.assertCountEqual(accumulator, [self.row(0, 1, "A", None, None, fields=fields)])

        true_agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq,ts",
                        "fields.field0.nested-sequence-overwrite-on-equal": "true",
                    }
                )
            ),
        )
        accumulator = true_agg.agg(None, [self.row(0, 1, "A", None, None, fields=fields)])
        accumulator = true_agg.agg(
            accumulator, [self.row(0, 1, "A_eq_nulls", None, None, fields=fields)]
        )
        self.assertCountEqual(
            accumulator, [self.row(0, 1, "A_eq_nulls", None, None, fields=fields)]
        )
        accumulator = true_agg.agg(
            accumulator, [self.row(0, 1, "A_eq", 1, 10, fields=fields)]
        )
        accumulator = true_agg.agg(
            accumulator, [self.row(0, 1, "A_eq2", 1, 10, fields=fields)]
        )
        self.assertCountEqual(accumulator, [self.row(0, 1, "A_eq2", 1, 10, fields=fields)])

    def test_field_nested_update_row_sequence_uses_schema_order_and_nulls_first(self):
        seq_fields = [
            DataField(0, "z", AtomicType("INT")),
            DataField(1, "a", AtomicType("INT")),
        ]
        fields = [
            DataField(0, "k0", AtomicType("INT")),
            DataField(1, "v", AtomicType("STRING")),
            DataField(2, "seq", RowType(True, seq_fields)),
        ]
        agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "false",
                    }
                )
            ),
        )

        def nested(value, z_value, a_value):
            # Insert ``a`` before ``z`` so comparison cannot follow dict order.
            return {"k0": 1, "v": value, "seq": {"a": a_value, "z": z_value}}

        accumulator = agg.agg(None, [nested("first", 1, 9)])
        accumulator = agg.agg(accumulator, [nested("second", 1, 9)])
        self.assertEqual([row["v"] for row in accumulator], ["first"])

        # Schema order compares z before a. A larger z wins even when a is smaller.
        accumulator = agg.agg(accumulator, [nested("greater-z", 2, 0)])
        self.assertEqual([row["v"] for row in accumulator], ["greater-z"])

        # NULLS FIRST: a null z is older than a non-null z.
        accumulator = agg.agg(accumulator, [nested("null-z", None, 100)])
        self.assertEqual([row["v"] for row in accumulator], ["greater-z"])

        row_agg_input = [
            self.row(1, "row-first", GenericRow([1, 9], seq_fields), fields=fields),
            self.row(1, "row-second", GenericRow([1, 9], seq_fields), fields=fields),
        ]
        accumulator = agg.agg(None, row_agg_input[:1])
        accumulator = agg.agg(accumulator, row_agg_input[1:])
        self.assertCountEqual(
            accumulator,
            [self.row(1, "row-first", GenericRow([1, 9], seq_fields), fields=fields)],
        )

    def test_field_nested_update_row_sequence_array_and_double_compare(self):
        """ROW sequence ARRAY/DOUBLE compare matches Java Nulls-First / Double.compare."""
        from pypaimon.execution.python.read.reader.aggregate.aggregators import (
            _compare_objects,
        )

        int_array = ArrayType(True, AtomicType("INT"))
        # [NULL] is older than [1] under NULLS FIRST lexicographic ARRAY order.
        self.assertEqual(_compare_objects([None], [1], int_array), -1)
        self.assertEqual(_compare_objects([1], [None], int_array), 1)
        self.assertEqual(_compare_objects([None], [None], int_array), 0)
        self.assertEqual(_compare_objects([1, None], [1, 0], int_array), -1)
        self.assertEqual(_compare_objects([1], [1, 2], int_array), -1)

        double_type = AtomicType("DOUBLE")
        self.assertEqual(_compare_objects(-0.0, 0.0, double_type), -1)
        self.assertEqual(_compare_objects(0.0, -0.0, double_type), 1)
        self.assertEqual(_compare_objects(-0.0, -0.0, double_type), 0)
        self.assertEqual(_compare_objects(1.0, float("nan"), double_type), -1)
        self.assertEqual(_compare_objects(float("nan"), 1.0, double_type), 1)
        self.assertEqual(
            _compare_objects(float("nan"), float("nan"), double_type), 0
        )

        seq_fields = [
            DataField(0, "arr", ArrayType(True, AtomicType("INT"))),
            DataField(1, "score", AtomicType("DOUBLE")),
        ]
        fields = [
            DataField(0, "k0", AtomicType("INT")),
            DataField(1, "v", AtomicType("STRING")),
            DataField(2, "seq", RowType(True, seq_fields)),
        ]
        agg = self._make(
            self._make_data_type(fields=fields),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-sequence-overwrite-on-equal": "false",
                    }
                )
            ),
        )

        def nested(value, arr, score):
            return {"k0": 1, "v": value, "seq": {"arr": arr, "score": score}}

        # [NULL] < [1]: equal-key update with older ARRAY sequence is ignored.
        accumulator = agg.agg(None, [nested("keep", [1], 1.0)])
        accumulator = agg.agg(accumulator, [nested("older-null-array", [None], 9.0)])
        self.assertEqual([row["v"] for row in accumulator], ["keep"])

        # -0.0 < +0.0 when ARRAY prefixes match.
        accumulator = agg.agg(None, [nested("neg-zero", [1], -0.0)])
        accumulator = agg.agg(accumulator, [nested("pos-zero", [1], 0.0)])
        self.assertEqual([row["v"] for row in accumulator], ["pos-zero"])
        accumulator = agg.agg(None, [nested("pos-zero", [1], 0.0)])
        accumulator = agg.agg(accumulator, [nested("neg-zero", [1], -0.0)])
        self.assertEqual([row["v"] for row in accumulator], ["pos-zero"])

        # 1.0 < NaN under Java Double.compare.
        accumulator = agg.agg(None, [nested("one", [1], 1.0)])
        accumulator = agg.agg(accumulator, [nested("nan", [1], float("nan"))])
        self.assertEqual([row["v"] for row in accumulator], ["nan"])
        accumulator = agg.agg(None, [nested("nan", [1], float("nan"))])
        accumulator = agg.agg(accumulator, [nested("one", [1], 1.0)])
        self.assertEqual([row["v"] for row in accumulator], ["nan"])

    def test_field_nested_update_with_count_limit_with_sequence_field_without_nested_key(self):
        with self.assertRaisesRegex(
                ValueError,
                "Option 'fields.<field-name>.nested-sequence-field' requires "
                "'fields.<field-name>.nested-key' to be configured.",
        ):
            self._make(
                self._make_data_type(fields=self.SEQUENCE_FIELDS),
                CoreOptions(
                    Options(
                        {
                            "fields.field0.nested-sequence-field": "seq",
                            "fields.field0.count-limit": "2",
                        }
                    )
                )
            )

        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.count-limit": "2",
                    }
                )
            )
        )

        accumulator = None
        accumulator = agg.agg(accumulator, [self.row(0, 1, "A", 1)])
        accumulator = agg.agg(accumulator, [self.row(0, 2, "B", 2)])
        accumulator = agg.agg(accumulator, [self.row(0, 3, "C", 3)])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "A_Update", 4)])
        accumulator = agg.agg(accumulator, [self.row(0, 2, "B_Late", 1)])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "A_Update", 4),
            self.row(0, 2, "B", 2),
        ])

    def test_field_nested_update_with_count_limit_with_sequence_field(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.count-limit": "2",
                    }
                )
            )
        )

        accumulator = None

        current = self.row(0, 1, "B", 1)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B", 1)])

        current = self.row(0, 1, "B_updated", 2)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B_updated", 2)])

        current = self.row(1, 2, "C", 3)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 2),
            self.row(1, 2, "C", 3),
        ])

        current = self.row(0, 3, "D", 4)
        accumulator = agg.agg(accumulator, [current])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 2),
            self.row(1, 2, "C", 3),
        ])

    def test_field_nested_update_with_count_limit_updates_existing_key_at_limit(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.count-limit": "2",
                    }
                )
            )
        )

        accumulator = None

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 1)])
        accumulator = agg.agg(accumulator, [self.row(1, 2, "C", 3)])

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B_updated", 4)])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 4),
            self.row(1, 2, "C", 3),
        ])

        accumulator = agg.agg(accumulator, [self.row(2, 3, "D", 5)])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 4),
            self.row(1, 2, "C", 3),
        ])

    def test_field_nested_update_with_count_limit_on_first_input_array_with_sequence(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.count-limit": "2",
                    }
                )
            )
        )

        accumulator = agg.agg(
            None,
            [
                self.row(0, 1, "B", 1),
                self.row(1, 2, "C", 3),
                self.row(2, 3, "D", 5),
                self.row(0, 1, "B_updated", 4),
            ],
        )

        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 1, "B_updated", 4),
                self.row(1, 2, "C", 3),
            ],
        )

    def test_field_nested_update_when_nested_key_null_use_merge_strategy(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "merge",
                    }
                )
            )
        )

        current = self.row(0, None, "C", 3)
        accumulator = agg.agg(None, [current])
        self.assertCountEqual(accumulator, [current])

        current = self.row(None, None, "D", 4)
        accumulator = agg.agg(None, [current])
        self.assertCountEqual(accumulator, [current])

        accumulator = agg.agg(None, [self.row(0, 0, "A", 1)])
        self.assertCountEqual(accumulator, [self.row(0, 0, "A", 1)])

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 2)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 0, "A", 1),
                self.row(0, 1, "B", 2),
            ],
        )

        accumulator = agg.agg(accumulator, [self.row(0, None, "C", 3)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 0, "A", 1),
                self.row(0, 1, "B", 2),
                self.row(0, None, "C", 3),
            ],
        )

        accumulator = agg.agg(accumulator, [self.row(None, None, "D", 4)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 0, "A", 1),
                self.row(0, 1, "B", 2),
                self.row(0, None, "C", 3),
                self.row(None, None, "D", 4),
            ],
        )

    def test_field_nested_update_when_nested_key_null_use_ignore_strategy(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "ignore",
                    }
                )
            )
        )

        accumulator = agg.agg(None, [self.row(0, None, "C", 3)])
        self.assertCountEqual(accumulator, [])

        accumulator = agg.agg(None, [self.row(None, None, "D", 4)])
        self.assertCountEqual(accumulator, [])

        accumulator = agg.agg(None, [self.row(0, 0, "A", 1)])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 2)])

        accumulator = agg.agg(accumulator, [self.row(0, None, "C", 3)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 0, "A", 1),
                self.row(0, 1, "B", 2),
            ],
        )

        accumulator = agg.agg(accumulator, [self.row(None, None, "D", 4)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 0, "A", 1),
                self.row(0, 1, "B", 2),
            ],
        )

    def test_field_nested_update_when_nested_key_null_use_throw_error_strategy(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "error",
                    }
                )
            )
        )

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(None, [self.row(0, None, "C", 3)])

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(None, [self.row(None, None, "D", 4)])

        accumulator = agg.agg(None, [self.row(0, 0, "A", 1)])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 2)])
        self.assertCountEqual(
            accumulator,
            [
                self.row(0, 0, "A", 1),
                self.row(0, 1, "B", 2),
            ],
        )

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(accumulator, [self.row(0, None, "C", 3)])

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(accumulator, [self.row(None, None, "D", 4)])

    def test_field_nested_update_with_count_limit_when_nested_key_null_use_merge_strategy(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-key-null-strategy": "merge",
                        "fields.field0.count-limit": "3",
                    }
                )
            )
        )

        accumulator = None

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 1)])
        accumulator = agg.agg(accumulator, [self.row(None, 2, "NULL_2", 2)])
        accumulator = agg.agg(accumulator, [self.row(None, None, "NULL_NULL", 3)])
        accumulator = agg.agg(accumulator, [self.row(1, 2, "C", 5)])

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B_updated", 4)])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 4),
            self.row(None, 2, "NULL_2", 2),
            self.row(None, None, "NULL_NULL", 3),
        ])

    def test_field_nested_update_with_count_limit_when_nested_key_null_use_ignore_strategy(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-key-null-strategy": "ignore",
                        "fields.field0.count-limit": "3",
                    }
                )
            )
        )

        accumulator = None

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 1)])
        accumulator = agg.agg(accumulator, [self.row(None, 2, "NULL_2", 2)])
        accumulator = agg.agg(accumulator, [self.row(None, None, "NULL_NULL", 3)])
        accumulator = agg.agg(accumulator, [self.row(1, 2, "C", 3)])

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B_updated", 4)])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 4),
            self.row(1, 2, "C", 3),
        ])

        accumulator = agg.agg(accumulator, [self.row(2, 3, "D", 5)])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 4),
            self.row(1, 2, "C", 3),
            self.row(2, 3, "D", 5),
        ])

    def test_field_nested_update_with_count_limit_when_nested_key_null_use_throw_error_strategy(self):
        agg = self._make(
            self._make_data_type(fields=self.SEQUENCE_FIELDS),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-sequence-field": "seq",
                        "fields.field0.nested-key-null-strategy": "error",
                        "fields.field0.count-limit": "3",
                    }
                )
            )
        )

        accumulator = None

        accumulator = agg.agg(accumulator, [self.row(0, 1, "B", 1)])

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(accumulator, [self.row(None, 2, "NULL_2", 2)])

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(accumulator, [self.row(None, None, "NULL_NULL", 3)])

        accumulator = agg.agg(accumulator, [self.row(1, 2, "C", 3)])
        accumulator = agg.agg(accumulator, [self.row(0, 1, "B_updated", 4)])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 4),
            self.row(1, 2, "C", 3),
        ])

        accumulator = agg.agg(accumulator, [self.row(2, 3, "D", 5)])

        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B_updated", 4),
            self.row(1, 2, "C", 3),
            self.row(2, 3, "D", 5),
        ])

    def test_field_nested_update_retract_applies_nested_key_null_strategy_to_accumulator(self):
        merge_agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                    }
                )
            )
        )

        accumulator = None
        accumulator = merge_agg.agg(accumulator, [self.row(0, None, "A")])
        accumulator = merge_agg.agg(accumulator, [self.row(1, 0, "B")])
        accumulator = merge_agg.agg(accumulator, [self.row(1, 1, "C")])

        ignore_agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "IGNORE",
                    }
                )
            )
        )

        result = ignore_agg.retract(accumulator, [self.row(1, 0, "B")])
        self.assertCountEqual(result, [self.row(1, 1, "C")])

        error_agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "ERROR",
                    }
                )
            )
        )

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            error_agg.retract(accumulator, [self.row(1, 0, "B")])

    def test_field_nested_update_retract_applies_nested_key_null_strategy_to_retract_input(self):
        merge_agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                    }
                )
            )
        )

        accumulator = None
        accumulator = merge_agg.agg(accumulator, [self.row(0, 0, "A")])
        accumulator = merge_agg.agg(accumulator, [self.row(1, 1, "B")])

        ignore_agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "IGNORE",
                    }
                )
            )
        )

        result = ignore_agg.retract(accumulator, [self.row(0, None, "X")])

        self.assertCountEqual(result, [
            self.row(0, 0, "A"),
            self.row(1, 1, "B"),
        ])

        error_agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k0,k1",
                        "fields.field0.nested-key-null-strategy": "ERROR",
                    }
                )
            )
        )

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            error_agg.retract(accumulator, [self.row(0, None, "X")])

    def test_field_nested_update_with_non_sequential_field_ids(self):
        agg = self._make(
            self._make_data_type(fields=[
                DataField(10, "k0", AtomicType("INT")),
                DataField(11, "k1", AtomicType("INT")),
                DataField(12, "v", AtomicType("STRING")),
                DataField(23, "seq", AtomicType("INT")),
            ]),
            CoreOptions(Options(
                {
                    'fields.field0.nested-key': 'k0,k1',
                    "fields.field0.nested-sequence-field": "seq",
                }
            ))
        )

        accumulator = None

        accumulator = agg.agg(
            accumulator,
            [
                self.row(0, 0, "A", 1),
                self.row(0, 1, "B", 2),
                self.row(0, 1, "b", 3),
                self.row(0, 1, "B_late", 2)
            ]
        )
        accumulator = agg.retract(accumulator, [self.row(0, 1, "b", 3)])
        self.assertCountEqual(accumulator, [self.row(0, 0, "A", 1), ])


class FieldNestedPartialUpdateAggTest(unittest.TestCase):
    IDENTIFIER = "nested_partial_update"

    DEFAULT_FIELDS = [
        DataField(10, "k", AtomicType("INT")),
        DataField(20, "v1", AtomicType("INT")),
        DataField(30, "v2", AtomicType("STRING")),
    ]

    def _make_data_type(self, fields: List[DataField] = None):
        if fields is None:
            fields = self.DEFAULT_FIELDS
        return ArrayType(
            True,
            RowType(True, fields)
        )

    def _make(self, data_type, options: CoreOptions = None):
        """Build an aggregator through the public registry path so we also
        exercise the registered factory (including its type validation).
        """
        if options is None:
            options = CoreOptions(Options.from_none())

        return create_field_aggregator(
            data_type, "field0", self.IDENTIFIER, options=options
        )

    def row(self, *values, fields: List[DataField] = None):
        if fields is None:
            fields = self.DEFAULT_FIELDS
        return GenericRow(list(values), fields)

    def test_field_nested_partial_update_agg(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k",
                    }
                )
            ),
        )
        self.assertIsInstance(agg, FieldNestedPartialUpdateAgg)

        accumulator = None

        current = self.row(0, 0, None)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [current])

        current = self.row(0, None, "A")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [self.row(0, 0, "A")])

        current = self.row(0, 1, "B")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [self.row(0, 1, "B")])

        current = self.row(1, 2, "C")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B"),
            self.row(1, 2, "C"),
        ])

        current = self.row(None, 0, "D")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [
            self.row(0, 1, "B"),
            self.row(1, 2, "C"),
            self.row(None, 0, "D"),
        ])

    def test_field_nested_partial_update_agg_with_nested_key_null_use_ignore_strategy(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k",
                        "fields.field0.nested-key-null-strategy": "IGNORE",
                    }
                )
            ),
        )

        accumulator = None

        current = self.row(0, 0, None)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [current])

        current = self.row(None, None, "A_ignore")
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [self.row(0, 0, None)])

        current = self.row(None, None, "FirstInput")
        accumulator = agg.agg(None, [current])
        self.assertCountEqual(accumulator, [])

    def test_field_nested_partial_update_agg_with_nested_key_null_use_throw_error_strategy(self):
        agg = self._make(
            self._make_data_type(),
            CoreOptions(
                Options(
                    {
                        "fields.field0.nested-key": "k",
                        "fields.field0.nested-key-null-strategy": "ERROR",
                    }
                )
            ),
        )

        accumulator = None

        current = self.row(0, 0, None)
        accumulator = agg.agg(accumulator, [current])
        self.assertCountEqual(accumulator, [current])

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(accumulator, [self.row(None, 0, "A")])

        with self.assertRaisesRegex(
                ValueError,
                "Nested key contains null values. Primary key fields must not be null.",
        ):
            agg.agg(None, [self.row(None, None, "FirstInput")])


class FieldMergeMapWithKeyTimeAggTest(unittest.TestCase):

    DEFAULT_FIELDS = [
        DataField(0, "actual_value", AtomicType("STRING")),
        DataField(1, "dbsync_ts", AtomicType("STRING")),
    ]

    def _make(self, row_type: RowType = None, options: CoreOptions = None):
        if options is None:
            options = CoreOptions(Options.from_none())

        if not row_type:
            row_type = RowType(True, self.DEFAULT_FIELDS)

        return create_field_aggregator(
            MapType(True, AtomicType("STRING"), row_type),
            "field0",
            "merge_map_with_keytime",
            options=options,
        )

    def row(self, *values, fields: List[DataField] = None):
        if fields is None:
            fields = self.DEFAULT_FIELDS
        return GenericRow(list(values), fields)

    def test_timestamp_types(self):
        cases = [
            ("TINYINT", -128, 127),
            ("SMALLINT", -32768, 32767),
            ("INT", 9, 100),
            ("BIGINT", -(1 << 63), (1 << 63) - 1),
            ("BIGINT", (1 << 63) - 2, (1 << 63) - 1),
            ("DATE", datetime.date(1969, 12, 31), datetime.date(1970, 1, 1)),
            ("TIME(3)", datetime.time(23, 59, 59, 998000), datetime.time(23, 59, 59, 999000)),
            ("TIMESTAMP(9)", Timestamp(0, 1), Timestamp(0, 2)),
            ("TIMESTAMP_LTZ(9)", Timestamp(-1, 999998), Timestamp(-1, 999999)),
            ("TIMESTAMP(6)", datetime.datetime(2026, 1, 1, microsecond=1),
             datetime.datetime(2026, 1, 1, microsecond=2)),
            ("TIMESTAMP_LTZ(6)",
             datetime.datetime(2026, 1, 1, 8, tzinfo=datetime.timezone(datetime.timedelta(hours=8))),
             datetime.datetime(2026, 1, 1, 0, 0, 1, tzinfo=datetime.timezone.utc)),
        ]
        for type_name, older, newer in cases:
            for overwrite in (False, True):
                for named in (False, True):
                    for dict_row in (False, True):
                        with self.subTest(type=type_name, overwrite=overwrite, named=named, dict_row=dict_row):
                            fields = [DataField(0, "v", AtomicType("STRING")),
                                      DataField(1, "ts", AtomicType(type_name))]
                            settings = {"fields.field0.overwrite-on-equal-ts": str(overwrite).lower()}
                            if named:
                                fields.reverse()
                                settings["fields.field0.ts-field"] = "ts"
                            agg = self._make(RowType(True, fields), CoreOptions(Options(settings)))

                            def entry(value, ts):
                                row = {"v": value, "ts": ts}
                                if not dict_row:
                                    row = GenericRow([row[f.name] for f in fields], fields)
                                return {"k": row}

                            old = entry("old", older)
                            new = entry("new", newer)
                            equal = entry("equal", newer)
                            null_ts = entry("null", None)
                            self.assertEqual(agg.agg(old, new), new)
                            self.assertEqual(agg.agg(new, old), new)
                            self.assertEqual(agg.agg(new, equal), equal if overwrite else new)
                            self.assertEqual(agg.agg(equal, new), new if overwrite else equal)
                            self.assertEqual(agg.agg(new, null_ts), new)
                            self.assertEqual(agg.agg(null_ts, new), new)
                            self.assertEqual(agg.agg(new, {"k": None}), {})

    def test_field_merge_map_with_key_time_dict_row_default_ts(self):
        agg = self._make()

        result = agg.agg(
            None,
            {"key1": {"actual_value": "A", "dbsync_ts": "100"}},
        )

        self.assertEqual(
            result,
            {"key1": {"actual_value": "A", "dbsync_ts": "100"}},
        )

        result = agg.agg(
            result,
            {
                "key1": {"actual_value": "A+", "dbsync_ts": "110"},
                "key2": {"actual_value": "B", "dbsync_ts": "100"}
            },
        )

        self.assertEqual(
            result,
            {
                "key1": {"actual_value": "A+", "dbsync_ts": "110"},
                "key2": {"actual_value": "B", "dbsync_ts": "100"}
            },
        )

    def test_overwrite_on_equal_ts(self):
        for setting in (None, "false", "true"):
            with self.subTest(setting=setting):
                settings = {} if setting is None else {
                    "fields.field0." + CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS: setting}
                agg = self._make(options=CoreOptions(Options(settings)))
                old = {"k": self.row("old", "100")}
                new = {"k": self.row("new", "100")}
                self.assertEqual(agg.agg(old, new), new if setting == "true" else old)
                self.assertEqual(agg.agg(new, old), old if setting == "true" else new)
                self.assertEqual(agg.agg(old, {"k": self.row("older", "090")}), old)
                self.assertEqual(agg.agg(old, {"k": self.row("newer", "110")}),
                                 {"k": self.row("newer", "110")})
                self.assertEqual(agg.agg(old, {"k": self.row("no-time", None)}), old)
                self.assertEqual(agg.agg(old, None), old)
                self.assertEqual(agg.agg(old, {"k": None}), {})

    def test_field_merge_map_with_key_time_agg_using_default_ts(self):
        agg = self._make()
        self.assertIsInstance(agg, FieldMergeMapWithKeyTimeAgg)

        self.assertIsNone(agg.agg(None, None))

        acc = agg.agg(
            None,
            {
                "key1": self.row("A", "17682882903686900100"),
                "key2": self.row("B", "17682882903686900100"),
            },
        )
        self.assertEqual(
            acc,
            {
                "key1": self.row("A", "17682882903686900100"),
                "key2": self.row("B", "17682882903686900100"),
            },
        )

        # newer timestamp replaces old value
        acc = agg.agg(
            acc,
            {
                "key1": self.row("A1", "17682882903686900200"),
                "key3": self.row("C", "17682882903686900200"),
            },
        )
        self.assertEqual(
            acc,
            {
                "key1": self.row("A1", "17682882903686900200"),
                "key2": self.row("B", "17682882903686900100"),
                "key3": self.row("C", "17682882903686900200"),
            },
        )

        # older timestamp keeps existing value
        acc = agg.agg(
            acc,
            {
                "key2": self.row("B2", "17682882903686900050"),
            },
        )
        self.assertEqual(
            acc["key2"],
            self.row("B", "17682882903686900100"),
        )

    def test_field_merge_map_with_key_time_agg_using_event_time(self):
        fields = [
            DataField(0, "actual_value", AtomicType("STRING")),
            DataField(1, "other_field", AtomicType("STRING")),
            DataField(2, "event_time", AtomicType("STRING")),
            DataField(3, "dbsync_ts", AtomicType("STRING")),
        ]
        agg = self._make(
            row_type=RowType(True, fields),
            options=CoreOptions(Options(
                {"fields.field0.ts-field": "event_time"}
            ))
        )

        acc = agg.agg(None, {
            "key1": self.row("A", "other_a", "2026-07-19 10:00:00", "2026-07-19 12:00:00")
        })

        acc = agg.agg(acc, {
            "key1": self.row("A1", "other_a1", "2026-07-19 11:00:00", "2026-07-19 10:00:00")
        })
        self.assertEqual(
            acc["key1"],
            self.row("A1", "other_a1", "2026-07-19 11:00:00", "2026-07-19 10:00:00"),
        )

        acc = agg.agg(acc, {
            "key1": self.row("A2", "other_a2", "2026-07-19 09:00:00", "2026-07-19 13:00:00")
        })
        self.assertEqual(
            acc["key1"],
            self.row("A1", "other_a1", "2026-07-19 11:00:00", "2026-07-19 10:00:00"),
        )

    def test_field_merge_map_with_key_time_agg_retract(self):
        agg = self._make()

        with self.assertRaises(NotImplementedError):
            agg.retract(
                {
                    "key1": self.row("A", "17682882903686900100"),
                    "key2": self.row("B", "17682882903686900100"),
                },
                {
                    "key1": self.row("A", "17682882903686900100"),
                },
            )


class FieldMergeMapAggTest(unittest.TestCase):

    def _make(self, options: CoreOptions = None):
        if options is None:
            options = CoreOptions(Options.from_none())

        return create_field_aggregator(
            MapType(True, AtomicType("INT"), AtomicType("STRING")),
            "field0", "merge_map", options=options
        )

    def test_field_merge_map_agg(self):
        agg = self._make()
        self.assertIsInstance(agg, FieldMergeMapAgg)

        self.assertIsNone(agg.agg(None, None))
        self.assertEqual(agg.agg({1: "A"}, None), {1: "A"})
        self.assertEqual(agg.agg(None, {1: "A"}), {1: "A"})

        acc = agg.agg(None, {1: "A"})
        self.assertEqual(acc, {1: "A"})

        acc = agg.agg(acc, {1: "A", 2: "B"})
        self.assertEqual(acc, {1: "A", 2: "B"})

        acc = agg.agg(acc, {1: "a", 3: "c"})
        self.assertEqual(acc, {1: "a", 2: "B", 3: "c"})

    def test_field_merge_map_agg_retract(self):
        agg = self._make()

        result = agg.retract(
            {1: "A", 2: "B", 3: "C"},
            {1: "A", 2: "A"},
        )
        self.assertEqual(result, {3: "C"})
        self.assertEqual(agg.retract(None, {1: "A"}), None)
        self.assertEqual(agg.retract(result, None), {3: "C"})
        self.assertEqual(agg.retract(result, {}), {3: "C"})

    def test_field_merge_map_agg_for_pyarrow(self):
        agg = self._make()
        acc = agg.agg(None, [{'key': 1, 'value': 'A'}])
        acc = agg.agg(acc, [{'key': 1, 'value': 'a'}, {'key': 2, 'value': 'B'}])
        self.assertEqual(acc, {1: "a", 2: "B"})

        acc = agg.retract(acc, [{'key': 1, 'value': 'A'}, {'key': 3, 'value': 'C'}])
        self.assertEqual(acc, {2: "B"})


class FieldThetaSketchAggTest(unittest.TestCase):
    @staticmethod
    def sketch_of(*values: int) -> bytes:
        sketch = update_theta_sketch()

        for value in values:
            sketch.update(value)

        return sketch.compact().serialize()

    def test_field_theta_sketch_agg(self):
        agg = _make("theta_sketch", "VARBINARY(20)")
        self.assertIsInstance(agg, FieldThetaSketchAgg)

        input_val = self.sketch_of(1)
        acc1 = self.sketch_of(2, 3)
        acc2 = self.sketch_of(1, 2, 3)

        self.assertIsNone(agg.agg(None, None))

        self.assertEqual(agg.agg(None, input_val), input_val)
        self.assertEqual(agg.agg(acc1, None), acc1)
        self.assertEqual(agg.agg(acc1, input_val), acc2)
        self.assertEqual(agg.agg(acc2, input_val), acc2)


class FieldHllSketchAggTest(unittest.TestCase):
    """HLL sketches are approximate and their sparse ("list mode")
    payload keeps coupons in insertion order, so merged bytes are not
    stable across insertion orders. Assert on estimates instead, and pin
    cross-language compatibility with fixtures produced by Java's
    ``HllSketchUtil`` (datasketches-java 4.2.0, default lgK=12).
    """

    JAVA_SKETCH_OF_1_2_3 = bytes.fromhex(
        "0201070c030803002bf2fb06862ff90d75816607")
    JAVA_SKETCH_OF_3_4_5 = bytes.fromhex(
        "0201070c030803007581660781bc5d067b65e608")
    JAVA_UNION_OF_BOTH = bytes.fromhex(
        "0201070c030805007581660781bc5d067b65e6082bf2fb06862ff90d")

    @staticmethod
    def sketch_of(*values: int) -> bytes:
        sketch = hll_sketch(12)

        for value in values:
            sketch.update(value)

        return bytes(sketch.serialize_compact())

    @staticmethod
    def estimate(data: bytes) -> float:
        return hll_sketch.deserialize(data).get_estimate()

    def test_field_hll_sketch_agg(self):
        agg = _make("hll_sketch", "VARBINARY(20)")
        self.assertIsInstance(agg, FieldHllSketchAgg)

        input_val = self.sketch_of(1)
        acc = self.sketch_of(2, 3)

        self.assertIsNone(agg.agg(None, None))
        self.assertEqual(agg.agg(None, input_val), input_val)
        self.assertEqual(agg.agg(acc, None), acc)

        merged = agg.agg(acc, input_val)
        self.assertAlmostEqual(self.estimate(merged), 3.0, places=6)

        # Folding in a sketch already covered by the accumulator keeps
        # the distinct count stable.
        self.assertAlmostEqual(
            self.estimate(agg.agg(merged, input_val)), 3.0, places=6)

    def test_merges_java_produced_sketches(self):
        agg = _make("hll_sketch", "VARBINARY(20)")

        merged = agg.agg(self.JAVA_SKETCH_OF_1_2_3, self.JAVA_SKETCH_OF_3_4_5)

        # {1,2,3} ∪ {3,4,5} == 5 distinct, and Java's own union of the
        # same pair agrees.
        self.assertAlmostEqual(self.estimate(merged), 5.0, places=6)
        self.assertAlmostEqual(
            self.estimate(self.JAVA_UNION_OF_BOTH), 5.0, places=6)

    def test_rejects_non_binary_column(self):
        with self.assertRaises(ValueError):
            _make("hll_sketch", "INT")


class FieldRoaringBitmap32AggTest(unittest.TestCase):

    def test_field_roaring_bitmap32_agg(self):
        agg = _make("rbm32", "VARBINARY(20)")
        self.assertIsInstance(agg, FieldRoaringBitmap32Agg)

        input_rbm = RoaringBitmap()
        acc1_rbm = RoaringBitmap()
        acc2_rbm = RoaringBitmap()

        input_rbm.add(1)
        acc1_rbm.add_range(2, 3)
        acc2_rbm.add_range(1, 3)

        input_val = input_rbm.serialize()
        acc1 = acc1_rbm.serialize()
        acc2 = acc2_rbm.serialize()

        self.assertIsNone(agg.agg(None, None))

        result1 = agg.agg(None, input_val)
        self.assertEqual(result1, input_val)

        result2 = agg.agg(acc1, None)
        self.assertEqual(result2, acc1)

        result3 = agg.agg(acc1, input_val)
        self.assertEqual(result3, acc2)

        result4 = agg.agg(acc2, input_val)
        self.assertEqual(result4, acc2)

    def test_field_roaring_bitmap32_requires_varbinary(self):
        with self.assertRaises(ValueError) as ctx:
            _make("rbm32", "VARCHAR(20)")

        self.assertIn("VARBINARY", str(ctx.exception))


class RegistrationTest(unittest.TestCase):
    """Sanity check that all 20 expected aggregators (the primary-key
    placeholder plus 19 value aggregators) are registered when the
    package is imported. Guards against future refactors silently
    dropping a registration.
    """

    EXPECTED = frozenset([
        "primary_key",
        "last_value", "last_non_null_value",
        "first_value", "first_non_null_value",
        "sum", "max", "min",
        "bool_or", "bool_and",
        "product",
        "listagg",
        "collect",
        "nested_update", "nested_partial_update",
        "merge_map", "merge_map_with_keytime",
        "theta_sketch", "hll_sketch",
        "rbm32",
    ])

    def test_all_expected_aggregators_registered(self):
        from pypaimon.execution.python.read.reader.aggregate import (_FACTORIES)
        registered = set(_FACTORIES.keys())
        missing = self.EXPECTED - registered
        self.assertEqual(missing, set(),
                         "Missing built-in aggregators: {}".format(missing))

    def test_merge_engine_guard_lists_the_same_aggregators(self):
        # ``merge_engine_support`` duplicates the identifier list on
        # purpose (it must stay import-free of the read pipeline), so
        # the two can drift. Adding an aggregator without updating the
        # guard would leave it rejected at read time even though it is
        # registered; pin them together here.
        from pypaimon.execution.python.read.merge_engine_support import (
            _AGGREGATION_SUPPORTED_AGG_FUNCS)
        self.assertEqual(set(_AGGREGATION_SUPPORTED_AGG_FUNCS),
                         set(self.EXPECTED))


if __name__ == '__main__':
    unittest.main()
