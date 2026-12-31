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

import calendar
import re
import struct
from abc import ABC, ABCMeta, abstractmethod
from datetime import datetime, time
from decimal import Decimal
from numbers import Real
from typing import Any, Optional, Sequence, cast

import pandas
import pyarrow
from pyarrow import compute as pyarrow_compute
from pyarrow import dataset as pyarrow_dataset

from pypaimon.common.predicate import (
    ARRAY_METHODS, ArrayLiterals, Predicate, TimeLiterals, TimestampLiterals, _null_literal)
from pypaimon.common.predicate_builder import try_optimize_like
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.execution.python.common.decimal_arrow_predicate import DecimalLiteral, decimal_arrow_expression
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.table.row.internal_row import InternalRow

TESTERS = {}
_TIMESTAMP_UNIT_SCALE = {'s': 9, 'ms': 6, 'us': 3, 'ns': 0}


def _timestamp_literal_in_field_units(value, unit):
    """Express a timestamp literal exactly in column units without a bounded ns cast."""
    if value is None:
        return None
    if isinstance(value, pyarrow.TimestampScalar):
        if not value.is_valid:
            return None
        nanos = value.value * 10 ** _TIMESTAMP_UNIT_SCALE[value.type.unit]
    else:
        # timetuple() also calls dst(), which a fixed-offset tzinfo need not supply.
        seconds = calendar.timegm((value.year, value.month, value.day, value.hour, value.minute, value.second))
        micros = seconds * 1000000 + value.microsecond
        offset = value.utcoffset()
        if offset is not None:
            micros -= (offset.days * 86400 + offset.seconds) * 1000000 + offset.microseconds
        # Some datetime subclasses include the microseconds in their nanosecond attribute.
        nanos = micros * 1000 + (getattr(value, 'nanosecond', 0) % 1000)
    scale = _TIMESTAMP_UNIT_SCALE[unit]
    ticks, remainder = divmod(nanos, 10 ** scale)
    if not remainder:
        return ticks
    return Decimal((int(nanos < 0), tuple(int(digit) for digit in str(abs(nanos))), -scale))


def timestamp_ticks(literals, unit, aware):
    key = (unit, aware)
    if key not in literals._ticks:
        literals._ticks[key] = _convert_timestamp_literals(literals, unit, aware)
    return literals._ticks[key]


def _convert_timestamp_literals(literals, unit, aware):
    ticks = []
    for value in literals:
        if value is None:
            ticks.append(None)
            continue
        if isinstance(value, pyarrow.TimestampScalar):
            literal_aware = value.type.tz is not None
        elif isinstance(value, datetime) and value is not pandas.NaT:
            literal_aware = value.utcoffset() is not None
        else:
            return None
        if literal_aware != aware:
            if literals._membership:
                continue  # A naive timestamp cannot equal an aware one.
            return None
        tick = _timestamp_literal_in_field_units(value, unit)
        if literals._membership and not isinstance(tick, int):
            continue  # A fractional tick cannot equal any stored value.
        ticks.append(tick)
    return ticks


def _combine_arrow_expressions(expressions, combine):
    # Callers may use the result for exact row filtering. Even for AND,
    # a partial expression would require separately evaluating the residual.
    if any(expression is None for expression in expressions):
        return None
    while len(expressions) > 1:
        next_level = []
        for index in range(0, len(expressions), 2):
            if index + 1 == len(expressions):
                next_level.append(expressions[index])
            else:
                next_level.append(combine(
                    expressions[index], expressions[index + 1],
                ))
        expressions = next_level
    return expressions[0]


def evaluate(predicate: Predicate, record: InternalRow) -> bool:
    constant = predicate.constant_value()
    if constant is not None:
        return constant
    if predicate.method == 'and':
        return all(evaluate(p, record) for p in predicate.literals)
    if predicate.method == 'or':
        return any(evaluate(p, record) for p in predicate.literals)
    field_value = record.get_field(predicate.index)
    tester = TESTERS.get(predicate.method)
    if tester:
        if isinstance(predicate.literals, TimeLiterals) and isinstance(field_value, time):
            return tester.test_by_value(predicate.literals.to_nanos(field_value), predicate.literals.nanos)
        if (isinstance(predicate.literals, TimestampLiterals)
                and isinstance(field_value, datetime) and field_value is not pandas.NaT):
            ticks = timestamp_ticks(predicate.literals, 'ns', field_value.utcoffset() is not None)
            if ticks is not None:
                return tester.test_by_value(_timestamp_literal_in_field_units(field_value, 'ns'), ticks)
        return tester.test_by_value(field_value, predicate.literals)
    raise ValueError(f"Unsupported predicate method: {predicate.method}")


def matches_stats(predicate: Predicate, stat: SimpleStats, row_count: int) -> bool:
    """Test predicate against BinaryRow stats with denseIndexMapping like Java implementation."""
    constant = predicate.constant_value()
    if constant is not None:
        return constant
    if predicate.method == 'and':
        return all(matches_stats(p, stat, row_count) for p in predicate.literals)
    if predicate.method == 'or':
        return any(matches_stats(p, stat, row_count) for p in predicate.literals)
    if predicate.method in ARRAY_METHODS:
        # Column bounds do not describe individual array elements.
        return True
    if predicate.field_path and len(predicate.field_path) > 1:
        # Parent ROW stats do not describe a nested field transform.
        return True

    index = predicate.index
    if index is None or index < 0:
        # Missing stats cannot prove that the file does not match.
        return True

    null_count = (
        stat.null_counts[index]
        if stat.null_counts is not None and index < len(stat.null_counts)
        else None
    )

    if predicate.method == 'isNull':
        return null_count is None or null_count > 0
    if predicate.method == 'isNotNull':
        return null_count is None or row_count is None or null_count < row_count

    try:
        min_value = (
            stat.min_values.get_field(index)
            if index < len(stat.min_values)
            else None
        )
        max_value = (
            stat.max_values.get_field(index)
            if index < len(stat.max_values)
            else None
        )
    except IndexError:
        return True

    if min_value is None or max_value is None or (null_count is not None and null_count == row_count):
        # invalid stats, skip validation
        return True

    tester = TESTERS.get(predicate.method)
    if tester:
        if isinstance(predicate.literals, TimeLiterals) and isinstance(min_value, time):
            return tester.test_by_stats(predicate.literals.to_nanos(min_value), predicate.literals.to_nanos(max_value),
                                        predicate.literals.nanos)
        if isinstance(predicate.literals, TimestampLiterals) and isinstance(min_value, datetime):
            if min_value is pandas.NaT or max_value is pandas.NaT:
                return True
            ticks = timestamp_ticks(predicate.literals, 'ns', min_value.utcoffset() is not None)
            if ticks is None:
                return True  # Incomparable bounds cannot exclude this file.
            return tester.test_by_stats(_timestamp_literal_in_field_units(min_value, 'ns'),
                                        _timestamp_literal_in_field_units(max_value, 'ns'), ticks)
        return tester.test_by_stats(min_value, max_value, predicate.literals)
    raise ValueError(f"Unsupported predicate method: {predicate.method}")


def predicate_to_arrow(predicate: Predicate, schema: Optional[pyarrow.Schema] = None) -> Any:
    """Convert to Arrow, using the input schema for exact decimal comparisons."""
    constant = predicate.constant_value()
    if constant is not None:
        return pyarrow_dataset.scalar(constant)
    if predicate.method == 'and':
        return _combine_arrow_expressions(
            [predicate_to_arrow(p, schema) for p in predicate.literals],
            lambda left, right: left & right,
        )
    if predicate.method == 'or':
        return _combine_arrow_expressions(
            [predicate_to_arrow(p, schema) for p in predicate.literals],
            lambda left, right: left | right,
        )

    if predicate.has_null_literal():
        # Arrow would keep `x < a OR x > NULL` for x < a, but a null literal matches no row
        field = pyarrow_dataset.field(predicate.field)
        return field.is_valid() & field.is_null()

    if predicate.method == 'startsWith':
        pattern = predicate.literals[0]
        # For PyArrow compatibility - improved approach
        try:
            field_ref = pyarrow_dataset.field(predicate.field)
            # Ensure the field is cast to string type
            string_field = field_ref.cast(pyarrow.string())
            result = pyarrow_compute.starts_with(string_field, pattern)
            return result
        except Exception:
            # Fallback to True
            return pyarrow_dataset.field(predicate.field).is_valid() | pyarrow_dataset.field(predicate.field).is_null()
    if predicate.method == 'endsWith':
        pattern = predicate.literals[0]
        # For PyArrow compatibility
        try:
            field_ref = pyarrow_dataset.field(predicate.field)
            # Ensure the field is cast to string type
            string_field = field_ref.cast(pyarrow.string())
            result = pyarrow_compute.ends_with(string_field, pattern)
            return result
        except Exception:
            # Fallback to True
            return pyarrow_dataset.field(predicate.field).is_valid() | pyarrow_dataset.field(predicate.field).is_null()
    if predicate.method == 'contains':
        pattern = predicate.literals[0]
        # For PyArrow compatibility
        try:
            field_ref = pyarrow_dataset.field(predicate.field)
            # Ensure the field is cast to string type
            string_field = field_ref.cast(pyarrow.string())
            result = pyarrow_compute.match_substring(string_field, pattern)
            return result
        except Exception:
            # Fallback to True
            return pyarrow_dataset.field(predicate.field).is_valid() | pyarrow_dataset.field(predicate.field).is_null()
    if predicate.method == 'like':
        pattern = predicate.literals[0]
        try:
            field_ref = pyarrow_dataset.field(predicate.field)
            # Ensure the field is cast to string type
            string_field = field_ref.cast(pyarrow.string())
            return pyarrow_compute.match_like(string_field, pattern)
        except Exception:
            return None

    field = pyarrow_dataset.field(predicate.field)
    literals = predicate.literals
    if isinstance(literals, TimeLiterals):
        time_type = pyarrow.time64('ns')
        return _temporal_arrow_expression(predicate, field.cast(time_type), time_type, literals.nanos)
    if schema is not None and predicate.field in schema.names:
        field_type = schema.field(predicate.field).type
        if (field_type == pyarrow.time32('ms') and literals
                and all(value is None or isinstance(value, time) for value in literals)):
            # PyArrow 6 requires matching time units. Only widen the column
            # when a literal would lose precision at millisecond resolution.
            if any(value is not None and value.microsecond % 1000 for value in literals):
                field_type = pyarrow.time64('us')
                field = field.cast(field_type)
            return _temporal_arrow_expression(predicate, field, field_type, literals)
        if (pyarrow.types.is_integer(field_type) and literals
                and all(value is None or (isinstance(value, int) and not isinstance(value, bool))
                        for value in literals)
                and any(value is not None and not -2 ** 63 <= value < 2 ** 63 for value in literals)
                and predicate.method in ('equal', 'notEqual', 'lessThan', 'lessOrEqual', 'greaterThan',
                                         'greaterOrEqual', 'in', 'notIn', 'between', 'notBetween')):
            # Arrow infers Python integers as int64. Compare wide literals
            # exactly using a decimal type that fits every integer column.
            integer_type = pyarrow.decimal128(20, 0)
            return decimal_arrow_expression(
                field.cast(integer_type), integer_type, predicate.method, literals)
        if pyarrow.types.is_timestamp(field_type) and literals:
            # Arrow otherwise infers datetime subclasses at microsecond
            # resolution. Compare exact column units without promoting
            # wide ms/us columns or companion literals into bounded ns.
            # Reuse DECIMAL's floor/ceiling and SQL membership semantics.
            ticks = None
            if isinstance(literals, TimestampLiterals):
                ticks = timestamp_ticks(literals, field_type.unit, field_type.tz is not None)
                if ticks is not None:
                    # Keep the column typed for row-group pruning. A file may use
                    # finer units, so Arrow must be able to promote the literals safely.
                    nanos = 10 ** _TIMESTAMP_UNIT_SCALE[field_type.unit]
                    if all(t is None or (isinstance(t, int) and -2 ** 63 <= t * nanos < 2 ** 63) for t in ticks):
                        return _temporal_arrow_expression(predicate, field, field_type, ticks)
                    field = field.cast(field_type)
            elif (any(getattr(value, 'nanosecond', 0) for value in literals)
                  and all(value is None or (isinstance(value, datetime)
                                            and (value.utcoffset() is None) == (field_type.tz is None))
                          for value in literals)):
                ticks = [_timestamp_literal_in_field_units(value, field_type.unit) for value in literals]
            if ticks is not None:
                units_type = pyarrow.decimal128(19, 0)
                return decimal_arrow_expression(
                    field.cast(pyarrow.int64()).cast(units_type), units_type, predicate.method, ticks)
        if (
            pyarrow.types.is_decimal(field_type)
            and literals
            and all(
                value is None or isinstance(value, (Decimal, int))
                for value in literals
            )
            and predicate.method
            in (
                'equal',
                'notEqual',
                'lessThan',
                'lessOrEqual',
                'greaterThan',
                'greaterOrEqual',
                'in',
                'notIn',
                'between',
                'notBetween',
            )
        ):
            return decimal_arrow_expression(
                field,
                field_type,
                predicate.method,
                cast(Sequence[Optional[DecimalLiteral]], literals),
            )
    tester = TESTERS.get(predicate.method)
    if tester:
        return tester.test_by_arrow(field, literals)

    raise ValueError("Unsupported predicate method: {}".format(predicate.method))


def _temporal_arrow_expression(predicate, field, field_type, ticks):
    if predicate.method in ('in', 'notIn'):
        if predicate.method == 'notIn' and None in ticks:
            return field.is_valid() & field.is_null()
        matches = field.isin(pyarrow.array(ticks, type=field_type))
        return (matches if predicate.method == 'in' else ~matches) & field.is_valid()
    literals = [pyarrow.scalar(t, type=field_type) for t in ticks]
    return TESTERS[predicate.method].test_by_arrow(field, literals)


class RegisterMeta(ABCMeta):
    def __init__(cls, name, bases, dct):
        super().__init__(name, bases, dct)
        if not bool(cls.__abstractmethods__):
            TESTERS[cls.name] = cls()


class Tester(ABC, metaclass=RegisterMeta):
    name = None
    # number of literals compared like Java LeafBinaryFunction (1) or LeafTernaryFunction (2)
    literal_arity = 0

    @abstractmethod
    def test_by_value(self, val, literals) -> bool:
        """
        Test based on the specific val and literals.
        """

    @abstractmethod
    def test_by_stats(self, min_v, max_v, literals) -> bool:
        """
        Test based on the specific min_value and max_value and literals.
        """

    @abstractmethod
    def test_by_arrow(self, val, literals) -> bool:
        """
        Test based on the specific arrow value and literals.
        """


def _is_nan(value) -> bool:
    return isinstance(value, Real) and value != value


def _has_nan(min_v, max_v, literals, arity) -> bool:
    # NaN stats cannot safely prune with IEEE row comparisons.
    return _is_nan(min_v) or _is_nan(max_v) or any(_is_nan(v) for v in (literals or [])[:arity])


class AlwaysTrue(Tester):
    name = "alwaysTrue"

    def test_by_value(self, val, literals) -> bool:
        return True

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        return True

    def test_by_arrow(self, val, literals):
        return pyarrow_dataset.scalar(True)


class AlwaysFalse(Tester):
    name = "alwaysFalse"

    def test_by_value(self, val, literals) -> bool:
        return False

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        return False

    def test_by_arrow(self, val, literals):
        return pyarrow_dataset.scalar(False)


class Equal(Tester):
    name = 'equal'
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return val == literals[0]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _has_nan(min_v, max_v, literals, 1):
            return True
        if _null_literal(literals):
            return False
        return min_v <= literals[0] <= max_v

    def test_by_arrow(self, val, literals) -> bool:
        return val == literals[0]


class NotEqual(Tester):
    name = "notEqual"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return val != literals[0]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _null_literal(literals):
            return False
        return not (min_v == literals[0] == max_v)

    def test_by_arrow(self, val, literals) -> bool:
        return val != literals[0]


class LessThan(Tester):
    name = "lessThan"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return val < literals[0]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _has_nan(min_v, max_v, literals, 1):
            return True
        if _null_literal(literals):
            return False
        return literals[0] > min_v

    def test_by_arrow(self, val, literals) -> bool:
        return val < literals[0]


class LessOrEqual(Tester):
    name = "lessOrEqual"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return val <= literals[0]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _has_nan(min_v, max_v, literals, 1):
            return True
        if _null_literal(literals):
            return False
        return literals[0] >= min_v

    def test_by_arrow(self, val, literals) -> bool:
        return val <= literals[0]


class GreaterThan(Tester):
    name = "greaterThan"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return val > literals[0]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _has_nan(min_v, max_v, literals, 1):
            return True
        if _null_literal(literals):
            return False
        return literals[0] < max_v

    def test_by_arrow(self, val, literals) -> bool:
        return val > literals[0]


class GreaterOrEqual(Tester):
    name = "greaterOrEqual"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return val >= literals[0]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _has_nan(min_v, max_v, literals, 1):
            return True
        if _null_literal(literals):
            return False
        return literals[0] <= max_v

    def test_by_arrow(self, val, literals) -> bool:
        return val >= literals[0]


class In(Tester):
    name = "in"

    def test_by_value(self, val, literals) -> bool:
        if val is None:
            return False
        return val in literals

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _is_nan(min_v) or _is_nan(max_v):
            return True
        return any(
            _is_nan(literal) or min_v <= literal <= max_v
            for literal in literals
            if literal is not None
        )

    def test_by_arrow(self, val, literals) -> bool:
        # Arrow treats null as a set member, while SQL IN never returns true
        # solely because both the field and an IN literal are null.
        non_null_literals = [literal for literal in literals if literal is not None]
        if not non_null_literals:
            return val.is_valid() & val.is_null()
        return val.isin(non_null_literals) & val.is_valid()


class NotIn(Tester):
    name = "notIn"

    def test_by_value(self, val, literals) -> bool:
        if val is None or any(literal is None for literal in literals):
            return False
        return val not in literals

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if any(literal is None for literal in literals):
            return False
        return not any(min_v == l == max_v for l in literals)

    def test_by_arrow(self, val, literals) -> bool:
        # Any null literal makes SQL NOT IN unknown for every non-matching row.
        if any(literal is None for literal in literals):
            return val.is_valid() & val.is_null()
        if not literals:
            return val.is_valid()
        return (~val.isin(literals)) & val.is_valid()


class Between(Tester):
    name = "between"
    literal_arity = 2

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals, 2):
            return False
        return literals[0] <= val <= literals[1]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _has_nan(min_v, max_v, literals, 2):
            return True
        if _null_literal(literals, 2):
            return False
        return literals[0] <= max_v and literals[1] >= min_v

    def test_by_arrow(self, val, literals) -> bool:
        return (val >= literals[0]) & (val <= literals[1])


class StartsWith(Tester):
    name = "startsWith"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return isinstance(val, str) and val.startswith(literals[0])

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _null_literal(literals):
            return False
        return ((isinstance(min_v, str) and isinstance(max_v, str)) and
                ((min_v.startswith(literals[0]) or min_v < literals[0]) and
                 (max_v.startswith(literals[0]) or max_v > literals[0])))

    def test_by_arrow(self, val, literals) -> bool:
        return True


class EndsWith(Tester):
    name = "endsWith"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return isinstance(val, str) and val.endswith(literals[0])

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _null_literal(literals):
            return False
        # A suffix or substring can match a value strictly between the bounds.
        if not isinstance(min_v, str) or min_v != max_v or not isinstance(literals[0], str):
            return True
        return self.test_by_value(min_v, literals)

    def test_by_arrow(self, val, literals) -> bool:
        return True


class Contains(Tester):
    name = "contains"
    literal_arity = 1

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        return isinstance(val, str) and literals[0] in val

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _null_literal(literals):
            return False
        if not isinstance(min_v, str) or min_v != max_v or not isinstance(literals[0], str):
            return True
        return self.test_by_value(min_v, literals)

    def test_by_arrow(self, val, literals) -> bool:
        return True


class IsNull(Tester):
    name = "isNull"

    def test_by_value(self, val, literals) -> bool:
        return val is None

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        return True

    def test_by_arrow(self, val, literals) -> bool:
        return val.is_null()


class IsNotNull(Tester):
    name = "isNotNull"

    def test_by_value(self, val, literals) -> bool:
        return val is not None

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        return True

    def test_by_arrow(self, val, literals) -> bool:
        return val.is_valid()


class IsNaN(Tester):
    name = "isNaN"

    def test_by_value(self, val, literals) -> bool:
        return _is_nan(val)

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        # Finite bounds can omit NaN values.
        return True

    def test_by_arrow(self, val, literals):
        return None


class NotBetween(Tester):
    name = "notBetween"
    literal_arity = 2

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals, 2):
            return False
        return val < literals[0] or val > literals[1]

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _has_nan(min_v, max_v, literals, 2):
            return True
        if _null_literal(literals, 2):
            return False
        return literals[0] > min_v or literals[1] < max_v

    def test_by_arrow(self, val, literals) -> bool:
        return (val < literals[0]) | (val > literals[1])


class Like(Tester):
    name = "like"
    literal_arity = 1
    negated = False

    @staticmethod
    def _sql_like_to_regex(pattern: str, escape_char: str = '\\') -> str:
        """Convert a SQL LIKE pattern to a Python regex pattern."""
        regex_parts = []
        index = 0
        length = len(pattern)
        while index < length:
            char = pattern[index]
            if char == escape_char:
                if index + 1 < length:
                    next_char = pattern[index + 1]
                    if next_char in ('_', '%', escape_char):
                        regex_parts.append(re.escape(next_char))
                        index += 2
                        continue
                    else:
                        raise ValueError(
                            f"Invalid escape sequence '{pattern}' at position {index}")
                else:
                    raise ValueError(
                        f"Invalid escape sequence '{pattern}' at position {index}")
            elif char == '_':
                regex_parts.append('(?s:.)')
            elif char == '%':
                regex_parts.append('(?s:.*)')
            else:
                regex_parts.append(re.escape(char))
            index += 1
        return ''.join(regex_parts)

    def test_by_value(self, val, literals) -> bool:
        if val is None or _null_literal(literals):
            return False
        if not isinstance(val, str):
            return False
        pattern = self._sql_like_to_regex(str(literals[0]))
        matches = re.fullmatch(pattern, val) is not None
        return not matches if self.negated else matches

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        return not _null_literal(literals)

    def test_by_arrow(self, val, literals) -> bool:
        return True


class NotLike(Like):
    name = "notLike"
    negated = True

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        if _null_literal(literals):
            return False
        optimized = try_optimize_like(literals[0])
        if optimized is None or optimized[0] != 'starts_with':
            return True
        # Strings with the same prefix form a contiguous interval.
        prefix = optimized[1]
        return not (isinstance(min_v, str) and isinstance(max_v, str)
                    and min_v.startswith(prefix) and max_v.startswith(prefix))


def _array_element_key(value, float_format=None):
    if value is None:
        return None
    if float_format or isinstance(value, float):
        # Java Float/Double.compare canonicalizes NaNs and distinguishes signed zeros.
        try:
            return struct.pack(float_format or '>d', float('nan') if value != value else value)
        except (OverflowError, struct.error):
            return struct.pack(float_format or '>d', float('-inf') if value < 0 else float('inf'))
    if isinstance(value, pyarrow.TimestampScalar):
        return value.type.tz is not None, _timestamp_literal_in_field_units(value, 'ns')
    if isinstance(value, datetime):
        # Compare instants across time zones, including repeated local times.
        aware = value.utcoffset() is not None
        if isinstance(value, pandas.Timestamp):
            value = pyarrow.scalar(value.asm8)
        return aware, _timestamp_literal_in_field_units(value, 'ns')
    return bytes(value) if isinstance(value, bytearray) else value


class ArrayContains(Tester):
    name = 'arrayContains'

    def test_by_value(self, val, literals) -> bool:
        if val is None:
            return False
        if isinstance(val, (str, bytes, bytearray, dict)) or not hasattr(val, '__iter__'):
            raise ValueError("Expected an ARRAY value for membership filtering")
        float_format = None
        if isinstance(literals, ArrayLiterals):
            if literals._lookup is None:
                element_type = PyarrowFieldParser.from_paimon_type(literals.column_type.element)
                if pyarrow.types.is_floating(element_type):
                    float_format = '>f' if pyarrow.types.is_float32(element_type) else '>d'
                literals._lookup = float_format, frozenset(_array_element_key(v, float_format) for v in literals)
            float_format, keys = literals._lookup
        else:
            keys = frozenset(map(_array_element_key, literals))
        values = (_array_element_key(v, float_format) for v in val if v is not None)
        return self.matches(values, keys)

    def matches(self, values, keys):
        return any(value in keys for value in values)

    def test_by_stats(self, min_v, max_v, literals) -> bool:
        return True

    def test_by_arrow(self, val, literals):
        return None


class ArraysOverlap(ArrayContains):
    name = 'arraysOverlap'


class ArrayContainsAll(ArrayContains):
    name = 'arrayContainsAll'

    def matches(self, values, keys):
        return not keys or (None not in keys and not keys.difference(values))
