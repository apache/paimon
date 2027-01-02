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

"""
SQL WHERE clause parser for PyPaimon.

Parses simple SQL-like WHERE expressions into Predicate objects.

Supported operators:
  =, !=, <>, <, <=, >, >=,
  IS NULL, IS NOT NULL,
  IN (...), NOT IN (...),
  BETWEEN ... AND ...,
  LIKE '...', NOT LIKE '...'

Supported connectors: AND, OR (AND has higher precedence than OR).
Parenthesized grouping and the constant predicates TRUE and FALSE are supported.

Examples:
  "age > 18"
  "name = 'Alice' AND age >= 20"
  "status IN ('active', 'pending')"
  "score BETWEEN 60 AND 100"
  "name LIKE 'A%'"
  "deleted_at IS NULL"
  "FALSE"
  "age > 18 OR (name = 'Bob' AND status = 'active')"
"""

import calendar
import datetime
import decimal
import re
from typing import Any, List, Optional

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.time_utils import local_to_utc_seconds
from pypaimon.schema.data_types import AtomicType, DataField


def parse_where_clause(where_string: str, fields: List[DataField]) -> Optional[Predicate]:
    """Parse a SQL WHERE expression. An empty string clears the filter."""
    tokens = _tokenize(where_string.strip())
    if not tokens:
        return None
    parser = _Parser(tokens, fields)
    predicate = parser.expression()
    if parser.peek() is not None:
        raise ValueError(f"Unexpected tokens after parsing: {' '.join(tokens[parser.pos:])}")
    return predicate


def _cast_decimal(value_str: str, type_name: str) -> decimal.Decimal:
    """Cast a DECIMAL literal, rescaled to the column's scale.

    A DECIMAL column reads back as decimal.Decimal, and the pushed-down Arrow
    filter binds the literal's own scale rather than the column's, so a literal
    written at a different scale (e.g. ``50`` against a ``DECIMAL(10, 2)``
    ``50.00``) would silently match nothing. Rescale to the column scale when the
    value is exact there; otherwise keep it as written (it then correctly matches
    no row). A malformed literal is re-raised as ValueError, which
    parse_where_clause documents and the CLI relies on.
    """
    try:
        value = decimal.Decimal(value_str)
    except decimal.InvalidOperation:
        raise ValueError(f"Invalid DECIMAL literal: {value_str!r}") from None

    match = re.search(r'\(\s*(\d+)\s*,\s*(\d+)\s*\)', type_name)
    precision = int(match.group(1)) if match else 38
    scale = int(match.group(2)) if match else 0
    # Quantize in a context wide enough for the column precision. The default
    # context caps precision at 28, so a DECIMAL(38, 2) literal in integer form
    # would raise InvalidOperation here, fall through unscaled, and then match
    # nothing once the Arrow filter binds it at scale 0.
    context = decimal.Context(prec=max(precision, 1))
    try:
        rescaled = value.quantize(decimal.Decimal(1).scaleb(-scale), context=context)
    except decimal.InvalidOperation:
        return value
    return rescaled if rescaled == value else value


def _cast_date(value_str: str) -> datetime.date:
    """Parse a DATE literal as ``YYYY-MM-DD``.

    ``datetime.date.fromisoformat`` only exists on Python 3.7+, while pypaimon
    still declares ``python_requires >= 3.6`` and runs a 3.6 test lane, so parse
    through ``strptime`` instead.
    """
    try:
        return datetime.datetime.strptime(value_str.strip(), '%Y-%m-%d').date()
    except ValueError:
        raise ValueError(f"Invalid DATE literal: {value_str!r}") from None


_TIME_PATTERN = re.compile(r'(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?')


def _cast_time(value_str: str) -> datetime.time:
    """Parse a TIME literal as a wall-clock ``HH:MM[:SS[.ffffff]]``.

    ``datetime.time.fromisoformat`` only exists on Python 3.7+, and it also
    accepts a UTC offset (``12:30:00+01:00``) that a Paimon TIME -- which has no
    time zone -- cannot represent; Arrow would then compare only the wall-clock
    part and match a value the user did not ask for. Parse a plain time here and
    reject any offset.
    """
    match = _TIME_PATTERN.fullmatch(value_str.strip())
    if match is None:
        raise ValueError(f"Invalid TIME literal: {value_str!r}")
    hour, minute, second, fraction = match.groups()
    microsecond = int(fraction.ljust(6, '0')) if fraction else 0
    try:
        return datetime.time(int(hour), int(minute),
                             int(second) if second else 0, microsecond)
    except ValueError:
        raise ValueError(f"Invalid TIME literal: {value_str!r}") from None


def _cast_timestamp(value_str: str, precision: int) -> Any:
    """Keep sub-microsecond literals as text for the typed reader."""
    parts = re.fullmatch(r'(\d{4}-\d{2}-\d{2})(?:[ T](\S+))?', value_str.strip())
    if parts is not None:
        date_str, time_str = parts.groups()
        try:
            date = _cast_date(date_str)
            if time_str and precision > 6:
                clock, _, fraction = time_str.partition('.')
                if 6 < len(fraction) <= min(precision, 9):
                    if not fraction.isdigit():
                        raise ValueError
                    _cast_time(clock + '.' + fraction[:6])
                    return value_str
            time = _cast_time(time_str) if time_str else datetime.time()
            return datetime.datetime.combine(date, time)
        except ValueError:
            pass
    raise ValueError(f"Invalid TIMESTAMP literal: {value_str!r}") from None


_ZONED_TIMESTAMP_PATTERN = re.compile(r'(.+?:.+?)(?:[Zz]|([+-])(\d{2})(?::?([0-5]\d))?)')


def _cast_timestamp_ltz(value_str: str, precision: int) -> datetime.datetime:
    """Parse a TIMESTAMP_LTZ literal as a UTC datetime.

    The literal may end with ``Z`` or an offset such as ``+01:00``. Without one it
    is in the process time zone, as in Java's string cast (``TimeZone.getDefault()``).
    """
    text = value_str.strip()
    utc = datetime.timezone.utc
    epoch = datetime.datetime(1970, 1, 1, tzinfo=utc)
    try:
        zoned = _ZONED_TIMESTAMP_PATTERN.fullmatch(text)
        wall_clock = zoned.group(1) if zoned else text
        value = _cast_timestamp(wall_clock, precision)
        nanos = 0
        if isinstance(value, str):
            clock, fraction = wall_clock.split('.')
            value = _cast_timestamp(clock + '.' + fraction[:6], precision)
            nanos = int(fraction[6:].ljust(3, '0'))
        if zoned:
            sign, hours, minutes = zoned.groups()[1:]
            offset = datetime.timedelta(hours=int(hours or 0), minutes=int(minutes or 0))
            value = value.replace(tzinfo=datetime.timezone(-offset if sign == '-' else offset)).astimezone(utc)
        else:
            seconds = local_to_utc_seconds(calendar.timegm(value.timetuple()))
            value = epoch + datetime.timedelta(seconds=seconds, microseconds=value.microsecond)
        if nanos:
            import pandas

            # pandas.Timestamp is a datetime that also keeps nanoseconds.
            micros = (value - epoch) // datetime.timedelta(microseconds=1)
            value = pandas.Timestamp(micros * 1000 + nanos, unit='ns', tz='UTC')
        return value
    except (ValueError, OverflowError):
        raise ValueError(f"Invalid TIMESTAMP_LTZ literal: {value_str!r}") from None


def _cast_boolean(value_str: str) -> bool:
    """Parse a BOOLEAN literal, accepting the same spellings as Java ``BinaryStringUtils.toBoolean``."""
    literal = value_str.lower()
    if literal in ('t', 'true', 'y', 'yes', '1'):
        return True
    if literal in ('f', 'false', 'n', 'no', '0'):
        return False
    raise ValueError(f"Invalid BOOLEAN literal: {value_str!r}")


def _cast_literal(value_str: Optional[str], type_name: str) -> Any:
    """Cast a literal string to the appropriate Python type based on the field type."""
    if value_str is None:
        return None

    integer_types = {'TINYINT', 'SMALLINT', 'INT', 'INTEGER', 'BIGINT'}
    float_types = {'FLOAT', 'DOUBLE'}
    decimal_types = {'DECIMAL', 'NUMERIC', 'DEC'}

    base_type = type_name.split('(')[0].strip()

    if base_type in ('BLOB', 'BINARY', 'VARBINARY', 'BYTES'):
        return value_str.encode('utf-8')
    if base_type in integer_types:
        return int(value_str)
    if base_type in float_types:
        return float(value_str)
    if base_type in decimal_types:
        return _cast_decimal(value_str, type_name)
    if base_type == 'BOOLEAN':
        return _cast_boolean(value_str)
    if base_type == 'DATE':
        return _cast_date(value_str)
    if base_type == 'TIME':
        return _cast_time(value_str)
    timestamp = re.fullmatch(r'TIMESTAMP\b(?:\s*\(\s*(\d+)\s*\))?(?:\s*WITHOUT\s+TIME\s+ZONE)?', type_name)
    if timestamp:
        return _cast_timestamp(value_str, int(timestamp.group(1) or 6))
    timestamp_ltz = re.fullmatch(
        r'TIMESTAMP(?:_LTZ\b(?:\s*\(\s*(\d+)\s*\))?|(?:\s*\(\s*(\d+)\s*\))?\s*WITH\s+LOCAL\s+TIME\s+ZONE)', type_name)
    if timestamp_ltz:
        return _cast_timestamp_ltz(value_str, int(timestamp_ltz.group(1) or timestamp_ltz.group(2) or 6))
    return value_str


_TOKEN_PATTERN = re.compile(
    r"""
      '(?:[^'\\]|\\.|'')*'    # single-quoted string ('' is an escaped quote)
    | "(?:[^"\\]|\\.)*"        # double-quoted string
    | <=                       # <=
    | >=                       # >=
    | <>                       # <>
    | !=                       # !=
    | [=<>]                    # single-char operators
    | [(),]                    # punctuation
    | [^\s,()=<>!'"]+          # unquoted word / number
    | (?P<invalid>\S)          # unmatched quote or operator
    """,
    re.VERBOSE,
)


def _tokenize(expression: str) -> List[str]:
    """Tokenize a WHERE clause string."""
    tokens = []
    for match in _TOKEN_PATTERN.finditer(expression):
        if match.lastgroup == 'invalid':
            raise ValueError(f"Unexpected character {match.group()!r} in WHERE clause")
        tokens.append(match.group())
    return tokens


_COMPARISONS = {
    '=': PredicateBuilder.equal,
    '!=': PredicateBuilder.not_equal,
    '<>': PredicateBuilder.not_equal,
    '<': PredicateBuilder.less_than,
    '<=': PredicateBuilder.less_or_equal,
    '>': PredicateBuilder.greater_than,
    '>=': PredicateBuilder.greater_or_equal,
}


class _Parser:
    def __init__(self, tokens, fields):
        self.tokens = tokens
        self.pos = 0
        self.builder = PredicateBuilder(fields)

    def peek(self):
        return self.tokens[self.pos].upper() if self.pos < len(self.tokens) else None

    def take(self):
        token = self.tokens[self.pos]
        self.pos += 1
        return token

    def accept(self, keyword):
        if self.peek() != keyword:
            return False
        self.pos += 1
        return True

    def expression(self):
        terms = [self.conjunction()]
        while self.accept('OR'):
            terms.append(self.conjunction())
        return self.builder.or_predicates(terms)

    def conjunction(self):
        terms = [self.primary()]
        while self.accept('AND'):
            terms.append(self.primary())
        return self.builder.and_predicates(terms)

    def primary(self):
        if self.peek() is None:
            raise ValueError("Unexpected end of WHERE clause")
        if self.accept('('):
            result = self.expression()
            if not self.accept(')'):
                raise ValueError("Missing closing parenthesis ')'")
            return result

        field = self.take()
        builder = self.builder
        # TRUE and FALSE can also be column names in a comparison.
        if field.upper() in ('TRUE', 'FALSE') and self.peek() in (None, 'AND', 'OR', ')'):
            return builder.always_true() if field.upper() == 'TRUE' else builder.always_false()
        if self.peek() is None:
            raise ValueError(f"Unexpected end after field name '{field}'")
        try:
            data_type = builder.field_type(field)
        except ValueError:
            raise ValueError(f"Unknown field '{field}'. Available fields: {sorted(builder.field_names)}") from None
        if not isinstance(data_type, AtomicType):
            raise ValueError(f"Field '{field}' has a non-atomic type which is not supported in WHERE clauses.")
        field_type = data_type.type.upper()

        if self.accept('IS'):
            negate = self.accept('NOT')
            if not self.accept('NULL'):
                raise ValueError(f"Expected 'NULL' after {'IS NOT' if negate else 'IS'} for field '{field}'")
            return builder.is_not_null(field) if negate else builder.is_null(field)

        negate = self.accept('NOT')
        if self.accept('IN'):
            values = self.in_list(field_type)
            return builder.is_not_in(field, values) if negate else builder.is_in(field, values)
        if self.accept('LIKE'):
            pattern = self.literal()
            return builder.not_like(field, pattern) if negate else builder.like(field, pattern)
        if self.accept('BETWEEN'):
            lower = _cast_literal(self.literal(), field_type)
            if not self.accept('AND'):
                operator = 'NOT BETWEEN' if negate else 'BETWEEN'
                raise ValueError(f"Expected 'AND' in {operator} expression for field '{field}'")
            upper = _cast_literal(self.literal(), field_type)
            if not negate:
                return builder.between(field, lower, upper)
            # Only the comparison with the non-null bound can match.
            if lower is None:
                return builder.greater_than(field, upper)
            if upper is None:
                return builder.less_than(field, lower)
            return builder.not_between(field, lower, upper)
        if negate:
            raise ValueError(f"Expected 'IN', 'BETWEEN' or 'LIKE' after 'NOT' for field '{field}'")
        operator = self.take()
        compare = _COMPARISONS.get(operator)
        if compare is None:
            raise ValueError(f"Unsupported operator '{operator}' for field '{field}'.")
        return compare(builder, field, _cast_literal(self.literal(), field_type))

    def in_list(self, field_type):
        if not self.accept('('):
            raise ValueError("Expected '(' after IN")
        if self.accept(')'):
            return []
        values = []
        while True:
            if self.peek() in (None, ',', ')', '('):
                raise ValueError("Expected a literal in IN list")
            values.append(_cast_literal(self.literal(), field_type))
            if self.accept(')'):
                return values
            if not self.accept(','):
                raise ValueError("Expected ',' or ')' in IN list")

    def literal(self):
        if self.peek() is None:
            raise ValueError("Expected a literal value but reached end of expression")
        token = self.take()
        if token.upper() == 'NULL':
            return None
        if token.startswith("'") and token.endswith("'"):
            return token[1:-1].replace("''", "'")
        if token.startswith('"') and token.endswith('"'):
            return token[1:-1]
        return token
