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
import sys
import struct
from dataclasses import dataclass
from datetime import date, datetime, time
from functools import partial
from decimal import Decimal
from typing import Any, List, Optional

import pandas
import pyarrow

from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.schema.data_types import ArrayType, AtomicType, PyarrowFieldParser
from pypaimon.table.row.internal_row import InternalRow


_TIMESTAMP_UNIT_SCALE = {'s': 9, 'ms': 6, 'us': 3, 'ns': 0}
_ENCODED_SCALAR_TYPES = (pyarrow.DictionaryScalar, pyarrow.UnionScalar, pyarrow.ExtensionScalar)
if hasattr(pyarrow, "RunEndEncodedScalar"):
    _ENCODED_SCALAR_TYPES += (pyarrow.RunEndEncodedScalar,)


def _unwrap_encoded_scalar(value):
    # as_py() can turn a valid encoded timestamp into pandas.NaT.
    # Custom extension scalar classes can give their storage a different meaning.
    while type(value) in _ENCODED_SCALAR_TYPES and value.is_valid:
        value = value.value
    return value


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


class TimeLiterals(list):
    """Preserve nanoseconds that datetime.time cannot represent."""

    def __init__(self, values):
        super().__init__(values)
        self.nanos = [self.to_nanos(v) if v is not None else None for v in values]

    @staticmethod
    def to_nanos(value):
        if isinstance(value, pyarrow.Time64Scalar):
            # PyArrow 6 does not expose Time64Scalar.value.
            return value.value if hasattr(value, 'value') else value.cast(pyarrow.int64()).as_py()
        seconds = (value.hour * 60 + value.minute) * 60 + value.second
        return (seconds * 1000000 + value.microsecond) * 1000


class TimestampLiterals(list):
    """Keep Arrow timestamps for the reader and reuse exact ticks for Python comparisons."""

    def __init__(self, values, method):
        super().__init__(values)
        self._membership = method in ('in', 'notIn')
        self._ticks = {}

    def in_units(self, unit, aware):
        key = (unit, aware)
        if key not in self._ticks:
            self._ticks[key] = self._convert(unit, aware)
        return self._ticks[key]

    def _convert(self, unit, aware):
        ticks = []
        for value in self:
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
                if self._membership:
                    continue  # A naive timestamp cannot equal an aware one.
                return None
            tick = _timestamp_literal_in_field_units(value, unit)
            if self._membership and not isinstance(tick, int):
                continue  # A fractional tick cannot equal any stored value.
            ticks.append(tick)
        return ticks


def _null_literal(literals, arity=1) -> bool:
    """A null literal matches no row, as in Java LeafBinaryFunction and LeafTernaryFunction."""
    return not literals or len(literals) < arity or any(
        literal is None for literal in literals[:arity])


class _Testers:
    def __get__(self, instance, owner):
        from pypaimon.execution.python.read.predicate import TESTERS
        return TESTERS


@dataclass
class Predicate:
    method: str
    index: Optional[int]
    field: Optional[str]
    literals: Optional[List[Any]] = None
    # Physical source path for predicates built against a flat projection view.
    field_path: Optional[List[str]] = None

    testers = _Testers()

    def constant_value(self) -> Optional[bool]:
        if self.method in ('and', 'or') and not self._compound_children():
            return self.method == 'and'
        if self.method in ('alwaysTrue', 'alwaysFalse'):
            return self.method == 'alwaysTrue'
        return None

    def has_null_literal(self) -> bool:
        if self.method in ('between', 'notBetween'):
            return _null_literal(self.literals, 2)
        if self.method in ('equal', 'notEqual', 'lessThan', 'lessOrEqual', 'greaterThan', 'greaterOrEqual',
                           'startsWith', 'endsWith', 'contains', 'like', 'notLike'):
            return _null_literal(self.literals)
        return False

    def _compound_children(self) -> List['Predicate']:
        if self.literals is None:
            raise ValueError("Compound predicate requires a child list.")
        return self.literals

    def new_index(self, index: int):
        return Predicate(
            method=self.method,
            index=index,
            field=self.field,
            literals=self.literals,
            field_path=self.field_path)

    def new_literals(self, literals: List[Any]):
        if isinstance(self.literals, ArrayLiterals):
            literals = ArrayLiterals(self.field, self.literals.column_type, literals)
        return Predicate(
            method=self.method,
            index=self.index,
            field=self.field,
            literals=literals,
            field_path=self.field_path)

    def test(self, record: InternalRow) -> bool:
        from pypaimon.execution.python.read.predicate import test
        return test(self, record)

    def test_by_simple_stats(self, stat: SimpleStats, row_count: int) -> bool:
        from pypaimon.execution.python.read.predicate import test_by_simple_stats
        return test_by_simple_stats(self, stat, row_count)

    def to_arrow(self, schema: Optional[pyarrow.Schema] = None) -> Any:
        from pypaimon.execution.python.read.predicate import to_arrow
        return to_arrow(self, schema)


ARRAY_METHODS = frozenset(('arrayContains', 'arraysOverlap', 'arrayContainsAll'))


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


class ArrayLiterals(list):
    """Typed literals and their lookup keys, prepared once by the builder."""

    def __init__(self, field, column_type, literals):
        if not isinstance(column_type, ArrayType):
            raise ValueError("Expected an ARRAY field for {!r}, got {}".format(field, column_type))
        element = column_type.element
        if not isinstance(element, AtomicType) or element.type.upper() in ('BLOB', 'VARIANT'):
            raise ValueError("Unsupported ARRAY element type {} for {!r}".format(element, field))
        self.column_type = column_type
        element_type = PyarrowFieldParser.from_paimon_type(element)
        self.key = _array_element_key
        if pyarrow.types.is_floating(element_type):
            float_format = '>f' if pyarrow.types.is_float32(element_type) else '>d'
            self.key = partial(_array_element_key, float_format=float_format)
        if isinstance(literals, (str, bytes, bytearray)):
            raise TypeError("Expected a sequence of element literals for {!r}".format(field))
        super().__init__(bytes(v) if isinstance(v, bytearray) else v for v in literals)
        for i, value in enumerate(self):
            if value is not None and not self._valid_literal(element_type, value):
                raise ValueError("Invalid literal at position {} for {!r} ({}): {!r}".format(
                    i, field, column_type, value))
        self.keys = frozenset(self.key(v) for v in self)

    @staticmethod
    def _valid_literal(t, value):
        if pyarrow.types.is_timestamp(t):
            if isinstance(value, pyarrow.TimestampScalar):
                return value.is_valid and (value.type.tz is None) == (t.tz is None)
            return isinstance(value, datetime) and (value.utcoffset() is None) == (t.tz is None)
        if isinstance(value, int) and not isinstance(value, bool):
            return pyarrow.types.is_integer(t) or pyarrow.types.is_floating(t) or pyarrow.types.is_decimal(t)
        if isinstance(value, float):
            return pyarrow.types.is_floating(t)
        if isinstance(value, Decimal):
            return pyarrow.types.is_decimal(t) and value.is_finite()
        if isinstance(value, time):
            return pyarrow.types.is_time(t) and value.utcoffset() is None
        return isinstance(value, (bool, str, bytes, date)) and pyarrow.scalar(value).type == t


def __getattr__(name):
    if name.startswith('__') and name != '__all__':
        raise AttributeError(name)
    from pypaimon.execution.python.read import predicate
    if name == '__all__':
        return ([key for key in globals() if not key.startswith('_')]
                + [key for key in vars(predicate) if not key.startswith('_')])
    return getattr(predicate, name)


if sys.version_info < (3, 7):
    from pypaimon.execution.python.read import predicate as _legacy
    globals().update({name: obj for name, obj in vars(_legacy).items() if not name.startswith('__')})
