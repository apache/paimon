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

from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, List, Optional

import pyarrow

from pypaimon.schema.data_types import ArrayType, AtomicType, PyarrowFieldParser


_ENCODED_SCALAR_TYPES = (pyarrow.DictionaryScalar, pyarrow.UnionScalar, pyarrow.ExtensionScalar)
if hasattr(pyarrow, "RunEndEncodedScalar"):
    _ENCODED_SCALAR_TYPES += (pyarrow.RunEndEncodedScalar,)


def _unwrap_encoded_scalar(value):
    # as_py() can turn a valid encoded timestamp into pandas.NaT.
    # Custom extension scalar classes can give their storage a different meaning.
    while type(value) in _ENCODED_SCALAR_TYPES and value.is_valid:
        value = value.value
    return value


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


def _null_literal(literals, arity=1) -> bool:
    """A null literal matches no row, as in Java LeafBinaryFunction and LeafTernaryFunction."""
    return not literals or len(literals) < arity or any(
        literal is None for literal in literals[:arity])


@dataclass
class Predicate:
    method: str
    index: Optional[int]
    field: Optional[str]
    literals: Optional[List[Any]] = None
    # Physical source path for predicates built against a flat projection view.
    field_path: Optional[List[str]] = None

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


ARRAY_METHODS = frozenset(('arrayContains', 'arraysOverlap', 'arrayContainsAll'))


class ArrayLiterals(list):
    """Validated array operands with the original element type."""

    def __init__(self, field, column_type, literals):
        if not isinstance(column_type, ArrayType):
            raise ValueError("Expected an ARRAY field for {!r}, got {}".format(field, column_type))
        element = column_type.element
        if not isinstance(element, AtomicType) or element.type.upper() in ('BLOB', 'VARIANT'):
            raise ValueError("Unsupported ARRAY element type {} for {!r}".format(element, field))
        self.column_type = column_type
        element_type = PyarrowFieldParser.from_paimon_type(element)
        self._lookup = None
        if isinstance(literals, (str, bytes, bytearray)):
            raise TypeError("Expected a sequence of element literals for {!r}".format(field))
        super().__init__(bytes(v) if isinstance(v, bytearray) else v for v in literals)
        for i, value in enumerate(self):
            if value is not None and not self._valid_literal(element_type, value):
                raise ValueError("Invalid literal at position {} for {!r} ({}): {!r}".format(
                    i, field, column_type, value))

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


def predicate_fields(predicate: Predicate) -> set:
    if predicate.field is not None:
        return {predicate.field}
    fields = set()
    for child in predicate.literals or []:
        fields.update(predicate_fields(child))
    return fields
