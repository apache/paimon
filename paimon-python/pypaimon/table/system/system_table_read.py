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

"""Read pipeline for system tables.

Mirrors the user-facing surface of :class:`TableRead` (``to_arrow``,
``to_pandas``, ``to_iterator``, ``to_record_batch_iterator``,
``to_duckdb``) so callers reach for the same API as a regular data
table. The implementation operates purely on the in-memory PyArrow
tables produced by :class:`SystemSplit` — no manifest reads, no data
files.
"""

import re
from datetime import datetime
from typing import Any, Iterator, List, Optional, TYPE_CHECKING

import pandas
import pyarrow
from pyarrow import compute as pyarrow_compute
from pyarrow import dataset as pyarrow_dataset

from pypaimon.common.predicate import Like, Predicate, _timestamp_literal_in_field_units
from pypaimon.read.split import Split
from pypaimon.schema.data_types import (
    AtomicType, DataField, PyarrowFieldParser)
from pypaimon.table.system.system_table_scan import SystemSplit

if TYPE_CHECKING:  # pragma: no cover - type-only import
    from pypaimon.table.system.system_table import SystemTable


_PREDICATE_NOT_SUPPORTED = "This predicate is not supported on system tables"
_STRING_PREDICATES = ("startsWith", "endsWith", "contains", "like", "notLike")
_ENCODED_SCALAR_TYPES = (pyarrow.DictionaryScalar, pyarrow.UnionScalar, pyarrow.ExtensionScalar)
if hasattr(pyarrow, "RunEndEncodedScalar"):
    _ENCODED_SCALAR_TYPES += (pyarrow.RunEndEncodedScalar,)

# Value comparisons (equal / greater-than / is-in / ...) have no PyArrow
# compute kernel for nested columns such as ``$files.write_cols`` or
# ``$table_indexes.dv_ranges``; only null checks work there.
_COMPARISON_NEEDS_SCALAR = ("isNull", "isNotNull")


def _unwrap_encoded_scalar(value):
    # as_py() can turn a valid encoded timestamp into pandas.NaT.
    # Custom extension scalar classes can give their storage a different meaning.
    while type(value) in _ENCODED_SCALAR_TYPES and value.is_valid:
        value = value.value
    return value


class SystemTableRead:
    """In-memory read pipeline backed by a single SystemSplit."""

    def __init__(
        self,
        system_table: "SystemTable",
        read_type: List[DataField],
        predicate: Optional[Predicate],
        limit: Optional[int],
    ):
        self.system_table = system_table
        self.read_type = read_type
        self.predicate = predicate
        self.limit = limit

    def to_arrow(self, splits: List[Split]) -> pyarrow.Table:
        return self._materialise(splits)

    def to_pandas(self, splits: List[Split]) -> pandas.DataFrame:
        return self.to_arrow(splits).to_pandas()

    def to_iterator(self, splits: List[Split]) -> Iterator[dict]:
        arrow_table = self.to_arrow(splits)
        column_names = arrow_table.schema.names
        for batch in arrow_table.to_batches():
            py_columns = [batch.column(i).to_pylist()
                          for i in range(batch.num_columns)]
            for row_idx in range(batch.num_rows):
                yield {column_names[c]: py_columns[c][row_idx]
                       for c in range(batch.num_columns)}

    def to_record_batch_iterator(
        self, splits: List[Split]
    ) -> Iterator[pyarrow.RecordBatch]:
        for batch in self.to_arrow(splits).to_batches():
            yield batch

    def to_duckdb(
        self,
        splits: List[Split],
        table_name: str,
        connection: Optional[Any] = None,
    ):
        import duckdb

        con = connection or duckdb.connect(database=":memory:")
        con.register(table_name, self.to_arrow(splits))
        return con

    def _materialise(self, splits: List[Split]) -> pyarrow.Table:
        from pypaimon.read.push_down_utils import (
            predicate_field_names, predicate_supports_arrow_filter, rewrite_predicate_indices)

        predicate = self.predicate
        if predicate is not None and not isinstance(predicate, Predicate):
            # Preserve the public error contract for non-Predicate filter
            # objects (e.g. ``with_filter(object())``): predicate_supports_
            # arrow_filter dereferences ``.method`` and would otherwise leak
            # an internal AttributeError.
            raise NotImplementedError(_PREDICATE_NOT_SUPPORTED)
        requires_row_filter = predicate is not None and (
            self._validate_filter(predicate) or not predicate_supports_arrow_filter(predicate)
        )

        if not splits:
            return self._empty_table()

        row_predicate = None
        if requires_row_filter:
            predicate_fields = predicate_field_names(predicate)
            filter_fields = [f for f in self.system_table.row_type().fields if f.name in predicate_fields]
            row_predicate = rewrite_predicate_indices(predicate, filter_fields)

        projected_names = [f.name for f in self.read_type]
        slices: List[pyarrow.Table] = []
        for split in splits:
            if not isinstance(split, SystemSplit):
                raise TypeError(
                    "SystemTableRead expects SystemSplit but received "
                    + type(split).__name__
                )
            arrow_table = split.arrow_table()
            # Filter on the full schema before projection so a predicate may
            # reference columns that are not part of the projection.
            if row_predicate is not None:
                arrow_table = self._filter_rows(arrow_table, row_predicate, filter_fields)
            elif predicate is not None:
                arrow_predicate = predicate.to_arrow(arrow_table.schema)
                # PyArrow 6 accepts expressions in Dataset scans, not Table.filter.
                arrow_table = pyarrow_dataset.dataset(arrow_table).to_table(filter=arrow_predicate)
            if projected_names:
                arrow_table = arrow_table.select(projected_names)
            slices.append(arrow_table)

        combined = pyarrow.concat_tables(slices)
        if self.limit is not None and combined.num_rows > self.limit:
            combined = combined.slice(0, self.limit)
        return combined.cast(PyarrowFieldParser.from_paimon_schema(self.read_type))

    def _filter_rows(
        self, arrow_table: pyarrow.Table, predicate: Predicate, fields: List[DataField]
    ) -> pyarrow.Table:
        # Predicates without field references have the same result for every row.
        if not fields:
            return arrow_table if self._test_row(predicate, (), {}) else arrow_table.slice(0, 0)
        # Keep timestamps as scalars until their comparison is reached.
        columns = []
        for field in fields:
            column = arrow_table.column(field.name)
            columns.append(column if pyarrow.types.is_timestamp(column.type) else column.to_pylist())
        literal_cache = {}
        mask = pyarrow.array([
            self._test_row(predicate, row, literal_cache) for row in zip(*columns)
        ], type=pyarrow.bool_())
        return arrow_table.filter(mask)

    def _test_row(self, predicate: Predicate, row: tuple, literal_cache: dict) -> bool:
        # Each iterator resumes at the next sibling. AND continues on true, OR on false.
        matched = True
        parents = [(True, iter((predicate,)))]
        while parents:
            continue_on, children = parents[-1]
            child = next(children, None) if matched == continue_on else None
            if child is None:
                parents.pop()
            elif child.method in ("and", "or"):
                matched = child.method == "and"
                parents.append((matched, iter(child.literals)))
            else:
                matched = bool(self._test_leaf(child, row, literal_cache))
        return matched

    def _test_leaf(self, predicate: Predicate, row: tuple, literal_cache: dict) -> bool:
        constant = predicate.constant_value()
        if constant is not None:
            return constant

        value = row[predicate.index]
        if predicate.method == "like":
            # SQL '_' matches a newline too, as in Java's Like predicate.
            return value is not None and re.fullmatch(
                Like._sql_like_to_regex(predicate.literals[0]), value, flags=re.DOTALL
            ) is not None

        # Leaves on the same field can need different representations.
        key = id(predicate)
        if key not in literal_cache:
            literal_cache[key] = self._prepare_literals(value, predicate)
        nanos, literals = literal_cache[key]
        tester = Predicate.testers[predicate.method]
        if nanos is not None:
            matches = tester.test_by_value(_timestamp_literal_in_field_units(value, "ns"), nanos)
            if not literals:
                return matches
            # Only mixed membership lists also need a Python comparison.
            if predicate.method == "in":
                return matches or tester.test_by_value(value.as_py(), literals)
            return matches and tester.test_by_value(value.as_py(), literals)
        if isinstance(value, pyarrow.TimestampScalar):
            value = value.as_py()
        return tester.test_by_value(value, literals)

    def _prepare_literals(self, value, predicate):
        literals = predicate.literals or []
        nanos = None
        if isinstance(value, pyarrow.TimestampScalar):
            membership = predicate.method in ("in", "notIn")
            if membership and literals and all(lit is None or isinstance(lit, str) for lit in literals):
                if predicate.method == "notIn" and None in literals:
                    return [None], []
                strings = pyarrow.array(literals, type=pyarrow.string())
                # Use the same type checks as Arrow's set lookup before converting the candidates.
                pyarrow_compute.is_in(pyarrow.array([], type=value.type), value_set=strings)
                literals = strings.cast(value.type)
            nanos, literals = self._timestamp_literals(value.type, literals, membership)
        # Keep valid TimestampScalars on the original comparison path.
        return nanos, [
            v.as_py() if isinstance(v, pyarrow.Scalar) and (
                not isinstance(v, pyarrow.TimestampScalar) or not v.is_valid) else v
            for v in literals]

    @staticmethod
    def _timestamp_literals(field_type, literals, membership):
        """Return exact nanoseconds and the literals that still need Python comparison."""
        nanos = []
        fallback = []
        for value in literals:
            try:
                value = _unwrap_encoded_scalar(value)
                if value is None or (isinstance(value, pyarrow.Scalar) and not value.is_valid):
                    nanos.append(None)
                    continue
                if isinstance(value, pyarrow.TimestampScalar):
                    naive = value.type.tz is None
                elif isinstance(value, datetime) and value is not pandas.NaT:
                    naive = value.utcoffset() is None
                else:
                    naive = None
                if naive == (field_type.tz is None):
                    if isinstance(value, pandas.Timestamp):
                        value = pyarrow.scalar(value.asm8)
                    nanos.append(_timestamp_literal_in_field_units(value, "ns"))
                    continue
                if membership and naive is not None:
                    # A timestamp with opposite timezone awareness cannot be equal.
                    continue
            except (OverflowError, ValueError):
                # A datetime's UTC offset can be unrepresentable at a calendar boundary.
                pass
            if not membership:
                return None, [_unwrap_encoded_scalar(v) for v in literals]
            fallback.append(value)
        return nanos, fallback

    def _validate_filter(self, predicate: Predicate) -> bool:
        """Validate operands and report whether exact row evaluation is needed.

        System tables expose list/map/row columns (e.g. ``$files.write_cols``,
        ``$table_indexes.dv_ranges``). PyArrow has no equality / comparison /
        is-in kernel for those types, so ``arrow_table.filter`` would raise an
        internal ``ArrowNotImplementedError``. Surface the documented
        ``NotImplementedError`` instead. Null checks are left alone because the
        ``is_null`` / ``is_valid`` kernels do accept nested input.
        """
        field_types = {
            f.name: f.type for f in self.system_table.row_type().fields
        }
        requires_row_filter = False
        pending: List[Predicate] = [predicate]
        while pending:
            current = pending.pop()
            if current.method in ("and", "or"):
                pending.extend(current.literals or [])
                continue
            if current.method not in Predicate.testers:
                raise ValueError("Unsupported predicate method: " + current.method)
            if current.method == "isNaN":
                requires_row_filter = True
                continue
            if current.method in _COMPARISON_NEEDS_SCALAR:
                continue
            field_type = field_types.get(current.field)
            if field_type is not None and not isinstance(field_type, AtomicType):
                raise NotImplementedError(
                    "predicate pushdown of "
                    + repr(current.method)
                    + " on the non-scalar system-table column "
                    + repr(current.field)
                    + " (type "
                    + type(field_type).__name__
                    + ") is not supported; filter the resulting PyArrow / "
                    + "pandas table on the client side"
                )
            if current.method in _STRING_PREDICATES:
                if field_type is None:
                    raise ValueError("Unknown system-table column: " + repr(current.field))
                if not pyarrow.types.is_string(PyarrowFieldParser.from_paimon_type(field_type)):
                    raise NotImplementedError(
                        "String predicates require a string system-table column: " + repr(current.field))
                pattern_types = (str, type(None)) if current.method == "notLike" else str
                if (not current.literals or len(current.literals) != 1
                        or not isinstance(current.literals[0], pattern_types)):
                    raise ValueError("String predicates require a single string literal")
                if current.method in ("like", "notLike") and current.literals[0] is not None:
                    # Validate even when input is empty or another branch matches.
                    Like._sql_like_to_regex(current.literals[0])
                requires_row_filter = True
        return requires_row_filter

    def _empty_table(self) -> pyarrow.Table:
        target_schema = PyarrowFieldParser.from_paimon_schema(self.read_type)
        return pyarrow.Table.from_arrays(
            [pyarrow.array([], type=f.type) for f in target_schema],
            schema=target_schema,
        )
