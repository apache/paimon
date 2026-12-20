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

import logging
from datetime import datetime
from functools import reduce
from typing import Callable, List, Optional

import pandas
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from pypaimon.common.predicate import (
    ARRAY_METHODS,
    ArrayLiterals,
    Predicate,
    TimestampLiterals,
    _timestamp_literal_in_field_units,
)
from pypaimon.read.push_down_utils import has_array_predicate, predicate_field_names, predicate_supports_arrow_filter
from pypaimon.read.reader.iface.record_batch_reader import (
    InternalRowWrapperIterator,
    RecordBatchReader,
    _polars_arrow_table,
)
from pypaimon.schema.data_types import DataField, PyarrowFieldParser

logger = logging.getLogger(__name__)


def _comparison_fields(predicate):
    if predicate.method in ('and', 'or'):
        return set().union(*(_comparison_fields(child) for child in predicate.literals))
    if predicate.method in ('isNull', 'isNotNull', 'isNaN'):
        # Null checks see the cast values, so they agree with comparisons.
        return {predicate.field}
    literals = predicate.literals or []
    # NOT IN with a NULL literal never matches, so skip the cast.
    if predicate.method == 'notIn' and any(value is None for value in literals):
        return set()
    if (predicate.method in ('equal', 'notEqual', 'lessThan', 'lessOrEqual', 'greaterThan',
                             'greaterOrEqual', 'in', 'notIn', 'between', 'notBetween',
                             'startsWith', 'endsWith', 'contains', 'like', 'notLike')
            and any(value is not None for value in literals)):
        return {predicate.field}
    return set()


def _try_cast(column, data_type):
    # Like SQL TRY_CAST: values that do not fit the declared type compare as NULL.
    try:
        return column.cast(data_type)
    except pa.ArrowNotImplementedError:
        return column  # Arrow cannot convert these types; filter on the masked values
    except pa.ArrowInvalid:
        values = column.unique()
        cast = []
        for index in range(len(values)):
            try:
                cast.append(values.slice(index, 1).cast(data_type))
            except pa.ArrowInvalid:
                cast.append(pa.nulls(1, data_type))
        return pa.concat_arrays(cast).take(pc.index_in(column, value_set=values))


def _needs_cast(source, target):
    # Arrow compares numbers, and times of one kind, directly, and nested columns only take
    # null checks; casting those could only lose precision or nullness.
    numeric = (pa.types.is_integer, pa.types.is_floating, pa.types.is_decimal)
    return not (pa.types.is_nested(target)
                or any(check(source) for check in numeric) and any(check(target) for check in numeric)
                or any(check(source) and check(target)
                       for check in (pa.types.is_timestamp, pa.types.is_date, pa.types.is_time)))


def _prepare_timestamp_predicate(predicate, timestamp_fields):
    """Prepare exact timestamp operands without changing the output or caller's predicate."""
    timestamp_types = {name: data_type for _, name, data_type in timestamp_fields}
    row_predicate = predicate.new_literals(predicate.literals)
    leaves = []
    pending = [row_predicate]
    while pending:
        current = pending.pop()
        if current.method in ('and', 'or'):
            current.literals = [child.new_literals(child.literals) for child in current.literals or []]
            pending.extend(current.literals)
            continue
        field_type = timestamp_types.get(current.field)
        if field_type is None:
            continue
        if current.method not in ('equal', 'notEqual', 'lessThan', 'lessOrEqual', 'greaterThan',
                                  'greaterOrEqual', 'in', 'notIn', 'between', 'notBetween',
                                  'isNull', 'isNotNull'):
            del timestamp_types[current.field]
            continue
        literals = []
        try:
            if isinstance(current.literals, TimestampLiterals):
                ticks = current.literals.in_units(field_type.unit, field_type.tz is not None)
                if ticks is None:
                    del timestamp_types[current.field]
                    continue
                leaves.append((current, ticks))
                continue
            for value in current.literals or []:
                if value is None or (isinstance(value, pa.TimestampScalar) and not value.is_valid):
                    literals.append(None)
                    continue
                if isinstance(value, pa.TimestampScalar):
                    compatible = (value.type.tz is None) == (field_type.tz is None)
                else:
                    compatible = (isinstance(value, datetime) and value is not pandas.NaT
                                  and (value.utcoffset() is None) == (field_type.tz is None))
                if not compatible:
                    # All leaves on a field must use the same representation. Leave
                    # incompatible types and timezone mismatches on the existing path.
                    del timestamp_types[current.field]
                    break
                if isinstance(value, pandas.Timestamp):
                    value = pa.scalar(value.asm8)
                ticks = _timestamp_literal_in_field_units(value, field_type.unit)
                if current.method in ('in', 'notIn') and not isinstance(ticks, int):
                    # A fractional tick cannot equal any stored value.
                    continue
                literals.append(ticks)
        except (OverflowError, ValueError):
            # A timezone conversion may fail for a valid datetime at a calendar
            # boundary. Preserve the original comparison and AND / OR short-circuit.
            del timestamp_types[current.field]
        leaves.append((current, literals))
    if not timestamp_types:
        return predicate, ()
    for current, literals in leaves:
        if current.field in timestamp_types and current.literals:
            current.literals = literals
    return row_predicate, tuple(index for index, name, _ in timestamp_fields if name in timestamp_types)


class FilterRecordBatchReader(RecordBatchReader):
    """
    Wraps a RecordBatchReader and filters each batch by predicate.
    Used for data evolution read where predicate cannot be pushed down to
    individual file readers. Only used when predicate columns are in read schema.
    """

    def __init__(
        self,
        reader: RecordBatchReader,
        predicate: Predicate,
        field_names: Optional[List[str]] = None,
        schema_fields: Optional[List[DataField]] = None,
        filter_view: Optional[Callable[[pa.RecordBatch], pa.RecordBatch]] = None,
    ):
        self.reader = reader
        self.predicate = predicate
        self.field_names = field_names
        self.schema_fields = schema_fields
        self._has_array_predicate = has_array_predicate(predicate)
        # The predicate tests this view; rows are taken from the original batch.
        self._filter_view = filter_view
        comparison_fields = _comparison_fields(predicate)
        self._comparison_types = {
            field.name: PyarrowFieldParser.from_paimon_type(field.type)
            for field in schema_fields or [] if field.name in comparison_fields}
        self._use_arrow_filter = predicate_supports_arrow_filter(predicate)
        self._predicate_fields = predicate_field_names(predicate)
        self._timestamp_filters = {(): (predicate, ())}
        self._adopt_metadata(reader)

    def read_arrow_batch(self) -> Optional[pa.RecordBatch]:
        while True:
            batch = self.reader.read_arrow_batch()
            if batch is None:
                return None
            self._refresh_blob_view_lookup(self.reader)
            if batch.num_rows == 0:
                return batch
            filtered = self._filter_batch(batch)
            if filtered is not None and filtered.num_rows > 0:
                return filtered
            continue

    def _filter_batch(self, batch: pa.RecordBatch) -> Optional[pa.RecordBatch]:
        view = batch if self._filter_view is None else self._filter_view(batch)
        filter_batch = self._coerce_comparison_types(view, batch)
        if self._has_array_predicate:
            return batch.filter(self.predicate_mask(self.predicate, filter_batch))
        if not self._use_arrow_filter:
            return self._filter_batch_by_row(batch, filter_batch)
        expr = self.predicate.to_arrow(filter_batch.schema)
        if expr is None:
            return self._filter_batch_by_row(batch, filter_batch)
        if filter_batch is not batch:
            position = '_paimon_filter_position'
            while position in filter_batch.schema.names:
                position += '_'
            data = pa.Table.from_batches([filter_batch]).append_column(
                position, pa.array(range(batch.num_rows), type=pa.int64()))
            selected = ds.InMemoryDataset(data).scanner(columns=[position], filter=expr).to_table()
            return batch.take(selected.column(0).combine_chunks()) if selected.num_rows else None
        result = ds.InMemoryDataset(pa.Table.from_batches([batch])).scanner(
            filter=expr
        ).to_table()
        if result.num_rows == 0:
            return None
        batches = result.to_batches()
        if not batches:
            return None
        if len(batches) == 1:
            return batches[0]
        concat_batches = getattr(pa, "concat_batches", None)
        if concat_batches is not None:
            return concat_batches(batches)
        return pa.RecordBatch.from_arrays(
            [result.column(i) for i in range(result.num_columns)],
            schema=result.schema,
        )

    @classmethod
    def predicate_mask(cls, predicate, batch):
        """Evaluate supported subtrees in Arrow and combine them with per-value tests."""
        if predicate_supports_arrow_filter(predicate):
            # Preserve Arrow comparisons for scalar conditions combined with array membership.
            expr = predicate.to_arrow(batch.schema)
            if expr is not None:
                dataset = ds.InMemoryDataset(pa.Table.from_batches([batch]))
                return dataset.to_table(columns={'match': expr}).column(0).combine_chunks()
        if predicate.method in ('and', 'or'):
            combine = pc.and_kleene if predicate.method == 'and' else pc.or_kleene
            return reduce(combine, (cls.predicate_mask(child, batch) for child in predicate.literals))
        tester = Predicate.testers[predicate.method]
        column = batch.column(predicate.field)
        if (predicate.method in ARRAY_METHODS
                and isinstance(column, (pa.ListArray, pa.LargeListArray, pa.FixedSizeListArray))):
            if pa.types.is_timestamp(column.type.value_type):
                # Keep timestamp scalars in Arrow, including ticks outside Python's datetime range.
                return pa.array([
                    row.is_valid and tester.test_by_value((v for v in row.values if v.is_valid), predicate.literals)
                    for row in column], type=pa.bool_())
            if (pa.types.is_struct(column.type.value_type)
                    and isinstance(predicate.literals, ArrayLiterals)
                    and predicate.literals.child_name is not None):
                child_field = column.type.value_type.field(predicate.literals.child_name)
                if pa.types.is_timestamp(child_field.type):
                    return pa.array([
                        row.is_valid and tester.test_by_value(
                            (v for v in row.values if v.is_valid), predicate.literals)
                        for row in column], type=pa.bool_())
        return pa.array([tester.test_by_value(value.as_py(), predicate.literals)
                         for value in column], type=pa.bool_())

    def _coerce_comparison_types(self, view, batch):
        # Cast columns a mask retyped, for the filter only; the output is unchanged.
        columns = None
        for name, data_type in self._comparison_types.items():
            column = view.column(name)
            if (column.type != data_type and column.type != batch.column(name).type
                    and _needs_cast(column.type, data_type)):
                if columns is None:
                    columns, fields = list(view.columns), list(view.schema)
                index = view.schema.get_field_index(name)
                columns[index] = _try_cast(column, data_type)
                fields[index] = fields[index].with_type(columns[index].type)
        if columns is None:
            return view
        return pa.RecordBatch.from_arrays(columns, schema=pa.schema(fields, metadata=view.schema.metadata))

    def _filter_batch_by_row(self, batch: pa.RecordBatch, filter_batch=None) -> Optional[pa.RecordBatch]:
        filter_batch = batch if filter_batch is None else filter_batch
        # Predicate indices address logical fields. A record-reader adapter
        # may prepend _row_kind, which is metadata rather than an operand.
        columns = (self.field_names if self.field_names is not None else
                   [field.name for field in self.schema_fields] if self.schema_fields is not None else
                   [name for name in filter_batch.schema.names if name != "_row_kind"])
        table = _polars_arrow_table(filter_batch).select(columns)
        timestamp_fields = tuple((i, field.name, field.type) for i, field in enumerate(table.schema)
                                 if field.name in self._predicate_fields and pa.types.is_timestamp(field.type))
        if timestamp_fields not in self._timestamp_filters:
            self._timestamp_filters[timestamp_fields] = _prepare_timestamp_predicate(self.predicate, timestamp_fields)
        predicate, timestamp_indices = self._timestamp_filters[timestamp_fields]
        # Polars row iteration truncates timestamps to Python microseconds. Compare
        # the stored integer ticks with literals expressed in the same column units.
        for index in timestamp_indices:
            field = table.schema.field(index)
            table = table.set_column(index, field.with_type(pa.int64()), table.column(index).cast(pa.int64()))
        import polars

        df = polars.from_arrow(table)
        iterator = InternalRowWrapperIterator(
            self._iter_df_rows(df),
            df.width,
            self.file_io,
            self.blob_field_indices,
            self.vector_field_indices,
            self.descriptor_field_indices,
            self.blob_view_lookup,
        )
        selected = []
        pos = 0
        for row in iter(iterator.next, None):
            if predicate.test(row):
                selected.append(pos)
            pos += 1
        if not selected:
            return None
        return batch.take(pa.array(selected, type=pa.int64()))

    def return_batch_pos(self) -> int:
        pos = getattr(self.reader, 'return_batch_pos', lambda: 0)()
        return pos if pos is not None else 0

    def close(self) -> None:
        self.reader.close()
