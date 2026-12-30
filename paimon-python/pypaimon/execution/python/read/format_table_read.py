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

import base64
import re
from decimal import Decimal
from typing import Any, Dict, Iterator, List, Optional

import pandas
import pyarrow
import pyarrow.compute as pc

from pypaimon.common.predicate import ARRAY_METHODS, ArrayLiterals, Predicate
from pypaimon.common.where_parser import _cast_date, _cast_time
from pypaimon.execution.python.read.reader.filter_record_batch_reader import (
    FilterRecordBatchReader, _prepare_timestamp_predicate,
)
from pypaimon.execution.python.read.push_down import predicate_supports_arrow_filter
from pypaimon.common.predicate_utils import predicate_field_names, rewrite_predicate_indices
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, PyarrowFieldParser
from pypaimon.execution.python.table.format.format_data_split import FormatDataSplit
from pypaimon.execution.python.table.format.format_read_builder import format_arrow_field
from pypaimon.execution.python.table.format.format_table import FormatTable, Format
from pypaimon.utils.arrow_utils import cast_arrow


_QUOTED_INTEGER = re.compile(r'-?[0-9]+')
_TIMESTAMP_OFFSET = re.compile(r'[+-]\d{2}(?P<minutes>:?\d{2})?$')


def _text_format_schema_column(table: FormatTable) -> Optional[str]:
    """TEXT format: single data column name from schema (non-partition)."""
    if table.format() != Format.TEXT or not table.fields:
        return None
    data_names = [
        f.name for f in table.fields if f.name not in table.partition_keys
    ]
    return (
        data_names[0]
        if data_names
        else (table.field_names[0] if table.field_names else None)
    )


def _timestamp_literal(value: Any, field_type: pyarrow.DataType) -> Any:
    if not isinstance(value, str):
        return value
    try:
        return pandas.Timestamp(value)
    except pandas.errors.OutOfBoundsDatetime:
        # Older Pandas only supports nanosecond timestamps, even for millisecond partitions.
        if field_type.tz and value.endswith('Z'):
            return pyarrow.scalar(value).cast(field_type)
        raise


def _filter_literals(node: Predicate, field_type: pyarrow.DataType) -> List[Any]:
    # Arrow 6 cannot infer an IN list from Scalar objects. Preserve timestamp
    # scalars for exact comparisons outside Python's datetime range.
    values = (v.as_py() if isinstance(v, pyarrow.Scalar) and not isinstance(v, pyarrow.TimestampScalar) else v
              for v in node.literals)
    if pyarrow.types.is_float32(field_type):
        # Match the field precision for both scalar comparisons and IN.
        return [pyarrow.scalar(v, type=field_type).as_py() if isinstance(v, float) else v for v in values]
    if pyarrow.types.is_timestamp(field_type) and predicate_supports_arrow_filter(node):
        # Parse CLI strings only on the copy. Scan planning needs the original partition text.
        return [_timestamp_literal(v, field_type) for v in values]
    return list(values)


def _filter_table(table: FormatTable, tbl: pyarrow.Table, predicate: Predicate) -> pyarrow.Table:
    constant = predicate.constant_value()
    if constant is not None:
        return tbl if constant else tbl.slice(0, 0)

    names = predicate_field_names(predicate)
    fields = [f for f in table.fields if f.name in names]
    # Use private names in the filter view to avoid Arrow Dataset fields such as __filename.
    aliases = [str(i) for i in range(len(fields))]
    view = tbl.select([f.name for f in fields]).rename_columns(aliases)
    bound = rewrite_predicate_indices(predicate, fields)
    temporal_types = {}
    time_arrays = {}
    pending = [bound]
    while pending:
        node = pending.pop()
        if node.method in ('and', 'or'):
            pending.extend(node.literals)
            continue
        node.field = aliases[node.index]
        if not node.literals:
            continue

        field_type = view.schema.field(node.index).type
        if node.method in ARRAY_METHODS:
            if (isinstance(field_type, (pyarrow.ListType, pyarrow.LargeListType, pyarrow.FixedSizeListType))
                    and field_type.value_type == pyarrow.time64('ns')):
                time_arrays[node.index] = field_type
                ticks = pyarrow.array(node.literals, type=field_type.value_type).cast(pyarrow.int64())
                node.literals = ArrayLiterals(node.field, ArrayType(True, AtomicType('BIGINT')), ticks.to_pylist())
            continue
        if pyarrow.types.is_time(field_type) and predicate_supports_arrow_filter(node):
            unit, storage = pyarrow.time64('ns'), pyarrow.int64()
        elif pyarrow.types.is_date(field_type) and predicate_supports_arrow_filter(node):
            unit, storage = pyarrow.date32(), pyarrow.int32()
        else:
            node.literals = _filter_literals(node, field_type)
            continue

        # Python time loses nanoseconds and date cannot represent year zero.
        # Compare in nanoseconds or epoch days, including mixed-unit IN lists.
        temporal_types[node.index] = unit, storage
        values = (v.cast(unit) if isinstance(v, pyarrow.Scalar) else pyarrow.scalar(v, type=unit)
                  for v in node.literals)
        node.literals = [v.cast(storage).as_py() for v in values]

    # Only the filter view needs integer nanoseconds. Keep the original array layout and nulls.
    for i, field_type in time_arrays.items():
        if pyarrow.types.is_large_list(field_type):
            storage = pyarrow.large_list(pyarrow.int64())
        elif pyarrow.types.is_fixed_size_list(field_type):
            storage = pyarrow.list_(pyarrow.int64(), field_type.list_size)
        else:
            storage = pyarrow.list_(pyarrow.int64())
        chunks = [chunk.view(storage) for chunk in view.column(i).chunks]
        view = view.set_column(i, aliases[i], pyarrow.chunked_array(chunks, type=storage))

    for i, (unit, storage) in temporal_types.items():
        view = view.set_column(i, aliases[i], view.column(i).cast(unit).cast(storage))

    timestamps = [(i, f.name, f.type) for i, f in enumerate(view.schema) if pyarrow.types.is_timestamp(f.type)]
    if timestamps:
        bound, indices = _prepare_timestamp_predicate(bound, timestamps)
        for i in indices:
            view = view.set_column(i, aliases[i], view.column(i).cast(pyarrow.int64()))

    masks = [FilterRecordBatchReader.predicate_mask(bound, batch) for batch in view.to_batches()]
    return tbl.filter(pyarrow.chunked_array(masks))


def _read_field(field: DataField) -> pyarrow.Field:
    return format_arrow_field(PyarrowFieldParser.from_paimon_field(field), field.type)


def _csv_timestamp(column: pyarrow.ChunkedArray, data_type: pyarrow.TimestampType) -> pyarrow.ChunkedArray:
    # Java can omit the UTC suffix, while Arrow 6 drops the timezone when inferring Z.
    try:
        values = pc.utf8_rtrim(column, characters='Z')
        return values.cast(pyarrow.timestamp(data_type.unit)).cast(data_type)
    except pyarrow.ArrowInvalid:
        # Numeric offsets are not supported by Arrow 6.
        values = [_timestamp_literal(v, data_type) for v in column.to_pylist()]
        return pyarrow.chunked_array([values], type=data_type)


def _json_value(value: Any, data_type: pyarrow.DataType) -> Any:
    """Convert JSON values that Arrow cannot directly build with the declared type."""
    if value is None:
        return None
    if pyarrow.types.is_floating(data_type):
        return float(value)
    if isinstance(value, Decimal) and pyarrow.types.is_integer(data_type):
        # A safe cast rejects fractional JSON numbers instead of truncating them.
        return pyarrow.array([value]).cast(data_type)[0].as_py()
    if isinstance(value, str):
        return _json_string(value, data_type)
    if pyarrow.types.is_list(data_type) or pyarrow.types.is_fixed_size_list(data_type):
        return [_json_value(item, data_type.value_type) for item in value]
    if pyarrow.types.is_struct(data_type):
        return {f.name: _json_value(value.get(f.name), f.type) for f in data_type}
    if pyarrow.types.is_map(data_type):
        items = value.items() if isinstance(value, dict) else value
        return [(_json_value(k, data_type.key_type), _json_value(v, data_type.item_type)) for k, v in items]
    return value


def _json_string(value: str, data_type: pyarrow.DataType) -> Any:
    # Older Java JSON writers quote booleans and integers, even in nested values.
    if pyarrow.types.is_boolean(data_type) and value in ('true', 'false'):
        return value == 'true'
    if pyarrow.types.is_integer(data_type) and _QUOTED_INTEGER.fullmatch(value):
        return int(value)
    if pyarrow.types.is_binary(data_type):
        if '=' not in value:
            value += '=' * (-len(value) % 4)
        return base64.b64decode(value, validate=True)
    if pyarrow.types.is_timestamp(data_type):
        if data_type.tz and not value.endswith('Z'):
            # Arrow 6 cannot parse numeric offsets. Java can also omit the UTC offset.
            offset = _TIMESTAMP_OFFSET.search(value)
            if offset and offset.group('minutes'):
                return pandas.Timestamp(value)
            value += 'Z'
        return pyarrow.scalar(value).cast(data_type).value
    if pyarrow.types.is_date(data_type):
        if value.strip().startswith('0000-'):
            return pyarrow.scalar(value.strip()).cast(data_type).cast(pyarrow.int32()).as_py()
        return _cast_date(value)
    if pyarrow.types.is_time(data_type):
        if data_type == pyarrow.time64('ns'):
            # Parse the first six digits as usual and retain the remaining nanoseconds.
            clock, _, fraction = value.strip().partition('.')
            if 6 < len(fraction) <= 9 and fraction.isdecimal():
                micros = _cast_time(clock + '.' + fraction[:6])
                nanos = pyarrow.scalar(micros, type=data_type).cast(pyarrow.int64()).as_py()
                return nanos + int(fraction[6:].ljust(3, '0'))
        return _cast_time(value)
    if pyarrow.types.is_decimal(data_type):
        return Decimal(value)
    return value


def _json_table(records: List[dict], fields: List[DataField], partition_keys: List[str]) -> pyarrow.Table:
    # A nullable key may first appear after the first record.
    # Use the declared types even for nested fields and files missing the entire column.
    columns = {}
    for field in fields:
        name = field.name
        data_type = _read_field(field).type
        if name in partition_keys and not any(name in record for record in records):
            continue
        values = (record.get(name) for record in records)
        if pyarrow.types.is_timestamp(data_type) and not data_type.tz:
            columns[name] = pyarrow.array(values).cast(data_type)
        else:
            columns[name] = pyarrow.array([_json_value(v, data_type) for v in values], type=data_type)
    if columns:
        return pyarrow.table(columns)
    # A partition-only projection still has one row per JSON record.
    return pyarrow.table({'_': pyarrow.nulls(len(records))}).select([])


def _align_file_columns(tbl: pyarrow.Table, fields: List[DataField]) -> pyarrow.Table:
    # Older files can predate a nullable column or use an inferred Arrow
    # width. Read each split with the declared types, including in workers.
    for field in fields:
        index = tbl.schema.get_field_index(field.name)
        pa_field = _read_field(field)
        if index < 0 and field.type.nullable:
            tbl = tbl.append_column(pa_field, pyarrow.nulls(tbl.num_rows, pa_field.type))
        elif index >= 0 and tbl.schema.field(index) != pa_field:
            column = cast_arrow(tbl.column(index), pa_field.type)
            tbl = tbl.set_column(index, pa_field, column)
    return tbl


def _read_file_to_arrow(
    table: FormatTable,
    split: FormatDataSplit,
    fmt: Format,
    partition_spec: Optional[Dict[str, str]],
    read_fields: Optional[List[str]],
    partition_key_types: Optional[Dict[str, pyarrow.DataType]] = None,
    text_column_name: Optional[str] = None,
    text_line_delimiter: str = "\n",
    predicate: Optional[Predicate] = None,
) -> pyarrow.Table:
    path = split.data_path()
    csv_read_options = None
    if fmt == Format.CSV:
        import pyarrow.csv as csv
        csv_read_options = csv.ReadOptions(block_size=1 << 20)
    try:
        with table.file_io.new_input_stream(path) as stream:
            chunks = []
            while True:
                chunk = stream.read()
                if not chunk:
                    break
                chunks.append(
                    chunk if isinstance(chunk, bytes) else bytes(chunk)
                )
            data = b"".join(chunks)
    except Exception as e:
        raise RuntimeError(f"Failed to read {path}") from e

    if not data and fmt != Format.PARQUET:
        # Java's ORC reader reads a zero-byte file as empty, as Hive writes them.
        return pyarrow.table({})

    fields = table.fields
    if read_fields:
        required = set(read_fields)
        if predicate is not None:
            required.update(predicate_field_names(predicate))
        fields = [f for f in fields if f.name in required]
        if partition_spec:
            partition_spec = {k: v for k, v in partition_spec.items() if k in required}

    if fmt == Format.PARQUET:
        import io
        import pyarrow.parquet as pq
        data = (
            bytes(data) if not isinstance(data, bytes) else data
        )
        try:
            tbl = pq.read_table(io.BytesIO(data))
        except (pyarrow.ArrowException, OSError) as e:
            raise RuntimeError(f"Failed to read {path}") from e
    elif fmt == Format.CSV:
        import pyarrow.csv as csv
        # Inference would irreversibly drop leading zeros from string identifiers.
        schema = [_read_field(f) for f in fields]
        column_types = {}
        for f in schema:
            if pyarrow.types.is_timestamp(f.type) and f.type.tz:
                column_types[f.name] = pyarrow.string()
            elif (pyarrow.types.is_string(f.type) or pyarrow.types.is_binary(f.type)
                  or pyarrow.types.is_decimal(f.type) or pyarrow.types.is_floating(f.type)
                  or pyarrow.types.is_date(f.type) or pyarrow.types.is_time(f.type)):
                column_types[f.name] = f.type
        options = csv.ConvertOptions(column_types=column_types, strings_can_be_null=True)
        try:
            tbl = csv.read_csv(pyarrow.BufferReader(data), read_options=csv_read_options, convert_options=options)
            # NaN is a value for floating-point columns but can mark nulls in other columns.
            floats = [f.name for f in schema if pyarrow.types.is_floating(f.type)
                      and f.name in tbl.column_names and tbl.column(f.name).null_count]
            if floats and (b'NaN' in data or b'nan' in data):
                float_options = csv.ConvertOptions(
                    column_types=column_types, include_columns=floats,
                    null_values=[v for v in options.null_values if v.lower() not in ('nan', '-nan')])
                numbers = csv.read_csv(pyarrow.BufferReader(data), read_options=csv_read_options,
                                       convert_options=float_options)
                for name in floats:
                    tbl = tbl.set_column(tbl.schema.get_field_index(name), name, numbers.column(name))

            # Arrow shares null markers across columns. Reparse only ambiguous strings
            # so identifiers like NA and NULL keep their spelling without changing numeric nulls.
            strings = [f.name for f in schema if (pyarrow.types.is_string(f.type) or pyarrow.types.is_binary(f.type))
                       and f.name in tbl.column_names and tbl.column(f.name).null_count]
            if strings and (b'""' in data or any(marker and marker.encode() in data for marker in options.null_values)):
                options.include_columns = strings
                options.null_values = ['']
                # The writer quotes empty strings and leaves null fields unquoted.
                options.quoted_strings_can_be_null = False
                text = csv.read_csv(pyarrow.BufferReader(data), read_options=csv_read_options, convert_options=options)
                for name in strings:
                    tbl = tbl.set_column(tbl.schema.get_field_index(name), name, text.column(name))

            for f in schema:
                index = tbl.schema.get_field_index(f.name)
                if index < 0:
                    continue
                if pyarrow.types.is_binary(f.type):
                    values = tbl.column(index).to_pylist()
                    decoded = [base64.b64decode(v, validate=True) if v is not None else None for v in values]
                    tbl = tbl.set_column(index, f.name, pyarrow.array(decoded, type=f.type))
                elif pyarrow.types.is_timestamp(f.type) and f.type.tz:
                    tbl = tbl.set_column(index, f.name, _csv_timestamp(tbl.column(index), f.type))
        except (pyarrow.ArrowException, OSError) as e:
            raise RuntimeError(f"Failed to read {path}") from e
    elif fmt == Format.JSON:
        import json
        text = data.decode("utf-8") if isinstance(data, bytes) else data
        records = []
        for line in text.strip().split("\n"):
            line = line.strip()
            if line:
                # Keep decimal digits intact until the declared field type is known.
                records.append(json.loads(line, parse_float=Decimal))
        if not records:
            return pyarrow.table({})
        tbl = _json_table(records, fields, table.partition_keys)
    elif fmt == Format.ORC:
        import io
        import pyarrow.orc as orc
        data = bytes(data) if not isinstance(data, bytes) else data
        try:
            tbl = orc.read_table(io.BytesIO(data))
        except (pyarrow.ArrowException, OSError) as e:
            raise RuntimeError(f"Failed to read {path}") from e
    elif fmt == Format.TEXT:
        text = data.decode("utf-8") if isinstance(data, bytes) else data
        lines = (
            text.rstrip(text_line_delimiter).split(text_line_delimiter)
            if text
            else []
        )
        if not lines:
            return pyarrow.table({})
        # TEXT stores only the payload. A projection cannot turn it into a
        # partition column, even for legacy files with an incomplete path.
        tbl = pyarrow.table({text_column_name or "value": lines})
    else:
        raise ValueError(f"Format {fmt} read not implemented in Python")

    if partition_spec:
        for k, v in partition_spec.items():
            if k in tbl.column_names:
                continue
            pa_type = (
                partition_key_types.get(k, pyarrow.string())
                if partition_key_types
                else pyarrow.string()
            )
            if (pyarrow.types.is_timestamp(pa_type) and pa_type.tz and v
                    and ('T' in v or ' ' in v) and _TIMESTAMP_OFFSET.search(v)):
                # Arrow 6 rejects numeric offsets. Use UTC ticks, without reformatting
                # milliseconds as six fractional digits or parsing Z values with Pandas.
                arr = pyarrow.array([pandas.Timestamp(v).asm8] * tbl.num_rows)
            else:
                arr = pyarrow.array([v] * tbl.num_rows, type=pyarrow.string())
            if pa_type != pyarrow.string():
                arr = arr.cast(pa_type)
            tbl = tbl.append_column(k, arr)

    tbl = _align_file_columns(tbl, fields)

    # Filters can reference partition columns and columns omitted from the projection.
    if predicate is not None and tbl.num_rows:
        tbl = _filter_table(table, tbl, predicate)

    if read_fields and tbl.num_columns > 0:
        columns = set(tbl.column_names)
        existing = [c for c in read_fields if c in columns]
        if existing:
            tbl = tbl.select(existing)
    elif tbl.column_names != table.field_names and set(tbl.column_names) == set(table.field_names):
        # Keep files with and without omitted fields in the same column order.
        tbl = tbl.select(table.field_names)
    return tbl


def _partition_key_types(
    table: FormatTable,
) -> Optional[Dict[str, pyarrow.DataType]]:
    """Build partition column name -> PyArrow type from table schema."""
    if not table.partition_keys:
        return None
    result = {}
    for f in table.fields:
        if f.name in table.partition_keys:
            pa_field = _read_field(f)
            result[f.name] = pa_field.type
    return result if result else None


def _split_predicate(reader, split, types):
    if not reader.partition_filter:
        return reader.predicate
    from pypaimon.common.predicate_builder import PredicateBuilder

    # Exact path selections need no conversion back from a directory string
    # (notably for binary and TIME keys). Check ambiguous or missing keys
    # against the file's columns before projecting them away.
    builder = PredicateBuilder(reader.table.fields)
    predicates = [reader.predicate] if reader.predicate is not None else []
    for name, value in reader.partition_filter.items():
        if not types or name not in types:
            raise ValueError(f"Unknown partition column: {name}")
        if value is None:
            predicates.append(builder.is_null(name))
            continue
        if split.partition and split.partition.get(name) == str(value):
            continue
        dtype = types[name]
        if isinstance(value, str) and not pyarrow.types.is_timestamp(dtype):
            value = _cast_time(value) if pyarrow.types.is_time(dtype) else pyarrow.scalar(value).cast(dtype).as_py()
        predicates.append(builder.equal(name, value))
    return builder.and_predicates(predicates)


def to_arrow(
    self,
    splits: List[FormatDataSplit],
) -> pyarrow.Table:
    read_fields = self.projection
    fmt = self.table.format()
    partition_key_types = _partition_key_types(self.table)
    text_col = (
        _text_format_schema_column(self.table)
        if fmt == Format.TEXT
        else None
    )
    text_delim = (
        self.table.options().get("text.line-delimiter", "\n")
        if fmt == Format.TEXT
        else "\n"
    )
    tables = []
    nrows = 0
    for split in splits:
        t = _read_file_to_arrow(
            self.table,
            split,
            fmt,
            split.partition,
            read_fields,
            partition_key_types,
            text_column_name=text_col,
            text_line_delimiter=text_delim,
            predicate=_split_predicate(self, split, partition_key_types),
        )
        if t.num_rows > 0:
            tables.append(t)
            nrows += t.num_rows
            if self.limit is not None and nrows >= self.limit:
                if nrows > self.limit:
                    excess = nrows - self.limit
                    last = tables[-1]
                    tables[-1] = last.slice(0, last.num_rows - excess)
                break
    if not tables:
        fields = self.table.fields
        if read_fields:
            by_name = {f.name: f for f in fields}
            fields = [by_name[name] for name in read_fields if name in by_name]
        schema = pyarrow.schema([_read_field(f) for f in fields])
        return pyarrow.Table.from_pydict(
            {n: [] for n in schema.names},
            schema=schema,
        )
    out = pyarrow.concat_tables(tables)
    if self.limit is not None and out.num_rows > self.limit:
        out = out.slice(0, self.limit)
    return out


def to_iterator(
    self,
    splits: List[FormatDataSplit],
) -> Iterator[Any]:
    partition_key_types = _partition_key_types(self.table)
    fmt = self.table.format()
    text_col = (
        _text_format_schema_column(self.table)
        if fmt == Format.TEXT
        else None
    )
    text_delim = (
        self.table.options().get("text.line-delimiter", "\n")
        if fmt == Format.TEXT
        else "\n"
    )
    n_yielded = 0
    for split in splits:
        if self.limit is not None and n_yielded >= self.limit:
            break
        t = _read_file_to_arrow(
            self.table,
            split,
            fmt,
            split.partition,
            self.projection,
            partition_key_types,
            text_column_name=text_col,
            text_line_delimiter=text_delim,
            predicate=_split_predicate(self, split, partition_key_types),
        )
        for batch in t.to_batches():
            for i in range(batch.num_rows):
                if self.limit is not None and n_yielded >= self.limit:
                    return
                yield batch.slice(i, 1)
                n_yielded += 1
