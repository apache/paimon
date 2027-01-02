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

from decimal import Decimal

import pyarrow as pa
import pyarrow.compute as pc


def zero_column_batch(num_rows: int, metadata=None) -> pa.RecordBatch:
    """Build a zero-column batch without losing its logical row count."""
    empty_struct = pa.Array.from_buffers(
        pa.struct([]), num_rows, [None], children=[])
    return pa.RecordBatch.from_struct_array(empty_struct).replace_schema_metadata(metadata)


def as_array(column):
    """Return one Arrow array, reusing the buffer when the column is already contiguous."""
    if isinstance(column, pa.ChunkedArray):
        return column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
    return column


_FIX_MAP_CAST = 20 <= int(pa.__version__.split('.')[0]) <= 25


def _contains_map(dtype):
    return pa.types.is_map(dtype) or any(
        _contains_map(dtype.field(i).type) for i in range(dtype.num_fields))


def _prepare_map(array):
    dtype = array.type
    # A key cast can abort when the input carries an all-valid bitmap.
    original_keys, original_items = array.keys, array.items
    keys = original_keys.dictionary_decode() if pa.types.is_dictionary(original_keys.type) else original_keys
    if keys.null_count:
        raise pa.ArrowInvalid("Map keys must not contain nulls")
    if keys.buffers()[0] is not None:
        keys = pa.concat_arrays([keys])
    keys = _prepare_array(keys)
    items = _prepare_array(original_items)
    if keys is original_keys and items is original_items and array.values.buffers()[0] is None:
        return array
    target = pa.map_(dtype.key_field.with_type(keys.type), dtype.item_field.with_type(items.type),
                     keys_sorted=dtype.keys_sorted)
    entries = pa.StructArray.from_arrays([keys, items], fields=[target.key_field, target.item_field])
    return pa.Array.from_buffers(target, len(array), array.buffers()[:2],
                                 children=[entries], offset=array.offset)


def _prepare_array(array):
    if not _FIX_MAP_CAST or not array.type.num_fields:
        return array
    if isinstance(array, pa.ChunkedArray):
        chunks = array.chunks
        prepared = [_prepare_array(chunk) for chunk in chunks]
        if any(a is not b for a, b in zip(chunks, prepared)):
            return pa.chunked_array(prepared)
        return array

    dtype = array.type
    if pa.types.is_map(dtype):
        return _prepare_map(array)

    if pa.types.is_list_view(dtype) or pa.types.is_large_list_view(dtype):
        if not _contains_map(dtype.value_type):
            return array
        # Views may overlap or reference child ranges out of order.
        sizes = pc.list_value_length(array).fill_null(0)
        offsets = pc.cumulative_sum_checked(pa.concat_arrays([pa.array([0], type=sizes.type), sizes]))
        values = _prepare_array(array.flatten())
        factory = pa.LargeListArray if pa.types.is_large_list_view(dtype) else pa.ListArray
        return factory.from_arrays(offsets, values, mask=array.is_null() if array.null_count else None)

    if pa.types.is_struct(dtype):
        fields = [array.field(i) for i in range(dtype.num_fields)]
        children = [_prepare_array(child) for child in fields]
        if all(a is b for a, b in zip(fields, children)):
            return array
        return pa.StructArray.from_arrays(children, fields=[
            field.with_type(child.type) for field, child in zip(dtype, children)],
            mask=array.is_null() if array.null_count else None)

    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
        values = array.values
        child = _prepare_array(values)
        if child is not values:
            field = dtype.value_field.with_type(child.type)
            if pa.types.is_large_list(dtype):
                target = pa.large_list(field)
            else:
                target = pa.list_(field, dtype.list_size if pa.types.is_fixed_size_list(dtype) else -1)
            return pa.Array.from_buffers(target, len(array), array.buffers()[:dtype.num_buffers],
                                         children=[child], offset=array.offset)
    return array


def _prepare_batch(data, schema):
    if not _FIX_MAP_CAST:
        return data
    for i, (field, target) in enumerate(zip(data.schema, schema)):
        if field.type.num_fields and field.type != target.type:
            source = data.column(i)
            prepared = _prepare_array(source)
            if prepared is not source:
                data = data.set_column(i, field.with_type(prepared.type), prepared)
    return data


def cast_arrow(data, target, safe: bool = True):
    """Cast Arrow data while preserving chunk boundaries."""
    if isinstance(data, (pa.Table, pa.RecordBatch)):
        return _prepare_batch(data, target).cast(target, safe=safe)
    if isinstance(data, pa.ChunkedArray):
        return pa.chunked_array([cast_arrow(chunk, target, safe=safe) for chunk in data.chunks], type=target)
    return _prepare_array(data).cast(target, safe=safe)


def json_value_for_arrow(value, data_type: pa.DataType, parse_string=None):
    """Convert JSON values that Arrow cannot directly build with the declared type."""
    if value is None:
        return None
    if pa.types.is_floating(data_type):
        return float(value)
    if isinstance(value, Decimal) and pa.types.is_integer(data_type):
        # A safe cast rejects fractional JSON numbers instead of truncating them.
        return pa.array([value]).cast(data_type)[0].as_py()
    if isinstance(value, str):
        return parse_string(value, data_type) if parse_string else value
    if pa.types.is_list(data_type) or pa.types.is_fixed_size_list(data_type):
        return [json_value_for_arrow(item, data_type.value_type, parse_string) for item in value]
    if pa.types.is_struct(data_type):
        return {f.name: json_value_for_arrow(value.get(f.name), f.type, parse_string) for f in data_type}
    if pa.types.is_map(data_type):
        items = value.items() if isinstance(value, dict) else value
        return [(json_value_for_arrow(k, data_type.key_type, parse_string),
                 json_value_for_arrow(v, data_type.item_type, parse_string)) for k, v in items]
    return value


def convert_rows_to_arrow_batch(row_tuples: list, schema: pa.Schema) -> pa.RecordBatch:
    if not schema:
        return zero_column_batch(len(row_tuples), schema.metadata)
    arrays = [pa.array([row[i] for row in row_tuples], type=field.type)
              for i, field in enumerate(schema)]
    return pa.RecordBatch.from_arrays(arrays, schema=schema)
