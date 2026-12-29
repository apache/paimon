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

import struct

import pyarrow as pa
import pyarrow.compute as pc


def reader_from_generator(schema, batches):
    """Own a Python generator so that closing a multimodal reader releases its input."""
    if not hasattr(pa.RecordBatchReader, 'from_stream'):
        # Older PyArrow releases on Python 3.6 and 3.7 cannot import C streams.
        from pypaimon.execution.python.read.arrow_batch_reader import _ClosableArrowBatchReader
        return _ClosableArrowBatchReader.from_batches(schema, batches)
    # from_batches alone retains the generator after close(). Importing its
    # C stream makes close() release the generator even if the reader is kept.
    return pa.RecordBatchReader.from_stream(pa.RecordBatchReader.from_batches(schema, batches))


def as_array(column):
    """Return one Arrow array, reusing the buffer when the column is already contiguous."""
    if isinstance(column, pa.ChunkedArray):
        return column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
    return column


def zero_column_batch(num_rows: int, metadata=None) -> pa.RecordBatch:
    """Build a zero-column batch without losing its logical row count."""
    empty_struct = pa.Array.from_buffers(
        pa.struct([]), num_rows, [None], children=[])
    return pa.RecordBatch.from_struct_array(empty_struct).replace_schema_metadata(metadata)


_MAX_ARROW_OFFSET = (1 << 31) - 1


def _offset_bounds(array, width=4):
    offsets = array.buffers()[1]
    if offsets is None:
        return 0, 0
    value_format = "=i" if width == 4 else "=q"
    start = struct.unpack_from(
        value_format, offsets, array.offset * width)[0]
    end = struct.unpack_from(
        value_format, offsets, (array.offset + len(array)) * width)[0]
    return start, end


def _collect_offset_usage(array, path, usage):
    data_type = array.type
    if pa.types.is_string(data_type) or pa.types.is_binary(data_type):
        start, end = _offset_bounds(array)
        usage[path] = end - start
        return

    if pa.types.is_list(data_type) or pa.types.is_map(data_type):
        start, end = _offset_bounds(array)
        usage[path] = end - start
        if pa.types.is_map(data_type):
            _collect_offset_usage(
                array.keys.slice(start, end - start), path + ("key",), usage)
            _collect_offset_usage(
                array.items.slice(start, end - start), path + ("item",), usage)
        else:
            _collect_offset_usage(
                array.values.slice(start, end - start), path + ("item",), usage)
        return

    if pa.types.is_large_list(data_type):
        start, end = _offset_bounds(array, 8)
        _collect_offset_usage(
            array.values.slice(start, end - start), path + ("item",), usage)
        return

    if pa.types.is_fixed_size_list(data_type):
        size = data_type.list_size
        start = array.offset * size
        _collect_offset_usage(
            array.values.slice(start, len(array) * size), path + ("item",), usage)
        return

    if pa.types.is_struct(data_type):
        for index in range(data_type.num_fields):
            _collect_offset_usage(
                array.field(index), path + ("field", index), usage)


def _batch_offset_usage(batch):
    usage = {}
    for index in range(batch.num_columns):
        _collect_offset_usage(batch.column(index), (index,), usage)
    return usage


# Internal provenance: Arrow represents BlobData and BlobRef as the same bytes
# type. Payloads may themselves parse as references, so inspecting their bytes
# cannot distinguish them. Remove this marker before exposing output batches.
_ROW_BLOB_DATA = b'paimon.row-sidecar.blob-data'


def is_blob_data(field):
    return _ROW_BLOB_DATA in (field.metadata or {})


def as_blob_data(field):
    metadata = dict(field.metadata or {})
    metadata[_ROW_BLOB_DATA] = b'true'
    return field.with_metadata(metadata)


def clear_blob_data(batch):
    if not any(is_blob_data(field) for field in batch.schema):
        return batch
    fields = []
    for field in batch.schema:
        metadata = dict(field.metadata or {})
        metadata.pop(_ROW_BLOB_DATA, None)
        fields.append(field.with_metadata(metadata or None))
    return pa.RecordBatch.from_arrays(
        batch.columns, schema=pa.schema(fields, metadata=batch.schema.metadata))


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
