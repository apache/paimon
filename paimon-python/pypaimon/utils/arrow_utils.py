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

import pyarrow as pa


def zero_column_batch(num_rows: int, metadata=None) -> pa.RecordBatch:
    """Build a zero-column batch without losing its logical row count."""
    empty_struct = pa.Array.from_buffers(
        pa.struct([]), num_rows, [None], children=[])
    return pa.RecordBatch.from_struct_array(empty_struct).replace_schema_metadata(metadata)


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


_FIX_MAP_CAST = int(pa.__version__.split('.')[0]) in (24, 25)


def _has_map_bitmap(array):
    if pa.types.is_map(array.type):
        return (array.values.buffers()[0] is not None or array.keys.buffers()[0] is not None
                or _has_map_bitmap(array.keys) or _has_map_bitmap(array.items))
    if pa.types.is_struct(array.type):
        return any(_has_map_bitmap(array.field(i)) for i in range(array.type.num_fields))
    if (pa.types.is_list(array.type) or pa.types.is_large_list(array.type)
            or pa.types.is_fixed_size_list(array.type)):
        return _has_map_bitmap(array.values)
    return False


def _prepare_array(array):
    # Arrow 24/25 can abort after take(). Concatenation drops redundant
    # all-valid bitmaps on MAP entries and keys without changing the values.
    if not _FIX_MAP_CAST:
        return array
    if isinstance(array, pa.ChunkedArray):
        chunks = array.chunks
        prepared = [_prepare_array(chunk) for chunk in chunks]
        if any(a is not b for a, b in zip(chunks, prepared)):
            return pa.chunked_array(prepared, type=array.type)
        return array
    return pa.concat_arrays([array]) if _has_map_bitmap(array) else array


def _prepare_batch(data, schema):
    if not _FIX_MAP_CAST:
        return data
    for i, (field, target) in enumerate(zip(data.schema, schema)):
        if field.type.num_fields and field.type != target.type:
            source = data.column(i)
            prepared = _prepare_array(source)
            if prepared is not source:
                data = data.set_column(i, field, prepared)
    return data


def cast_arrow(data, target):
    """Safely cast writer inputs while preserving chunk boundaries."""
    if isinstance(data, (pa.Table, pa.RecordBatch)):
        return _prepare_batch(data, target).cast(target, safe=True)
    if isinstance(data, pa.ChunkedArray):
        return pa.chunked_array([cast_arrow(chunk, target) for chunk in data.chunks], type=target)
    return _prepare_array(data).cast(target, safe=True)
