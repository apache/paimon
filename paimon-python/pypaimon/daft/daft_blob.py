################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Utilities for deserializing Paimon BlobDescriptor bytes into FileReference arrays."""

from __future__ import annotations

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.daft.daft_compat import file_range_position_field, file_range_size_field
from pypaimon.multimodal.blob_read import blob_codec, map_entries


FILE_PHYSICAL_TYPE = pa.struct(
    [
        pa.field("url", pa.large_utf8()),
        pa.field("io_config", pa.large_binary()),
        pa.field(file_range_position_field(), pa.int64()),
        pa.field(file_range_size_field(), pa.int64()),
    ]
)


def _files(column, config, file_io, *, nested):
    locations = blob_codec(file_io).deserialize_blob_descriptors(column)
    files, offsets, lengths = locations.flatten()
    configs = pc.if_else(locations.is_valid(), pa.scalar(config, pa.large_binary()), None)
    # Daft's top-level File uses a null URL. A null nested element must stay null itself.
    return pa.StructArray.from_arrays(
        [files.cast(pa.large_string()), configs, offsets, lengths],
        fields=list(FILE_PHYSICAL_TYPE), mask=locations.is_null() if nested else None,
    )


def blob_column_to_file_array(column: pa.Array, io_config_bytes: bytes | None = None, *, file_io=None) -> pa.Array:
    """Convert serialized descriptors to Daft File structs with optional per-file credentials."""
    return _files(column, io_config_bytes, file_io, nested=False)


def _offsets(rows, values):
    # Null starts encode null rows on all supported Arrow versions. Use visible
    # lengths so slices and children hidden by a null parent match flatten().
    sizes = pc.list_value_length(rows)
    starts = pc.subtract(pc.cumulative_sum(sizes, skip_nulls=True), sizes)
    return pa.concat_arrays([starts, pa.array([len(values)], type=sizes.type)])


def blob_array_column_to_file_array(
    column: pa.Array,
    io_config_bytes: bytes | None = None,
    *,
    file_io=None,
) -> pa.Array:
    """Convert a list of serialized BlobDescriptors to a list of File structs."""
    if not (pa.types.is_list(column.type) or pa.types.is_large_list(column.type)):
        raise TypeError(f"Expected a list column, but got {column.type}.")
    large = pa.types.is_large_list(column.type)
    field = column.type.value_field.with_type(FILE_PHYSICAL_TYPE)
    values = _files(column.flatten(), io_config_bytes, file_io, nested=True)
    return type(column).from_arrays(
        _offsets(column, values), values, type=pa.large_list(field) if large else pa.list_(field),
    )


def blob_map_column_to_file_array(
    column: pa.Array,
    io_config_bytes: bytes | None = None,
    *,
    file_io=None,
) -> pa.Array:
    """Convert a map of serialized BlobDescriptors to a map of File structs."""
    if not pa.types.is_map(column.type):
        raise TypeError(f"Expected a map column, but got {column.type}.")
    rows = map_entries(column)
    entries = rows.flatten()
    field = column.type.item_field.with_type(FILE_PHYSICAL_TYPE)
    return pa.MapArray.from_arrays(
        _offsets(rows, entries), entries.field(0), _files(entries.field(1), io_config_bytes, file_io, nested=True),
        type=pa.map_(column.type.key_field, field, keys_sorted=column.type.keys_sorted),
    )
