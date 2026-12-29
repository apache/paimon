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

"""Shared helpers for materialising multimodal BLOB descriptor columns."""


import struct

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.common.file_io import FileIO


def blob_codec(source):
    """Use the table's codec. Standalone Python readers can also supply just read_ranges_coalesced."""
    return source._blob_codec() if isinstance(source, FileIO) else FileIO._blob_codec()


def as_array(column):
    if isinstance(column, pa.ChunkedArray):
        return column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
    return column


def map_entries(column):
    # View the same buffers as a list so flatten skips hidden children of null and sliced rows.
    return column.view(pa.list_(column.values.type))


def contains_header(column, descriptor):
    header = struct.pack("<BQ", descriptor.CURRENT_VERSION, descriptor.MAGIC)
    return pc.any(pc.starts_with(column, pattern=header)).as_py()


def open_blob(table, descriptor):
    """Open a bounded stream using the storage of the selected table."""
    return table.file_io._open_blob(descriptor, table.table_path)


def fetch_blob_bodies(
        source, data, blob_cols, parallelism, map_blob_cols=(), array_blob_cols=(), *, descriptor_cols=()):
    """Fetch all BLOB leaves in one read and restore ARRAY and MAP row boundaries."""
    columns, lengths, keys = {}, {}, {}
    for name in blob_cols:
        column = as_array(data[name])
        if isinstance(column, pa.ExtensionArray):
            column = column.to_pylist()
        if name in map_blob_cols:
            column, lengths[name], keys[name] = _map_values(column)
        elif name in array_blob_cols:
            if not isinstance(column, pa.Array) or pa.types.is_null(column.type):
                column = pa.array(column, type=pa.list_(pa.large_binary()))
            lengths[name] = pc.list_value_length(column).to_pylist()
            column = column.flatten()
        columns[name] = binary_array(column)
    codec = blob_codec(source)
    # A known descriptor field also supports legacy values without a magic header.
    locations = {name: codec.blob_locations(col, allow_blob_data=name not in descriptor_cols)
                 for name, col in columns.items()}
    bodies = read_payloads(source, columns, locations, parallelism)
    for name, sizes in lengths.items():
        values = bodies[name]
        if name in keys:
            values = list(zip(keys[name], values))
        offset = 0
        rows = []
        for size in sizes:
            rows.append(None if size is None else values[offset:offset + size])
            offset += size or 0
        bodies[name] = rows
    return bodies


def _map_values(column):
    if isinstance(column, pa.MapArray):
        rows = map_entries(column)
        entries = rows.flatten()
        return entries.field(1), pc.list_value_length(rows).to_pylist(), entries.field(0).to_pylist()

    # Python MAPs and Ray row transforms can supply dicts or lists of pairs.
    values, sizes, keys = [], [], []
    for cell in column.to_pylist() if isinstance(column, pa.Array) else column:
        sizes.append(None if cell is None else len(cell))
        if cell is not None:
            for key, value in cell.items() if isinstance(cell, dict) else cell:
                keys.append(key)
                values.append(value.encode() if isinstance(value, str) else value)
    return values, sizes, keys


def binary_array(column):
    if not isinstance(column, pa.Array):
        return pa.array(column, type=pa.large_binary())
    if pa.types.is_dictionary(column.type):
        column = column.dictionary_decode()
    if pa.types.is_null(column.type) or pa.types.is_fixed_size_binary(column.type):
        return column.cast(pa.large_binary())
    if hasattr(pa.types, "is_binary_view") and pa.types.is_binary_view(column.type):
        try:
            return column.cast(pa.large_binary())
        except pa.ArrowNotImplementedError:
            # PyArrow 16 can produce binary views but cannot cast them to binary.
            return pa.array(column.to_pylist(), type=pa.large_binary())
    return column


def _inline_values(column):
    from pypaimon.table.row.blob import BlobViewStruct

    if contains_header(column, BlobViewStruct):
        raise ValueError(
            "read_blobs does not support unresolved blob-view columns; "
            "read such a column on its own, or enable blob-view resolution.")
    return column.to_pylist()


def read_payloads(source, columns, locations, parallelism):
    """Coalesce across columns without deserializing addresses in Python."""
    batches = list(locations.values())
    if not any(len(refs) > refs.null_count for refs in batches):
        return {name: _inline_values(column) for name, column in columns.items()}

    inline = {}
    for name, column in columns.items():
        refs = locations[name]
        if refs.null_count > column.null_count:
            positions = pc.indices_nonzero(pc.and_(refs.is_null(), column.is_valid()))
            inline[name] = zip(positions.to_pylist(), _inline_values(column.take(positions)))

    refs = batches[0] if len(batches) == 1 else pa.concat_arrays(batches)
    values = (source._read_blob_descriptors(refs, parallelism) if isinstance(source, FileIO)
              else FileIO._read_blob_descriptors(source, refs, parallelism))
    bodies, start = {}, 0
    for name, column in columns.items():
        bodies[name] = values[start:start + len(column)]
        for index, value in inline.get(name, ()):
            bodies[name][index] = value
        start += len(column)
    return bodies
