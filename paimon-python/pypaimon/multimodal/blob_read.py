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
from pypaimon.utils.arrow_utils import as_array


def blob_codec(source):
    """Use the table's codec. Standalone Python readers can also supply just read_ranges_coalesced."""
    if isinstance(source, FileIO):
        return source._blob_codec()
    from pypaimon.execution.python.read import blob_batch
    return blob_batch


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
    columns, map_keys = {}, {}
    for name in blob_cols:
        column = as_array(data[name])
        if isinstance(column, pa.ExtensionArray):
            if name in map_blob_cols and isinstance(column.storage, pa.MapArray):
                column = column.storage
            else:
                column = column.to_pylist()
        if name in map_blob_cols:
            if not isinstance(column, pa.MapArray):
                map_keys[name], column = _map_values(column)
        elif name in array_blob_cols:
            if not isinstance(column, pa.Array) or pa.types.is_null(column.type):
                column = pa.array(column, type=pa.list_(pa.large_binary()))
        else:
            column = binary_array(column)
        columns[name] = column
    bodies = read_payloads(source, columns, parallelism, descriptor_cols)
    for name, keys in map_keys.items():
        bodies[name] = [None if row is None else list(zip(row_keys, row))
                        for row_keys, row in zip(keys, bodies[name])]
    return bodies


def _map_values(column):
    # Ray may supply dicts or pairs. Only encode the values: inferring an
    # Arrow type for the keys can truncate nanosecond timestamps.
    if isinstance(column, pa.Array):
        column = column.to_pylist()
    keys, values = [], []
    for row in column:
        if row is None:
            keys.append(None)
            values.append(None)
            continue
        pairs = row.items() if isinstance(row, dict) else row
        row_keys, row_values = [], []
        for key, value in pairs:
            row_keys.append(key)
            row_values.append(value)
        keys.append(row_keys)
        values.append(row_values)
    return keys, pa.array(values, type=pa.list_(pa.large_binary()))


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


def read_payloads(source, columns, parallelism, descriptor_cols=()):
    """Read all leaf arrays together, then restore the column boundaries."""
    arrays = list(columns.values())
    known = [i for i, name in enumerate(columns) if name in descriptor_cols]
    kwargs = {"descriptor_columns": known} if known else {}
    values = (source._read_blob_batch(arrays, parallelism, **kwargs) if isinstance(source, FileIO)
              else blob_codec(source).read_batch(source, arrays, parallelism, **kwargs))
    bodies, start = {}, 0
    for name, column in columns.items():
        bodies[name] = values[start:start + len(column)]
        start += len(column)
    return bodies
