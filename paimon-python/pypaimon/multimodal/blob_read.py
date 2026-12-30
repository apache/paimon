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
    columns = {}
    for name in blob_cols:
        column = as_array(data[name])
        if isinstance(column, pa.ExtensionArray):
            column = column.to_pylist()
        if name in map_blob_cols:
            if not isinstance(column, pa.MapArray):
                column = _map_array(column)
        elif name in array_blob_cols:
            if not isinstance(column, pa.Array) or pa.types.is_null(column.type):
                column = pa.array(column, type=pa.list_(pa.large_binary()))
        else:
            column = binary_array(column)
        columns[name] = column
    return read_payloads(source, columns, parallelism, descriptor_cols)


def _map_array(column):
    # Ray row transforms may replace Arrow MAPs with dicts or lists of pairs.
    if isinstance(column, pa.Array):
        column = column.to_pylist()
    rows = [None if row is None else [(key, value) for key, value in (
        row.items() if isinstance(row, dict) else row)] for row in column]
    keys = pa.array([key for row in rows if row for key, _ in row])
    return pa.array(rows, type=pa.map_(keys.type if len(keys) else pa.string(), pa.large_binary()))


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
