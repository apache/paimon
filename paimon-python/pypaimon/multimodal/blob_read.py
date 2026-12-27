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


def open_blob(table, descriptor):
    """Open a bounded stream using the storage of the selected table."""
    return table._open_blob(descriptor)


def fetch_blob_bodies(
        source, data, blob_cols, parallelism, map_blob_cols=(), array_blob_cols=()):
    """Fetch scalar, MAP and ARRAY BLOB payload bytes.

    ``data`` is a ``dict`` mapping each BLOB column name to row-aligned cells.
    A cell may be serialized ``BlobDescriptor`` bytes, inline payload bytes,
    ``None``, an ARRAY of such values, or a MAP represented by key-value pairs.
    Returned values preserve row and element order and are grouped per column.
    """
    from pypaimon.table.table import Table
    if isinstance(source, Table):
        return source._read_blob_columns(data, blob_cols, parallelism, map_blob_cols, array_blob_cols)

    # Standalone tasks can supply a FileIO without a table.
    from pypaimon.execution.python.read.blob_batch import read_blob_columns
    return read_blob_columns(source, data, blob_cols, parallelism, map_blob_cols, array_blob_cols)


def _map_entries(value):
    if isinstance(value, dict):
        return list(value.items())
    if isinstance(value, (list, tuple)) and all(
            isinstance(entry, (list, tuple)) and len(entry) == 2
            for entry in value):
        return value
    return None
