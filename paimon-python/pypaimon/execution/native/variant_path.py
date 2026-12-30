# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Chunk and scalar adapters for the native Arrow VARIANT operations."""

from collections.abc import Mapping

import pyarrow as pa


def _map_chunks(column, apply):
    if not isinstance(column, (pa.Array, pa.ChunkedArray)):
        raise TypeError("VARIANT input must be a PyArrow Array or ChunkedArray")
    if not pa.types.is_struct(column.type) or [f.name for f in column.type] != ["value", "metadata"]:
        raise TypeError("VARIANT input must contain value and metadata fields")
    for field in column.type:
        if not (pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type)):
            raise TypeError(f"VARIANT {field.name} field must be binary")
    if isinstance(column, pa.Array):
        return [apply(column, 0)]
    if not column.num_chunks:
        # Validate paths and types in Rust without manufacturing an output chunk.
        apply(pa.array([], type=column.type), 0)
        return []
    result, start = [], 0
    for chunk in column.iterchunks():
        result.append(apply(chunk, start))
        start += len(chunk)
    return result


def variant_get(column, path, data_type=None):
    from pypaimon_rust import data
    mapping = isinstance(path, Mapping)
    if mapping and data_type is not None:
        raise TypeError("VARIANT data_type must be omitted for path mappings")
    paths = dict(path) if mapping else {path: data_type}
    results = _map_chunks(column, lambda chunk, _: data.variant_get(chunk, paths))
    if isinstance(column, pa.ChunkedArray):
        result = {key: pa.chunked_array([item[key] for item in results], type=dtype)
                  for key, dtype in paths.items()}
    else:
        result = results[0]
    return result if mapping else result[path]


def variant_set(column, path, value=None):
    from pypaimon_rust import data
    return _edit(data.variant_set, column, path, value)


def variant_replace(column, path, replacement=None, strict=False):
    from pypaimon_rust import data
    if not isinstance(strict, bool):
        raise TypeError("VARIANT strict must be a boolean")
    return _edit(data.variant_replace, column, path, replacement, strict=strict)


def _edit(operation, column, path, value, **kwargs):
    if isinstance(path, Mapping):
        if value is not None:
            raise TypeError("VARIANT replacement must be omitted for path mappings")
        updates = path
    else:
        updates = {path: value}
    if not updates:
        return column
    scalars = {}
    for key, item in updates.items():
        if isinstance(item, pa.Scalar):
            scalars[key] = pa.array([item], type=item.type)
        elif not isinstance(item, (pa.Array, pa.ChunkedArray)):
            raise TypeError("VARIANT replacement must be an Arrow Scalar or Array")
        elif len(item) != len(column):
            raise ValueError("VARIANT replacement length must match the input column")

    def apply(chunk, start):
        values = {}
        for key, array in updates.items():
            if key in scalars:
                values[key] = scalars[key]
            else:
                part = array.slice(start, len(chunk))
                values[key] = part.combine_chunks() if isinstance(part, pa.ChunkedArray) else part
        return operation(chunk, values, **kwargs)

    output = _map_chunks(column, apply)
    return pa.chunked_array(output, type=column.type) if isinstance(column, pa.ChunkedArray) else output[0]


def variant_to_pylist(column, fields):
    from pypaimon_rust import data
    if isinstance(fields, (str, bytes)):
        raise TypeError("VARIANT fields must be a sequence of field names")
    names = list(dict.fromkeys(fields))
    if not all(isinstance(name, str) for name in names):
        raise TypeError("VARIANT field names must be strings")
    chunks = _map_chunks(column, lambda chunk, _: data.variant_to_pylist(chunk, names))
    return chunks[0] if len(chunks) == 1 else [row for chunk in chunks for row in chunk]
