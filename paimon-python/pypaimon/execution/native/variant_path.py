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
from pypaimon_rust import data


def _chunks(column):
    if isinstance(column, (pa.Array, pa.ChunkedArray)):
        if not pa.types.is_struct(column.type) or [f.name for f in column.type] != ["value", "metadata"]:
            raise TypeError("VARIANT input must contain value and metadata fields")
        for field in column.type:
            if not (pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type)):
                raise TypeError(f"VARIANT {field.name} field must be binary")
    if isinstance(column, pa.ChunkedArray):
        return column.chunks
    if isinstance(column, pa.Array):
        return [column]
    raise TypeError("VARIANT input must be a PyArrow Array or ChunkedArray")


def variant_get(column, path, data_type=None):
    mapping = isinstance(path, Mapping)
    if mapping and data_type is not None:
        raise TypeError("VARIANT data_type must be omitted for path mappings")
    paths = dict(path) if mapping else {path: data_type}
    chunks = _chunks(column)
    results = [data.variant_get(chunk, paths) for chunk in chunks]
    if isinstance(column, pa.ChunkedArray):
        if not chunks:
            data.variant_get(pa.array([], type=column.type), paths)
        result = {key: pa.chunked_array([item[key] for item in results], type=dtype)
                  for key, dtype in paths.items()}
    else:
        result = results[0]
    return result if mapping else result[path]


def variant_set(column, path, value=None):
    return _edit(data.variant_set, column, path, value)


def variant_replace(column, path, replacement=None, strict=False):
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
    scalars, arrays = {}, {}
    for key, item in updates.items():
        if isinstance(item, pa.Scalar):
            scalars[key] = pa.array([item], type=item.type)
        elif isinstance(item, (pa.Array, pa.ChunkedArray)):
            if len(item) != len(column):
                raise ValueError("VARIANT replacement length must match the input column")
            arrays[key] = item
        else:
            raise TypeError("VARIANT replacement must be an Arrow Scalar or Array")
    start, output = 0, []
    for chunk in _chunks(column):
        def replacement(key):
            if key in scalars:
                return scalars[key]
            sliced = arrays[key].slice(start, len(chunk))
            return sliced.combine_chunks() if isinstance(sliced, pa.ChunkedArray) else sliced

        output.append(operation(chunk, {key: replacement(key) for key in updates}, **kwargs))
        start += len(chunk)
    return pa.chunked_array(output, type=column.type) if isinstance(column, pa.ChunkedArray) else output[0]


def variant_to_pylist(column, fields):
    if isinstance(fields, (str, bytes)):
        raise TypeError("VARIANT fields must be a sequence of field names")
    names = list(dict.fromkeys(fields))
    if not all(isinstance(name, str) for name in names):
        raise TypeError("VARIANT field names must be strings")
    return [row for chunk in _chunks(column) for row in data.variant_to_pylist(chunk, names)]
