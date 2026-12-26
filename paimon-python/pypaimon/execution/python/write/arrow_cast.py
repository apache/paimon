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

from pypaimon.schema import arrow_schema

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


def prepare_arrow_cast(array):
    # Arrow 24/25 can abort after take(). Concatenation drops redundant
    # all-valid bitmaps on MAP entries and keys without changing the values.
    if not _FIX_MAP_CAST:
        return array
    if isinstance(array, pa.ChunkedArray):
        chunks = array.chunks
        prepared = [prepare_arrow_cast(chunk) for chunk in chunks]
        if any(a is not b for a, b in zip(chunks, prepared)):
            return pa.chunked_array(prepared, type=array.type)
        return array
    return pa.concat_arrays([array]) if _has_map_bitmap(array) else array


def normalize_arrow_strings(data):
    if _FIX_MAP_CAST:
        for i, field in enumerate(data.schema):
            if field.type.num_fields and field.type != arrow_schema._normalize_string_type(field.type):
                source = data.column(i)
                prepared = prepare_arrow_cast(source)
                if prepared is not source:
                    data = data.set_column(i, field, prepared)
    return arrow_schema.normalize_arrow_strings(data)
