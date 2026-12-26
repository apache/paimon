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

"""Translate grouped temporal keys and match bounds for the Rust kernel."""

from functools import lru_cache

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.multimodal.temporal import _time_search_keys


def anchor_keys(metadata, on, by, time_type):
    targets = _time_search_keys(metadata[on].combine_chunks(), time_type)
    if targets.dtype.kind not in "if" or _temporal_match_kernel() is None:
        return None
    if len(by) == 1:
        column = metadata[by[0]].combine_chunks()
        data_type = column.type
        if (pa.types.is_integer(data_type)
                or pa.types.is_string(data_type)
                or pa.types.is_large_string(data_type)
                or pa.types.is_binary(data_type)
                or pa.types.is_large_binary(data_type)
                or pa.types.is_boolean(data_type)):
            encoded = pc.dictionary_encode(column)
            return (targets,
                    [(key,) for key in encoded.dictionary.to_pylist()],
                    encoded.indices.to_numpy(zero_copy_only=False))
    keys, positions, codes = [], {}, []
    for row in metadata.select(list(by)).to_pylist():
        key = tuple(row[name] for name in by)
        if key not in positions:
            positions[key] = len(keys)
            keys.append(key)
        codes.append(positions[key])
    return targets, keys, np.asarray(codes, dtype=np.int64)


@lru_cache(maxsize=1)
def _temporal_match_kernel():
    try:
        import pypaimon_rust
    except ImportError:
        return None
    return pypaimon_rust.temporal_match


def native_matches(source, native_keys, mode):
    tolerance = source._tolerance_key
    preceding = getattr(source, "_preceding_key", 0)
    following = getattr(source, "_following_key", 0)
    closed = getattr(source, "closed", "both")
    left_closed = closed in ("both", "left")
    right_closed = closed in ("both", "right")
    kernel = _temporal_match_kernel()
    targets, keys, codes = native_keys
    bounds = np.asarray([source._index.get(key, (0, 0)) for key in keys],
                        dtype=np.int64).reshape((-1, 2))
    result = kernel(
        pa.array(source._time_keys), pa.array(targets),
        pa.array(bounds[:, 0][codes]), pa.array(bounds[:, 1][codes]),
        mode, exact=source.allow_exact_matches, tolerance=tolerance,
        preceding=preceding, following=following,
        left_closed=left_closed, right_closed=right_closed)
    return tuple(column.to_numpy(zero_copy_only=False)
                 for column in result.columns)
