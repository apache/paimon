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

"""As-of, interpolation and window matching within a sorted group."""

import math
from bisect import bisect_left, bisect_right

import pyarrow as pa

from pypaimon.multimodal.temporal import _arrow_rows, _linear_weight, _python_scalar


_TIME_KEY = object()


def metadata_rows(table, on, time_type):
    rows = _arrow_rows(table)
    if pa.types.is_timestamp(time_type):
        times = table[on].combine_chunks()
        for index, row in enumerate(rows):
            row[_TIME_KEY] = times[index].value
    else:
        for row in rows:
            row[_TIME_KEY] = row[on]
    return rows


def match_asof(source, anchor_row):
    key = tuple(anchor_row[name] for name in source.by)
    bounds = source._index.get(key)
    if bounds is None:
        return None
    target_key = anchor_row[_TIME_KEY]
    index = _match_index(
        source._time_keys, target_key, source.direction, *bounds,
        allow_exact_matches=source.allow_exact_matches)
    if index is None:
        return None
    matched_key = _python_scalar(source._time_keys[index])
    if (source._tolerance_key is not None
            and abs(matched_key - target_key) > source._tolerance_key):
        return None
    return source._row_ids[index].as_py()


def _match_index(times, target, method, start=0, end=None, *,
                 allow_exact_matches=True):
    end = len(times) if end is None else end
    if start >= end:
        return None
    position = bisect_left(times, target, start, end)
    if method == "backward":
        if allow_exact_matches:
            position = bisect_right(times, target, start, end)
        return position - 1 if position > start else None
    if method == "forward":
        if not allow_exact_matches:
            position = bisect_right(times, target, position, end)
        return position if position < end else None
    if method == "nearest":
        if (allow_exact_matches
                and position < end and times[position] == target):
            return bisect_right(times, target, position, end) - 1
        before = position - 1
        if not allow_exact_matches:
            position = bisect_right(times, target, position, end)
        if before < start:
            return position if position < end else None
        if position == end:
            return before
        before_value = _python_scalar(times[before])
        after_value = _python_scalar(times[position])
        if target - before_value <= after_value - target:
            return before
        return position
    raise ValueError("Unknown temporal match method %r." % method)


def match_interpolation(source, anchor_row):
    key = tuple(anchor_row[name] for name in source.by)
    bounds = source._index.get(key)
    if bounds is None:
        return None
    start, end = bounds
    target = anchor_row[_TIME_KEY]
    position = bisect_left(source._time_keys, target, start, end)
    if position < end and source._time_keys[position] == target:
        exact = bisect_right(
            source._time_keys, target, position, end) - 1
        row_id = source._row_ids[exact].as_py()
        return row_id, row_id, 0.0, 0, 1
    if position == start or position == end:
        return None

    before = position - 1
    after = position
    before_time = _python_scalar(source._time_keys[before])
    after_time = _python_scalar(source._time_keys[after])
    if (source._tolerance_key is not None
            and max(target - before_time, after_time - target)
            > source._tolerance_key):
        return None
    return (
        source._row_ids[before].as_py(),
        source._row_ids[after].as_py(),
        *_linear_weight(target, before_time, after_time, source.time_type),
    )


def match_window(source, anchor_row):
    key = tuple(anchor_row[name] for name in source.by)
    bounds = source._index.get(key)
    if bounds is None:
        return 0, 0
    target = anchor_row[_TIME_KEY]
    start, end = bounds
    left = target - source._preceding_key
    right = target + source._following_key
    if (pa.types.is_integer(source.time_type)
            or pa.types.is_timestamp(source.time_type)):
        first_key = (
            math.ceil(left)
            if source.closed in ("both", "left")
            else math.floor(left) + 1
        )
        last_key = (
            math.floor(right)
            if source.closed in ("both", "right")
            else math.ceil(right) - 1
        )
        # Avoid comparing NumPy keys with out-of-range Python integers.
        first_key = max(first_key, _python_scalar(source._time_keys[start]))
        last_key = min(last_key, _python_scalar(source._time_keys[end - 1]))
        if first_key > last_key:
            return 0, 0
        first = bisect_left(
            source._time_keys, first_key, start, end)
        last = bisect_right(
            source._time_keys, last_key, first, end)
    else:
        first = (
            bisect_left(source._time_keys, left, start, end)
            if source.closed in ("both", "left")
            else bisect_right(source._time_keys, left, start, end)
        )
        last = (
            bisect_right(source._time_keys, right, first, end)
            if source.closed in ("both", "right")
            else bisect_left(source._time_keys, right, first, end)
        )
    return first, last
