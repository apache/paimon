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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Adapt Arrow columns to the native temporal kernels."""

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.multimodal.temporal import _time_search_keys as time_keys


def payload_reader():
    from pypaimon.read.read_builder import ReadBuilder
    return ReadBuilder.new_read


def _groups(metadata, by):
    return pa.RecordBatch.from_arrays([metadata[name].combine_chunks() for name in by], names=list(by))


def build_index(source, metadata):
    from pypaimon_rust import TemporalGroups
    return TemporalGroups(_groups(metadata, source.by))


def anchor_keys(metadata, on, by, time_type):
    return time_keys(metadata[on].combine_chunks(), time_type), _groups(metadata, by)


def native_matches(source, keys, mode):
    from pypaimon_rust import temporal_match
    targets, groups = keys
    bounds = source._index.bounds(groups)
    closed = getattr(source, "closed", "both")
    result = temporal_match(
        source._time_keys, targets, *bounds.columns, mode,
        exact=source.allow_exact_matches, tolerance=source._tolerance_key,
        preceding=getattr(source, "_preceding_key", 0),
        following=getattr(source, "_following_key", 0),
        left_closed=closed in ("both", "left"), right_closed=closed in ("both", "right"))
    return result.columns


def _gather(source, fetcher, positions):
    from pypaimon_rust import TemporalGather
    gather = TemporalGather(source._row_ids, positions)
    return gather, fetcher.fetch(gather.row_ids())


def asof(source, keys, fetcher):
    first, _ = native_matches(source, keys, source.direction)
    gather, values = _gather(source, fetcher, [first])
    indices = gather.take_indices()
    return [pc.take(values[field.name].combine_chunks(), indices) for field in source.payload_schema]


def interpolate(source, keys, fetcher):
    from pypaimon_rust import temporal_interpolate
    gather, values = _gather(source, fetcher, native_matches(source, keys, "interpolate"))
    before, after = (pc.take(source._time_keys, gather.source_positions(index)) for index in range(2))
    left, right = gather.take_indices(), gather.take_indices(1)
    columns = (values[field.name].combine_chunks() for field in source.payload_schema)
    return [temporal_interpolate(before, after, keys[0], pc.take(column, left), pc.take(column, right))
            for column in columns]


def window(source, keys, fetcher):
    from pypaimon_rust import TemporalWindows
    windows = TemporalWindows(*native_matches(source, keys, "window"), len(source._row_ids))
    values = fetcher.fetch(pc.take(source._row_ids, windows.indices()))
    columns = {field.name: values[field.name].combine_chunks() for field in source.payload_schema}
    return [windows.aggregate(columns[name], op) for _, name, op in source.aggregations]
