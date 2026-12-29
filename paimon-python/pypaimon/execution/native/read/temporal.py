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

from pypaimon.multimodal.temporal import _ROW_ID, _checked_plan, _time_search_keys as time_keys


def payload_reader():
    from pypaimon.read.read_builder import ReadBuilder
    return ReadBuilder.new_read


def _plan(query, builder):
    if getattr(query, "_temporal_empty", False):
        return []
    return _checked_plan(builder.new_scan(), query._temporal_snapshot_id)


def metadata_read(query, plan_builder, key_columns, output_columns):
    plan = _plan(query, plan_builder)
    return plan_builder.with_projection(output_columns), plan


def payload_read(query, plan_builder, read_projection, new_read, schema, visible_paths):
    plan = _plan(query, plan_builder)
    builder = plan_builder.with_projection(list(dict.fromkeys([*read_projection, _ROW_ID])))
    read = new_read(builder)
    if builder.table.options.query_auth_enabled:
        # The authorized Arrow schema includes any type changes made by Rust.
        with read.to_arrow_batch_reader(plan) as batches:
            schema = pa.schema([field.with_type(batches.schema[i].type)
                                for i, field in enumerate(schema)], metadata=schema.metadata)
    return read, plan, schema, _ROW_ID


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
    return gather.take(values).columns


def interpolate(source, keys, fetcher):
    gather, values = _gather(source, fetcher, native_matches(source, keys, "interpolate"))
    return gather.interpolate(values, source._time_keys, keys[0]).columns


def window(source, keys, fetcher):
    from pypaimon_rust import TemporalWindows
    windows = TemporalWindows(*native_matches(source, keys, "window"), len(source._row_ids))
    values = fetcher.fetch(pc.take(source._row_ids, windows.indices()))
    return windows.aggregate_batch(values, source.aggregations).columns
