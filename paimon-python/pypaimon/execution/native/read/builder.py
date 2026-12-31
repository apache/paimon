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

"""Translate canonical read requests into Native builders."""

from typing import List, Optional

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_utils import unwrap_encoded_scalar
from pypaimon.execution.native import table as native_table
from pypaimon.execution.native.read import plan as planner, table_read as reader, torch_read as torch
from pypaimon.execution.native.schema import arrow_schema as schema_for_fields, read_type_json
from pypaimon.schema.data_types import AtomicType, DataField


__all__ = ['planner', 'reader', 'schema_for_fields', 'torch']
captures_scan_request = True


def _predicate_to_native(predicate: Predicate) -> dict:
    """Convert PyPaimon's predicate tree to pypaimon-rust's dict API."""
    if predicate.method in ('and', 'or'):
        children, pending = [], [predicate]
        while pending:
            child = pending.pop()
            if child.method == predicate.method:
                if not child.literals:
                    raise ValueError("Native compound predicate requires children")
                pending.extend(reversed(child.literals))
            else:
                children.append(_predicate_to_native(child))
        return {'method': predicate.method, 'children': children}
    if predicate.has_null_literal():
        # Java binary and ternary comparisons with NULL never match, even under negation.
        return {'method': 'alwaysFalse'}
    result = {
        'method': predicate.method,
        'field': predicate.field,
        'literals': [unwrap_encoded_scalar(value) for value in predicate.literals or []],
    }
    if predicate.field_path:
        result['field'] = predicate.field_path[0]
        if len(predicate.field_path) > 1:
            result['nested_path'] = list(predicate.field_path[1:])
    return result


def _native_read_builder(table, *, update_read=False):
    builder = _with_snapshot(table, native_table._native_table(table).new_read_builder())
    if getattr(table, '_read_full_scan', False):
        builder.with_full_scan()
    return builder.for_update() if update_read else builder


def configure_search_filters(native, builder):
    if builder._partition_filter is not None:
        native.with_partition_filter(_predicate_to_native(builder._partition_filter))
    if builder._filter is not None:
        native.with_filter(_predicate_to_native(builder._filter))
    return native


def _with_snapshot(table, builder, *, search=None):
    """Attach a captured head to this read only. None captures an empty table."""
    if search is not None and '_native_snapshot' in vars(search):
        return builder.with_snapshot(search._native_snapshot)
    if '_read_snapshot' in vars(table):
        from pypaimon.execution.native.metadata import _native_snapshot
        return builder.with_snapshot(_native_snapshot(table._read_snapshot))
    return builder


def _configure_native_read_builder(builder, predicate, limit, projection,
                                   read_type: Optional[List[DataField]] = None,
                                   include_row_kind=False):
    if read_type is not None:
        builder = builder.with_read_type(read_type_json(read_type))
    elif projection is not None:
        builder = builder.with_projection(projection)
    if predicate is not None:
        builder = builder.with_filter(predicate if isinstance(predicate, dict) else _predicate_to_native(predicate))
    if limit is not None:
        builder = builder.with_limit(limit)
    if include_row_kind:
        builder = builder.with_include_row_kind(True)
    return builder


def plan_windows(index, bounds, **kwargs):
    from pypaimon_rust.data import WindowIndex
    return WindowIndex.plan(index, bounds, **kwargs)


def raw_file_reader(table, columns):
    builder = _native_read_builder(table)
    if columns is not None:
        builder.with_projection(columns)
    return builder.new_read().raw_files


def selected_row_count(table, split):
    from pypaimon.execution.native.read.split_adapter import read_split
    return read_split(table, split).merged_row_count()


def prepare_blob_read(query, names, parallelism):
    builder, scalar, blobs = query._blob_read_builder(names, as_descriptor=False)

    videos = builder.table.options.video_frame_fields().intersection(blobs)

    def materialize(batch):
        # Video columns retain frame descriptors even on a payload scan.
        bodies = {name: batch.column(index).to_pylist()
                  for name, index in blobs.items() if name not in videos}
        if videos:
            from pypaimon.multimodal.blob_read import read_payloads
            from pypaimon.utils.arrow_utils import as_array
            frames = {name: as_array(batch.column(blobs[name])) for name in videos}
            bodies.update(read_payloads(builder.table.file_io, frames, parallelism))
        return batch.select(scalar), bodies

    return builder, materialize, parallelism


def new_indexed_lookup(table, key):
    return _native_read_builder(table).new_indexed_lookup(key)


def system_table_type(table):
    from pypaimon.execution.native.read.system_table import system_table_type
    return system_table_type(table)


def system_rows(table):
    from pypaimon_rust.data import iter_rows

    names = table.schema.names
    for batch in table.to_batches():
        for row in iter_rows(batch, preserve_map=True):
            yield dict(zip(names, row))


def read_system_table(read, splits):
    from pypaimon.execution.native.read.system_table import read_system_table
    return read_system_table(read, splits)


def frame_reader(table, snapshot, columns):
    return planner.FrameReader(table, snapshot, columns)


def episode_reader():
    from pypaimon.execution.native.read.episode_reader import EpisodeReader
    return EpisodeReader


def create_scan(scan):
    return planner.create_scan(scan.table, scan._request)


def metadata_scan(scan):
    return planner._scan_builder(scan.table, scan._request).new_scan()


def stream_scan(table, *, predicate=None, read_type=None, poll_interval_ms=1000,
                bucket_filter=None, consumer_id=None):
    from pypaimon.execution.native import runtime
    try:
        builder = _configure_native_read_builder(
            _native_read_builder(table), predicate, None, None, read_type=read_type)
        scan = builder.new_stream_scan()
        scan.poll_interval = poll_interval_ms / 1000.0
        if bucket_filter is not None:
            scan.with_bucket_filter(bucket_filter)
        if consumer_id is not None:
            scan.with_consumer_id(consumer_id)
        return scan
    except Exception as error:
        runtime.propagate_fork_safety_error(error)
        raise


def prepare_read(read):
    from pypaimon_rust import TableType
    # Object metadata has a fixed schema, including the required path and size.
    objects = read.table.table_type is TableType.OBJECT_TABLE
    # Missing columns and casts can produce NULL even for required fields.
    # Nested fields also need the runtime projection to widen their children.
    read_type = read.read_type
    projection = None
    if objects or all(isinstance(f.type, AtomicType) and f.type.nullable
                      and (read_type is read.table.fields or read.table.field_dict.get(f.name) == f)
                      for f in read_type):
        names = [f.name for f in read_type]
        if objects or (names and len(set(names)) == len(names)):
            projection = names if objects or read_type is not read.table.fields else None
            read_type = None
    return _configure_native_read_builder(
        _native_read_builder(read.table, update_read=read.update_read), read.predicate, read.limit,
        projection,
        read_type=read_type,
        include_row_kind=read.include_row_kind).new_read()


def batches():
    from pypaimon_rust import data
    return data
