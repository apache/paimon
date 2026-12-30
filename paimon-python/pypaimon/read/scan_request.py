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

"""Captured scan configuration and metadata-only rules shared by backends."""

from dataclasses import dataclass, replace
from typing import Any, List, Optional, Sequence, Tuple, Union

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate import Predicate
from pypaimon.utils.sharding import validate_shard, validate_slice
from pypaimon.schema.data_types import DataField
from pypaimon.utils.arrow_utils import as_array
from pypaimon.utils.range import Range


def scan_option(name):
    """Expose one field of the immutable request on either public scan view."""
    def get(view):
        return getattr(view._active_request, name)

    def set_value(view, value):
        view._configure(**{name: value})

    return property(get, set_value)


class ScanOptions:
    """Fluent updates shared by TableScan and its file-level view."""

    predicate = scan_option('read_predicate')
    limit = scan_option('read_limit')

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks):
        return self._configure(ScanRequest.with_shard, idx_of_this_subtask, number_of_para_subtasks)

    def with_slice(self, start_pos, end_pos):
        return self._configure(ScanRequest.with_slice, start_pos, end_pos)

    def with_global_index_result(self, result):
        return self._configure(ScanRequest.with_global_index_result, result)

    def with_row_ranges(self, row_ranges):
        """Select inclusive Range objects or an Arrow int64 array of individual row IDs."""
        return self._configure(ScanRequest.with_row_ranges, row_ranges,
                               self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED))

    def with_chunk_shuffle(self, seed: int, chunk_size: int):
        return self._configure(ScanRequest.with_chunk_shuffle, seed, chunk_size)


def capture_row_ranges(ranges):
    if isinstance(ranges, (pa.Array, pa.ChunkedArray)):
        return as_array(ranges)
    return tuple((r.from_, r.to) for r in ranges)


@dataclass(frozen=True)
class ScanRequest:
    """One scan preparation's configuration, without an execution backend.

    The reader owns the projection. Any filters adjusted by authorization
    stay on the executing scanner. Mutable ranges and fields are captured
    as tuples for this planning call.
    """

    is_primary_key_table: bool = False
    idx_of_this_subtask: Optional[int] = None
    number_of_para_subtasks: Optional[int] = None
    start_pos_of_this_subtask: Optional[int] = None
    end_pos_of_this_subtask: Optional[int] = None
    chunk_shuffle: Optional[Tuple[int, int]] = None
    global_index_result: Any = None
    row_ranges: Optional[Union[List[Range], Tuple[Tuple[int, int], ...], pa.Int64Array]] = None
    read_predicate: Optional[Predicate] = None
    read_limit: Optional[int] = None
    # Keep explicit selectors in the caller's layout. Each planner derives
    # partition pruning from the row predicate when this is absent.
    partition_filter: Optional[Union[Predicate, dict]] = None
    read_type: Optional[Sequence[DataField]] = None
    # None lets the planner choose each filter independently.
    skip_level0: Optional[bool] = None
    only_read_real_buckets: Optional[bool] = None
    update_read: bool = False

    def snapshot(self):
        """Freeze mutable scanner inputs before handing them to a planner or another scan."""
        selector = self.partition_filter
        if (not isinstance(selector, dict) and not isinstance(self.row_ranges, list)
                and (self.read_type is None or isinstance(self.read_type, tuple))):
            return self
        ranges = self.row_ranges
        return replace(self, row_ranges=capture_row_ranges(ranges) if isinstance(ranges, list) else ranges,
                       partition_filter=dict(selector) if isinstance(selector, dict) else selector,
                       read_type=tuple(self.read_type) if self.read_type is not None else None)

    def validate_selection(self, primary_key, data_evolution):
        """Direct attribute edits and borrowed settings can bypass the fluent setters."""
        if self.idx_of_this_subtask is not None:
            validate_shard_selection(self.idx_of_this_subtask, self.number_of_para_subtasks,
                                     self.start_pos_of_this_subtask)
        if self.start_pos_of_this_subtask is not None:
            validate_slice_selection(self.start_pos_of_this_subtask, self.end_pos_of_this_subtask,
                                     primary_key, self.idx_of_this_subtask)
        if self.row_ranges is not None:
            validate_row_ranges(self.row_ranges, data_evolution, self.global_index_result)
        if self.chunk_shuffle is not None:
            validate_chunk_shuffle(*self.chunk_shuffle)

    def with_shard(self, index, count):
        validate_shard_selection(index, count, self.start_pos_of_this_subtask)
        return replace(self, idx_of_this_subtask=index, number_of_para_subtasks=count)

    def with_slice(self, start, end):
        validate_slice_selection(start, end, self.is_primary_key_table, self.idx_of_this_subtask)
        return replace(self, start_pos_of_this_subtask=start, end_pos_of_this_subtask=end)

    def with_global_index_result(self, result):
        validate_global_index_selection(self.row_ranges)
        return replace(self, global_index_result=result)

    def with_row_ranges(self, row_ranges, data_evolution):
        validate_row_ranges(row_ranges, data_evolution, self.global_index_result)
        return replace(self, row_ranges=capture_row_ranges(row_ranges))

    def with_chunk_shuffle(self, seed, chunk_size):
        validate_chunk_shuffle(seed, chunk_size)
        return replace(self, chunk_shuffle=(seed, chunk_size))


def validate_shard_selection(index, count, slice_start):
    validate_shard(index, count)
    if slice_start is not None:
        raise ValueError("with_shard and with_slice cannot be used simultaneously")


def validate_slice_selection(start, end, is_primary_key_table, shard_index):
    validate_slice(start, end)
    if is_primary_key_table:
        raise NotImplementedError("Primary key tables do not support with_slice(); use with_shard instead")
    if shard_index is not None:
        raise ValueError("with_slice and with_shard cannot be used simultaneously")


def validate_global_index_selection(row_ranges):
    if row_ranges is not None:
        raise ValueError("with_global_index_result and with_row_ranges are mutually exclusive")


def validate_row_ranges(row_ranges, data_evolution, global_index_result):
    if not data_evolution:
        raise ValueError("Row ranges are only supported for data evolution tables")
    if row_ranges is None:
        raise ValueError("row_ranges cannot be None")
    if global_index_result is not None:
        raise ValueError("with_row_ranges and with_global_index_result are mutually exclusive")

    if isinstance(row_ranges, (pa.Array, pa.ChunkedArray)):
        if row_ranges.type != pa.int64():
            raise TypeError("Expected int64 row IDs")
        if row_ranges.null_count:
            raise ValueError("Row IDs cannot contain nulls")


def validate_chunk_shuffle(seed, chunk_size):
    if not isinstance(seed, int):
        raise ValueError("chunk_shuffle seed must be an int")
    if not isinstance(chunk_size, int) or chunk_size <= 0:
        raise ValueError("chunk_shuffle chunk_size must be a positive int")
