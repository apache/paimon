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
from typing import Any, Optional, Sequence, Tuple, Union

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate import Predicate
from pypaimon.utils.sharding import validate_shard, validate_slice
from pypaimon.schema.data_types import DataField
from pypaimon.utils.arrow_utils import as_array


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
        validate_shard(idx_of_this_subtask, number_of_para_subtasks)
        if self._active_request.start_pos_of_this_subtask is not None:
            raise ValueError("with_shard and with_slice cannot be used simultaneously")
        return self._configure(idx_of_this_subtask=idx_of_this_subtask,
                               number_of_para_subtasks=number_of_para_subtasks)

    def with_slice(self, start_pos, end_pos):
        validate_slice(start_pos, end_pos)
        _check_slice_table(self.table)
        if self._active_request.idx_of_this_subtask is not None:
            raise ValueError("with_slice and with_shard cannot be used simultaneously")
        return self._configure(start_pos_of_this_subtask=start_pos, end_pos_of_this_subtask=end_pos)

    def with_global_index_result(self, result):
        if self._active_request.row_ranges is not None:
            raise ValueError("with_global_index_result and with_row_ranges are mutually exclusive")
        return self._configure(global_index_result=result)

    def with_row_ranges(self, row_ranges):
        """Capture inclusive ranges or an Arrow int64 array of individual row IDs."""
        _check_row_range_table(self.table)
        if row_ranges is None:
            raise ValueError("row_ranges cannot be None")
        if self._active_request.global_index_result is not None:
            raise ValueError("with_row_ranges and with_global_index_result are mutually exclusive")
        if isinstance(row_ranges, (pa.Array, pa.ChunkedArray)):
            if row_ranges.type != pa.int64():
                raise TypeError("Expected int64 row IDs")
            if row_ranges.null_count:
                raise ValueError("Row IDs cannot contain nulls")
            ranges = as_array(row_ranges)
        else:
            ranges = tuple((r.from_, r.to) for r in row_ranges)
        return self._configure(row_ranges=ranges)

    def with_chunk_shuffle(self, seed: int, chunk_size: int):
        if not isinstance(seed, int):
            raise ValueError("chunk_shuffle seed must be an int")
        if not isinstance(chunk_size, int) or chunk_size <= 0:
            raise ValueError("chunk_shuffle chunk_size must be a positive int")
        return self._configure(chunk_shuffle=(seed, chunk_size))


@dataclass(frozen=True)
class ScanRequest:
    """One scan preparation's configuration, without an execution backend.

    The reader owns the projection. Any filters adjusted by authorization
    stay on the executing scanner. Row ranges are captured at configuration time.
    """

    idx_of_this_subtask: Optional[int] = None
    number_of_para_subtasks: Optional[int] = None
    start_pos_of_this_subtask: Optional[int] = None
    end_pos_of_this_subtask: Optional[int] = None
    chunk_shuffle: Optional[Tuple[int, int]] = None
    global_index_result: Any = None
    row_ranges: Optional[Union[Tuple[Tuple[int, int], ...], pa.Int64Array]] = None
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
        selector, fields = self.partition_filter, self.read_type
        if not isinstance(selector, dict) and (fields is None or isinstance(fields, tuple)):
            return self
        return replace(self, partition_filter=dict(selector) if isinstance(selector, dict) else selector,
                       read_type=tuple(fields) if fields is not None else None)

    def validate_selection(self, table):
        """A borrowed request must also be valid for the receiving table."""
        if self.start_pos_of_this_subtask is not None:
            _check_slice_table(table)
        if self.row_ranges is not None:
            _check_row_range_table(table)


def _check_slice_table(table):
    if table.is_primary_key_table:
        raise NotImplementedError("Primary key tables do not support with_slice(); use with_shard instead")


def _check_row_range_table(table):
    if not table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
        raise ValueError("Row ranges are only supported for data evolution tables")
