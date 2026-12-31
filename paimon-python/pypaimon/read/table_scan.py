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

from dataclasses import replace
from typing import Optional, Tuple, TYPE_CHECKING

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common import cached_property
from pypaimon.table.source.plan import ScanPlan
from pypaimon.read.scan_request import ScanRequest
from pypaimon.utils.arrow_utils import as_array
from pypaimon.utils.sharding import validate_shard, validate_slice
from pypaimon.diagnostics.scan_stats import ScanStats
from pypaimon.table import source


if TYPE_CHECKING:
    from pypaimon.table.table import Table


class TableScan(source.TableScan):
    """Public scan facade selecting the configured execution backend."""

    def __init__(self, table: "Table", request: ScanRequest):
        self.table = table
        self._request = request

    @cached_property
    def _execution(self):
        return self.table._read.create_scan(self)

    def __getstate__(self):
        return {'table': self.table, '_request': self._request}

    def __copy__(self):
        return type(self)(self.table, self._request)

    def _configure(self, **options):
        self._request = replace(self._request, **options)
        # Python reads the current request at plan time. Rust binds it when creating the scan.
        if '_execution' in vars(self) and self.table._read.captures_scan_request:
            del self._execution
        return self

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks):
        validate_shard(idx_of_this_subtask, number_of_para_subtasks)
        if self._request.row_slice is not None:
            raise ValueError("with_shard and with_slice cannot be used simultaneously")
        return self._configure(shard=(idx_of_this_subtask, number_of_para_subtasks))

    def with_slice(self, start_pos, end_pos):
        validate_slice(start_pos, end_pos)
        if self.table.is_primary_key_table:
            raise NotImplementedError("Primary key tables do not support with_slice(); use with_shard instead")
        if self._request.shard is not None:
            raise ValueError("with_slice and with_shard cannot be used simultaneously")
        return self._configure(row_slice=(start_pos, end_pos))

    def with_global_index_result(self, result):
        if self._request.row_ranges is not None:
            raise ValueError("with_global_index_result and with_row_ranges are mutually exclusive")
        return self._configure(global_index_result=result)

    def with_row_ranges(self, row_ranges):
        """Capture inclusive ranges or an Arrow int64 array of individual row IDs."""
        if not self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
            raise ValueError("Row ranges are only supported for data evolution tables")
        if row_ranges is None:
            raise ValueError("row_ranges cannot be None")
        if self._request.global_index_result is not None:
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

    def plan(self) -> ScanPlan:
        return self._execution.plan()

    def list_partition_entries(self, *, include_level0=False):
        backend = self.table._read
        return backend.planner.list_partition_entries(backend.metadata_scan(self), include_level0=include_level0)

    def file_group_ranges(self):
        """List overlapping row-ID ranges before projection, row selection and LIMIT."""
        backend = self.table._read
        return backend.planner.file_group_ranges(backend.metadata_scan(self))

    def plan_all(self) -> ScanPlan:
        """Plan splits including L0 and all matching data-evolution column files.

        Existing filters and limits still apply. Query authorization must be
        unrestricted, as required by writer restore, overwrite and indexing.
        """
        return self._execution.plan_all()

    def group_by_bucket(self):
        """Group unrestricted splits by their physical bucket for a bucket join."""
        return self.table._read.planner.group_by_bucket(self._execution)

    def group_by_range(self, other, key, other_key, count, maximum):
        """Plan two scans against the same key ranges for a range join."""
        return self.table._read.planner.group_by_range(
            self._execution, other._execution, key, other_key, count, maximum)

    def scan_with_stats(self) -> Tuple[ScanPlan, Optional[ScanStats]]:
        """Run :meth:`plan` while recording manifest / pruning counters.

        Native scans collect counters during planning. This method also
        returns the shared ScanStats representation for both backends.
        """
        return self.table._read.planner.scan_with_stats(self._execution)
