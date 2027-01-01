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

from dataclasses import dataclass
from typing import Any, Optional, Tuple, TYPE_CHECKING, Union

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate import Predicate
from pypaimon.common.read_support import read_options
from pypaimon.schema.data_types import DataField
from pypaimon.table import source
from pypaimon.table.source.plan import ScanPlan
from pypaimon.utils.range import row_id_bounds
from pypaimon.utils.sharding import validate_shard, validate_slice


if TYPE_CHECKING:
    from pypaimon.table.table import Table


@dataclass(eq=False, repr=False)
class TableScan(source.TableScan):
    """Validate PyPaimon selectors before changing a batch scan."""

    table: "Table"
    read_predicate: Optional[Union[Predicate, dict]] = None
    read_limit: Optional[int] = None
    partition_filter: Optional[Union[Predicate, dict]] = None
    read_type: Optional[Tuple[DataField, ...]] = None
    update_read: bool = False
    shard: Optional[Tuple[int, int]] = None
    row_slice: Optional[Tuple[int, int]] = None
    chunk_shuffle: Optional[Tuple[int, int]] = None
    global_index_result: Any = None
    row_ranges: Optional[Union[Tuple[Tuple[int, int], ...], pa.Int64Array, pa.ChunkedArray]] = None

    __getstate__ = read_options

    def _configure(self, **options):
        vars(self).update(options)
        return self

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks):
        validate_shard(idx_of_this_subtask, number_of_para_subtasks)
        if self.row_slice is not None:
            raise ValueError("with_shard and with_slice cannot be used simultaneously")
        return self._configure(shard=(idx_of_this_subtask, number_of_para_subtasks))

    def with_slice(self, start_pos, end_pos):
        validate_slice(start_pos, end_pos)
        if self.table.is_primary_key_table:
            raise NotImplementedError("Primary key tables do not support with_slice(); use with_shard instead")
        if self.shard is not None:
            raise ValueError("with_slice and with_shard cannot be used simultaneously")
        return self._configure(row_slice=(start_pos, end_pos))

    def with_global_index_result(self, result):
        if self.row_ranges is not None:
            raise ValueError("with_global_index_result and with_row_ranges are mutually exclusive")
        return self._configure(global_index_result=result)

    def with_row_ranges(self, row_ranges):
        """Capture inclusive ranges or an Arrow int64 array of individual row IDs."""
        if not self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
            raise ValueError("Row ranges are only supported for data evolution tables")
        if row_ranges is None:
            raise ValueError("row_ranges cannot be None")
        if self.global_index_result is not None:
            raise ValueError("with_row_ranges and with_global_index_result are mutually exclusive")
        if isinstance(row_ranges, (pa.Array, pa.ChunkedArray)):
            if row_ranges.type != pa.int64():
                raise TypeError("Expected int64 row IDs")
            if row_ranges.null_count:
                raise ValueError("Row IDs cannot contain nulls")
        else:
            row_ranges = tuple(map(row_id_bounds, row_ranges))
        return self._configure(row_ranges=row_ranges)

    def with_chunk_shuffle(self, seed: int, chunk_size: int):
        if not isinstance(seed, int):
            raise ValueError("chunk_shuffle seed must be an int")
        if not isinstance(chunk_size, int) or chunk_size <= 0:
            raise ValueError("chunk_shuffle chunk_size must be a positive int")
        return self._configure(chunk_shuffle=(seed, chunk_size))

    def plan(self, *, all_files: bool = False) -> ScanPlan:
        return self._plan(all_files=all_files)
