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

"""Native read operations used by the shared PyPaimon read API."""

from dataclasses import dataclass
from typing import Optional, Tuple, TYPE_CHECKING, Union

from pypaimon.execution.common.read import ReadBuilder, StreamReadBuilder
from pypaimon.execution.native.read import torch_read as torch
from pypaimon.execution.native.read.plan import FrameReader as frame_reader
from pypaimon.execution.native.read.split_adapter import read_split
from pypaimon.execution.native.read.system_table import (
    RustSystemTable as load_system_table, read_system_table, system_table_type)
from pypaimon.execution.native.read.table_read import new_reader
from pypaimon.execution.native.schema import arrow_schema as schema_for_fields
from pypaimon.execution.native.table import new_read_builder

if TYPE_CHECKING:
    from pypaimon.common.predicate import Predicate
    from pypaimon.execution.native.rust_table import RustTable
    from pypaimon.schema.data_types import DataField

__all__ = ['NativeReadBuilder', 'NativeStreamReadBuilder', 'torch', 'frame_reader', 'read_split',
           'load_system_table', 'read_system_table', 'system_table_type', 'schema_for_fields']

reader_type = new_reader
blob_as_descriptor = False


@dataclass(frozen=True)
class _ScanContext:
    """Capture only the planning inputs. The SDK owns the mutable scan selectors."""

    table: "RustTable"
    predicate: Optional[Union["Predicate", dict]]
    read_type: Optional[Tuple["DataField", ...]]
    partition_filter: Optional[Union["Predicate", dict]]
    limit: Optional[int]
    update_read: bool

    def __call__(self, ranges=None, result=None, shuffle=None, shard=None, row_slice=None):
        builder = new_read_builder(self.table, predicate=self.predicate, limit=self.limit, update_read=self.update_read)
        if self.read_type is not None:
            builder.with_read_type(self.read_type)
        if isinstance(self.partition_filter, dict):
            builder.with_partition_filter(spec=self.partition_filter)
        elif self.partition_filter is not None:
            builder.with_partition_filter(self.partition_filter)
        # Internal point lookups also support row-tracked append tables.
        if ranges is not None:
            builder.with_row_ranges(ranges)
        scan = builder.new_scan(context=self, balanced_shards=True)
        if result is not None:
            scan.with_global_index_result(result)
        if shuffle is not None:
            scan.with_chunk_shuffle(*shuffle)
        if shard is not None:
            scan.with_shard(*shard[:2], balanced=shard[2])
        if row_slice is not None:
            scan.with_row_position_slice(*row_slice)
        return scan

    def index_result(self, result):
        from pypaimon.execution.native.read.search_result import to_native_index_result
        return to_native_index_result(self.table, result)


class NativeReadBuilder(ReadBuilder):
    def new_scan(self):
        context = _ScanContext(self.table, self._validated_filter(), self._read_type, self._partition_filter,
                               self._limit, self._update_read)
        return context(self._row_ranges)

    def with_filter(self, predicate):
        # Ray can send an already translated SDK filter for a self-MERGE.
        if self._update_read and isinstance(predicate, dict):
            self._predicate = predicate
            return self
        return super().with_filter(predicate)


class NativeStreamReadBuilder(StreamReadBuilder):
    def new_streaming_scan(self):
        from pypaimon.execution.native import runtime
        try:
            builder = new_read_builder(self.table, predicate=self._validated_filter())
            scan = builder.with_read_type(self._read_type).new_stream_scan()
            scan.poll_interval = self._poll_interval_ms / 1000.0
            if self._bucket_filter is not None:
                scan.with_bucket_filter(self._bucket_filter)
            if self._consumer_id is not None:
                scan.with_consumer_id(self._consumer_id)
            return scan
        except Exception as error:
            runtime.propagate_fork_safety_error(error)
            raise


def explain(scan):
    plan = scan.plan()
    summary = plan.summary().to_dict()
    summary.update(native_planned=True, planning_counters=plan.stats().to_dict())
    return plan, summary


def group_by_bucket(scan):
    return scan.plan().group_by_bucket()


def range_input(scan, key):
    return scan.plan()


def group_by_range(left, right, key, other_key, count):
    return left.group_by_range(right, key, other_key, count)
