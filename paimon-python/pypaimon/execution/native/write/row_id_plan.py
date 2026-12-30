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


"""Typed split transport for Core's captured row-ID plans."""


from dataclasses import replace
from functools import cached_property


def capture(table):
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    from pypaimon.execution.native.read.builder import _with_snapshot
    from pypaimon.execution.native.table import _native_table
    from pypaimon.read.plan import Plan

    table._require_file_store("snapshots")
    builder = _with_snapshot(table, _native_table(table).new_read_builder())
    head, routing, stats = builder._capture_row_id_plan()
    view = table._with_captured_head(head)
    template = Plan([], snapshot_id=routing.snapshot_id(), _native_stats=stats)
    return CapturedRowIdPlan(view, NativeRowIdPlan(view, template, native=routing))


def _with_bucket_path(table, split):
    from copy import copy
    from pypaimon.globalindex.indexed_split import IndexedSplit
    from pypaimon.read.query_auth_split import QueryAuthSplit
    from pypaimon.read.split import DataSplit

    if isinstance(split, QueryAuthSplit):
        inner = _with_bucket_path(table, split.split)
        return split if inner is split.split else QueryAuthSplit(inner, split.auth_result)
    if isinstance(split, IndexedSplit):
        inner = _with_bucket_path(table, split.data_split())
        return split if inner is split.data_split() else IndexedSplit(inner, split.row_ranges(), split.scores())
    if not isinstance(split, DataSplit) or split.bucket_path:
        return split
    # Java keeps the table's canonical bucket path even when individual files
    # live elsewhere. Serialization retains each exact external/file path.
    captured = copy(split)
    captured.bucket_path = table.path_factory().bucket_path(
        tuple(split.partition.values), split.bucket, canonical_partition=True)
    return captured


def native_plan(table, plan):
    from pypaimon_rust.datafusion import Plan
    from pypaimon.execution.native.read.split_adapter import plan_split

    captured = plan._captured_plan()
    if captured is not None:
        return captured

    def prepare(split):
        return _with_bucket_path(table, split)

    return Plan(plan.snapshot_id, [plan_split(split, prepare) for split in plan.splits()])


def mutation_plan(table, plan):
    """Reuse native grouping and convert raw split plans only on first use."""
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    from pypaimon_rust.datafusion import RowIdPlan
    if isinstance(plan, RowIdPlan):
        return plan
    if isinstance(plan, CapturedRowIdPlan):
        return plan._execution._native
    return native_plan(table, plan)


def create_native_row_id_plan(table, plan):
    from pypaimon_rust.datafusion import RowIdPlan
    return RowIdPlan(native_plan(table, plan))


def python_groups(table, plan):
    from pypaimon.execution.native.read.split_adapter import from_native_split
    return [(start, end, from_native_split(table, split)) for start, end, split in plan.groups()]


class NativeRowIdPlan:
    """Transport Arrow row IDs to Core without reading or replanning files."""

    def __init__(self, table, plan, *, native=None):
        self.table = table
        self._native = native if native is not None else create_native_row_id_plan(table, plan)
        # Preserve the original planning work even when the worker receives
        # a single group. Rust supplies the output counters for each selection.
        self._template = replace(plan, _splits=[])

    @property
    def snapshot_id(self):
        return self._native.snapshot_id()

    def __len__(self):
        return len(self._native)

    @property
    def bucket_count(self):
        return self._native.bucket_count()

    @cached_property
    def groups(self):
        return python_groups(self.table, self._native)

    @cached_property
    def plan(self):
        # A worker doing routing alone never needs Python split wrappers.
        from pypaimon.execution.native.read.plan import _NativeSplits
        return replace(self._template, _splits=_NativeSplits(self.table, self._native.plan()))

    def __getstate__(self):
        return dict(table=self.table, _native=self._native, _template=self._template)

    def route(self, row_ids):
        return self._native.route(row_ids)

    def route_by_bucket(self, row_ids):
        return self._native.route_by_bucket(row_ids)

    def select(self, row_ids):
        from pypaimon.execution.native.read.plan import _NativeSplits
        # Workers can select groups without restoring the driver's full scan.
        return self._template._with_splits(_NativeSplits(self.table, self._native.select(row_ids)))

    @property
    def first_row_ids(self):
        return self._native.first_row_ids()

    def worker_plan(self, start, end):
        return self._native.for_groups(start, end)

    def group_plan(self, start, end):
        from pypaimon.execution.native.read.plan import _NativeSplits
        return self._template._with_splits(_NativeSplits(self.table, self._native.group_plan(start, end)))

    def for_split(self, split):
        from pypaimon.table.row.generic_row import GenericRowSerializer
        native = self._native.for_split(GenericRowSerializer.to_bytes(split.partition), split.bucket,
                                        {file.file_name for file in split.files})
        return NativeRowIdPlan(self.table, self._template._with_splits([]), native=native)

    def for_first_row_id(self, first_row_id):
        group = self._native.for_first_row_id(first_row_id)
        return NativeRowIdPlan(self.table, self._template._with_splits([]), native=group)

    def for_group(self, index):
        return NativeRowIdPlan(self.table, self._template._with_splits([]), native=self._native.for_group(index))
