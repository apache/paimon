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


from copy import deepcopy
from functools import cached_property


def capture(table):
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    from pypaimon.execution.native.read.plan import native_plan

    table._require_file_store("snapshots")
    plan = native_plan(table, all_files=True)
    view = table._with_captured_head(plan._captured_plan().snapshot())
    return CapturedRowIdPlan(view, NativeRowIdPlan(view, plan))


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

    def __init__(self, table, plan=None, *, native=None, stats=None):
        self.table = table
        self._native = native if native is not None else create_native_row_id_plan(table, plan)
        # Rust carries scan counters on every selection. Only a caller-supplied
        # list of Python splits can have counters that are absent from the SDK.
        self._stats = plan.stats() if plan is not None and plan._captured_plan() is None else stats

    def _plan(self, native):
        from pypaimon.execution.native.read.plan import _NativeSplits, _from_native_plan
        if self._stats is None:
            return _from_native_plan(self.table, native)
        from pypaimon.read.plan import Plan
        return Plan(_NativeSplits(self.table, native), self.snapshot_id, deepcopy(self._stats), _splits_replaced=True)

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
        return self._plan(self._native.plan())

    def __getstate__(self):
        return dict(table=self.table, _native=self._native, _stats=self._stats)

    def route(self, row_ids):
        return self._native.route(row_ids)

    def route_by_bucket(self, row_ids):
        return self._native.route_by_bucket(row_ids)

    def select(self, row_ids):
        return self._plan(self._native.select(row_ids))

    @property
    def first_row_ids(self):
        return self._native.first_row_ids()

    def worker_plan(self, start, end):
        return self._native.for_groups(start, end)

    def group_plan(self, start, end):
        return self._plan(self._native.group_plan(start, end))

    def for_split(self, split):
        from pypaimon.table.row.generic_row import GenericRowSerializer
        native = self._native.for_split(GenericRowSerializer.to_bytes(split.partition), split.bucket,
                                        {file.file_name for file in split.files})
        return NativeRowIdPlan(self.table, native=native, stats=self._stats)

    def for_first_row_id(self, first_row_id):
        group = self._native.for_first_row_id(first_row_id)
        return NativeRowIdPlan(self.table, native=group, stats=self._stats)

    def for_group(self, index):
        return NativeRowIdPlan(self.table, native=self._native.for_group(index), stats=self._stats)
