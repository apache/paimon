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


from functools import cached_property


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
    from pypaimon.execution.native.read.plan import captured_plan
    original = captured_plan(plan)
    if original is not None:
        return original
    from pypaimon_rust.datafusion import Plan
    from pypaimon.execution.native.read.split_adapter import plan_split

    def prepare(split):
        return _with_bucket_path(table, split)

    return Plan(plan.snapshot_id, [plan_split(split, prepare) for split in plan.splits()])


def create_native_row_id_plan(table, plan):
    from pypaimon_rust.datafusion import RowIdPlan
    return RowIdPlan(native_plan(table, plan))


def python_groups(table, plan):
    from pypaimon.execution.native.read.split_adapter import from_native_split
    return [(start, end, from_native_split(table, split)) for start, end, split in plan.groups()]


class NativeRowIdPlan:
    """Transport Arrow row IDs to Core without reading or replanning files."""

    def __init__(self, table, plan, groups=None):
        from dataclasses import replace
        from pypaimon.execution.native.read.plan import _NativeSplits, captured_plan
        from pypaimon.write.row_id_plan import _mutation_plan
        self.table = table
        original = captured_plan(plan)
        self.plan = (replace(plan, _splits=_NativeSplits(table, original.without_row_selection()))
                     if original is not None else _mutation_plan(plan))
        self._native = create_native_row_id_plan(table, self.plan)
        if groups is not None:
            self.groups = groups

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
        from pypaimon.read.plan import Plan
        return Plan(_NativeSplits(self.table, self._native.plan()), self.snapshot_id, self._stats)

    def __getstate__(self):
        stats = self.plan.stats() if 'plan' in vars(self) else self._stats
        return dict(table=self.table, _native=self._native, _stats=stats)

    def route(self, row_ids):
        return self._native.route(row_ids)

    def route_by_bucket(self, row_ids):
        return self._native.route_by_bucket(row_ids)

    def select(self, row_ids):
        from pypaimon.execution.native.read.plan import _NativeSplits
        from pypaimon.read.plan import Plan
        # Workers can select groups without restoring the driver's full scan.
        original = self.plan if 'plan' in vars(self) else Plan([], self.snapshot_id, self._stats)
        return original._with_splits(_NativeSplits(self.table, self._native.select(row_ids)))

    def for_plan(self, plan, groups):
        return NativeRowIdPlan(self.table, plan, groups=groups)
