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
    from pypaimon_rust.datafusion import Plan, Split
    from pypaimon.read.split import is_native_split
    from pypaimon.read.split_serializer import serialize_split_v1

    captured = plan._captured_plan()
    if captured is not None:
        return captured

    splits = []
    schema = None
    for split in plan.splits():
        if not is_native_split(split):
            if schema is None:
                schema = table._native_table().schema()
            data = serialize_split_v1(_with_bucket_path(table, split))
            split = Split.deserialize(data, schema=schema)
        splits.append(split)
    return Plan(plan.snapshot_id, splits)


def create_native_row_id_plan(table, plan):
    from pypaimon_rust.datafusion import RowIdPlan
    return NativeRowIdPlan(plan, RowIdPlan(native_plan(table, plan)))


class NativeRowIdPlan:
    """Transport Arrow row IDs to Core without reading or replanning files."""

    def __init__(self, plan, native):
        self._native = native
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
        return self._native.groups()

    @cached_property
    def plan(self):
        from pypaimon.execution.native.read.plan import _NativeSplits
        return replace(self._template, _splits=_NativeSplits(self._native.plan()))

    def __getstate__(self):
        return dict(_native=self._native, _template=self._template)

    def route(self, row_ids):
        return self._native.route(row_ids)

    def route_by_bucket(self, row_ids):
        return self._native.route_by_bucket(row_ids)

    def select(self, row_ids):
        from pypaimon.execution.native.read.plan import _NativeSplits
        # Workers can select groups without restoring the driver's full scan.
        return self._template._with_splits(_NativeSplits(self._native.select(row_ids)))

    def for_first_row_id(self, first_row_id):
        group = self._native.for_first_row_id(first_row_id)
        return NativeRowIdPlan(self._template._with_splits([]), group)

    def for_split(self, split):
        from pypaimon.execution.native.read.split_adapter import plan_split
        group = self._native.for_split(plan_split(split))
        return NativeRowIdPlan(self._template._with_splits([]), group)

    def for_group(self, index):
        return NativeRowIdPlan(self._template._with_splits([]), self._native.for_group(index))
