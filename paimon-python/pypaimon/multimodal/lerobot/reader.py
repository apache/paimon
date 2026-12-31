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

"""Indexed frame-row reader used by :class:`PaimonDatasetReader`."""

from pypaimon.table.source.plan import plan_snapshot_id, policy_splits
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.table.source.query_auth_split import QueryAuthSplit, split_auth
from pypaimon.table.source.split import is_native_split


_MISSING_FRAME_INDEX = (
    "PaimonLeRobotDataset requires a readable global index on the frame 'index' column.")


class _PaimonTableFrameReader:
    """Read logical frame rows from one indexed Paimon table."""

    def __init__(self, frames_table, *, columns, require_index=False):
        self._require_index = require_index
        self._table, snapshot, plan = _indexed_read_table(frames_table, columns)
        self.snapshot_id = snapshot.id
        self.num_rows = snapshot.next_row_id
        self.file_io = self._table.file_io
        self._locator = self._table._read_builder_type.frame_locator(self._table, snapshot, plan)

    def read_indices(self, indices, columns):
        return self._read_predicate(
            _index_predicate(self._table, indices), columns)

    def read_keys(self, keys, columns):
        """Read source-local frame keys without scanning whole datasets."""
        from pypaimon.common.predicate_builder import PredicateBuilder

        by_dataset = {}
        for dataset_id, index in keys:
            by_dataset.setdefault(dataset_id, []).append(index)
        builder = self._table.new_read_builder().new_predicate_builder()
        predicate = PredicateBuilder.or_predicates([
            PredicateBuilder.and_predicates([
                builder.equal("dataset_id", dataset_id),
                builder.is_in("index", indices),
            ])
            for dataset_id, indices in by_dataset.items()
        ])
        projection = list(columns)
        for name in ("dataset_id", "index"):
            if name not in projection:
                projection.append(name)
        return self._read_predicate(predicate, projection)

    def _read_predicate(self, predicate, columns):
        builder = self._table.new_read_builder().with_projection(columns)
        if self._locator is not None:
            return self._locator.read(builder, predicate, self._require_index)
        builder = builder.with_filter(predicate)
        plan = builder.new_scan().plan()
        if self._require_index:
            from pypaimon.table.source.indexed_split import IndexedSplit
            if any(split.row_ranges() is None if is_native_split(split) else
                   not isinstance(split.split if isinstance(split, QueryAuthSplit) else split, IndexedSplit)
                   for split in plan.splits()):
                raise RuntimeError(_MISSING_FRAME_INDEX)
        return builder.new_read().to_arrow(plan)

    def close(self):
        if self._locator is not None:
            self._locator.close()


def _indexed_read_table(raw_table, projection):
    read_table = raw_table.copy({
        CoreOptions.BLOB_AS_DESCRIPTOR.key(): "true"
    })
    snapshot = read_table.resolve_snapshot()
    if snapshot is None:
        raise ValueError("Paimon LeRobot frames table has no snapshot.")
    read_table = read_table.copy_with_snapshot(snapshot)
    plan = read_table.new_read_builder().with_projection(
        projection).new_scan().plan()
    policies = policy_splits(plan, read_table)
    if any(auth and (auth.filter or auth.column_masking) for auth in map(split_auth, policies)):
        raise ValueError(
            "PaimonLeRobotDataset does not support query authorization "
            "filters or column masking.")
    snapshot_id = plan_snapshot_id(plan)
    if snapshot_id is None:
        raise ValueError("Paimon LeRobot frames table has no snapshot.")
    if snapshot_id != snapshot.id:
        raise ValueError("LeRobot frame snapshot changed after planning.")
    return read_table, snapshot, plan


def _index_predicate(table, indices):
    return table.new_read_builder().new_predicate_builder().is_in(
        "index", indices)
