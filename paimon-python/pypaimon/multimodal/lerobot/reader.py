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

import os

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.read.query_auth_split import QueryAuthSplit
from pypaimon.snapshot.time_travel_util import TimeTravelUtil


class _PaimonTableFrameReader:
    """Read logical frame rows from one indexed Paimon table."""

    def __init__(self, frames_table, *, columns, row_group_cache=None, require_index=False):
        self._row_group_cache = row_group_cache
        self._require_index = require_index
        self._table, self.snapshot_id, splits = _indexed_read_table(
            frames_table, columns)
        from pypaimon.read.read_dispatch import configure_indexed_read
        self._table = configure_indexed_read(self._table)
        snapshot = TimeTravelUtil.resolve_snapshot(self._table)
        if snapshot is None or snapshot.id != self.snapshot_id:
            raise ValueError("LeRobot frame snapshot changed after planning.")
        self._table = self._table._copy_with_snapshot(snapshot)
        self.num_rows = snapshot.next_row_id
        self.file_io = self._table.file_io
        self._locator = _FrameLocator(
            self._table, snapshot, splits, projection=columns)

    def read_indices(self, indices, columns):
        return self._read_predicate(
            _index_predicate(self._table, indices), columns, indices=indices)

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

    def _read_predicate(self, predicate, columns, indices=None):
        builder = self._table.new_read_builder().with_projection(columns)
        from pypaimon.read.read_dispatch import plan_indexed_read
        builder.with_filter(predicate)
        plan = plan_indexed_read(builder.new_scan())
        if plan is not None and self._require_index:
            from pypaimon.globalindex.indexed_split import IndexedSplit
            if any(not isinstance(split.split if isinstance(split, QueryAuthSplit) else split, IndexedSplit)
                   for split in plan.splits()):
                plan = None
        if plan is not None:
            splits = plan.splits()
        else:
            builder = self._table.new_read_builder().with_projection(columns)
            splits, needs_filter = (
                self._locator.locate(indices) if indices is not None
                else self._locator.locate_predicate(predicate))
            if needs_filter:
                builder = builder.with_filter(predicate)
        read = builder.new_read()
        read._parquet_row_group_cache = self._row_group_cache
        return read.to_arrow(splits)

    def close(self):
        self._locator.close()
        self._row_group_cache = None


class _FrameLocator:
    """Locate LeRobot frame rows in one fixed Paimon snapshot."""

    def __init__(self, table, snapshot, splits, *, projection):
        self._table = table
        self._snapshot = snapshot
        self._projection = list(projection)
        self._scanner = None
        self._scanner_initialized = False
        self._process_id = os.getpid()
        self._set_splits(splits)

    def _set_splits(self, splits):
        from pypaimon.read.datasource.torch_dataset import (
            SplitRangeIndex,
            row_ranges_for_split,
        )

        self._splits = splits
        self._split_ranges = [
            row_ranges_for_split(split) for split in splits
        ]
        self._split_range_index = SplitRangeIndex(self._split_ranges)

    def locate(self, indices):
        return self.locate_predicate(_index_predicate(self._table, indices))

    def locate_predicate(self, predicate):
        """Return narrowed splits and whether rows still need filtering."""
        self._ensure_process()
        try:
            scanner = self._index_scanner(predicate)
        except Exception as error:
            raise RuntimeError(
                "Failed to open the Paimon global index for LeRobot frame "
                "lookups.") from error
        if scanner is None:
            raise RuntimeError(
                "PaimonLeRobotDataset requires a readable global index on "
                "the frame 'index' column.")
        try:
            evaluation = scanner.scan_with_coverage(predicate)
            if evaluation is None:
                raise RuntimeError(
                    "The Paimon global index could not evaluate the LeRobot "
                    "frame index predicate.")
            unindexed = scanner.unindexed_ranges(
                predicate,
                search_mode=self._table.options.scalar_scan_search_mode(),
                contributing_field_ids=evaluation.contributing_field_ids,
            )
            ranges = evaluation.result.results().to_range_list() + unindexed
            from pypaimon.read.datasource.torch_dataset import (
                select_indexed_splits,
            )
            from pypaimon.utils.range import Range
            return select_indexed_splits(
                self._splits,
                self._split_ranges,
                self._split_range_index,
                Range.sort_and_merge_overlap(ranges, True),
            ), bool(unindexed) or not evaluation.result.is_exact()
        except RuntimeError:
            raise
        except Exception as error:
            raise RuntimeError(
                "Failed to query the Paimon global index for LeRobot "
                "frames.") from error

    def _ensure_process(self):
        process_id = os.getpid()
        if process_id == self._process_id:
            return
        self._scanner = None
        self._scanner_initialized = False
        splits = self._splits
        if splits is None:
            splits = self._table.new_read_builder().with_projection(
                self._projection).new_scan().plan().splits()
        self._set_splits(splits)
        self._process_id = process_id

    def _index_scanner(self, predicate):
        if not self._scanner_initialized:
            from pypaimon.globalindex.index_dispatch import create_python_scalar_index_scanner
            self._scanner = create_python_scalar_index_scanner(
                self._table,
                predicate=predicate,
                snapshot=self._snapshot,
            )
            self._scanner_initialized = True
        return self._scanner

    def close(self):
        scanner = self._scanner
        self._scanner = None
        self._scanner_initialized = False
        if scanner is not None and self._process_id == os.getpid():
            scanner.close()

    def __getstate__(self):
        state = self.__dict__.copy()
        state["_scanner"] = None
        state["_scanner_initialized"] = False
        state["_process_id"] = None
        state["_split_ranges"] = None
        state["_split_range_index"] = None
        if (self._table.options.native_read_enabled()
                or self._table.options.native_plan_enabled()):
            # Native reads do not need fallback splits in the worker payload.
            state["_splits"] = None
        return state

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


def _indexed_read_table(raw_table, projection):
    read_table = raw_table.copy({
        CoreOptions.BLOB_AS_DESCRIPTOR.key(): "true"
    })
    snapshot = TimeTravelUtil.resolve_snapshot(read_table)
    if snapshot is None:
        raise ValueError("Paimon LeRobot frames table has no snapshot.")
    read_table = read_table._copy_with_snapshot(snapshot)
    plan = read_table.new_read_builder().with_projection(
        projection).new_scan().plan()
    splits = plan.splits()
    if any(
            isinstance(split, QueryAuthSplit)
            and (
                getattr(split.auth_result, "filter", None)
                or getattr(split.auth_result, "column_masking", None)
            )
            for split in splits):
        raise ValueError(
            "PaimonLeRobotDataset does not support query authorization "
            "filters or column masking.")
    if plan.snapshot_id is None:
        raise ValueError("Paimon LeRobot frames table has no snapshot.")
    return read_table, plan.snapshot_id, splits


def _index_predicate(table, indices):
    return table.new_read_builder().new_predicate_builder().is_in(
        "index", indices)
