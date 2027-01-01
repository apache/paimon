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

import os

from pypaimon.multimodal.lerobot.reader import _FRAME_AUTH_ERROR, _MISSING_FRAME_INDEX


def frame_reader(table, snapshot, columns):
    from pypaimon.table.source.query_auth_split import split_auth
    plan = table.new_read_builder().with_projection(columns).new_scan().plan()
    splits = plan.splits()
    if any(auth and (auth.filter or auth.column_masking) for auth in map(split_auth, splits)):
        raise ValueError(_FRAME_AUTH_ERROR)
    if plan.snapshot_id != snapshot.id:
        raise ValueError("LeRobot frame snapshot changed after planning.")
    return _FrameLocator(table, snapshot, splits)


class _FrameLocator:
    """Locate LeRobot frame rows in one fixed Paimon snapshot."""

    def __init__(self, table, snapshot, splits):
        self._table = table
        self._snapshot = snapshot
        self._scanner = None
        self._scanner_initialized = False
        self._process_id = os.getpid()
        self._set_splits(splits)

    def _set_splits(self, splits):
        self._cache = None
        from pypaimon.execution.python.read.row_id_index import (
            SplitRangeIndex,
            row_ranges_for_split,
        )

        self._splits = splits
        self._split_ranges = [
            row_ranges_for_split(split) for split in splits
        ]
        self._split_range_index = SplitRangeIndex(self._split_ranges)

    def read(self, builder, predicate, cache_groups):
        splits, needs_filter = self.locate_predicate(predicate)
        if needs_filter:
            builder = builder.with_filter(predicate)
        read = builder.new_read()
        if cache_groups:
            from pypaimon.execution.python.read.reader.format_pyarrow_reader import _DecodedRowGroupCache
            if self._cache is None:
                self._cache = _DecodedRowGroupCache(64 * 1024 * 1024)
            read._execution._parquet_row_group_cache = self._cache
        return read.to_arrow(splits)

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
            raise RuntimeError(_MISSING_FRAME_INDEX)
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
            from pypaimon.execution.python.read.row_id_index import (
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
        self._set_splits(self._splits)
        self._process_id = process_id

    def _index_scanner(self, predicate):
        if not self._scanner_initialized:
            from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
                DataEvolutionGlobalIndexScanner,
            )
            self._scanner = DataEvolutionGlobalIndexScanner.create(
                self._table,
                predicate=predicate,
                snapshot=self._snapshot,
            )
            self._scanner_initialized = True
        return self._scanner

    def close(self):
        self._cache = None
        scanner = self._scanner
        self._scanner = None
        self._scanner_initialized = False
        if scanner is not None and self._process_id == os.getpid():
            scanner.close()

    def __getstate__(self):
        state = self.__dict__.copy()
        state["_scanner"] = None
        state["_cache"] = None
        state["_scanner_initialized"] = False
        state["_process_id"] = None
        state["_split_ranges"] = None
        state["_split_range_index"] = None
        return state

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass
