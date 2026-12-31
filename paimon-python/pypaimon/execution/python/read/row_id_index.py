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

"""Subset captured Python splits by absolute row ID."""

import bisect
from itertools import accumulate
from typing import List

import pyarrow as pa

from pypaimon.execution.python.common import cached_property
from pypaimon.execution.python.read.scan_distribution import normalize_file_slices
from pypaimon.table.source.indexed_split import IndexedSplit, split_selections
from pypaimon.table.source.query_auth_split import QueryAuthSplit
from pypaimon.table.source.split import DataSplit, Split
from pypaimon.utils.range import Range


class SplitRangeIndex:

    def __init__(self, ranges_by_split):
        self.intervals = sorted(
            (row_range.from_, row_range.to, split_index)
            for split_index, ranges in enumerate(ranges_by_split)
            for row_range in ranges
        )
        self.starts = [interval[0] for interval in self.intervals]
        self.max_ends = []
        max_end = -1
        for _, end, _ in self.intervals:
            max_end = max(max_end, end)
            self.max_ends.append(max_end)

    def find(self, ranges):
        split_indices = set()
        for row_range in ranges:
            right = bisect.bisect_right(self.starts, row_range.to)
            left = bisect.bisect_left(
                self.max_ends, row_range.from_, 0, right)
            for position in range(left, right):
                _, end, split_index = self.intervals[position]
                if end >= row_range.from_:
                    split_indices.add(split_index)
        return sorted(split_indices)


def row_ranges_for_split(split) -> List[Range]:
    """Return the merged global row-ID ranges covered by ``split``."""
    if isinstance(split, QueryAuthSplit):
        split = split.split
    if isinstance(split, IndexedSplit):
        ranges = split.row_ranges()
    else:
        ranges = [
            data_file.row_id_range()
            for data_file in split.files
            if data_file.first_row_id is not None
        ]
    return Range.sort_and_merge_overlap(ranges, True)


def select_indexed_splits(
        splits, split_ranges, split_range_index, ranges) -> List[Split]:
    """Return ``IndexedSplit``s restricting ``splits`` to ``ranges``.

    Row ranges reach the format readers through ``IndexedSplit``, which lets a
    data-evolution read skip files and row blocks that no requested row ID
    touches. Authorization wrappers are preserved.
    """
    selected = []
    for split_index in split_range_index.find(ranges):
        original = splits[split_index]
        auth_result = None
        split = original
        if isinstance(split, QueryAuthSplit):
            auth_result = split.auth_result
            split = split.split

        if isinstance(split, IndexedSplit):
            split = split.data_split()
        allowed = Range.and_(ranges, split_ranges[split_index])
        if not allowed:
            continue

        indexed = IndexedSplit(split, allowed)
        selected.append(
            QueryAuthSplit(indexed, auth_result)
            if auth_result is not None else indexed
        )
    return selected


class PythonRowIdReadIndex:
    def __init__(self, splits):
        self.splits = []
        self._supports_lookup = True
        for split in splits:
            # Normalization drops scores. Check the original selectors first.
            base, selectors = split_selections(split)
            tracked = all(not f.row_count or f.first_row_id is not None for f in base.files)
            if (not tracked or not isinstance(base, DataSplit)
                    or any(isinstance(s, IndexedSplit) and s.scores() is not None for s in selectors)):
                self._supports_lookup = False
            self.splits.append(normalize_file_slices(split, True) if tracked else split)
        self.ranges = [row_ranges_for_split(split) for split in self.splits]
        self.index = SplitRangeIndex(self.ranges)

    def supports_lookup(self):
        return self._supports_lookup

    def __contains__(self, row_id):
        pos = bisect.bisect_right(self.index.starts, row_id) - 1
        return pos >= 0 and row_id <= self.index.max_ends[pos]

    @cached_property
    def _positions(self):
        if not self.supports_lookup():
            return None
        for split in self.splits:
            if any(file is not None for file in split.data_deletion_files or ()):
                return None
        ranges = [item for group in self.ranges for item in group]
        merged = Range.sort_and_merge_overlap(ranges, True)
        if sum(r.count() for r in ranges) == sum(r.count() for r in merged):
            return ranges, list(accumulate(r.count() for r in ranges))
        return None

    def position_count(self):
        if self._positions is None:
            return None
        _, ends = self._positions
        return ends[-1] if ends else 0

    def row_ids_at(self, indices):
        if self._positions is None:
            raise IndexError("No unique row IDs for overlapping ranges")
        ranges, ends = self._positions
        row_ids = []
        for index in indices:
            range_index = bisect.bisect_right(ends, index)
            previous_end = ends[range_index - 1] if range_index else 0
            row_ids.append(ranges[range_index].from_ + index - previous_end)
        return row_ids

    @staticmethod
    def take_indices(found, requested):
        import pyarrow.compute as pc
        if found.null_count:
            raise RuntimeError("Null row id in row selection")
        if pc.count_distinct(found).as_py() != len(found):
            raise RuntimeError("Duplicate row id in row selection")
        requested = pa.array(requested, type=pa.int64())
        indices = pc.index_in(requested, value_set=found)
        if indices.null_count:
            missing = requested.filter(indices.is_null()).to_pylist()
            raise KeyError("Row IDs not found: %s" % list(dict.fromkeys(missing)))
        return indices

    def select(self, row_ids, *, exact=False):
        # Older PyArrow scalars do not implement int().
        ids = row_ids.to_pylist() if isinstance(row_ids, (pa.Array, pa.ChunkedArray)) else [int(i) for i in row_ids]
        if exact:
            for row_id in ids:
                if row_id < 0 or row_id not in self:
                    raise KeyError("Row ID outside Dataset: %s" % row_id)
        ranges = Range.to_ranges(ids)
        return select_indexed_splits(self.splits, self.ranges, self.index, ranges)
