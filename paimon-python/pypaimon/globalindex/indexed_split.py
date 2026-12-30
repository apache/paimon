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

"""IndexedSplit wraps a Split with row ranges and optional scores.

Ranges use the coordinate system of the table read path: stable row IDs for
row-tracked tables and split-local physical positions for tables without row
tracking.
"""

from typing import List, Optional

from pypaimon.read.query_auth_split import QueryAuthSplit
from pypaimon.read.sliced_split import SlicedSplit
from pypaimon.read.split import Split
from pypaimon.utils.range import Range


def scores_for_ranges(score_getter, row_ranges):
    """Scores follow row-id order, as in Java IndexedSplit, not relevance order."""
    scores = []
    for row_range in row_ranges:
        for row_id in range(row_range.from_, row_range.to + 1):
            score = score_getter(row_id)
            if score is None:
                raise ValueError("Missing score for selected row id %s" % row_id)
            scores.append(score)
    return scores


class IndexedSplit(Split):

    def __init__(
        self,
        data_split: 'Split',
        row_ranges: List['Range'],
        scores: Optional[List[float]] = None,
    ):
        self._data_split = data_split
        self._row_ranges = row_ranges
        self._scores = scores

    def data_split(self) -> 'Split':
        """Return the underlying data split."""
        return self._data_split

    def row_ranges(self) -> List['Range']:
        """Return ranges in the coordinate system of the read path."""
        return self._row_ranges

    def scores(self) -> Optional[List[float]]:
        """Return the scores for each row ID, or None if not available."""
        return self._scores

    # Implement SplitBase abstract methods

    @property
    def files(self) -> List['DataFileMeta']:
        """Delegate to data_split."""
        return self._data_split.files

    @property
    def partition(self) -> 'GenericRow':
        """Delegate to data_split."""
        return self._data_split.partition

    @property
    def bucket(self) -> int:
        """Delegate to data_split."""
        return self._data_split.bucket

    @property
    def row_count(self) -> int:
        """
        Return the total row count based on row_ranges.

        Following Java's IndexedSplit.rowCount():
        rowRanges.stream().mapToLong(r -> r.to - r.from + 1).sum()
        """
        return sum(r.count() for r in self._row_ranges)

    def merged_row_count(self):
        # A file slice and an index can use different coordinates.
        if isinstance(self._data_split, SlicedSplit):
            return None
        # The selected ranges can overlap deletions. Their intersection is unknown.
        if any(file is not None for file in self.data_deletion_files or ()):
            return None
        return self.row_count

    # Delegate other properties to data_split

    @property
    def file_paths(self):
        """Delegate to data_split."""
        return self._data_split.file_paths

    @property
    def file_size(self):
        """Delegate to data_split."""
        return self._data_split.file_size

    @property
    def is_streaming(self):
        return getattr(self._data_split, 'is_streaming', False)

    @property
    def raw_convertible(self):
        """Delegate to data_split."""
        return self._data_split.raw_convertible

    @property
    def data_deletion_files(self):
        """Delegate to data_split."""
        return self._data_split.data_deletion_files

    @property
    def snapshot_id(self):
        """Delegate to data_split."""
        return self._data_split.snapshot_id

    def contains_row_id(self, row_id: int) -> bool:
        """Check if the given row ID is in the row ranges."""
        for r in self._row_ranges:
            if r.contains(row_id):
                return True
        return False

    def get_score(self, row_id: int) -> Optional[float]:
        """
        Get the score for a given row ID.

        Returns None if scores are not available or row_id not found.
        """
        if self._scores is None:
            return None

        # Calculate the index into scores array
        index = 0
        for r in self._row_ranges:
            if r.contains(row_id):
                return self._scores[index + (row_id - r.from_)]
            index += r.count()

        return None

    def __eq__(self, other):
        if not isinstance(other, IndexedSplit):
            return False
        return (
            self._data_split == other._data_split
            and self._row_ranges == other._row_ranges
            and self._scores == other._scores
        )

    def __hash__(self):
        scores_hash = tuple(self._scores) if self._scores else None
        return hash((
            id(self._data_split),
            tuple(self._row_ranges),
            scores_hash,
        ))

    def __repr__(self):
        return (f"IndexedSplit(data_split={self._data_split}, "
                f"row_ranges={self._row_ranges}, scores={self._scores})")


def has_indexed_slice(split):
    """Does this read need to intersect file-local slices and index ranges?"""
    if isinstance(split, QueryAuthSplit):
        split = split.split
    return ((isinstance(split, SlicedSplit) and isinstance(split.data_split(), IndexedSplit))
            or (isinstance(split, IndexedSplit) and isinstance(split.data_split(), SlicedSplit)))


def normalize_file_slices(split, ranges_use_row_ids=None, *, table=None):
    """Intersect file slices and index ranges for physical reads and row counts.

    Scores belong to the original index result. Readers only need its ranges.
    """
    def select_rows(base, ranges):
        if isinstance(base, QueryAuthSplit):
            return QueryAuthSplit(select_rows(base.split, ranges), base.auth_result)
        if isinstance(base, IndexedSplit):
            return select_rows(base.data_split(), Range.and_(base.row_ranges(), ranges))
        return IndexedSplit(base, ranges)

    if isinstance(split, QueryAuthSplit):
        base = normalize_file_slices(split.split, ranges_use_row_ids, table=table)
        return split if base is split.split else QueryAuthSplit(base, split.auth_result)
    if isinstance(split, IndexedSplit):
        base = normalize_file_slices(split.data_split(), ranges_use_row_ids, table=table)
        return split if base is split.data_split() else select_rows(base, split.row_ranges())
    if not isinstance(split, SlicedSplit):
        return split
    if ranges_use_row_ids is None and table is not None:
        from pypaimon.common.options.core_options import CoreOptions
        ranges_use_row_ids = (table.options.get(CoreOptions.ROW_TRACKING_ENABLED)
                              or table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED))
    if ranges_use_row_ids is None:
        raise ValueError('File-slice conversion requires the reader row-tracking mode')
    return select_rows(normalize_file_slices(split.data_split(), ranges_use_row_ids),
                       split.to_row_ranges(ranges_use_row_ids))
