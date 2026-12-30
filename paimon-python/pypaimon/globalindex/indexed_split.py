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
from pypaimon.read.split import Split, _SelectedSplit
from pypaimon.utils.range import Range


class IndexedSplit(_SelectedSplit):

    def __init__(
        self,
        data_split: 'Split',
        row_ranges: List['Range'],
        scores: Optional[List[float]] = None,
    ):
        super().__init__(data_split)
        self._row_ranges = row_ranges
        self._scores = scores

    def row_ranges(self) -> List['Range']:
        """Return ranges in the coordinate system of the read path."""
        return self._row_ranges

    def scores(self) -> Optional[List[float]]:
        """Return the scores for each row ID, or None if not available."""
        return self._scores

    @property
    def row_count(self) -> int:
        return sum(r.count() for r in self._row_ranges)

    def merged_row_count(self):
        # A file slice and an index can use different coordinates.
        if isinstance(self._data_split, SlicedSplit):
            return None
        # The selected ranges can overlap deletions. Their intersection is unknown.
        if any(file is not None for file in self.data_deletion_files or ()):
            return None
        return self.row_count

    def contains_row_id(self, row_id: int) -> bool:
        """Check if the given row ID is in the row ranges."""
        return any(r.contains(row_id) for r in self._row_ranges)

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


def normalize_file_slices(split, ranges_use_row_ids):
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
        base = normalize_file_slices(split.split, ranges_use_row_ids)
        return split if base is split.split else QueryAuthSplit(base, split.auth_result)
    if isinstance(split, IndexedSplit):
        base = normalize_file_slices(split.data_split(), ranges_use_row_ids)
        return split if base is split.data_split() else select_rows(base, split.row_ranges())
    if not isinstance(split, SlicedSplit):
        return split
    if ranges_use_row_ids is None:
        raise ValueError('File-slice conversion requires the reader row-tracking mode')
    return select_rows(normalize_file_slices(split.data_split(), ranges_use_row_ids),
                       split.to_row_ranges(ranges_use_row_ids))
