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

from pypaimon.table.source.query_auth_split import QueryAuthSplit
from pypaimon.table.source.split import PlannedSplit, _SelectedSplit, is_native_split
from pypaimon.utils.range import Range


class IndexedSplit(_SelectedSplit):

    def __init__(
        self,
        data_split: PlannedSplit,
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
        # Nested selections need the table to resolve their intersection.
        if has_nested_selection(self):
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
            self._split == other._split
            and self._row_ranges == other._row_ranges
            and self._scores == other._scores
        )

    def __hash__(self):
        scores_hash = tuple(self._scores) if self._scores else None
        return hash((
            self._split,
            tuple(self._row_ranges),
            scores_hash,
        ))

    def __repr__(self):
        return (f"IndexedSplit(data_split={self._split}, "
                f"row_ranges={self._row_ranges}, scores={self._scores})")


def has_nested_selection(split):
    if isinstance(split, QueryAuthSplit):
        split = split.split
    if not isinstance(split, _SelectedSplit):
        return False
    inner = split.data_split()
    # The native leaf can carry its own row ranges and authorization.
    return isinstance(inner, (_SelectedSplit, QueryAuthSplit)) or is_native_split(inner)


def split_selections(split):
    """Separate selectors from the physical split, keeping authorization on the latter."""
    selectors = []

    def physical(value):
        while isinstance(value, _SelectedSplit):
            selectors.append(value)
            value = value.data_split()
        if isinstance(value, QueryAuthSplit):
            return QueryAuthSplit(physical(value.split), value.auth_result)
        return value

    return physical(split), selectors
