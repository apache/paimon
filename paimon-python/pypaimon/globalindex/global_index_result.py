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

from abc import ABC, abstractmethod
from typing import List

from pypaimon.utils.roaring_bitmap import RoaringBitmap64
from pypaimon.utils.range import Range


class GlobalIndexResult(ABC):
    """Global index result represents row ids as a compressed bitmap."""

    @abstractmethod
    def results(self) -> RoaringBitmap64:
        """Returns the bitmap representing row ids."""
        pass

    def is_exact(self) -> bool:
        """Whether these row ids are matches rather than a candidate superset."""
        return True

    def _candidate_rows(self):
        return None if self.is_exact() else self.results()

    def has_partial_candidates(self) -> bool:
        return False

    def offset(self, start_offset: int) -> 'GlobalIndexResult':
        """Returns a new result with row IDs offset by the given amount."""
        if start_offset == 0:
            return self
        shifted = self._offset_bitmap(self.results(), start_offset)
        candidates = self._candidate_rows()
        if candidates is not None:
            candidates = shifted if candidates is self.results() else self._offset_bitmap(candidates, start_offset)
        return SimpleGlobalIndexResult(shifted, candidates=candidates)

    @staticmethod
    def _offset_bitmap(bitmap, start_offset):
        offset_bitmap = RoaringBitmap64()
        # An exact local domain [0, n) can be shifted in one range operation.
        # Avoid iterating through every matching row in a fully covered shard.
        count = bitmap.cardinality()
        if count and bitmap.max() == count - 1 and 0 <= start_offset < (1 << 64) - count:
            offset_bitmap.add_range(start_offset, start_offset + count - 1)
        else:
            for row_id in bitmap:
                offset_bitmap.add(row_id + start_offset)
        return offset_bitmap

    def and_(self, other: 'GlobalIndexResult') -> 'GlobalIndexResult':
        """Returns the intersection of this result and the other result."""
        rows = RoaringBitmap64.and_(self.results(), other.results())
        return SimpleGlobalIndexResult(rows, candidates=self._union_candidates(other))

    def or_(self, other: 'GlobalIndexResult') -> 'GlobalIndexResult':
        """Returns the union of this result and the other result."""
        rows = RoaringBitmap64.or_(self.results(), other.results())
        return SimpleGlobalIndexResult(rows, candidates=self._union_candidates(other))

    def _union_candidates(self, other):
        # Keep candidate coverage for every nonempty branch. A sibling OR
        # can add hits on a BTree shard excluded by an earlier conjunction.
        left, right = self._candidate_rows(), other._candidate_rows()
        if left is None:
            return right
        if right is None:
            return left
        return RoaringBitmap64.or_(left, right)

    def is_empty(self) -> bool:
        """Check if the result is empty."""
        return self.results().is_empty()

    @staticmethod
    def create_empty() -> 'GlobalIndexResult':
        """Returns an empty GlobalIndexResult."""
        return SimpleGlobalIndexResult(RoaringBitmap64())

    @staticmethod
    def create(bitmap: RoaringBitmap64, is_exact: bool = True) -> 'GlobalIndexResult':
        """Returns a new GlobalIndexResult wrapping the given bitmap."""
        return SimpleGlobalIndexResult(bitmap, is_exact)

    @staticmethod
    def from_range(range_: Range) -> 'GlobalIndexResult':
        """Returns a new GlobalIndexResult from Range."""
        result = RoaringBitmap64()
        result.add_range(range_.from_, range_.to)
        return SimpleGlobalIndexResult(result)

    @staticmethod
    def from_ranges(ranges: List[Range]) -> 'GlobalIndexResult':
        """Returns a new GlobalIndexResult from multiple Ranges."""
        result = RoaringBitmap64()
        for r in ranges:
            result.add_range(r.from_, r.to)
        return SimpleGlobalIndexResult(result)


class SimpleGlobalIndexResult(GlobalIndexResult):

    def __init__(self, result: RoaringBitmap64, is_exact: bool = True, *, candidates=None):
        self._result = result
        self._candidates = candidates if is_exact else result

    def _candidate_rows(self):
        return None if self.is_empty() else self._candidates

    def _candidate_count(self):
        if self._candidates is None:
            return 0
        if self._candidates is self._result:
            return len(self._result)
        return self._result.intersection_cardinality(self._candidates)

    def has_partial_candidates(self) -> bool:
        return 0 < self._candidate_count() < len(self._result)

    def is_exact(self) -> bool:
        return self._candidate_count() == 0

    def results(self) -> RoaringBitmap64:
        return self._result
