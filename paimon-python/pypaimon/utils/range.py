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

"""Range utilities for global index."""

from dataclasses import dataclass
from operator import index
from typing import List


@dataclass
class Range:
    """Represents a range [from_, to] inclusive."""

    from_: int
    to: int

    def __post_init__(self):
        _check_order(self.from_, self.to)

    def contains(self, value: int) -> bool:
        """Check if the range contains the given value."""
        return self.from_ <= value <= self.to

    def overlaps(self, other: 'Range') -> bool:
        """Check if this range overlaps with another range."""
        return Range.intersect(self.from_, self.to, other.from_, other.to)

    def exclude(self, ranges: List['Range']) -> List['Range']:
        """Subtract unordered, possibly overlapping ranges from this interval."""
        if not ranges:
            return [self]
        result = []
        start = self.from_
        for span in sorted(ranges, key=lambda r: r.from_):
            if span.from_ > self.to:
                break
            if span.from_ > start:
                result.append(Range(start, span.from_ - 1))
            start = max(start, span.to + 1)
            if start > self.to:
                break
        if start <= self.to:
            result.append(Range(start, self.to))
        return result

    @staticmethod
    def to_ranges(values: List[int]) -> List['Range']:
        """Group unordered, possibly repeated row IDs into sorted, non-overlapping ranges."""
        return Range._from_sorted(sorted(values))

    @staticmethod
    def _from_sorted(values):
        """Group sorted IDs in one pass, including bitmap iterators."""
        iterator = iter(values)
        start = end = next(iterator, None)
        if start is None:
            return []
        result = []
        for value in iterator:
            if value > end + 1:
                result.append(Range(start, end))
                start = value
            end = value
        result.append(Range(start, end))
        return result

    @staticmethod
    def intersect(start1: int, end1: int, start2: int, end2: int) -> bool:
        """Check if two ranges intersect."""
        return not (end1 < start2 or end2 < start1)

    def count(self) -> int:
        """Return the number of elements in the range."""
        return self.to - self.from_ + 1

    @staticmethod
    def and_(ranges1: List['Range'], ranges2: List['Range']) -> List['Range']:
        """Intersect two lists in ascending range order."""
        if not ranges1 or not ranges2:
            return []
        left = sorted(ranges1, key=lambda r: r.from_)
        right = sorted(ranges2, key=lambda r: r.from_)
        result = []
        i = j = 0
        while i < len(left) and j < len(right):
            a, b = left[i], right[j]
            start, end = max(a.from_, b.from_), min(a.to, b.to)
            if start <= end:
                result.append(Range(start, end))
            if a.to <= b.to:
                i += 1
            if b.to <= a.to:
                j += 1
        return result

    @staticmethod
    def merge_sorted_as_possible(ranges: List['Range']) -> List['Range']:
        return Range.sort_and_merge_overlap(ranges)

    @staticmethod
    def sort_and_merge_overlap(ranges: List['Range'], merge: bool = True, adjacent: bool = True) -> List['Range']:
        """
        Sort ranges and optionally merge overlapping ones.
        """
        if not ranges:
            return []

        sorted_ranges = sorted(ranges, key=lambda r: r.from_)

        if not merge:
            return sorted_ranges

        adjacent_value = 1 if adjacent else 0
        result = [sorted_ranges[0]]
        for r in sorted_ranges[1:]:
            last = result[-1]
            if r.from_ <= last.to + adjacent_value:
                # Merge with last range
                result[-1] = Range(last.from_, max(last.to, r.to))
            else:
                result.append(r)

        return result

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Range):
            return False
        return self.from_ == other.from_ and self.to == other.to

    def __hash__(self) -> int:
        return hash((self.from_, self.to))

    def __repr__(self) -> str:
        return f"Range({self.from_}, {self.to})"


def _check_order(start, end):
    if start > end:
        raise ValueError(f"Invalid range: from ({start}) > to ({end})")


def row_id_bounds(value):
    """Capture inclusive int64 endpoints, including edits to a mutable Range."""
    start, end = (value.from_, value.to) if isinstance(value, Range) else value
    start, end = index(start), index(end)
    _check_order(start, end)
    if start < -(1 << 63) or end >= 1 << 63:
        raise OverflowError("Row IDs must fit in int64")
    return start, end
