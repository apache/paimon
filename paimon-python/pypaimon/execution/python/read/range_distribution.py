#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

"""Group manifest splits into weighted, half-open key ranges."""

from bisect import bisect_right
from dataclasses import dataclass
from typing import Any

# Cap total re-read to this many full scans of the read bytes (see _bounded_ranges).
_REREAD_BUDGET = 2


def _cut_points(ranged_sides, num_ranges):
    """Pick ``num_ranges - 1`` cut values from row-count-weighted file boundaries."""
    points = []
    for ranged in ranged_sides:
        for split, lo, hi in ranged:
            if lo is None:
                continue
            rows = split.row_count
            points.append((lo, rows / 2.0))
            points.append((hi, rows / 2.0))
    if not points:
        return []
    points.sort(key=lambda p: p[0])
    total = sum(w for _, w in points)
    cuts, acc, k = [], 0.0, 1
    for value, weight in points:
        acc += weight
        if k >= num_ranges:
            break
        if acc >= total * k / num_ranges:
            if value > (cuts[-1] if cuts else points[0][0]):
                cuts.append(value)
                k += 1
    return cuts


def _span(lo, hi, cuts):
    if lo is None:
        return range(len(cuts) + 1)
    return range(bisect_right(cuts, lo), bisect_right(cuts, hi) + 1)


def _total_reads(l_ranged, r_ranged, ranges):
    cuts = [hi for _, hi in ranges[:-1]]
    return sum(split.file_size * len(_span(lo, hi, cuts))
               for side in (l_ranged, r_ranged) for split, lo, hi in side)


def _bounded_ranges(l_ranged, r_ranged, num_ranges):
    """Cut into ``num_ranges`` ranges, halving until total re-read <= _REREAD_BUDGET full
    scans of bytes, so poorly clustered input can't cost far more than one scan."""
    total_bytes = sum(s.file_size
                      for ranged in (l_ranged, r_ranged) for s, _, _ in ranged)
    budget = _REREAD_BUDGET * max(1, total_bytes)
    while True:
        ranges = _ranges_from_cuts(_cut_points((l_ranged, r_ranged), num_ranges))
        if num_ranges <= 1 or _total_reads(l_ranged, r_ranged, ranges) <= budget:
            return ranges
        num_ranges = max(1, num_ranges // 2)


def _ranges_from_cuts(cuts):
    # Half-open [lo, hi); None = unbounded end.
    bounds = [None] + cuts + [None]
    return [(bounds[i], bounds[i + 1]) for i in range(len(bounds) - 1)]


@dataclass(frozen=True)
class RangeGroup:
    lower: Any
    upper: Any
    left: list
    right: list


def group_by_range(left, right, count):
    ranges = _bounded_ranges(left, right, count)
    cuts = [hi for _, hi in ranges[:-1]]

    def distribute(splits):
        buckets = [[] for _ in ranges]
        for split, lo, hi in splits:
            for index in _span(lo, hi, cuts):
                buckets[index].append(split)
        return buckets

    return [RangeGroup(lo, hi, lhs, rhs)
            for (lo, hi), lhs, rhs in zip(ranges, distribute(left), distribute(right))]
