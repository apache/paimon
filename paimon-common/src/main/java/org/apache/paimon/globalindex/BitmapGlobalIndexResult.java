/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.globalindex;

import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** A plain bitmap with no additional scoring or ordering semantics. */
interface BitmapGlobalIndexResult extends GlobalIndexResult {

    /** Add this result to an accumulator owned by the union, leaving this bitmap unchanged. */
    default void addTo(RoaringNavigableMap64 union) {
        union.or(results());
    }

    /** Defer cheap shifts until the union can add the range directly to its accumulator. */
    default GlobalIndexResult offsetForUnion(long offset) {
        RoaringNavigableMap64 rows = results();
        if (rows.isEmpty()) {
            return this;
        }
        // Keep fragmented shifts on the shard workers. Moving them to the final union would
        // serialize the work of visiting individual hits.
        if (!rows.isContiguous() || offset < 0) {
            return offset(offset);
        }
        long last = rows.last();
        // addRange needs a representable exclusive upper bound.
        if (last >= Long.MAX_VALUE - offset) {
            return offset(offset);
        }
        long end = last + offset;
        Range shifted = new Range(end - rows.getLongCardinality() + 1, end);
        return isExact()
                ? deferredRange(shifted, Collections.emptyList())
                : deferredRange(shifted, shiftCandidateRanges(rows, candidateRanges(), offset));
    }

    // A contiguous result can still occupy dense bitmap containers. Capture only the range
    // so the shard bitmap can be reclaimed while other lookups are still running.
    static BitmapGlobalIndexResult deferredRange(Range range, List<Range> candidateRanges) {
        return new BitmapGlobalIndexResult() {
            @Nullable private RoaringNavigableMap64 shifted;

            @Override
            public void addTo(RoaringNavigableMap64 union) {
                union.addRange(range);
            }

            @Override
            public List<Range> candidateRanges() {
                return candidateRanges;
            }

            @Override
            public synchronized RoaringNavigableMap64 results() {
                // A custom merge (e.g. TopN) may read the same bitmap more than once.
                if (shifted == null) {
                    shifted = new RoaringNavigableMap64();
                    addTo(shifted);
                }
                return shifted;
            }
        };
    }

    static List<Range> shiftCandidateRanges(
            RoaringNavigableMap64 rows, List<Range> candidateRanges, long offset) {
        if (rows.isEmpty() || candidateRanges.isEmpty()) {
            return Collections.emptyList();
        }
        long first = rows.toArray(1)[0];
        long last = rows.last();
        boolean clipToRows = first >= 0 && last >= first;
        List<Range> shifted = new ArrayList<>(candidateRanges.size());
        for (Range range : candidateRanges) {
            long from = clipToRows ? Math.max(range.from, first) : range.from;
            long to = clipToRows ? Math.min(range.to, last) : range.to;
            if (from > to) {
                continue;
            }
            shifted.add(new Range(Math.addExact(from, offset), Math.addExact(to, offset)));
        }
        return Collections.unmodifiableList(shifted);
    }

    static List<Range> mergeCandidateRanges(GlobalIndexResult left, GlobalIndexResult right) {
        List<Range> ranges = new ArrayList<>(left.candidateRanges());
        ranges.addAll(right.candidateRanges());
        return ranges;
    }

    /** Intersects readers of the same predicate, where either reader can prove a surviving hit. */
    static GlobalIndexResult intersectSamePredicate(
            GlobalIndexResult left, GlobalIndexResult right) {
        if (left.isExact() && right.isExact()) {
            return left.and(right);
        }
        RoaringNavigableMap64 intersected =
                RoaringNavigableMap64.and(left.results(), right.results());
        return intersected.isEmpty() || left.isExact() || right.isExact()
                ? GlobalIndexResult.create(intersected)
                : GlobalIndexResult.createWithCandidates(
                        intersected,
                        Range.and(
                                Range.sortAndMergeOverlap(left.candidateRanges(), true),
                                Range.sortAndMergeOverlap(right.candidateRanges(), true)));
    }
}
