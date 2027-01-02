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

import java.util.Collections;
import java.util.List;

/** Global index result represents row ids as a compressed bitmap. */
public interface GlobalIndexResult {

    /** Returns the bitmap representing row ids. */
    RoaringNavigableMap64 results();

    /**
     * Inclusive ranges in the same row-ID coordinates as {@link #results()} where the producer only
     * guarantees candidate matches. Ranges should be sorted and non-overlapping.
     */
    default List<Range> candidateRanges() {
        return Collections.emptyList();
    }

    /**
     * Returns whether the producer reported no candidate ranges. Callers must still account for
     * metadata-based exclusions such as BTree string-match fallbacks.
     */
    default boolean isExact() {
        return candidateRanges().isEmpty();
    }

    default GlobalIndexResult offset(long startOffset) {
        if (startOffset == 0) {
            return this;
        }
        RoaringNavigableMap64 rows = results();
        RoaringNavigableMap64 shifted = new RoaringNavigableMap64();
        shifted.orWithOffset(rows, startOffset);
        if (isExact()) {
            return create(shifted);
        }
        return createWithCandidates(
                shifted,
                BitmapGlobalIndexResult.shiftCandidateRanges(rows, candidateRanges(), startOffset));
    }

    default GlobalIndexResult and(GlobalIndexResult other) {
        RoaringNavigableMap64 intersected = RoaringNavigableMap64.and(results(), other.results());
        return intersected.isEmpty() || (isExact() && other.isExact())
                ? create(intersected)
                : createWithCandidates(
                        intersected, BitmapGlobalIndexResult.mergeCandidateRanges(this, other));
    }

    default GlobalIndexResult or(GlobalIndexResult other) {
        RoaringNavigableMap64 union = RoaringNavigableMap64.or(results(), other.results());
        return isExact() && other.isExact()
                ? create(union)
                : createWithCandidates(
                        union, BitmapGlobalIndexResult.mergeCandidateRanges(this, other));
    }

    /**
     * Computes the raw bitmap difference. Callers implementing predicate negation must check {@code
     * !other.isExact()} and avoid subtracting a candidate superset that could remove true matches.
     */
    default GlobalIndexResult andNot(GlobalIndexResult other) {
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        result.or(this.results());
        result.andNot(other.results());
        return result.isEmpty() || (isExact() && other.isExact())
                ? create(result)
                : createWithCandidates(
                        result, BitmapGlobalIndexResult.mergeCandidateRanges(this, other));
    }

    /**
     * Marks all returned rows as candidates requiring verification. Row IDs must be non-negative.
     */
    static GlobalIndexResult createCandidates(RoaringNavigableMap64 bitmap) {
        if (bitmap.isEmpty()) {
            return createEmpty();
        }
        long first = bitmap.toArray(1)[0];
        long last = bitmap.last();
        if (first < 0 || last < first) {
            throw new IllegalArgumentException("Candidate row IDs must be non-negative.");
        }
        return createWithCandidates(bitmap, Collections.singletonList(new Range(first, last)));
    }

    static GlobalIndexResult createWithCandidates(
            RoaringNavigableMap64 bitmap, List<Range> candidateRanges) {
        if (bitmap.isEmpty() || candidateRanges.isEmpty()) {
            return create(bitmap);
        }
        List<Range> ranges =
                Collections.unmodifiableList(Range.sortAndMergeOverlap(candidateRanges, true));
        return new BitmapGlobalIndexResult() {
            @Override
            public RoaringNavigableMap64 results() {
                return bitmap;
            }

            @Override
            public List<Range> candidateRanges() {
                return ranges;
            }
        };
    }

    /** Returns an empty {@link GlobalIndexResult}. */
    static GlobalIndexResult createEmpty() {
        return create(new RoaringNavigableMap64());
    }

    /** Returns a new {@link GlobalIndexResult} from bitmap. */
    static GlobalIndexResult create(RoaringNavigableMap64 bitmap) {
        return (BitmapGlobalIndexResult) () -> bitmap;
    }

    /** Returns a new {@link GlobalIndexResult} from {@link Range}. */
    static GlobalIndexResult fromRange(Range range) {
        RoaringNavigableMap64 result64 = new RoaringNavigableMap64();
        result64.addRange(range);
        return create(result64);
    }

    static GlobalIndexResult fromRanges(List<Range> ranges) {
        RoaringNavigableMap64 result64 = new RoaringNavigableMap64();
        for (Range range : ranges) {
            result64.addRange(range);
        }
        return create(result64);
    }
}
