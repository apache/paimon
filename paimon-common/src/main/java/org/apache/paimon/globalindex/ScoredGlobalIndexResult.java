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

import org.apache.paimon.utils.RoaringNavigableMap64;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

/**
 * Vector search global index result for scored index. Scored results must be exact and do not
 * support unverified {@link #candidateRanges()}.
 */
public interface ScoredGlobalIndexResult extends GlobalIndexResult {

    ScoreGetter scoreGetter();

    default GlobalIndexResult and(GlobalIndexResult other) {
        throw new UnsupportedOperationException("Please realize this by specified global index");
    }

    default ScoredGlobalIndexResult offset(long offset) {
        if (!isExact()) {
            throw new UnsupportedOperationException(
                    "ScoredGlobalIndexResult does not support unverified candidate ranges.");
        }
        if (offset == 0) {
            return this;
        }
        RoaringNavigableMap64 shifted = new RoaringNavigableMap64();
        shifted.orWithOffset(results(), offset);
        ScoreGetter getter = scoreGetter();
        return create(shifted, rowId -> getter.score(rowId - offset));
    }

    @Override
    default ScoredGlobalIndexResult or(GlobalIndexResult other) {
        if (!(other instanceof ScoredGlobalIndexResult)) {
            throw new UnsupportedOperationException(
                    "Only work for scored global index result, but is: " + other.getClass());
        }
        if (!isExact() || !other.isExact()) {
            throw new UnsupportedOperationException(
                    "ScoredGlobalIndexResult does not support unverified candidate ranges.");
        }
        RoaringNavigableMap64 thisRowIds = results();
        ScoreGetter thisScoreGetter = scoreGetter();

        RoaringNavigableMap64 otherRowIds = other.results();
        ScoreGetter otherScoreGetter = ((ScoredGlobalIndexResult) other).scoreGetter();

        final RoaringNavigableMap64 resultOr = RoaringNavigableMap64.or(thisRowIds, otherRowIds);
        return new ScoredGlobalIndexResult() {
            @Override
            public ScoreGetter scoreGetter() {
                return rowId -> {
                    if (thisRowIds.contains(rowId)) {
                        return thisScoreGetter.score(rowId);
                    }
                    return otherScoreGetter.score(rowId);
                };
            }

            @Override
            public RoaringNavigableMap64 results() {
                return resultOr;
            }
        };
    }

    default ScoredGlobalIndexResult topK(int k) {
        if (!isExact()) {
            throw new UnsupportedOperationException(
                    "ScoredGlobalIndexResult does not support unverified candidate ranges.");
        }
        if (k < 0) {
            throw new IllegalArgumentException("k must be non-negative");
        }
        // Physical primary-key results do not support global row-ID ranking, even for k=0.
        RoaringNavigableMap64 rowIds = results();
        if (k == 0) {
            return createEmpty();
        }
        if (rowIds.getIntCardinality() <= k) {
            return this;
        }

        ScoreGetter scoreGetter = scoreGetter();
        // Min-heap whose ordering matches the global index ranking semantics (score desc,
        // rowId asc): the head is the weakest candidate currently kept, i.e. the lowest
        // score and, among ties, the largest rowId. A new row replaces the head only when
        // it is strictly stronger, so the retained set equals a full "score desc, rowId asc"
        // sort truncated to k, while keeping O(n log k) instead of O(n log n).
        // entry: [rowId, rawScoreBits]
        Comparator<long[]> weakestFirst =
                Comparator.<long[]>comparingDouble(a -> Float.intBitsToFloat((int) a[1]))
                        .thenComparing(Comparator.comparingLong((long[] a) -> a[0]).reversed());
        PriorityQueue<long[]> minHeap = new PriorityQueue<>(k + 1, weakestFirst);
        for (long rowId : rowIds) {
            float score = scoreGetter.score(rowId);
            long[] entry = new long[] {rowId, Float.floatToRawIntBits(score)};
            if (minHeap.size() < k) {
                minHeap.offer(entry);
            } else if (weakestFirst.compare(entry, minHeap.peek()) > 0) {
                minHeap.poll();
                minHeap.offer(entry);
            }
        }

        RoaringNavigableMap64 topKRowIds = new RoaringNavigableMap64();
        Map<Long, Float> topKScores = new HashMap<>();
        for (long[] entry : minHeap) {
            topKRowIds.add(entry[0]);
            topKScores.put(entry[0], Float.intBitsToFloat((int) entry[1]));
        }

        return ScoredGlobalIndexResult.create(topKRowIds, topKScores::get);
    }

    /** Returns an empty {@link ScoredGlobalIndexResult}. */
    static ScoredGlobalIndexResult createEmpty() {
        return create(new RoaringNavigableMap64(), rowId -> 0);
    }

    /** Merges scored results, keeping the score from the first result containing each row ID. */
    static ScoredGlobalIndexResult merge(List<ScoredGlobalIndexResult> results) {
        if (results.isEmpty()) {
            return createEmpty();
        }
        for (ScoredGlobalIndexResult result : results) {
            if (!result.isExact()) {
                throw new UnsupportedOperationException(
                        "ScoredGlobalIndexResult does not support unverified candidate ranges.");
            }
        }
        if (results.size() == 1) {
            return results.get(0);
        }

        RoaringNavigableMap64 mergedRowIds = new RoaringNavigableMap64();
        Map<Long, Float> mergedScores = new HashMap<>();
        for (ScoredGlobalIndexResult result : results) {
            RoaringNavigableMap64 rowIds = result.results();
            ScoreGetter scoreGetter = result.scoreGetter();
            for (long rowId : rowIds) {
                if (!mergedRowIds.contains(rowId)) {
                    mergedRowIds.add(rowId);
                    mergedScores.put(rowId, scoreGetter.score(rowId));
                }
            }
        }
        return create(mergedRowIds, mergedScores::get);
    }

    /** Returns a new {@link ScoredGlobalIndexResult} from bitmap. */
    static ScoredGlobalIndexResult create(RoaringNavigableMap64 bitmap, ScoreGetter scoreGetter) {
        return new ScoredGlobalIndexResult() {
            @Override
            public ScoreGetter scoreGetter() {
                return scoreGetter;
            }

            @Override
            public RoaringNavigableMap64 results() {
                return bitmap;
            }
        };
    }
}
