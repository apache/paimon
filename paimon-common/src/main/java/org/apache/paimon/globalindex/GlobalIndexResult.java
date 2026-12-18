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

import java.util.List;

/** Global index result represents row ids as a compressed bitmap. */
public interface GlobalIndexResult {

    /** Returns the bitmap representing row ids. */
    RoaringNavigableMap64 results();

    /** Whether some rows were retained only because a shard could not evaluate the predicate. */
    default boolean hasFallback() {
        return false;
    }

    /** Rows obtained without a conservative shard fallback. Residual predicates may still apply. */
    default RoaringNavigableMap64 nonFallbackResults() {
        return results();
    }

    default GlobalIndexResult offset(long startOffset) {
        if (startOffset == 0) {
            return this;
        }
        RoaringNavigableMap64 shifted = new RoaringNavigableMap64();
        shifted.orWithOffset(results(), startOffset);
        if (!hasFallback()) {
            return create(shifted);
        }
        RoaringNavigableMap64 subset = new RoaringNavigableMap64();
        subset.orWithOffset(nonFallbackResults(), startOffset);
        return create(shifted, subset);
    }

    default GlobalIndexResult and(GlobalIndexResult other) {
        RoaringNavigableMap64 all = RoaringNavigableMap64.and(results(), other.results());
        if (!hasFallback() && !other.hasFallback()) {
            return create(all);
        }
        return create(
                all, RoaringNavigableMap64.and(nonFallbackResults(), other.nonFallbackResults()));
    }

    default GlobalIndexResult or(GlobalIndexResult other) {
        RoaringNavigableMap64 all = RoaringNavigableMap64.or(results(), other.results());
        if (!hasFallback() && !other.hasFallback()) {
            return create(all);
        }
        return create(
                all, RoaringNavigableMap64.or(nonFallbackResults(), other.nonFallbackResults()));
    }

    /**
     * Subtract only non-fallback rows. A row covered by a fallback on either side remains
     * unverified if it survives the subtraction.
     */
    default GlobalIndexResult andNot(GlobalIndexResult other) {
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        result.or(this.results());
        result.andNot(other.nonFallbackResults());
        if (!hasFallback() && !other.hasFallback()) {
            return create(result);
        }
        RoaringNavigableMap64 confirmed = RoaringNavigableMap64.and(nonFallbackResults(), result);
        if (other.hasFallback()) {
            confirmed.andNot(other.results());
        }
        return create(result, confirmed);
    }

    /** Returns an empty {@link GlobalIndexResult}. */
    static GlobalIndexResult createEmpty() {
        return create(new RoaringNavigableMap64());
    }

    /** Returns a new {@link GlobalIndexResult} from bitmap. */
    static GlobalIndexResult create(RoaringNavigableMap64 bitmap) {
        return () -> bitmap;
    }

    /**
     * Retain all candidates for pruning. The caller must ensure that {@code nonFallback} is a
     * subset of {@code bitmap} containing the rows obtained without a shard fallback.
     */
    static GlobalIndexResult create(
            RoaringNavigableMap64 bitmap, RoaringNavigableMap64 nonFallback) {
        if (bitmap.getLongCardinality() == nonFallback.getLongCardinality()) {
            return create(bitmap);
        }
        return new GlobalIndexResult() {
            @Override
            public RoaringNavigableMap64 results() {
                return bitmap;
            }

            @Override
            public boolean hasFallback() {
                return true;
            }

            @Override
            public RoaringNavigableMap64 nonFallbackResults() {
                return nonFallback;
            }
        };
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
