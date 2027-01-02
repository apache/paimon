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

import org.apache.paimon.globalindex.btree.BTreeIndexReader.KeyRowIds;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for eager shard lookups through {@link UnionGlobalIndexReader}. */
class UnionGlobalIndexReaderTest {

    private static final FieldRef FIELD = new FieldRef(0, "tag", DataTypes.INT());

    @Test
    void testContiguousShardsShareOneAccumulator() {
        RoaringNavigableMap64 local = new RoaringNavigableMap64();
        local.addRange(new Range(0, 99_999));
        List<RoaringNavigableMap64> accumulators = new ArrayList<>();
        BitmapGlobalIndexResult result =
                new BitmapGlobalIndexResult() {
                    @Override
                    public RoaringNavigableMap64 results() {
                        return local;
                    }

                    @Override
                    public void addTo(RoaringNavigableMap64 union) {
                        accumulators.add(union);
                        BitmapGlobalIndexResult.super.addTo(union);
                    }

                    @Override
                    public GlobalIndexResult offset(long offset) {
                        throw new AssertionError("Unexpected intermediate shifted bitmap");
                    }
                };
        GlobalIndexReader shared = new ConstantGlobalIndexReader(result);
        List<GlobalIndexReader> shards = new ArrayList<>();
        shards.add(shared);
        for (int i = 1; i < 1_000; i++) {
            long start = i * 100_000L;
            shards.add(new OffsetGlobalIndexReader(shared, start, start + 99_999));
        }
        // An overlapping reader must add into the same bitmap without duplicating hits.
        shards.add(shared);
        GlobalIndexReader union = new UnionGlobalIndexReader(shards);
        RoaringNavigableMap64 rows = union.visitIsNotNull(FIELD).join().get().results();

        assertThat(accumulators).hasSize(2);
        assertThat(accumulators.get(0)).isSameAs(rows);
        assertThat(accumulators.get(1)).isSameAs(rows);
        assertThat(rows.toRangeList()).containsExactly(new Range(0, 99_999_999));
        assertThat(local.toRangeList()).containsExactly(new Range(0, 99_999));
    }

    @Test
    void testDeferredRangeIsIndependentOfShardBitmap() {
        RoaringNavigableMap64 local = RoaringNavigableMap64.bitmapOf(2, 3, 4);
        BitmapGlobalIndexResult bitmap = () -> local;
        long boundary = 1L << 32;
        GlobalIndexResult shifted = bitmap.offsetForUnion(boundary - 3);

        // The shard bitmap is no longer needed while the union waits for other shards.
        local.clear();
        RoaringNavigableMap64 union = new RoaringNavigableMap64();
        ((BitmapGlobalIndexResult) shifted).addTo(union);
        assertThat(union).containsExactly(boundary - 1, boundary, boundary + 1);

        // A mixed union may request the shifted bitmap more than once.
        RoaringNavigableMap64 materialized = shifted.results();
        assertThat(materialized).isEqualTo(union);
        assertThat(shifted.results()).isSameAs(materialized);
    }

    @Test
    void testDeferredShiftPreservesOffsetBoundaries() {
        BitmapGlobalIndexResult bitmap = () -> RoaringNavigableMap64.bitmapOf(0, 1);
        for (long offset : new long[] {-1, Long.MAX_VALUE - 1, Long.MAX_VALUE}) {
            assertThat(bitmap.offsetForUnion(offset).results())
                    .isEqualTo(bitmap.offset(offset).results());
        }
    }

    @Test
    void testFragmentedShiftDoesNotWaitForOtherShards() {
        AtomicInteger shifts = new AtomicInteger();
        RoaringNavigableMap64 local = RoaringNavigableMap64.bitmapOf(1, 3, 5);
        BitmapGlobalIndexResult fragmented =
                new BitmapGlobalIndexResult() {
                    @Override
                    public RoaringNavigableMap64 results() {
                        return local;
                    }

                    @Override
                    public GlobalIndexResult offset(long offset) {
                        shifts.incrementAndGet();
                        return BitmapGlobalIndexResult.super.offset(offset);
                    }
                };
        CompletableFuture<Optional<GlobalIndexResult>> pending = new CompletableFuture<>();
        GlobalIndexReader slow =
                new ConstantGlobalIndexReader(GlobalIndexResult.createEmpty()) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(
                            FieldRef field) {
                        return pending;
                    }
                };
        long start = 1L << 32;
        GlobalIndexReader union =
                new UnionGlobalIndexReader(
                        Arrays.asList(
                                slow,
                                new OffsetGlobalIndexReader(
                                        new ConstantGlobalIndexReader(fragmented),
                                        start,
                                        start + 5)));
        CompletableFuture<Optional<GlobalIndexResult>> lookup = union.visitIsNotNull(FIELD);
        assertThat(lookup).isNotDone();
        assertThat(shifts).hasValue(1);
        pending.complete(Optional.of(GlobalIndexResult.fromRange(new Range(1, 2))));
        assertThat(lookup.join().get().results())
                .containsExactly(1L, 2L, start + 1, start + 3, start + 5);
        assertThat(local).containsExactly(1L, 3L, 5L);
    }

    @Test
    void testSingleShardAndDeclinedLookup() {
        GlobalIndexResult result = GlobalIndexResult.fromRange(new Range(2, 4));
        GlobalIndexReader local = new ConstantGlobalIndexReader(result);
        GlobalIndexReader single = new UnionGlobalIndexReader(Collections.singletonList(local));
        assertThat(single.visitEqual(FIELD, 1).join().get()).isSameAs(result);
        GlobalIndexReader shifted = new OffsetGlobalIndexReader(local, 10, 19);
        GlobalIndexReader declined =
                new ConstantGlobalIndexReader(result) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
                            FieldRef field, Object literal) {
                        return CompletableFuture.completedFuture(Optional.empty());
                    }
                };
        GlobalIndexReader union = new UnionGlobalIndexReader(Arrays.asList(shifted, declined));
        assertThat(union.visitEqual(FIELD, 1).join()).isEmpty();
        assertThat(shifted.visitEqual(FIELD, 1).join().get().results())
                .containsExactly(12L, 13L, 14L);
        assertThat(result.results()).containsExactly(2L, 3L, 4L);
    }

    @Test
    void testUnionPreservesTopNKeysAndLimit() {
        TopN topN = new TopN(FIELD, DESCENDING, NULLS_LAST, 1);
        GlobalIndexReader union =
                new UnionGlobalIndexReader(Arrays.asList(topNShard(10, 2), topNShard(20, 5)));
        GlobalIndexResult result = union.visitTopN(topN).join().get();
        assertThat(result).isInstanceOf(TopNGlobalIndexResult.class);
        assertThat(result.results()).containsExactly(21L);
    }

    @Test
    void testMixedUnionIncludesShiftedRange() {
        GlobalIndexResult bitmap = GlobalIndexResult.fromRange(new Range(2, 3));
        GlobalIndexReader union =
                new UnionGlobalIndexReader(
                        Arrays.asList(topNShard(10, 2), topNShard(20, 5), topNShard(30, bitmap)));
        TopN topN = new TopN(FIELD, DESCENDING, NULLS_LAST, 1);
        assertThat(union.visitTopN(topN).join().get().results()).containsExactly(21L, 32L, 33L);
    }

    private static GlobalIndexReader topNShard(long start, int key) {
        TopNGlobalIndexResult result =
                TopNGlobalIndexResult.create(
                        Collections.singletonList(new KeyRowIds(key, new long[] {1})),
                        (left, right) -> Integer.compare((int) left, (int) right),
                        NULLS_LAST,
                        1);
        return topNShard(start, result);
    }

    private static GlobalIndexReader topNShard(long start, GlobalIndexResult result) {
        GlobalIndexReader reader =
                new ConstantGlobalIndexReader(result) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitTopN(TopN topN) {
                        return CompletableFuture.completedFuture(Optional.of(result));
                    }
                };
        return new OffsetGlobalIndexReader(reader, start, start + 9);
    }
}
