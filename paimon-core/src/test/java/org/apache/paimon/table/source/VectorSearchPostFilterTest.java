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

package org.apache.paimon.table.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.SemaphoredDelegatingExecutor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;

class VectorSearchPostFilterTest {
    private static RoaringNavigableMap64 ids(long... ids) {
        RoaringNavigableMap64 bitmap = new RoaringNavigableMap64();
        for (long id : ids) {
            bitmap.add(id);
        }
        return bitmap;
    }

    private static Optional<ScoredGlobalIndexResult> hit(long id) {
        return Optional.of(ScoredGlobalIndexResult.create(ids(id), ignored -> 1.0f));
    }

    @Test
    void multiFieldEsDoesNotInvalidateBTreeRange() {
        GlobalIndexReader reader = Mockito.mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        Mockito.when(reader.visitGreaterOrEqual(Mockito.any(), Mockito.any())).thenReturn(rows(1));
        PredicateBuilder builder = new PredicateBuilder(FILTER_TYPE);
        Predicate filter =
                PredicateBuilder.or(
                        builder.greaterOrEqual(1, BinaryString.fromString("b")), builder.isNull(0));
        IndexFileMeta es =
                new IndexFileMeta(
                        "es-index",
                        "multi",
                        1,
                        3,
                        new GlobalIndexMeta(0, 2, 1, new int[] {0}, null),
                        null);
        assertThat(exactMatches(reader, "btree", 1, filter, es)).containsExactly(1L);
    }

    @Test
    void keepsExactEsAndBTreeMatchesAlongsideEsCandidates() {
        GlobalIndexReader reader = Mockito.mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        Mockito.when(reader.visitGreaterThan(Mockito.any(), Mockito.any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.createCandidates(ids(0, 1, 2)))));
        PredicateBuilder builder = new PredicateBuilder(FILTER_TYPE);
        Predicate filter =
                PredicateBuilder.or(
                        builder.greaterThan(1, BinaryString.fromString("a")), builder.isNull(0));
        assertThat(exactMatches(reader, "es-index", 1, filter)).isEmpty();

        Mockito.when(reader.visitIsNull(Mockito.any())).thenReturn(rows(2));
        assertThat(exactMatches(reader, "es-index", 1, filter, indexFile("btree", 0)))
                .containsExactly(2L);
        Mockito.when(reader.visitEqual(Mockito.any(), Mockito.any())).thenReturn(rows(1));
        Predicate withEquality =
                PredicateBuilder.or(filter, builder.equal(1, BinaryString.fromString("a")));
        assertThat(exactMatches(reader, "es-index", 1, withEquality, indexFile("btree", 0)))
                .containsExactly(1L, 2L);
    }

    @Test
    void arrayMembershipProvesNonNullRows() {
        PredicateBuilder builder = new PredicateBuilder(FILTER_TYPE);
        Predicate guard = builder.isNotNull(2);
        Predicate missing = builder.isNull(0);
        GlobalIndexReader multivalue = Mockito.mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        Mockito.when(multivalue.visitIsNotNull(Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        Mockito.when(multivalue.visitArrayContains(Mockito.any(), Mockito.any()))
                .thenReturn(rows(2));
        assertThat(
                        exactMatches(
                                multivalue,
                                "multivalue",
                                2,
                                PredicateBuilder.and(
                                        guard,
                                        PredicateBuilder.or(builder.arrayContains(2, 7), missing))))
                .containsExactly(2L);
    }

    @Test
    void exactOrMatchesBatchesEqualitiesAndPairsRangeBounds() {
        PredicateBuilder builder = new PredicateBuilder(FILTER_TYPE);
        GlobalIndexReader reader = Mockito.mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        Mockito.when(reader.visitGreaterOrEqual(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        Mockito.when(reader.visitIn(Mockito.any(), Mockito.any())).thenReturn(rows(1, 2));
        Mockito.when(reader.visitBetween(Mockito.any(), Mockito.eq(1), Mockito.eq(2)))
                .thenReturn(rows(1));
        Predicate missing = builder.isNull(1);
        Predicate in = builder.in(0, Arrays.asList(1, 2, 3));
        assertThat(exactMatches(reader, "btree", 0, PredicateBuilder.or(in, missing)))
                .containsExactly(1L, 2L);
        Mockito.verify(reader).visitIn(Mockito.any(), Mockito.any());
        Mockito.verify(reader, Mockito.never()).visitEqual(Mockito.any(), Mockito.any());
        Predicate range =
                PredicateBuilder.and(
                        builder.greaterOrEqual(0, 1),
                        PredicateBuilder.or(builder.lessOrEqual(0, 2), missing));
        assertThat(exactMatches(reader, "bitmap", 0, range)).containsExactly(1L);

        // Both bounded scans fit the budget, but neither one-sided scan does.
        Mockito.when(reader.visitLessOrEqual(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        Mockito.when(reader.visitBetween(Mockito.any(), Mockito.eq(1), Mockito.eq(3)))
                .thenReturn(rows(1, 2));
        Predicate bounded = PredicateBuilder.and(builder.lessOrEqual(0, 3), range);
        assertThat(exactMatches(reader, "bitmap", 0, bounded)).containsExactly(1L);
        Predicate folded =
                PredicateBuilder.and(
                        builder.between(0, 1, 3),
                        PredicateBuilder.or(builder.lessOrEqual(0, 2), missing));
        assertThat(exactMatches(reader, "bitmap", 0, folded)).containsExactly(1L);
        Mockito.verify(reader, Mockito.never()).visitLessOrEqual(Mockito.any(), Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void siblingDisjunctionsShareOuterBound(boolean reverse) {
        PredicateBuilder builder = new PredicateBuilder(FILTER_TYPE);
        GlobalIndexReader reader = Mockito.mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        Mockito.when(reader.visitGreaterOrEqual(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        Mockito.when(reader.visitLessOrEqual(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        // Only the narrower upper bound fits on its own.
        Mockito.when(reader.visitLessOrEqual(Mockito.any(), Mockito.eq(2))).thenReturn(rows(0, 1));
        Mockito.when(reader.visitBetween(Mockito.any(), Mockito.eq(1), Mockito.eq(2)))
                .thenReturn(rows(1));
        Mockito.when(reader.visitBetween(Mockito.any(), Mockito.eq(1), Mockito.eq(3)))
                .thenReturn(rows(1, 2));

        Predicate lower = builder.greaterOrEqual(0, 1);
        Predicate first = PredicateBuilder.or(builder.lessOrEqual(0, 2), builder.isNull(1));
        Predicate second = PredicateBuilder.or(builder.lessOrEqual(0, 3), builder.isNull(2));
        Predicate filter =
                reverse
                        ? PredicateBuilder.and(lower, second, first)
                        : PredicateBuilder.and(lower, first, second);
        assertThat(exactMatches(reader, "bitmap", 0, filter)).containsExactly(1L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sharedBoundKeepsIndependentBTreeMatches(boolean reverse) {
        PredicateBuilder builder = new PredicateBuilder(FILTER_TYPE);
        GlobalIndexReader reader = Mockito.mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        Mockito.when(reader.visitGreaterOrEqual(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        Mockito.when(reader.visitLessOrEqual(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        Mockito.when(reader.visitBetween(Mockito.any(), Mockito.eq(1), Mockito.eq(3)))
                .thenReturn(rows(2));
        Mockito.when(reader.visitBetween(Mockito.any(), Mockito.eq(1), Mockito.eq(2)))
                .thenReturn(rows());
        Mockito.when(reader.visitEqual(Mockito.any(), Mockito.any())).thenReturn(rows(0, 2));

        Predicate lower = builder.greaterOrEqual(0, 1);
        Predicate first = PredicateBuilder.or(builder.lessOrEqual(0, 3), builder.isNull(2));
        Predicate name = builder.equal(1, BinaryString.fromString("x"));
        Predicate second = PredicateBuilder.or(builder.lessOrEqual(0, 2), name);
        Predicate filter =
                reverse
                        ? PredicateBuilder.and(lower, second, first)
                        : PredicateBuilder.and(lower, first, second);
        assertThat(exactMatches(reader, "bitmap", 0, filter, indexFile("btree", 1)))
                .containsExactly(2L);
        Mockito.verify(reader, Mockito.never()).visitGreaterOrEqual(Mockito.any(), Mockito.any());

        // Row 0 matches the name in both disjunctions but has no proof of the outer bound.
        Predicate both =
                PredicateBuilder.and(
                        lower, PredicateBuilder.or(builder.lessOrEqual(0, 3), name), second);
        assertThat(exactMatches(reader, "bitmap", 0, both, indexFile("btree", 1)))
                .containsExactly(2L);
    }

    @Test
    void outerBoundPreservesInBatch() {
        PredicateBuilder builder = new PredicateBuilder(FILTER_TYPE);
        GlobalIndexReader reader = Mockito.mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        Mockito.when(reader.visitBetween(Mockito.any(), Mockito.eq(1), Mockito.eq(2)))
                .thenReturn(rows(1));
        Mockito.when(reader.visitGreaterOrEqual(Mockito.any(), Mockito.any()))
                .thenReturn(rows(1, 2));
        Mockito.when(reader.visitIn(Mockito.any(), Mockito.any())).thenReturn(rows(2));
        Mockito.when(reader.visitEqual(Mockito.any(), Mockito.any())).thenReturn(rows(2));
        List<Object> names = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            names.add(BinaryString.fromString("name" + i));
        }
        Predicate filter =
                PredicateBuilder.and(
                        builder.greaterOrEqual(0, 1),
                        PredicateBuilder.or(
                                builder.lessOrEqual(0, 2),
                                builder.in(1, names),
                                builder.isNull(2)));
        assertThat(exactMatches(reader, "bitmap", 0, filter, indexFile("btree", 1)))
                .containsExactly(1L, 2L);
        Mockito.verify(reader).visitIn(Mockito.any(), Mockito.any());
        Mockito.verify(reader, Mockito.never()).visitEqual(Mockito.any(), Mockito.any());
    }

    private static final RowType FILTER_TYPE =
            RowType.of(DataTypes.INT(), DataTypes.STRING(), DataTypes.ARRAY(DataTypes.INT()));

    private static CompletableFuture<Optional<GlobalIndexResult>> rows(long... values) {
        return CompletableFuture.completedFuture(
                Optional.of(GlobalIndexResult.create(ids(values))));
    }

    private static IndexFileMeta indexFile(String type, int field) {
        return new IndexFileMeta(
                type, "index", 1, 3, new GlobalIndexMeta(0, 2, field, null, null), null);
    }

    private static RoaringNavigableMap64 exactMatches(
            GlobalIndexReader reader,
            String type,
            int field,
            Predicate filter,
            IndexFileMeta... extraFiles) {
        FileStoreTable table = Mockito.mock(FileStoreTable.class);
        Mockito.when(table.rowType()).thenReturn(FILTER_TYPE);
        Mockito.when(table.coreOptions()).thenReturn(new CoreOptions(Collections.emptyMap()));
        Set<IndexFileMeta> files = new HashSet<>(Arrays.asList(extraFiles));
        files.add(indexFile(type, field));
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        FILTER_TYPE,
                        id ->
                                files.stream()
                                                .anyMatch(
                                                        file ->
                                                                file.globalIndexMeta()
                                                                        .getIndexedFieldIds()
                                                                        .equals(
                                                                                Collections
                                                                                        .singletonList(
                                                                                                id)))
                                        ? Collections.singletonList(reader)
                                        : Collections.emptyList());
        DataEvolutionGlobalIndexScanner scanner =
                Mockito.mock(DataEvolutionGlobalIndexScanner.class);
        Mockito.when(scanner.scanWithCoverage(Mockito.any(), Mockito.any()))
                .thenAnswer(call -> evaluator.evaluateWithContributingFields(call.getArgument(0)));
        return FilteredRowIdReader.exactOrMatches(
                scanner,
                FILTER_TYPE,
                filter,
                files,
                ids(0, 1, 2),
                new DataEvolutionIndexSchema(table));
    }

    @Test
    void candidateCountUsesOriginalTopKAndCapsWithoutOverflow() {
        assertThat(VectorSearchPostFilter.candidateLimit(2, 10, 6, 1000)).isEqualTo(20);
        assertThat(VectorSearchPostFilter.candidateLimit(2, 1, 6, 1000)).isEqualTo(6);
        assertThat(VectorSearchPostFilter.candidateLimit(2, 10, 6, 12)).isEqualTo(12);
        assertThat(
                        VectorSearchPostFilter.candidateLimit(
                                Integer.MAX_VALUE, Integer.MAX_VALUE, 1, Long.MAX_VALUE))
                .isEqualTo(Integer.MAX_VALUE);
        assertThatThrownBy(() -> VectorSearchPostFilter.candidateLimit(1, 0, 1, 10))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void filtersTheBatchUnionOnceAndDetachesRetainedScores() throws Exception {
        Map<Long, Float> scores = new HashMap<>();
        scores.put(101L, 3.0f);
        scores.put(102L, 2.0f);
        scores.put(103L, 1.0f);
        Optional<ScoredGlobalIndexResult> candidate =
                Optional.of(ScoredGlobalIndexResult.create(ids(101, 102, 103), scores::get));
        AtomicInteger checks = new AtomicInteger();
        AtomicInteger searches = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        List<Optional<ScoredGlobalIndexResult>> result =
                VectorSearchPostFilter.search(
                                new float[][] {{0}, {1}},
                                10,
                                2,
                                new Range(100, 110),
                                ids(101, 102, 103),
                                ids(103),
                                (vectors, limit, include) -> {
                                    searches.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            Arrays.asList(candidate, candidate));
                                },
                                rows -> {
                                    assertThat(rows).containsExactly(101L, 102L);
                                    checks.incrementAndGet();
                                    return ids(102, 999);
                                },
                                closes::incrementAndGet)
                        .get(10, SECONDS);
        scores.clear();
        assertThat(searches.get()).isEqualTo(1);
        assertThat(checks.get()).isEqualTo(1);
        assertThat(closes.get()).isEqualTo(1);
        for (Optional<ScoredGlobalIndexResult> value : result) {
            assertThat(value.get().results()).containsExactly(102L, 103L);
            assertThat(value.get().scoreGetter().score(102)).isEqualTo(2.0f);
        }
    }

    @Test
    void chunksLargeBatchesButNeverRetriesQueriesOrDeadlocksOnOnePermit() throws Exception {
        ExecutorService thread = Executors.newSingleThreadExecutor();
        ExecutorService executor = new SemaphoredDelegatingExecutor(thread, 1, false);
        AtomicInteger closes = new AtomicInteger();
        AtomicInteger searches = new AtomicInteger();
        float[][] vectors = {{0}, {1}, {2}, {3}, {4}, {5}};
        int[] seen = new int[6];
        try {
            List<Optional<ScoredGlobalIndexResult>> result =
                    VectorSearchPostFilter.search(
                                    vectors,
                                    200000,
                                    2,
                                    new Range(0, 1000000),
                                    null,
                                    null,
                                    (batch, limit, include) ->
                                            CompletableFuture.supplyAsync(
                                                    () -> {
                                                        searches.incrementAndGet();
                                                        assertThat((long) batch.length * 200000)
                                                                .isLessThanOrEqualTo(1 << 20);
                                                        List<Optional<ScoredGlobalIndexResult>>
                                                                values = new ArrayList<>();
                                                        for (float[] vector : batch) {
                                                            int id = (int) vector[0];
                                                            assertThat(vector)
                                                                    .isSameAs(vectors[id]);
                                                            seen[id]++;
                                                            values.add(hit(id));
                                                        }
                                                        return values;
                                                    },
                                                    executor),
                                    rows -> new RoaringNavigableMap64(),
                                    closes::incrementAndGet)
                            .get(10, SECONDS);
            assertThat(searches.get()).isEqualTo(2);
            assertThat(seen).containsExactly(1, 1, 1, 1, 1, 1);
            assertThat(closes.get()).isEqualTo(1);
            assertThat(result).hasSize(6);
            for (Optional<ScoredGlobalIndexResult> value : result) {
                assertThat(value.get().results()).isEmpty();
            }
        } finally {
            thread.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"sync", "async", "scalar", "count", "range"})
    void errorsCompleteTheFutureAndCloseTheReader(String failure) {
        AtomicInteger closes = new AtomicInteger();
        CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> result =
                VectorSearchPostFilter.search(
                        new float[][] {{0}},
                        10,
                        2,
                        new Range(0, 100),
                        null,
                        null,
                        (vectors, limit, include) -> {
                            if (failure.equals("sync")) {
                                throw new IllegalStateException("sync");
                            }
                            if (failure.equals("async")) {
                                CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> failed =
                                        new CompletableFuture<>();
                                failed.completeExceptionally(new IllegalStateException("async"));
                                return failed;
                            }
                            return CompletableFuture.completedFuture(
                                    failure.equals("count")
                                            ? Collections.emptyList()
                                            : Collections.singletonList(
                                                    hit(failure.equals("range") ? 999 : 1)));
                        },
                        rows -> {
                            throw new IllegalStateException("scalar");
                        },
                        closes::incrementAndGet);
        assertThatThrownBy(() -> result.get(10, SECONDS))
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(closes.get()).isEqualTo(1);
    }

    @Test
    void cancellationWaitsForNativeCompletionBeforeClosingAndSkipsFurtherWork() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> nativeResult =
                new CompletableFuture<>();
        AtomicInteger searches = new AtomicInteger();
        CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> result =
                VectorSearchPostFilter.search(
                        new float[][] {{0}, {1}},
                        1 << 20,
                        2,
                        new Range(0, 10000000),
                        null,
                        null,
                        (vectors, limit, include) -> {
                            searches.incrementAndGet();
                            started.countDown();
                            return nativeResult;
                        },
                        rows -> {
                            throw new AssertionError("Cancelled query must not read scalar data");
                        },
                        closed::countDown);
        assertThat(started.await(10, SECONDS)).isTrue();
        assertThat(result.cancel(false)).isTrue();
        assertThat(closed.getCount()).isEqualTo(1);
        nativeResult.complete(Collections.singletonList(hit(0)));
        assertThat(closed.await(10, SECONDS)).isTrue();
        assertThat(searches.get()).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void cancellationSkipsFollowUpAndClosesReader(boolean multiVector, boolean postFilter)
            throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> first =
                new CompletableFuture<>();
        GlobalIndexReader reader = Mockito.mock(GlobalIndexReader.class);
        Mockito.when(reader.visitVectorSearch(Mockito.any()))
                .thenAnswer(
                        call -> {
                            started.countDown();
                            return first.thenApply(results -> results.get(0));
                        });
        Mockito.when(reader.visitBatchVectorSearch(Mockito.any()))
                .thenAnswer(
                        call -> {
                            started.countDown();
                            return first;
                        });
        Mockito.doAnswer(
                        call -> {
                            closed.countDown();
                            return null;
                        })
                .when(reader)
                .close();

        float[] query = {1f};
        float[][] matrix = multiVector ? new float[][] {query, new float[] {2f}} : null;
        FileStoreTable table = Mockito.mock(FileStoreTable.class);
        Mockito.when(table.coreOptions()).thenReturn(CoreOptions.fromMap(Collections.emptyMap()));
        DataType vector = DataTypes.ARRAY(DataTypes.FLOAT());
        DataField column = new DataField(0, "vec", multiVector ? DataTypes.ARRAY(vector) : vector);
        Predicate filter = postFilter ? Mockito.mock(Predicate.class) : null;
        DataEvolutionVectorRead read =
                Mockito.spy(
                        new DataEvolutionVectorRead(
                                table, null, filter, 1, column, query, null, matrix));
        List<IndexFileMeta> files =
                Collections.singletonList(
                        Mockito.mock(IndexFileMeta.class, Mockito.RETURNS_DEEP_STUBS));
        IndexVectorSearchSplit split =
                new IndexVectorSearchSplit(0, 11, files, Collections.emptyList());
        read.prepareSplits(Collections.singletonList(split), new ArrayList<>(), new ArrayList<>());
        Mockito.doReturn(reader)
                .when(read)
                .createVectorReader(null, null, 0, 11, files, null, null);
        RoaringNavigableMap64 exactMatches = postFilter ? ids(11) : null;
        CompletableFuture<?> result =
                read.eval(null, null, 0, 11, files, query, 1, null, exactMatches, null);
        assertThat(started.await(10, SECONDS)).isTrue();
        assertThat(result.cancel(false)).isTrue();
        assertThat(closed.getCount()).isEqualTo(1);
        first.complete(Collections.nCopies(multiVector ? 2 : 1, Optional.empty()));
        assertThat(closed.await(10, SECONDS)).isTrue();
        if (multiVector || postFilter) {
            Mockito.verify(reader).visitBatchVectorSearch(Mockito.any());
        } else {
            Mockito.verify(reader).visitVectorSearch(Mockito.any());
        }
        Mockito.verify(reader).close();
    }
}
