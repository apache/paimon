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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.SemaphoredDelegatingExecutor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link GlobalIndexEvaluator}. */
class GlobalIndexEvaluatorTest {

    private ExecutorService executor;

    @AfterEach
    void tearDown() {
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    private static RowType rowType() {
        return new RowType(
                Arrays.asList(
                        new DataField(0, "a", DataTypes.INT()),
                        new DataField(1, "b", DataTypes.INT()),
                        new DataField(2, "c", DataTypes.INT())));
    }

    private static GlobalIndexResult resultOf(long... rowIds) {
        RoaringNavigableMap64 bm = new RoaringNavigableMap64();
        for (long id : rowIds) {
            bm.add(id);
        }
        return GlobalIndexResult.create(bm);
    }

    private static GlobalIndexReader readerReturning(GlobalIndexResult result) {
        return new StubGlobalIndexReader(result);
    }

    @Test
    void testCandidateRangeOperations() {
        GlobalIndexResult empty = GlobalIndexResult.createEmpty();
        assertThat(empty.isExact()).isTrue();
        assertThat(GlobalIndexResult.createCandidates(empty.results()).isExact()).isTrue();
        assertThatThrownBy(
                        () ->
                                GlobalIndexResult.createCandidates(
                                        RoaringNavigableMap64.bitmapOf(-1L, 0L, 1L)))
                .isInstanceOf(IllegalArgumentException.class);
        GlobalIndexResult left = GlobalIndexResult.createCandidates(resultOf(1, 3).results());
        assertThat(left).isInstanceOf(BitmapGlobalIndexResult.class);
        assertThat(left.offset(0)).isSameAs(left);
        assertThat(left.candidateRanges()).containsExactly(new Range(1, 3));
        GlobalIndexResult right = left.offset(2);
        assertThat(right.results()).containsExactly(3L, 5L);
        assertThat(right.candidateRanges()).containsExactly(new Range(3, 5));
        GlobalIndexResult mixed =
                GlobalIndexResult.createWithCandidates(
                        resultOf(0, 1, 2, 3).results(),
                        Arrays.asList(new Range(2, 3), new Range(1, 1)));
        assertThat(mixed.candidateRanges()).containsExactly(new Range(1, 3));
        assertThatThrownBy(() -> mixed.candidateRanges().clear())
                .isInstanceOf(UnsupportedOperationException.class);

        assertThat(left.and(right).results()).containsExactly(3L);
        assertThat(left.and(right).candidateRanges()).containsExactly(new Range(1, 5));
        assertThat(left.and(resultOf(2)).isExact()).isTrue();
        assertThat(left.or(right).candidateRanges()).containsExactly(new Range(1, 5));
        assertThat(left.andNot(right).results()).containsExactly(1L);
        assertThat(left.andNot(right).candidateRanges()).containsExactly(new Range(1, 5));
        assertThat(left.andNot(left).isExact()).isTrue();
        assertThat(BitmapGlobalIndexResult.intersectSamePredicate(left, right).candidateRanges())
                .containsExactly(new Range(3, 3));
        assertThat(BitmapGlobalIndexResult.intersectSamePredicate(left, resultOf(1)).isExact())
                .isTrue();
    }

    @Test
    void testSamePredicatePreservesCustomExactIntersection() {
        GlobalIndexResult right = resultOf(1, 2);
        GlobalIndexResult left =
                new GlobalIndexResult() {
                    @Override
                    public RoaringNavigableMap64 results() {
                        return RoaringNavigableMap64.bitmapOf(1);
                    }

                    @Override
                    public GlobalIndexResult and(GlobalIndexResult other) {
                        assertThat(other).isSameAs(right);
                        return this;
                    }
                };
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType(),
                        id -> Arrays.asList(readerReturning(left), readerReturning(right)))) {
            assertThat(evaluator.evaluate(new PredicateBuilder(rowType()).equal(0, 1)).get())
                    .isSameAs(left);
        }
    }

    @Test
    void testOffsetClipsCandidateRangesToSurvivingRows() {
        GlobalIndexResult wide =
                GlobalIndexResult.createCandidates(
                        RoaringNavigableMap64.bitmapOf(0, Long.MAX_VALUE));
        GlobalIndexResult narrowed = wide.and(GlobalIndexResult.create(resultOf(0).results()));
        GlobalIndexResult shifted = narrowed.offset(1);
        assertThat(shifted.results()).containsExactly(1L);
        assertThat(shifted.isExact()).isFalse();
        assertThat(shifted.candidateRanges()).containsExactly(new Range(1, 1));

        GlobalIndexResult deferred = ((BitmapGlobalIndexResult) narrowed).offsetForUnion(1);
        assertThat(deferred.results()).containsExactly(1L);
        assertThat(deferred.isExact()).isFalse();
        assertThat(deferred.candidateRanges()).containsExactly(new Range(1, 1));

        GlobalIndexResult disjoint =
                GlobalIndexResult.createWithCandidates(
                                resultOf(5).results(), Collections.singletonList(new Range(0, 2)))
                        .offset(10);
        assertThat(disjoint.results()).containsExactly(15L);
        assertThat(disjoint.isExact()).isTrue();

        assertThatThrownBy(() -> wide.offset(1)).isInstanceOf(ArithmeticException.class);
    }

    @Test
    void testScoredResultRejectsUnverifiedCandidates() {
        ScoredGlobalIndexResult unverified =
                new ScoredGlobalIndexResult() {
                    @Override
                    public ScoreGetter scoreGetter() {
                        return rowId -> (float) rowId;
                    }

                    @Override
                    public RoaringNavigableMap64 results() {
                        return resultOf(0, 1).results();
                    }

                    @Override
                    public List<Range> candidateRanges() {
                        return Collections.singletonList(new Range(1, 1));
                    }
                };
        ScoredGlobalIndexResult empty = ScoredGlobalIndexResult.createEmpty();
        assertThatThrownBy(() -> unverified.offset(0))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> unverified.offset(2))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> unverified.or(empty))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> empty.or(unverified))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> unverified.topK(0))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> unverified.topK(1))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(
                        () -> ScoredGlobalIndexResult.merge(Collections.singletonList(unverified)))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> ScoredGlobalIndexResult.merge(Arrays.asList(empty, unverified)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testSamePredicateNormalizesExternalCandidateRanges() {
        GlobalIndexResult unsorted =
                new GlobalIndexResult() {
                    @Override
                    public RoaringNavigableMap64 results() {
                        return RoaringNavigableMap64.bitmapOf(1, 3);
                    }

                    @Override
                    public List<Range> candidateRanges() {
                        return Arrays.asList(new Range(3, 3), new Range(1, 1));
                    }
                };
        GlobalIndexResult single = GlobalIndexResult.createCandidates(resultOf(1).results());
        for (GlobalIndexResult result :
                Arrays.asList(
                        BitmapGlobalIndexResult.intersectSamePredicate(unsorted, single),
                        BitmapGlobalIndexResult.intersectSamePredicate(single, unsorted))) {
            assertThat(result.results()).containsExactly(1L);
            assertThat(result.isExact()).isFalse();
            assertThat(result.candidateRanges()).containsExactly(new Range(1, 1));
        }
    }

    @Test
    void testSamePredicateProofDoesNotApplyAcrossColumns() {
        GlobalIndexReader exact = readerReturning(resultOf(1));
        GlobalIndexReader candidates =
                readerReturning(GlobalIndexResult.createCandidates(resultOf(0, 1).results()));
        PredicateBuilder builder = new PredicateBuilder(rowType());
        Predicate a = builder.equal(0, 1);
        Predicate b = builder.equal(1, 1);
        Predicate c = builder.equal(2, 1);
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType(),
                        id -> {
                            if (id == 0) {
                                return Arrays.asList(candidates, exact);
                            }
                            return Collections.singletonList(
                                    id == 1 ? candidates : readerReturning(resultOf()));
                        })) {
            GlobalIndexResult proven = evaluator.evaluate(a).get();
            assertThat(proven.isExact()).isTrue();
            assertThat(proven.results()).containsExactly(1L);
            GlobalIndexResult and = evaluator.evaluate(PredicateBuilder.and(a, b)).get();
            assertThat(and.results()).containsExactly(1L);
            assertThat(and.candidateRanges()).containsExactly(new Range(0, 1));
            GlobalIndexResult or = evaluator.evaluate(PredicateBuilder.or(a, b)).get();
            assertThat(or.results()).containsExactly(0L, 1L);
            assertThat(or.candidateRanges()).containsExactly(new Range(0, 1));
            GlobalIndexResult clipped =
                    evaluator
                            .evaluateWithContributingFields(b, resultOf(1).results())
                            .get()
                            .result();
            assertThat(clipped.results()).containsExactly(1L);
            assertThat(clipped.candidateRanges()).containsExactly(new Range(0, 1));
            GlobalIndexResult empty = evaluator.evaluate(PredicateBuilder.and(c, b)).get();
            assertThat(empty.results()).isEmpty();
            assertThat(empty.isExact()).isTrue();
        }
    }

    @Test
    void testShortInFallsBackToIndividualComparisons() {
        GlobalIndexReader reader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
                            FieldRef field, Object literal) {
                        return CompletableFuture.completedFuture(
                                Optional.of(resultOf((int) literal)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
                            FieldRef field, Object literal) {
                        return CompletableFuture.completedFuture(
                                Optional.of(resultOf(0, 3 - (int) literal)));
                    }
                };
        PredicateBuilder builder = new PredicateBuilder(rowType());
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType(), ignored -> Collections.singletonList(reader))) {
            List<Object> keys = Arrays.asList(1, 2);
            assertBitmapContainsExactly(
                    evaluator.evaluate(builder.in(0, keys)).get().results(), 1L, 2L);
            assertBitmapContainsExactly(
                    evaluator.evaluate(builder.notIn(0, keys)).get().results(), 0L);
        }
    }

    @Test
    void testRangeFallbackAndOrBoundary() {
        AtomicInteger rangeCalls = new AtomicInteger();
        GlobalIndexReader reader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitRange(
                            FieldRef field,
                            Object from,
                            Object to,
                            boolean fromInclusive,
                            boolean toInclusive) {
                        rangeCalls.incrementAndGet();
                        return super.visitRange(field, from, to, fromInclusive, toInclusive);
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
                            FieldRef field, Object literal) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(2, 3)));
                    }
                };
        PredicateBuilder builder = new PredicateBuilder(rowType());
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType(), fieldId -> Collections.singletonList(reader))) {
            assertBitmapContainsExactly(
                    evaluator
                            .evaluate(
                                    PredicateBuilder.and(
                                            builder.greaterOrEqual(0, 30),
                                            builder.lessThan(0, 120)))
                            .get()
                            .results(),
                    2L,
                    3L);
            assertThat(rangeCalls).hasValue(1);
            assertThat(
                            evaluator
                                    .evaluateWithContributingFields(
                                            PredicateBuilder.and(
                                                    builder.greaterOrEqual(0, 30),
                                                    builder.lessThan(0, 120)))
                                    .get()
                                    .allPredicatesEvaluated())
                    .isFalse();
            assertThat(
                            evaluator.evaluate(
                                    PredicateBuilder.or(
                                            builder.greaterOrEqual(0, 30),
                                            builder.lessThan(0, 120))))
                    .isEmpty();
            evaluator.evaluate(
                    PredicateBuilder.and(builder.greaterOrEqual(0, 30), builder.lessThan(1, 120)));
            assertThat(rangeCalls).hasValue(2);
        }
    }

    @Test
    void testNativeRangeIsScopedBeforeCombiningConjuncts() {
        RowType type = rowType();
        GlobalIndexReader reader =
                new StubGlobalIndexReader(resultOf(0)) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitRange(
                            FieldRef field,
                            Object from,
                            Object to,
                            boolean fromInclusive,
                            boolean toInclusive) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1)));
                    }
                };
        PredicateBuilder b = new PredicateBuilder(type);
        Predicate filter =
                new CompoundPredicate(
                        And.INSTANCE,
                        Arrays.asList(b.greaterOrEqual(0, 1), b.lessOrEqual(0, 2), b.equal(1, 0)));
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(type, id -> Collections.singletonList(reader))) {
            GlobalIndexEvaluator.Evaluation evaluation =
                    evaluator.evaluateWithContributingFields(filter, resultOf(0).results()).get();
            assertThat(evaluation.result().results()).isEmpty();
            assertThat(evaluation.allPredicatesEvaluated()).isTrue();
            assertThat(evaluation.contributingFieldIds()).containsExactly(0);
        }
    }

    @Test
    void testSingleFieldSequential() {
        RowType rowType = rowType();
        GlobalIndexResult expected = resultOf(1, 2, 3);
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, fieldId -> Collections.singletonList(readerReturning(expected)));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = builder.equal(0, 42);

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L, 2L, 3L);
        evaluator.close();
    }

    @Test
    void testEvaluateAsyncDoesNotWaitForReaderResult() {
        RowType rowType = rowType();
        CompletableFuture<Optional<GlobalIndexResult>> readerResult = new CompletableFuture<>();
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        new StubGlobalIndexReader(null) {
                                            @Override
                                            public CompletableFuture<Optional<GlobalIndexResult>>
                                                    visitEqual(FieldRef fieldRef, Object literal) {
                                                return readerResult;
                                            }
                                        }));
        Predicate predicate = new PredicateBuilder(rowType).equal(0, 42);

        CompletableFuture<Optional<GlobalIndexResult>> result = evaluator.evaluateAsync(predicate);

        assertThat(result.isDone()).isFalse();
        readerResult.complete(Optional.of(resultOf(1, 2, 3)));
        assertThat(result.join()).isPresent();
        assertBitmapContainsExactly(result.join().get().results(), 1L, 2L, 3L);
        evaluator.close();
    }

    @Test
    void testTextMatchDelegatesThroughReaderAdapters() throws IOException {
        RowType rowType =
                new RowType(
                        Collections.singletonList(new DataField(0, "body", DataTypes.STRING())));
        FieldRef field = new FieldRef(0, "body", DataTypes.STRING());
        String options = "{\"tokenizer\":\"jieba\"}";
        GlobalIndexReader delegate =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitTextMatch(
                            FieldRef fieldRef, String query, boolean all, String analysisOptions) {
                        assertThat(fieldRef).isEqualTo(field);
                        assertThat(query).isEqualTo("服务 超时");
                        assertThat(all).isTrue();
                        assertThat(analysisOptions).isEqualTo(options);
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1)));
                    }
                };
        GlobalIndexReader union =
                new UnionGlobalIndexReader(
                        Arrays.asList(
                                new OffsetGlobalIndexReader(delegate, 10L, 19L),
                                new ConstantGlobalIndexReader(resultOf(20L))));
        Predicate predicate = new PredicateBuilder(rowType).textMatch(0, "服务 超时", true, options);
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Collections.singletonList(union))) {
            Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);
            assertThat(result).isPresent();
            assertBitmapContainsExactly(result.get().results(), 11L, 20L);
        }

        assertThat(
                        new StubGlobalIndexReader(null)
                                .visitTextMatch(field, "服务 超时", true, options)
                                .join())
                .isEmpty();
    }

    @Test
    void testTopNUsesAggregatedReaderAndReusesPredicateCache() {
        RowType rowType = rowType();
        AtomicInteger readersCreated = new AtomicInteger();
        GlobalIndexReader first =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitTopN(TopN topN) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 2)));
                    }
                };
        GlobalIndexReader second =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitTopN(TopN topN) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(2, 3)));
                    }
                };
        GlobalIndexReader union = new UnionGlobalIndexReader(Arrays.asList(first, second));
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId -> {
                            readersCreated.incrementAndGet();
                            return Collections.singletonList(union);
                        });
        TopN topN = new TopN(new FieldRef(0, "a", DataTypes.INT()), DESCENDING, NULLS_LAST, 2);

        evaluator.evaluate(new PredicateBuilder(rowType).equal(0, 42));
        Optional<GlobalIndexResult> firstResult = evaluator.evaluateTopN(topN);
        Optional<GlobalIndexResult> secondResult = evaluator.evaluateTopN(topN);

        assertThat(firstResult).isPresent();
        assertBitmapContainsExactly(firstResult.get().results(), 1L, 2L, 3L);
        assertThat(secondResult).isPresent();
        assertBitmapContainsExactly(secondResult.get().results(), 1L, 2L, 3L);
        assertThat(readersCreated).hasValue(1);
        evaluator.close();
    }

    @Test
    void testAndParallelMultipleFields() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2, 3, 4, 5);
        GlobalIndexResult resultB = resultOf(3, 4, 5, 6, 7);

        ConcurrentHashMap<Integer, GlobalIndexResult> fieldResults = new ConcurrentHashMap<>();
        fieldResults.put(0, resultA);
        fieldResults.put(1, resultB);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        readerReturning(fieldResults.get(fieldId))));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.and(builder.equal(0, 42), builder.equal(1, 99));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 3L, 4L, 5L);
        evaluator.close();
    }

    @Test
    void testContainsConjunctionFusesCoarseCandidatesBeforeOneExactPass() {
        RowType rowType =
                new RowType(
                        Collections.singletonList(new DataField(0, "text", DataTypes.STRING())));
        AtomicInteger coarseCalls = new AtomicInteger();
        AtomicInteger exactCalls = new AtomicInteger();
        List<Object> coarseLiterals = new ArrayList<>();
        List<Object> exactLiterals = new ArrayList<>();
        RoaringNavigableMap64[] exactCandidates = new RoaringNavigableMap64[1];
        ContainsRefiningGlobalIndexReader reader =
                new StubContainsRefiningGlobalIndexReader() {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        coarseCalls.incrementAndGet();
                        coarseLiterals.addAll(literals);
                        return CompletableFuture.completedFuture(Optional.of(resultOf(2, 3)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        exactCalls.incrementAndGet();
                        exactLiterals.addAll(literals);
                        exactCandidates[0] = candidates.results();
                        return CompletableFuture.completedFuture(Optional.of(resultOf(2)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
                            FieldRef fieldRef, Object literal) {
                        throw new AssertionError(
                                "The fused path must not run independent exact scans.");
                    }
                };
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Collections.singletonList(reader));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(
                        builder.contains(0, BinaryString.fromString("first")),
                        builder.contains(0, BinaryString.fromString("second")));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 2L);
        assertThat(coarseCalls).hasValue(1);
        assertThat(exactCalls).hasValue(1);
        assertThat(coarseLiterals)
                .containsExactly(
                        BinaryString.fromString("first"), BinaryString.fromString("second"));
        assertThat(exactLiterals)
                .containsExactly(
                        BinaryString.fromString("first"), BinaryString.fromString("second"));
        assertBitmapContainsExactly(exactCandidates[0], 2L, 3L);
        evaluator.close();
    }

    @Test
    void testContainsRefinementDoesNotDeadlockWithSingleExecutorPermit() throws Exception {
        RowType rowType =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "text", DataTypes.STRING()),
                                new DataField(1, "number", DataTypes.INT())));
        executor = Executors.newSingleThreadExecutor();
        ExecutorService limitedExecutor = new SemaphoredDelegatingExecutor(executor, 1, false);
        ContainsRefiningGlobalIndexReader reader =
                new StubContainsRefiningGlobalIndexReader() {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        return CompletableFuture.supplyAsync(
                                () -> Optional.of(resultOf(1, 2)), limitedExecutor);
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        return CompletableFuture.supplyAsync(
                                () -> Optional.of(resultOf(1)), limitedExecutor);
                    }
                };
        GlobalIndexReader siblingReader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
                            FieldRef fieldRef, Object literal) {
                        return CompletableFuture.supplyAsync(
                                () -> Optional.of(resultOf(1, 2)), limitedExecutor);
                    }
                };
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(fieldId == 0 ? reader : siblingReader));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(
                        builder.contains(0, BinaryString.fromString("first")),
                        builder.contains(0, BinaryString.fromString("second")),
                        builder.equal(1, 42));

        Optional<GlobalIndexResult> result =
                evaluator.evaluateAsync(predicate).get(10, TimeUnit.SECONDS);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L);
        evaluator.close();
    }

    @Test
    void testContainsRefinementSurvivesUnionAndOffsetWrappers() {
        RoaringNavigableMap64[] localCandidates = new RoaringNavigableMap64[1];
        ContainsRefiningGlobalIndexReader delegate =
                new StubContainsRefiningGlobalIndexReader() {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 3)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        localCandidates[0] = candidates.results();
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1)));
                    }
                };
        ContainsRefiningGlobalIndexReader wrapped =
                new UnionGlobalIndexReader(
                        Collections.singletonList(new OffsetGlobalIndexReader(delegate, 10L, 19L)));
        FieldRef fieldRef = new FieldRef(0, "text", DataTypes.STRING());

        Optional<GlobalIndexResult> coarse =
                wrapped.visitContainsCandidates(
                                fieldRef,
                                Collections.singletonList(BinaryString.fromString("first")),
                                resultOf(11, 13, 99))
                        .join();
        Optional<GlobalIndexResult> exact =
                wrapped.visitContainsConjunction(
                                fieldRef,
                                Collections.singletonList(BinaryString.fromString("first")),
                                resultOf(11, 13, 99))
                        .join();

        assertThat(coarse).isPresent();
        assertBitmapContainsExactly(coarse.get().results(), 11L, 13L);
        assertBitmapContainsExactly(localCandidates[0], 1L, 3L);
        assertThat(exact).isPresent();
        assertBitmapContainsExactly(exact.get().results(), 11L);
    }

    @Test
    void testContainsCoarseUsesExactSiblingCandidates() {
        RowType rowType = rowType();
        AtomicInteger coarseCalls = new AtomicInteger();
        AtomicInteger exactCalls = new AtomicInteger();
        RoaringNavigableMap64[] coarseCandidates = new RoaringNavigableMap64[1];
        ContainsRefiningGlobalIndexReader containsReader =
                new StubContainsRefiningGlobalIndexReader() {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        coarseCalls.incrementAndGet();
                        coarseCandidates[0] = candidates.results();
                        return CompletableFuture.completedFuture(Optional.of(resultOf(2, 3)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        exactCalls.incrementAndGet();
                        return CompletableFuture.completedFuture(Optional.of(resultOf(2)));
                    }
                };
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        fieldId == 0
                                                ? containsReader
                                                : readerReturning(resultOf(2, 3, 4))));
        PredicateBuilder builder = new PredicateBuilder(rowType);

        Optional<GlobalIndexResult> result =
                evaluator.evaluate(
                        PredicateBuilder.and(
                                builder.contains(0, BinaryString.fromString("needle")),
                                builder.equal(1, 42)));

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 2L);
        assertBitmapContainsExactly(coarseCandidates[0], 2L, 3L, 4L);
        assertThat(coarseCalls).hasValue(1);
        assertThat(exactCalls).hasValue(1);
        evaluator.close();
    }

    @Test
    void testGroupedContainsClipsSparseCandidatesWithoutExpandingRanges() {
        RowType type =
                RowType.of(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "text", DataTypes.STRING()));
        long rowCount = 2_000_000;
        Range shard = new Range(999_001, 1_000_000);
        long lastLocalRow = shard.count() - 1;
        RoaringNavigableMap64 liveRows = new RoaringNavigableMap64();
        for (long row = 0; row < rowCount; row += 2) {
            liveRows.add(row);
        }
        List<Long> localLiveRows = new ArrayList<>();
        for (long row = 1; row <= lastLocalRow; row += 2) {
            localLiveRows.add(row);
        }

        GlobalIndexReader siblingReader =
                new StubGlobalIndexReader(
                        new BitmapOnlyIndexResult(
                                GlobalIndexResult.fromRange(new Range(0, rowCount - 1)))) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
                            FieldRef fieldRef, Object literal) {
                        return CompletableFuture.completedFuture(Optional.of(result));
                    }
                };
        GlobalIndexReader textReader =
                new StubContainsRefiningGlobalIndexReader() {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        assertThat(candidates.results()).containsExactlyElementsOf(localLiveRows);
                        return CompletableFuture.completedFuture(
                                Optional.of(resultOf(1, lastLocalRow)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        assertThat(candidates.results()).containsExactly(1L, lastLocalRow);
                        return CompletableFuture.completedFuture(
                                Optional.of(resultOf(lastLocalRow)));
                    }
                };
        GlobalIndexReader shardReader =
                new OffsetGlobalIndexReader(textReader, shard.from, shard.to);
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate predicate =
                PredicateBuilder.and(
                        builder.greaterOrEqual(0, 0),
                        builder.contains(1, BinaryString.fromString("needle")));
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        type,
                        id -> Collections.singletonList(id == 0 ? siblingReader : shardReader))) {
            GlobalIndexEvaluator.Evaluation evaluation =
                    evaluator.evaluateWithContributingFields(predicate, liveRows).get();
            assertThat(evaluation.allPredicatesEvaluated()).isTrue();
            assertThat(evaluation.result().results()).containsExactly(shard.to);
        }
    }

    @Test
    void testContainsCoarseIsSkippedWhenExactSiblingIsEmpty() {
        RowType rowType = rowType();
        AtomicInteger coarseCalls = new AtomicInteger();
        AtomicInteger exactCalls = new AtomicInteger();
        ContainsRefiningGlobalIndexReader containsReader =
                new StubContainsRefiningGlobalIndexReader() {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        coarseCalls.incrementAndGet();
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
                            FieldRef fieldRef,
                            List<Object> literals,
                            GlobalIndexResult candidates) {
                        exactCalls.incrementAndGet();
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1)));
                    }
                };
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        fieldId == 0
                                                ? containsReader
                                                : readerReturning(resultOf())));
        PredicateBuilder builder = new PredicateBuilder(rowType);

        Optional<GlobalIndexResult> result =
                evaluator.evaluate(
                        PredicateBuilder.and(
                                builder.contains(0, BinaryString.fromString("needle")),
                                builder.equal(1, 42)));

        assertThat(result).isPresent();
        assertThat(result.get().results()).isEmpty();
        assertThat(coarseCalls).hasValue(0);
        assertThat(exactCalls).hasValue(0);
        evaluator.close();
    }

    @Test
    void testOrParallelMultipleFields() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2);
        GlobalIndexResult resultB = resultOf(3, 4);

        ConcurrentHashMap<Integer, GlobalIndexResult> fieldResults = new ConcurrentHashMap<>();
        fieldResults.put(0, resultA);
        fieldResults.put(1, resultB);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        readerReturning(fieldResults.get(fieldId))));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.or(builder.equal(0, 42), builder.equal(1, 99));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L, 2L, 3L, 4L);
        evaluator.close();
    }

    @Test
    void testOrReturnsEmptyWhenChildUnsupported() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId -> {
                            if (fieldId == 0) {
                                return Collections.singletonList(readerReturning(resultA));
                            }
                            return Collections.emptyList();
                        });

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.or(builder.equal(0, 42), builder.equal(1, 99));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isEmpty();
        evaluator.close();
    }

    @Test
    void testAndTracksOnlyEvaluatedFields() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                fieldId == 0
                                        ? Collections.singletonList(readerReturning(resultOf(42)))
                                        : Collections.emptyList());
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.and(builder.equal(0, 42), builder.equal(1, 99));

        Optional<GlobalIndexEvaluator.Evaluation> evaluation =
                evaluator.evaluateWithContributingFields(predicate);

        assertThat(evaluation).isPresent();
        assertThat(evaluation.get().contributingFieldIds()).containsExactly(0);
        assertThat(evaluation.get().allPredicatesEvaluated()).isFalse();
        assertBitmapContainsExactly(evaluation.get().result().results(), 42L);
        evaluator.close();
    }

    @Test
    void testRankingScopeDoesNotTurnUnsupportedOrBranchIntoEmpty() {
        RowType type = rowType();
        PredicateBuilder builder = new PredicateBuilder(type);
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        type,
                        id ->
                                id == 0
                                        ? Collections.singletonList(readerReturning(resultOf(0, 1)))
                                        : Collections.emptyList())) {
            Predicate exact = builder.equal(0, 0);
            Predicate unsupported = builder.equal(1, 1);
            RoaringNavigableMap64 rows = resultOf(0).results();
            assertThat(
                            evaluator.evaluateWithContributingFields(
                                    PredicateBuilder.or(exact, unsupported), rows))
                    .isEmpty();
            GlobalIndexEvaluator.Evaluation partial =
                    evaluator
                            .evaluateWithContributingFields(
                                    PredicateBuilder.and(exact, unsupported), rows)
                            .get();
            assertThat(partial.allPredicatesEvaluated()).isFalse();
            assertThat(partial.result().results()).containsExactly(0L);
        }
    }

    @Test
    void testSparseRankingBitmapDoesNotExpandRanges() {
        RoaringNavigableMap64 eligible =
                new RoaringNavigableMap64() {
                    @Override
                    public List<Range> toRangeList() {
                        throw new AssertionError("Ranking masks must remain bitmaps");
                    }
                };
        for (long row = 0; row < 2_000_000; row += 2) {
            eligible.add(row);
        }
        GlobalIndexResult indexed = GlobalIndexResult.fromRange(new Range(0, 1_999_999));
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType(), id -> Collections.singletonList(readerReturning(indexed)))) {
            GlobalIndexEvaluator.Evaluation evaluation =
                    evaluator
                            .evaluateWithContributingFields(
                                    new PredicateBuilder(rowType()).equal(0, 1), eligible)
                            .get();
            assertThat(evaluation.allPredicatesEvaluated()).isTrue();
            assertThat(evaluation.result().results().getLongCardinality()).isEqualTo(1_000_000);
            assertThat(evaluation.result().andNot(GlobalIndexResult.create(eligible)).results())
                    .isEmpty();
            assertThat(eligible.getLongCardinality()).isEqualTo(1_000_000);
        }
    }

    @Test
    void testEmptyLeafHasNoCandidateConditions() {
        RowType type = RowType.of(new DataField(0, "content", DataTypes.STRING()));
        Predicate predicate =
                new PredicateBuilder(type).contains(0, BinaryString.fromString("beta"));
        for (long[] rows : new long[][] {new long[0], new long[] {0}}) {
            GlobalIndexReader reader =
                    new StubGlobalIndexReader(resultOf(rows)) {
                        @Override
                        public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
                                FieldRef field, Object literal) {
                            return CompletableFuture.completedFuture(Optional.of(result));
                        }
                    };
            try (GlobalIndexEvaluator evaluator =
                    new GlobalIndexEvaluator(type, id -> Collections.singletonList(reader))) {
                GlobalIndexEvaluator.Evaluation evaluation =
                        evaluator.evaluateWithContributingFields(predicate).get();
                assertThat(evaluation.allPredicatesEvaluated()).isTrue();
                assertThat(evaluation.contributingFieldIds()).containsExactly(0);
                if (rows.length == 0) {
                    assertThat(evaluation.evaluatedPredicates()).isEmpty();
                } else {
                    assertThat(evaluation.evaluatedPredicates()).containsExactly(predicate);
                }
            }
        }
    }

    @Test
    void testEmptyAndDiscardsOnlyItsCandidateConditions() {
        RowType type =
                RowType.of(
                        new DataField(0, "value", DataTypes.INT()),
                        new DataField(1, "content", DataTypes.STRING()));
        GlobalIndexReader reader =
                new StubGlobalIndexReader(resultOf(0, 1)) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
                            FieldRef field, Object literal) {
                        return CompletableFuture.completedFuture(
                                Optional.of(literal.equals(8) ? resultOf() : resultOf(0, 1)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
                            FieldRef field, Object literal) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(0, 1)));
                    }
                };
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate empty = builder.equal(0, 8);
        Predicate matches = builder.equal(0, 7);
        Predicate candidate = builder.contains(1, BinaryString.fromString("beta"));
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(type, id -> Collections.singletonList(reader))) {
            for (Predicate dead :
                    Arrays.asList(
                            PredicateBuilder.and(empty, candidate),
                            PredicateBuilder.and(candidate, empty))) {
                for (Predicate filter :
                        Arrays.asList(
                                PredicateBuilder.or(dead, matches),
                                PredicateBuilder.or(matches, dead))) {
                    GlobalIndexEvaluator.Evaluation evaluation =
                            evaluator.evaluateWithContributingFields(filter).get();
                    assertThat(evaluation.result().results()).containsExactly(0L, 1L);
                    assertThat(evaluation.allPredicatesEvaluated()).isTrue();
                    assertThat(evaluation.evaluatedPredicates()).containsExactly(matches);
                }
            }
            GlobalIndexEvaluator.Evaluation live =
                    evaluator
                            .evaluateWithContributingFields(
                                    PredicateBuilder.or(
                                            PredicateBuilder.and(matches, candidate), empty))
                            .get();
            assertThat(live.evaluatedPredicates()).containsExactly(matches, candidate);
        }
    }

    @Test
    void testDiscardedOrBranchDoesNotContributeFields() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                fieldId == 0 || fieldId == 2
                                        ? Collections.singletonList(readerReturning(resultOf(42)))
                                        : Collections.emptyList());
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(
                        PredicateBuilder.or(builder.equal(0, 42), builder.equal(1, 99)),
                        builder.equal(2, 42));

        Optional<GlobalIndexEvaluator.Evaluation> evaluation =
                evaluator.evaluateWithContributingFields(predicate);

        assertThat(evaluation).isPresent();
        assertThat(evaluation.get().contributingFieldIds()).containsExactly(2);
        assertBitmapContainsExactly(evaluation.get().result().results(), 42L);
        evaluator.close();
    }

    @Test
    void testAndWithEmptyResultShortCircuits() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2, 3);
        GlobalIndexResult resultB = resultOf(10, 11);

        ConcurrentHashMap<Integer, GlobalIndexResult> fieldResults = new ConcurrentHashMap<>();
        fieldResults.put(0, resultA);
        fieldResults.put(1, resultB);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        readerReturning(fieldResults.get(fieldId))));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.and(builder.equal(0, 42), builder.equal(1, 99));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertThat(result.get().results().isEmpty()).isTrue();
        evaluator.close();
    }

    @Test
    void testParallelUsesMultipleThreads() {
        executor = Executors.newFixedThreadPool(3);
        RowType rowType = rowType();

        ConcurrentHashMap<String, Boolean> threadNames = new ConcurrentHashMap<>();

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        new StubGlobalIndexReader(resultOf(fieldId, fieldId + 10)) {
                                            @Override
                                            public CompletableFuture<Optional<GlobalIndexResult>>
                                                    visitEqual(FieldRef fieldRef, Object literal) {
                                                return CompletableFuture.supplyAsync(
                                                        () -> {
                                                            threadNames.put(
                                                                    Thread.currentThread()
                                                                            .getName(),
                                                                    true);
                                                            return Optional.ofNullable(result);
                                                        },
                                                        executor);
                                            }
                                        }));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(builder.equal(0, 1), builder.equal(1, 2), builder.equal(2, 3));

        evaluator.evaluate(predicate);

        assertThat(threadNames.size()).isGreaterThan(1);
        evaluator.close();
    }

    @Test
    void testNullExecutorFallsBackToSequential() {
        RowType rowType = rowType();

        AtomicInteger callCount = new AtomicInteger();

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId -> {
                            callCount.incrementAndGet();
                            return Collections.singletonList(
                                    readerReturning(resultOf(fieldId, fieldId + 10)));
                        });

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.and(builder.equal(0, 1), builder.equal(1, 2));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertThat(callCount.get()).isEqualTo(2);
        evaluator.close();
    }

    @Test
    void testNestedAndPredicateDoesNotDeadlockWithSmallPool() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2, 3, 4, 5);
        GlobalIndexResult resultB = resultOf(3, 4, 5, 6, 7);
        GlobalIndexResult resultC = resultOf(4, 5, 8, 9);

        ConcurrentHashMap<Integer, GlobalIndexResult> fieldResults = new ConcurrentHashMap<>();
        fieldResults.put(0, resultA);
        fieldResults.put(1, resultB);
        fieldResults.put(2, resultC);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        readerReturning(fieldResults.get(fieldId))));

        // and(a, b, c) builds as and(and(a, b), c) — nested binary tree
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(builder.equal(0, 1), builder.equal(1, 2), builder.equal(2, 3));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        // intersection of {1..5}, {3..7}, {4,5,8,9} -> {4,5}
        assertBitmapContainsExactly(result.get().results(), 4L, 5L);
        evaluator.close();
    }

    @Test
    void testNestedOrPredicateDoesNotDeadlockWithSmallPool() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2);
        GlobalIndexResult resultB = resultOf(3, 4);
        GlobalIndexResult resultC = resultOf(5, 6);

        ConcurrentHashMap<Integer, GlobalIndexResult> fieldResults = new ConcurrentHashMap<>();
        fieldResults.put(0, resultA);
        fieldResults.put(1, resultB);
        fieldResults.put(2, resultC);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        readerReturning(fieldResults.get(fieldId))));

        // or(a, b, c) builds as or(or(a, b), c) — nested binary tree
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.or(builder.equal(0, 1), builder.equal(1, 2), builder.equal(2, 3));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        // union of {1,2}, {3,4}, {5,6}
        assertBitmapContainsExactly(result.get().results(), 1L, 2L, 3L, 4L, 5L, 6L);
        evaluator.close();
    }

    @Test
    void testMixedNestedPredicateDoesNotDeadlockWithSmallPool() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2, 3, 4, 5);
        GlobalIndexResult resultB = resultOf(3, 4, 5, 6, 7);
        GlobalIndexResult resultC = resultOf(1, 2, 3, 10, 11);
        // Field c used for second OR child - distinct from field a/b

        ConcurrentHashMap<Integer, GlobalIndexResult> fieldResults = new ConcurrentHashMap<>();
        fieldResults.put(0, resultA);
        fieldResults.put(1, resultB);
        fieldResults.put(2, resultC);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        readerReturning(fieldResults.get(fieldId))));

        // AND(OR(a, b), OR(a, c)) — mixed nesting, different compound types
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(
                        PredicateBuilder.or(builder.equal(0, 1), builder.equal(1, 2)),
                        PredicateBuilder.or(builder.equal(0, 3), builder.equal(2, 4)));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        // OR(a, b) = union({1..5}, {3..7}) = {1..7}
        // OR(a, c) = union({1..5}, {1,2,3,10,11}) = {1,2,3,4,5,10,11}
        // AND = intersection = {1,2,3,4,5}
        assertBitmapContainsExactly(result.get().results(), 1L, 2L, 3L, 4L, 5L);
        evaluator.close();
    }

    @Test
    void testDeepMixedNestedPredicateDoesNotDeadlockWithSmallPool() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2, 3, 4, 5);
        GlobalIndexResult resultB = resultOf(2, 3, 4, 5, 6);
        GlobalIndexResult resultC = resultOf(3, 4, 5, 6, 7);

        ConcurrentHashMap<Integer, GlobalIndexResult> fieldResults = new ConcurrentHashMap<>();
        fieldResults.put(0, resultA);
        fieldResults.put(1, resultB);
        fieldResults.put(2, resultC);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Collections.singletonList(
                                        readerReturning(fieldResults.get(fieldId))));

        // AND(OR(AND(a, b), c), OR(AND(a, c), b)) — deep mixed nesting
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(
                        PredicateBuilder.or(
                                PredicateBuilder.and(builder.equal(0, 1), builder.equal(1, 2)),
                                builder.equal(2, 3)),
                        PredicateBuilder.or(
                                PredicateBuilder.and(builder.equal(0, 4), builder.equal(2, 5)),
                                builder.equal(1, 6)));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        // OR(AND(a,b), c): AND(a,b)={2,3,4,5}, c={3..7} => union={2,3,4,5,6,7}
        // OR(AND(a,c), b): AND(a,c)={3,4,5}, b={2..6} => union={2,3,4,5,6}
        // top AND: intersection = {2,3,4,5,6}
        assertBitmapContainsExactly(result.get().results(), 2L, 3L, 4L, 5L, 6L);
        evaluator.close();
    }

    @Test
    void testSameFieldPredicatesAccessedConcurrently() {
        executor = Executors.newFixedThreadPool(4);
        RowType rowType = rowType();

        CountDownLatch concurrentReads = new CountDownLatch(3);

        GlobalIndexReader concurrencyDetectingReader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
                            FieldRef fieldRef, Object literal) {
                        return CompletableFuture.supplyAsync(
                                () -> {
                                    concurrentReads.countDown();
                                    try {
                                        assertThat(concurrentReads.await(10, TimeUnit.SECONDS))
                                                .isTrue();
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        throw new RuntimeException(e);
                                    }
                                    // Roaring's cardinality cache is mutable, so each asynchronous
                                    // read must return its own bitmap.
                                    return Optional.of(resultOf(1, 2, 3, 4, 5));
                                },
                                executor);
                    }
                };

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, fieldId -> Collections.singletonList(concurrencyDetectingReader));

        // AND(a=1, a=2, a=3) — readers dispatch internally, concurrency comes from reader
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                PredicateBuilder.and(builder.equal(0, 1), builder.equal(0, 2), builder.equal(0, 3));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L, 2L, 3L, 4L, 5L);
        evaluator.close();
    }

    @Test
    void testMultipleReadersPerFieldCombinedWithAnd() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult readerResult1 = resultOf(1, 2, 3, 4, 5);
        GlobalIndexResult readerResult2 = resultOf(3, 4, 5, 6, 7);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                Arrays.asList(
                                        readerReturning(readerResult1),
                                        readerReturning(readerResult2)));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = builder.equal(0, 42);

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        // Multiple readers for same field are combined with AND (intersection)
        assertBitmapContainsExactly(result.get().results(), 3L, 4L, 5L);
        evaluator.close();
    }

    @Test
    void testShorterIndexPaddedToLongestRangeNotDroppedByAnd() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        // Field c (id 2) is an extra column of two multi-column indexes:
        //  - a short index covering rows [0,4] that matches the predicate at {1,3}
        //  - a long index covering rows [0,9] that matches the predicate at {1,3,7,8}
        // The evaluator AND-s both readers for the leaf. Padding the short index over its
        // unindexed tail (5..9) with an all-hit reader keeps the long index's tail matches.
        GlobalIndexReader shortIndexPadded =
                new UnionGlobalIndexReader(
                        Arrays.asList(
                                readerReturning(resultOf(1, 3)),
                                new ConstantGlobalIndexReader(
                                        GlobalIndexResult.fromRange(new Range(5, 9)))));
        GlobalIndexReader longIndex = readerReturning(resultOf(1, 3, 7, 8));

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, fieldId -> Arrays.asList(shortIndexPadded, longIndex));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Optional<GlobalIndexResult> result = evaluator.evaluate(builder.equal(2, 42));

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L, 3L, 7L, 8L);
        evaluator.close();
    }

    @Test
    void testShorterIndexWithoutPaddingDropsTailUnderAnd() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        // Same setup as above but WITHOUT padding the short index: AND drops the tail matches
        // {7,8}, which is exactly the bug the padding prevents.
        GlobalIndexReader shortIndex = readerReturning(resultOf(1, 3));
        GlobalIndexReader longIndex = readerReturning(resultOf(1, 3, 7, 8));

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Arrays.asList(shortIndex, longIndex));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Optional<GlobalIndexResult> result = evaluator.evaluate(builder.equal(2, 42));

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L, 3L);
        evaluator.close();
    }

    @Test
    void testNonFieldLeafPredicateDoesNotThrow() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        GlobalIndexResult resultA = resultOf(1, 2, 3);

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, fieldId -> Collections.singletonList(readerReturning(resultA)));

        // Manually build AND(alwaysTrue, a=1) to bypass PredicateBuilder simplification
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate =
                new CompoundPredicate(
                        And.INSTANCE,
                        Arrays.asList(PredicateBuilder.alwaysTrue(), builder.equal(0, 42)));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L, 2L, 3L);
        evaluator.close();
    }

    @Test
    void testIsNullAndIsNotNullSameFieldIsEmptyNotPruned() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();

        // A reader where IS NULL matches the null rows {3,7} and IS NOT NULL matches the
        // complementary non-null rows {1,2,4,5}. "a IS NULL AND a IS NOT NULL" must be the
        // intersection (empty). The old prune treated IS NULL as a constraining sibling and
        // dropped IS NOT NULL, wrongly yielding the null rows {3,7}.
        GlobalIndexReader nullAwareReader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(
                            FieldRef fieldRef) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(3, 7)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(
                            FieldRef fieldRef) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 2, 4, 5)));
                    }
                };

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, fieldId -> Collections.singletonList(nullAwareReader));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.and(builder.isNull(0), builder.isNotNull(0));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertThat(result.get().results().isEmpty()).isTrue();
        evaluator.close();
    }

    @Test
    void pruneGuardOnlyWhenAllDisjunctsRequireTheField() {
        PredicateBuilder builder =
                new PredicateBuilder(RowType.of(DataTypes.INT(), DataTypes.INT()));
        Predicate guard = builder.isNotNull(0);
        Predicate both = PredicateBuilder.and(builder.equal(0, 1), builder.equal(1, 2));
        Predicate either = PredicateBuilder.or(both, builder.equal(1, 3));
        assertThat(
                        GlobalIndexEvaluator.normalizedChildren(
                                (CompoundPredicate) PredicateBuilder.and(guard, either)))
                .containsExactly(guard, either);
        assertThat(
                        GlobalIndexEvaluator.normalizedChildren(
                                (CompoundPredicate)
                                        PredicateBuilder.and(builder.isNotNull(1), either)))
                .containsExactly(either);
    }

    @Test
    void testRedundantIsNotNullStillPrunedWithNullRejectingSibling() {
        executor = Executors.newFixedThreadPool(2);
        RowType rowType = rowType();
        AtomicBoolean isNotNullVisited = new AtomicBoolean();

        // "a = 42 AND a IS NOT NULL": a = 42 is null-rejecting, so IS NOT NULL is redundant and
        // pruned. An unsupported Optional.empty() child is ignored by AND evaluation, so the
        // result alone cannot prove pruning; record whether the visitor is invoked.
        GlobalIndexReader equalOnlyReader =
                new StubGlobalIndexReader(resultOf(1, 2, 3)) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(
                            FieldRef fieldRef) {
                        isNotNullVisited.set(true);
                        // Simulate a reader that cannot serve IS NOT NULL.
                        return CompletableFuture.completedFuture(Optional.empty());
                    }
                };

        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, fieldId -> Collections.singletonList(equalOnlyReader));

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = PredicateBuilder.and(builder.equal(0, 42), builder.isNotNull(0));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 1L, 2L, 3L);
        assertThat(isNotNullVisited).isFalse();
        evaluator.close();
    }

    @Test
    void testUnsupportedIsNaNFallsBack() {
        RowType rowType =
                new RowType(Collections.singletonList(new DataField(0, "a", DataTypes.DOUBLE())));
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId -> Collections.singletonList(new StubGlobalIndexReader(null)));

        Optional<GlobalIndexResult> result =
                evaluator.evaluate(new PredicateBuilder(rowType).isNaN(0));

        assertThat(result).isEmpty();
        evaluator.close();
    }

    @Test
    void testArrayContainsComposesAnyAndAllWithExistingBooleanEvaluation() {
        RowType rowType =
                new RowType(
                        Collections.singletonList(
                                new DataField(0, "tags", DataTypes.ARRAY(DataTypes.INT()))));
        GlobalIndexReader multiValueReader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContains(
                            FieldRef fieldRef, Object literal) {
                        if (Integer.valueOf(1).equals(literal)) {
                            return CompletableFuture.completedFuture(Optional.of(resultOf(1, 2)));
                        }
                        if (Integer.valueOf(2).equals(literal)) {
                            return CompletableFuture.completedFuture(Optional.of(resultOf(2, 3)));
                        }
                        return CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.createEmpty()));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitArraysOverlap(
                            FieldRef fieldRef, List<Object> literals) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 2, 3)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContainsAll(
                            FieldRef fieldRef, List<Object> literals) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(2)));
                    }
                };
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, fieldId -> Collections.singletonList(multiValueReader));
        PredicateBuilder builder = new PredicateBuilder(rowType);

        Optional<GlobalIndexResult> any =
                evaluator.evaluate(
                        PredicateBuilder.or(
                                builder.arrayContains(0, 1), builder.arrayContains(0, 2)));
        Optional<GlobalIndexResult> all =
                evaluator.evaluate(
                        PredicateBuilder.and(
                                builder.arrayContains(0, 1), builder.arrayContains(0, 2)));
        Optional<GlobalIndexResult> overlap =
                evaluator.evaluate(builder.arraysOverlap(0, Arrays.asList(1, 2)));
        Optional<GlobalIndexResult> containsAll =
                evaluator.evaluate(builder.arrayContainsAll(0, Arrays.asList(1, 2)));

        assertThat(any).isPresent();
        assertBitmapContainsExactly(any.get().results(), 1L, 2L, 3L);
        assertThat(all).isPresent();
        assertBitmapContainsExactly(all.get().results(), 2L);
        assertThat(overlap).isPresent();
        assertBitmapContainsExactly(overlap.get().results(), 1L, 2L, 3L);
        assertThat(containsAll).isPresent();
        assertBitmapContainsExactly(containsAll.get().results(), 2L);
        evaluator.close();
    }

    @Test
    void testArrayContainsFallbackAndReaderWrappers() {
        RowType rowType =
                new RowType(
                        Collections.singletonList(
                                new DataField(0, "tags", DataTypes.ARRAY(DataTypes.INT()))));
        Predicate predicate = new PredicateBuilder(rowType).arrayContains(0, 2);

        GlobalIndexEvaluator unsupported =
                new GlobalIndexEvaluator(
                        rowType,
                        fieldId -> Collections.singletonList(new StubGlobalIndexReader(null)));
        assertThat(unsupported.evaluate(predicate)).isEmpty();
        unsupported.close();

        GlobalIndexReader delegate =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContains(
                            FieldRef fieldRef, Object literal) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 3)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitArraysOverlap(
                            FieldRef fieldRef, List<Object> literals) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 3)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContainsAll(
                            FieldRef fieldRef, List<Object> literals) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 3)));
                    }
                };
        GlobalIndexReader wrapped =
                new UnionGlobalIndexReader(
                        Collections.singletonList(new OffsetGlobalIndexReader(delegate, 10L, 20L)));
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Collections.singletonList(wrapped));

        Optional<GlobalIndexResult> result = evaluator.evaluate(predicate);

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 11L, 13L);
        Optional<GlobalIndexResult> overlapResult =
                evaluator.evaluate(
                        new PredicateBuilder(rowType).arraysOverlap(0, Arrays.asList(2)));
        Optional<GlobalIndexResult> containsAllResult =
                evaluator.evaluate(
                        new PredicateBuilder(rowType).arrayContainsAll(0, Arrays.asList(2)));
        assertThat(overlapResult).isPresent();
        assertBitmapContainsExactly(overlapResult.get().results(), 11L, 13L);
        assertThat(containsAllResult).isPresent();
        assertBitmapContainsExactly(containsAllResult.get().results(), 11L, 13L);
        Optional<GlobalIndexResult> constantResult =
                new ConstantGlobalIndexReader(resultOf(4))
                        .visitArrayContains(
                                new FieldRef(0, "tags", DataTypes.ARRAY(DataTypes.INT())), 2)
                        .join();
        assertThat(constantResult).isPresent();
        assertBitmapContainsExactly(constantResult.get().results(), 4L);
        ConstantGlobalIndexReader constantReader = new ConstantGlobalIndexReader(resultOf(5));
        FieldRef fieldRef = new FieldRef(0, "tags", DataTypes.ARRAY(DataTypes.INT()));
        assertBitmapContainsExactly(
                constantReader
                        .visitArraysOverlap(fieldRef, Arrays.asList(2))
                        .join()
                        .get()
                        .results(),
                5L);
        assertBitmapContainsExactly(
                constantReader
                        .visitArrayContainsAll(fieldRef, Arrays.asList(2))
                        .join()
                        .get()
                        .results(),
                5L);
        evaluator.close();
    }

    @Test
    void testNotBetweenThroughUnionAndOffset() {
        RowType rowType = rowType();
        GlobalIndexReader delegate =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitNotBetween(
                            FieldRef fieldRef, Object from, Object to) {
                        return CompletableFuture.completedFuture(Optional.of(resultOf(1, 3)));
                    }
                };
        GlobalIndexReader wrapped =
                new UnionGlobalIndexReader(
                        Collections.singletonList(new OffsetGlobalIndexReader(delegate, 10L, 20L)));
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Collections.singletonList(wrapped));
        PredicateBuilder builder = new PredicateBuilder(rowType);

        Optional<GlobalIndexResult> result =
                evaluator.evaluate(builder.between(0, 1, 2).negate().get());

        assertThat(result).isPresent();
        assertBitmapContainsExactly(result.get().results(), 11L, 13L);
        evaluator.close();
    }

    @Test
    void testWrappedUnsupportedRangePredicatesFallBack() {
        RowType rowType = rowType();
        GlobalIndexReader wrapped =
                new UnionGlobalIndexReader(
                        Collections.singletonList(
                                new OffsetGlobalIndexReader(
                                        new StubGlobalIndexReader(null), 10L, 20L)));
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Collections.singletonList(wrapped));
        PredicateBuilder builder = new PredicateBuilder(rowType);

        assertThat(evaluator.evaluate(builder.between(0, 1, 2).negate().get())).isEmpty();
        assertThat(evaluator.evaluate(builder.between(0, 1, 2))).isEmpty();
        evaluator.close();
    }

    @Test
    void testConstantReaderReturnsFixedResultForIsNaNAndNotBetween() {
        GlobalIndexResult expected = resultOf(1, 2);
        GlobalIndexReader reader = new ConstantGlobalIndexReader(expected);
        FieldRef fieldRef = new FieldRef(0, "a", DataTypes.DOUBLE());

        assertThat(reader.visitIsNaN(fieldRef).join()).contains(expected);
        assertThat(reader.visitNotBetween(fieldRef, 1, 2).join()).contains(expected);
    }

    @Test
    void testOffsetDelegatesNegativePredicates() {
        FieldRef fieldRef = new FieldRef(0, "a", DataTypes.INT());
        AtomicBoolean isNotNullVisited = new AtomicBoolean();
        AtomicInteger notEqualVisits = new AtomicInteger();
        AtomicInteger notInVisits = new AtomicInteger();
        GlobalIndexReader delegate =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(
                            FieldRef fieldRef) {
                        isNotNullVisited.set(true);
                        return CompletableFuture.completedFuture(Optional.of(resultOf(0, 4)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
                            FieldRef fieldRef, Object literal) {
                        notEqualVisits.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                Optional.of(literal == null ? resultOf() : resultOf(1, 3)));
                    }

                    @Override
                    public CompletableFuture<Optional<GlobalIndexResult>> visitNotIn(
                            FieldRef fieldRef, List<Object> literals) {
                        notInVisits.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                Optional.of(literals.contains(null) ? resultOf() : resultOf(2)));
                    }
                };

        GlobalIndexReader reader = new OffsetGlobalIndexReader(delegate, 10L, 15L);

        assertBitmapContainsExactly(
                reader.visitIsNotNull(fieldRef).join().get().results(), 10L, 14L);
        assertBitmapContainsExactly(
                reader.visitNotEqual(fieldRef, 5).join().get().results(), 11L, 13L);
        assertBitmapContainsExactly(
                reader.visitNotIn(fieldRef, Arrays.asList(5, 6)).join().get().results(), 12L);
        assertThat(reader.visitNotEqual(fieldRef, null).join().get().results().isEmpty()).isTrue();
        assertThat(
                        reader.visitNotIn(fieldRef, Arrays.asList(5, null))
                                .join()
                                .get()
                                .results()
                                .isEmpty())
                .isTrue();
        assertThat(isNotNullVisited).isTrue();
        assertThat(notEqualVisits).hasValue(2);
        assertThat(notInVisits).hasValue(2);
    }

    @Test
    void testNullPredicate() {
        RowType rowType = rowType();
        GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Collections.emptyList());

        Optional<GlobalIndexResult> result = evaluator.evaluate(null);

        assertThat(result).isEmpty();
        evaluator.close();
    }

    @Test
    void testUnionReaderClosesRemainingReadersAfterFailure() {
        AtomicBoolean secondClosed = new AtomicBoolean();
        GlobalIndexReader failingReader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public void close() throws IOException {
                        throw new IOException("expected close failure");
                    }
                };
        GlobalIndexReader secondReader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public void close() {
                        secondClosed.set(true);
                    }
                };

        UnionGlobalIndexReader union =
                new UnionGlobalIndexReader(Arrays.asList(failingReader, secondReader));

        assertThatThrownBy(union::close)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("expected close failure");
        assertThat(secondClosed).isTrue();
    }

    @Test
    void testUnionReaderReportsVectorSearchDuration() {
        AtomicInteger callbacks = new AtomicInteger();
        GlobalIndexReader reader =
                new StubGlobalIndexReader(null) {
                    @Override
                    public CompletableFuture<Optional<ScoredGlobalIndexResult>> visitVectorSearch(
                            VectorSearch vectorSearch) {
                        return CompletableFuture.completedFuture(Optional.empty());
                    }
                };
        UnionGlobalIndexReader union =
                new UnionGlobalIndexReader(
                        Collections.singletonList(reader), ignored -> callbacks.incrementAndGet());

        union.visitVectorSearch(new VectorSearch(new float[] {1}, 1, "test")).join();

        assertThat(callbacks).hasValue(1);
    }

    private static void assertBitmapContainsExactly(
            RoaringNavigableMap64 bitmap, long... expected) {
        assertThat(bitmap.getLongCardinality()).isEqualTo(expected.length);
        for (long val : expected) {
            assertThat(bitmap.contains(val)).isTrue();
        }
    }

    private static final class BitmapOnlyIndexResult implements GlobalIndexResult {

        private final RoaringNavigableMap64 rows =
                new RoaringNavigableMap64() {
                    @Override
                    public List<Range> toRangeList() {
                        throw new AssertionError(
                                "Grouped CONTAINS candidates must stay compressed");
                    }
                };

        private BitmapOnlyIndexResult(GlobalIndexResult result) {
            rows.or(result.results());
        }

        @Override
        public RoaringNavigableMap64 results() {
            return rows;
        }

        @Override
        public GlobalIndexResult and(GlobalIndexResult other) {
            // Retain the range guard after each candidate intersection.
            return new BitmapOnlyIndexResult(GlobalIndexResult.super.and(other));
        }
    }

    private static class StubGlobalIndexReader implements GlobalIndexReader {

        protected final GlobalIndexResult result;

        StubGlobalIndexReader(GlobalIndexResult result) {
            this.result = result;
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.ofNullable(result));
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
            return CompletableFuture.completedFuture(Optional.ofNullable(result));
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(FieldRef fieldRef) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitStartsWith(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitEndsWith(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitLike(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitLessThan(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitLessOrEqual(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterThan(
                FieldRef fieldRef, Object literal) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitIn(
                FieldRef fieldRef, List<Object> literals) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<GlobalIndexResult>> visitNotIn(
                FieldRef fieldRef, List<Object> literals) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public void close() throws IOException {}
    }

    private abstract static class StubContainsRefiningGlobalIndexReader
            extends StubGlobalIndexReader implements ContainsRefiningGlobalIndexReader {

        private StubContainsRefiningGlobalIndexReader() {
            super(null);
        }
    }
}
