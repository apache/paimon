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

import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/** Filters ANN candidates against shard data before selecting Top-K. */
final class VectorSearchPostFilter {
    private static final int MAX_BATCH_CANDIDATES = 1 << 20;

    private VectorSearchPostFilter() {}

    @FunctionalInterface
    interface AnnSearch {
        CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> search(
                float[][] queries, int limit, @Nullable RoaringNavigableMap64 rows);
    }

    static <T, R> CompletableFuture<R> mapBatchResult(
            CompletableFuture<T> batch, Function<T, R> mapper) {
        CompletableFuture<R> result = batch.thenApply(mapper);
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        batch.cancel(false);
                    }
                });
        return result;
    }

    static int candidateLimit(int topK, int factor, int required, long shardSize) {
        if (topK <= 0 || factor <= 0 || required <= 0 || shardSize <= 0) {
            throw new IllegalArgumentException("Invalid post-filter candidate limits");
        }
        return (int)
                Math.min(
                        Integer.MAX_VALUE,
                        Math.min(shardSize, Math.max((long) topK * factor, required)));
    }

    static CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> search(
            float[][] vectors,
            int candidates,
            int required,
            Range range,
            @Nullable RoaringNavigableMap64 include,
            @Nullable RoaringNavigableMap64 exactMatches,
            AnnSearch retrieve,
            Function<RoaringNavigableMap64, RoaringNavigableMap64> check,
            Runnable close) {
        List<Optional<ScoredGlobalIndexResult>> results = new ArrayList<>(vectors.length);
        AtomicBoolean cancelled = new AtomicBoolean();
        Runnable checkCancelled =
                () -> {
                    if (cancelled.get()) {
                        throw new CancellationException();
                    }
                };
        int chunkSize = Math.max(1, MAX_BATCH_CANDIDATES / candidates);
        CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
        for (int start = 0; start < vectors.length; start += chunkSize) {
            float[][] batch =
                    Arrays.copyOfRange(vectors, start, Math.min(vectors.length, start + chunkSize));
            // Do not submit from the native completion thread: it may still hold
            // the only permit of a SemaphoredDelegatingExecutor.
            chain =
                    chain.thenComposeAsync(
                                    ignored ->
                                            searchBatch(
                                                    batch,
                                                    candidates,
                                                    required,
                                                    include,
                                                    exactMatches,
                                                    retrieve,
                                                    checkCancelled))
                            .thenAcceptAsync(
                                    values -> {
                                        checkCancelled.run();
                                        if (values.size() != batch.length) {
                                            throw new IllegalStateException(
                                                    "Vector index returned the wrong query count");
                                        }
                                        results.addAll(
                                                filter(
                                                        values,
                                                        required,
                                                        range,
                                                        include,
                                                        exactMatches,
                                                        check));
                                    });
        }
        // Expose only a downstream stage. Cancelling it cannot skip cleanup or
        // close the reader while an in-flight native request still uses it.
        CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> output =
                chain.whenComplete((ignored, failure) -> close.run()).thenApply(ignored -> results);
        output.whenComplete(
                (ignored, failure) -> {
                    if (output.isCancelled()) {
                        cancelled.set(true);
                    }
                });
        return output;
    }

    private static CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> searchBatch(
            float[][] batch,
            int candidates,
            int required,
            @Nullable RoaringNavigableMap64 include,
            @Nullable RoaringNavigableMap64 exactMatches,
            AnnSearch retrieve,
            Runnable checkCancelled) {
        checkCancelled.run();
        CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> ann =
                retrieve.search(batch, candidates, include);
        if (exactMatches == null || exactMatches.isEmpty()) {
            return ann;
        }
        // The native completion thread may still hold the only search permit.
        return ann.thenComposeAsync(
                hits -> {
                    for (Optional<ScoredGlobalIndexResult> hit : hits) {
                        if (!hit.isPresent() || !covers(hit.get().results(), exactMatches)) {
                            checkCancelled.run();
                            return retrieve.search(batch, required, exactMatches)
                                    .thenApply(extra -> mergeCandidates(hits, extra));
                        }
                    }
                    return CompletableFuture.completedFuture(hits);
                });
    }

    private static boolean covers(RoaringNavigableMap64 hits, RoaringNavigableMap64 exactMatches) {
        return hits.getLongCardinality() >= exactMatches.getLongCardinality()
                && RoaringNavigableMap64.and(hits, exactMatches).equals(exactMatches);
    }

    private static List<Optional<ScoredGlobalIndexResult>> mergeCandidates(
            List<Optional<ScoredGlobalIndexResult>> hits,
            List<Optional<ScoredGlobalIndexResult>> indexed) {
        if (indexed.size() != hits.size()) {
            throw new IllegalStateException("Vector index returned the wrong query count");
        }
        List<Optional<ScoredGlobalIndexResult>> merged = new ArrayList<>(hits.size());
        for (int i = 0; i < hits.size(); i++) {
            Optional<ScoredGlobalIndexResult> hit = hits.get(i);
            Optional<ScoredGlobalIndexResult> extra = indexed.get(i);
            if (hit.isPresent() && extra.isPresent()) {
                merged.add(Optional.of(hit.get().or(extra.get())));
            } else {
                merged.add(hit.isPresent() ? hit : extra);
            }
        }
        return merged;
    }

    private static List<Optional<ScoredGlobalIndexResult>> filter(
            List<Optional<ScoredGlobalIndexResult>> values,
            int required,
            Range range,
            @Nullable RoaringNavigableMap64 include,
            @Nullable RoaringNavigableMap64 exactMatches,
            Function<RoaringNavigableMap64, RoaringNavigableMap64> check) {
        RoaringNavigableMap64 candidates = new RoaringNavigableMap64();
        for (Optional<ScoredGlobalIndexResult> value : values) {
            if (value.isPresent()) {
                for (long id : value.get().results()) {
                    if (id < range.from
                            || id > range.to
                            || (include != null && !include.contains(id))) {
                        throw new IllegalStateException("Vector candidate lies outside its source");
                    }
                    candidates.add(id);
                }
            }
        }
        // Only read filter columns for candidates not already confirmed by the scalar index.
        RoaringNavigableMap64 matched = new RoaringNavigableMap64();
        if (exactMatches != null && !exactMatches.isEmpty()) {
            matched = RoaringNavigableMap64.and(candidates, exactMatches);
            candidates.andNot(exactMatches);
        }
        if (!candidates.isEmpty()) {
            matched.or(RoaringNavigableMap64.and(check.apply(candidates), candidates));
        }
        List<Optional<ScoredGlobalIndexResult>> filtered = new ArrayList<>(values.size());
        for (Optional<ScoredGlobalIndexResult> value : values) {
            if (!value.isPresent()) {
                filtered.add(Optional.empty());
                continue;
            }
            ScoredGlobalIndexResult candidate = value.get();
            RoaringNavigableMap64 ids = RoaringNavigableMap64.and(candidate.results(), matched);
            ScoredGlobalIndexResult selected =
                    ScoredGlobalIndexResult.create(ids, candidate.scoreGetter()).topK(required);
            Map<Long, Float> scores = new HashMap<>();
            for (long id : selected.results()) {
                scores.put(id, selected.scoreGetter().score(id));
            }
            filtered.add(
                    Optional.of(ScoredGlobalIndexResult.create(selected.results(), scores::get)));
        }
        return filtered;
    }
}
