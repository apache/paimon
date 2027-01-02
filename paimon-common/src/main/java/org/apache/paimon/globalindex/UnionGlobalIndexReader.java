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

import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.LongConsumer;

/**
 * A {@link GlobalIndexReader} that combines results from multiple readers by performing a union
 * (OR) operation on their results.
 */
public class UnionGlobalIndexReader
        implements ContainsRefiningGlobalIndexReader, RangePlanningGlobalIndexReader {

    private final List<GlobalIndexReader> readers;
    private final LongConsumer durationConsumer;

    public UnionGlobalIndexReader(List<GlobalIndexReader> readers) {
        this(readers, null);
    }

    UnionGlobalIndexReader(List<GlobalIndexReader> readers, LongConsumer durationConsumer) {
        if (readers.size() <= 1) {
            this.readers = readers;
        } else {
            this.readers = new ArrayList<>(readers.size());
            for (GlobalIndexReader reader : readers) {
                this.readers.add(
                        reader.getClass() == OffsetGlobalIndexReader.class
                                ? ((OffsetGlobalIndexReader) reader).forUnion()
                                : reader);
            }
        }
        this.durationConsumer = durationConsumer;
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
        return unionAsync(reader -> reader.visitIsNotNull(fieldRef));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(FieldRef fieldRef) {
        return unionAsync(reader -> reader.visitIsNull(fieldRef));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitBBoxIntersects(
            FieldRef fieldRef, double minX, double minY, double maxX, double maxY) {
        return unionAsync(reader -> reader.visitBBoxIntersects(fieldRef, minX, minY, maxX, maxY));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitStartsWith(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitStartsWith(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEndsWith(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitEndsWith(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitContains(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        if (candidates != null && candidates.results().isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }
        return unionAsync(
                reader ->
                        reader instanceof ContainsRefiningGlobalIndexReader
                                ? ((ContainsRefiningGlobalIndexReader) reader)
                                        .visitContainsCandidates(fieldRef, literals, candidates)
                                : visitContainsConjunctionFallback(
                                        reader, fieldRef, literals, candidates));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        if (candidates != null && candidates.results().isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }
        return unionAsync(
                reader ->
                        reader instanceof ContainsRefiningGlobalIndexReader
                                ? ((ContainsRefiningGlobalIndexReader) reader)
                                        .visitContainsConjunction(fieldRef, literals, candidates)
                                : visitContainsConjunctionFallback(
                                        reader, fieldRef, literals, candidates));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNonFieldLeaf(
            LeafPredicate predicate) {
        return unionAsync(reader -> reader.visitNonFieldLeaf(predicate));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitTextMatch(
            FieldRef fieldRef, String query, boolean all, String options) {
        return unionAsync(reader -> reader.visitTextMatch(fieldRef, query, all, options));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContains(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitArrayContains(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArraysOverlap(
            FieldRef fieldRef, List<Object> literals) {
        return unionAsync(reader -> reader.visitArraysOverlap(fieldRef, literals));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContainsAll(
            FieldRef fieldRef, List<Object> literals) {
        return unionAsync(reader -> reader.visitArrayContainsAll(fieldRef, literals));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLike(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitLike(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessThan(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitLessThan(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitGreaterOrEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitNotEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessOrEqual(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitLessOrEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterThan(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitGreaterThan(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIn(
            FieldRef fieldRef, List<Object> literals) {
        return unionAsync(reader -> reader.visitIn(fieldRef, literals));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotIn(
            FieldRef fieldRef, List<Object> literals) {
        return unionAsync(reader -> reader.visitNotIn(fieldRef, literals));
    }

    @Override
    public Optional<RangeScan> planRange(
            FieldRef fieldRef, Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        long start = durationConsumer == null ? 0L : System.nanoTime();
        List<RangeScan> scans = new ArrayList<>(readers.size());
        boolean boundsOnly = false;
        for (GlobalIndexReader reader : readers) {
            Optional<RangeScan> scan =
                    RangePlanningGlobalIndexReader.planRange(
                            reader, fieldRef, from, to, fromInclusive, toInclusive);
            // A union needs every shard. Do not start any scans until all shards agree.
            if (!scan.isPresent()) {
                recordDuration(start);
                return Optional.empty();
            }
            // Keep planning: a later shard may rule out the individual bounds as well.
            boundsOnly |= scan.get() == RangeScan.BOUNDS_ONLY;
            scans.add(scan.get());
        }
        if (boundsOnly) {
            recordDuration(start);
            return Optional.of(RangeScan.BOUNDS_ONLY);
        }
        return Optional.of(() -> unionAsync(scans, RangeScan::execute, start));
    }

    private void recordDuration(long start) {
        if (durationConsumer != null) {
            durationConsumer.accept(System.nanoTime() - start);
        }
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitBetween(
            FieldRef fieldRef, Object from, Object to) {
        return unionAsync(reader -> reader.visitBetween(fieldRef, from, to));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotBetween(
            FieldRef fieldRef, Object from, Object to) {
        return unionAsync(reader -> reader.visitNotBetween(fieldRef, from, to));
    }

    @Override
    public CompletableFuture<Optional<ScoredGlobalIndexResult>> visitVectorSearch(
            VectorSearch vectorSearch) {
        long start = durationConsumer == null ? 0L : System.nanoTime();
        List<CompletableFuture<Optional<ScoredGlobalIndexResult>>> futures =
                new ArrayList<>(readers.size());
        for (GlobalIndexReader reader : readers) {
            futures.add(reader.visitVectorSearch(vectorSearch));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(
                        v -> {
                            List<ScoredGlobalIndexResult> results = new ArrayList<>(futures.size());
                            for (CompletableFuture<Optional<ScoredGlobalIndexResult>> f : futures) {
                                Optional<ScoredGlobalIndexResult> current = f.join();
                                if (current.isPresent()) {
                                    results.add(current.get());
                                }
                            }
                            if (results.isEmpty()) {
                                return Optional.<ScoredGlobalIndexResult>empty();
                            }
                            return Optional.of(ScoredGlobalIndexResult.merge(results));
                        })
                .whenComplete((ignored, throwable) -> recordDuration(start));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitTopN(TopN topN) {
        return unionAsync(reader -> reader.visitTopN(topN));
    }

    private CompletableFuture<Optional<GlobalIndexResult>> unionAsync(
            Function<GlobalIndexReader, CompletableFuture<Optional<GlobalIndexResult>>> visitor) {
        return unionAsync(readers, visitor, durationConsumer == null ? 0L : System.nanoTime());
    }

    private <T> CompletableFuture<Optional<GlobalIndexResult>> unionAsync(
            List<T> inputs,
            Function<T, CompletableFuture<Optional<GlobalIndexResult>>> visitor,
            long start) {
        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(inputs.size());
        for (T input : inputs) {
            futures.add(visitor.apply(input));
        }
        CompletableFuture<Optional<GlobalIndexResult>> result =
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                        .thenApply(ignored -> merge(futures));
        if (durationConsumer != null) {
            return result.whenComplete((ignored, throwable) -> recordDuration(start));
        }
        return result;
    }

    private static Optional<GlobalIndexResult> merge(
            List<CompletableFuture<Optional<GlobalIndexResult>>> futures) {
        if (futures.size() <= 1) {
            return futures.isEmpty() ? Optional.empty() : futures.get(0).join();
        }

        boolean allBitmaps = true;
        for (CompletableFuture<Optional<GlobalIndexResult>> future : futures) {
            Optional<GlobalIndexResult> current = future.join();
            if (!current.isPresent()) {
                return Optional.empty();
            }
            allBitmaps &= current.get() instanceof BitmapGlobalIndexResult;
        }
        if (allBitmaps) {
            // Inputs can be cached or shared between lookups. Only mutate our own accumulator.
            RoaringNavigableMap64 union = new RoaringNavigableMap64();
            List<Range> candidateRanges = null;
            for (CompletableFuture<Optional<GlobalIndexResult>> future : futures) {
                BitmapGlobalIndexResult current = (BitmapGlobalIndexResult) future.join().get();
                current.addTo(union);
                if (!current.isExact()) {
                    if (candidateRanges == null) {
                        candidateRanges = new ArrayList<>();
                    }
                    candidateRanges.addAll(current.candidateRanges());
                }
            }
            return Optional.of(
                    candidateRanges == null
                            ? GlobalIndexResult.create(union)
                            : GlobalIndexResult.createWithCandidates(union, candidateRanges));
        }

        // Preserve the original merge order and semantics of TopN, scored and custom results.
        GlobalIndexResult union = futures.get(0).join().get();
        for (int i = 1; i < futures.size(); i++) {
            union = union.or(futures.get(i).join().get());
        }
        return Optional.of(union);
    }

    private CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunctionFallback(
            GlobalIndexReader reader,
            FieldRef fieldRef,
            List<Object> literals,
            @Nullable GlobalIndexResult candidates) {
        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(literals.size());
        for (Object literal : literals) {
            futures.add(reader.visitContains(fieldRef, literal));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            Optional<GlobalIndexResult> result = Optional.empty();
                            for (CompletableFuture<Optional<GlobalIndexResult>> future : futures) {
                                Optional<GlobalIndexResult> current = future.join();
                                if (!current.isPresent()) {
                                    continue;
                                }
                                result =
                                        Optional.of(
                                                result.isPresent()
                                                        ? result.get().and(current.get())
                                                        : current.get());
                            }
                            if (result.isPresent() && candidates != null) {
                                result = Optional.of(result.get().and(candidates));
                            }
                            return result;
                        });
    }

    @Override
    public void close() throws IOException {
        try {
            IOUtils.closeAll(readers);
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to close union global index readers", e);
        }
    }
}
