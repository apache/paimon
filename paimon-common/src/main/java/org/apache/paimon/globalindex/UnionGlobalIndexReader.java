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
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.utils.IOUtils;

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
public class UnionGlobalIndexReader implements ContainsRefiningGlobalIndexReader {

    private final List<GlobalIndexReader> readers;
    private final LongConsumer durationConsumer;
    @Nullable private final SortedFileIndexPlanner dictionaryScanPlanner;

    public UnionGlobalIndexReader(List<GlobalIndexReader> readers) {
        this(readers, null);
    }

    UnionGlobalIndexReader(List<GlobalIndexReader> readers, LongConsumer durationConsumer) {
        this(readers, durationConsumer, null);
    }

    UnionGlobalIndexReader(
            List<GlobalIndexReader> readers,
            LongConsumer durationConsumer,
            @Nullable SortedFileIndexPlanner dictionaryScanPlanner) {
        this.readers = readers;
        this.durationConsumer = durationConsumer;
        this.dictionaryScanPlanner = dictionaryScanPlanner;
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
        return unionDictionaryScan(
                planner -> planner.visitEndsWith(fieldRef, literal),
                reader -> reader.visitEndsWith(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
            FieldRef fieldRef, Object literal) {
        return unionDictionaryScan(
                planner -> planner.visitContains(fieldRef, literal),
                reader -> reader.visitContains(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        if (candidates != null && candidates.results().isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }
        if (!canScanContains(fieldRef, literals)) {
            return CompletableFuture.completedFuture(Optional.empty());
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
        if (!canScanContains(fieldRef, literals)) {
            return CompletableFuture.completedFuture(Optional.empty());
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
        return unionDictionaryScan(
                planner -> planner.visitLike(fieldRef, literal),
                reader -> reader.visitLike(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessThan(
            FieldRef fieldRef, Object literal) {
        return unionDictionaryScan(
                planner -> planner.visitLessThan(fieldRef, literal),
                reader -> reader.visitLessThan(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
            FieldRef fieldRef, Object literal) {
        return unionDictionaryScan(
                planner -> planner.visitGreaterOrEqual(fieldRef, literal),
                reader -> reader.visitGreaterOrEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitNotEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessOrEqual(
            FieldRef fieldRef, Object literal) {
        return unionDictionaryScan(
                planner -> planner.visitLessOrEqual(fieldRef, literal),
                reader -> reader.visitLessOrEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
            FieldRef fieldRef, Object literal) {
        return unionAsync(reader -> reader.visitEqual(fieldRef, literal));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterThan(
            FieldRef fieldRef, Object literal) {
        return unionDictionaryScan(
                planner -> planner.visitGreaterThan(fieldRef, literal),
                reader -> reader.visitGreaterThan(fieldRef, literal));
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
    public CompletableFuture<Optional<GlobalIndexResult>> visitRange(
            FieldRef fieldRef, Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        return unionAsync(
                reader -> reader.visitRange(fieldRef, from, to, fromInclusive, toInclusive));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitBetween(
            FieldRef fieldRef, Object from, Object to) {
        return unionDictionaryScan(
                planner -> planner.visitBetween(fieldRef, from, to),
                reader -> reader.visitBetween(fieldRef, from, to));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotBetween(
            FieldRef fieldRef, Object from, Object to) {
        return unionDictionaryScan(
                planner -> planner.visitNotBetween(fieldRef, from, to),
                reader -> reader.visitNotBetween(fieldRef, from, to));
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
                .whenComplete(
                        (ignored, throwable) -> {
                            if (durationConsumer != null) {
                                durationConsumer.accept(System.nanoTime() - start);
                            }
                        });
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitTopN(TopN topN) {
        return unionAsync(reader -> reader.visitTopN(topN));
    }

    private boolean canScanContains(FieldRef fieldRef, List<Object> literals) {
        return dictionaryScanPlanner == null
                || literals.stream()
                        .allMatch(
                                literal ->
                                        dictionaryScanPlanner
                                                .visitContains(fieldRef, literal)
                                                .isPresent());
    }

    private CompletableFuture<Optional<GlobalIndexResult>> unionDictionaryScan(
            Function<SortedFileIndexPlanner, Optional<List<GlobalIndexIOMeta>>> plan,
            Function<GlobalIndexReader, CompletableFuture<Optional<GlobalIndexResult>>> visitor) {
        // Check all candidate files before allowing any child to open a dictionary.
        if (dictionaryScanPlanner != null && !plan.apply(dictionaryScanPlanner).isPresent()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return unionAsync(visitor);
    }

    private CompletableFuture<Optional<GlobalIndexResult>> unionAsync(
            Function<GlobalIndexReader, CompletableFuture<Optional<GlobalIndexResult>>> visitor) {
        long start = durationConsumer == null ? 0L : System.nanoTime();
        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(readers.size());
        for (GlobalIndexReader reader : readers) {
            futures.add(visitor.apply(reader));
        }
        CompletableFuture<Optional<GlobalIndexResult>> result =
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                        .thenApply(
                                v -> {
                                    Optional<GlobalIndexResult> union = Optional.empty();
                                    for (CompletableFuture<Optional<GlobalIndexResult>> f :
                                            futures) {
                                        Optional<GlobalIndexResult> current = f.join();
                                        if (!current.isPresent()) {
                                            return Optional.empty();
                                        }
                                        if (!union.isPresent()) {
                                            union = current;
                                        } else {
                                            union = Optional.of(union.get().or(current.get()));
                                        }
                                    }
                                    return union;
                                });
        if (durationConsumer != null) {
            return result.whenComplete(
                    (ignored, throwable) -> durationConsumer.accept(System.nanoTime() - start));
        }
        return result;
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
