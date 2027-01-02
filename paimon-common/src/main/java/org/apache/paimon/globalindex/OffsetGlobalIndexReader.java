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

import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.BatchVectorSearch;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FullTextSearch;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * A {@link GlobalIndexReader} that wraps another reader and applies an offset to all row IDs in the
 * results.
 */
public class OffsetGlobalIndexReader
        implements ContainsRefiningGlobalIndexReader, RangePlanningGlobalIndexReader {

    private final GlobalIndexReader wrapped;
    private final long offset;
    private final long to;
    private final boolean forUnion;

    public OffsetGlobalIndexReader(GlobalIndexReader wrapped, long offset, long to) {
        this(wrapped, offset, to, false);
    }

    private OffsetGlobalIndexReader(
            GlobalIndexReader wrapped, long offset, long to, boolean forUnion) {
        this.wrapped = wrapped;
        this.offset = offset;
        this.to = to;
        this.forUnion = forUnion;
    }

    // Keep candidate translation and range planning local to the shard. Only the union may
    // consume a pending offset, so never change a reader shared with another lookup.
    OffsetGlobalIndexReader forUnion() {
        return offset == 0 ? this : new OffsetGlobalIndexReader(wrapped, offset, to, true);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
        return wrapped.visitIsNotNull(fieldRef).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(FieldRef fieldRef) {
        return wrapped.visitIsNull(fieldRef).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitStartsWith(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitStartsWith(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEndsWith(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitEndsWith(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitContains(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        GlobalIndexResult localCandidates = localCandidates(candidates);
        if (localCandidates != null && localCandidates.results().isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }
        CompletableFuture<Optional<GlobalIndexResult>> result =
                wrapped instanceof ContainsRefiningGlobalIndexReader
                        ? ((ContainsRefiningGlobalIndexReader) wrapped)
                                .visitContainsCandidates(fieldRef, literals, localCandidates)
                        : visitContainsConjunctionFallback(fieldRef, literals, localCandidates);
        return result.thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        GlobalIndexResult localCandidates = localCandidates(candidates);
        if (localCandidates != null && localCandidates.results().isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }

        CompletableFuture<Optional<GlobalIndexResult>> result;
        if (wrapped instanceof ContainsRefiningGlobalIndexReader) {
            result =
                    ((ContainsRefiningGlobalIndexReader) wrapped)
                            .visitContainsConjunction(fieldRef, literals, localCandidates);
        } else {
            result = visitContainsConjunctionFallback(fieldRef, literals, localCandidates);
        }
        return result.thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNonFieldLeaf(
            LeafPredicate predicate) {
        return wrapped.visitNonFieldLeaf(predicate).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitTextMatch(
            FieldRef fieldRef, String query, boolean all, String options) {
        return wrapped.visitTextMatch(fieldRef, query, all, options).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContains(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitArrayContains(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArraysOverlap(
            FieldRef fieldRef, List<Object> literals) {
        return wrapped.visitArraysOverlap(fieldRef, literals).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContainsAll(
            FieldRef fieldRef, List<Object> literals) {
        return wrapped.visitArrayContainsAll(fieldRef, literals).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLike(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitLike(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessThan(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitLessThan(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitGreaterOrEqual(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitNotEqual(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessOrEqual(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitLessOrEqual(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitEqual(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterThan(
            FieldRef fieldRef, Object literal) {
        return wrapped.visitGreaterThan(fieldRef, literal).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIn(
            FieldRef fieldRef, List<Object> literals) {
        return wrapped.visitIn(fieldRef, literals).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotIn(
            FieldRef fieldRef, List<Object> literals) {
        return wrapped.visitNotIn(fieldRef, literals).thenApply(this::applyOffset);
    }

    @Override
    public Optional<RangeScan> planRange(
            FieldRef fieldRef, Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        Optional<RangeScan> scan =
                RangePlanningGlobalIndexReader.planRange(
                        wrapped, fieldRef, from, to, fromInclusive, toInclusive);
        if (!scan.isPresent() || scan.get() == RangeScan.BOUNDS_ONLY) {
            return scan;
        }
        return Optional.of(() -> scan.get().execute().thenApply(this::applyOffset));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitBetween(
            FieldRef fieldRef, Object from, Object to) {
        return wrapped.visitBetween(fieldRef, from, to).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotBetween(
            FieldRef fieldRef, Object from, Object to) {
        return wrapped.visitNotBetween(fieldRef, from, to).thenApply(this::applyOffset);
    }

    @Override
    public CompletableFuture<Optional<ScoredGlobalIndexResult>> visitVectorSearch(
            VectorSearch vectorSearch) {
        return wrapped.visitVectorSearch(vectorSearch.offsetRange(this.offset, this.to))
                .thenApply(opt -> opt.map(r -> r.offset(offset)));
    }

    @Override
    public boolean visitBatchVectorRangeSearch(
            BatchVectorRangeSearch search, BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        return wrapped.visitBatchVectorRangeSearch(
                search.offsetRange(offset, to),
                (query, ids, scores) -> {
                    for (int i = 0; i < ids.length; i++) {
                        ids[i] = Math.addExact(ids[i], offset);
                        if (ids[i] < offset || ids[i] > to) {
                            throw new IOException(
                                    "Vector range result row ID is outside the split.");
                        }
                    }
                    consumer.accept(query, ids, scores);
                });
    }

    @Override
    public CompletableFuture<Optional<ScoredGlobalIndexResult>> visitFullTextSearch(
            FullTextSearch fullTextSearch) {
        return wrapped.visitFullTextSearch(fullTextSearch.offsetRange(this.offset, this.to))
                .thenApply(opt -> opt.map(r -> r.offset(offset)));
    }

    @Override
    public CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> visitBatchVectorSearch(
            BatchVectorSearch batchVectorSearch) {
        return wrapped.visitBatchVectorSearch(batchVectorSearch.offsetRange(this.offset, this.to))
                .thenApply(
                        results -> {
                            List<Optional<ScoredGlobalIndexResult>> offsetResults =
                                    new ArrayList<>(results.size());
                            for (Optional<ScoredGlobalIndexResult> result : results) {
                                offsetResults.add(result.map(r -> r.offset(offset)));
                            }
                            return offsetResults;
                        });
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitTopN(TopN topN) {
        return wrapped.visitTopN(topN).thenApply(this::applyOffset);
    }

    private Optional<GlobalIndexResult> applyOffset(Optional<GlobalIndexResult> result) {
        return result.map(
                r ->
                        forUnion && r instanceof BitmapGlobalIndexResult
                                ? ((BitmapGlobalIndexResult) r).offsetForUnion(offset)
                                : r.offset(offset));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitBBoxIntersects(
            FieldRef fieldRef, double minX, double minY, double maxX, double maxY) {
        return wrapped.visitBBoxIntersects(fieldRef, minX, minY, maxX, maxY)
                .thenApply(this::applyOffset);
    }

    @Nullable
    private GlobalIndexResult localCandidates(@Nullable GlobalIndexResult candidates) {
        if (candidates == null) {
            return null;
        }
        return GlobalIndexResult.create(candidates.results().relativeRange(new Range(offset, to)));
    }

    private CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunctionFallback(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(literals.size());
        for (Object literal : literals) {
            futures.add(wrapped.visitContains(fieldRef, literal));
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
        wrapped.close();
    }
}
