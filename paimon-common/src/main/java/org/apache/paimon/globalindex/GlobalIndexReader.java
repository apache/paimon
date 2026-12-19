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
import org.apache.paimon.predicate.FunctionVisitor;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.predicate.VectorSearch;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Index reader for global index, return {@link GlobalIndexResult}. */
public interface GlobalIndexReader
        extends FunctionVisitor<CompletableFuture<Optional<GlobalIndexResult>>>, Closeable {

    /** Evaluate a composite predicate. An empty Optional means the reader cannot use the index. */
    default CompletableFuture<Optional<GlobalIndexResult>> visitComposite(Predicate predicate) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitIsNaN(FieldRef fieldRef) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitBBoxIntersects(
            FieldRef fieldRef, double minX, double minY, double maxX, double maxY) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitNotStartsWith(
            FieldRef fieldRef, Object literal) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitNotEndsWith(
            FieldRef fieldRef, Object literal) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitNotContains(
            FieldRef fieldRef, Object literal) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    /** Returns row IDs that match the term predicate, or an empty optional if unsupported. */
    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitTextMatch(
            FieldRef fieldRef, String query, boolean all, String options) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitArrayContains(
            FieldRef fieldRef, Object literal) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitArraysOverlap(
            FieldRef fieldRef, List<Object> literals) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitArrayContainsAll(
            FieldRef fieldRef, List<Object> literals) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    /**
     * Evaluate both bounds of a range. Readers without a combined scan decline; the evaluator
     * retains supported individual bounds and tracks any unevaluated condition.
     */
    default CompletableFuture<Optional<GlobalIndexResult>> visitRange(
            FieldRef fieldRef, Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitNotLike(
            FieldRef fieldRef, Object literal) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitBetween(
            FieldRef fieldRef, Object from, Object to) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitNotBetween(
            FieldRef fieldRef, Object from, Object to) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitAnd(
            List<CompletableFuture<Optional<GlobalIndexResult>>> children) {
        throw new UnsupportedOperationException();
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitOr(
            List<CompletableFuture<Optional<GlobalIndexResult>>> children) {
        throw new UnsupportedOperationException();
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitNonFieldLeaf(
            LeafPredicate predicate) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    default CompletableFuture<Optional<ScoredGlobalIndexResult>> visitVectorSearch(
            VectorSearch vectorSearch) {
        throw new UnsupportedOperationException();
    }

    /**
     * Streams range hits for all query vectors. A reader that returns false must have emitted no
     * hits, so callers can fall back to scanning the source.
     */
    default boolean visitBatchVectorRangeSearch(
            BatchVectorRangeSearch search, BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        return false;
    }

    /**
     * Streams range hits in the requested metric's distance units, before converting to scores.
     * Readers without distance support return false without delivering any hits.
     */
    default boolean visitBatchVectorRangeSearchWithDistances(
            BatchVectorRangeSearch search,
            String metric,
            BatchVectorRangeSearch.DistanceConsumer consumer)
            throws IOException {
        return false;
    }

    default CompletableFuture<Optional<ScoredGlobalIndexResult>> visitFullTextSearch(
            FullTextSearch fullTextSearch) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns row candidates for the given TopN predicate.
     *
     * <p>The result may contain more than {@link TopN#limit()} rows when this reader owns multiple
     * independent index files. Callers must still apply the final TopN operation.
     */
    default CompletableFuture<Optional<GlobalIndexResult>> visitTopN(TopN topN) {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    /** Batch search; result {@code i} matches vector {@code i}. */
    default CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> visitBatchVectorSearch(
            BatchVectorSearch batchVectorSearch) {
        List<CompletableFuture<Optional<ScoredGlobalIndexResult>>> futures = new ArrayList<>();
        for (int i = 0; i < batchVectorSearch.vectorCount(); i++) {
            futures.add(visitVectorSearch(batchVectorSearch.forIndex(i)));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            List<Optional<ScoredGlobalIndexResult>> results =
                                    new ArrayList<>(futures.size());
                            for (CompletableFuture<Optional<ScoredGlobalIndexResult>> future :
                                    futures) {
                                results.add(future.join());
                            }
                            return results;
                        });
    }
}
