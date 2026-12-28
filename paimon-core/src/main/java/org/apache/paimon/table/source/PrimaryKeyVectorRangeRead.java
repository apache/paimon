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
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.VectorSearchMetric;
import org.apache.paimon.index.pkvector.PkVectorSearchResult;
import org.apache.paimon.index.pkvector.PrimaryKeyVectorBucketSearch;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.Bucket;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.Candidate;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.SearchContext;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.SearchParameters;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.ExceptionUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.apache.paimon.table.source.PrimaryKeyVectorRead.BEST_FIRST;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Executes the bucket tasks of one primary-key range search. */
final class PrimaryKeyVectorRangeRead {

    private final VectorDistanceRange range;
    private final int limit;
    private final float[][] queries;
    private final String metric;
    private final SearchContext context;

    PrimaryKeyVectorRangeRead(
            FileStoreTable table,
            DataField field,
            VectorDistanceRange range,
            int limit,
            Map<String, String> options,
            @Nullable Predicate filter,
            VectorIndexOptions index,
            float[][] queries) {
        this.range = range;
        this.limit = limit;
        // A consumer may reuse or change its input arrays between callbacks.
        this.queries = VectorIndexUtils.copyQuery(queries);
        this.metric = index.metric();
        CoreOptions effective = new CoreOptions(new Options(table.options(), options));
        this.context =
                new SearchContext(
                        table,
                        new SearchParameters(index, 0, limit),
                        field,
                        filter,
                        options,
                        effective.vectorIndexSearchMode());
    }

    // Resolve once across all buckets, including buckets without an index of their own.
    static VectorIndexOptions resolveIndex(
            FileStoreTable table,
            DataField field,
            @Nullable Predicate filter,
            Map<String, String> options,
            List<BucketVectorSearchSplit> splits) {
        VectorIndexOptions index = PrimaryKeyVectorRead.vectorOptions(table, field, filter, splits);
        checkArgument(
                VectorSearchMetric.isSupported(index.metric()),
                "Unsupported vector distance metric: %s.",
                index.metric());
        checkArgument(
                VectorSearchRefineOptions.resolve(
                                options, Collections.emptyMap(), field.name(), index.type())
                        == 0,
                "Vector range search does not support reranking.");
        return index;
    }

    void searchBatch(BucketVectorSearchSplit split, VectorRangeRead.ResultConsumer consumer)
            throws IOException {
        PrimaryKeyVectorScan.Plan plan =
                new PrimaryKeyVectorScan.Plan(
                        split.dataSplit().snapshotId(), Collections.singletonList(split));
        searchBucket(
                split,
                (query, hits) ->
                        consumer.accept(
                                query,
                                new PrimaryKeyVectorResult(
                                                plan,
                                                PrimaryKeyVectorRead.candidates(
                                                        split.dataSplit(), hits),
                                                metric)
                                        .scoredResult()));
    }

    List<ScoredGlobalIndexResult> searchTopK(PrimaryKeyVectorScan.Plan plan) throws IOException {
        List<PriorityQueue<Candidate>> heaps = new ArrayList<>(queries.length);
        for (int i = 0; i < queries.length; i++) {
            heaps.add(new PriorityQueue<>(BEST_FIRST.reversed()));
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (BucketVectorSearchSplit split : plan.bucketSplits()) {
            // Each task consumes one bucket synchronously. It never waits on the shared
            // executor for work submitted from inside the task.
            futures.add(
                    CompletableFuture.runAsync(() -> collectTopK(split, heaps), context.executor));
        }
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        } catch (CompletionException e) {
            ExceptionUtils.rethrowIOException(e.getCause());
        }

        List<ScoredGlobalIndexResult> results = new ArrayList<>(queries.length);
        for (PriorityQueue<Candidate> heap : heaps) {
            List<Candidate> ranked = new ArrayList<>(heap);
            ranked.sort(BEST_FIRST);
            results.add(new PrimaryKeyVectorResult(plan, ranked, metric).scoredResult());
        }
        return results;
    }

    private void collectTopK(BucketVectorSearchSplit split, List<PriorityQueue<Candidate>> heaps) {
        try {
            searchBucket(
                    split,
                    (query, hits) -> {
                        PriorityQueue<Candidate> heap = heaps.get(query);
                        synchronized (heap) {
                            for (PkVectorSearchResult hit : hits) {
                                // Avoid copying the partition for candidates that cannot enter
                                // the heap.
                                if (heap.size() < limit
                                        || Float.compare(hit.distance(), heap.peek().distance())
                                                <= 0) {
                                    PrimaryKeyVectorRead.offer(
                                            heap, new Candidate(split.dataSplit(), hit), limit);
                                }
                            }
                        }
                    });
        } catch (IOException e) {
            throw new CompletionException(e);
        }
    }

    private void searchBucket(
            BucketVectorSearchSplit split, PrimaryKeyVectorBucketSearch.RangeConsumer consumer)
            throws IOException {
        Bucket bucket = PrimaryKeyVectorRead.prepareBucket(split, context);
        bucket.search.searchRange(
                bucket.state,
                bucket.files,
                bucket.deletionVectors,
                bucket.rowRanges,
                queries,
                range,
                consumer);
    }
}
