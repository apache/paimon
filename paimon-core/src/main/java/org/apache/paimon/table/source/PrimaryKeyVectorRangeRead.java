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
import org.apache.paimon.CoreOptions.GlobalIndexSearchMode;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.VectorSearchMetric;
import org.apache.paimon.index.pkvector.PkVectorSearchResult;
import org.apache.paimon.index.pkvector.PrimaryKeyVectorBucketSearch;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.Bucket;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.Candidate;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.SearchContext;
import org.apache.paimon.table.source.PrimaryKeyVectorRead.SearchParameters;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.ExceptionUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.apache.paimon.table.source.PrimaryKeyVectorRead.BEST_FIRST;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Searches physical row positions in a single primary-key table snapshot per invocation. */
public final class PrimaryKeyVectorRangeRead implements Serializable {

    private static final long serialVersionUID = 1L;

    private final FileStoreTable table;
    private final DataField field;
    private final VectorDistanceRange range;
    private final int limit;
    private final Map<String, String> options;
    private final GlobalIndexSearchMode mode;
    @Nullable private final PartitionPredicate partitionFilter;
    @Nullable private final Predicate filter;
    @Nullable private final Snapshot snapshot;

    PrimaryKeyVectorRangeRead(
            FileStoreTable table,
            DataField field,
            VectorDistanceRange range,
            int limit,
            Map<String, String> options,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            @Nullable Snapshot snapshot) {
        checkArgument(field.type() instanceof VectorType, "Vector field must use VECTOR type.");
        Options effective = new Options(table.options(), options);
        VectorRangeRead.validateScanOptions(effective, snapshot);
        this.table = table;
        this.field = field;
        this.range = range;
        this.limit = limit;
        this.options = new HashMap<>(options);
        this.partitionFilter = partitionFilter;
        this.filter = filter;
        this.snapshot = snapshot;
        this.mode =
                effective
                        .getOptional(CoreOptions.VECTOR_INDEX_SEARCH_MODE)
                        .orElseGet(
                                () ->
                                        effective
                                                .getOptional(CoreOptions.GLOBAL_INDEX_SEARCH_MODE)
                                                .orElse(GlobalIndexSearchMode.DETAIL));
    }

    /** Receives up to {@link BatchVectorRangeSearch#CHUNK_SIZE} positions for one input query. */
    @FunctionalInterface
    public interface Consumer {
        void accept(int queryIndex, PrimaryKeyVectorResult result) throws IOException;
    }

    /** Streams uncapped matches synchronously in unspecified order. */
    public void searchBatch(float[][] queries, Consumer consumer) throws IOException {
        checkState(limit == 0, "Use searchTopK() when withLimit() is set.");
        checkNotNull(consumer, "Vector range consumer must not be null.");
        Search search = new Search(queries);
        for (BucketVectorSearchSplit split : search.splits) {
            PrimaryKeyVectorScan.Plan bucketPlan =
                    new PrimaryKeyVectorScan.Plan(
                            search.plan.snapshotId(), Collections.singletonList(split));
            search.searchBucket(
                    split,
                    (query, hits) ->
                            consumer.accept(
                                    query,
                                    new PrimaryKeyVectorResult(
                                            bucketPlan,
                                            PrimaryKeyVectorRead.candidates(
                                                    split.dataSplit(), hits),
                                            search.metric)));
        }
    }

    /**
     * Returns up to K positions per query across all buckets. Primary-key reads rank by distance
     * then physical position. Data Evolution ranks by score then global row ID, which can break
     * ties differently when distinct distances round to the same score.
     */
    public List<PrimaryKeyVectorResult> searchTopK(float[][] queries) throws IOException {
        checkState(limit > 0, "Set withLimit() before calling searchTopK().");
        Search search = new Search(queries);
        List<PriorityQueue<Candidate>> heaps = new ArrayList<>(queries.length);
        for (int i = 0; i < queries.length; i++) {
            heaps.add(new PriorityQueue<>(BEST_FIRST.reversed()));
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (BucketVectorSearchSplit split : search.splits) {
            // Each task consumes one bucket synchronously. It never waits on the shared
            // executor for work submitted from inside the task.
            futures.add(
                    CompletableFuture.runAsync(
                            () -> search.collectTopK(split, heaps), search.context.executor));
        }
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        } catch (CompletionException e) {
            ExceptionUtils.rethrowIOException(e.getCause());
        }

        List<PrimaryKeyVectorResult> results = new ArrayList<>(queries.length);
        for (PriorityQueue<Candidate> heap : heaps) {
            List<Candidate> ranked = new ArrayList<>(heap);
            ranked.sort(BEST_FIRST);
            results.add(new PrimaryKeyVectorResult(search.plan, ranked, search.metric));
        }
        return Collections.unmodifiableList(results);
    }

    /**
     * Reads a chunk or Top-K result at its original snapshot. Batches expose scores through {@link
     * ScoreRecordIterator}. Row order is unspecified.
     */
    public RecordReader<InternalRow> createReader(PrimaryKeyVectorResult result, RowType readType)
            throws IOException {
        return table.newReadBuilder()
                .withReadType(readType)
                .newRead()
                .createReader(new ArrayList<>(result.splits()));
    }

    private final class Search {
        private final float[][] queries;
        private final PrimaryKeyVectorScan.Plan plan;
        private final List<BucketVectorSearchSplit> splits;
        private final String metric;
        private final SearchContext context;

        private Search(float[][] queries) {
            VectorRangeRead.validateQueries(queries, field);
            // A consumer may reuse or change its input arrays between callbacks.
            this.queries = VectorIndexUtils.copyQuery(queries);
            Snapshot pinned = snapshot;
            if (pinned == null && TimeTravelUtil.hasTimeTravelOptions(new Options(options))) {
                pinned =
                        TimeTravelUtil.tryTravelToSnapshot(
                                        new Options(table.options(), options),
                                        table.snapshotManager(),
                                        table.tagManager())
                                .orElse(null);
            }
            plan =
                    new PrimaryKeyVectorScan(table, field.id(), partitionFilter, filter, pinned)
                            .scan();
            splits = plan.bucketSplits();
            VectorIndexOptions index =
                    PrimaryKeyVectorRead.vectorOptions(table, field, filter, splits);
            metric = index.metric();
            checkArgument(
                    VectorSearchMetric.isSupported(metric),
                    "Unsupported vector distance metric: %s.",
                    metric);
            checkArgument(
                    VectorSearchRefineOptions.resolve(
                                    options, Collections.emptyMap(), field.name(), index.type())
                            == 0,
                    "Vector range search does not support reranking.");
            context =
                    new SearchContext(
                            table,
                            new SearchParameters(index, 0, limit),
                            field,
                            filter,
                            options,
                            mode);
        }

        private void collectTopK(
                BucketVectorSearchSplit split, List<PriorityQueue<Candidate>> heaps) {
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
}
