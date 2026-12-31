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

import org.apache.paimon.CoreOptions.GlobalIndexSearchMode;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.VectorSearchMetric;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourcePolicy;
import org.apache.paimon.index.pkvector.PkVectorAnnSegmentSearcher;
import org.apache.paimon.index.pkvector.PkVectorBucketIndexState;
import org.apache.paimon.index.pkvector.PkVectorDataFileReader;
import org.apache.paimon.index.pkvector.PkVectorSearchResult;
import org.apache.paimon.index.pkvector.PrimaryKeyVectorBucketSearch;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.KeyValueFileReaderFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.reader.ScoreRecordReader;
import org.apache.paimon.table.DelegatedFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Executes bucket-local primary-key vector search and merges physical candidates globally. */
public class PrimaryKeyVectorRead implements VectorRead, Serializable {

    private static final long serialVersionUID = 1L;

    static final Comparator<Candidate> BEST_FIRST =
            (left, right) -> {
                int distance = Float.compare(left.distance, right.distance);
                if (distance != 0) {
                    return distance;
                }
                int partition = compareBytes(left.partition.toBytes(), right.partition.toBytes());
                if (partition != 0) {
                    return partition;
                }
                int bucket = Integer.compare(left.bucket, right.bucket);
                if (bucket != 0) {
                    return bucket;
                }
                int fileName = left.dataFileName.compareTo(right.dataFileName);
                return fileName != 0 ? fileName : Long.compare(left.rowPosition, right.rowPosition);
            };

    protected final FileStoreTable table;
    protected final DataField vectorField;
    private final Map<String, String> searchOptions;
    private final float[] query;
    protected final int limit;
    @Nullable private final Predicate filter;

    public PrimaryKeyVectorRead(
            FileStoreTable table,
            DataField vectorField,
            float[] query,
            int limit,
            Map<String, String> searchOptions) {
        this(table, vectorField, query, limit, searchOptions, null);
    }

    public PrimaryKeyVectorRead(
            FileStoreTable table,
            DataField vectorField,
            float[] query,
            int limit,
            Map<String, String> searchOptions,
            @Nullable Predicate filter) {
        checkArgument(
                vectorField.type() instanceof VectorType, "Vector field must use VECTOR type.");
        checkArgument(
                query.length == ((VectorType) vectorField.type()).getLength(),
                "Query dimension %s does not match vector field dimension %s.",
                query.length,
                ((VectorType) vectorField.type()).getLength());
        checkArgument(limit > 0, "Vector search limit must be positive: %s.", limit);
        this.table = table;
        this.vectorField = vectorField;
        this.searchOptions = Collections.unmodifiableMap(new HashMap<>(searchOptions));
        this.query = query.clone();
        this.limit = limit;
        this.filter = filter;
    }

    private static KeyValueFileStore keyValueStore(FileStoreTable table) {
        FileStoreTable unwrapped = table;
        while (unwrapped instanceof DelegatedFileStoreTable) {
            unwrapped = ((DelegatedFileStoreTable) unwrapped).wrapped();
        }
        checkArgument(
                unwrapped.store() instanceof KeyValueFileStore,
                "Primary-key vector search requires a key-value file store.");
        return (KeyValueFileStore) unwrapped.store();
    }

    @Override
    public GlobalIndexResult read(VectorScan.Plan plan) {
        PrimaryKeyVectorScan.Plan primaryKeyPlan = primaryKeyPlan(plan);
        List<BucketVectorSearchSplit> splits = bucketSplits(primaryKeyPlan);
        SearchParameters parameters = searchParameters(splits);
        return createResult(primaryKeyPlan, searchBuckets(splits, parameters), parameters);
    }

    protected PrimaryKeyVectorScan.Plan primaryKeyPlan(VectorScan.Plan plan) {
        checkArgument(
                plan instanceof PrimaryKeyVectorScan.Plan,
                "Primary-key vector read requires a PrimaryKeyVectorScan plan.");
        PrimaryKeyVectorScan.Plan primaryKeyPlan = (PrimaryKeyVectorScan.Plan) plan;
        for (VectorSearchSplit searchSplit : primaryKeyPlan.splits()) {
            BucketVectorSearchSplit split = (BucketVectorSearchSplit) searchSplit;
            checkArgument(
                    split.dataSplit().snapshotId() == primaryKeyPlan.snapshotId(),
                    "Vector bucket split snapshot does not match its plan.");
        }
        return primaryKeyPlan;
    }

    protected List<BucketVectorSearchSplit> bucketSplits(PrimaryKeyVectorScan.Plan plan) {
        return plan.bucketSplits();
    }

    protected SearchParameters searchParameters(List<BucketVectorSearchSplit> splits) {
        VectorIndexOptions resolved = vectorOptions(table, vectorField, filter, splits);
        int refineFactor =
                VectorSearchRefineOptions.resolve(
                        searchOptions,
                        resolved.options().toMap(),
                        vectorField.name(),
                        resolved.type());
        return new SearchParameters(
                resolved, refineFactor, VectorSearchRefineOptions.searchLimit(limit, refineFactor));
    }

    static VectorIndexOptions vectorOptions(
            FileStoreTable table,
            DataField vectorField,
            @Nullable Predicate filter,
            List<BucketVectorSearchSplit> splits) {
        String indexType = null;
        for (BucketVectorSearchSplit split : splits) {
            Set<String> payloadTypes = new HashSet<>();
            for (IndexFileMeta payload : split.payloadFiles()) {
                payloadTypes.add(payload.indexType());
            }
            for (String payloadType : payloadTypes) {
                PkVectorBucketIndexState state =
                        PkVectorBucketIndexState.fromActiveDataFiles(
                                vectorField.id(),
                                payloadType,
                                split.dataSplit().dataFiles(),
                                split.payloadFiles(),
                                filter != null || !split.rowRangesByFile().isEmpty());
                if (state.annSegments().isEmpty()) {
                    continue;
                }
                checkArgument(
                        indexType == null || indexType.equals(payloadType),
                        "Primary-key vector search cannot mix index types %s and %s.",
                        indexType,
                        payloadType);
                indexType = payloadType;
            }
        }
        Options tableOptions = table.coreOptions().toConfiguration();
        return VectorIndexOptions.resolve(tableOptions, indexType, vectorField.name());
    }

    protected SearchResult searchBuckets(
            List<BucketVectorSearchSplit> splits, SearchParameters parameters) {
        try {
            SearchContext context = createSearchContext(parameters);
            List<CompletableFuture<SearchResult>> futures = new ArrayList<>(splits.size());
            // Start from the caller because each bucket submits leaf searches to the same executor.
            // Wrapping the whole bucket in that executor and waiting inside it can starve leaf
            // work.
            for (BucketVectorSearchSplit split : splits) {
                futures.add(searchAsync(split, context));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            List<SearchResult> results = new ArrayList<>(futures.size());
            for (CompletableFuture<SearchResult> future : futures) {
                results.add(future.join());
            }
            return mergeSearchResults(results, parameters);
        } catch (IOException e) {
            throw new RuntimeException("Failed to search primary-key vector index.", e);
        } catch (CompletionException e) {
            throw new RuntimeException("Failed to search primary-key vector index.", e.getCause());
        }
    }

    protected List<SearchResult> searchBuckets(
            List<BucketVectorSearchSplit> splits, float[][] queries, SearchParameters parameters) {
        try {
            SearchContext context = createSearchContext(parameters);
            List<CompletableFuture<List<SearchResult>>> futures = new ArrayList<>(splits.size());
            for (BucketVectorSearchSplit split : splits) {
                futures.add(searchBatchAsync(split, context, queries));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            List<List<SearchResult>> resultsByQuery = new ArrayList<>(queries.length);
            for (int i = 0; i < queries.length; i++) {
                resultsByQuery.add(new ArrayList<>());
            }
            for (CompletableFuture<List<SearchResult>> future : futures) {
                List<SearchResult> splitResults = future.join();
                checkArgument(
                        splitResults.size() == queries.length,
                        "Primary-key vector batch result count does not match query count.");
                for (int i = 0; i < queries.length; i++) {
                    resultsByQuery.get(i).add(splitResults.get(i));
                }
            }
            List<SearchResult> results = new ArrayList<>(queries.length);
            for (List<SearchResult> queryResults : resultsByQuery) {
                results.add(mergeSearchResults(queryResults, parameters));
            }
            return Collections.unmodifiableList(results);
        } catch (IOException e) {
            throw new RuntimeException("Failed to search primary-key vector index.", e);
        } catch (CompletionException e) {
            throw new RuntimeException("Failed to search primary-key vector index.", e.getCause());
        }
    }

    SearchContext createSearchContext(SearchParameters parameters) {
        return new SearchContext(
                table,
                parameters,
                vectorField,
                filter,
                searchOptions,
                table.coreOptions().vectorIndexSearchMode());
    }

    protected GlobalIndexResult createResult(
            PrimaryKeyVectorScan.Plan plan,
            SearchResult searchResult,
            SearchParameters parameters) {
        List<Candidate> indexedCandidates =
                topK(searchResult.indexedCandidates(), parameters.indexedLimit);
        if (parameters.refineFactor > 0 && !indexedCandidates.isEmpty()) {
            indexedCandidates = rerank(plan, indexedCandidates, parameters.vectorOptions.metric());
        } else {
            indexedCandidates = topK(indexedCandidates, limit);
        }
        List<Candidate> candidates = new ArrayList<>(indexedCandidates);
        candidates.addAll(topK(searchResult.exactCandidates(), limit));
        return new PrimaryKeyVectorResult(
                plan, topK(candidates, limit), parameters.vectorOptions.metric());
    }

    protected SearchResult mergeSearchResults(
            List<SearchResult> results, SearchParameters parameters) {
        List<Candidate> indexedCandidates = new ArrayList<>();
        List<Candidate> exactCandidates = new ArrayList<>();
        for (SearchResult result : results) {
            indexedCandidates.addAll(result.indexedCandidates());
            exactCandidates.addAll(result.exactCandidates());
        }
        return new SearchResult(
                topK(indexedCandidates, parameters.indexedLimit), topK(exactCandidates, limit));
    }

    CompletableFuture<SearchResult> searchAsync(
            BucketVectorSearchSplit split, SearchContext context) throws IOException {
        return searchBatchAsync(split, context, new float[][] {query})
                .thenApply(results -> results.get(0));
    }

    CompletableFuture<List<SearchResult>> searchBatchAsync(
            BucketVectorSearchSplit split, SearchContext context, float[][] queries)
            throws IOException {
        DataSplit dataSplit = split.dataSplit();
        SearchParameters parameters = context.parameters;
        Bucket bucket = prepareBucket(split, context);
        return bucket.search
                .searchBatchAsync(
                        bucket.state,
                        bucket.files,
                        bucket.deletionVectors,
                        bucket.rowRanges,
                        queries,
                        parameters.indexedLimit,
                        limit,
                        context.executor)
                .thenApply(
                        bucketResults -> {
                            List<SearchResult> results = new ArrayList<>(bucketResults.size());
                            for (PrimaryKeyVectorBucketSearch.Result result : bucketResults) {
                                results.add(
                                        new SearchResult(
                                                candidates(dataSplit, result.indexedCandidates()),
                                                candidates(dataSplit, result.exactCandidates())));
                            }
                            return Collections.unmodifiableList(results);
                        });
    }

    static Bucket prepareBucket(BucketVectorSearchSplit split, SearchContext context)
            throws IOException {
        DataSplit dataSplit = split.dataSplit();
        DataField vectorField = context.vectorField;
        SearchParameters parameters = context.parameters;
        PkVectorBucketIndexState state =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        vectorField.id(),
                        parameters.vectorOptions.type(),
                        dataSplit.dataFiles(),
                        split.payloadFiles(),
                        context.filter != null || !split.rowRangesByFile().isEmpty());

        List<DataFileMeta> activeFiles = new ArrayList<>();
        Map<String, DeletionVector> deletionVectors = new HashMap<>();
        Map<String, List<Range>> rowRanges = new LinkedHashMap<>(split.rowRangesByFile());
        List<DeletionFile> deletions = dataSplit.deletionFiles().orElse(null);
        for (int i = 0; i < dataSplit.dataFiles().size(); i++) {
            DataFileMeta file = dataSplit.dataFiles().get(i);
            if (!PrimaryKeyIndexSourcePolicy.shouldRead(file)) {
                continue;
            }
            String name = file.fileName();
            DeletionFile deletion = deletions == null ? null : deletions.get(i);
            Long cardinality = deletion == null ? null : deletion.cardinality();
            List<Range> ranges = rowRanges.get(name);
            boolean indexed = state.sourceFileToAnnSegment().containsKey(name);
            if (!indexed
                    && (context.searchMode == GlobalIndexSearchMode.FAST
                            || (ranges != null && ranges.isEmpty())
                            || (cardinality != null && cardinality == file.rowCount()))) {
                continue;
            }
            if (deletion != null && (cardinality == null || cardinality != 0)) {
                DeletionVector dv = DeletionVector.read(context.fileIO, deletion);
                // A residual filter would open the data file before exact search can prune it.
                if (!indexed
                        && context.filter != null
                        && !PrimaryKeyVectorBucketSearch.hasLiveRows(file.rowCount(), dv, ranges)) {
                    continue;
                }
                deletionVectors.put(name, dv);
            }
            activeFiles.add(file);
            if (context.filter != null) {
                rowRanges.put(
                        name,
                        residualRowRanges(context.table, context.filter, dataSplit, i, ranges));
            }
        }

        PkVectorDataFileReader.Factory readerFactory =
                new PkVectorDataFileReader.Factory(
                        context.readerFactoryBuilder,
                        dataSplit.partition(),
                        dataSplit.bucket(),
                        vectorField,
                        ((VectorType) vectorField.type()).getLength());
        PkVectorAnnSegmentSearcher annSearcher =
                new PkVectorAnnSegmentSearcher(
                        context.fileIO,
                        context.indexFileHandler.pkVectorAnnSegment(
                                dataSplit.partition(), dataSplit.bucket()),
                        vectorField,
                        parameters.vectorOptions.options(),
                        parameters.vectorOptions.metric(),
                        context.executor);
        PrimaryKeyVectorBucketSearch bucketSearch =
                new PrimaryKeyVectorBucketSearch(
                        readerFactory,
                        annSearcher,
                        context.searchOptions,
                        parameters.vectorOptions.metric(),
                        context.searchMode);
        return new Bucket(bucketSearch, state, activeFiles, deletionVectors, rowRanges);
    }

    static final class Bucket {
        final PrimaryKeyVectorBucketSearch search;
        final PkVectorBucketIndexState state;
        final List<DataFileMeta> files;
        final Map<String, DeletionVector> deletionVectors;
        final Map<String, List<Range>> rowRanges;

        private Bucket(
                PrimaryKeyVectorBucketSearch search,
                PkVectorBucketIndexState state,
                List<DataFileMeta> files,
                Map<String, DeletionVector> deletionVectors,
                Map<String, List<Range>> rowRanges) {
            this.search = search;
            this.state = state;
            this.files = files;
            this.deletionVectors = deletionVectors;
            this.rowRanges = rowRanges;
        }
    }

    private static List<Range> residualRowRanges(
            FileStoreTable table,
            Predicate filter,
            DataSplit source,
            int fileIndex,
            @Nullable List<Range> candidateRanges)
            throws IOException {
        DataFileMeta dataFile = source.dataFiles().get(fileIndex);
        if (dataFile.rowCount() == 0) {
            return Collections.emptyList();
        }
        if (candidateRanges != null && candidateRanges.isEmpty()) {
            return Collections.emptyList();
        }

        DataSplit.Builder builder =
                DataSplit.builder()
                        .withSnapshot(source.snapshotId())
                        .withPartition(source.partition())
                        .withBucket(source.bucket())
                        .withBucketPath(source.bucketPath())
                        .withTotalBuckets(source.totalBuckets())
                        .withDataFiles(Collections.singletonList(dataFile))
                        .isStreaming(false)
                        .rawConvertible(false);
        if (source.deletionFiles().isPresent()) {
            builder.withDataDeletionFiles(
                    Collections.singletonList(source.deletionFiles().get().get(fileIndex)));
        }
        IndexedSplit allRows =
                new IndexedSplit(
                        builder.build(),
                        candidateRanges == null
                                ? Collections.singletonList(new Range(0, dataFile.rowCount() - 1))
                                : candidateRanges,
                        null);
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(filterReadType(table, filter))
                        .withFilter(filter);
        RoaringNavigableMap64 positions = new RoaringNavigableMap64();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(allRows)) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                checkArgument(
                        batch instanceof ScoreRecordIterator,
                        "Residual primary-key vector filter requires physical row positions.");
                ScoreRecordIterator<InternalRow> positionsBatch =
                        (ScoreRecordIterator<InternalRow>) batch;
                try {
                    while (positionsBatch.next() != null) {
                        positions.add(positionsBatch.returnedRowId());
                    }
                } finally {
                    positionsBatch.releaseBatch();
                }
            }
        }
        return positions.toRangeList();
    }

    private static RowType filterReadType(FileStoreTable table, Predicate filter) {
        Set<String> filterFields = PredicateVisitor.collectFieldNames(filter);
        List<String> readFields = new ArrayList<>();
        for (String field : table.rowType().getFieldNames()) {
            if (filterFields.contains(field)) {
                readFields.add(field);
            }
        }
        return table.rowType().project(readFields);
    }

    static List<Candidate> candidates(DataSplit split, List<PkVectorSearchResult> searchResults) {
        List<Candidate> candidates = new ArrayList<>(searchResults.size());
        for (PkVectorSearchResult result : searchResults) {
            candidates.add(new Candidate(split, result));
        }
        return candidates;
    }

    private List<Candidate> rerank(
            PrimaryKeyVectorScan.Plan plan, List<Candidate> indexedCandidates, String metric) {
        Map<PhysicalPosition, Candidate> candidatesByPosition = new HashMap<>();
        for (Candidate candidate : indexedCandidates) {
            PhysicalPosition position = new PhysicalPosition(candidate);
            checkArgument(
                    candidatesByPosition.put(position, candidate) == null,
                    "Duplicate primary-key vector candidate %s.",
                    position);
        }

        List<IndexedSplit> splits =
                new PrimaryKeyVectorResult(plan, indexedCandidates, metric).splits();
        TableRead read = table.newReadBuilder().withReadType(RowType.of(vectorField)).newRead();
        List<Candidate> reranked = new ArrayList<>(indexedCandidates.size());
        try {
            for (IndexedSplit split : splits) {
                rerankSplit(read, split, candidatesByPosition, reranked, metric);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to rerank primary-key vector candidates.", e);
        }
        checkArgument(
                candidatesByPosition.isEmpty(),
                "Failed to read %s primary-key vector candidates for reranking.",
                candidatesByPosition.size());
        return topK(reranked, limit);
    }

    @SuppressWarnings("unchecked")
    private void rerankSplit(
            TableRead read,
            IndexedSplit split,
            Map<PhysicalPosition, Candidate> candidatesByPosition,
            List<Candidate> reranked,
            String metric)
            throws IOException {
        DataSplit dataSplit = split.dataSplit();
        checkArgument(
                dataSplit.dataFiles().size() == 1,
                "Primary-key vector rerank split must contain exactly one data file.");
        String dataFileName = dataSplit.dataFiles().get(0).fileName();
        // ANN already checked these physical positions against the same snapshot's DV.
        // Omit it only from the temporary rerank split, keeping it for the final lookup.
        IndexedSplit readSplit =
                dataSplit.deletionFiles().isPresent()
                        ? new IndexedSplit(
                                dataSplit.copyWithoutDeletionFiles(),
                                split.rowRanges(),
                                split.scores())
                        : split;
        try (RecordReader<InternalRow> reader = read.createReader(readSplit)) {
            checkArgument(
                    reader instanceof ScoreRecordReader,
                    "Primary-key vector rerank requires a score record reader.");
            ScoreRecordReader<InternalRow> scoreReader = (ScoreRecordReader<InternalRow>) reader;
            ScoreRecordIterator<InternalRow> batch;
            while ((batch = scoreReader.readBatch()) != null) {
                try {
                    InternalRow row;
                    while ((row = batch.next()) != null) {
                        PhysicalPosition position =
                                new PhysicalPosition(
                                        dataSplit.partition(),
                                        dataSplit.bucket(),
                                        dataFileName,
                                        batch.returnedRowId());
                        Candidate candidate = candidatesByPosition.remove(position);
                        checkArgument(
                                candidate != null,
                                "Primary-key vector rerank read unexpected position %s.",
                                position);
                        checkArgument(
                                !row.isNullAt(0),
                                "Primary-key vector candidate %s contains a null vector.",
                                position);
                        float[] vector = row.getVector(0).toFloatArray();
                        checkArgument(
                                vector.length == query.length,
                                "Primary-key vector candidate %s has dimension %s instead of %s.",
                                position,
                                vector.length,
                                query.length);
                        reranked.add(
                                new Candidate(
                                        candidate.partition(),
                                        candidate.bucket(),
                                        candidate.dataFileName(),
                                        candidate.rowPosition(),
                                        VectorSearchMetric.computeDistance(query, vector, metric)));
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
    }

    protected static List<Candidate> topK(List<Candidate> candidates, int limit) {
        checkArgument(limit > 0, "Vector search limit must be positive: %s.", limit);
        PriorityQueue<Candidate> nearest = new PriorityQueue<>(limit, BEST_FIRST.reversed());
        for (Candidate candidate : candidates) {
            offer(nearest, candidate, limit);
        }
        List<Candidate> result = new ArrayList<>(nearest);
        Collections.sort(result, BEST_FIRST);
        return Collections.unmodifiableList(result);
    }

    static void offer(PriorityQueue<Candidate> nearest, Candidate candidate, int limit) {
        if (nearest.size() < limit) {
            nearest.add(candidate);
        } else if (BEST_FIRST.compare(candidate, nearest.peek()) < 0) {
            nearest.poll();
            nearest.add(candidate);
        }
    }

    private static int compareBytes(byte[] left, byte[] right) {
        int count = Math.min(left.length, right.length);
        for (int i = 0; i < count; i++) {
            int comparison = Integer.compare(left[i] & 0xFF, right[i] & 0xFF);
            if (comparison != 0) {
                return comparison;
            }
        }
        return Integer.compare(left.length, right.length);
    }

    /** Snapshot-scoped physical row candidate. */
    public static class Candidate implements Serializable {

        private static final long serialVersionUID = 1L;

        private final BinaryRow partition;
        private final int bucket;
        private final String dataFileName;
        private final long rowPosition;
        private final float distance;

        Candidate(DataSplit split, PkVectorSearchResult result) {
            this(
                    split.partition(),
                    split.bucket(),
                    result.dataFileName(),
                    result.rowPosition(),
                    result.distance());
        }

        Candidate(
                BinaryRow partition,
                int bucket,
                String dataFileName,
                long rowPosition,
                float distance) {
            this.partition = partition.copy();
            this.bucket = bucket;
            this.dataFileName = dataFileName;
            this.rowPosition = rowPosition;
            this.distance = distance;
        }

        public BinaryRow partition() {
            return partition;
        }

        public int bucket() {
            return bucket;
        }

        public String dataFileName() {
            return dataFileName;
        }

        public long rowPosition() {
            return rowPosition;
        }

        public float distance() {
            return distance;
        }
    }

    /** Separately bounded approximate-index and exact-fallback candidates. */
    public static class SearchResult implements Serializable {

        private static final long serialVersionUID = 1L;

        private final List<Candidate> indexedCandidates;
        private final List<Candidate> exactCandidates;

        public SearchResult(List<Candidate> indexedCandidates, List<Candidate> exactCandidates) {
            this.indexedCandidates =
                    Collections.unmodifiableList(new ArrayList<>(indexedCandidates));
            this.exactCandidates = Collections.unmodifiableList(new ArrayList<>(exactCandidates));
        }

        public List<Candidate> indexedCandidates() {
            return indexedCandidates;
        }

        public List<Candidate> exactCandidates() {
            return exactCandidates;
        }
    }

    private static class PhysicalPosition {

        private final BinaryRow partition;
        private final int bucket;
        private final String dataFileName;
        private final long rowPosition;

        private PhysicalPosition(Candidate candidate) {
            this(
                    candidate.partition(),
                    candidate.bucket(),
                    candidate.dataFileName(),
                    candidate.rowPosition());
        }

        private PhysicalPosition(
                BinaryRow partition, int bucket, String dataFileName, long rowPosition) {
            this.partition = partition.copy();
            this.bucket = bucket;
            this.dataFileName = dataFileName;
            this.rowPosition = rowPosition;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            PhysicalPosition that = (PhysicalPosition) o;
            return bucket == that.bucket
                    && rowPosition == that.rowPosition
                    && partition.equals(that.partition)
                    && dataFileName.equals(that.dataFileName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(partition, bucket, dataFileName, rowPosition);
        }

        @Override
        public String toString() {
            return dataFileName + '@' + rowPosition + " in bucket " + bucket;
        }
    }

    /** Query parameters resolved once from the captured plan and shared by all bucket tasks. */
    protected static class SearchParameters implements Serializable {

        private static final long serialVersionUID = 1L;

        private final VectorIndexOptions vectorOptions;
        private final int refineFactor;
        private final int indexedLimit;

        SearchParameters(VectorIndexOptions vectorOptions, int refineFactor, int indexedLimit) {
            this.vectorOptions = vectorOptions;
            this.refineFactor = refineFactor;
            this.indexedLimit = indexedLimit;
        }
    }

    static class SearchContext {

        private final FileIO fileIO;
        private final IndexFileHandler indexFileHandler;
        private final KeyValueFileReaderFactory.Builder readerFactoryBuilder;
        final ExecutorService executor;
        private final FileStoreTable table;
        private final DataField vectorField;
        @Nullable private final Predicate filter;
        private final Map<String, String> searchOptions;
        private final GlobalIndexSearchMode searchMode;
        private final SearchParameters parameters;

        SearchContext(
                FileStoreTable table,
                SearchParameters parameters,
                DataField vectorField,
                @Nullable Predicate filter,
                Map<String, String> searchOptions,
                GlobalIndexSearchMode searchMode) {
            this.table = table;
            this.vectorField = vectorField;
            this.filter = filter;
            this.searchOptions = searchOptions;
            this.searchMode = searchMode;
            this.parameters = parameters;
            this.fileIO = table.fileIO();
            this.indexFileHandler = table.store().newIndexFileHandler();
            this.readerFactoryBuilder = keyValueStore(table).newReaderFactoryBuilder();
            this.executor =
                    GlobalIndexReadThreadPool.getExecutorService(
                            table.coreOptions().toConfiguration().get(GLOBAL_INDEX_THREAD_NUM));
        }
    }
}
