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
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.InternalVector;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.CentroidShardFilterReader;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.MaxSimScorer;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorGlobalIndexer;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.VectorSearchMetric;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.BatchVectorSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.RowRangeIndex;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Base implementation for vector reads. */
public abstract class AbstractDataEvolutionVectorRead implements Serializable {

    private static final Logger LOG =
            LoggerFactory.getLogger(AbstractDataEvolutionVectorRead.class);

    private static final long serialVersionUID = 1L;

    protected final FileStoreTable table;
    @Nullable private final PartitionPredicate partitionFilter;
    @Nullable private final Predicate filter;
    protected final int limit;
    protected final DataField vectorColumn;
    protected final Map<String, String> options;
    @Nullable protected final float[][] queryMatrix;
    private final int candidatesFactor;
    private final GlobalIndexSearchMode scalarPrefilterMode;
    // Serialized with Spark/Flink worker closures; reset for each new read.
    private boolean postFiltering;

    /** Proven OR matches to rank alongside the bounded post-filter candidates. */
    @Nullable private transient RoaringNavigableMap64 postFilterMatches;

    /** Snapshot the plan was built against; pins filters and raw reads to it. */
    @Nullable protected Snapshot planSnapshot;

    /**
     * Scalar pre-filter computed while splitting index/raw splits for the current read; lets {@link
     * #preFilters} reuse it instead of scanning the scalar index twice. Only written and read on
     * the single thread performing the read.
     */
    @Nullable private transient RoaringNavigableMap64 scalarPreFilter;

    /** Live rows for all indexed splits, reset for each read and rebuilt after serialization. */
    @Nullable private transient RoaringNavigableMap64 indexedLiveRows;

    private transient boolean liveRowsPrepared;

    private transient Map<List<IndexFileMeta>, IOFunction<CentroidIndexFile, RoaringNavigableMap64>>
            shardFilters;
    private transient Map<Long, RowType> shardBuildSchemas;

    static final Comparator<long[]> WEAKEST_SCORE_FIRST =
            Comparator.<long[]>comparingDouble(a -> Float.intBitsToFloat((int) a[1]))
                    .thenComparing((a, b) -> Long.compare(b[0], a[0]));

    protected AbstractDataEvolutionVectorRead(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            int limit,
            DataField vectorColumn,
            @Nullable Map<String, String> options) {
        this(table, partitionFilter, filter, limit, vectorColumn, options, null);
    }

    protected AbstractDataEvolutionVectorRead(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            int limit,
            DataField vectorColumn,
            @Nullable Map<String, String> options,
            @Nullable float[][] queryMatrix) {
        this.queryMatrix = queryMatrix;
        this.table = table;
        this.partitionFilter = partitionFilter;
        this.filter = filter;
        this.limit = limit;
        this.vectorColumn = vectorColumn;
        this.options =
                options == null
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new HashMap<>(options));
        Map<String, String> mergedOptions =
                new HashMap<>(table == null ? Collections.emptyMap() : table.options());
        mergedOptions.putAll(this.options);
        Options effectiveOptions = Options.fromMap(mergedOptions);
        this.candidatesFactor =
                effectiveOptions.get(CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR);
        this.scalarPrefilterMode =
                filter == null
                        ? null
                        : new CoreOptions(effectiveOptions).scalarPrefilterSearchMode();
        if (candidatesFactor <= 0) {
            throw new IllegalArgumentException(
                    CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key()
                            + " must be positive, got "
                            + candidatesFactor);
        }
    }

    protected static Collection<List<IndexVectorSearchSplit>> groupByIndexType(
            List<IndexVectorSearchSplit> splits) {
        Map<Pair<String, Boolean>, List<IndexVectorSearchSplit>> groups =
                new TreeMap<>(
                        Comparator.comparing((Pair<String, Boolean> key) -> key.getLeft())
                                .thenComparing(Pair::getRight));
        for (IndexVectorSearchSplit split : splits) {
            IndexFileMeta file = split.vectorIndexFiles().get(0);
            boolean routed =
                    CentroidIndexMeta.isWrapped(checkNotNull(file.globalIndexMeta()).indexMeta());
            groups.computeIfAbsent(Pair.of(file.indexType(), routed), k -> new ArrayList<>())
                    .add(split);
        }
        return groups.values();
    }

    protected GlobalIndexer createGlobalIndexer(List<IndexVectorSearchSplit> splits) {
        IndexFileMeta firstFile = firstVectorIndexFile(splits);
        GlobalIndexMeta firstMeta = checkNotNull(firstFile.globalIndexMeta());
        GlobalIndexer indexer = createGlobalIndexer(firstFile.indexType(), firstMeta);
        if (CentroidIndexMeta.isWrapped(firstMeta.indexMeta())
                && indexer instanceof VectorGlobalIndexer) {
            return ((VectorGlobalIndexer) indexer)
                    .forRead(
                            file -> table.fileIO().newInputStream(file.filePath()),
                            buildIOMetaList(
                                    table.store().pathFactory().globalIndexFileFactory(),
                                    splits.get(0).vectorIndexFiles()));
        }
        return indexer;
    }

    protected GlobalIndexer createGlobalIndexer(String indexType) {
        return GlobalIndexer.createForRead(
                indexType,
                Collections.singletonList(vectorColumn),
                table.coreOptions().toConfiguration());
    }

    private GlobalIndexer createGlobalIndexer(String indexType, GlobalIndexMeta meta) {
        if (meta.extraFieldIds() == null || CentroidIndexMeta.hasBitmapFields(meta)) {
            return createGlobalIndexer(indexType);
        }
        return GlobalIndexer.createForRead(
                indexType,
                meta.getIndexedFields(table.rowType()),
                table.coreOptions().toConfiguration());
    }

    /**
     * Prefer an exact scalar pre-filter. Otherwise, combine proven matches with post-filtered ANN
     * candidates. Raw sources retain their requested exact scoring.
     */
    protected void prepareSplits(
            List<? extends VectorSearchSplit> splits,
            List<IndexVectorSearchSplit> indexSplits,
            List<RawVectorSearchSplit> rawSplits) {
        splitSearchSplits(splits, indexSplits, rawSplits);
        scalarPreFilter = null;
        postFiltering = false;
        postFilterMatches = null;
        shardFilters = new IdentityHashMap<>();
        shardBuildSchemas = new HashMap<>();
        indexedLiveRows = null;
        if (!indexSplits.isEmpty()) {
            List<Range> ranges = new ArrayList<>(indexSplits.size());
            for (IndexVectorSearchSplit split : indexSplits) {
                ranges.add(new Range(split.rowRangeStart(), split.rowRangeEnd()));
            }
            indexedLiveRows =
                    GlobalIndexLiveRowFilter.liveRows(table, planSnapshot, partitionFilter, ranges);
            // Raw search owns these rows. Exclude them before deriving the ANN include bitmap.
            if (filter != null
                    && !rawSplits.isEmpty()
                    && scalarPrefilterMode != GlobalIndexSearchMode.FAST
                    && DataEvolutionGlobalIndexScanner.hasArrayFieldPredicate(filter)) {
                if (indexedLiveRows == null) {
                    indexedLiveRows = bitmapOf(ranges);
                }
                indexedLiveRows.andNot(bitmapOf(rawRowRanges(rawSplits)));
            }
        }
        liveRowsPrepared = true;
        if (filter == null || indexSplits.isEmpty()) {
            return;
        }
        List<IndexVectorSearchSplit> otherSplits = new ArrayList<>();
        for (IndexVectorSearchSplit split : indexSplits) {
            IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter =
                    CentroidBitmapFilter.create(
                            table, filter, split.vectorIndexFiles(), shardBuildSchemas);
            shardFilters.put(split.vectorIndexFiles(), shardFilter);
            if (shardFilter == null) {
                otherSplits.add(split);
            }
        }
        if (otherSplits.isEmpty()) {
            return;
        }
        RoaringNavigableMap64 matchedRows = scalarMatchedRows(otherSplits, indexedLiveRows);
        if (matchedRows != null) {
            scalarPreFilter = matchedRows;
            return;
        }
        postFiltering = true;
    }

    @Nullable
    private IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter(
            List<IndexFileMeta> files) {
        if (shardFilters != null && shardFilters.containsKey(files)) {
            return shardFilters.get(files);
        }
        // Distributed readers receive deserialized splits and recreate file readers on the worker.
        if (shardBuildSchemas == null) {
            shardBuildSchemas = new HashMap<>();
        }
        return CentroidBitmapFilter.create(table, filter, files, shardBuildSchemas);
    }

    protected List<RoaringNavigableMap64> preFilters(List<IndexVectorSearchSplit> splits) {
        List<Range> indexedRowRanges = new ArrayList<>(splits.size());
        for (IndexVectorSearchSplit split : splits) {
            indexedRowRanges.add(new Range(split.rowRangeStart(), split.rowRangeEnd()));
        }

        RoaringNavigableMap64 liveRows =
                liveRowsPrepared
                        ? indexedLiveRows
                        : GlobalIndexLiveRowFilter.liveRows(
                                table, planSnapshot, partitionFilter, indexedRowRanges);
        RoaringNavigableMap64 matchedRows = postFiltering ? null : scalarPreFilter;
        if (!postFiltering && matchedRows == null && shardFilters == null) {
            matchedRows = scalarMatchedRows(splits, liveRows);
        }

        List<RoaringNavigableMap64> includeRowIds = new ArrayList<>(splits.size());
        boolean hasFilter = false;
        for (int i = 0; i < indexedRowRanges.size(); i++) {
            Range splitRange = indexedRowRanges.get(i);
            RoaringNavigableMap64 splitRows = bitmapOf(splitRange);

            RoaringNavigableMap64 include = new RoaringNavigableMap64();
            include.or(splitRows);
            if (liveRows != null) {
                include.and(liveRows);
            }
            if (matchedRows != null && shardFilter(splits.get(i).vectorIndexFiles()) == null) {
                include.and(matchedRows);
            }

            if (include.getLongCardinality() == splitRange.count()) {
                includeRowIds.add(null);
            } else {
                includeRowIds.add(include);
                hasFilter = true;
            }
        }
        return hasFilter ? includeRowIds : Collections.emptyList();
    }

    /**
     * Rows of the indexed splits that satisfy {@link #filter} according to the scalar global
     * indexes, or {@code null} when no index can evaluate the predicate (no scalar index files, or
     * a function the reader does not support); {@code null} means "cannot decide", never "no rows
     * match". The set is exact: an index answer that may be a superset (see {@link
     * FilteredRowIdReader#isExact}) is refined from the data when {@code
     * global-index.filter.refine-from-data} allows it and excluded otherwise, because a superset
     * ranked by the ANN would push matching rows out of the top-k where the engine-side filter
     * cannot bring them back.
     */
    @Nullable
    private RoaringNavigableMap64 scalarMatchedRows(
            List<IndexVectorSearchSplit> splits, @Nullable RoaringNavigableMap64 liveRows) {
        if (filter == null) {
            return null;
        }

        Set<IndexFileMeta> scalarIndexFiles =
                new TreeSet<>(Comparator.comparing(IndexFileMeta::fileName));
        RoaringNavigableMap64 splitRows = new RoaringNavigableMap64();
        for (IndexVectorSearchSplit split : splits) {
            scalarIndexFiles.addAll(split.scalarIndexFiles());
            splitRows.addRange(new Range(split.rowRangeStart(), split.rowRangeEnd()));
        }
        if (liveRows != null) {
            splitRows.and(liveRows);
        }
        if (splitRows.isEmpty()) {
            return splitRows;
        }

        DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
        Optional<DataEvolutionGlobalIndexScanner> optionalScanner =
                DataEvolutionGlobalIndexScanner.createForScalarFilters(
                        table,
                        planSnapshot,
                        partitionFilter,
                        scalarIndexFiles,
                        scalarPrefilterMode,
                        schema);
        if (!optionalScanner.isPresent()) {
            return null;
        }

        try (DataEvolutionGlobalIndexScanner scanner = optionalScanner.get()) {
            Optional<GlobalIndexEvaluator.Evaluation> evaluation =
                    scanner.scanWithCoverage(filter, splitRows);
            if (!evaluation.isPresent()) {
                // A partial OR proves some matches but cannot exclude nearer unindexed rows.
                postFilterMatches =
                        FilteredRowIdReader.exactOrMatches(
                                scanner,
                                table.rowType(),
                                filter,
                                scalarIndexFiles,
                                splitRows,
                                schema);
                return null;
            }
            RoaringNavigableMap64 matched = evaluation.get().result().results();
            if (FilteredRowIdReader.isExact(
                    table.rowType(), filter, evaluation.get(), scalarIndexFiles, schema)) {
                return matched;
            }
            if (!FilteredRowIdReader.shouldRefine(table, filter)) {
                // Exclude unverified candidates, but keep independently proven OR matches.
                RoaringNavigableMap64 exactMatches =
                        FilteredRowIdReader.exactOrMatches(
                                scanner,
                                table.rowType(),
                                filter,
                                scalarIndexFiles,
                                splitRows,
                                schema);
                if (!exactMatches.equals(matched)) {
                    FilteredRowIdReader.warnCandidatesExcluded(LOG, table, filter);
                }
                return exactMatches;
            }
            RoaringNavigableMap64 candidates = RoaringNavigableMap64.and(matched, splitRows);
            return new FilteredRowIdReader(table, planSnapshot, partitionFilter, filter)
                    .matchingRowIds(candidates);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Nullable
    protected RoaringNavigableMap64 rawPreFilter(List<RawVectorSearchSplit> splits) {
        if (filter == null) {
            return null;
        }

        RoaringNavigableMap64 rawRows = bitmapOf(rawRowRanges(splits));
        if (rawRows.isEmpty()) {
            return null;
        }

        Set<IndexFileMeta> scalarIndexFiles =
                new TreeSet<>(Comparator.comparing(IndexFileMeta::fileName));
        for (RawVectorSearchSplit split : splits) {
            scalarIndexFiles.addAll(split.scalarIndexFiles());
        }
        Optional<DataEvolutionGlobalIndexScanner> optionalScanner =
                DataEvolutionGlobalIndexScanner.createForScalarFilters(
                        table,
                        planSnapshot,
                        partitionFilter,
                        scalarIndexFiles,
                        scalarPrefilterMode);
        if (!optionalScanner.isPresent()) {
            return null;
        }

        RoaringNavigableMap64 include = new RoaringNavigableMap64();
        try (DataEvolutionGlobalIndexScanner scanner = optionalScanner.get()) {
            Optional<GlobalIndexEvaluator.Evaluation> result = scanner.scanWithCoverage(filter);
            if (!result.isPresent()) {
                return null;
            }
            include.or(result.get().result().results());
            if (result.get().coveredRanges() != null) {
                if (scalarPrefilterMode != GlobalIndexSearchMode.FAST) {
                    RoaringNavigableMap64 missing = bitmapOf(rawRowRanges(splits));
                    missing.andNot(bitmapOf(result.get().coveredRanges()));
                    include.or(missing);
                }
            } else {
                include.or(
                        scanner.unindexedRowsForContributingFields(
                                        result.get().contributingFieldIds())
                                .results());
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        include.and(rawRows);
        return include;
    }

    /** Keep global row IDs, but send each worker only the proven matches in its split. */
    @Nullable
    protected RoaringNavigableMap64 postFilterMatches(IndexVectorSearchSplit split) {
        if (postFilterMatches == null || postFilterMatches.isEmpty()) {
            return null;
        }
        RoaringNavigableMap64 rows =
                bitmapOf(new Range(split.rowRangeStart(), split.rowRangeEnd()));
        rows.and(postFilterMatches);
        return rows.isEmpty() ? null : rows;
    }

    protected CompletableFuture<Optional<ScoredGlobalIndexResult>> eval(
            GlobalIndexer globalIndexer,
            IndexPathFactory indexPathFactory,
            long rowRangeStart,
            long rowRangeEnd,
            List<IndexFileMeta> vectorIndexFiles,
            float[] vector,
            int searchLimit,
            @Nullable RoaringNavigableMap64 includeRowIds,
            @Nullable RoaringNavigableMap64 exactMatches,
            ExecutorService executor) {
        if (queryMatrix != null) {
            return VectorSearchPostFilter.mapBatchResult(
                    evalBatch(
                            globalIndexer,
                            indexPathFactory,
                            rowRangeStart,
                            rowRangeEnd,
                            vectorIndexFiles,
                            queryMatrix,
                            searchLimit,
                            includeRowIds,
                            exactMatches,
                            executor),
                    perToken -> {
                        List<ScoredGlobalIndexResult> candidates = new ArrayList<>();
                        for (Optional<ScoredGlobalIndexResult> hits : perToken) {
                            hits.ifPresent(candidates::add);
                        }
                        return Optional.of(mergeIndexedCandidates(candidates));
                    });
        }
        if (vectorIndexFiles.isEmpty()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter =
                shardFilter(vectorIndexFiles);
        GlobalIndexReader reader =
                createVectorReader(
                        globalIndexer,
                        indexPathFactory,
                        rowRangeStart,
                        rowRangeEnd,
                        vectorIndexFiles,
                        shardFilter,
                        executor);
        if (postFiltering && shardFilter == null) {
            CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> batch =
                    evalPostFilter(
                            reader,
                            rowRangeStart,
                            rowRangeEnd,
                            new float[][] {vector},
                            searchLimit,
                            includeRowIds,
                            exactMatches);
            return VectorSearchPostFilter.mapBatchResult(batch, results -> results.get(0));
        }
        VectorSearch vectorSearch =
                new VectorSearch(vector, searchLimit, vectorColumn.name(), options)
                        .withIncludeRowIds(includeRowIds);
        return reader.visitVectorSearch(vectorSearch)
                .whenComplete((r, t) -> IOUtils.closeQuietly(reader))
                .thenApply(Function.identity());
    }

    protected CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> evalBatch(
            GlobalIndexer globalIndexer,
            IndexPathFactory indexPathFactory,
            long rowRangeStart,
            long rowRangeEnd,
            List<IndexFileMeta> vectorIndexFiles,
            float[][] vectors,
            int searchLimit,
            @Nullable RoaringNavigableMap64 includeRowIds,
            @Nullable RoaringNavigableMap64 exactMatches,
            ExecutorService executor) {
        if (vectorIndexFiles.isEmpty()) {
            return CompletableFuture.completedFuture(emptyOptionalResults(vectors.length));
        }

        IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter =
                shardFilter(vectorIndexFiles);
        GlobalIndexReader reader =
                createVectorReader(
                        globalIndexer,
                        indexPathFactory,
                        rowRangeStart,
                        rowRangeEnd,
                        vectorIndexFiles,
                        shardFilter,
                        executor);
        if (postFiltering && shardFilter == null) {
            return evalPostFilter(
                    reader,
                    rowRangeStart,
                    rowRangeEnd,
                    vectors,
                    searchLimit,
                    includeRowIds,
                    exactMatches);
        }
        BatchVectorSearch batchVectorSearch =
                new BatchVectorSearch(vectors, searchLimit, vectorColumn.name(), options)
                        .withIncludeRowIds(includeRowIds);
        // Keep cleanup upstream of the cancellable stage while the native request is in flight.
        return reader.visitBatchVectorSearch(batchVectorSearch)
                .whenComplete((r, t) -> IOUtils.closeQuietly(reader))
                .thenApply(Function.identity());
    }

    protected GlobalIndexReader createVectorReader(
            GlobalIndexer globalIndexer,
            IndexPathFactory indexPathFactory,
            long rowRangeStart,
            long rowRangeEnd,
            List<IndexFileMeta> vectorIndexFiles,
            @Nullable IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter,
            ExecutorService executor) {
        List<GlobalIndexIOMeta> indexIOMetaList =
                buildIOMetaList(indexPathFactory, vectorIndexFiles);
        @SuppressWarnings("resource")
        FileIO fileIO = table.fileIO();
        GlobalIndexFileReader indexFileReader = m -> fileIO.newInputStream(m.filePath());
        GlobalIndexReader reader =
                globalIndexer.createReader(
                        indexFileReader,
                        indexIOMetaList,
                        rowRangeEnd - rowRangeStart + 1,
                        null,
                        executor);
        if (shardFilter != null) {
            ((CentroidShardFilterReader) reader).withShardFileFilter(shardFilter);
        }
        return new OffsetGlobalIndexReader(reader, rowRangeStart, rowRangeEnd);
    }

    private CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> evalPostFilter(
            GlobalIndexReader reader,
            long from,
            long to,
            float[][] vectors,
            int searchLimit,
            @Nullable RoaringNavigableMap64 include,
            @Nullable RoaringNavigableMap64 exactMatches) {
        try {
            int candidates =
                    VectorSearchPostFilter.candidateLimit(
                            limit, candidatesFactor, searchLimit, to - from + 1);
            return VectorSearchPostFilter.search(
                    vectors,
                    candidates,
                    searchLimit,
                    new Range(from, to),
                    include,
                    exactMatches,
                    (queries, count, rows) ->
                            reader.visitBatchVectorSearch(
                                    new BatchVectorSearch(
                                                    queries, count, vectorColumn.name(), options)
                                            .withIncludeRowIds(rows)),
                    rows ->
                            new FilteredRowIdReader(
                                            table,
                                            planSnapshot,
                                            partitionFilter,
                                            checkNotNull(filter))
                                    .matchingRowIds(rows),
                    () -> IOUtils.closeQuietly(reader));
        } catch (Throwable error) {
            IOUtils.closeQuietly(reader);
            CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> failed =
                    new CompletableFuture<>();
            failed.completeExceptionally(error);
            return failed;
        }
    }

    protected ScoredGlobalIndexResult withRawSearch(
            ScoredGlobalIndexResult result,
            List<RawVectorSearchSplit> rawSplits,
            @Nullable GlobalIndexer globalIndexer,
            @Nullable RoaringNavigableMap64 preFilter,
            float[] queryVector) {
        return withRawSearch(result, rawSplits, globalIndexer, preFilter, queryVector, null);
    }

    protected ScoredGlobalIndexResult withRawSearch(
            ScoredGlobalIndexResult result,
            List<RawVectorSearchSplit> rawSplits,
            @Nullable GlobalIndexer globalIndexer,
            @Nullable RoaringNavigableMap64 preFilter,
            float[] queryVector,
            @Nullable RoaringNavigableMap64 indexedRows) {
        List<Range> rawRowRanges = rawRowRanges(rawSplits);
        if (rawRowRanges.isEmpty()) {
            return result.topK(limit);
        }

        ScoredGlobalIndexResult rawResult =
                readRawSearch(
                        rawRowRanges,
                        preFilter,
                        rawSearchIndexer(rawSplits, globalIndexer),
                        queryVector);
        if (indexedRows != null) {
            // An indexed row keeps its first score even if it was evicted from the heap.
            RoaringNavigableMap64 unique = new RoaringNavigableMap64();
            unique.or(rawResult.results());
            unique.andNot(indexedRows);
            rawResult = ScoredGlobalIndexResult.create(unique, rawResult.scoreGetter());
        }
        return result.or(rawResult).topK(limit);
    }

    protected int indexedSearchLimit(String indexType) {
        int factor = configuredRefineFactor(indexType);
        // Several moderately good token matches can outrank each token's individual winner.
        return VectorSearchRefineOptions.searchLimit(
                limit, queryMatrix != null && factor == 0 ? 4 : factor);
    }

    protected ScoredGlobalIndexResult mergeIndexedCandidates(List<ScoredGlobalIndexResult> hits) {
        if (queryMatrix == null) {
            return ScoredGlobalIndexResult.merge(hits);
        }
        // Only row IDs survive token retrieval. The full lists supply all MaxSim scores.
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        for (ScoredGlobalIndexResult hit : hits) {
            rows.or(hit.results());
        }
        return ScoredGlobalIndexResult.create(rows, id -> 0f);
    }

    protected ScoredGlobalIndexResult maybeRerankIndexedResult(
            ScoredGlobalIndexResult result,
            String indexType,
            @Nullable GlobalIndexer globalIndexer,
            float[] queryVector) {
        if (queryMatrix != null && !result.results().isEmpty()) {
            return readRawRefineSearch(result.results(), globalIndexer, queryVector);
        }
        if ((!VectorIndexUtils.isMultiVector(vectorColumn.type())
                        && configuredRefineFactor(indexType) == 0)
                || result.results().isEmpty()) {
            return result;
        }
        ScoredGlobalIndexResult candidates = result.topK(indexedSearchLimit(indexType));
        return readRawRefineSearch(candidates.results(), globalIndexer, queryVector);
    }

    protected String vectorIndexType(List<IndexVectorSearchSplit> splits) {
        return firstVectorIndexFile(splits).indexType();
    }

    private List<GlobalIndexIOMeta> buildIOMetaList(
            IndexPathFactory indexPathFactory, List<IndexFileMeta> vectorIndexFiles) {
        List<GlobalIndexIOMeta> indexIOMetaList = new ArrayList<>();
        for (IndexFileMeta indexFile : vectorIndexFiles) {
            indexIOMetaList.add(CentroidIndexMeta.file(indexFile, indexPathFactory));
        }
        return indexIOMetaList;
    }

    private static RoaringNavigableMap64 bitmapOf(Range range) {
        RoaringNavigableMap64 bitmap = new RoaringNavigableMap64();
        bitmap.addRange(range);
        return bitmap;
    }

    private static RoaringNavigableMap64 bitmapOf(List<Range> ranges) {
        RoaringNavigableMap64 bitmap = new RoaringNavigableMap64();
        for (Range range : ranges) {
            bitmap.addRange(range);
        }
        return bitmap;
    }

    protected ScoredGlobalIndexResult readRawSearch(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 preFilter,
            @Nullable GlobalIndexer globalIndexer,
            float[] queryVector) {
        return readRawSearch(rawRowRanges, preFilter, rawSearchMetric(globalIndexer), queryVector);
    }

    protected ScoredGlobalIndexResult readRawSearch(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 preFilter,
            String metric,
            float[] queryVector) {
        return readRawSearch(rawRowRanges, preFilter, null, metric, queryVector, true);
    }

    protected ScoredGlobalIndexResult readRawRefineSearch(
            RoaringNavigableMap64 candidates,
            @Nullable GlobalIndexer globalIndexer,
            float[] queryVector) {
        return readRawCandidateSearch(
                candidates.toRangeList(),
                candidates,
                rawSearchMetric(globalIndexer),
                queryVector,
                false);
    }

    @Deprecated
    protected ScoredGlobalIndexResult readRawRefineSearch(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 candidates,
            @Nullable GlobalIndexer globalIndexer,
            float[] queryVector) {
        return readRawSearch(
                rawRowRanges, null, candidates, rawSearchMetric(globalIndexer), queryVector, false);
    }

    protected ScoredGlobalIndexResult readRawCandidateSearch(
            List<Range> rawRowRanges,
            RoaringNavigableMap64 candidates,
            String metric,
            float[] queryVector,
            boolean includeFilter) {
        return readRawSearch(rawRowRanges, null, candidates, metric, queryVector, includeFilter);
    }

    private ScoredGlobalIndexResult readRawSearch(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 preFilter,
            @Nullable RoaringNavigableMap64 scoreCandidates,
            String metric,
            float[] queryVector,
            boolean includeFilter) {
        rawRowRanges = filteredRawRowRanges(rawRowRanges, preFilter);
        if (rawRowRanges.isEmpty()) {
            return ScoredGlobalIndexResult.createEmpty();
        }

        PriorityQueue<long[]> topKHeap =
                new PriorityQueue<>(Math.max(1, limit + 1), WEAKEST_SCORE_FIRST);
        MaxSimScorer scorer =
                VectorIndexUtils.isMultiVector(vectorColumn.type())
                        ? new MaxSimScorer(
                                (ArrayType) vectorColumn.type(),
                                queryMatrix == null ? new float[][] {queryVector} : queryMatrix)
                        : null;

        readRawVectorRows(
                rawRowRanges,
                scoreCandidates,
                includeFilter,
                (rowId, row, vectorIndex) -> {
                    if (scorer != null) {
                        float score = scorer.score(row.getArray(vectorIndex));
                        if (score != Float.NEGATIVE_INFINITY) {
                            offerScore(topKHeap, limit, rowId, score);
                        }
                    } else {
                        float[] stored = getVector(row, vectorIndex);
                        checkVectorDimension(queryVector, stored);
                        offerScore(
                                topKHeap,
                                limit,
                                rowId,
                                VectorSearchMetric.computeScore(queryVector, stored, metric));
                    }
                });
        return scoredResult(topKHeap);
    }

    protected Map<Long, float[]> readRawVectors(
            RoaringNavigableMap64 candidates, boolean includeFilter) {
        return readRawVectors(candidates.toRangeList(), candidates, includeFilter);
    }

    protected Map<Long, float[]> readRawVectors(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 candidates,
            boolean includeFilter) {
        Map<Long, float[]> rawVectors = new HashMap<>();
        readRawVectorRows(
                rawRowRanges,
                candidates,
                includeFilter,
                (rowId, row, vectorIndex) -> rawVectors.put(rowId, getVector(row, vectorIndex)));
        return rawVectors;
    }

    @FunctionalInterface
    interface RawVectorConsumer {
        void accept(long rowId, InternalRow row, int vectorIndex);
    }

    void readRawVectorRows(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 candidates,
            boolean includeFilter,
            RawVectorConsumer consumer) {
        readRawVectorRows(rawRowRanges, candidates, includeFilter, null, consumer);
    }

    void readRawVectorRows(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 candidates,
            boolean includeFilter,
            @Nullable SnapshotReader snapshotReader,
            RawVectorConsumer consumer) {
        if (rawRowRanges.isEmpty()) {
            return;
        }
        FileStoreTable readTable = snapshotReader == null ? rawReadTable() : table;
        RowType readType = rawSearchReadType(includeFilter);
        TableScan.Plan plan;
        if (snapshotReader == null) {
            plan =
                    newRawReadBuilder(readTable, readType, false)
                            .withRowRanges(rawRowRanges)
                            .newScan()
                            .plan();
        } else {
            RowRangeIndex rowRangeIndex = RowRangeIndex.create(rawRowRanges);
            List<Split> fileSplits =
                    snapshotReader
                            .withReadType(readType)
                            .withRowRangeIndex(rowRangeIndex)
                            .read()
                            .splits();
            plan = DataEvolutionBatchScan.wrapToIndexSplits(fileSplits, rowRangeIndex, null);
        }
        ReadBuilder readBuilder = newRawReadBuilder(readTable, readType, includeFilter);
        int vectorIndex = readType.getFieldIndex(vectorColumn.name());
        int rowIdIndex = readType.getFieldIndex(SpecialFields.ROW_ID.name());

        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(
                    row -> {
                        long rowId = row.getLong(rowIdIndex);
                        if (candidates != null && !candidates.contains(rowId)) {
                            return;
                        }
                        if (row.isNullAt(vectorIndex)) {
                            return;
                        }
                        consumer.accept(rowId, row, vectorIndex);
                    });
        } catch (IOException e) {
            throw new RuntimeException("Failed to read raw vectors for vector search.", e);
        }
    }

    private List<Range> filteredRawRowRanges(
            List<Range> rawRowRanges, @Nullable RoaringNavigableMap64 preFilter) {
        if (preFilter == null) {
            return rawRowRanges;
        }
        return Range.and(
                Range.sortAndMergeOverlap(rawRowRanges, true),
                Range.sortAndMergeOverlap(preFilter.toRangeList(), true));
    }

    protected ScoredGlobalIndexResult scoreRawVectors(
            RoaringNavigableMap64 candidates,
            Map<Long, float[]> rawVectors,
            float[] queryVector,
            String metric,
            int topK) {
        PriorityQueue<long[]> topKHeap =
                new PriorityQueue<>(Math.max(1, topK + 1), WEAKEST_SCORE_FIRST);
        for (long rowId : candidates) {
            float[] stored = rawVectors.get(rowId);
            if (stored == null) {
                continue;
            }
            checkVectorDimension(queryVector, stored);
            offerScore(
                    topKHeap,
                    topK,
                    rowId,
                    VectorSearchMetric.computeScore(queryVector, stored, metric));
        }
        return scoredResult(topKHeap);
    }

    static void offerScore(PriorityQueue<long[]> topKHeap, int topK, long rowId, float score) {
        if (topK <= 0) {
            return;
        }
        long[] entry = new long[] {rowId, Float.floatToRawIntBits(score)};
        if (topKHeap.size() < topK) {
            topKHeap.offer(entry);
        } else if (WEAKEST_SCORE_FIRST.compare(entry, topKHeap.peek()) > 0) {
            topKHeap.poll();
            topKHeap.offer(entry);
        }
    }

    static ScoredGlobalIndexResult scoredResult(PriorityQueue<long[]> topKHeap) {
        if (topKHeap.isEmpty()) {
            return ScoredGlobalIndexResult.createEmpty();
        }
        RoaringNavigableMap64 resultBitmap = new RoaringNavigableMap64();
        Map<Long, Float> scoreMap = new HashMap<>();
        for (long[] entry : topKHeap) {
            long rowId = entry[0];
            resultBitmap.add(rowId);
            scoreMap.put(rowId, Float.intBitsToFloat((int) entry[1]));
        }
        return ScoredGlobalIndexResult.create(resultBitmap, scoreMap::get);
    }

    protected static void checkVectorDimension(float[] queryVector, float[] stored) {
        if (stored.length != queryVector.length) {
            throw new IllegalArgumentException(
                    String.format(
                            "Query vector dimension mismatch: expected %d, got %d",
                            stored.length, queryVector.length));
        }
    }

    protected RowType rawSearchReadType(boolean includeFilter) {
        RowType tableRowType = table.rowType();
        List<String> readFields = new ArrayList<>();
        readFields.add(vectorColumn.name());

        if (includeFilter && filter != null) {
            Set<String> filterFields = PredicateVisitor.collectFieldNames(filter);
            for (String field : tableRowType.getFieldNames()) {
                if (filterFields.contains(field) && !readFields.contains(field)) {
                    readFields.add(field);
                }
            }
        }

        return SpecialFields.rowTypeWithRowId(tableRowType.project(readFields));
    }

    private ReadBuilder newRawReadBuilder(
            FileStoreTable readTable, RowType readType, boolean includeFilter) {
        ReadBuilder readBuilder = readTable.newReadBuilder().withReadType(readType);
        if (partitionFilter != null) {
            readBuilder.withPartitionFilter(partitionFilter);
        }
        if (includeFilter && filter != null) {
            readBuilder.withFilter(filter);
        }
        return readBuilder;
    }

    private FileStoreTable rawReadTable() {
        if (planSnapshot == null) {
            return table;
        }

        Map<String, String> pinOptions = new HashMap<>();
        pinOptions.put(
                CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.FROM_SNAPSHOT.toString());
        pinOptions.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(planSnapshot.id()));
        pinOptions.put(CoreOptions.SCAN_VERSION.key(), null);
        pinOptions.put(CoreOptions.SCAN_TAG_NAME.key(), null);
        pinOptions.put(CoreOptions.SCAN_WATERMARK.key(), null);
        pinOptions.put(CoreOptions.SCAN_TIMESTAMP.key(), null);
        pinOptions.put(CoreOptions.SCAN_TIMESTAMP_MILLIS.key(), null);
        return table.copyWithoutTimeTravel(pinOptions);
    }

    private static void splitSearchSplits(
            List<? extends VectorSearchSplit> splits,
            List<IndexVectorSearchSplit> indexSplits,
            List<RawVectorSearchSplit> rawSplits) {
        for (VectorSearchSplit split : splits) {
            if (split instanceof IndexVectorSearchSplit) {
                indexSplits.add((IndexVectorSearchSplit) split);
            } else if (split instanceof RawVectorSearchSplit) {
                rawSplits.add((RawVectorSearchSplit) split);
            }
        }
    }

    protected static List<Range> rawRowRanges(List<RawVectorSearchSplit> rawSplits) {
        List<Range> rawRowRanges = new ArrayList<>();
        for (RawVectorSearchSplit split : rawSplits) {
            rawRowRanges.addAll(split.rowRanges());
        }
        return Range.sortAndMergeOverlap(rawRowRanges, true);
    }

    @Nullable
    protected GlobalIndexer rawSearchIndexer(
            List<RawVectorSearchSplit> rawSplits, @Nullable GlobalIndexer globalIndexer) {
        if (globalIndexer != null) {
            return globalIndexer;
        }
        for (RawVectorSearchSplit split : rawSplits) {
            String indexType = split.indexType();
            if (indexType != null) {
                return createGlobalIndexer(indexType);
            }
        }
        return null;
    }

    protected float[] getVector(InternalRow row, int vectorIndex) {
        if (vectorColumn.type().getTypeRoot() == DataTypeRoot.VECTOR) {
            InternalVector vector = row.getVector(vectorIndex);
            return vector.toFloatArray();
        } else if (vectorColumn.type().getTypeRoot() == DataTypeRoot.ARRAY) {
            InternalArray array = row.getArray(vectorIndex);
            return array.toFloatArray();
        }
        throw new IllegalArgumentException(
                "Unsupported vector column type: " + vectorColumn.type());
    }

    protected String rawSearchMetric(@Nullable GlobalIndexer globalIndexer) {
        if (VectorIndexUtils.isMultiVector(vectorColumn.type())) {
            return "cosine";
        }
        String metric = null;
        if (globalIndexer != null) {
            if (!(globalIndexer instanceof VectorGlobalIndexer)) {
                throw new IllegalArgumentException(
                        "Index type '"
                                + globalIndexer.getClass().getName()
                                + "' does not provide vector metric for raw search.");
            }
            metric = ((VectorGlobalIndexer) globalIndexer).metric();
        }
        if (metric == null) {
            metric = configuredRawSearchMetric();
        }
        return metric == null ? "l2" : VectorSearchMetric.normalize(metric);
    }

    @Nullable
    private String configuredRawSearchMetric() {
        String metric = configuredRawSearchMetric(options);
        return metric == null ? configuredRawSearchMetric(table.options()) : metric;
    }

    @Nullable
    private String configuredRawSearchMetric(Map<String, String> options) {
        String fieldPrefix = "fields." + vectorColumn.name() + ".";
        if (options.containsKey(fieldPrefix + "index-options")) {
            CoreOptions configured = new CoreOptions(new Options(table.options(), options));
            VectorIndexOptions resolved =
                    VectorIndexOptions.resolveConfigured(
                            configured.toConfiguration(), null, vectorColumn.name());
            if (resolved.type() == null) {
                resolved =
                        VectorIndexOptions.resolveConfigured(
                                configured.toConfiguration(), "vector", vectorColumn.name());
            }
            String configuredMetric = resolved.options().get(resolved.type() + ".metric");
            if (configuredMetric != null) {
                return configuredMetric;
            }
        }
        String metric = option(options, fieldPrefix + "distance.metric");
        if (metric == null) {
            metric = option(options, fieldPrefix + "metric");
        }
        if (metric == null) {
            metric = option(options, "test.vector.metric");
        }
        if (metric == null) {
            metric = option(options, "lumina.distance.metric");
        }
        if (metric == null) {
            metric = option(options, "distance.metric");
        }
        if (metric == null) {
            metric = option(options, "metric");
        }
        if (metric != null) {
            return metric;
        }

        for (Map.Entry<String, String> entry : options.entrySet()) {
            String key = entry.getKey();
            if (key.endsWith(".distance.metric") || key.endsWith(".metric")) {
                String value = VectorSearchMetric.normalize(entry.getValue());
                if (isRawSearchMetric(value)) {
                    if (metric != null && !metric.equals(value)) {
                        return null;
                    }
                    metric = value;
                }
            }
        }
        return metric;
    }

    @Nullable
    private static String option(Map<String, String> options, String key) {
        String value = options.get(key);
        return value == null ? null : VectorSearchMetric.normalize(value);
    }

    private static boolean isRawSearchMetric(String metric) {
        return VectorSearchMetric.isSupported(metric);
    }

    protected int configuredRefineFactor(String indexType) {
        VectorIndexOptions resolved =
                VectorIndexOptions.resolve(
                        new Options(
                                table == null ? Collections.emptyMap() : table.options(), options),
                        indexType,
                        vectorColumn.name());
        return VectorSearchRefineOptions.resolve(
                options, resolved.options().toMap(), vectorColumn.name(), resolved.type());
    }

    private static IndexFileMeta firstVectorIndexFile(List<IndexVectorSearchSplit> splits) {
        for (IndexVectorSearchSplit split : splits) {
            if (!split.vectorIndexFiles().isEmpty()) {
                return split.vectorIndexFiles().get(0);
            }
        }
        throw new IllegalArgumentException("No vector index files found.");
    }

    private static List<Optional<ScoredGlobalIndexResult>> emptyOptionalResults(int n) {
        List<Optional<ScoredGlobalIndexResult>> results = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            results.add(Optional.empty());
        }
        return results;
    }
}
