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
import org.apache.paimon.Snapshot;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexCoverage;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.bitmap.MultiValueBitmapIndexReader;
import org.apache.paimon.globalindex.bitmap.MultiValueGlobalIndexerFactory;
import org.apache.paimon.globalindex.bitmap.MultiValueIndexFileMeta;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.ArrayFieldTransform;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FieldTransform;
import org.apache.paimon.predicate.FullTextSearch;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Implementation for {@link FullTextRead}. */
public class DataEvolutionFullTextRead implements FullTextRead {

    private static final Logger LOG = LoggerFactory.getLogger(DataEvolutionFullTextRead.class);

    private final FileStoreTable table;
    @Nullable private final PartitionPredicate partitionFilter;
    @Nullable private final Predicate filter;
    private final int limit;
    private final DataField textColumn;
    private final String query;

    public DataEvolutionFullTextRead(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            int limit,
            List<DataField> textColumns,
            String query) {
        this(table, partitionFilter, null, limit, textColumns, query);
    }

    public DataEvolutionFullTextRead(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            int limit,
            List<DataField> textColumns,
            String query) {
        this.table = table;
        this.partitionFilter = partitionFilter;
        this.filter = filter;
        this.limit = limit;
        if (textColumns.size() != 1) {
            throw new IllegalArgumentException(
                    "Full-text search expects exactly one text column, got: " + textColumns);
        }
        this.textColumn = textColumns.get(0);
        this.query = query;
    }

    @Override
    public GlobalIndexResult read(List<FullTextSearchSplit> splits) {
        return read(splits, null, table);
    }

    @Override
    public GlobalIndexResult read(FullTextScan.Plan plan) {
        FileStoreTable readTable =
                plan instanceof DataEvolutionFullTextScan.PlanImpl
                        ? ((DataEvolutionFullTextScan.PlanImpl) plan).readTable
                        : table;
        return read(plan.splits(), plan.snapshot(), readTable);
    }

    private GlobalIndexResult read(
            List<FullTextSearchSplit> splits,
            @Nullable Snapshot planSnapshot,
            FileStoreTable readTable) {
        if (splits.isEmpty()) {
            return GlobalIndexResult.createEmpty();
        }

        IndexPathFactory indexPathFactory = table.store().pathFactory().globalIndexFileFactory();

        int parallelism = table.coreOptions().toConfiguration().get(GLOBAL_INDEX_THREAD_NUM);
        ExecutorService executor = GlobalIndexReadThreadPool.getExecutorService(parallelism);

        Map<String, List<IndexFullTextSearchSplit>> splitsByColumn = new HashMap<>();
        List<IndexFullTextSearchSplit> indexSplits = new ArrayList<>();
        List<Range> rawRowRanges = new ArrayList<>();
        for (FullTextSearchSplit split : splits) {
            if (split instanceof IndexFullTextSearchSplit) {
                IndexFullTextSearchSplit indexSplit = (IndexFullTextSearchSplit) split;
                indexSplits.add(indexSplit);
                splitsByColumn
                        .computeIfAbsent(indexSplit.columnName(), k -> new ArrayList<>())
                        .add(indexSplit);
            } else if (split instanceof RawFullTextSearchSplit) {
                rawRowRanges.addAll(((RawFullTextSearchSplit) split).rowRanges());
            }
        }

        GlobalIndexFileReader indexFileReader = m -> table.fileIO().newInputStream(m.filePath());
        RoaringNavigableMap64 liveRows =
                GlobalIndexLiveRowFilter.liveRows(table, planSnapshot, partitionFilter, null);
        RoaringNavigableMap64 matchedRows =
                matchedRows(indexSplits, planSnapshot, liveRows, readTable);
        ScoredGlobalIndexResult result =
                evalQuery(
                        splitsByColumn,
                        indexPathFactory,
                        indexFileReader,
                        executor,
                        liveRows,
                        matchedRows);
        if (!rawRowRanges.isEmpty()) {
            result =
                    new RawFullTextReadImpl(
                                    readTable,
                                    planSnapshot,
                                    partitionFilter,
                                    filter,
                                    limit,
                                    textColumn,
                                    this::evalQuery)
                            .withRawSearch(result, rawRowRanges, splitsByColumn, executor);
        }
        return result.topK(limit);
    }

    /**
     * Rows of the indexed splits that satisfy {@link #filter}, or {@code null} when there is no
     * filter. The set is exact: rows enter top-k ranking only when the whole predicate holds.
     *
     * <ul>
     *   <li>Rows whose filter columns are covered by a scalar global index are decided by the
     *       index. When the index answer may be a superset (a conjunct it could not evaluate was
     *       dropped, or a {@code contains} / {@code endsWith} / {@code like} leaf, which BTree
     *       answers with every non-null row), the candidates are refined by reading their filter
     *       columns if {@code global-index.filter.refine-from-data} allows it, and excluded
     *       otherwise. When every index covering the filter columns declines the predicate, the
     *       rows are excluded in {@code fast} and otherwise decided by reading their filter
     *       columns.
     *   <li>Rows whose filter columns are not covered follow {@code
     *       scalar-index.prefilter.search-mode}: excluded in {@code fast}, otherwise decided by
     *       reading their filter columns.
     * </ul>
     *
     * <p>Either way the rows stay in the existing full-text index and are handed to it as an
     * include bitmap, so BM25 statistics are those of the full corpus.
     */
    @Nullable
    private RoaringNavigableMap64 matchedRows(
            List<IndexFullTextSearchSplit> indexSplits,
            @Nullable Snapshot planSnapshot,
            @Nullable RoaringNavigableMap64 liveRows,
            FileStoreTable readTable) {
        if (filter == null || indexSplits.isEmpty()) {
            return null;
        }

        RoaringNavigableMap64 covered = new RoaringNavigableMap64();
        Set<IndexFileMeta> scalarIndexFiles =
                new TreeSet<>(Comparator.comparing(IndexFileMeta::fileName));
        for (IndexFullTextSearchSplit split : indexSplits) {
            for (Range range : split.searchRowRanges()) {
                covered.addRange(range);
            }
            scalarIndexFiles.addAll(split.scalarIndexFiles());
        }
        if (liveRows != null) {
            covered.and(liveRows);
        }

        RoaringNavigableMap64 unindexed = new RoaringNavigableMap64();
        GlobalIndexSearchMode prefilterMode = table.coreOptions().scalarPrefilterSearchMode();
        DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
        Snapshot coverageSnapshot = planSnapshot;
        if (prefilterMode != GlobalIndexSearchMode.FAST) {
            Map<Integer, java.util.function.Predicate<byte[]>> coverage = arrayCoverage(filter);
            // Split lists carry no snapshot. Resolve one to find uncovered array rows.
            if (coverageSnapshot == null && !coverage.isEmpty()) {
                coverageSnapshot = TimeTravelUtil.tryTravelOrLatest(table);
            }
            scalarIndexFiles.removeIf(
                    file -> {
                        if (!MultiValueGlobalIndexerFactory.IDENTIFIER.equals(file.indexType())) {
                            return false;
                        }
                        GlobalIndexMeta meta = file.globalIndexMeta();
                        java.util.function.Predicate<byte[]> covers =
                                coverage.get(meta.indexFieldId());
                        return covers != null
                                && (!schema.isCompatible(file) || !covers.test(meta.indexMeta()));
                    });
        }
        for (Range range :
                new DataEvolutionGlobalIndexCoverage(
                                table,
                                coverageSnapshot,
                                partitionFilter,
                                scalarIndexFiles,
                                prefilterMode,
                                schema)
                        .unindexedRanges(table.rowType(), filter)) {
            unindexed.addRange(range);
        }
        unindexed.and(covered);
        RoaringNavigableMap64 decidedByIndex =
                RoaringNavigableMap64.or(new RoaringNavigableMap64(), covered);
        decidedByIndex.andNot(unindexed);

        RoaringNavigableMap64 matched = new RoaringNavigableMap64();
        if (!decidedByIndex.isEmpty()) {
            matched.or(
                    evaluateWithIndexes(
                            readTable,
                            scalarIndexFiles,
                            planSnapshot,
                            prefilterMode,
                            schema,
                            decidedByIndex,
                            unindexed));
        }
        if (!unindexed.isEmpty()) {
            matched.or(filterRows(readTable, planSnapshot, unindexed));
        }
        return matched;
    }

    private RoaringNavigableMap64 filterRows(
            FileStoreTable readTable, @Nullable Snapshot snapshot, RoaringNavigableMap64 rows) {
        FilteredRowIdReader reader =
                new FilteredRowIdReader(readTable, snapshot, partitionFilter, filter);
        // Use the same pinned branches as raw text reads for scalar refinement.
        TableScan.Plan plan =
                RawFullTextReadImpl.planRowRanges(
                        readTable,
                        snapshot,
                        partitionFilter,
                        reader.readType(),
                        Range.sortAndMergeOverlap(rows.toRangeList(), true));
        return reader.matchingRowIds(rows, plan.splits());
    }

    private Map<Integer, java.util.function.Predicate<byte[]>> arrayCoverage(Predicate predicate) {
        Map<Integer, java.util.function.Predicate<byte[]>> coverage = new HashMap<>();
        if (predicate instanceof CompoundPredicate) {
            CompoundPredicate compound = (CompoundPredicate) predicate;
            boolean union = compound.function() instanceof Or;
            // For the same array, a partial AND can supply candidates, but OR needs every arm.
            for (Predicate child : GlobalIndexEvaluator.normalizedChildren(compound)) {
                arrayCoverage(child)
                        .forEach(
                                (id, test) ->
                                        coverage.merge(
                                                id, test, (a, b) -> union ? a.and(b) : a.or(b)));
            }
        } else if (predicate instanceof LeafPredicate) {
            LeafPredicate leaf = (LeafPredicate) predicate;
            if (leaf.transform() instanceof ArrayFieldTransform) {
                ArrayFieldTransform field = (ArrayFieldTransform) leaf.transform();
                int id = table.rowType().getField(field.fieldRef().name()).id();
                boolean supported =
                        MultiValueBitmapIndexReader.supportsArrayField(
                                leaf.function(), leaf.literals());
                coverage.put(
                        id,
                        metadata ->
                                supported
                                        && MultiValueIndexFileMeta.containsChild(
                                                metadata, field.fieldId()));
            } else if (leaf.transform() instanceof FieldTransform) {
                FieldRef field = ((FieldTransform) leaf.transform()).fieldRef();
                if (field.type() instanceof ArrayType
                        && ((ArrayType) field.type()).getElementType() instanceof RowType) {
                    // Child postings cannot establish whether the parent array is null.
                    coverage.put(table.rowType().getField(field.name()).id(), metadata -> false);
                }
            }
        }
        return coverage;
    }

    private RoaringNavigableMap64 evaluateWithIndexes(
            FileStoreTable readTable,
            Set<IndexFileMeta> scalarIndexFiles,
            @Nullable Snapshot planSnapshot,
            GlobalIndexSearchMode prefilterMode,
            DataEvolutionIndexSchema schema,
            RoaringNavigableMap64 eligibleRows,
            RoaringNavigableMap64 unindexed) {
        Optional<DataEvolutionGlobalIndexScanner> optionalScanner =
                DataEvolutionGlobalIndexScanner.createForScalarFilters(
                        table,
                        planSnapshot,
                        partitionFilter,
                        scalarIndexFiles,
                        prefilterMode,
                        schema);
        if (!optionalScanner.isPresent()) {
            return unindexedFilter(prefilterMode, eligibleRows, unindexed);
        }
        try (DataEvolutionGlobalIndexScanner scanner = optionalScanner.get()) {
            Optional<GlobalIndexEvaluator.Evaluation> result =
                    scanner.scanWithCoverage(filter, eligibleRows);
            if (!result.isPresent()) {
                if (prefilterMode == GlobalIndexSearchMode.FAST
                        && DataEvolutionGlobalIndexScanner.hasArrayFieldPredicate(filter)) {
                    RoaringNavigableMap64 exact =
                            FilteredRowIdReader.exactOrMatches(
                                    scanner,
                                    table.rowType(),
                                    filter,
                                    scalarIndexFiles,
                                    eligibleRows,
                                    schema);
                    if (!exact.isEmpty()) {
                        return exact;
                    }
                }
                return unindexedFilter(prefilterMode, eligibleRows, unindexed);
            }
            GlobalIndexEvaluator.Evaluation evaluation = result.get();
            // Only exclude uncovered ranges when the data path will read them.
            if (prefilterMode != GlobalIndexSearchMode.FAST && evaluation.coveredRanges() != null) {
                RoaringNavigableMap64 coverage = new RoaringNavigableMap64();
                for (Range range : evaluation.coveredRanges()) {
                    coverage.addRange(range);
                }
                RoaringNavigableMap64 missing =
                        RoaringNavigableMap64.or(new RoaringNavigableMap64(), eligibleRows);
                missing.andNot(coverage);
                unindexed.or(missing);
                eligibleRows.and(coverage);
            }
            RoaringNavigableMap64 candidates =
                    RoaringNavigableMap64.and(evaluation.result().results(), eligibleRows);
            if (candidates.isEmpty()
                    || FilteredRowIdReader.isExact(
                            table.rowType(), filter, evaluation, scalarIndexFiles, schema)) {
                return candidates;
            }
            if (FilteredRowIdReader.shouldRefine(table, filter)) {
                return filterRows(readTable, planSnapshot, candidates);
            }
            RoaringNavigableMap64 exact =
                    DataEvolutionGlobalIndexScanner.hasArrayFieldPredicate(filter)
                            ? FilteredRowIdReader.exactOrMatches(
                                    scanner,
                                    table.rowType(),
                                    filter,
                                    scalarIndexFiles,
                                    eligibleRows,
                                    schema)
                            : new RoaringNavigableMap64();
            if (!exact.equals(candidates)) {
                FilteredRowIdReader.warnCandidatesExcluded(LOG, table, filter);
            }
            return exact;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private RoaringNavigableMap64 unindexedFilter(
            GlobalIndexSearchMode mode,
            RoaringNavigableMap64 eligibleRows,
            RoaringNavigableMap64 unindexed) {
        if (mode == GlobalIndexSearchMode.FAST) {
            warnUnindexedFilter();
        } else {
            unindexed.or(eligibleRows);
        }
        return new RoaringNavigableMap64();
    }

    private void warnUnindexedFilter() {
        LOG.warn(
                "Full-text search on table {} has a row filter {} that no scalar global index "
                        + "can evaluate. The fast scalar prefilter excludes these rows. Build a "
                        + "scalar index on the filtered columns or set "
                        + "scalar-index.prefilter.search-mode to full.",
                table.name(),
                filter);
    }

    ScoredGlobalIndexResult evalQuery(
            Map<String, List<IndexFullTextSearchSplit>> splitsByColumn,
            IndexPathFactory indexPathFactory,
            GlobalIndexFileReader indexFileReader,
            ExecutorService executor,
            @Nullable RoaringNavigableMap64 includeRowIds) {
        return evalQuery(
                splitsByColumn, indexPathFactory, indexFileReader, executor, null, includeRowIds);
    }

    private ScoredGlobalIndexResult evalQuery(
            Map<String, List<IndexFullTextSearchSplit>> splitsByColumn,
            IndexPathFactory indexPathFactory,
            GlobalIndexFileReader indexFileReader,
            ExecutorService executor,
            @Nullable RoaringNavigableMap64 liveRows,
            @Nullable RoaringNavigableMap64 matchedRows) {
        return evalColumnQuery(
                textColumn.name(),
                splitsByColumn,
                indexPathFactory,
                indexFileReader,
                executor,
                liveRows,
                matchedRows);
    }

    private ScoredGlobalIndexResult evalColumnQuery(
            String column,
            Map<String, List<IndexFullTextSearchSplit>> splitsByColumn,
            IndexPathFactory indexPathFactory,
            GlobalIndexFileReader indexFileReader,
            ExecutorService executor,
            @Nullable RoaringNavigableMap64 liveRows,
            @Nullable RoaringNavigableMap64 matchedRows) {
        List<IndexFullTextSearchSplit> columnSplits = splitsByColumn.get(column);
        if (columnSplits == null || columnSplits.isEmpty()) {
            return ScoredGlobalIndexResult.createEmpty();
        }

        // A column can carry splits from more than one index identity (per-range selection in the
        // scan when different indexes cover different ranges of the same column), so build the
        // reader from each split's own file meta rather than reusing the first split's identity.
        List<CompletableFuture<Optional<ScoredGlobalIndexResult>>> futures =
                new ArrayList<>(columnSplits.size());
        for (IndexFullTextSearchSplit split : columnSplits) {
            GlobalIndexer globalIndexer =
                    createIndexer(split.fullTextIndexFiles().get(0), textColumn);
            futures.add(
                    eval(
                            globalIndexer,
                            indexPathFactory,
                            split.rowRangeStart(),
                            split.rowRangeEnd(),
                            split.fullTextIndexFiles(),
                            indexFileReader,
                            executor,
                            includeRowIds(split, liveRows, matchedRows)));
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        List<ScoredGlobalIndexResult> results = new ArrayList<>(futures.size());
        for (CompletableFuture<Optional<ScoredGlobalIndexResult>> f : futures) {
            Optional<ScoredGlobalIndexResult> next = f.join();
            if (next.isPresent()) {
                results.add(next.get());
            }
        }

        return ScoredGlobalIndexResult.merge(results);
    }

    @Nullable
    private static RoaringNavigableMap64 includeRowIds(
            IndexFullTextSearchSplit split,
            @Nullable RoaringNavigableMap64 liveRows,
            @Nullable RoaringNavigableMap64 matchedRows) {
        RoaringNavigableMap64 include = new RoaringNavigableMap64();
        for (Range range : split.searchRowRanges()) {
            include.addRange(range);
        }
        if (liveRows != null) {
            include.and(liveRows);
        }
        if (matchedRows != null) {
            include.and(matchedRows);
        }
        long physicalRowCount = split.rowRangeEnd() - split.rowRangeStart() + 1;
        return include.getLongCardinality() == physicalRowCount ? null : include;
    }

    /**
     * Builds the {@link GlobalIndexer} for a single split from its own index file meta, so a column
     * served by several index identities (over different row ranges) reads each split with the
     * matching field configuration instead of the first split's.
     */
    private GlobalIndexer createIndexer(IndexFileMeta file, DataField textColumn) {
        String indexType = file.indexType();
        GlobalIndexMeta meta = checkNotNull(file.globalIndexMeta());
        if (meta.extraFieldIds() != null) {
            return GlobalIndexer.create(
                    indexType,
                    meta.getIndexedFields(table.rowType()),
                    table.coreOptions().toConfiguration());
        }
        return GlobalIndexer.create(
                indexType,
                Collections.singletonList(textColumn),
                table.coreOptions().toConfiguration());
    }

    private CompletableFuture<Optional<ScoredGlobalIndexResult>> eval(
            GlobalIndexer globalIndexer,
            IndexPathFactory indexPathFactory,
            long rowRangeStart,
            long rowRangeEnd,
            List<IndexFileMeta> fullTextIndexFiles,
            GlobalIndexFileReader indexFileReader,
            ExecutorService executor,
            @Nullable RoaringNavigableMap64 includeRowIds) {
        if (includeRowIds != null && includeRowIds.isEmpty()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        List<GlobalIndexIOMeta> indexIOMetaList = new ArrayList<>();
        for (IndexFileMeta indexFile : fullTextIndexFiles) {
            GlobalIndexMeta meta = checkNotNull(indexFile.globalIndexMeta());
            indexIOMetaList.add(
                    new GlobalIndexIOMeta(
                            indexPathFactory.toPath(indexFile),
                            indexFile.fileSize(),
                            meta.indexMeta()));
        }
        GlobalIndexReader reader =
                globalIndexer.createReader(
                        indexFileReader,
                        indexIOMetaList,
                        rowRangeEnd - rowRangeStart + 1,
                        null,
                        executor);
        // Each split returns its own top-k; the union's top-k after merge equals the global
        // top-k, and the native engine scores compound queries per document, so there is no
        // need to request every candidate of the range.
        FullTextSearch fullTextSearch =
                new FullTextSearch(textColumn.name(), query, limit)
                        .withIncludeRowIds(includeRowIds);
        return new OffsetGlobalIndexReader(reader, rowRangeStart, rowRangeEnd)
                .visitFullTextSearch(fullTextSearch)
                .whenComplete((r, t) -> IOUtils.closeQuietly(reader));
    }
}
