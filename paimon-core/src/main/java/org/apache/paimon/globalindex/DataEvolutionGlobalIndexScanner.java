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

import org.apache.paimon.CoreOptions.GlobalIndexSearchMode;
import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.fmindex.FMGlobalIndexerFactory;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.ArrayFieldTransform;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.globalindex.DataEvolutionIndexSchema.isArrayFieldIndex;
import static org.apache.paimon.predicate.PredicateVisitor.collectFieldIds;
import static org.apache.paimon.table.source.snapshot.TimeTravelUtil.tryTravelOrLatest;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Scanner for shard-based global indexes on data-evolution tables. */
public class DataEvolutionGlobalIndexScanner implements Closeable {

    private static final int MAX_TOP_N_LIMIT = 100;

    private static final Logger LOG =
            LoggerFactory.getLogger(DataEvolutionGlobalIndexScanner.class);

    private final Options options;
    private final RowType rowType;
    private final ExecutorService executor;
    private final GlobalIndexEvaluator globalIndexEvaluator;
    private final IndexPathFactory indexPathFactory;
    private final DataEvolutionGlobalIndexCoverage coverage;
    private final FileStoreTable table;
    private final List<IndexFileMeta> indexFiles;
    private final Map<Integer, List<IndexMetaFileGroup>> indexGroupsByField;
    private final FileIO fileIO;

    private DataEvolutionGlobalIndexScanner(
            FileStoreTable table,
            @Nullable Snapshot snapshot,
            @Nullable PartitionPredicate partitionFilter,
            GlobalIndexSearchMode searchMode,
            Collection<IndexFileMeta> coverageIndexFiles,
            Collection<IndexFileMeta> indexFiles,
            DataEvolutionIndexSchema schema) {
        this.table = table;
        this.indexFiles = new ArrayList<>(indexFiles);
        this.fileIO = table.fileIO();
        this.options = table.coreOptions().toConfiguration();
        this.rowType = table.rowType();
        this.executor =
                GlobalIndexReadThreadPool.getExecutorService(options.get(GLOBAL_INDEX_THREAD_NUM));
        this.indexPathFactory = table.store().pathFactory().globalIndexFileFactory();
        this.coverage =
                new DataEvolutionGlobalIndexCoverage(
                        table, snapshot, partitionFilter, coverageIndexFiles, searchMode, schema);
        this.indexGroupsByField = groupIndexFiles(this.indexFiles);
        this.globalIndexEvaluator = createEvaluator(null);
    }

    private GlobalIndexEvaluator createEvaluator(@Nullable RoaringNavigableMap64 eligibleRows) {
        GlobalIndexFileReader indexFileReader = meta -> fileIO.newInputStream(meta.filePath());
        IntFunction<Collection<GlobalIndexReader>> readersFunction =
                fId -> {
                    List<IndexMetaFileGroup> groups =
                            indexGroupsByField.getOrDefault(fId, Collections.emptyList());
                    if (groups.isEmpty()) {
                        return Collections.emptyList();
                    }

                    List<GlobalIndexReader> allReaders = new ArrayList<>();
                    for (IndexMetaFileGroup indexGroup : groups) {
                        allReaders.addAll(
                                createReaders(indexFileReader, indexGroup, rowType, eligibleRows));
                    }
                    return allReaders.isEmpty()
                            ? Collections.emptyList()
                            : Collections.singletonList(new UnionGlobalIndexReader(allReaders));
                };
        return new GlobalIndexEvaluator(rowType, readersFunction);
    }

    /** Groups metadata for both planning-time readers and reader-side query plans. */
    static Map<Integer, List<IndexMetaFileGroup>> groupIndexFiles(
            Collection<IndexFileMeta> indexFiles) {
        Map<List<Integer>, IndexMetaFileGroup> primaryGroups = new LinkedHashMap<>();
        for (IndexFileMeta indexFile : indexFiles) {
            GlobalIndexMeta meta = checkNotNull(indexFile.globalIndexMeta());
            int indexFieldId = meta.indexFieldId();
            List<Integer> fieldIds = meta.getIndexedFieldIds();
            IndexMetaFileGroup group = primaryGroups.get(fieldIds);
            if (group == null) {
                group = new IndexMetaFileGroup(indexFieldId, fieldIds);
                primaryGroups.put(fieldIds, group);
            }
            group.addFile(indexFile.indexType(), meta.rowRange(), indexFile);
        }

        Map<Integer, List<IndexMetaFileGroup>> groupsByField = new HashMap<>();
        for (IndexMetaFileGroup group : primaryGroups.values()) {
            groupsByField.computeIfAbsent(group.indexFieldId, k -> new ArrayList<>()).add(group);
        }
        return groupsByField;
    }

    /** All index files of one global index (single- or multi-column), grouped for reading. */
    static class IndexMetaFileGroup {

        private final int indexFieldId;
        private final List<Integer> fieldIds;
        private final Map<String, Map<Range, List<IndexFileMeta>>> metas = new HashMap<>();

        IndexMetaFileGroup(int indexFieldId, List<Integer> fieldIds) {
            this.indexFieldId = indexFieldId;
            this.fieldIds = fieldIds;
        }

        void addFile(String indexType, Range range, IndexFileMeta indexFile) {
            metas.computeIfAbsent(indexType, k -> new HashMap<>())
                    .computeIfAbsent(range, k -> new ArrayList<>())
                    .add(indexFile);
        }

        Map<String, Map<Range, List<IndexFileMeta>>> metas() {
            return metas;
        }

        /** The primary index column. */
        DataField indexField(RowType rowType) {
            return rowType.getField(indexFieldId);
        }

        /** The extra columns beyond the primary one; empty for a single-column index. */
        List<DataField> extraFields(RowType rowType) {
            return fieldIds.subList(1, fieldIds.size()).stream()
                    .map(rowType::getField)
                    .collect(Collectors.toList());
        }
    }

    public static Optional<DataEvolutionGlobalIndexScanner> create(
            FileStoreTable table, Collection<IndexFileMeta> indexFiles) {
        return create(table, null, null, indexFiles);
    }

    /** Search pre-filters use per-column coverage, so they require single-field definitions. */
    public static Optional<DataEvolutionGlobalIndexScanner> createForScalarFilters(
            FileStoreTable table,
            @Nullable Snapshot pinnedSnapshot,
            @Nullable PartitionPredicate partitionFilter,
            Collection<IndexFileMeta> indexFiles) {
        return createForScalarFilters(
                table,
                pinnedSnapshot,
                partitionFilter,
                indexFiles,
                table.coreOptions().scalarPrefilterSearchMode());
    }

    public static Optional<DataEvolutionGlobalIndexScanner> createForScalarFilters(
            FileStoreTable table,
            @Nullable Snapshot pinnedSnapshot,
            @Nullable PartitionPredicate partitionFilter,
            Collection<IndexFileMeta> indexFiles,
            GlobalIndexSearchMode searchMode) {
        return createForScalarFilters(
                table,
                pinnedSnapshot,
                partitionFilter,
                indexFiles,
                searchMode,
                new DataEvolutionIndexSchema(table));
    }

    public static Optional<DataEvolutionGlobalIndexScanner> createForScalarFilters(
            FileStoreTable table,
            @Nullable Snapshot pinnedSnapshot,
            @Nullable PartitionPredicate partitionFilter,
            Collection<IndexFileMeta> indexFiles,
            GlobalIndexSearchMode searchMode,
            DataEvolutionIndexSchema schema) {
        return create(
                table,
                pinnedSnapshot,
                partitionFilter,
                indexFiles.stream()
                        .filter(file -> isScalarFilterIndex(file, schema))
                        .collect(Collectors.toList()),
                searchMode,
                schema);
    }

    public static Optional<DataEvolutionGlobalIndexScanner> create(
            FileStoreTable table,
            @Nullable Snapshot pinnedSnapshot,
            @Nullable PartitionPredicate partitionFilter,
            Collection<IndexFileMeta> indexFiles) {
        DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
        return create(
                table,
                pinnedSnapshot,
                partitionFilter,
                indexFiles.stream().filter(schema::isCompatible).collect(Collectors.toList()),
                table.coreOptions().scalarIndexSearchMode(),
                schema);
    }

    private static Optional<DataEvolutionGlobalIndexScanner> create(
            FileStoreTable table,
            @Nullable Snapshot pinnedSnapshot,
            @Nullable PartitionPredicate partitionFilter,
            Collection<IndexFileMeta> indexFiles,
            GlobalIndexSearchMode searchMode,
            DataEvolutionIndexSchema schema) {
        if (indexFiles.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(
                new DataEvolutionGlobalIndexScanner(
                        table,
                        pinnedSnapshot != null ? pinnedSnapshot : tryTravelOrLatest(table),
                        partitionFilter,
                        searchMode,
                        indexFiles,
                        indexFiles,
                        schema));
    }

    public static Optional<DataEvolutionGlobalIndexScanner> create(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter) {
        return createForPredicate(table, tryTravelOrLatest(table), partitionFilter, filter);
    }

    static Optional<DataEvolutionGlobalIndexScanner> createForPredicate(
            FileStoreTable table,
            @Nullable Snapshot snapshot,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter) {
        if (snapshot == null) {
            return Optional.empty();
        }
        DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
        List<IndexFileMeta> indexFiles =
                table.store().newIndexFileHandler()
                        .scan(snapshot, indexFileFilter(table, partitionFilter, filter, schema))
                        .stream()
                        .map(IndexManifestEntry::indexFile)
                        .collect(Collectors.toList());
        if (indexFiles.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(
                new DataEvolutionGlobalIndexScanner(
                        table,
                        snapshot,
                        partitionFilter,
                        table.coreOptions().scalarScanSearchMode(),
                        indexFiles,
                        indexFiles,
                        schema));
    }

    /**
     * Creates a scanner for a single-column TopN backed by a primary BTree index.
     *
     * <p>Indexes carrying the ordered field only as an extra field are not ordered by that field
     * and cannot serve this scan.
     */
    public static Optional<DataEvolutionGlobalIndexScanner> createForTopN(
            FileStoreTable table, @Nullable PartitionPredicate partitionFilter, TopN topN) {
        if (!isSupportedTopN(topN)) {
            return Optional.empty();
        }
        return createForTopN(table, tryTravelOrLatest(table), partitionFilter, topN);
    }

    static Optional<DataEvolutionGlobalIndexScanner> createForTopN(
            FileStoreTable table,
            @Nullable Snapshot snapshot,
            @Nullable PartitionPredicate partitionFilter,
            TopN topN) {
        if (snapshot == null || !isSupportedTopN(topN)) {
            return Optional.empty();
        }

        DataField indexField = table.rowType().getField(topN.orders().get(0).field().name());
        int fieldId = indexField.id();
        DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
        List<IndexFileMeta> indexFiles =
                table.store().newIndexFileHandler()
                        .scan(snapshot, topNIndexFileFilter(partitionFilter, fieldId)).stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(schema::isCompatible)
                        .collect(Collectors.toList());
        if (indexFiles.isEmpty()) {
            return Optional.empty();
        }
        List<IndexFileMeta> selectedIndexFiles =
                BTreeTopNIndexFileSelector.select(indexFiles, indexField, topN);
        return Optional.of(
                new DataEvolutionGlobalIndexScanner(
                        table,
                        snapshot,
                        partitionFilter,
                        table.coreOptions().scalarScanSearchMode(),
                        indexFiles,
                        selectedIndexFiles,
                        schema));
    }

    private static boolean isSupportedTopN(TopN topN) {
        return topN != null
                && topN.limit() >= 0
                && topN.limit() <= MAX_TOP_N_LIMIT
                && topN.orders().size() == 1;
    }

    private static Filter<IndexManifestEntry> topNIndexFileFilter(
            @Nullable PartitionPredicate partitionFilter, int fieldId) {
        return entry -> {
            if (partitionFilter != null && !partitionFilter.test(entry.partition())) {
                return false;
            }
            IndexFileMeta indexFile = entry.indexFile();
            GlobalIndexMeta globalIndex = indexFile.globalIndexMeta();
            return globalIndex != null
                    && globalIndex.indexFieldId() == fieldId
                    && (globalIndex.extraFieldIds() == null
                            || globalIndex.extraFieldIds().length == 0)
                    && BTreeGlobalIndexerFactory.IDENTIFIER.equals(indexFile.indexType());
        };
    }

    static Filter<IndexManifestEntry> indexFileFilter(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter) {
        return indexFileFilter(table, partitionFilter, filter, new DataEvolutionIndexSchema(table));
    }

    private static Filter<IndexManifestEntry> indexFileFilter(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            DataEvolutionIndexSchema schema) {
        if (filter == null) {
            return entry -> false;
        }
        Set<Integer> filterFieldIds = collectFieldIds(table.rowType(), filter);
        Filter<IndexManifestEntry> indexFileFilter =
                entry -> {
                    if (partitionFilter != null && !partitionFilter.test(entry.partition())) {
                        return false;
                    }
                    GlobalIndexMeta globalIndex = entry.indexFile().globalIndexMeta();
                    return globalIndex != null
                            && filterFieldIds.contains(globalIndex.indexFieldId())
                            && schema.isCompatible(entry.indexFile());
                };
        return indexFileFilter;
    }

    static boolean isScalarFilterIndex(IndexFileMeta file, DataEvolutionIndexSchema schema) {
        return !isMultiFieldIndex(file) && schema.supportsColumnFilter(file);
    }

    private static boolean isMultiFieldIndex(IndexFileMeta file) {
        GlobalIndexMeta meta = file.globalIndexMeta();
        return meta != null && meta.extraFieldIds() != null && meta.extraFieldIds().length > 0;
    }

    /** Dropped indexed columns leave manifest entries that cannot serve the current schema. */
    static boolean isIndexInSchema(RowType rowType, IndexFileMeta file) {
        return file.globalIndexMeta().getIndexedFieldIds().stream()
                .allMatch(rowType::containsField);
    }

    public static List<Predicate> normalizedChildren(CompoundPredicate predicate) {
        return GlobalIndexEvaluator.normalizedChildren(predicate);
    }

    public static boolean isUnsupportedEsStringRange(DataField field, Predicate predicate) {
        return GlobalIndexQuery.isUnsupportedEsStringRange(field, predicate);
    }

    /** Checks per-predicate coverage on selectively indexed fields without opening files. */
    public static boolean hasPartialTextCoverage(
            FileStoreTable table,
            @Nullable Predicate filter,
            List<IndexFileMeta> scalarFiles,
            List<Range> dataRanges,
            DataEvolutionGlobalIndexCoverage coverage,
            DataEvolutionIndexSchema schema) {
        return GlobalIndexQuery.hasPartialTextCoverage(
                table, filter, scalarFiles, dataRanges, coverage, schema);
    }

    /** Returns the ranges missing coverage for any predicate on a selectively indexed field. */
    public static List<Range> unindexedTextRanges(
            FileStoreTable table,
            @Nullable Predicate filter,
            Collection<IndexFileMeta> scalarFiles,
            @Nullable List<Range> dataRanges,
            DataEvolutionGlobalIndexCoverage coverage,
            DataEvolutionIndexSchema schema) {
        return GlobalIndexQuery.unindexedTextRanges(
                table, filter, scalarFiles, dataRanges, coverage, schema);
    }

    public Optional<GlobalIndexResult> scan(Predicate predicate) {
        return scanWithCoverage(predicate).map(GlobalIndexEvaluator.Evaluation::result);
    }

    public Optional<GlobalIndexEvaluator.Evaluation> scanWithCoverage(Predicate predicate) {
        return scanWithCoverage(predicate, null);
    }

    public Optional<GlobalIndexEvaluator.Evaluation> scanWithCoverage(
            Predicate predicate, @Nullable RoaringNavigableMap64 eligibleRows) {
        return evaluateWithCoverage(predicate, eligibleRows, planQuery(predicate));
    }

    private Optional<GlobalIndexEvaluator.Evaluation> evaluateWithCoverage(
            Predicate predicate,
            @Nullable RoaringNavigableMap64 eligibleRows,
            @Nullable GlobalIndexQuery query) {
        boolean textQuery = requiresTextQuery(predicate);
        if (textQuery && query == null) {
            return Optional.empty();
        }
        // Preserve column-reader optimizations for uniform full-text indexes and residual
        // predicates on array children.
        if (query != null
                && (textQuery || query.hasArrayFieldQuery() || query.hasCompositeQuery())) {
            return evaluateQuery(query, eligibleRows);
        }
        if (eligibleRows == null) {
            return globalIndexEvaluator.evaluateWithContributingFields(predicate);
        }
        try (GlobalIndexEvaluator evaluator = createEvaluator(eligibleRows)) {
            return evaluator.evaluateWithContributingFields(predicate, eligibleRows);
        }
    }

    @Nullable
    private GlobalIndexQuery planQuery(@Nullable Predicate predicate) {
        if (predicate == null) {
            return null;
        }
        if (requiresTextQuery(predicate)) {
            return GlobalIndexQuery.create(
                    rowType, predicate, indexFiles, indexPathFactory, options);
        }
        boolean arrayField = hasArrayFieldPredicate(predicate);
        for (IndexFileMeta file : indexFiles) {
            if (isMultiFieldIndex(file)
                    || (arrayField
                            && isArrayFieldIndex(
                                    file.indexType(),
                                    rowType.getField(file.globalIndexMeta().indexFieldId())
                                            .type()))) {
                return GlobalIndexQuery.create(
                        rowType, predicate, indexFiles, indexPathFactory, options);
            }
        }
        return null;
    }

    private Optional<GlobalIndexEvaluator.Evaluation> evaluateQuery(
            GlobalIndexQuery query, @Nullable RoaringNavigableMap64 eligibleRows) {
        try {
            return query.evaluateWithCoverage(
                    fileIO, options, null, eligibleRows, table.globalIndexCache());
        } catch (IOException e) {
            throw new RuntimeException("Failed to evaluate global index query", e);
        }
    }

    private boolean requiresTextQuery(@Nullable Predicate predicate) {
        if (predicate == null || uniformFullTextIndex()) {
            return false;
        }
        if (TextMatch.isPresentIn(predicate)) {
            return true;
        }
        for (int id : collectFieldIds(rowType, predicate)) {
            for (IndexMetaFileGroup group :
                    indexGroupsByField.getOrDefault(id, Collections.emptyList())) {
                if (group.fieldIds.size() != 1) {
                    continue;
                }
                Set<String> types = group.metas.keySet();
                if (types.contains(TextMatch.INDEX_TYPE)) {
                    return true;
                }
                // The column reader unions index types and cannot report coverage by predicate.
                boolean mixedFm =
                        types.size() > 1 && types.contains(FMGlobalIndexerFactory.IDENTIFIER);
                boolean mixedEs =
                        types.contains("es-index")
                                && (types.contains(BTreeGlobalIndexerFactory.IDENTIFIER)
                                        || types.contains(BitmapGlobalIndexerFactory.IDENTIFIER));
                if ((mixedFm || mixedEs)
                        && needsIndexSelection(
                                group.indexField(rowType), predicate, mixedFm, mixedEs)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean needsIndexSelection(
            DataField field, Predicate predicate, boolean mixedFm, boolean mixedEs) {
        if (predicate instanceof CompoundPredicate) {
            return ((CompoundPredicate) predicate)
                    .children().stream()
                            .anyMatch(child -> needsIndexSelection(field, child, mixedFm, mixedEs));
        }
        return predicate instanceof LeafPredicate
                && ((mixedFm && !GlobalIndexQuery.supportsFmPredicate(predicate))
                        || (mixedEs && isUnsupportedEsStringRange(field, predicate)))
                && ((LeafPredicate) predicate)
                        .fieldRefOptional()
                        .map(ref -> field.name().equals(ref.name()))
                        .orElse(false);
    }

    private boolean uniformFullTextIndex() {
        if (indexFiles.isEmpty()) {
            return false;
        }
        // A union lookup is safe when all readers use the same build options.
        byte[] first = indexFiles.get(0).globalIndexMeta().indexMeta();
        return indexFiles.stream()
                .allMatch(
                        file ->
                                TextMatch.INDEX_TYPE.equals(file.indexType())
                                        && Arrays.equals(
                                                first, file.globalIndexMeta().indexMeta()));
    }

    public Optional<GlobalIndexResult> scan(TopN topN) {
        if (!isSupportedTopN(topN)) {
            return Optional.empty();
        }
        if (topN.limit() == 0) {
            return Optional.of(GlobalIndexResult.createEmpty());
        }
        String fieldName = topN.orders().get(0).field().name();
        if (!rowType.containsField(fieldName)) {
            return Optional.empty();
        }
        return globalIndexEvaluator.evaluateTopN(topN);
    }

    static boolean hasArrayFieldPredicate(Predicate predicate) {
        if (predicate instanceof LeafPredicate) {
            return ((LeafPredicate) predicate).transform() instanceof ArrayFieldTransform;
        }
        return predicate instanceof CompoundPredicate
                && ((CompoundPredicate) predicate)
                        .children().stream()
                                .anyMatch(DataEvolutionGlobalIndexScanner::hasArrayFieldPredicate);
    }

    public GlobalIndexResult unindexedRows(Predicate predicate) {
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        GlobalIndexQuery query = planQuery(predicate);
        if (hasArrayFieldPredicate(predicate)
                || TextMatch.isPresentIn(predicate)
                || requiresTextQuery(predicate)
                || (query != null && query.hasCompositeQuery() && query.hasScalarQuery())) {
            // Scalar shards can decline a predicate at runtime, so the legacy API must use
            // evaluated coverage as well. Internal callers retain the evaluation directly.
            Optional<GlobalIndexEvaluator.Evaluation> evaluation =
                    evaluateWithCoverage(predicate, null, query);
            return evaluation.isPresent()
                    ? unindexedRowsForEvaluation(evaluation.get())
                    : GlobalIndexResult.fromRanges(
                            coverage.unindexedRangesFromCoverage(Collections.emptyList(), null));
        }
        List<Range> unindexed =
                query != null && query.hasCompositeQuery()
                        ? coverage.unindexedRangesFromCoverage(query.coveredRanges(), null)
                        : coverage.unindexedRanges(rowType, predicate);
        for (Range range : unindexed) {
            rows.addRange(range);
        }
        return GlobalIndexResult.create(rows);
    }

    public GlobalIndexResult unindexedRowsForEvaluation(
            GlobalIndexEvaluator.Evaluation evaluation) {
        if (evaluation.coveredRanges() == null) {
            return unindexedRowsForContributingFields(evaluation.contributingFieldIds());
        }
        return GlobalIndexResult.fromRanges(
                coverage.unindexedRangesFromCoverage(evaluation.coveredRanges(), null));
    }

    public GlobalIndexResult unindexedRowsForContributingFields(
            Collection<Integer> contributingFieldIds) {
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        for (Range range : coverage.unindexedRanges(contributingFieldIds, null)) {
            rows.addRange(range);
        }
        return GlobalIndexResult.create(rows);
    }

    public GlobalIndexResult unindexedRows(TopN topN) {
        String fieldName = topN.orders().get(0).field().name();
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        for (Range range : coverage.unindexedRanges(rowType.getField(fieldName).id())) {
            rows.addRange(range);
        }
        return GlobalIndexResult.create(rows);
    }

    private Collection<GlobalIndexReader> createReaders(
            GlobalIndexFileReader indexFileReadWrite,
            IndexMetaFileGroup group,
            RowType rowType,
            @Nullable RoaringNavigableMap64 eligibleRows) {
        List<DataField> indexFields =
                group.fieldIds.stream().map(rowType::getField).collect(Collectors.toList());
        if (indexFields.size() > 1) {
            return Collections.emptyList();
        }

        Set<GlobalIndexReader> readers = new HashSet<>();
        try {
            addReaders(indexFileReadWrite, group, rowType, indexFields, eligibleRows, readers);
        } catch (Throwable t) {
            IOUtils.closeAllQuietly(readers);
            throw t;
        }
        return readers;
    }

    private void addReaders(
            GlobalIndexFileReader indexFileReadWrite,
            IndexMetaFileGroup group,
            RowType rowType,
            List<DataField> indexFields,
            @Nullable RoaringNavigableMap64 eligibleRows,
            Set<GlobalIndexReader> readers) {
        for (Map.Entry<String, Map<Range, List<IndexFileMeta>>> entry : group.metas.entrySet()) {
            String indexType = entry.getKey();
            if (isArrayFieldIndex(indexType, indexFields.get(0).type())) {
                continue;
            }
            List<Map.Entry<Range, List<IndexFileMeta>>> metas =
                    entry.getValue().entrySet().stream()
                            .filter(
                                    meta ->
                                            eligibleRows == null
                                                    || eligibleRows.contains(meta.getKey().to)
                                                    || eligibleRows.intersects(
                                                            meta.getKey().from, meta.getKey().to))
                            .collect(Collectors.toList());
            if (metas.isEmpty()) {
                continue;
            }
            GlobalIndexer globalIndexer =
                    GlobalIndexer.createForRead(indexType, indexFields, options);

            List<CompletableFuture<GlobalIndexReader>> futures = new ArrayList<>(metas.size());
            for (Map.Entry<Range, List<IndexFileMeta>> rangeMetas : metas) {
                Range range = rangeMetas.getKey();
                List<IndexFileMeta> indexFileMetas = rangeMetas.getValue();
                List<GlobalIndexIOMeta> globalMetas =
                        indexFileMetas.stream()
                                .map(meta -> CentroidIndexMeta.file(meta, indexPathFactory))
                                .collect(Collectors.toList());
                futures.add(
                        CompletableFuture.supplyAsync(
                                () ->
                                        new OffsetGlobalIndexReader(
                                                globalIndexer.createReader(
                                                        indexFileReadWrite,
                                                        globalMetas,
                                                        range.count(),
                                                        null,
                                                        executor,
                                                        table.globalIndexCache()),
                                                range.from,
                                                range.to),
                                executor));
            }

            try {
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            } catch (Throwable t) {
                // allOf completes only after every range finished, so siblings are all built
                for (CompletableFuture<GlobalIndexReader> future : futures) {
                    if (!future.isCompletedExceptionally()) {
                        IOUtils.closeQuietly(future.join());
                    }
                }
                throw t;
            }
            List<GlobalIndexReader> unionReader = new ArrayList<>(futures.size() + 1);
            for (CompletableFuture<GlobalIndexReader> future : futures) {
                unionReader.add(future.join());
            }
            readers.add(
                    new UnionGlobalIndexReader(
                            unionReader,
                            duration ->
                                    LOG.info(
                                            "Global index lookup table='{}', type='{}', fields='{}', lookup={} ms.",
                                            table.name(),
                                            indexType,
                                            group.fieldIds.stream()
                                                    .map(rowType::getField)
                                                    .map(DataField::name)
                                                    .collect(Collectors.toList()),
                                            duration / 1_000_000)));
        }
    }

    static GlobalIndexIOMeta toGlobalMeta(IndexFileMeta meta, IndexPathFactory indexPathFactory) {
        return new GlobalIndexIOMeta(
                indexPathFactory.toPath(meta),
                meta.fileSize(),
                meta.rowCount(),
                checkNotNull(meta.globalIndexMeta()).indexMeta());
    }

    @Override
    public void close() throws IOException {
        globalIndexEvaluator.close();
    }
}
