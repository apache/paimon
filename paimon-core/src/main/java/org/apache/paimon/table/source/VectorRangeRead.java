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
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorSearchMetric;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.tag.BatchReadTagCreator;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * Plans snapshot-scoped range searches and opens one search and row reader per task. Engines can
 * distribute the tasks before any index results have been produced.
 *
 * <p>Scalar predicates use a compatible centroid bitmap when available. Other predicates are
 * evaluated from table data at the task's snapshot.
 */
public final class VectorRangeRead implements Serializable {

    private static final long serialVersionUID = 1L;

    // Bound the row span of each exact scan to permit parallel reads of unindexed data.
    private static final long RAW_TASK_ROWS = 1L << 18;

    private final FileStoreTable table;
    private final DataField vectorColumn;
    @Nullable private final float[] vector;
    private final VectorDistanceRange distanceRange;
    private final Map<String, String> options;
    @Nullable private final PartitionPredicate partitionFilter;
    @Nullable private final Predicate filter;
    @Nullable private final Snapshot snapshot;
    @Nullable private transient IndexVectorSearchSplit cachedMetricIndex;
    @Nullable private transient String cachedMetric;
    private transient long cachedMetricSnapshotId;

    VectorRangeRead(
            FileStoreTable table,
            DataField vectorColumn,
            @Nullable float[] vector,
            VectorDistanceRange distanceRange,
            Map<String, String> options,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            @Nullable Snapshot snapshot) {
        this.table = table;
        this.vectorColumn = vectorColumn;
        this.vector = vector == null ? null : vector.clone();
        this.distanceRange = distanceRange;
        this.options = new HashMap<>(options);
        Map<String, String> effective = new HashMap<>(table.options());
        effective.putAll(options);
        Options configured = Options.fromMap(effective);
        if (!configured.contains(CoreOptions.VECTOR_INDEX_SEARCH_MODE)
                && !configured.contains(CoreOptions.GLOBAL_INDEX_SEARCH_MODE)) {
            this.options.put(
                    CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(),
                    CoreOptions.GlobalIndexSearchMode.DETAIL.toString());
        }
        this.partitionFilter = partitionFilter;
        this.filter = filter;
        this.snapshot = snapshot;
    }

    /** Plans independent tasks from table metadata. Index files are opened during execution. */
    public List<Task> plan() {
        DataEvolutionVectorScan.ScanPlan plan =
                new DataEvolutionVectorScan(
                                table, partitionFilter, null, vectorColumn, options, snapshot)
                        .scanWithIndexFiles();
        if (plan.splits().isEmpty()) {
            return Collections.emptyList();
        }
        List<IndexVectorSearchSplit> metricIndexes = metricIndexes(plan);
        IndexVectorSearchSplit metricReference =
                metricIndexes.isEmpty() ? null : metricIndexes.get(0);
        Map<List<IndexFileMeta>, IndexVectorSearchSplit> unassigned = new LinkedHashMap<>();
        for (IndexVectorSearchSplit index : metricIndexes) {
            unassigned.put(index.vectorIndexFiles(), index);
        }
        List<Source> sources = new ArrayList<>();
        for (VectorSearchSplit split : plan.splits()) {
            if (split instanceof IndexVectorSearchSplit) {
                IndexVectorSearchSplit indexed = (IndexVectorSearchSplit) split;
                sources.add(
                        new Source(
                                new Range(indexed.rowRangeStart(), indexed.rowRangeEnd()),
                                indexed,
                                indexed.vectorIndexFiles().get(0).indexType()));
            } else {
                RawVectorSearchSplit raw = (RawVectorSearchSplit) split;
                for (Range range : raw.rowRanges()) {
                    sources.add(new Source(range, null, raw.indexType()));
                }
            }
        }
        sources.sort(Comparator.comparingLong(source -> source.range.from));
        List<Task> tasks = new ArrayList<>();
        for (int i = 0; i < sources.size(); ) {
            int firstSource = i;
            Source first = sources.get(i++);
            long end = first.range.to;
            boolean overlaps = false;
            while (i < sources.size() && sources.get(i).range.from <= end) {
                overlaps = true;
                end = Math.max(end, sources.get(i++).range.to);
            }
            if (!overlaps && first.indexed != null) {
                unassigned.remove(first.indexed.vectorIndexFiles());
                tasks.add(new Task(plan.snapshot(), first.indexed, metricReference));
                continue;
            }
            // Assign validation of each replaced index to the first raw task for this interval.
            List<IndexVectorSearchSplit> replacedIndexes = new ArrayList<>();
            for (int j = firstSource; j < i; j++) {
                IndexVectorSearchSplit index = sources.get(j).indexed;
                if (index != null) {
                    unassigned.remove(index.vectorIndexFiles());
                    replacedIndexes.add(index);
                }
            }
            // Overlapping indexes can both emit a row ID. Score their union once from the data.
            for (long from = first.range.from; ; ) {
                long to = from + Math.min(RAW_TASK_ROWS - 1, end - from);
                Task task =
                        new Task(
                                plan.snapshot(),
                                new RawVectorSearchSplit(
                                        Collections.singletonList(new Range(from, to)),
                                        Collections.emptyList(),
                                        first.indexType),
                                metricReference);
                if (from == first.range.from) {
                    task.metricChecks.addAll(replacedIndexes);
                }
                tasks.add(task);
                if (to == end) {
                    break;
                }
                from = to + 1;
            }
        }
        if (!tasks.isEmpty()) {
            // Empty routers and indexes outside a raw-only partition still supply a metric.
            tasks.get(0).metricChecks.addAll(unassigned.values());
        }
        return tasks;
    }

    private List<IndexVectorSearchSplit> metricIndexes(DataEvolutionVectorScan.ScanPlan plan) {
        List<List<IndexFileMeta>> indexes = plan.vectorIndexFileGroups();
        Snapshot planSnapshot = plan.snapshot();
        // Partition pruning can leave only unindexed rows in the query, but the
        // vector field's index metric still applies to their scores.
        if (indexes.isEmpty() && planSnapshot != null && partitionFilter != null) {
            Map<Pair<Range, String>, List<IndexFileMeta>> groups = new HashMap<>();
            for (IndexManifestEntry entry :
                    table.store()
                            .newIndexFileHandler()
                            .scan(
                                    planSnapshot,
                                    candidate -> {
                                        GlobalIndexMeta meta =
                                                candidate.indexFile().globalIndexMeta();
                                        return meta != null
                                                && meta.indexFieldId() == vectorColumn.id();
                                    })) {
                IndexFileMeta file = entry.indexFile();
                groups.computeIfAbsent(
                                Pair.of(file.globalIndexMeta().rowRange(), file.indexType()),
                                key -> new ArrayList<>())
                        .add(file);
            }
            indexes = new ArrayList<>(groups.values());
        }
        List<IndexVectorSearchSplit> result = new ArrayList<>(indexes.size());
        for (List<IndexFileMeta> files : indexes) {
            GlobalIndexMeta meta = files.get(0).globalIndexMeta();
            result.add(
                    new IndexVectorSearchSplit(
                            meta.rowRangeStart(),
                            meta.rowRangeEnd(),
                            files,
                            Collections.emptyList()));
        }
        result.sort(
                Comparator.comparingLong(IndexVectorSearchSplit::rowRangeStart)
                        .thenComparing(index -> index.vectorIndexFiles().get(0).fileName()));
        return result;
    }

    private synchronized String referenceMetric(
            long snapshotId, IndexVectorSearchSplit index, Supplier<String> resolve) {
        if (snapshotId != cachedMetricSnapshotId || !index.equals(cachedMetricIndex)) {
            cachedMetric = resolve.get();
            cachedMetricIndex = index;
            cachedMetricSnapshotId = snapshotId;
        }
        return cachedMetric;
    }

    /**
     * Opens a reader for one task. Batches expose the corresponding vector search score through
     * {@link ScoreRecordIterator}. Result order is unspecified.
     */
    public RecordReader<InternalRow> createReader(Task task, RowType readType) throws IOException {
        float[] query = checkNotNull(vector, "Use searchBatch for a query batch.");
        return new RangeChunkReader<HitChunk>(
                consumer ->
                        searchBatch(
                                task,
                                new float[][] {query},
                                (ordinal, ids, scores) ->
                                        consumer.accept(new HitChunk(ids, scores))),
                chunk -> createBatchReader(task, chunk.ids, chunk.scores, readType));
    }

    private static final class HitChunk {
        private final long[] ids;
        private final float[] scores;

        private HitChunk(long[] ids, float[] scores) {
            this.ids = ids;
            this.scores = scores;
        }
    }

    /**
     * Searches one task for the query batch. The query index identifies the input vector, and each
     * callback contains at most one chunk of that query's scored row IDs.
     */
    public void searchBatch(Task task, float[][] queries, BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        checkArgument(queries.length > 0, "Vector query batch must not be empty.");
        for (float[] query : queries) {
            validateQuery(query);
            checkArgument(query.length == queries[0].length, "Query vector dimensions must match.");
        }
        new EvolutionRead(task).searchBatch(task, queries, consumer);
    }

    /** Protects all tasks in one batch plan. The caller owns cleanup of the returned tag. */
    @Nullable
    public String createReadProtectionTag(List<Task> tasks) {
        Duration retained = table.coreOptions().scanPlanAutoTagTimeRetained();
        if (retained == null || tasks.isEmpty() || tasks.get(0).snapshot == null) {
            return null;
        }
        String tag =
                new BatchReadTagCreator(table.tagManager(), table.snapshotManager(), retained)
                        .createReadTag(tasks.get(0).snapshot);
        if (tag != null) {
            tasks.forEach(task -> task.protectedByCaller = true);
        }
        return tag;
    }

    /** Reads the live rows selected by one batch range result chunk at the task's snapshot. */
    public RecordReader<InternalRow> createBatchReader(
            Task task, long[] ids, float[] scores, RowType readType) throws IOException {
        checkArgument(ids.length == scores.length, "Vector range IDs and scores must align.");
        ScoredGlobalIndexResult result = result(ids, scores);
        return table.newReadBuilder()
                .withReadType(readType)
                .newRead()
                .createReader(task.selectRows(table, partitionFilter, result));
    }

    void validateQuery(float[] query) {
        checkArgument(query != null && query.length > 0, "Query vector must not be empty.");
        for (float value : query) {
            checkArgument(Float.isFinite(value), "Query vector values must be finite.");
        }
        if (vectorColumn.type() instanceof VectorType) {
            checkArgument(
                    query.length == ((VectorType) vectorColumn.type()).getLength(),
                    "Query vector dimension does not match %s.",
                    vectorColumn.name());
        }
    }

    private static ScoredGlobalIndexResult result(long[] ids, float[] scores) {
        RoaringNavigableMap64 bitmap = new RoaringNavigableMap64();
        Map<Long, Float> scoresById = new HashMap<>();
        for (int i = 0; i < ids.length; i++) {
            bitmap.add(ids[i]);
            scoresById.put(ids[i], scores[i]);
        }
        return ScoredGlobalIndexResult.create(bitmap, scoresById::get);
    }

    /** A work item with its original snapshot and metadata, ready for executor serialization. */
    public static final class Task implements Serializable {

        private static final long serialVersionUID = 1L;

        @Nullable private final Snapshot snapshot;
        private final VectorSearchSplit split;
        @Nullable private final IndexVectorSearchSplit metricReference;
        private final List<IndexVectorSearchSplit> metricChecks = new ArrayList<>();
        @Nullable private transient String metric;
        private boolean protectedByCaller;
        @Nullable private transient List<FileGroup> fileGroups;
        @Nullable private transient IndexCandidates indexCandidates;

        private Task(
                @Nullable Snapshot snapshot,
                VectorSearchSplit split,
                @Nullable IndexVectorSearchSplit metricReference) {
            this.snapshot = snapshot;
            this.split = split;
            this.metricReference = metricReference;
        }

        private synchronized String metric(Supplier<String> resolve) {
            if (metric == null) {
                metric = resolve.get();
            }
            return metric;
        }

        private synchronized List<FileGroup> fileGroups(
                FileStoreTable table, @Nullable PartitionPredicate partitionFilter) {
            if (fileGroups == null) {
                DataEvolutionBatchScan scan = (DataEvolutionBatchScan) readTable(table).newScan();
                if (partitionFilter != null) {
                    scan.withPartitionFilter(partitionFilter);
                }
                List<Range> rowRanges;
                if (split instanceof IndexVectorSearchSplit) {
                    IndexVectorSearchSplit index = (IndexVectorSearchSplit) split;
                    rowRanges =
                            Collections.singletonList(
                                    new Range(index.rowRangeStart(), index.rowRangeEnd()));
                } else {
                    rowRanges = ((RawVectorSearchSplit) split).rowRanges();
                }
                List<FileGroup> planned = new ArrayList<>();
                for (Split fileSplit :
                        scan.withSnapshot(snapshot).planFileGroups(rowRanges).splits()) {
                    planned.add(new FileGroup(fileSplit));
                }
                fileGroups = planned;
            }
            return fileGroups;
        }

        private synchronized IndexCandidates indexCandidates(Supplier<IndexCandidates> prepare) {
            if (indexCandidates == null) {
                indexCandidates = prepare.get();
            }
            return indexCandidates;
        }

        private List<Split> selectRows(
                FileStoreTable table,
                @Nullable PartitionPredicate partitionFilter,
                ScoredGlobalIndexResult result) {
            if (result.results().isEmpty()) {
                return Collections.emptyList();
            }
            RowRangeIndex selection = RowRangeIndex.fromBitmap(result.results());
            List<Split> matched = new ArrayList<>();
            for (FileGroup group : fileGroups(table, partitionFilter)) {
                if (group.ranges.stream()
                        .anyMatch(range -> selection.intersects(range.from, range.to))) {
                    matched.add(group.split);
                }
            }
            return DataEvolutionBatchScan.wrapToIndexSplits(
                            matched, selection, result.scoreGetter())
                    .splits();
        }

        private FileStoreTable readTable(FileStoreTable table) {
            return protectedByCaller
                    ? table.copyWithoutTimeTravel(
                            Collections.singletonMap(
                                    CoreOptions.SCAN_PLAN_AUTO_TAG_FOR_READ_TIME_RETAINED.key(),
                                    null))
                    : table;
        }
    }

    private static final class FileGroup {
        private final Split split;
        private final List<Range> ranges;

        private FileGroup(Split split) {
            this.split = split;
            this.ranges =
                    GlobalIndexBuilderUtils.calcRowRanges(
                            Collections.singletonList((DataSplit) Splits.underlying(split)));
        }
    }

    private static final class IndexCandidates {
        @Nullable private final RoaringNavigableMap64 rows;
        @Nullable private final IOFunction<Integer, RoaringNavigableMap64> shardFilter;

        private IndexCandidates(
                @Nullable RoaringNavigableMap64 rows,
                @Nullable IOFunction<Integer, RoaringNavigableMap64> shardFilter) {
            this.rows = rows;
            this.shardFilter = shardFilter;
        }
    }

    private static final class Source {

        private final Range range;
        @Nullable private final IndexVectorSearchSplit indexed;
        @Nullable private final String indexType;

        private Source(
                Range range, @Nullable IndexVectorSearchSplit indexed, @Nullable String indexType) {
            this.range = range;
            this.indexed = indexed;
            this.indexType = indexType;
        }
    }

    private final class EvolutionRead extends AbstractDataEvolutionVectorRead {

        private static final long serialVersionUID = 1L;

        private EvolutionRead(Task task) {
            super(
                    task.readTable(VectorRangeRead.this.table),
                    VectorRangeRead.this.partitionFilter,
                    VectorRangeRead.this.filter,
                    0,
                    VectorRangeRead.this.vectorColumn,
                    VectorRangeRead.this.options);
            this.planSnapshot = task.snapshot;
        }

        private String resolveMetric(Task task) {
            IndexVectorSearchSplit reference = task.metricReference;
            if (reference == null) {
                return rawSearchMetric(
                        rawSearchIndexer(
                                Collections.singletonList((RawVectorSearchSplit) task.split),
                                null));
            }
            String metric =
                    referenceMetric(
                            checkNotNull(planSnapshot).id(),
                            reference,
                            () ->
                                    rawSearchMetric(
                                            createMetricIndexer(reference.vectorIndexFiles())));
            if (task.split instanceof IndexVectorSearchSplit) {
                checkMetric((IndexVectorSearchSplit) task.split, reference, metric);
            }
            for (IndexVectorSearchSplit index : task.metricChecks) {
                checkMetric(index, reference, metric);
            }
            return metric;
        }

        private void checkMetric(
                IndexVectorSearchSplit index, IndexVectorSearchSplit reference, String metric) {
            if (reference.vectorIndexFiles().equals(index.vectorIndexFiles())) {
                return;
            }
            String stored = rawSearchMetric(createMetricIndexer(index.vectorIndexFiles()));
            checkArgument(
                    metric.equals(stored),
                    "Vector range search found conflicting index metrics %s and %s.",
                    metric,
                    stored);
        }

        private void searchBatch(
                Task task, float[][] queries, BatchVectorRangeSearch.Consumer consumer)
                throws IOException {
            VectorSearchSplit split = task.split;
            String metric = task.metric(() -> resolveMetric(task));
            if (split instanceof IndexVectorSearchSplit) {
                IndexVectorSearchSplit index = (IndexVectorSearchSplit) split;
                Range range = new Range(index.rowRangeStart(), index.rowRangeEnd());
                List<Range> ranges = Collections.singletonList(range);
                GlobalIndexer indexer = createGlobalIndexer(Collections.singletonList(index));
                IndexCandidates candidates =
                        task.indexCandidates(() -> prepareIndexCandidates(task, index, range));
                try (GlobalIndexReader reader =
                        openReader(index, range, indexer, candidates.shardFilter)) {
                    if (reader.visitBatchVectorRangeSearch(
                            new BatchVectorRangeSearch(
                                    queries, distanceRange, options, candidates.rows),
                            consumer)) {
                        return;
                    }
                }
                scanBatch(ranges, metric, queries, consumer);
            } else {
                RawVectorSearchSplit raw = (RawVectorSearchSplit) split;
                scanBatch(raw.rowRanges(), metric, queries, consumer);
            }
        }

        private IndexCandidates prepareIndexCandidates(
                Task task, IndexVectorSearchSplit index, Range range) {
            RoaringNavigableMap64 live = liveRows(range, Collections.singletonList(range));
            IOFunction<Integer, RoaringNavigableMap64> shardFilter =
                    CentroidBitmapFilter.create(
                            table, filter, index.vectorIndexFiles(), new HashMap<>());
            if (shardFilter != null || filter == null) {
                return new IndexCandidates(live, shardFilter);
            }

            // The predicate and live rows are invariant across queries and chunks in this task.
            RoaringNavigableMap64 candidates = live;
            if (candidates == null) {
                candidates = new RoaringNavigableMap64();
                candidates.addRange(range);
            }
            List<Split> fileSplits =
                    task.fileGroups(VectorRangeRead.this.table, partitionFilter).stream()
                            .map(group -> group.split)
                            .collect(Collectors.toList());
            RoaringNavigableMap64 matches =
                    new FilteredRowIdReader(table, planSnapshot, partitionFilter, filter)
                            .matchingRowIds(candidates, fileSplits);
            return new IndexCandidates(matches, null);
        }

        private void scanBatch(
                List<Range> ranges,
                String metric,
                float[][] queries,
                BatchVectorRangeSearch.Consumer consumer)
                throws IOException {
            long[] ids = new long[BatchVectorRangeSearch.CHUNK_SIZE];
            List<float[]> vectors = new ArrayList<>(ids.length);
            try {
                readRawVectorRows(
                        ranges,
                        null,
                        true,
                        planSnapshot,
                        (id, row, index) -> {
                            float[] stored = getVector(row, index);
                            checkVectorDimension(queries[0], stored);
                            ids[vectors.size()] = id;
                            vectors.add(stored);
                            if (vectors.size() == ids.length) {
                                try {
                                    scoreBatch(ids, vectors, queries, metric, consumer);
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                                vectors.clear();
                            }
                        });
            } catch (UncheckedIOException e) {
                throw e.getCause();
            }
            if (!vectors.isEmpty()) {
                scoreBatch(ids, vectors, queries, metric, consumer);
            }
        }

        private void scoreBatch(
                long[] ids,
                List<float[]> vectors,
                float[][] queries,
                String metric,
                BatchVectorRangeSearch.Consumer consumer)
                throws IOException {
            long[] hitIds = new long[vectors.size()];
            float[] scores = new float[vectors.size()];
            for (int query = 0; query < queries.length; query++) {
                int size = 0;
                for (int i = 0; i < vectors.size(); i++) {
                    float[] stored = vectors.get(i);
                    float distance =
                            VectorSearchMetric.computeDistance(queries[query], stored, metric);
                    if (distanceRange.contains(distance)) {
                        hitIds[size] = ids[i];
                        scores[size++] =
                                VectorSearchMetric.computeScore(queries[query], stored, metric);
                    }
                }
                if (size > 0) {
                    consumer.accept(
                            query, Arrays.copyOf(hitIds, size), Arrays.copyOf(scores, size));
                }
            }
        }

        private RoaringNavigableMap64 liveRows(Range range, List<Range> ranges) {
            return GlobalIndexLiveRowFilter.forRange(
                    GlobalIndexLiveRowFilter.liveRows(table, planSnapshot, partitionFilter, ranges),
                    range.from,
                    range.to);
        }

        private GlobalIndexReader openReader(
                IndexVectorSearchSplit index,
                Range range,
                GlobalIndexer indexer,
                @Nullable IOFunction<Integer, RoaringNavigableMap64> shardFilter) {
            return createVectorReader(
                    indexer,
                    table.store().pathFactory().globalIndexFileFactory(),
                    range.from,
                    range.to,
                    index.vectorIndexFiles(),
                    shardFilter,
                    GlobalIndexReadThreadPool.getExecutorService(
                            table.coreOptions().toConfiguration().get(GLOBAL_INDEX_THREAD_NUM)));
        }
    }
}
