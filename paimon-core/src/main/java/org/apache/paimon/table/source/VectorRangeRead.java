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
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorGlobalIndexer;
import org.apache.paimon.globalindex.VectorSearchMetric;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexFileMetaSerializer;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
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
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * Plans snapshot-scoped range searches and opens one search and row reader per task. Engines can
 * distribute the tasks before any index results have been produced.
 *
 * <p>When {@link CoreOptions#SCAN_PLAN_AUTO_TAG_FOR_READ_TIME_RETAINED} is configured, {@link
 * #plan()} automatically creates a temporary tag protecting the planned snapshot before returning
 * tasks; {@link #readProtectionTagName()} returns the created tag name if any.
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
    @Nullable private String readProtectionTagName;

    VectorRangeRead(
            FileStoreTable table,
            DataField vectorColumn,
            @Nullable float[] vector,
            VectorDistanceRange distanceRange,
            Map<String, String> options,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            @Nullable Snapshot snapshot) {
        validateScanOptions(table, options, snapshot);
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

    static void validateScanOptions(
            FileStoreTable table,
            @Nullable Map<String, String> queryOptions,
            @Nullable Snapshot pinnedSnapshot) {
        if (pinnedSnapshot != null) {
            return;
        }
        Map<String, String> merged = new HashMap<>(table.options());
        if (queryOptions != null) {
            merged.putAll(queryOptions);
        }
        Options effective = Options.fromMap(merged);
        for (ConfigOption<?> unsupported :
                Arrays.<ConfigOption<?>>asList(
                        CoreOptions.INCREMENTAL_BETWEEN,
                        CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP,
                        CoreOptions.INCREMENTAL_TO_AUTO_TAG,
                        CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS,
                        CoreOptions.SCAN_CREATION_TIME_MILLIS,
                        CoreOptions.SCAN_BOUNDED_WATERMARK,
                        CoreOptions.SCAN_BUCKET)) {
            checkArgument(
                    !effective.contains(unsupported),
                    "Vector range search does not support '%s'.",
                    unsupported.key());
        }
        checkArgument(
                !effective.get(CoreOptions.INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT),
                "Vector range search does not support '%s'.",
                CoreOptions.INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT.key());
        CoreOptions.BatchScanMode batchMode = effective.get(CoreOptions.BATCH_SCAN_MODE);
        checkArgument(
                batchMode == CoreOptions.BatchScanMode.NONE,
                "Vector range search does not support '%s'='%s'.",
                CoreOptions.BATCH_SCAN_MODE.key(),
                batchMode);
        CoreOptions.StreamScanMode streamMode = effective.get(CoreOptions.STREAM_SCAN_MODE);
        checkArgument(
                streamMode == CoreOptions.StreamScanMode.NONE
                        || streamMode == CoreOptions.StreamScanMode.FILE_MONITOR,
                "Vector range search does not support '%s'='%s'.",
                CoreOptions.STREAM_SCAN_MODE.key(),
                streamMode);
        CoreOptions coreOptions = new CoreOptions(effective);
        CoreOptions.StartupMode startupMode = coreOptions.startupMode();
        switch (startupMode) {
            case LATEST_FULL:
            case LATEST:
                break;
            case FROM_SNAPSHOT:
                checkArgument(
                        TimeTravelUtil.hasTimeTravelOptions(effective),
                        "scan.snapshot-id, scan.tag-name, scan.watermark, or scan.version must be set when scan.mode is 'from-snapshot'.");
                break;
            case FROM_SNAPSHOT_FULL:
                checkArgument(
                        effective.contains(CoreOptions.SCAN_SNAPSHOT_ID),
                        "scan.snapshot-id must be set when scan.mode is 'from-snapshot-full'.");
                break;
            case FROM_TIMESTAMP:
                checkArgument(
                        effective.contains(CoreOptions.SCAN_TIMESTAMP)
                                || effective.contains(CoreOptions.SCAN_TIMESTAMP_MILLIS),
                        "scan.timestamp or scan.timestamp-millis must be set when scan.mode is 'from-timestamp'.");
                break;
            default:
                throw new IllegalArgumentException(
                        "Vector range search does not support scan.mode '" + startupMode + "'.");
        }
    }

    /** Plans independent tasks from table metadata. Index files are opened during execution. */
    public List<Task> plan() {
        validateScanOptions(table, options, snapshot);
        this.readProtectionTagName = null;
        DataEvolutionVectorScan.ScanPlan plan =
                new DataEvolutionVectorScan(
                                table, partitionFilter, null, vectorColumn, options, snapshot)
                        .scanWithIndexFiles();
        if (plan.splits().isEmpty()) {
            return Collections.emptyList();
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
        Set<Pair<Range, String>> indexedTaskGroups = new HashSet<>();
        List<Range> pendingRawRanges = new ArrayList<>();
        long pendingRawRows = 0;
        String pendingRawIndexType = null;
        for (int i = 0; i < sources.size(); ) {
            Source first = sources.get(i++);
            long end = first.range.to;
            boolean overlaps = false;
            while (i < sources.size() && sources.get(i).range.from <= end) {
                overlaps = true;
                end = Math.max(end, sources.get(i++).range.to);
            }
            if (!overlaps && first.indexed != null) {
                tasks.add(new Task(plan.snapshot(), first.indexed));
                indexedTaskGroups.add(Pair.of(first.range, first.indexType));
                continue;
            }
            if (pendingRawIndexType == null && first.indexType != null) {
                pendingRawIndexType = first.indexType;
            }
            // Overlapping indexes can both emit a row ID. Score their union once from the data,
            // and pack non-overlapping raw gaps up to RAW_TASK_ROWS per task.
            for (long from = first.range.from; ; ) {
                long budget = RAW_TASK_ROWS - pendingRawRows;
                long to = from + Math.min(budget - 1, end - from);
                Range slice = new Range(from, to);
                pendingRawRanges.add(slice);
                pendingRawRows += slice.count();
                if (pendingRawRows == RAW_TASK_ROWS) {
                    tasks.add(
                            new Task(
                                    plan.snapshot(),
                                    new RawVectorSearchSplit(
                                            new ArrayList<>(pendingRawRanges),
                                            Collections.emptyList(),
                                            pendingRawIndexType)));
                    pendingRawRanges.clear();
                    pendingRawRows = 0;
                }
                if (to == end) {
                    break;
                }
                from = to + 1;
            }
        }
        if (!pendingRawRanges.isEmpty()) {
            tasks.add(
                    new Task(
                            plan.snapshot(),
                            new RawVectorSearchSplit(
                                    new ArrayList<>(pendingRawRanges),
                                    Collections.emptyList(),
                                    pendingRawIndexType)));
        }

        Map<Pair<Range, String>, List<IndexFileMeta>> metricGroups = plan.indexGroups();
        if (metricGroups.isEmpty() && partitionFilter != null && plan.snapshot() != null) {
            // A partition with only raw rows still uses the indexed field's persisted metric.
            metricGroups = scanAllPartitionIndexGroups(plan.snapshot());
        }
        MetricPlan metricPlan = planMetric(metricGroups, indexedTaskGroups);
        for (Task task : tasks) {
            task.metricPlan = metricPlan;
        }

        Duration retained = effectiveCoreOptions().scanPlanAutoTagTimeRetained();
        if (retained != null && !tasks.isEmpty() && plan.snapshot() != null) {
            this.readProtectionTagName =
                    new BatchReadTagCreator(table.tagManager(), table.snapshotManager(), retained)
                            .createReadTag(plan.snapshot());
        }
        return tasks;
    }

    /**
     * Returns the read-protection tag automatically created during the latest {@link #plan()} when
     * {@link CoreOptions#SCAN_PLAN_AUTO_TAG_FOR_READ_TIME_RETAINED} is configured, or {@code null}.
     */
    @Nullable
    public String readProtectionTagName() {
        return readProtectionTagName;
    }

    private CoreOptions effectiveCoreOptions() {
        Map<String, String> merged = new HashMap<>(table.options());
        merged.putAll(options);
        return CoreOptions.fromMap(merged);
    }

    private Map<Pair<Range, String>, List<IndexFileMeta>> scanAllPartitionIndexGroups(
            Snapshot planSnapshot) {
        List<IndexManifestEntry> entries =
                table.store()
                        .newIndexFileHandler()
                        .scan(
                                planSnapshot,
                                entry -> {
                                    GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
                                    return meta != null && meta.indexFieldId() == vectorColumn.id();
                                });
        Map<Pair<Range, String>, List<IndexFileMeta>> groups = new HashMap<>();
        for (IndexManifestEntry entry : entries) {
            IndexFileMeta file = entry.indexFile();
            GlobalIndexMeta meta = checkNotNull(file.globalIndexMeta());
            groups.computeIfAbsent(
                            Pair.of(meta.rowRange(), file.indexType()), k -> new ArrayList<>())
                    .add(file);
        }
        return groups;
    }

    private MetricPlan planMetric(
            Map<Pair<Range, String>, List<IndexFileMeta>> metricGroups,
            Set<Pair<Range, String>> indexedTaskGroups) {
        IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
        String resolved = null;
        IndexFileMeta legacyReference = null;
        List<IndexFileMeta> extraLegacy = new ArrayList<>();
        List<Map.Entry<Pair<Range, String>, List<IndexFileMeta>>> orderedGroups =
                new ArrayList<>(metricGroups.entrySet());
        orderedGroups.sort(
                Comparator.comparing(
                                (Map.Entry<Pair<Range, String>, List<IndexFileMeta>> entry) ->
                                        !indexedTaskGroups.contains(entry.getKey()))
                        .thenComparingLong(entry -> entry.getKey().getLeft().from)
                        .thenComparingLong(entry -> entry.getKey().getLeft().to)
                        .thenComparing(entry -> entry.getKey().getRight()));
        for (Map.Entry<Pair<Range, String>, List<IndexFileMeta>> entry : orderedGroups) {
            List<IndexFileMeta> files = entry.getValue();
            String metadataMetric = metadataMetric(files, paths);
            if (metadataMetric != null) {
                String normalized = VectorSearchMetric.normalize(metadataMetric);
                if (resolved != null) {
                    checkMetric(resolved, normalized);
                }
                resolved = normalized;
            } else {
                IndexFileMeta sample = files.get(0);
                if (legacyReference == null) {
                    legacyReference = sample;
                } else if (!indexedTaskGroups.contains(entry.getKey())) {
                    extraLegacy.add(sample);
                }
            }
        }
        return new MetricPlan(resolved, legacyReference, extraLegacy);
    }

    @Nullable
    private String metadataMetric(List<IndexFileMeta> files, IndexPathFactory paths) {
        IndexFileMeta first = files.get(0);
        GlobalIndexMeta meta = checkNotNull(first.globalIndexMeta());
        List<DataField> fields =
                meta.extraFieldIds() == null || CentroidIndexMeta.hasBitmapFields(meta)
                        ? Collections.singletonList(vectorColumn)
                        : meta.getIndexedFields(table.rowType());
        GlobalIndexer indexer =
                GlobalIndexer.createForRead(
                        first.indexType(), fields, table.coreOptions().toConfiguration());
        if (!(indexer instanceof VectorGlobalIndexer)) {
            return null;
        }
        List<GlobalIndexIOMeta> ioMetas = new ArrayList<>(files.size());
        for (IndexFileMeta file : files) {
            ioMetas.add(CentroidIndexMeta.file(file, paths));
        }
        return ((VectorGlobalIndexer) indexer).metadataMetric(ioMetas);
    }

    private static void checkMetric(String expected, String actual) {
        checkArgument(
                expected.equals(actual),
                "Vector range search found conflicting index metrics %s and %s.",
                expected,
                actual);
    }

    /**
     * Opens a reader for one task. Batches expose the corresponding vector search score through
     * {@link ScoreRecordIterator}. Result order is unspecified.
     */
    public RecordReader<InternalRow> createReader(Task task, RowType readType) throws IOException {
        return createReader(task, readType, null);
    }

    RecordReader<InternalRow> createReader(
            Task task, RowType readType, @Nullable RangeChunkReader.ProducerPool pool) {
        float[] query = checkNotNull(vector, "Use searchBatch for a query batch.");
        validateQuery(query);
        float[][] singleBatch = new float[][] {query};
        RoaringNavigableMap64 emittedRows = new RoaringNavigableMap64();
        RangeChunkReader.Producer<HitChunk> producer =
                consumer -> {
                    if (emittedRows.isEmpty()) {
                        searchBatch(
                                task,
                                singleBatch,
                                (ordinal, ids, scores) ->
                                        consumer.accept(new HitChunk(ids, scores)));
                        return;
                    }
                    long[] bufIds = new long[BatchVectorRangeSearch.CHUNK_SIZE];
                    float[] bufScores = new float[BatchVectorRangeSearch.CHUNK_SIZE];
                    int[] count = new int[1];
                    searchBatch(
                            task,
                            singleBatch,
                            (ordinal, ids, scores) -> {
                                for (int i = 0; i < ids.length; i++) {
                                    if (!emittedRows.contains(ids[i])) {
                                        bufIds[count[0]] = ids[i];
                                        bufScores[count[0]++] = scores[i];
                                        if (count[0] == bufIds.length) {
                                            consumer.accept(
                                                    new HitChunk(
                                                            Arrays.copyOf(bufIds, count[0]),
                                                            Arrays.copyOf(bufScores, count[0])));
                                            count[0] = 0;
                                        }
                                    }
                                }
                            });
                    if (count[0] > 0) {
                        consumer.accept(
                                new HitChunk(
                                        Arrays.copyOf(bufIds, count[0]),
                                        Arrays.copyOf(bufScores, count[0])));
                    }
                };
        java.util.function.Consumer<HitChunk> onQueued =
                chunk -> {
                    for (long id : chunk.ids) {
                        emittedRows.add(id);
                    }
                };
        IOFunction<HitChunk, RecordReader<InternalRow>> openChunk =
                chunk -> createBatchReader(task, chunk.ids, chunk.scores, readType);
        return pool == null
                ? new RangeChunkReader<>(producer, onQueued, openChunk)
                : new RangeChunkReader<>(producer, onQueued, openChunk, pool);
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
     * callback contains at most one chunk of that query's scored row IDs. Each index task checks
     * its metric before emitting hits. A conflicting task can fail after other tasks have emitted.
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

    private static final class MetricPlan implements Serializable {

        private static final long serialVersionUID = 1L;
        private static final int VERSION = 1;
        private static final ThreadLocal<IndexFileMetaSerializer> INDEX_SERIALIZER =
                ThreadLocal.withInitial(IndexFileMetaSerializer::new);

        @Nullable private final String resolvedMetric;
        @Nullable private transient IndexFileMeta legacyReference;
        private transient List<IndexFileMeta> extraLegacyFiles;
        @Nullable private transient String cachedBaseMetric;

        private MetricPlan(
                @Nullable String resolvedMetric,
                @Nullable IndexFileMeta legacyReference,
                List<IndexFileMeta> extraLegacyFiles) {
            this.resolvedMetric = resolvedMetric;
            this.legacyReference = legacyReference;
            this.extraLegacyFiles =
                    extraLegacyFiles.isEmpty()
                            ? Collections.emptyList()
                            : new ArrayList<>(extraLegacyFiles);
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            out.defaultWriteObject();
            out.writeInt(VERSION);
            IndexFileMetaSerializer serializer = INDEX_SERIALIZER.get();
            DataOutputViewStreamWrapper view = new DataOutputViewStreamWrapper(out);
            view.writeBoolean(legacyReference != null);
            if (legacyReference != null) {
                serializer.serialize(legacyReference, view);
            }
            serializer.serializeList(extraLegacyFiles, view);
        }

        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            in.defaultReadObject();
            int version = in.readInt();
            if (version != VERSION) {
                throw new IOException("Unsupported MetricPlan version: " + version);
            }
            IndexFileMetaSerializer serializer = INDEX_SERIALIZER.get();
            DataInputViewStreamWrapper view = new DataInputViewStreamWrapper(in);
            this.legacyReference = view.readBoolean() ? serializer.deserialize(view) : null;
            this.extraLegacyFiles = serializer.deserializeList(view);
        }

        private synchronized String resolveBase(
                EvolutionRead read, VectorSearchSplit fallbackSplit) {
            if (cachedBaseMetric != null) {
                return cachedBaseMetric;
            }
            String metric = resolvedMetric;
            if (legacyReference != null) {
                String ref = read.storedMetric(Collections.singletonList(legacyReference));
                if (metric != null) {
                    checkMetric(metric, ref);
                }
                metric = ref;
            }
            for (IndexFileMeta extra : extraLegacyFiles) {
                String stored = read.storedMetric(Collections.singletonList(extra));
                if (metric != null) {
                    checkMetric(metric, stored);
                }
                metric = stored;
            }
            if (metric == null) {
                List<RawVectorSearchSplit> rawSplits =
                        fallbackSplit instanceof RawVectorSearchSplit
                                ? Collections.singletonList((RawVectorSearchSplit) fallbackSplit)
                                : Collections.emptyList();
                metric = read.rawSearchMetric(read.rawSearchIndexer(rawSplits, null));
            }
            cachedBaseMetric = metric;
            return metric;
        }
    }

    /** A work item with its original snapshot and metadata, ready for executor serialization. */
    public static final class Task implements Serializable {

        private static final long serialVersionUID = 1L;

        @Nullable private final Snapshot snapshot;
        private final VectorSearchSplit split;
        @Nullable private MetricPlan metricPlan;
        @Nullable private transient String metric;
        @Nullable private transient List<FileGroup> fileGroups;
        @Nullable private transient IndexCandidates indexCandidates;

        private Task(@Nullable Snapshot snapshot, VectorSearchSplit split) {
            this.snapshot = snapshot;
            this.split = split;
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

        private static FileStoreTable readTable(FileStoreTable table) {
            return table.coreOptions().scanPlanAutoTagTimeRetained() != null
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
        @Nullable private final IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter;

        private IndexCandidates(
                @Nullable RoaringNavigableMap64 rows,
                @Nullable IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter) {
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
                    Task.readTable(VectorRangeRead.this.table),
                    VectorRangeRead.this.partitionFilter,
                    VectorRangeRead.this.filter,
                    0,
                    VectorRangeRead.this.vectorColumn,
                    VectorRangeRead.this.options);
            this.planSnapshot = task.snapshot;
        }

        private String resolveMetric(Task task) {
            MetricPlan plan = checkNotNull(task.metricPlan, "Missing vector range metric plan.");
            String base = plan.resolveBase(this, task.split);
            if (task.split instanceof IndexVectorSearchSplit) {
                List<IndexFileMeta> local =
                        ((IndexVectorSearchSplit) task.split).vectorIndexFiles();
                IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
                if (metadataMetric(local, paths) == null
                        && (plan.legacyReference == null
                                || !local.get(0)
                                        .fileName()
                                        .equals(plan.legacyReference.fileName()))) {
                    checkMetric(base, storedMetric(local));
                }
            }
            return base;
        }

        private String storedMetric(List<IndexFileMeta> files) {
            return rawSearchMetric(createMetricIndexer(files));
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
            IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter =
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
                    float score =
                            VectorSearchMetric.evaluateRangeScore(
                                    queries[query], vectors.get(i), metric, distanceRange, ids[i]);
                    if (!Float.isNaN(score)) {
                        hitIds[size] = ids[i];
                        scores[size++] = score;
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
                @Nullable IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter) {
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
