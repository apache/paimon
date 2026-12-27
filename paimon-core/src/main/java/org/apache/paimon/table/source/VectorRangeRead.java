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
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorSearchMetric;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.table.source.AbstractDataEvolutionVectorRead.WEAKEST_SCORE_FIRST;
import static org.apache.paimon.table.source.AbstractDataEvolutionVectorRead.offerScore;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;

/**
 * Plans snapshot-scoped range searches into independent tasks for batch search and chunked row
 * reads. Engines can distribute the tasks before any index results have been produced.
 *
 * <p>Primary-key tasks search a bucket and retain physical file positions. Data Evolution tasks
 * search row-ID ranges. Both support reading the matching rows and scores at the task's snapshot.
 */
public final class VectorRangeRead implements Serializable {

    private static final long serialVersionUID = 1L;

    // Bound the row span of each exact scan to permit parallel reads of unindexed data.
    private static final long RAW_TASK_ROWS = 1L << 18;

    private final FileStoreTable table;
    private final DataField vectorColumn;
    private final VectorDistanceRange distanceRange;
    private final int limit;
    private final Map<String, String> options;
    @Nullable private final PartitionPredicate partitionFilter;
    @Nullable private final Predicate filter;
    @Nullable private final Snapshot snapshot;

    VectorRangeRead(
            FileStoreTable table,
            DataField vectorColumn,
            VectorDistanceRange distanceRange,
            int limit,
            Map<String, String> options,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            @Nullable Snapshot snapshot) {
        Options effective = new Options(table.options(), options);
        validateScanOptions(effective, snapshot);
        this.table = table;
        if (!table.primaryKeys().isEmpty()) {
            checkArgument(
                    vectorColumn.type() instanceof VectorType,
                    "Vector field must use VECTOR type.");
        }
        this.vectorColumn = vectorColumn;
        this.distanceRange = distanceRange;
        this.limit = limit;
        this.options = new HashMap<>(options);
        if (!effective.contains(CoreOptions.VECTOR_INDEX_SEARCH_MODE)
                && !effective.contains(CoreOptions.GLOBAL_INDEX_SEARCH_MODE)) {
            this.options.put(
                    CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(),
                    CoreOptions.GlobalIndexSearchMode.DETAIL.toString());
        }
        this.partitionFilter = partitionFilter;
        this.filter = filter;
        this.snapshot = snapshot;
    }

    private static void validateScanOptions(Options effective, @Nullable Snapshot pinnedSnapshot) {
        if (pinnedSnapshot != null) {
            return;
        }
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

    @Nullable
    private Snapshot resolveSnapshot() {
        return snapshot != null
                ? snapshot
                : TimeTravelUtil.tryTravelToSnapshot(
                                new Options(table.options(), options),
                                table.snapshotManager(),
                                table.tagManager())
                        .orElseGet(() -> table.latestSnapshot().orElse(null));
    }

    private PrimaryKeyVectorScan.Plan primaryKeyPlan(@Nullable Snapshot selected) {
        return selected == null
                ? new PrimaryKeyVectorScan.Plan(0, Collections.emptyList())
                : new PrimaryKeyVectorScan(
                                table, vectorColumn.id(), partitionFilter, filter, selected)
                        .scan();
    }

    private PrimaryKeyVectorRangeRead primaryKeyRead(VectorIndexOptions index, float[][] queries) {
        return new PrimaryKeyVectorRangeRead(
                table, vectorColumn, distanceRange, limit, options, filter, index, queries);
    }

    /** Plans one task per primary-key bucket or independent Data Evolution row-ID range. */
    public List<Task> plan() {
        Snapshot plannedSnapshot = resolveSnapshot();
        if (!table.primaryKeys().isEmpty()) {
            List<BucketVectorSearchSplit> buckets = primaryKeyPlan(plannedSnapshot).bucketSplits();
            VectorIndexOptions index =
                    PrimaryKeyVectorRangeRead.resolveIndex(
                            table, vectorColumn, filter, options, buckets);
            return buckets.stream()
                    .map(bucket -> new Task(plannedSnapshot, bucket, index))
                    .collect(Collectors.toList());
        }
        if (plannedSnapshot == null) {
            return Collections.emptyList();
        }
        VectorScan.Plan plan =
                new DataEvolutionVectorScan(
                                table,
                                partitionFilter,
                                null,
                                vectorColumn,
                                options,
                                plannedSnapshot)
                        .scan();
        if (plan.splits().isEmpty()) {
            return Collections.emptyList();
        }
        List<Source> sources = new ArrayList<>();
        String rawIndexType = null;
        String minIndexedType = null;
        for (VectorSearchSplit split : plan.splits()) {
            if (split instanceof IndexVectorSearchSplit) {
                IndexVectorSearchSplit indexed = (IndexVectorSearchSplit) split;
                String type = indexed.vectorIndexFiles().get(0).indexType();
                if (minIndexedType == null || type.compareTo(minIndexedType) < 0) {
                    minIndexedType = type;
                }
                sources.add(
                        new Source(
                                new Range(indexed.rowRangeStart(), indexed.rowRangeEnd()),
                                indexed));
            } else {
                RawVectorSearchSplit raw = (RawVectorSearchSplit) split;
                if (rawIndexType == null) {
                    rawIndexType = raw.indexType();
                }
                for (Range range : raw.rowRanges()) {
                    sources.add(new Source(range, null));
                }
            }
        }
        if (rawIndexType == null) {
            rawIndexType = minIndexedType;
        }
        sources.sort(Comparator.comparingLong(source -> source.range.from));
        List<Task> tasks = new ArrayList<>();
        List<Range> pendingRawRanges = new ArrayList<>();
        long pendingRawRows = 0;
        for (int i = 0; i < sources.size(); ) {
            Source first = sources.get(i++);
            long end = first.range.to;
            boolean overlaps = false;
            while (i < sources.size() && sources.get(i).range.from <= end) {
                overlaps = true;
                end = Math.max(end, sources.get(i++).range.to);
            }
            if (!overlaps && first.indexed != null) {
                tasks.add(new Task(plannedSnapshot, first.indexed));
                continue;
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
                                    plannedSnapshot,
                                    new RawVectorSearchSplit(
                                            new ArrayList<>(pendingRawRanges),
                                            Collections.emptyList(),
                                            rawIndexType)));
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
                            plannedSnapshot,
                            new RawVectorSearchSplit(
                                    new ArrayList<>(pendingRawRanges),
                                    Collections.emptyList(),
                                    rawIndexType)));
        }
        return tasks;
    }

    private static SnapshotReader snapshotReader(
            FileStoreTable table, Snapshot snapshot, @Nullable PartitionPredicate partitionFilter) {
        return table.newSnapshotReader()
                .withSnapshot(snapshot)
                .withMode(ScanMode.ALL)
                .withPartitionFilter(partitionFilter);
    }

    /**
     * Receives a chunk of matches for one input query, in unspecified order. Data Evolution uses
     * scored row IDs. Primary-key tables use {@link PrimaryKeyScoredResult} with file positions.
     */
    @FunctionalInterface
    public interface ResultConsumer extends BatchVectorRangeSearch.Consumer {
        void accept(int queryIndex, ScoredGlobalIndexResult matches) throws IOException;

        @Override
        default void accept(int queryIndex, long[] rowIds, float[] scores) throws IOException {
            accept(queryIndex, result(rowIds, scores));
        }
    }

    /**
     * Searches one task without a limit. Each callback receives up to {@link
     * BatchVectorRangeSearch#CHUNK_SIZE} matches. Pass them to {@link #createBatchReader(Task,
     * ScoredGlobalIndexResult, RowType)} to read rows and scores on either table type.
     */
    public void searchBatch(Task task, float[][] queries, ResultConsumer consumer)
            throws IOException {
        searchBatchInternal(task, queries, consumer);
    }

    /**
     * Searches a Data Evolution task with a callback receiving global row IDs and scores. A {@link
     * ResultConsumer} passed through this overload also supports primary-key tasks.
     */
    public void searchBatch(Task task, float[][] queries, BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        searchBatchInternal(task, queries, consumer);
    }

    private void searchBatchInternal(
            Task task, float[][] queries, BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        checkNotNull(task, "Vector range task must not be null.");
        checkState(limit == 0, "Use searchTopK() when withLimit() is set.");
        checkNotNull(consumer, "Vector range consumer must not be null.");
        validateQueries(queries);
        if (task.primaryKeyIndex == null) {
            new EvolutionRead(task).searchBatch(queries, consumer);
            return;
        }

        checkArgument(
                consumer instanceof ResultConsumer,
                "Primary-key tasks require a (queryIndex, result) callback instead of global row IDs.");
        primaryKeyRead(task.primaryKeyIndex, queries)
                .searchBatch((BucketVectorSearchSplit) task.split, (ResultConsumer) consumer);
    }

    /**
     * Searches all tasks from one snapshot locally, retaining up to the configured number of
     * matches per query. Data Evolution ranks by decreasing score then row ID. Primary-key tables
     * rank by increasing distance then physical position, even when scores round to the same float.
     */
    public TopKResult searchTopK(float[][] queries) throws IOException {
        checkState(limit > 0, "Set withLimit() before calling searchTopK().");
        validateQueries(queries);
        return searchTopK(plan(), queries);
    }

    /**
     * Searches the supplied tasks from one plan, using the same ordering as {@link
     * #searchTopK(float[][])}. A subset searches only its original buckets or row-ID ranges.
     */
    public TopKResult searchTopK(List<Task> tasks, float[][] queries) throws IOException {
        checkNotNull(tasks, "Vector range tasks must not be null.");
        checkState(limit > 0, "Set withLimit() before calling searchTopK().");
        validateQueries(queries);
        if (!table.primaryKeys().isEmpty()) {
            return searchPrimaryKeyTopK(tasks, queries);
        }
        List<PriorityQueue<long[]>> heaps = new ArrayList<>(queries.length);
        for (int i = 0; i < queries.length; i++) {
            heaps.add(new PriorityQueue<>(WEAKEST_SCORE_FIRST));
        }
        // The plan assigns each row ID to one task. Only range matches reach the heaps.
        BatchVectorRangeSearch.Consumer collect =
                (query, ids, scores) -> {
                    PriorityQueue<long[]> heap = heaps.get(query);
                    for (int i = 0; i < ids.length; i++) {
                        offerScore(heap, limit, ids[i], scores[i]);
                    }
                };
        for (Task task : tasks) {
            checkNotNull(task, "Vector range task must not be null.");
            checkArgument(task.primaryKeyIndex == null, "Expected a Data Evolution range task.");
            new EvolutionRead(task).searchBatch(queries, collect);
        }
        List<ScoredGlobalIndexResult> results =
                heaps.stream()
                        .map(AbstractDataEvolutionVectorRead::scoredResult)
                        .collect(Collectors.toList());
        return new TopKResult(tasks.isEmpty() ? null : tasks.get(0).snapshot, results);
    }

    private TopKResult searchPrimaryKeyTopK(List<Task> tasks, float[][] queries)
            throws IOException {
        if (tasks.isEmpty()) {
            PrimaryKeyScoredResult empty =
                    new PrimaryKeyScoredResult(0, Collections.emptyList(), Collections.emptyList());
            return new TopKResult(null, Collections.nCopies(queries.length, empty));
        }

        Task first = checkNotNull(tasks.get(0), "Vector range task must not be null.");
        List<BucketVectorSearchSplit> buckets = new ArrayList<>(tasks.size());
        for (Task task : tasks) {
            checkNotNull(task, "Vector range task must not be null.");
            checkArgument(task.primaryKeyIndex != null, "Expected a primary-key range task.");
            checkArgument(
                    task.snapshot.id() == first.snapshot.id(),
                    "Primary-key range tasks must have the same snapshot.");
            buckets.add((BucketVectorSearchSplit) task.split);
        }
        // Keep the index options resolved across the entire plan, even for an unindexed bucket.
        PrimaryKeyVectorScan.Plan plan =
                new PrimaryKeyVectorScan.Plan(first.snapshot.id(), buckets);
        return new TopKResult(
                first.snapshot, primaryKeyRead(first.primaryKeyIndex, queries).searchTopK(plan));
    }

    /**
     * Reads one query's selected rows at the snapshot captured by {@link #searchTopK}. Batches
     * expose scores through {@link ScoreRecordIterator}. Row order is unspecified.
     */
    public RecordReader<InternalRow> createTopKReader(
            TopKResult result, int queryIndex, RowType readType) throws IOException {
        checkNotNull(result, "Vector range result must not be null.");
        checkNotNull(readType, "Read type must not be null.");
        ScoredGlobalIndexResult matches = result.results.get(queryIndex);
        if (matches instanceof GlobalIndexSplitResult) {
            return readPositions((GlobalIndexSplitResult) matches, readType);
        }
        if (matches.results().isEmpty()) {
            return new EmptyRecordReader<>();
        }
        Snapshot resultSnapshot =
                checkNotNull(result.snapshot, "Vector range result has no snapshot.");
        RowRangeIndex selection = RowRangeIndex.fromBitmap(matches.results());
        List<Split> splits =
                snapshotReader(table, resultSnapshot, partitionFilter)
                        .withRowRangeIndex(selection)
                        .read()
                        .splits();
        return table.newReadBuilder()
                .withReadType(readType)
                .newRead()
                .createReader(
                        DataEvolutionBatchScan.wrapToIndexSplits(
                                splits, selection, matches.scoreGetter()));
    }

    /**
     * Reads the live rows selected by a Data Evolution result chunk at the task's snapshot. Batches
     * expose scores through {@link ScoreRecordIterator}. Row order is unspecified.
     */
    public RecordReader<InternalRow> createBatchReader(
            Task task, long[] ids, float[] scores, RowType readType) throws IOException {
        checkNotNull(ids, "Vector range IDs must not be null.");
        checkNotNull(scores, "Vector range scores must not be null.");
        checkArgument(ids.length == scores.length, "Vector range IDs and scores must align.");
        return createBatchReader(task, result(ids, scores), readType);
    }

    /** Reads a result chunk from either table type, including its scores. */
    public RecordReader<InternalRow> createBatchReader(
            Task task, ScoredGlobalIndexResult matches, RowType readType) throws IOException {
        checkNotNull(task, "Vector range task must not be null.");
        checkNotNull(matches, "Vector range result must not be null.");
        checkNotNull(readType, "Read type must not be null.");
        if (matches instanceof GlobalIndexSplitResult) {
            GlobalIndexSplitResult positions = (GlobalIndexSplitResult) matches;
            checkArgument(
                    task.primaryKeyIndex != null && task.snapshot.id() == positions.snapshotId(),
                    "Primary-key matches require a task from the same snapshot.");
            return readPositions(positions, readType);
        }
        checkArgument(
                task.primaryKeyIndex == null, "Global row IDs require a Data Evolution task.");
        return table.newReadBuilder()
                .withReadType(readType)
                .newRead()
                .createReader(task.selectRows(table, partitionFilter, matches));
    }

    private RecordReader<InternalRow> readPositions(
            GlobalIndexSplitResult positions, RowType readType) throws IOException {
        return table.newReadBuilder()
                .withReadType(readType)
                .newRead()
                .createReader(new ArrayList<>(positions.splits()));
    }

    private void validateQueries(float[][] queries) {
        checkArgument(
                queries != null && queries.length > 0, "Vector query batch must not be empty.");
        for (float[] query : queries) {
            validateQuery(query);
            checkArgument(query.length == queries[0].length, "Query vector dimensions must match.");
        }
    }

    private void validateQuery(float[] query) {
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

    /** The scored top-K selections and their source snapshot. */
    public static final class TopKResult {

        @Nullable private final Snapshot snapshot;
        private final List<ScoredGlobalIndexResult> results;

        private TopKResult(@Nullable Snapshot snapshot, List<ScoredGlobalIndexResult> results) {
            this.snapshot = snapshot;
            this.results = Collections.unmodifiableList(results);
        }

        /** Source snapshot captured when planning the tasks, or {@code null} when empty. */
        @Nullable
        public Snapshot snapshot() {
            return snapshot;
        }

        /**
         * Matches in input query order. Data Evolution exposes scored global row IDs. Primary-key
         * tables return {@link PrimaryKeyScoredResult} with physical positions. Use {@link
         * VectorRangeRead#createTopKReader} to read rows and scores for either table type.
         */
        public List<ScoredGlobalIndexResult> results() {
            return results;
        }
    }

    /** A work item with its original snapshot and metadata, ready for executor serialization. */
    public static final class Task implements Serializable {

        private static final long serialVersionUID = 1L;

        private final Snapshot snapshot;
        private final VectorSearchSplit split;
        @Nullable private final VectorIndexOptions primaryKeyIndex;
        @Nullable private transient List<FileGroup> fileGroups;
        @Nullable private transient IndexCandidates indexCandidates;

        private Task(Snapshot snapshot, VectorSearchSplit split) {
            this(snapshot, split, null);
        }

        private Task(
                Snapshot snapshot,
                VectorSearchSplit split,
                @Nullable VectorIndexOptions primaryKeyIndex) {
            this.snapshot = snapshot;
            this.split = split;
            this.primaryKeyIndex = primaryKeyIndex;
        }

        /** Snapshot captured when planning this task. Tasks from one plan share it. */
        public Snapshot snapshot() {
            return snapshot;
        }

        private synchronized List<FileGroup> fileGroups(
                FileStoreTable table, @Nullable PartitionPredicate partitionFilter) {
            if (fileGroups == null) {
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
                        snapshotReader(table, snapshot, partitionFilter)
                                .withRowRanges(rowRanges)
                                .read()
                                .splits()) {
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

        private Source(Range range, @Nullable IndexVectorSearchSplit indexed) {
            this.range = range;
            this.indexed = indexed;
        }
    }

    private final class EvolutionRead extends AbstractDataEvolutionVectorRead {

        private static final long serialVersionUID = 1L;

        private final Task task;

        private EvolutionRead(Task task) {
            super(
                    VectorRangeRead.this.table,
                    VectorRangeRead.this.partitionFilter,
                    VectorRangeRead.this.filter,
                    0,
                    VectorRangeRead.this.vectorColumn,
                    VectorRangeRead.this.options);
            this.task = task;
            this.planSnapshot = task.snapshot;
        }

        private void searchBatch(float[][] queries, BatchVectorRangeSearch.Consumer consumer)
                throws IOException {
            VectorSearchSplit split = task.split;
            if (split instanceof IndexVectorSearchSplit) {
                IndexVectorSearchSplit index = (IndexVectorSearchSplit) split;
                Range range = new Range(index.rowRangeStart(), index.rowRangeEnd());
                GlobalIndexer indexer = createGlobalIndexer(Collections.singletonList(index));
                IndexCandidates candidates =
                        task.indexCandidates(() -> prepareIndexCandidates(index, range));
                try (GlobalIndexReader reader =
                        openReader(index, range, indexer, candidates.shardFilter)) {
                    if (reader.visitBatchVectorRangeSearch(
                            new BatchVectorRangeSearch(
                                    queries, distanceRange, options, candidates.rows),
                            consumer)) {
                        return;
                    }
                }
                scanBatch(
                        Collections.singletonList(range),
                        rawSearchMetric(indexer),
                        queries,
                        consumer);
            } else {
                RawVectorSearchSplit raw = (RawVectorSearchSplit) split;
                String metric =
                        rawSearchMetric(rawSearchIndexer(Collections.singletonList(raw), null));
                scanBatch(raw.rowRanges(), metric, queries, consumer);
            }
        }

        private IndexCandidates prepareIndexCandidates(IndexVectorSearchSplit index, Range range) {
            RoaringNavigableMap64 live =
                    GlobalIndexLiveRowFilter.forRange(
                            GlobalIndexLiveRowFilter.liveRows(
                                    table,
                                    planSnapshot,
                                    partitionFilter,
                                    Collections.singletonList(range)),
                            range.from,
                            range.to);
            IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter =
                    CentroidScalarFilter.create(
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
                        snapshotReader(table, planSnapshot, partitionFilter),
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
