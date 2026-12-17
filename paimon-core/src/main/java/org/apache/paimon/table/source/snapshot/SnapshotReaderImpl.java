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

package org.apache.paimon.table.source.snapshot;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.codegen.CodeGenUtils;
import org.apache.paimon.codegen.RecordComparator;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.BucketEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.DataEvolutionFileStoreScan;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.ManifestsReader;
import org.apache.paimon.operation.metrics.CacheMetrics;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.postpone.PostponeBucketFileStoreWrite;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.sort.BinaryInMemorySortBuffer;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.source.DataEvolutionSplitGenerator;
import org.apache.paimon.table.source.DataFileMetaStore;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.PlanImpl;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.SplitGenerator;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.BiFilter;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.DVMetaCache;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static org.apache.paimon.Snapshot.FIRST_SNAPSHOT_ID;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.operation.FileStoreScan.Plan.groupByPartFiles;
import static org.apache.paimon.partition.PartitionPredicate.createPartitionPredicate;
import static org.apache.paimon.partition.PartitionPredicate.splitPartitionPredicatesAndDataPredicates;

/** Implementation of {@link SnapshotReader}. */
public class SnapshotReaderImpl implements SnapshotReader {

    private static final int INCREMENTAL_PENDING_FILE_LIMIT = 1024;

    private final FileStoreScan scan;
    private final TableSchema tableSchema;
    private final CoreOptions options;
    private final boolean deletionVectors;
    private final SnapshotManager snapshotManager;
    private final ChangelogManager changelogManager;
    private final ConsumerManager consumerManager;
    private final SplitGenerator splitGenerator;
    private final BiConsumer<FileStoreScan, Predicate> nonPartitionFilterConsumer;
    private final FileStorePathFactory pathFactory;
    private final Identifier tableIdentifier;
    private final IndexFileHandler indexFileHandler;
    @Nullable private final DVMetaCache dvMetaCache;

    private ScanMode scanMode = ScanMode.ALL;
    @Nullable private Snapshot specifiedSnapshot;
    private boolean hasNonPartitionFilter;
    @Nullable private RowRangeIndex rowRangeIndex;
    private RecordComparator lazyPartitionComparator;
    private CacheMetrics dvMetaCacheMetrics;
    @Nullable private DataFileMetaStore incrementalStore;
    @Nullable private IOManager incrementalIoManager;
    private boolean incrementalRead;

    public SnapshotReaderImpl(
            FileStoreScan scan,
            TableSchema tableSchema,
            CoreOptions options,
            SnapshotManager snapshotManager,
            ChangelogManager changelogManager,
            SplitGenerator splitGenerator,
            BiConsumer<FileStoreScan, Predicate> nonPartitionFilterConsumer,
            FileStorePathFactory pathFactory,
            Identifier tableIdentifier,
            IndexFileHandler indexFileHandler,
            @Nullable DVMetaCache dvMetaCache) {
        this.scan = scan;
        this.tableSchema = tableSchema;
        this.options = options;
        this.deletionVectors = options.deletionVectorsEnabled();
        this.snapshotManager = snapshotManager;
        this.changelogManager = changelogManager;
        this.consumerManager =
                new ConsumerManager(
                        snapshotManager.fileIO(),
                        snapshotManager.tablePath(),
                        snapshotManager.branch());
        this.splitGenerator = splitGenerator;
        this.nonPartitionFilterConsumer = nonPartitionFilterConsumer;
        this.pathFactory = pathFactory;

        this.tableIdentifier = tableIdentifier;
        this.indexFileHandler = indexFileHandler;
        this.dvMetaCache = dvMetaCache;
    }

    @Override
    public Integer parallelism() {
        return scan.parallelism();
    }

    @Override
    public SnapshotManager snapshotManager() {
        return snapshotManager;
    }

    @Override
    public ChangelogManager changelogManager() {
        return changelogManager;
    }

    @Override
    public ManifestsReader manifestsReader() {
        return scan.manifestsReader();
    }

    @Override
    public List<ManifestEntry> readManifest(ManifestFileMeta manifest) {
        return scan.readManifest(manifest);
    }

    @Override
    public ConsumerManager consumerManager() {
        return consumerManager;
    }

    @Override
    public SplitGenerator splitGenerator() {
        return splitGenerator;
    }

    @Override
    public FileStorePathFactory pathFactory() {
        return pathFactory;
    }

    @Override
    public IndexFileHandler indexFileHandler() {
        return indexFileHandler;
    }

    @Override
    @Nullable
    public Snapshot specifiedSnapshot() {
        return specifiedSnapshot;
    }

    @Override
    public SnapshotReader withSnapshot(long snapshotId) {
        return withSnapshot(snapshotManager.snapshot(snapshotId));
    }

    @Override
    public SnapshotReader withSnapshot(Snapshot snapshot) {
        specifiedSnapshot = snapshot;
        scan.withSnapshot(snapshot);
        return this;
    }

    @Override
    public SnapshotReader withPartitionFilter(Map<String, String> partitionSpec) {
        if (partitionSpec != null) {
            Predicate partitionPredicate =
                    createPartitionPredicate(
                            partitionSpec,
                            tableSchema.logicalPartitionType(),
                            options.partitionDefaultName());
            scan.withPartitionFilter(partitionPredicate);
        }
        return this;
    }

    @Override
    public SnapshotReader withPartitionFilter(Predicate predicate) {
        scan.withPartitionFilter(predicate);
        return this;
    }

    @Override
    public SnapshotReader withPartitionFilter(List<BinaryRow> partitions) {
        scan.withPartitionFilter(partitions);
        return this;
    }

    @Override
    public SnapshotReader withPartitionFilter(PartitionPredicate partitionPredicate) {
        if (partitionPredicate != null) {
            scan.withPartitionFilter(partitionPredicate);
        }
        return this;
    }

    @Override
    public SnapshotReader withPartitionsFilter(List<Map<String, String>> partitions) {
        if (partitions != null) {
            scan.withPartitionsFilter(partitions);
        }
        return this;
    }

    @Override
    public SnapshotReader withFilter(Predicate predicate) {
        return withFilter(predicate, predicate);
    }

    @Override
    public SnapshotReader withFilter(Predicate predicate, @Nullable Predicate pushdownPredicate) {
        Pair<Optional<PartitionPredicate>, List<Predicate>> pair =
                splitPartitionPredicatesAndDataPredicates(
                        predicate, tableSchema.logicalRowType(), tableSchema.partitionKeys());
        if (!pair.getRight().isEmpty()) {
            this.hasNonPartitionFilter = true;
        }

        Pair<Optional<PartitionPredicate>, List<Predicate>> pushdownPair =
                splitPartitionPredicatesAndDataPredicates(
                        pushdownPredicate,
                        tableSchema.logicalRowType(),
                        tableSchema.partitionKeys());
        if (pushdownPair.getLeft().isPresent()) {
            scan.withPartitionFilter(pushdownPair.getLeft().get());
        }
        if (!pushdownPair.getRight().isEmpty()) {
            this.hasNonPartitionFilter = true;
            nonPartitionFilterConsumer.accept(scan, PredicateBuilder.and(pushdownPair.getRight()));
        }
        scan.withCompleteFilter(pushdownPredicate);
        return this;
    }

    @Override
    public SnapshotReader withMode(ScanMode scanMode) {
        this.scanMode = scanMode;
        scan.withKind(scanMode);
        return this;
    }

    @Override
    public SnapshotReader withLevel(int level) {
        scan.withLevel(level);
        return this;
    }

    @Override
    public SnapshotReader withLevelFilter(Filter<Integer> levelFilter) {
        scan.withLevelFilter(levelFilter);
        return this;
    }

    @Override
    public SnapshotReader withLevelMinMaxFilter(BiFilter<Integer, Integer> minMaxFilter) {
        scan.withLevelMinMaxFilter(minMaxFilter);
        return this;
    }

    @Override
    public SnapshotReader enableValueFilter() {
        scan.enableValueFilter();
        return this;
    }

    @Override
    public SnapshotReader withManifestEntryFilter(Filter<ManifestEntry> filter) {
        scan.withManifestEntryFilter(filter);
        return this;
    }

    @Override
    public SnapshotReader withBucket(int bucket) {
        scan.withBucket(bucket);
        return this;
    }

    @Override
    public SnapshotReader onlyReadRealBuckets() {
        scan.onlyReadRealBuckets();
        return this;
    }

    @Override
    public SnapshotReader withBucketFilter(Filter<Integer> bucketFilter) {
        scan.withBucketFilter(bucketFilter);
        return this;
    }

    @Override
    public SnapshotReader withMetricRegistry(MetricRegistry registry) {
        ScanMetrics scanMetrics = new ScanMetrics(registry, tableIdentifier);
        dvMetaCacheMetrics = scanMetrics.getDvMetaCacheMetrics();
        scan.withMetrics(scanMetrics);
        return this;
    }

    @Override
    public SnapshotReader withRowRanges(List<Range> sortedPushdownRowRanges) {
        return withRowRangeIndex(
                sortedPushdownRowRanges == null
                        ? null
                        : RowRangeIndex.create(sortedPushdownRowRanges));
    }

    @Override
    public SnapshotReader withRowRangeIndex(RowRangeIndex rowRangeIndex) {
        this.rowRangeIndex = rowRangeIndex;
        scan.withRowRangeIndex(rowRangeIndex);
        return this;
    }

    @Override
    public SnapshotReader withReadType(RowType readType) {
        scan.withReadType(readType);
        return this;
    }

    @Override
    public SnapshotReader withDataFileNameFilter(Filter<String> fileNameFilter) {
        scan.withDataFileNameFilter(fileNameFilter);
        return this;
    }

    @Override
    public SnapshotReader withLimit(long limit) {
        scan.withLimit(limit);
        return this;
    }

    @Override
    public boolean hasNonPartitionFilter() {
        return hasNonPartitionFilter;
    }

    @Override
    public SnapshotReader dropStats() {
        scan.dropStats();
        return this;
    }

    @Override
    public SnapshotReader keepStats() {
        scan.keepStats();
        return this;
    }

    @Override
    public SnapshotReader withShard(int indexOfThisSubtask, int numberOfParallelSubtasks) {
        if (splitGenerator.alwaysRawConvertible()) {
            withDataFileNameFilter(
                    file ->
                            Math.abs(file.hashCode() % numberOfParallelSubtasks)
                                    == indexOfThisSubtask);
        } else if (options.pkClusteringMergeOnRead()) {
            // Keep the files of each bucket together, including the negative postpone bucket.
            withBucketFilter(
                    bucket ->
                            Math.floorMod(bucket, numberOfParallelSubtasks) == indexOfThisSubtask);
        } else {
            withBucketFilter(bucket -> bucket % numberOfParallelSubtasks == indexOfThisSubtask);
        }
        return this;
    }

    /** Get splits from {@link FileKind#ADD} files. */
    @Override
    public Plan read() {
        if (incrementalStore != null) {
            if (incrementalRead) {
                throw new IllegalStateException("Incremental metadata planning is single use.");
            }
            incrementalRead = true;
            try {
                return readIncrementally(incrementalStore, incrementalIoManager);
            } catch (RuntimeException failure) {
                throw failure;
            } catch (Exception failure) {
                throw new RuntimeException(failure);
            }
        }
        return readPlan();
    }

    private Plan readPlan() {
        FileStoreScan.Plan plan = scan.plan();
        @Nullable Snapshot snapshot = plan.snapshot();

        Map<BinaryRow, Map<Integer, List<ManifestEntry>>> grouped =
                groupByPartFiles(plan.files(FileKind.ADD));
        if (options.scanPlanSortPartition()) {
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> sorted = new LinkedHashMap<>();
            grouped.entrySet().stream()
                    .sorted((o1, o2) -> partitionComparator().compare(o1.getKey(), o2.getKey()))
                    .forEach(entry -> sorted.put(entry.getKey(), entry.getValue()));
            grouped = sorted;
        }
        List<DataSplit> splits =
                generateSplits(snapshot, scanMode != ScanMode.ALL, splitGenerator, grouped);
        return new PlanImpl(
                plan.watermark(), snapshot == null ? null : snapshot.id(), snapshot, (List) splits);
    }

    @Override
    public SnapshotReader withIncrementalPlanning(DataFileMetaStore store, IOManager ioManager) {
        if (incrementalStore != null) {
            throw new IllegalStateException("Incremental metadata resources are already bound.");
        }
        Objects.requireNonNull(store, "Metadata store");
        Objects.requireNonNull(ioManager, "IO manager");
        incrementalStore = store;
        incrementalIoManager = ioManager;
        return this;
    }

    @Override
    public Plan readIncrementally(DataFileMetaStore store, IOManager ioManager) throws Exception {
        try {
            if (!(scan instanceof DataEvolutionFileStoreScan)
                    || !(splitGenerator instanceof DataEvolutionSplitGenerator)
                    || scanMode != ScanMode.ALL) {
                throw new UnsupportedOperationException(
                        "Incremental metadata planning requires a DE batch ALL scan.");
            }
            if (!BinaryInMemorySortBuffer.supportsBufferSize(
                    options.sortSpillBufferSize(), options.pageSize())) {
                Plan plan = readPlan();
                store.seal();
                return plan;
            }
            IncrementalSplitPlanner planner = new IncrementalSplitPlanner(store);
            Snapshot snapshot =
                    ((DataEvolutionFileStoreScan) scan)
                            .forEachFileGroup(ioManager, planner::accept);
            planner.finish();
            store.seal();
            if (options.scanPlanSortPartition()) {
                planner.splits.sort(
                        (left, right) ->
                                partitionComparator()
                                        .compare(left.bucket.partition, right.bucket.partition));
            }
            Set<Pair<BinaryRow, Integer>> buckets = new HashSet<>();
            for (SpilledSplit split : planner.splits) {
                buckets.add(Pair.of(split.bucket.partition, split.bucket.bucket));
            }
            Map<Pair<BinaryRow, Integer>, Map<String, DeletionFile>> deletions =
                    deletionVectors ? scanDvIndex(snapshot, buckets) : Collections.emptyMap();
            List<Split> splits = new ArrayList<>();
            for (SpilledSplit split : planner.splits) {
                List<DataFileMeta> files = store.slice(split.start, split.start + split.count);
                IncrementalBucket bucket = split.bucket;
                DataSplit.Builder builder =
                        DataSplit.builder()
                                .withSnapshot(
                                        snapshot == null ? FIRST_SNAPSHOT_ID - 1 : snapshot.id())
                                .withPartition(bucket.partition)
                                .withBucket(bucket.bucket)
                                .withTotalBuckets(bucket.totalBuckets)
                                .withBucketPath(bucket.path)
                                .withDataFiles(files)
                                .rawConvertible(split.rawConvertible);
                if (deletionVectors) {
                    builder.withDataDeletionFiles(
                            getDeletionFiles(
                                    files,
                                    deletions.getOrDefault(
                                            Pair.of(bucket.partition, bucket.bucket),
                                            Collections.emptyMap())));
                }
                splits.add(builder.build());
            }
            return new PlanImpl(
                    snapshot == null ? null : snapshot.watermark(),
                    snapshot == null ? null : snapshot.id(),
                    snapshot,
                    splits);
        } catch (Exception | Error failure) {
            try {
                store.close();
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private final class IncrementalSplitPlanner {
        private final DataFileMetaStore store;
        private final List<SpilledSplit> splits = new ArrayList<>();
        private final Map<Pair<BinaryRow, Integer>, IncrementalBucket> pending =
                new LinkedHashMap<>(16, 0.75f, true);
        private long pendingFiles;
        private int nextFile;

        private IncrementalSplitPlanner(DataFileMetaStore store) {
            this.store = store;
        }

        private void accept(List<ManifestEntry> group) throws IOException {
            // Partition only after the complete global group has been filtered. Providers from
            // one partition may be interleaved with another partition in the group's source order.
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> partitions = groupByPartFiles(group);
            for (Map.Entry<BinaryRow, Map<Integer, List<ManifestEntry>>> partition :
                    partitions.entrySet()) {
                for (Map.Entry<Integer, List<ManifestEntry>> bucket :
                        partition.getValue().entrySet()) {
                    Pair<BinaryRow, Integer> key = Pair.of(partition.getKey(), bucket.getKey());
                    IncrementalBucket target = pending.get(key);
                    if (target == null) {
                        target =
                                new IncrementalBucket(
                                        partition.getKey(),
                                        bucket.getKey(),
                                        bucket.getValue().get(0).totalBuckets(),
                                        pathFactory
                                                .bucketPath(partition.getKey(), bucket.getKey())
                                                .toString());
                        IncrementalBucket spillBucket = target;
                        target.packer =
                                ((DataEvolutionSplitGenerator) splitGenerator)
                                        .newBatchPacker(
                                                INCREMENTAL_PENDING_FILE_LIMIT,
                                                split -> spill(spillBucket, split));
                        pending.put(key, target);
                    }
                    List<DataFileMeta> files =
                            bucket.getValue().stream()
                                    .map(ManifestEntry::file)
                                    .collect(Collectors.toList());
                    RangeHelper<DataFileMeta> ranges =
                            new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
                    for (List<DataFileMeta> range : ranges.mergeOverlappingRanges(files)) {
                        pendingFiles += range.size();
                        target.packer.addRangeGroup(range);
                    }
                    // Bound all partitions together, but only evict complete RowID groups.
                    while (pendingFiles > INCREMENTAL_PENDING_FILE_LIMIT) {
                        Iterator<IncrementalBucket> oldest = pending.values().iterator();
                        IncrementalBucket evicted = oldest.next();
                        oldest.remove();
                        evicted.packer.finish();
                    }
                }
            }
        }

        private void spill(IncrementalBucket bucket, SplitGenerator.SplitGroup group)
                throws IOException {
            pendingFiles -= group.files.size();
            int start = nextFile;
            for (DataFileMeta file : group.files) {
                store.append(file);
                nextFile++;
            }
            splits.add(new SpilledSplit(bucket, start, nextFile - start, group.rawConvertible));
        }

        private void finish() throws IOException {
            for (IncrementalBucket bucket : pending.values()) {
                bucket.packer.finish();
            }
            pending.clear();
        }
    }

    private static final class IncrementalBucket {
        private final BinaryRow partition;
        private final int bucket;
        private final int totalBuckets;
        private final String path;
        private DataEvolutionSplitGenerator.BatchPacker<IOException> packer;

        private IncrementalBucket(BinaryRow partition, int bucket, int totalBuckets, String path) {
            this.partition = partition;
            this.bucket = bucket;
            this.totalBuckets = totalBuckets;
            this.path = path;
        }
    }

    private static final class SpilledSplit {
        private final IncrementalBucket bucket;
        private final int start;
        private final int count;
        private final boolean rawConvertible;

        private SpilledSplit(
                IncrementalBucket bucket, int start, int count, boolean rawConvertible) {
            this.bucket = bucket;
            this.start = start;
            this.count = count;
            this.rawConvertible = rawConvertible;
        }
    }

    private List<DataSplit> generateSplits(
            @Nullable Snapshot snapshot,
            boolean isStreaming,
            SplitGenerator splitGenerator,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> entries) {
        List<DataSplit> splits = new ArrayList<>();
        // Read deletion indexes at once to reduce file IO
        Map<Pair<BinaryRow, Integer>, Map<String, DeletionFile>> deletionFilesMap = null;
        if (!isStreaming) {
            deletionFilesMap =
                    deletionVectors && snapshot != null
                            ? scanDvIndex(snapshot, toPartBuckets(entries))
                            : Collections.emptyMap();
        }
        for (Map.Entry<BinaryRow, Map<Integer, List<ManifestEntry>>> entry : entries.entrySet()) {
            BinaryRow partition = entry.getKey();
            Map<Integer, List<ManifestEntry>> buckets = entry.getValue();
            for (Map.Entry<Integer, List<ManifestEntry>> bucketEntry : buckets.entrySet()) {
                int bucket = bucketEntry.getKey();
                List<DataFileMeta> bucketFiles =
                        bucketEntry.getValue().stream()
                                .map(ManifestEntry::file)
                                .collect(Collectors.toList());
                DataSplit.Builder builder =
                        DataSplit.builder()
                                .withSnapshot(
                                        snapshot == null ? FIRST_SNAPSHOT_ID - 1 : snapshot.id())
                                .withPartition(partition)
                                .withBucket(bucket)
                                .withTotalBuckets(bucketEntry.getValue().get(0).totalBuckets())
                                .isStreaming(isStreaming);
                List<SplitGenerator.SplitGroup> splitGroups;
                if (isStreaming) {
                    if (bucket == BucketMode.POSTPONE_BUCKET) {
                        // files from the same writer must keep their scan order
                        Map<String, List<DataFileMeta>> filesByWriter = new LinkedHashMap<>();
                        for (DataFileMeta file : bucketFiles) {
                            filesByWriter
                                    .computeIfAbsent(
                                            PostponeBucketFileStoreWrite.getWriterPrefix(
                                                    file.fileName()),
                                            ignored -> new ArrayList<>())
                                    .add(file);
                        }
                        splitGroups = new ArrayList<>();
                        for (List<DataFileMeta> files : filesByWriter.values()) {
                            splitGroups.addAll(splitGenerator.splitForStreaming(files));
                        }
                    } else {
                        splitGroups = splitGenerator.splitForStreaming(bucketFiles);
                    }
                } else {
                    splitGroups = splitGenerator.splitForBatch(bucketFiles);
                }

                // Calculate bucketPath once per bucket to avoid repeated computation
                String bucketPath = pathFactory.bucketPath(partition, bucket).toString();
                for (SplitGenerator.SplitGroup splitGroup : splitGroups) {
                    List<DataFileMeta> dataFiles = splitGroup.files;
                    builder.withDataFiles(dataFiles)
                            .rawConvertible(splitGroup.rawConvertible)
                            .withBucketPath(bucketPath);
                    if (deletionVectors && deletionFilesMap != null) {
                        builder.withDataDeletionFiles(
                                getDeletionFiles(
                                        dataFiles,
                                        deletionFilesMap.getOrDefault(
                                                Pair.of(partition, bucket),
                                                Collections.emptyMap())));
                    }
                    splits.add(builder.build());
                }
            }
        }
        return splits;
    }

    @Override
    public List<BinaryRow> partitions() {
        return scan.listPartitions();
    }

    @Override
    public List<PartitionEntry> partitionEntries() {
        return scan.readPartitionEntries();
    }

    @Override
    public List<BucketEntry> bucketEntries() {
        return scan.readBucketEntries();
    }

    @Override
    public Iterator<ManifestEntry> readFileIterator() {
        return scan.readFileIterator();
    }

    private void requireMaterializedChanges() {
        if (incrementalStore == null) {
            return;
        }
        UnsupportedOperationException failure =
                new UnsupportedOperationException(
                        "Incremental metadata planning requires a DE batch ALL scan.");
        // Reject a new operation without invalidating a previously returned plan.
        if (!incrementalRead) {
            incrementalRead = true;
            try {
                incrementalStore.close();
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
        throw failure;
    }

    @Override
    public Plan readChanges() {
        requireMaterializedChanges();
        withMode(ScanMode.DELTA);
        FileStoreScan.Plan plan = scan.plan();

        Map<BinaryRow, Map<Integer, List<ManifestEntry>>> beforeFiles =
                groupByPartFiles(plan.files(FileKind.DELETE));
        Map<BinaryRow, Map<Integer, List<ManifestEntry>>> afterFiles =
                groupByPartFiles(plan.files(FileKind.ADD));
        LazyField<Snapshot> beforeSnapshot =
                new LazyField<>(() -> snapshotManager.snapshot(plan.snapshot().id() - 1));
        return toIncrementalPlan(
                true, beforeSnapshot, beforeFiles, plan.snapshot(), plan.watermark(), afterFiles);
    }

    private Plan toIncrementalPlan(
            boolean isStreaming,
            LazyField<Snapshot> beforeSnapshot,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> beforeFiles,
            @Nullable Snapshot afterSnapshot,
            @Nullable Long afterWatermark,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> afterFiles) {
        List<Split> splits = new ArrayList<>();
        Map<BinaryRow, Set<Integer>> buckets = new HashMap<>();
        beforeFiles.forEach(
                (part, bucketMap) ->
                        buckets.computeIfAbsent(part, k -> new HashSet<>())
                                .addAll(bucketMap.keySet()));
        afterFiles.forEach(
                (part, bucketMap) ->
                        buckets.computeIfAbsent(part, k -> new HashSet<>())
                                .addAll(bucketMap.keySet()));
        // Read deletion indexes at once to reduce file IO
        Map<Pair<BinaryRow, Integer>, Map<String, DeletionFile>> beforeDeletionFilesMap = null;
        Map<Pair<BinaryRow, Integer>, Map<String, DeletionFile>> afterDeletionFilesMap = null;
        if (!isStreaming && deletionVectors) {
            beforeDeletionFilesMap =
                    beforeSnapshot.get() != null
                            ? scanDvIndex(beforeSnapshot.get(), toPartBuckets(beforeFiles))
                            : Collections.emptyMap();
            afterDeletionFilesMap =
                    afterSnapshot != null
                            ? scanDvIndex(afterSnapshot, toPartBuckets(afterFiles))
                            : Collections.emptyMap();
        }

        for (Map.Entry<BinaryRow, Set<Integer>> entry : buckets.entrySet()) {
            BinaryRow part = entry.getKey();
            for (Integer bucket : entry.getValue()) {
                List<ManifestEntry> beforeEntries =
                        beforeFiles
                                .getOrDefault(part, Collections.emptyMap())
                                .getOrDefault(bucket, Collections.emptyList());
                List<ManifestEntry> dataEntries =
                        afterFiles
                                .getOrDefault(part, Collections.emptyMap())
                                .getOrDefault(bucket, Collections.emptyList());

                Integer totalBuckets = null;
                if (!dataEntries.isEmpty()) {
                    totalBuckets = dataEntries.get(0).totalBuckets();
                } else if (!beforeEntries.isEmpty()) {
                    totalBuckets = beforeEntries.get(0).totalBuckets();
                }

                Map<String, DeletionFile> beforeVectors =
                        beforeDeletionFilesMap == null
                                ? Collections.emptyMap()
                                : beforeDeletionFilesMap.getOrDefault(
                                        Pair.of(part, bucket), Collections.emptyMap());
                Map<String, DeletionFile> afterVectors =
                        afterDeletionFilesMap == null
                                ? Collections.emptyMap()
                                : afterDeletionFilesMap.getOrDefault(
                                        Pair.of(part, bucket), Collections.emptyMap());
                // A primary-key diff must read both versions of a shared file when its visible
                // rows changed. Append diffs only read newly added files.
                deduplicate(
                        beforeEntries,
                        dataEntries,
                        file ->
                                tableSchema.primaryKeys().isEmpty()
                                        || sameDeletionVector(
                                                part,
                                                bucket,
                                                beforeVectors.get(file),
                                                afterVectors.get(file)));

                List<DataFileMeta> before =
                        beforeEntries.stream()
                                .map(ManifestEntry::file)
                                .collect(Collectors.toList());
                List<DataFileMeta> after =
                        dataEntries.stream().map(ManifestEntry::file).collect(Collectors.toList());

                List<DeletionFile> beforeDeletionFiles = null;
                if (deletionVectors && beforeDeletionFilesMap != null) {
                    beforeDeletionFiles = getDeletionFiles(before, beforeVectors);
                }

                List<DeletionFile> afterDeletionFiles = null;
                if (deletionVectors && afterDeletionFilesMap != null) {
                    afterDeletionFiles = getDeletionFiles(after, afterVectors);
                }

                IncrementalSplit split =
                        new IncrementalSplit(
                                afterSnapshot.id(),
                                part,
                                bucket,
                                totalBuckets,
                                before,
                                beforeDeletionFiles,
                                after,
                                afterDeletionFiles,
                                isStreaming);

                splits.add(split);
            }
        }

        return new PlanImpl(
                afterWatermark,
                afterSnapshot == null ? null : afterSnapshot.id(),
                afterSnapshot,
                splits);
    }

    @Override
    public Plan readIncrementalDiff(Snapshot before) {
        requireMaterializedChanges();
        withMode(ScanMode.ALL);
        FileStoreScan.Plan plan = planForIncrementalDiff(true);
        Map<BinaryRow, Map<Integer, List<ManifestEntry>>> afterFiles =
                groupByPartFiles(plan.files(FileKind.ADD));
        scan.withSnapshot(before);
        Map<BinaryRow, Map<Integer, List<ManifestEntry>>> beforeFiles =
                groupByPartFiles(planForIncrementalDiff(false).files(FileKind.ADD));
        TimeTravelUtil.checkRescaleBucketForIncrementalDiffQuery(
                tableSchema, before, beforeFiles, plan.snapshot(), afterFiles);
        if (options.dataEvolutionEnabled()) {
            return toDataEvolutionIncrementalPlan(beforeFiles, plan, afterFiles);
        }
        return toIncrementalPlan(
                false,
                new LazyField<>(() -> before),
                beforeFiles,
                plan.snapshot(),
                plan.watermark(),
                afterFiles);
    }

    private FileStoreScan.Plan planForIncrementalDiff(boolean reportMetrics) {
        return options.dataEvolutionEnabled()
                ? ((DataEvolutionFileStoreScan) scan).planForIncrementalDiff(reportMetrics)
                : scan.plan();
    }

    private Plan toDataEvolutionIncrementalPlan(
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> beforeFiles,
            FileStoreScan.Plan afterPlan,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> afterFiles) {
        DataEvolutionFileStoreScan evolutionScan = (DataEvolutionFileStoreScan) scan;
        Map<BinaryRow, Map<Integer, List<ManifestEntry>>> selected = new HashMap<>();
        Map<Pair<BinaryRow, Integer>, RowRangeIndex> changedRanges = new HashMap<>();
        long skippedFiles = 0;
        RangeHelper<ManifestEntry> ranges =
                new RangeHelper<>(entry -> entry.file().nonNullRowIdRange());
        for (Map.Entry<BinaryRow, Map<Integer, List<ManifestEntry>>> part : afterFiles.entrySet()) {
            for (Map.Entry<Integer, List<ManifestEntry>> bucket : part.getValue().entrySet()) {
                Set<ManifestEntry> oldFiles =
                        new HashSet<>(
                                beforeFiles
                                        .getOrDefault(part.getKey(), Collections.emptyMap())
                                        .getOrDefault(bucket.getKey(), Collections.emptyList()));
                List<Range> addedRanges = new ArrayList<>();
                List<ManifestEntry> dependencies = new ArrayList<>();
                for (List<ManifestEntry> group : ranges.mergeOverlappingRanges(bucket.getValue())) {
                    int firstAddedRange = addedRanges.size();
                    boolean changed = false;
                    for (ManifestEntry entry : group) {
                        if (!oldFiles.contains(entry)
                                && evolutionScan.matchesIncrementalDiffFile(entry)) {
                            changed = true;
                            Range range = entry.file().nonNullRowIdRange();
                            if (rowRangeIndex == null) {
                                addedRanges.add(range);
                            } else {
                                addedRanges.addAll(
                                        rowRangeIndex.intersectedRanges(range.from, range.to));
                            }
                        }
                    }
                    if (!changed) {
                        continue;
                    }
                    if (firstAddedRange == addedRanges.size()
                            || !evolutionScan.matchesIncrementalDiffStats(group)) {
                        skippedFiles += group.size();
                        addedRanges.subList(firstAddedRange, addedRanges.size()).clear();
                    } else {
                        dependencies.addAll(evolutionScan.pruneIncrementalDiffDependencies(group));
                    }
                }
                if (!dependencies.isEmpty()) {
                    selected.computeIfAbsent(part.getKey(), ignored -> new HashMap<>())
                            .put(bucket.getKey(), dependencies);
                    changedRanges.put(
                            Pair.of(part.getKey(), bucket.getKey()),
                            RowRangeIndex.create(addedRanges));
                }
            }
        }
        List<Split> splits = new ArrayList<>();
        long resultedFiles = 0;
        for (DataSplit split :
                generateSplits(afterPlan.snapshot(), false, splitGenerator, selected)) {
            List<Range> splitRanges =
                    Range.sortAndMergeOverlap(
                            split.dataFiles().stream()
                                    .map(DataFileMeta::nonNullRowIdRange)
                                    .collect(Collectors.toList()));
            RowRangeIndex changed = changedRanges.get(Pair.of(split.partition(), split.bucket()));
            List<Range> selectedRanges = new ArrayList<>();
            for (Range splitRange : splitRanges) {
                selectedRanges.addAll(changed.intersectedRanges(splitRange.from, splitRange.to));
            }
            if (!selectedRanges.isEmpty()) {
                splits.add(new IndexedSplit(split, selectedRanges, null));
                resultedFiles += split.dataFiles().size();
            }
        }
        evolutionScan.reportIncrementalDiffFileCounts(skippedFiles, resultedFiles);
        return new PlanImpl(
                afterPlan.watermark(), afterPlan.snapshot().id(), afterPlan.snapshot(), splits);
    }

    private RecordComparator partitionComparator() {
        if (lazyPartitionComparator == null) {
            lazyPartitionComparator =
                    CodeGenUtils.newRecordComparator(
                            tableSchema.logicalPartitionType().getFieldTypes());
        }
        return lazyPartitionComparator;
    }

    private List<DeletionFile> getDeletionFiles(
            List<DataFileMeta> dataFiles, Map<String, DeletionFile> deletionFilesMap) {
        List<DeletionFile> deletionFiles = new ArrayList<>(dataFiles.size());
        dataFiles.stream()
                .map(DataFileMeta::fileName)
                .map(f -> deletionFilesMap == null ? null : deletionFilesMap.get(f))
                .forEach(deletionFiles::add);
        return deletionFiles;
    }

    private Set<Pair<BinaryRow, Integer>> toPartBuckets(
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> entries) {
        return entries.entrySet().stream()
                .flatMap(
                        e ->
                                e.getValue().keySet().stream()
                                        .map(bucket -> Pair.of(e.getKey(), bucket)))
                .collect(Collectors.toSet());
    }

    private Map<Pair<BinaryRow, Integer>, Map<String, DeletionFile>> scanDvIndex(
            @Nullable Snapshot snapshot, Set<Pair<BinaryRow, Integer>> buckets) {
        if (snapshot == null || snapshot.indexManifest() == null || buckets.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Pair<BinaryRow, Integer>, Map<String, DeletionFile>> result = new HashMap<>();
        Path indexManifestPath = indexFileHandler.indexManifestFilePath(snapshot.indexManifest());
        Set<Pair<BinaryRow, Integer>> remainingBuckets = new HashSet<>(buckets);

        // 1. read from cache
        if (dvMetaCache != null) {
            Iterator<Pair<BinaryRow, Integer>> iterator = remainingBuckets.iterator();
            while (iterator.hasNext()) {
                Pair<BinaryRow, Integer> next = iterator.next();
                BinaryRow partition = next.getLeft();
                int bucket = next.getRight();
                Map<String, DeletionFile> fromCache =
                        dvMetaCache.read(indexManifestPath, partition, bucket);
                if (fromCache != null) {
                    result.put(next, fromCache);
                    iterator.remove();
                    if (dvMetaCacheMetrics != null) {
                        dvMetaCacheMetrics.increaseHitObject();
                    }
                } else {
                    if (dvMetaCacheMetrics != null) {
                        dvMetaCacheMetrics.increaseMissedObject();
                    }
                }
            }
        }
        if (remainingBuckets.isEmpty()) {
            return result;
        }

        // 2. read from file system
        Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> partitionFileMetas =
                dvMetaCache == null
                        ? indexFileHandler.scanBuckets(
                                snapshot, DELETION_VECTORS_INDEX, remainingBuckets)
                        : indexFileHandler.scan(
                                snapshot,
                                DELETION_VECTORS_INDEX,
                                remainingBuckets.stream()
                                        .map(Pair::getLeft)
                                        .collect(Collectors.toSet()));
        partitionFileMetas.forEach(
                (entry, indexFileMetas) -> {
                    Pair<BinaryRow, Integer> partitionBucket = entry;
                    if (remainingBuckets.contains(entry)) {
                        Map<String, DeletionFile> deletionFiles =
                                indexFileHandler
                                        .dvIndex(
                                                partitionBucket.getLeft(),
                                                partitionBucket.getRight())
                                        .toDeletionFiles(indexFileMetas);
                        result.put(partitionBucket, deletionFiles);
                        if (dvMetaCache != null) {
                            dvMetaCache.put(
                                    indexManifestPath,
                                    partitionBucket.getLeft(),
                                    partitionBucket.getRight(),
                                    deletionFiles);
                        }
                    } else if (dvMetaCache != null) {
                        dvMetaCache.putLazy(
                                indexManifestPath,
                                partitionBucket.getLeft(),
                                partitionBucket.getRight(),
                                deletionFileNumber(indexFileMetas),
                                () ->
                                        indexFileHandler
                                                .dvIndex(
                                                        partitionBucket.getLeft(),
                                                        partitionBucket.getRight())
                                                .toDeletionFiles(indexFileMetas));
                    }
                });
        return result;
    }

    private int deletionFileNumber(List<IndexFileMeta> fileMetas) {
        int count = 0;
        for (IndexFileMeta indexFile : fileMetas) {
            LinkedHashMap<String, DeletionVectorMeta> dvRanges = indexFile.dvRanges();
            if (dvRanges != null) {
                count += dvRanges.size();
            }
        }
        return count;
    }

    /**
     * A changed deletion vector rewrites every vector of its bucket into a new index file, so
     * different descriptors may still hold the same bitmap.
     */
    private boolean sameDeletionVector(
            BinaryRow partition,
            int bucket,
            @Nullable DeletionFile before,
            @Nullable DeletionFile after) {
        if (Objects.equals(before, after)) {
            return true;
        }
        if (before == null
                || after == null
                || (before.cardinality() != null
                        && after.cardinality() != null
                        && !before.cardinality().equals(after.cardinality()))) {
            return false;
        }
        DeletionVectorsIndexFile dvIndex = indexFileHandler.dvIndex(partition, bucket);
        return dvIndex.readDeletionVector(before).equals(dvIndex.readDeletionVector(after));
    }

    /**
     * Remove unchanged entries common to both lists using HashSet for O(n+m) complexity instead of
     * O(n*m) with List.remove().
     */
    private static void deduplicate(
            List<ManifestEntry> beforeEntries,
            List<ManifestEntry> dataEntries,
            Filter<String> unchangedFile) {
        Set<ManifestEntry> afterSet = new HashSet<>(dataEntries);
        Set<ManifestEntry> commonEntries = new HashSet<>();
        beforeEntries.removeIf(
                entry -> {
                    if (afterSet.contains(entry) && unchangedFile.test(entry.file().fileName())) {
                        commonEntries.add(entry);
                        return true;
                    }
                    return false;
                });
        dataEntries.removeAll(commonEntries);
    }
}
