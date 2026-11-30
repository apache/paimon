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

package org.apache.paimon.append.dataevolution;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.append.dataevolution.DataEvolutionBlobCompactTask.AnchorDeletionFile;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactRangePlanner.RangeBatch;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactRangePlanner.RangeBatchIterator;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.ManifestsReader;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;

import javax.annotation.Nullable;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongFunction;
import java.util.stream.Collectors;

import static java.util.Comparator.comparingLong;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.table.BucketMode.UNAWARE_BUCKET;
import static org.apache.paimon.types.BlobType.isBlobFileField;
import static org.apache.paimon.types.VectorType.fieldsInVectorFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.DataEvolutionUtils.checkContiguousRowRange;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Compact coordinator to compact data evolution table. */
public class DataEvolutionCompactCoordinator {

    private static final int BLOB_COMPACT_MIN_FILE_NUM = 2;
    private static final long MIN_RECLAIMED_BLOB_ESTIMATED_SIZE = 4L * 1024 * 1024;
    private static final long BLOB_META_BYTES_PER_ROW = 16L;
    private final CompactScanner scanner;
    private final CompactPlanner planner;
    private long maxPlannedSize = Long.MAX_VALUE;
    private long plannedSize = 0L;
    private boolean stoppedMidBatch = false;

    public DataEvolutionCompactCoordinator(
            FileStoreTable table, boolean compactBlob, boolean compactVector, Snapshot snapshot) {
        this(table, null, compactBlob, compactVector, snapshot);
    }

    public DataEvolutionCompactCoordinator(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            boolean compactBlob,
            boolean compactVector,
            Snapshot snapshot) {
        this(
                table,
                partitionPredicate,
                compactBlob,
                compactVector,
                snapshot,
                DataEvolutionCompactRangePlanner.CANDIDATE_FILES_PER_BATCH);
    }

    @VisibleForTesting
    public DataEvolutionCompactCoordinator(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            boolean compactBlob,
            boolean compactVector,
            Snapshot snapshot,
            int candidateFilesPerBatch) {
        CoreOptions options = table.coreOptions();
        validateOptions(options);

        long targetFileSize = options.targetFileSize(false);
        long largeFileThreshold =
                options.dataEvolutionCompactionSplitLargeFiles()
                        ? largeFileThreshold(
                                targetFileSize, options.dataEvolutionCompactionLargeFileRatio())
                        : Long.MAX_VALUE;
        long openFileCost = options.splitOpenFileCost();
        long compactMinFileNum = options.compactionMinFileNum();
        Set<String> blobInlineFields = options.blobInlineField();
        LongFunction<RowType> schemaFetcher =
                schemaId -> table.schemaManager().schema(schemaId).logicalRowType();
        Set<Integer> currentBlobFieldIds =
                compactBlob
                        ? table.rowType().getFields().stream()
                                .filter(
                                        field ->
                                                isBlobFileField(field.type())
                                                        && !blobInlineFields.contains(field.name()))
                                .map(DataField::id)
                                .collect(Collectors.toSet())
                        : null;
        Set<Integer> currentVectorFieldIds =
                compactVector
                        ? DataEvolutionVectorCompactTask.fieldIds(
                                fieldsInVectorFile(table.rowType(), options.withVectorFormat()))
                        : null;
        boolean removeDeletedBlobPayloads =
                compactBlob
                        && options.deletionVectorsEnabled()
                        && options.blobCompactionRemoveDeletedPayloads();
        Map<BinaryRow, Map<String, DeletionFile>> deletionFilesByPartition =
                removeDeletedBlobPayloads
                        ? scanDeletionFiles(
                                table.store().newIndexFileHandler(), snapshot, partitionPredicate)
                        : Collections.emptyMap();
        double blobDeletionRatio = options.blobCompactionDeleteRatioThreshold();
        DataEvolutionCompactRangePlanner.CandidateOptions candidateOptions =
                new DataEvolutionCompactRangePlanner.CandidateOptions(
                        compactBlob,
                        compactVector,
                        largeFileThreshold,
                        targetFileSize,
                        options.blobTargetFileSize(),
                        openFileCost,
                        compactMinFileNum,
                        schemaFetcher,
                        currentBlobFieldIds,
                        deletionFilesByPartition,
                        blobDeletionRatio);

        this.scanner =
                new CompactScanner(
                        table.newSnapshotReader().withPartitionFilter(partitionPredicate),
                        table.store().newScan().withPartitionFilter(partitionPredicate).dropStats(),
                        table.store().manifestFileFactory(),
                        snapshot,
                        candidateOptions,
                        candidateFilesPerBatch);
        DataEvolutionIncrementalCompactPlanner incrementalPlanner = null;
        if (options.dataEvolutionCompactionIncrementalEnabled()) {
            DataEvolutionCompactProjection projection = new DataEvolutionCompactProjection(table);
            incrementalPlanner =
                    new DataEvolutionIncrementalCompactPlanner(
                            options,
                            projection::currentFields,
                            file -> !isBlobFile(file.fileName()),
                            projection::canRewrite);
        }
        this.planner =
                new CompactPlanner(
                        compactBlob,
                        compactVector,
                        options.dataEvolutionCompactionSplitLargeFiles(),
                        largeFileThreshold,
                        targetFileSize,
                        options.blobTargetFileSize(),
                        openFileCost,
                        compactMinFileNum,
                        schemaFetcher,
                        currentBlobFieldIds,
                        options.vectorTargetFileSize(),
                        currentVectorFieldIds,
                        incrementalPlanner,
                        deletionFilesByPartition,
                        blobDeletionRatio,
                        table.fileIO());
    }

    private static Map<BinaryRow, Map<String, DeletionFile>> scanDeletionFiles(
            IndexFileHandler indexFileHandler,
            Snapshot snapshot,
            @Nullable PartitionPredicate partitionPredicate) {
        Map<BinaryRow, Map<String, DeletionFile>> result = new HashMap<>();
        for (IndexManifestEntry entry :
                indexFileHandler.scan(
                        snapshot,
                        candidate ->
                                candidate.indexFile().indexType().equals(DELETION_VECTORS_INDEX)
                                        && (partitionPredicate == null
                                                || partitionPredicate.test(
                                                        candidate.partition())))) {
            BinaryRow partition = entry.partition();
            checkArgument(
                    entry.bucket() == UNAWARE_BUCKET,
                    "Data evolution compaction deletion vectors only support unaware-bucket tables.");
            Map<String, DeletionFile> files =
                    indexFileHandler
                            .dvIndex(partition, UNAWARE_BUCKET)
                            .toDeletionFiles(Collections.singletonList(entry.indexFile()));
            for (Map.Entry<String, DeletionFile> file : files.entrySet()) {
                DeletionFile deletionFile = file.getValue();
                if (deletionFile.cardinality() != null && deletionFile.cardinality() == 0L) {
                    continue;
                }
                Map<String, DeletionFile> partitionFiles =
                        result.computeIfAbsent(partition, ignored -> new HashMap<>());
                checkState(
                        partitionFiles.put(file.getKey(), deletionFile) == null,
                        "Duplicate deletion vector for data file '%s'.",
                        file.getKey());
            }
        }
        return result;
    }

    static long largeFileThreshold(long targetFileSize, double ratio) {
        // Preserve decimal boundaries and saturate thresholds beyond the largest possible file.
        return BigDecimal.valueOf(targetFileSize)
                .multiply(BigDecimal.valueOf(ratio))
                .min(BigDecimal.valueOf(Long.MAX_VALUE))
                .longValue();
    }

    public static void validateOptions(CoreOptions options) {
        checkArgument(
                !options.dataEvolutionCompactionRewriteRowIds(),
                "Option '%s=true' is no longer supported. Data evolution compaction preserves "
                        + "row IDs and logical deletions. Use the 'materialize_deletion_vectors' "
                        + "procedure to apply deletion vectors to the latest table state and "
                        + "assign new row IDs.",
                CoreOptions.DATA_EVOLUTION_COMPACTION_REWRITE_ROW_IDS.key());
    }

    /** Prevents this run from repeatedly compacting bins containing only its own normal outputs. */
    public DataEvolutionCompactCoordinator withCompletedNormalFiles(Set<String> fileNames) {
        planner.completedNormalFiles = checkNotNull(fileNames);
        return this;
    }

    /**
     * Prevents this run from repeatedly compacting vector-store groups containing only its own
     * vector outputs. Size-based selection alone cannot guarantee this, because formats roll files
     * by estimated size.
     */
    public DataEvolutionCompactCoordinator withCompletedVectorFiles(Set<String> fileNames) {
        planner.withCompletedVectorFiles(fileNames);
        return this;
    }

    /**
     * Stops planning after completing the atomic compaction bin whose emitted tasks reach {@code
     * maxPlannedSize} bytes (measured as {@code fileSize + openFileCost} per input file).
     */
    public DataEvolutionCompactCoordinator withMaxPlannedSize(long maxPlannedSize) {
        checkArgument(maxPlannedSize > 0L, "Max planned size must be positive.");
        this.maxPlannedSize = maxPlannedSize;
        return this;
    }

    public boolean isBudgetReached() {
        return maxPlannedSize != Long.MAX_VALUE && plannedSize >= maxPlannedSize;
    }

    public List<DataEvolutionCompactTask> plan() {
        checkState(
                !stoppedMidBatch && !isBudgetReached(),
                "Cannot continue scanning after reaching maxPlannedSize.");
        // scan files in snapshot
        List<ManifestEntry> entries = scanner.scan();
        if (!entries.isEmpty()) {
            // do plan compact tasks
            long remainingBudget =
                    maxPlannedSize == Long.MAX_VALUE
                            ? Long.MAX_VALUE
                            : Math.max(1L, maxPlannedSize - plannedSize);
            CompactPlanResult result = planner.compactPlanWithBudget(entries, remainingBudget);
            plannedSize = saturatedAdd(plannedSize, result.plannedSize);
            stoppedMidBatch = result.hasUnprocessed;
            return result.tasks;
        }

        return Collections.emptyList();
    }

    public Snapshot snapshot() {
        return scanner.snapshot();
    }

    /** Returns the known scan-completion state without scanning additional manifest groups. */
    public boolean isScanFinished() {
        return !stoppedMidBatch && scanner.rangeBatches.isScanFinished();
    }

    static long minReclaimedBlobEstimatedSize(long rowCount, long blobTargetFileSize) {
        long minBase = Math.min(MIN_RECLAIMED_BLOB_ESTIMATED_SIZE, blobTargetFileSize / 4L);
        return Math.max(minBase, blobMetaIndexBytes(rowCount));
    }

    static boolean needsDvReclaim(
            long rowCount, long purged, long currentDeleted, double blobDeletionRatio) {
        long liveBefore = rowCount - purged;
        long newDeleted = currentDeleted - purged;
        return liveBefore > 0L
                && newDeleted > 0L
                && (double) newDeleted / (double) liveBefore >= blobDeletionRatio;
    }

    static BlobReclaimInfo blobReclaimInfoForCount(
            DataFileMeta blobFile,
            long currentDeleted,
            long blobTargetFileSize,
            double blobDeletionRatio) {
        long rowCount = blobFile.rowCount();
        long purged = Math.max(0L, Math.min(blobFile.deleteRowCount().orElse(0L), rowCount));
        long effectiveFileSize =
                purged > 0L
                        ? Math.max(
                                blobFile.fileSize(),
                                minReclaimedBlobEstimatedSize(rowCount, blobTargetFileSize))
                        : blobFile.fileSize();
        if (purged >= rowCount) {
            return new BlobReclaimInfo(false, effectiveFileSize, purged);
        }
        if (!needsDvReclaim(rowCount, purged, currentDeleted, blobDeletionRatio)) {
            return new BlobReclaimInfo(false, effectiveFileSize, currentDeleted);
        }
        long liveBefore = rowCount - purged;
        long newDeleted = currentDeleted - purged;
        double remainingFraction = Math.max(0.0d, 1.0d - (double) newDeleted / (double) liveBefore);
        long estimatedSize =
                Math.max(
                        Math.round(blobFile.fileSize() * remainingFraction),
                        minReclaimedBlobEstimatedSize(rowCount, blobTargetFileSize));
        return new BlobReclaimInfo(true, estimatedSize, currentDeleted);
    }

    static void addFileGroupsToCompact(
            List<List<DataFileMeta>> result,
            List<List<DataFileMeta>> continuousOrOverlapFiles,
            Map<DataFileMeta, BlobReclaimInfo> reclaimInfoByFile,
            long blobTargetFileSize) {
        if (continuousOrOverlapFiles.isEmpty()) {
            return;
        }
        int compactFileCount = continuousOrOverlapFiles.stream().mapToInt(List::size).sum();
        boolean hasAnyDvReclaim =
                continuousOrOverlapFiles.stream()
                        .flatMap(List::stream)
                        .anyMatch(file -> reclaimInfoByFile.get(file).needsReclaim);
        if (compactFileCount < BLOB_COMPACT_MIN_FILE_NUM && !hasAnyDvReclaim) {
            return;
        }

        List<DataFileMeta> taskFiles = new ArrayList<>();
        long taskFileSize = 0L;
        boolean taskHasDvReclaim = false;
        for (List<DataFileMeta> fileGroup : continuousOrOverlapFiles) {
            if (fileGroup.size() == 1) {
                DataFileMeta file = fileGroup.get(0);
                BlobReclaimInfo info = reclaimInfoByFile.get(file);
                if (!info.needsReclaim && info.estimatedSize >= blobTargetFileSize) {
                    if (shouldEmitBlobTask(taskFiles, taskHasDvReclaim)) {
                        result.add(taskFiles);
                    }
                    taskFiles = new ArrayList<>();
                    taskFileSize = 0L;
                    taskHasDvReclaim = false;
                    continue;
                }
                if (info.needsReclaim && info.estimatedSize >= blobTargetFileSize) {
                    if (shouldEmitBlobTask(taskFiles, taskHasDvReclaim)) {
                        result.add(taskFiles);
                    }
                    result.add(Collections.singletonList(file));
                    taskFiles = new ArrayList<>();
                    taskFileSize = 0L;
                    taskHasDvReclaim = false;
                    continue;
                }
                if (info.needsReclaim
                        && !taskFiles.isEmpty()
                        && !taskHasDvReclaim
                        && taskFileSize + info.estimatedSize > blobTargetFileSize) {
                    if (shouldEmitBlobTask(taskFiles, taskHasDvReclaim)) {
                        result.add(taskFiles);
                    }
                    taskFiles = new ArrayList<>();
                    taskFileSize = 0L;
                    taskHasDvReclaim = false;
                } else if (!info.needsReclaim
                        && taskHasDvReclaim
                        && taskFileSize + info.estimatedSize > blobTargetFileSize) {
                    if (shouldEmitBlobTask(taskFiles, taskHasDvReclaim)) {
                        result.add(taskFiles);
                    }
                    taskFiles = new ArrayList<>();
                    taskFileSize = 0L;
                    taskHasDvReclaim = false;
                }
                taskFiles.add(file);
                taskFileSize += info.estimatedSize;
                taskHasDvReclaim |= info.needsReclaim;
            } else {
                long groupEstimatedSize = 0L;
                boolean groupHasDvReclaim = false;
                for (DataFileMeta file : fileGroup) {
                    BlobReclaimInfo info = reclaimInfoByFile.get(file);
                    groupEstimatedSize += info.estimatedSize;
                    groupHasDvReclaim |= info.needsReclaim;
                }
                if ((taskHasDvReclaim || groupHasDvReclaim)
                        && !taskFiles.isEmpty()
                        && taskFileSize + groupEstimatedSize > blobTargetFileSize) {
                    if (shouldEmitBlobTask(taskFiles, taskHasDvReclaim)) {
                        result.add(taskFiles);
                    }
                    taskFiles = new ArrayList<>();
                    taskFileSize = 0L;
                    taskHasDvReclaim = false;
                }
                taskFiles.addAll(fileGroup);
                taskFileSize += groupEstimatedSize;
                taskHasDvReclaim |= groupHasDvReclaim;
            }

            if (taskFileSize >= blobTargetFileSize
                    && shouldEmitBlobTask(taskFiles, taskHasDvReclaim)) {
                result.add(taskFiles);
                taskFiles = new ArrayList<>();
                taskFileSize = 0L;
                taskHasDvReclaim = false;
            }
        }

        if (shouldEmitBlobTask(taskFiles, taskHasDvReclaim)) {
            result.add(taskFiles);
        }
    }

    private static boolean shouldEmitBlobTask(
            List<DataFileMeta> taskFiles, boolean taskHasDvReclaim) {
        return taskFiles.size() >= BLOB_COMPACT_MIN_FILE_NUM
                || (taskHasDvReclaim && !taskFiles.isEmpty());
    }

    private static long blobMetaIndexBytes(long rowCount) {
        return rowCount >= Long.MAX_VALUE / BLOB_META_BYTES_PER_ROW
                ? Long.MAX_VALUE
                : rowCount * BLOB_META_BYTES_PER_ROW;
    }

    private static long saturatedAdd(long a, long b) {
        long sum = a + b;
        return sum < 0L ? Long.MAX_VALUE : sum;
    }

    /** Scanner to generate sorted ManifestEntries. */
    static class CompactScanner {

        private final FileStoreScan scan;
        private final Snapshot snapshot;
        private final RangeBatchIterator rangeBatches;
        private boolean nonEmptyResultReturned;
        private boolean emptyResultReturned;

        private CompactScanner(
                SnapshotReader snapshotReader,
                FileStoreScan scan,
                ManifestFile.Factory manifestFileFactory,
                Snapshot snapshot,
                DataEvolutionCompactRangePlanner.CandidateOptions candidateOptions,
                int candidateFilesPerBatch) {
            this.scan = scan;
            this.snapshot = snapshot;

            ManifestsReader manifestsReader = snapshotReader.manifestsReader();
            List<ManifestFileMeta> manifestFileMetas =
                    manifestsReader.read(this.snapshot, ScanMode.ALL).filteredManifests;
            this.rangeBatches =
                    new DataEvolutionCompactRangePlanner(
                                    manifestFileFactory.create(),
                                    manifestsReader.partitionFilter(),
                                    candidateFilesPerBatch,
                                    candidateOptions)
                            .plan(manifestFileMetas);
        }

        List<ManifestEntry> scan() {
            RangeBatch rangeBatch = rangeBatches.hasNext() ? rangeBatches.next() : null;
            if (rangeBatch == null) {
                if (!nonEmptyResultReturned && !emptyResultReturned) {
                    emptyResultReturned = true;
                    return Collections.emptyList();
                }
                throw new EndOfScanException();
            }

            List<ManifestEntry> result = new ArrayList<>(rangeBatch.fileCount());
            scan.withRowRanges(rangeBatch.toRanges());
            scan.readFileIterator(rangeBatch.manifestFiles()).forEachRemaining(result::add);
            if (result.isEmpty()) {
                if (!nonEmptyResultReturned && !emptyResultReturned) {
                    emptyResultReturned = true;
                    return result;
                }
                throw new EndOfScanException();
            }
            nonEmptyResultReturned = true;
            return result;
        }

        Snapshot snapshot() {
            return snapshot;
        }
    }

    /** Generate compaction tasks. */
    static class CompactPlanner {

        private final boolean compactBlob;
        private final boolean compactVector;
        private final boolean splitLargeFiles;
        private final long largeFileThreshold;
        private final long targetFileSize;
        private final long blobTargetFileSize;
        private final long openFileCost;
        private final long compactMinFileNum;
        private final LongFunction<RowType> schemaFetcher;
        @Nullable private final Set<Integer> currentBlobFieldIds;
        private final long vectorTargetFileSize;
        @Nullable private final Set<Integer> currentVectorFieldIds;
        private Set<String> completedNormalFiles = Collections.emptySet();
        private Set<String> completedVectorFiles = Collections.emptySet();
        @Nullable private final DataEvolutionIncrementalCompactPlanner incrementalPlanner;
        private final Map<BinaryRow, Map<String, DeletionFile>> deletionFilesByPartition;
        private final double blobDeletionRatio;
        @Nullable private final FileIO fileIO;

        CompactPlanner(
                boolean compactBlob,
                boolean compactVector,
                boolean splitLargeFiles,
                long largeFileThreshold,
                long targetFileSize,
                long blobTargetFileSize,
                long openFileCost,
                long compactMinFileNum,
                LongFunction<RowType> schemaFetcher,
                @Nullable Set<Integer> currentBlobFieldIds,
                long vectorTargetFileSize,
                @Nullable Set<Integer> currentVectorFieldIds,
                @Nullable DataEvolutionIncrementalCompactPlanner incrementalPlanner) {
            this(
                    compactBlob,
                    compactVector,
                    splitLargeFiles,
                    largeFileThreshold,
                    targetFileSize,
                    blobTargetFileSize,
                    openFileCost,
                    compactMinFileNum,
                    schemaFetcher,
                    currentBlobFieldIds,
                    vectorTargetFileSize,
                    currentVectorFieldIds,
                    incrementalPlanner,
                    Collections.emptyMap(),
                    1.0d,
                    null);
        }

        CompactPlanner(
                boolean compactBlob,
                boolean compactVector,
                boolean splitLargeFiles,
                long largeFileThreshold,
                long targetFileSize,
                long blobTargetFileSize,
                long openFileCost,
                long compactMinFileNum,
                LongFunction<RowType> schemaFetcher,
                @Nullable Set<Integer> currentBlobFieldIds,
                long vectorTargetFileSize,
                @Nullable Set<Integer> currentVectorFieldIds,
                @Nullable DataEvolutionIncrementalCompactPlanner incrementalPlanner,
                Map<BinaryRow, Map<String, DeletionFile>> deletionFilesByPartition,
                double blobDeletionRatio,
                @Nullable FileIO fileIO) {
            this.compactBlob = compactBlob;
            this.compactVector = compactVector;
            this.splitLargeFiles = splitLargeFiles;
            this.largeFileThreshold = largeFileThreshold;
            this.targetFileSize = targetFileSize;
            this.blobTargetFileSize = blobTargetFileSize;
            this.openFileCost = openFileCost;
            this.compactMinFileNum = compactMinFileNum;
            Map<Long, RowType> schemaCache = new HashMap<>();
            this.schemaFetcher =
                    schemaId -> schemaCache.computeIfAbsent(schemaId, schemaFetcher::apply);
            this.currentBlobFieldIds = currentBlobFieldIds;
            this.vectorTargetFileSize = vectorTargetFileSize;
            this.currentVectorFieldIds = currentVectorFieldIds;
            this.incrementalPlanner = incrementalPlanner;
            this.deletionFilesByPartition =
                    deletionFilesByPartition == null
                            ? Collections.emptyMap()
                            : deletionFilesByPartition;
            this.blobDeletionRatio = blobDeletionRatio;
            this.fileIO = fileIO;
        }

        CompactPlanner withCompletedVectorFiles(Set<String> fileNames) {
            this.completedVectorFiles = checkNotNull(fileNames);
            return this;
        }

        List<DataEvolutionCompactTask> compactPlan(List<ManifestEntry> input) {
            return compactPlanWithBudget(input, Long.MAX_VALUE).tasks;
        }

        CompactPlanResult compactPlanWithBudget(List<ManifestEntry> input, long maxPlannedSize) {
            List<DataEvolutionCompactTask> tasks = new ArrayList<>();
            long plannedBytes = 0L;
            Map<BinaryRow, List<DataFileMeta>> partitionedFiles = new LinkedHashMap<>();
            for (ManifestEntry entry : input) {
                partitionedFiles
                        .computeIfAbsent(entry.partition(), k -> new ArrayList<>())
                        .add(entry.file());
            }

            List<Map.Entry<BinaryRow, List<DataFileMeta>>> partitionList =
                    new ArrayList<>(partitionedFiles.entrySet());
            for (int partIdx = 0; partIdx < partitionList.size(); partIdx++) {
                Map.Entry<BinaryRow, List<DataFileMeta>> partitionFiles =
                        partitionList.get(partIdx);
                boolean hasMorePartitions = partIdx + 1 < partitionList.size();
                BinaryRow partition = partitionFiles.getKey();
                List<DataFileMeta> files = partitionFiles.getValue();
                Map<String, DeletionFile> partitionDeletionFiles =
                        deletionFilesByPartition.getOrDefault(partition, Collections.emptyMap());
                List<DataFileMeta> dataFiles = new ArrayList<>();
                List<DataFileMeta> blobFiles = new ArrayList<>();
                List<DataFileMeta> vectorStoreFiles = new ArrayList<>();
                TreeMap<Long, DataFileMeta> treeMap = new TreeMap<>();
                Map<DataFileMeta, List<DataFileMeta>> dataFileToBlobFiles = new HashMap<>();
                Map<DataFileMeta, List<DataFileMeta>> dataFileToVectorStoreFiles = new HashMap<>();
                for (DataFileMeta file : files) {
                    if (isBlobFile(file.fileName())) {
                        blobFiles.add(file);
                    } else if (isVectorStoreFile(file.fileName())) {
                        vectorStoreFiles.add(file);
                    } else {
                        treeMap.put(file.nonNullFirstRowId(), file);
                        dataFiles.add(file);
                    }
                }

                // Populate all partition anchor DVs upfront so blob files spanning adjacent normal
                // files can see every overlapping anchor DV even when normal files are not merged.
                TreeMap<Long, AnchorDeletionFile> partitionAnchorDvs = new TreeMap<>();
                if (!partitionDeletionFiles.isEmpty()) {
                    RangeHelper<DataFileMeta> anchorRangeHelper =
                            new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
                    for (List<DataFileMeta> fileGroup :
                            anchorRangeHelper.mergeOverlappingRanges(dataFiles)) {
                        checkArgument(
                                anchorRangeHelper.areAllRangesSame(fileGroup),
                                "Data files %s should be all row id ranges same.",
                                dataFiles);
                        DataFileMeta anchor = retrieveAnchorFile(fileGroup, file -> file);
                        DeletionFile deletionFile = partitionDeletionFiles.get(anchor.fileName());
                        if (deletionFile != null) {
                            Range groupRange = anchor.nonNullRowIdRange();
                            partitionAnchorDvs.put(
                                    groupRange.from,
                                    new AnchorDeletionFile(groupRange, deletionFile));
                        }
                    }
                }

                // Retained dedicated files constrain normal output boundaries even when their
                // own compaction is disabled.
                associateDedicatedFiles(blobFiles, treeMap, dataFileToBlobFiles);
                associateDedicatedFiles(vectorStoreFiles, treeMap, dataFileToVectorStoreFiles);

                RangeHelper<DataFileMeta> continuousDataRangeHelper =
                        new RangeHelper<>(
                                f ->
                                        new Range(
                                                f.nonNullFirstRowId(),
                                                // merge adjacent files
                                                f.nonNullFirstRowId() + f.rowCount()));

                List<List<DataFileMeta>> continuousRanges =
                        continuousDataRangeHelper.mergeOverlappingRanges(dataFiles);
                for (int rangeIdx = 0; rangeIdx < continuousRanges.size(); rangeIdx++) {
                    List<DataFileMeta> continuousDataFiles = continuousRanges.get(rangeIdx);
                    boolean hasMoreRanges = rangeIdx + 1 < continuousRanges.size();
                    RangeHelper<DataFileMeta> logicalRangeHelper =
                            new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
                    List<List<DataFileMeta>> groupedFiles =
                            logicalRangeHelper.mergeOverlappingRanges(continuousDataFiles);

                    CompactBin compactBin = new CompactBin(targetFileSize);
                    for (int groupIdx = 0; groupIdx < groupedFiles.size(); groupIdx++) {
                        List<DataFileMeta> fileGroup = groupedFiles.get(groupIdx);
                        boolean hasMoreGroups = groupIdx + 1 < groupedFiles.size();
                        checkArgument(
                                logicalRangeHelper.areAllRangesSame(fileGroup),
                                "Data files %s should be all row id ranges same.",
                                continuousDataFiles);
                        long groupWeight = groupWeight(fileGroup);
                        if (incrementalPlanner != null && fileGroup.size() > 1) {
                            plannedBytes =
                                    addPlannedTasks(
                                            tasks,
                                            triggerTask(
                                                    compactBin.drain(),
                                                    partition,
                                                    dataFileToBlobFiles,
                                                    dataFileToVectorStoreFiles,
                                                    partitionAnchorDvs),
                                            plannedBytes);
                            if (reachedBudget(plannedBytes, maxPlannedSize)) {
                                return new CompactPlanResult(tasks, plannedBytes, true);
                            }
                            // Retained normal versions forbid merging this range with its
                            // neighbours.
                            plannedBytes =
                                    addPlannedTasks(
                                            tasks,
                                            triggerTask(
                                                    compactBin(fileGroup, groupWeight),
                                                    partition,
                                                    dataFileToBlobFiles,
                                                    dataFileToVectorStoreFiles,
                                                    partitionAnchorDvs),
                                            plannedBytes);
                            if (reachedBudget(plannedBytes, maxPlannedSize)) {
                                return new CompactPlanResult(
                                        tasks,
                                        plannedBytes,
                                        hasMoreGroups || hasMoreRanges || hasMorePartitions);
                            }
                            continue;
                        }
                        if (groupWeight > targetFileSize) {
                            plannedBytes =
                                    addPlannedTasks(
                                            tasks,
                                            triggerTask(
                                                    compactBin.drain(),
                                                    partition,
                                                    dataFileToBlobFiles,
                                                    dataFileToVectorStoreFiles,
                                                    partitionAnchorDvs),
                                            plannedBytes);
                            if (reachedBudget(plannedBytes, maxPlannedSize)) {
                                return new CompactPlanResult(tasks, plannedBytes, true);
                            }
                            // compact current file group to merge field files
                            plannedBytes =
                                    addPlannedTasks(
                                            tasks,
                                            triggerTask(
                                                    compactBin(fileGroup, groupWeight),
                                                    partition,
                                                    dataFileToBlobFiles,
                                                    dataFileToVectorStoreFiles,
                                                    partitionAnchorDvs),
                                            plannedBytes);
                            if (reachedBudget(plannedBytes, maxPlannedSize)) {
                                return new CompactPlanResult(
                                        tasks,
                                        plannedBytes,
                                        hasMoreGroups || hasMoreRanges || hasMorePartitions);
                            }
                        } else {
                            compactBin.add(fileGroup, groupWeight);
                            if (compactBin.enoughContent()) {
                                plannedBytes =
                                        addPlannedTasks(
                                                tasks,
                                                triggerTask(
                                                        compactBin.drain(),
                                                        partition,
                                                        dataFileToBlobFiles,
                                                        dataFileToVectorStoreFiles,
                                                        partitionAnchorDvs),
                                                plannedBytes);
                                if (reachedBudget(plannedBytes, maxPlannedSize)) {
                                    return new CompactPlanResult(
                                            tasks,
                                            plannedBytes,
                                            hasMoreGroups || hasMoreRanges || hasMorePartitions);
                                }
                            }
                        }
                    }
                    plannedBytes =
                            addPlannedTasks(
                                    tasks,
                                    triggerTask(
                                            compactBin.drain(),
                                            partition,
                                            dataFileToBlobFiles,
                                            dataFileToVectorStoreFiles,
                                            partitionAnchorDvs),
                                    plannedBytes);
                    if (reachedBudget(plannedBytes, maxPlannedSize)) {
                        return new CompactPlanResult(
                                tasks, plannedBytes, hasMoreRanges || hasMorePartitions);
                    }
                }
            }
            return new CompactPlanResult(tasks, plannedBytes, false);
        }

        private long addPlannedTasks(
                List<DataEvolutionCompactTask> target,
                List<DataEvolutionCompactTask> added,
                long currentPlannedBytes) {
            long updated = currentPlannedBytes;
            for (DataEvolutionCompactTask task : added) {
                target.add(task);
                for (DataFileMeta file : task.compactBefore()) {
                    updated = saturatedAdd(updated, saturatedAdd(file.fileSize(), openFileCost));
                }
            }
            return updated;
        }

        private static boolean reachedBudget(long plannedBytes, long maxPlannedSize) {
            return maxPlannedSize != Long.MAX_VALUE && plannedBytes >= maxPlannedSize;
        }

        private void associateDedicatedFiles(
                List<DataFileMeta> dedicatedFiles,
                TreeMap<Long, DataFileMeta> dataFilesByFirstRowId,
                Map<DataFileMeta, List<DataFileMeta>> association) {
            for (DataFileMeta dedicatedFile : dedicatedFiles) {
                Long key = dataFilesByFirstRowId.floorKey(dedicatedFile.nonNullFirstRowId());
                if (key == null) {
                    continue;
                }
                DataFileMeta dataFile = dataFilesByFirstRowId.get(key);
                if (dedicatedFile.nonNullFirstRowId() <= dataFile.nonNullRowIdRange().to) {
                    association
                            .computeIfAbsent(dataFile, ignored -> new ArrayList<>())
                            .add(dedicatedFile);
                }
            }
        }

        private List<DataEvolutionCompactTask> triggerTask(
                CompactBin compactBin,
                BinaryRow partition,
                Map<DataFileMeta, List<DataFileMeta>> dataFileToBlobFiles,
                Map<DataFileMeta, List<DataFileMeta>> dataFileToVectorStoreFiles,
                TreeMap<Long, AnchorDeletionFile> partitionAnchorDvs) {
            if (compactBin.isEmpty()) {
                return Collections.emptyList();
            }

            List<DataFileMeta> dataFiles = compactBin.files();
            List<Range> protectedRanges = new ArrayList<>();
            for (DataFileMeta dataFile : dataFiles) {
                dataFileToBlobFiles
                        .getOrDefault(dataFile, Collections.emptyList())
                        .forEach(file -> protectedRanges.add(file.nonNullRowIdRange()));
                dataFileToVectorStoreFiles
                        .getOrDefault(dataFile, Collections.emptyList())
                        .forEach(file -> protectedRanges.add(file.nonNullRowIdRange()));
            }
            Range normalRange = checkContiguousRowRange(dataFiles);
            boolean hasUncompactedFiles =
                    dataFiles.stream()
                            .anyMatch(file -> !completedNormalFiles.contains(file.fileName()));
            boolean splitLargeFile =
                    canSplit(normalRange, protectedRanges)
                            && dataFiles.stream()
                                    .anyMatch(
                                            file ->
                                                    file.fileSize() > largeFileThreshold
                                                            && !completedNormalFiles.contains(
                                                                    file.fileName()));
            boolean mergeNormalFiles =
                    dataFiles.size() >= compactMinFileNum
                            || (dataFiles.size() > 1 && compactBin.enoughContent());
            boolean triggerNormalFile = hasUncompactedFiles && (mergeNormalFiles || splitLargeFile);

            boolean mergeDedicatedAcrossRanges = triggerNormalFile && mergeNormalFiles;
            List<DataEvolutionCompactTask> tasks =
                    planDedicatedTasks(
                            dataFiles,
                            partition,
                            dataFileToBlobFiles,
                            dataFileToVectorStoreFiles,
                            partitionAnchorDvs,
                            mergeDedicatedAcrossRanges);
            if (!triggerNormalFile) {
                return tasks;
            }

            DataEvolutionNormalCompactTask normalTask =
                    planNormalTask(
                            dataFiles,
                            partition,
                            normalRange,
                            protectedRanges,
                            tasks,
                            mergeNormalFiles,
                            splitLargeFile);
            if (normalTask == null && mergeDedicatedAcrossRanges && !tasks.isEmpty()) {
                // Without a normal rewrite, dedicated outputs must fit the existing normal files.
                tasks =
                        planDedicatedTasks(
                                dataFiles,
                                partition,
                                dataFileToBlobFiles,
                                dataFileToVectorStoreFiles,
                                partitionAnchorDvs,
                                false);
                normalTask =
                        planNormalTask(
                                dataFiles,
                                partition,
                                normalRange,
                                protectedRanges,
                                tasks,
                                mergeNormalFiles,
                                splitLargeFile);
            }
            if (normalTask != null) {
                tasks.add(0, normalTask);
            }
            return tasks;
        }

        private List<DataEvolutionCompactTask> planDedicatedTasks(
                List<DataFileMeta> dataFiles,
                BinaryRow partition,
                Map<DataFileMeta, List<DataFileMeta>> dataFileToBlobFiles,
                Map<DataFileMeta, List<DataFileMeta>> dataFileToVectorStoreFiles,
                TreeMap<Long, AnchorDeletionFile> partitionAnchorDvs,
                boolean mergeAcrossRanges) {
            List<DataEvolutionCompactTask> tasks = new ArrayList<>();
            if (compactBlob) {
                Map<AnchorDeletionFile, DeletionVector> binDvCache = new HashMap<>();
                List<List<DataFileMeta>> blobScopes = new ArrayList<>();
                if (mergeAcrossRanges) {
                    List<DataFileMeta> blobFiles = new ArrayList<>();
                    for (DataFileMeta dataFile : dataFiles) {
                        blobFiles.addAll(
                                dataFileToBlobFiles.getOrDefault(
                                        dataFile, Collections.emptyList()));
                    }
                    if (!blobFiles.isEmpty()) {
                        blobScopes.add(blobFiles);
                    }
                } else {
                    for (DataFileMeta dataFile : dataFiles) {
                        List<DataFileMeta> fileBlobFiles =
                                dataFileToBlobFiles.getOrDefault(dataFile, Collections.emptyList());
                        if (!fileBlobFiles.isEmpty()) {
                            blobScopes.add(fileBlobFiles);
                        }
                    }
                }

                if (!blobScopes.isEmpty()) {
                    Map<DataFileMeta, BlobReclaimInfo> preResolvedReclaimInfo = new HashMap<>();
                    List<DataFileMeta> unresolvedBlobFiles = new ArrayList<>();
                    for (List<DataFileMeta> scopeFiles : blobScopes) {
                        collectPreResolvedBlobReclaim(
                                scopeFiles,
                                partitionAnchorDvs,
                                preResolvedReclaimInfo,
                                unresolvedBlobFiles);
                    }
                    if (!unresolvedBlobFiles.isEmpty()) {
                        preloadDeletionVectors(unresolvedBlobFiles, partitionAnchorDvs, binDvCache);
                    }
                    for (List<DataFileMeta> scopeFiles : blobScopes) {
                        for (List<DataFileMeta> blobFilesToCompact :
                                blobFileGroupsToCompact(
                                        scopeFiles,
                                        partitionAnchorDvs,
                                        binDvCache,
                                        preResolvedReclaimInfo)) {
                            Range taskRange = checkContiguousRowRange(blobFilesToCompact);
                            tasks.add(
                                    new DataEvolutionBlobCompactTask(
                                            partition,
                                            blobFilesToCompact,
                                            overlappingAnchorDeletionFiles(
                                                    taskRange, partitionAnchorDvs)));
                        }
                    }
                }
            }

            if (compactVector) {
                List<DataFileMeta> selectedVectorFiles = Collections.emptyList();
                if (mergeAcrossRanges) {
                    List<DataFileMeta> binVectorStoreFiles = new ArrayList<>();
                    for (DataFileMeta dataFile : dataFiles) {
                        binVectorStoreFiles.addAll(
                                dataFileToVectorStoreFiles.getOrDefault(
                                        dataFile, Collections.emptyList()));
                    }
                    selectedVectorFiles = vectorStoreFilesToCompact(binVectorStoreFiles);
                }
                if (!selectedVectorFiles.isEmpty()) {
                    tasks.add(new DataEvolutionVectorCompactTask(partition, selectedVectorFiles));
                } else {
                    for (DataFileMeta dataFile : dataFiles) {
                        List<DataFileMeta> vectorStoreFiles =
                                vectorStoreFilesToCompact(
                                        dataFileToVectorStoreFiles.getOrDefault(
                                                dataFile, Collections.emptyList()));
                        if (!vectorStoreFiles.isEmpty()) {
                            tasks.add(
                                    new DataEvolutionVectorCompactTask(
                                            partition, vectorStoreFiles));
                        }
                    }
                }
            }
            return tasks;
        }

        @Nullable
        private DataEvolutionNormalCompactTask planNormalTask(
                List<DataFileMeta> dataFiles,
                BinaryRow partition,
                Range normalRange,
                List<Range> retainedRanges,
                List<DataEvolutionCompactTask> dedicatedTasks,
                boolean mergeNormalFiles,
                boolean splitLargeFile) {
            // Dedicated compaction may combine ranges and constrain normal output boundaries.
            List<Range> protectedRanges = new ArrayList<>(retainedRanges);
            for (DataEvolutionCompactTask task : dedicatedTasks) {
                protectedRanges.add(checkContiguousRowRange(task.compactBefore()));
            }
            boolean split = splitLargeFile && canSplit(normalRange, protectedRanges);
            if (!mergeNormalFiles && !split) {
                return null;
            }

            // Size-triggered bins honor the incremental size-ratio and amplification checks.
            long minFileNum = dataFiles.size() < compactMinFileNum ? 2L : compactMinFileNum;
            List<DataFileMeta> selected =
                    incrementalPlanner == null || split
                            ? dataFiles
                            : incrementalPlanner.selectFiles(dataFiles, minFileNum);
            if (selected.stream()
                    .allMatch(file -> completedNormalFiles.contains(file.fileName()))) {
                return null;
            }

            DataEvolutionNormalCompactTask task =
                    new DataEvolutionNormalCompactTask(
                            partition,
                            selected,
                            protectedRanges,
                            selected.size() < dataFiles.size());
            return normalFilesNeedRewrite(task, split) ? task : null;
        }

        private boolean normalFilesNeedRewrite(DataEvolutionNormalCompactTask task, boolean split) {
            if (!splitLargeFiles || task.partialRewrite()) {
                return true;
            }
            List<DataFileMeta> inputs = task.compactBefore();
            // Overlapping normal ranges are identical. Consolidating their column versions
            // improves the layout even if the total file count does not decrease.
            if (inputs.stream().mapToLong(DataFileMeta::nonNullFirstRowId).distinct().count()
                    < inputs.size()) {
                return true;
            }
            if (split) {
                // Rewrite only when splitting changes the layout. Otherwise the next invocation
                // selects the same ranges again and rewrites them into the same files.
                List<Range> inputRanges = inputRanges(inputs);
                return !task.planOutputRanges(targetFileSize, inputRanges.size() + 1)
                        .equals(inputRanges);
            }

            // Merging adjacent ranges must save at least one file and avoid recreating an oversized
            // file that the split trigger would select on a later invocation.
            List<Range> outputs = task.planOutputRanges(targetFileSize, inputs.size());
            if (outputs.size() >= inputs.size()) {
                return false;
            }
            for (Range output : outputs) {
                double estimatedSize = 0;
                for (DataFileMeta input : inputs) {
                    Range overlap = Range.intersection(output, input.nonNullRowIdRange());
                    if (overlap != null) {
                        estimatedSize +=
                                input.fileSize() * ((double) overlap.count() / input.rowCount());
                    }
                }
                if (estimatedSize > largeFileThreshold) {
                    return false;
                }
            }
            return true;
        }

        private static List<Range> inputRanges(List<DataFileMeta> inputs) {
            return inputs.stream()
                    .map(DataFileMeta::nonNullRowIdRange)
                    .sorted(
                            Comparator.comparingLong((Range range) -> range.from)
                                    .thenComparingLong(range -> range.to))
                    .distinct()
                    .collect(Collectors.toList());
        }

        private List<DataFileMeta> vectorStoreFilesToCompact(List<DataFileMeta> vectorStoreFiles) {
            if (vectorStoreFiles.size() < 2
                    || vectorStoreFiles.size() < compactMinFileNum
                    || vectorStoreFiles.stream()
                            .allMatch(file -> completedVectorFiles.contains(file.fileName()))
                    || !vectorStoreFilesNeedRewrite(vectorStoreFiles)) {
                return Collections.emptyList();
            }
            List<DataFileMeta> selected =
                    incrementalPlanner == null
                            ? vectorStoreFiles
                            : incrementalPlanner.selectFiles(vectorStoreFiles, compactMinFileNum);
            return !selected.isEmpty()
                            && selected.stream()
                                    .anyMatch(
                                            file -> !completedVectorFiles.contains(file.fileName()))
                            && DataEvolutionVectorCompactTask.coversRangeForEveryField(
                                    selected, schemaFetcher, currentVectorFieldIds)
                    ? selected
                    : Collections.emptyList();
        }

        /**
         * A rewrite is useful only if some rows are stored in several files or several files are
         * below the vector target size. Rolled compaction output normally has neither, so a later
         * run does not rewrite it again.
         */
        private boolean vectorStoreFilesNeedRewrite(List<DataFileMeta> vectorStoreFiles) {
            List<Range> ranges =
                    vectorStoreFiles.stream()
                            .map(DataFileMeta::nonNullRowIdRange)
                            .collect(Collectors.toList());
            if (Range.sortAndMergeOverlap(ranges).size() < vectorStoreFiles.size()) {
                return true;
            }
            return vectorStoreFiles.stream()
                            .filter(file -> file.fileSize() < vectorTargetFileSize)
                            .count()
                    > 1;
        }

        private boolean canSplit(Range normalRange, List<Range> protectedRanges) {
            return normalRange.from < normalRange.to
                    && Range.sortAndMergeOverlap(protectedRanges).stream()
                            .noneMatch(
                                    range ->
                                            range.from <= normalRange.from
                                                    && range.to >= normalRange.to);
        }

        private CompactBin compactBin(List<DataFileMeta> files, long groupWeight) {
            CompactBin bin = new CompactBin(targetFileSize);
            bin.add(files, groupWeight);
            return bin;
        }

        private long groupWeight(List<DataFileMeta> files) {
            long weight = 0L;
            for (DataFileMeta file : files) {
                weight += Math.max(file.fileSize(), openFileCost);
            }
            return weight;
        }

        private void collectPreResolvedBlobReclaim(
                List<DataFileMeta> blobFiles,
                TreeMap<Long, AnchorDeletionFile> anchorDvsByStart,
                Map<DataFileMeta, BlobReclaimInfo> preResolved,
                List<DataFileMeta> unresolved) {
            if (anchorDvsByStart.isEmpty()) {
                return;
            }
            Map<Integer, List<DataFileMeta>> fieldIdToFiles = new LinkedHashMap<>();
            for (DataFileMeta blobFile : blobFiles) {
                int fieldId = blobFieldId(blobFile);
                if (currentBlobFieldIds == null || currentBlobFieldIds.contains(fieldId)) {
                    fieldIdToFiles.computeIfAbsent(fieldId, key -> new ArrayList<>()).add(blobFile);
                }
            }
            for (List<DataFileMeta> files : fieldIdToFiles.values()) {
                evaluateAnchorAlignedBlobReclaim(files, anchorDvsByStart, preResolved, unresolved);
            }
        }

        /**
         * Evaluates DV reclaim solely from anchor index-manifest metadata (zero physical DV reads)
         * whenever a column's blob files contiguously align with an anchor normal file's row-ID
         * range. Non-aligned / spanning / null-cardinality files are added to {@code unresolved} to
         * fall back to exact physical DV reads.
         */
        private void evaluateAnchorAlignedBlobReclaim(
                List<DataFileMeta> files,
                TreeMap<Long, AnchorDeletionFile> anchorDvsByStart,
                Map<DataFileMeta, BlobReclaimInfo> preResolved,
                List<DataFileMeta> unresolved) {
            List<DataFileMeta> sortedFiles = new ArrayList<>(files);
            sortedFiles.sort(
                    comparingLong(DataFileMeta::nonNullFirstRowId)
                            .thenComparingLong(DataFileMeta::maxSequenceNumber));

            RangeHelper<DataFileMeta> rangeHelper =
                    new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
            Map<AnchorDeletionFile, List<AlignedBlobRangeGroup>> groupsByAnchor =
                    new LinkedHashMap<>();
            List<DataFileMeta> fallbackFiles = new ArrayList<>();

            for (List<DataFileMeta> rowRangeGroup :
                    rangeHelper.mergeOverlappingRanges(sortedFiles)) {
                List<Range> rowRanges =
                        rowRangeGroup.stream()
                                .map(DataFileMeta::nonNullRowIdRange)
                                .collect(Collectors.toList());
                Range groupRange = Range.sortAndMergeOverlap(rowRanges).get(0);
                List<AnchorDeletionFile> anchors =
                        overlappingAnchorDeletionFiles(groupRange, anchorDvsByStart);
                if (anchors.isEmpty()) {
                    for (DataFileMeta file : rowRangeGroup) {
                        preResolved.put(file, unchangedBlobReclaimInfo(file, 0L));
                    }
                    continue;
                }
                if (anchors.size() == 1) {
                    AnchorDeletionFile anchor = anchors.get(0);
                    Range anchorRange = anchor.rowIdRange();
                    if (anchor.deletionFile().cardinality() != null
                            && groupRange.from >= anchorRange.from
                            && groupRange.to <= anchorRange.to
                            && (rowRangeGroup.size() == 1
                                    || rangeHelper.areAllRangesSame(rowRangeGroup))) {
                        groupsByAnchor
                                .computeIfAbsent(anchor, ignored -> new ArrayList<>())
                                .add(new AlignedBlobRangeGroup(groupRange, rowRangeGroup));
                        continue;
                    }
                }
                boolean allWholeAnchorsWithCardinality = true;
                for (AnchorDeletionFile anchor : anchors) {
                    Range anchorRange = anchor.rowIdRange();
                    if (anchor.deletionFile().cardinality() == null
                            || anchorRange.from < groupRange.from
                            || anchorRange.to > groupRange.to) {
                        allWholeAnchorsWithCardinality = false;
                        break;
                    }
                }
                if (allWholeAnchorsWithCardinality && rangeHelper.areAllRangesSame(rowRangeGroup)) {
                    long totalDeleted = 0L;
                    for (AnchorDeletionFile anchor : anchors) {
                        totalDeleted =
                                Math.addExact(totalDeleted, anchor.deletionFile().cardinality());
                    }
                    for (DataFileMeta file : rowRangeGroup) {
                        preResolved.put(file, blobReclaimInfoForCount(file, totalDeleted));
                    }
                } else {
                    fallbackFiles.addAll(rowRangeGroup);
                }
            }

            for (Map.Entry<AnchorDeletionFile, List<AlignedBlobRangeGroup>> entry :
                    groupsByAnchor.entrySet()) {
                AnchorDeletionFile anchor = entry.getKey();
                Range anchorRange = anchor.rowIdRange();
                List<AlignedBlobRangeGroup> anchorGroups = entry.getValue();
                if (!contiguouslyCovers(anchorGroups, anchorRange)) {
                    for (AlignedBlobRangeGroup group : anchorGroups) {
                        fallbackFiles.addAll(group.files);
                    }
                    continue;
                }

                long anchorRowCount = anchorRange.count();
                long anchorDeleted = anchor.deletionFile().cardinality();
                long totalPurged = 0L;
                List<Map<DataFileMeta, Long>> groupEffectivePurgedList =
                        new ArrayList<>(anchorGroups.size());
                for (AlignedBlobRangeGroup group : anchorGroups) {
                    Map<DataFileMeta, Long> effectivePurgedByFile =
                            effectivePurgedByFile(group.files);
                    groupEffectivePurgedList.add(effectivePurgedByFile);
                    long groupBaselinePurged = Long.MAX_VALUE;
                    for (long effectivePurged : effectivePurgedByFile.values()) {
                        groupBaselinePurged = Math.min(groupBaselinePurged, effectivePurged);
                    }
                    totalPurged =
                            Math.addExact(
                                    totalPurged,
                                    Math.min(groupBaselinePurged, group.range.count()));
                }

                long unpurged = Math.max(0L, anchorDeleted - totalPurged);
                long liveBefore = Math.max(0L, anchorRowCount - totalPurged);
                boolean groupNeedsReclaim =
                        needsDvReclaim(anchorRowCount, totalPurged, anchorDeleted);
                double groupDeleteFraction =
                        liveBefore > 0L ? (double) unpurged / (double) liveBefore : 0.0d;
                double remainingFraction = Math.max(0.0d, 1.0d - groupDeleteFraction);

                for (int i = 0; i < anchorGroups.size(); i++) {
                    AlignedBlobRangeGroup group = anchorGroups.get(i);
                    Map<DataFileMeta, Long> effectivePurgedByFile = groupEffectivePurgedList.get(i);
                    for (DataFileMeta file : group.files) {
                        long rowCount = file.rowCount();
                        long purged =
                                Math.max(0L, Math.min(file.deleteRowCount().orElse(0L), rowCount));
                        long effectivePurged = effectivePurgedByFile.get(file);
                        if (!groupNeedsReclaim || purged >= rowCount) {
                            preResolved.put(file, unchangedBlobReclaimInfo(file, effectivePurged));
                        } else {
                            long estimatedSize =
                                    Math.max(
                                            Math.round(file.fileSize() * remainingFraction),
                                            minReclaimedBlobEstimatedSize(rowCount));
                            long fileLiveBefore = Math.max(0L, rowCount - effectivePurged);
                            long estNewDeleted =
                                    fileLiveBefore > 0L
                                            ? Math.max(
                                                    1L,
                                                    (long)
                                                            Math.ceil(
                                                                    fileLiveBefore
                                                                            * groupDeleteFraction))
                                            : 0L;
                            long estCurrentDeleted =
                                    Math.min(rowCount, effectivePurged + estNewDeleted);
                            preResolved.put(
                                    file,
                                    new BlobReclaimInfo(true, estimatedSize, estCurrentDeleted));
                        }
                    }
                }
            }

            unresolved.addAll(fallbackFiles);
        }

        private boolean contiguouslyCovers(List<AlignedBlobRangeGroup> groups, Range anchorRange) {
            if (groups.isEmpty() || groups.get(0).range.from != anchorRange.from) {
                return false;
            }
            long expectedFrom = anchorRange.from;
            for (AlignedBlobRangeGroup group : groups) {
                if (group.range.from != expectedFrom) {
                    return false;
                }
                if (group.range.to == anchorRange.to) {
                    return group == groups.get(groups.size() - 1);
                }
                if (group.range.to == Long.MAX_VALUE) {
                    return false;
                }
                expectedFrom = group.range.to + 1L;
            }
            return false;
        }

        private Map<DataFileMeta, Long> effectivePurgedByFile(List<DataFileMeta> files) {
            Map<DataFileMeta, Long> result = new HashMap<>(files.size());
            if (files.size() == 1) {
                DataFileMeta file = files.get(0);
                long purged =
                        Math.max(0L, Math.min(file.deleteRowCount().orElse(0L), file.rowCount()));
                result.put(file, purged);
                return result;
            }
            List<DataFileMeta> ordered = new ArrayList<>(files);
            ordered.sort(
                    comparingLong(DataFileMeta::maxSequenceNumber)
                            .thenComparingLong(file -> file.deleteRowCount().orElse(0L)));
            long maxPurgedSoFar = 0L;
            for (DataFileMeta file : ordered) {
                long purged =
                        Math.max(0L, Math.min(file.deleteRowCount().orElse(0L), file.rowCount()));
                long effectivePurged = Math.max(purged, maxPurgedSoFar);
                maxPurgedSoFar = effectivePurged;
                result.put(file, effectivePurged);
            }
            return result;
        }

        private BlobReclaimInfo unchangedBlobReclaimInfo(
                DataFileMeta blobFile, long currentDeleted) {
            long rowCount = blobFile.rowCount();
            long purged = Math.max(0L, Math.min(blobFile.deleteRowCount().orElse(0L), rowCount));
            long effectiveFileSize =
                    purged > 0L
                            ? Math.max(blobFile.fileSize(), minReclaimedBlobEstimatedSize(rowCount))
                            : blobFile.fileSize();
            return new BlobReclaimInfo(false, effectiveFileSize, currentDeleted);
        }

        private BlobReclaimInfo blobReclaimInfoForCount(
                DataFileMeta blobFile, long currentDeleted) {
            return DataEvolutionCompactCoordinator.blobReclaimInfoForCount(
                    blobFile, currentDeleted, blobTargetFileSize, blobDeletionRatio);
        }

        private List<List<DataFileMeta>> blobFileGroupsToCompact(
                List<DataFileMeta> blobFiles,
                TreeMap<Long, AnchorDeletionFile> anchorDvsByStart,
                Map<AnchorDeletionFile, DeletionVector> dvCache,
                Map<DataFileMeta, BlobReclaimInfo> preResolvedReclaimInfo) {
            Map<Integer, List<DataFileMeta>> fieldIdToFiles = new LinkedHashMap<>();
            for (DataFileMeta blobFile : blobFiles) {
                int fieldId = blobFieldId(blobFile);
                if (currentBlobFieldIds == null || currentBlobFieldIds.contains(fieldId)) {
                    fieldIdToFiles.computeIfAbsent(fieldId, key -> new ArrayList<>()).add(blobFile);
                }
            }

            List<List<DataFileMeta>> result = new ArrayList<>();
            for (List<DataFileMeta> files : fieldIdToFiles.values()) {
                result.addAll(
                        fileGroupsToCompact(
                                files, anchorDvsByStart, dvCache, preResolvedReclaimInfo));
            }
            return result;
        }

        private List<List<DataFileMeta>> fileGroupsToCompact(
                List<DataFileMeta> files,
                TreeMap<Long, AnchorDeletionFile> anchorDvsByStart,
                Map<AnchorDeletionFile, DeletionVector> dvCache,
                Map<DataFileMeta, BlobReclaimInfo> preResolvedReclaimInfo) {
            List<List<DataFileMeta>> result = new ArrayList<>();
            List<DataFileMeta> sortedFiles = new ArrayList<>(files);
            sortedFiles.sort(
                    comparingLong(DataFileMeta::nonNullFirstRowId)
                            .thenComparingLong(DataFileMeta::maxSequenceNumber));

            Map<DataFileMeta, BlobReclaimInfo> reclaimInfoByFile =
                    new HashMap<>(sortedFiles.size());
            for (DataFileMeta file : sortedFiles) {
                BlobReclaimInfo preResolved = preResolvedReclaimInfo.get(file);
                reclaimInfoByFile.put(
                        file,
                        preResolved != null
                                ? preResolved
                                : evaluateBlobReclaim(file, anchorDvsByStart, dvCache));
            }

            RangeHelper<DataFileMeta> rangeHelper =
                    new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
            List<List<DataFileMeta>> continuousOrOverlapFiles = new ArrayList<>();
            long expectedFirstRowId = -1L;
            for (List<DataFileMeta> rowRangeGroup :
                    rangeHelper.mergeOverlappingRanges(sortedFiles)) {
                List<Range> rowRanges =
                        rowRangeGroup.stream()
                                .map(DataFileMeta::nonNullRowIdRange)
                                .collect(Collectors.toList());
                Range rowRange = Range.sortAndMergeOverlap(rowRanges).get(0);
                if (incrementalPlanner != null && rowRangeGroup.size() > 1) {
                    List<DataFileMeta> selected =
                            incrementalPlanner.selectFiles(
                                    rowRangeGroup, BLOB_COMPACT_MIN_FILE_NUM);
                    if (selected.size() < rowRangeGroup.size()
                            && !retainedNeedsDvReclaim(
                                    rowRangeGroup, selected, reclaimInfoByFile)) {
                        // Retained versions must not be bridged by adjacent-range compaction.
                        addFileGroupsToCompact(result, continuousOrOverlapFiles, reclaimInfoByFile);
                        continuousOrOverlapFiles.clear();
                        if (!selected.isEmpty()) {
                            result.add(selected);
                        }
                        expectedFirstRowId = rowRange.to + 1;
                        continue;
                    }
                }
                long firstRowId = rowRange.from;
                if (!continuousOrOverlapFiles.isEmpty() && firstRowId != expectedFirstRowId) {
                    addFileGroupsToCompact(result, continuousOrOverlapFiles, reclaimInfoByFile);
                    continuousOrOverlapFiles.clear();
                }

                continuousOrOverlapFiles.add(rowRangeGroup);
                expectedFirstRowId = rowRange.to + 1;
            }
            addFileGroupsToCompact(result, continuousOrOverlapFiles, reclaimInfoByFile);
            result.sort(comparingLong(group -> group.get(0).nonNullFirstRowId()));
            return result;
        }

        private void addFileGroupsToCompact(
                List<List<DataFileMeta>> result,
                List<List<DataFileMeta>> continuousOrOverlapFiles,
                Map<DataFileMeta, BlobReclaimInfo> reclaimInfoByFile) {
            DataEvolutionCompactCoordinator.addFileGroupsToCompact(
                    result, continuousOrOverlapFiles, reclaimInfoByFile, blobTargetFileSize);
        }

        private boolean retainedNeedsDvReclaim(
                List<DataFileMeta> rowRangeGroup,
                List<DataFileMeta> selected,
                Map<DataFileMeta, BlobReclaimInfo> reclaimInfoByFile) {
            Set<DataFileMeta> selectedSet = new HashSet<>(selected);
            List<DataFileMeta> ordered = new ArrayList<>(rowRangeGroup);
            ordered.sort(
                    comparingLong(DataFileMeta::maxSequenceNumber)
                            .thenComparingLong(file -> file.deleteRowCount().orElse(0L)));
            long maxPurgedSoFar = 0L;
            for (DataFileMeta file : ordered) {
                long rowCount = file.rowCount();
                long purged = Math.max(0L, Math.min(file.deleteRowCount().orElse(0L), rowCount));
                // Newer same-range partial-update files inherit the purged baseline of older
                // already-reclaimed versions so historical deletions do not defeat incremental
                // compaction.
                long effectivePurged = Math.max(purged, maxPurgedSoFar);
                maxPurgedSoFar = effectivePurged;
                if (!selectedSet.contains(file)) {
                    BlobReclaimInfo info = reclaimInfoByFile.get(file);
                    if (needsDvReclaim(rowCount, effectivePurged, info.currentDeleted)) {
                        return true;
                    }
                }
            }
            return false;
        }

        private BlobReclaimInfo evaluateBlobReclaim(
                DataFileMeta blobFile,
                TreeMap<Long, AnchorDeletionFile> anchorDvsByStart,
                Map<AnchorDeletionFile, DeletionVector> dvCache) {
            long rowCount = blobFile.rowCount();
            long purged = Math.max(0L, Math.min(blobFile.deleteRowCount().orElse(0L), rowCount));
            long effectiveFileSize =
                    purged > 0L
                            ? Math.max(blobFile.fileSize(), minReclaimedBlobEstimatedSize(rowCount))
                            : blobFile.fileSize();
            if (purged >= rowCount) {
                return new BlobReclaimInfo(false, effectiveFileSize, purged);
            }
            if (anchorDvsByStart.isEmpty()) {
                return new BlobReclaimInfo(false, effectiveFileSize, 0L);
            }
            long currentDeleted = currentDeletedCount(blobFile, anchorDvsByStart, dvCache);
            if (!needsDvReclaim(rowCount, purged, currentDeleted)) {
                return new BlobReclaimInfo(false, effectiveFileSize, currentDeleted);
            }
            long liveBefore = rowCount - purged;
            long newDeleted = currentDeleted - purged;
            double remainingFraction =
                    Math.max(0.0d, 1.0d - (double) newDeleted / (double) liveBefore);
            long estimatedSize =
                    Math.max(
                            Math.round(blobFile.fileSize() * remainingFraction),
                            minReclaimedBlobEstimatedSize(rowCount));
            return new BlobReclaimInfo(true, estimatedSize, currentDeleted);
        }

        private long minReclaimedBlobEstimatedSize(long rowCount) {
            return DataEvolutionCompactCoordinator.minReclaimedBlobEstimatedSize(
                    rowCount, blobTargetFileSize);
        }

        private void preloadDeletionVectors(
                List<DataFileMeta> blobFiles,
                TreeMap<Long, AnchorDeletionFile> anchorDvsByStart,
                Map<AnchorDeletionFile, DeletionVector> dvCache) {
            if (blobFiles.isEmpty() || anchorDvsByStart.isEmpty()) {
                return;
            }
            Map<String, List<AnchorDeletionFile>> anchorsByPath = null;
            Set<AnchorDeletionFile> seen = null;
            for (DataFileMeta blobFile : blobFiles) {
                int fieldId = blobFieldId(blobFile);
                if (currentBlobFieldIds != null && !currentBlobFieldIds.contains(fieldId)) {
                    continue;
                }
                if (blobFile.deleteRowCount().orElse(0L) >= blobFile.rowCount()) {
                    continue;
                }
                Range blobRange = blobFile.nonNullRowIdRange();
                for (AnchorDeletionFile anchor :
                        overlappingAnchorDeletionFiles(blobRange, anchorDvsByStart)) {
                    if (dvCache.containsKey(anchor)) {
                        continue;
                    }
                    Range anchorRange = anchor.rowIdRange();
                    Range intersection = Range.intersection(blobRange, anchorRange);
                    if (intersection == null) {
                        continue;
                    }
                    if (intersection.equals(anchorRange)
                            && anchor.deletionFile().cardinality() != null) {
                        continue;
                    }
                    if (seen == null) {
                        seen = new HashSet<>();
                        anchorsByPath = new HashMap<>();
                    }
                    if (seen.add(anchor)) {
                        anchorsByPath
                                .computeIfAbsent(
                                        anchor.deletionFile().path(), ignored -> new ArrayList<>())
                                .add(anchor);
                    }
                }
            }
            if (anchorsByPath == null) {
                return;
            }
            checkState(
                    fileIO != null,
                    "FileIO is required to read deletion vectors for blob compaction.");
            for (Map.Entry<String, List<AnchorDeletionFile>> entry : anchorsByPath.entrySet()) {
                List<AnchorDeletionFile> anchors = entry.getValue();
                anchors.sort(comparingLong(a -> a.deletionFile().offset()));
                Path path = new Path(entry.getKey());
                try (SeekableInputStream input = fileIO.newInputStream(path)) {
                    DataInputStream dis = new DataInputStream(input);
                    for (AnchorDeletionFile anchor : anchors) {
                        DeletionFile deletionFile = anchor.deletionFile();
                        input.seek(deletionFile.offset());
                        dvCache.put(anchor, DeletionVector.read(dis, deletionFile.length()));
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(
                            "Failed to read deletion vector file " + entry.getKey(), e);
                }
            }
        }

        private boolean needsDvReclaim(long rowCount, long purged, long currentDeleted) {
            return DataEvolutionCompactCoordinator.needsDvReclaim(
                    rowCount, purged, currentDeleted, blobDeletionRatio);
        }

        private long currentDeletedCount(
                DataFileMeta blobFile,
                TreeMap<Long, AnchorDeletionFile> anchorDvsByStart,
                Map<AnchorDeletionFile, DeletionVector> dvCache) {
            Range blobRange = blobFile.nonNullRowIdRange();
            List<AnchorDeletionFile> anchors =
                    overlappingAnchorDeletionFiles(blobRange, anchorDvsByStart);
            if (anchors.isEmpty()) {
                return 0L;
            }
            long totalDeleted = 0L;
            for (AnchorDeletionFile anchor : anchors) {
                Range anchorRange = anchor.rowIdRange();
                Range intersection = Range.intersection(blobRange, anchorRange);
                if (intersection == null) {
                    continue;
                }
                if (intersection.equals(anchorRange)
                        && anchor.deletionFile().cardinality() != null) {
                    totalDeleted += anchor.deletionFile().cardinality();
                } else {
                    DeletionVector dv = loadDeletionVector(anchor, dvCache);
                    if (intersection.equals(anchorRange)) {
                        totalDeleted += dv.getCardinality();
                    } else {
                        long startOffset = intersection.from - anchorRange.from;
                        long endExclusive = intersection.to - anchorRange.from + 1L;
                        totalDeleted += dv.rangeCardinality(startOffset, endExclusive);
                    }
                }
            }
            return totalDeleted;
        }

        private DeletionVector loadDeletionVector(
                AnchorDeletionFile anchor, Map<AnchorDeletionFile, DeletionVector> dvCache) {
            DeletionVector cached = dvCache.get(anchor);
            if (cached != null) {
                return cached;
            }
            checkState(
                    fileIO != null,
                    "FileIO is required to read deletion vector %s.",
                    anchor.deletionFile());
            try {
                DeletionVector loaded = DeletionVector.read(fileIO, anchor.deletionFile());
                dvCache.put(anchor, loaded);
                return loaded;
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "Failed to read deletion vector " + anchor.deletionFile(), e);
            }
        }

        private static List<AnchorDeletionFile> overlappingAnchorDeletionFiles(
                Range targetRange, TreeMap<Long, AnchorDeletionFile> anchorDvsByStart) {
            if (anchorDvsByStart.isEmpty()) {
                return Collections.emptyList();
            }
            List<AnchorDeletionFile> result = new ArrayList<>();
            Map.Entry<Long, AnchorDeletionFile> floor =
                    anchorDvsByStart.floorEntry(targetRange.from);
            if (floor != null && floor.getValue().rowIdRange().to >= targetRange.from) {
                result.add(floor.getValue());
            }
            for (AnchorDeletionFile anchor :
                    anchorDvsByStart
                            .subMap(targetRange.from, false, targetRange.to, true)
                            .values()) {
                result.add(anchor);
            }
            return result;
        }

        private int blobFieldId(DataFileMeta blobFile) {
            checkArgument(
                    blobFile.writeCols() != null && blobFile.writeCols().size() == 1,
                    "Blob file %s should contain exactly one write column.",
                    blobFile);
            RowType rowType = schemaFetcher.apply(blobFile.schemaId());
            return rowType.getField(blobFile.writeCols().get(0)).id();
        }
    }

    static final class CompactPlanResult {

        final List<DataEvolutionCompactTask> tasks;
        final long plannedSize;
        final boolean hasUnprocessed;

        CompactPlanResult(
                List<DataEvolutionCompactTask> tasks, long plannedSize, boolean hasUnprocessed) {
            this.tasks = tasks;
            this.plannedSize = plannedSize;
            this.hasUnprocessed = hasUnprocessed;
        }
    }

    private static final class AlignedBlobRangeGroup {

        private final Range range;
        private final List<DataFileMeta> files;

        private AlignedBlobRangeGroup(Range range, List<DataFileMeta> files) {
            this.range = range;
            this.files = files;
        }
    }

    static final class BlobReclaimInfo {

        final boolean needsReclaim;
        final long estimatedSize;
        final long currentDeleted;

        BlobReclaimInfo(boolean needsReclaim, long estimatedSize, long currentDeleted) {
            this.needsReclaim = needsReclaim;
            this.estimatedSize = estimatedSize;
            this.currentDeleted = currentDeleted;
        }
    }

    private static class CompactBin {

        private final List<DataFileMeta> files = new ArrayList<>();
        private final long targetFileSize;

        private long weight = 0L;

        CompactBin(long targetFileSize) {
            this.targetFileSize = targetFileSize;
        }

        private void add(List<DataFileMeta> files, long weight) {
            this.files.addAll(files);
            this.weight += weight;
        }

        private boolean isEmpty() {
            return files.isEmpty();
        }

        private List<DataFileMeta> files() {
            return files;
        }

        private boolean enoughContent() {
            return weight > targetFileSize;
        }

        private CompactBin drain() {
            CompactBin result = new CompactBin(targetFileSize);
            result.files.addAll(files);
            result.weight = weight;
            files.clear();
            weight = 0L;
            return result;
        }
    }
}
