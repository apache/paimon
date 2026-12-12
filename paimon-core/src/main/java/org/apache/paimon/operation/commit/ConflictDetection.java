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

package org.apache.paimon.operation.commit;

import org.apache.paimon.Snapshot;
import org.apache.paimon.Snapshot.CommitKind;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.manifest.SimpleFileEntryWithDV;
import org.apache.paimon.operation.PartitionExpire;
import org.apache.paimon.operation.commit.RetryCommitResult.CommitFailRetryResult;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SnapshotManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.utils.InternalRowPartitionComputer.partToSimpleString;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Base class for table-specific conflict detection between base and delta files. */
public abstract class ConflictDetection {

    private static final Logger LOG = LoggerFactory.getLogger(ConflictDetection.class);

    private static final int MAX_ENTRIES = 50;

    private static final String POSSIBLE_CAUSES =
            String.join(
                    "\n",
                    "Don't panic!",
                    "Conflicts during commits are normal and this failure is intended to resolve the conflicts.",
                    "Conflicts are mainly caused by the following scenarios:",
                    "1. Multiple jobs are writing into the same partition at the same time, "
                            + "or you use STATEMENT SET to execute multiple INSERT statements into the same Paimon table.",
                    "   You'll probably see different base commit user and current commit user above.",
                    "   You can use "
                            + "https://paimon.apache.org/docs/master/maintenance/dedicated-compaction#dedicated-compaction-job"
                            + " to support multiple writing.",
                    "2. You're recovering from an old savepoint, or you're creating multiple jobs from a savepoint.",
                    "   The job will fail continuously in this scenario to protect metadata from corruption.",
                    "   You can either recover from the latest savepoint, "
                            + "or you can revert the table to the snapshot corresponding to the old savepoint.");

    private static final int FIXED_BUCKET_CHECK_CACHE_MAX_SIZE = 1000;

    private final String tableName;
    private final String commitUser;
    private final RowType partitionType;
    private final FileStorePathFactory pathFactory;
    private final BucketMode bucketMode;
    private final boolean deletionVectorsEnabled;
    private final IndexFileHandler indexFileHandler;
    private final CommitScanner commitScanner;
    private final Set<BinaryRow> checkedFixedBucketPartitions =
            Collections.newSetFromMap(
                    new LinkedHashMap<BinaryRow, Boolean>(
                            FIXED_BUCKET_CHECK_CACHE_MAX_SIZE, 0.75f, false) {
                        @Override
                        protected boolean removeEldestEntry(Map.Entry<BinaryRow, Boolean> eldest) {
                            return size() > FIXED_BUCKET_CHECK_CACHE_MAX_SIZE;
                        }
                    });

    private @Nullable PartitionExpire partitionExpire;

    protected ConflictDetection(
            String tableName,
            String commitUser,
            RowType partitionType,
            FileStorePathFactory pathFactory,
            BucketMode bucketMode,
            boolean deletionVectorsEnabled,
            IndexFileHandler indexFileHandler,
            CommitScanner commitScanner) {
        this.tableName = tableName;
        this.commitUser = commitUser;
        this.partitionType = partitionType;
        this.pathFactory = pathFactory;
        this.bucketMode = bucketMode;
        this.deletionVectorsEnabled = deletionVectorsEnabled;
        this.indexFileHandler = indexFileHandler;
        this.commitScanner = commitScanner;
    }

    public static ConflictDetection create(
            String tableName,
            String commitUser,
            RowType partitionType,
            FileStorePathFactory pathFactory,
            @Nullable Comparator<InternalRow> keyComparator,
            BucketMode bucketMode,
            boolean deletionVectorsEnabled,
            boolean dataEvolutionEnabled,
            boolean dataEvolutionNestedFieldEnabled,
            boolean pkClusteringOverride,
            IndexFileHandler indexFileHandler,
            SnapshotManager snapshotManager,
            CommitScanner commitScanner) {
        if (dataEvolutionEnabled) {
            return new DataEvolutionConflictDetection(
                    tableName,
                    commitUser,
                    partitionType,
                    pathFactory,
                    bucketMode,
                    deletionVectorsEnabled,
                    dataEvolutionNestedFieldEnabled,
                    indexFileHandler,
                    snapshotManager,
                    commitScanner);
        }
        if (keyComparator != null) {
            return new PrimaryKeyConflictDetection(
                    tableName,
                    commitUser,
                    partitionType,
                    pathFactory,
                    keyComparator,
                    bucketMode,
                    deletionVectorsEnabled,
                    pkClusteringOverride,
                    indexFileHandler,
                    commitScanner);
        }
        return new AppendConflictDetection(
                tableName,
                commitUser,
                partitionType,
                pathFactory,
                bucketMode,
                deletionVectorsEnabled,
                indexFileHandler,
                commitScanner);
    }

    public void setRowIdCheckFromSnapshot(@Nullable Long rowIdCheckFromSnapshot) {
        // Only Data Evolution tables support Row ID conflict detection.
    }

    public void setRowIdCheckFromSnapshotForMaterializeDvCompaction(
            @Nullable Long rowIdCheckFromSnapshot) {
        // Only Data Evolution tables support Row ID conflict detection.
    }

    public void setMaterializedTableRefresh(boolean enabled) {
        // Only Data Evolution checks imported row IDs.
    }

    public boolean shouldCheckAppendFiles(List<? extends FileEntry> appendFiles) {
        return false;
    }

    public boolean shouldCheckRowIdFromSnapshot(CommitKind commitKind) {
        return false;
    }

    /** Checks whether the existing global indexes can be retained by this commit. */
    public void checkRetainedGlobalIndexes(
            Snapshot snapshot,
            List<ManifestEntry> deltaFiles,
            List<IndexManifestEntry> indexFiles,
            CommitKind commitKind) {}

    @Nullable
    public RowIdConflictChecker createRowIdConflictChecker(
            SchemaManager schemaManager, List<ManifestEntry> deltaFiles, CommitKind commitKind) {
        return null;
    }

    @Nullable
    public Comparator<InternalRow> keyComparator() {
        return null;
    }

    public void withPartitionExpire(PartitionExpire partitionExpire) {
        this.partitionExpire = partitionExpire;
    }

    public <T extends FileEntry> boolean shouldBeOverwriteCommit(
            List<T> appendFileEntries, List<IndexManifestEntry> appendIndexFiles) {
        for (T appendFileEntry : appendFileEntries) {
            if (appendFileEntry.kind().equals(FileKind.DELETE)) {
                return true;
            }
        }
        for (IndexManifestEntry appendIndexFile : appendIndexFiles) {
            if (appendIndexFile.indexFile().indexType().equals(DELETION_VECTORS_INDEX)) {
                return true;
            }
        }
        return false;
    }

    public final Optional<RuntimeException> checkConflicts(
            Snapshot latestSnapshot,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> deltaEntries,
            List<IndexManifestEntry> deltaIndexEntries,
            @Nullable RowIdConflictChecker rowIdConflictChecker,
            CommitKind commitKind) {
        if (deletionVectorsEnabled && bucketMode.equals(BucketMode.BUCKET_UNAWARE)) {
            // Enrich dvName in fileEntry to checker for base ADD dv and delta DELETE dv.
            // For example:
            // If the base file is <ADD baseFile1, ADD dv1>,
            // then the delta file must be <DELETE deltaFile1, DELETE dv1>; and vice versa,
            // If the delta file is <DELETE deltaFile2, DELETE dv2>,
            // then the base file must be <ADD baseFile2, ADD dv2>.
            try {
                baseEntries =
                        buildBaseEntriesWithDV(
                                baseEntries,
                                latestSnapshot.indexManifest() == null
                                        ? Collections.emptyList()
                                        : indexFileHandler.readManifest(
                                                latestSnapshot.indexManifest()));
                deltaEntries =
                        buildDeltaEntriesWithDV(baseEntries, deltaEntries, deltaIndexEntries);
            } catch (Throwable e) {
                ExceptionUtils.rethrowIfFatalErrorOrOOM(e);
                return Optional.of(
                        conflictException(latestSnapshot, commitKind, baseEntries, deltaEntries)
                                .apply(e));
            }
        }

        List<SimpleFileEntry> allEntries = new ArrayList<>(baseEntries);
        allEntries.addAll(deltaEntries);

        Optional<RuntimeException> exception =
                checkBucketKeepSame(
                        latestSnapshot, baseEntries, deltaEntries, commitKind, allEntries);
        if (exception.isPresent()) {
            return exception;
        }

        Function<Throwable, RuntimeException> conflictException =
                conflictException(latestSnapshot, commitKind, baseEntries, deltaEntries);

        try {
            // check the delta, it is important not to delete and add the same file. Since scan
            // relies on map for deduplication, this may result in the loss of this file
            FileEntry.mergeEntries(deltaEntries);
        } catch (Throwable e) {
            ExceptionUtils.rethrowIfFatalErrorOrOOM(e);
            throw conflictException.apply(e);
        }

        Collection<SimpleFileEntry> mergedEntries;
        try {
            // merge manifest entries and also check if the files we want to delete are still there
            mergedEntries = FileEntry.mergeEntries(allEntries);
        } catch (Throwable e) {
            ExceptionUtils.rethrowIfFatalErrorOrOOM(e);
            return Optional.of(conflictException.apply(e));
        }

        exception = checkDeleteInEntries(mergedEntries, conflictException);
        if (exception.isPresent()) {
            return exception;
        }
        if (commitKind == CommitKind.OVERWRITE) {
            checkBucketKeepSameAfterOverwrite(deltaEntries, mergedEntries);
        }
        return checkTableSpecificConflicts(
                latestSnapshot,
                baseEntries,
                deltaEntries,
                deltaIndexEntries,
                mergedEntries,
                rowIdConflictChecker,
                commitKind);
    }

    protected abstract Optional<RuntimeException> checkTableSpecificConflicts(
            Snapshot latestSnapshot,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> deltaEntries,
            List<IndexManifestEntry> deltaIndexEntries,
            Collection<SimpleFileEntry> mergedEntries,
            @Nullable RowIdConflictChecker rowIdConflictChecker,
            CommitKind commitKind);

    public boolean canSkipDataFileConflictDetection(
            Snapshot latestSnapshot,
            List<ManifestEntry> deltaFiles,
            List<IndexManifestEntry> indexFiles,
            CommitKind commitKind) {
        return false;
    }

    public List<SimpleFileEntry> scanBaseDataFiles(
            Snapshot latestSnapshot,
            List<BinaryRow> changedPartitions,
            List<ManifestEntry> deltaFiles,
            List<IndexManifestEntry> indexFiles,
            CommitKind commitKind,
            @Nullable CommitFailRetryResult previousAttempt,
            boolean hasOverwriteSincePreviousAttempt) {
        return scanChangedPartitions(
                latestSnapshot,
                changedPartitions,
                previousAttempt,
                hasOverwriteSincePreviousAttempt);
    }

    protected List<SimpleFileEntry> scanChangedPartitions(
            Snapshot latestSnapshot,
            List<BinaryRow> changedPartitions,
            @Nullable CommitFailRetryResult previousAttempt,
            boolean hasOverwriteSincePreviousAttempt) {
        if (previousAttempt != null
                && previousAttempt.latestSnapshot != null
                && previousAttempt.baseDataFiles != null
                && !hasOverwriteSincePreviousAttempt) {
            List<SimpleFileEntry> baseDataFiles = new ArrayList<>(previousAttempt.baseDataFiles);
            List<SimpleFileEntry> incremental =
                    commitScanner.readIncrementalChanges(
                            previousAttempt.latestSnapshot, latestSnapshot, changedPartitions);
            if (!incremental.isEmpty()) {
                baseDataFiles.addAll(incremental);
                baseDataFiles = new ArrayList<>(FileEntry.mergeEntries(baseDataFiles));
            }
            return baseDataFiles;
        }
        return commitScanner.readAllEntriesFromChangedPartitions(latestSnapshot, changedPartitions);
    }

    protected CommitScanner commitScanner() {
        return commitScanner;
    }

    public <T extends FileEntry> Map<BinaryRow, Integer> collectUncheckedFixedBucketPartitions(
            List<T> deltaEntries) {
        Map<BinaryRow, Integer> totalBuckets = collectBucketPartitions(deltaEntries);
        totalBuckets.keySet().removeAll(checkedFixedBucketPartitions);
        return totalBuckets;
    }

    public <T extends FileEntry> void checkSameBucketWithinDelta(List<T> deltaEntries) {
        collectBucketPartitions(deltaEntries);
    }

    private <T extends FileEntry> Map<BinaryRow, Integer> collectBucketPartitions(
            List<T> deltaEntries) {
        Map<BinaryRow, Integer> totalBuckets = new HashMap<>();
        for (T entry : deltaEntries) {
            if (entry.kind() != FileKind.ADD || entry.totalBuckets() <= 0) {
                continue;
            }

            Integer previous = totalBuckets.putIfAbsent(entry.partition(), entry.totalBuckets());
            if (previous != null && previous != entry.totalBuckets()) {
                throwBucketNumMismatch(entry.partition(), entry.totalBuckets(), previous);
            }
        }
        return totalBuckets;
    }

    public Optional<RuntimeException> checkSameFixedBucketByTotalBuckets(
            Map<BinaryRow, Integer> expectedTotalBuckets,
            Map<BinaryRow, Integer> previousTotalBuckets) {
        for (Map.Entry<BinaryRow, Integer> entry : expectedTotalBuckets.entrySet()) {
            Integer previous = previousTotalBuckets.get(entry.getKey());
            if (previous != null && !Objects.equals(previous, entry.getValue())) {
                return Optional.of(bucketNumMismatch(entry.getKey(), entry.getValue(), previous));
            }
        }
        checkedFixedBucketPartitions.addAll(expectedTotalBuckets.keySet());
        return Optional.empty();
    }

    private Optional<RuntimeException> checkBucketKeepSame(
            Snapshot latestSnapshot,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> deltaEntries,
            CommitKind commitKind,
            List<SimpleFileEntry> allEntries) {
        if (commitKind == CommitKind.OVERWRITE) {
            return Optional.empty();
        }

        // total buckets within the same partition should remain the same
        Map<BinaryRow, Integer> totalBuckets = new HashMap<>();
        for (SimpleFileEntry entry : allEntries) {
            if (entry.totalBuckets() <= 0) {
                continue;
            }
            if (!totalBuckets.containsKey(entry.partition())) {
                totalBuckets.put(entry.partition(), entry.totalBuckets());
                continue;
            }

            int old = totalBuckets.get(entry.partition());
            if (old == entry.totalBuckets()) {
                continue;
            }

            return Optional.of(
                    conflict(
                            "Total buckets of partition "
                                    + partToSimpleString(partitionType, entry.partition(), "-", 200)
                                    + " changed from "
                                    + old
                                    + " to "
                                    + entry.totalBuckets()
                                    + " without overwrite. Give up committing.",
                            latestSnapshot,
                            commitKind,
                            baseEntries,
                            deltaEntries,
                            null));
        }
        return Optional.empty();
    }

    /**
     * An overwrite may delete only some files of a partition, as a copy-on-write DELETE, UPDATE or
     * MERGE does. The files it adds must then use the bucket number of the files that stay.
     *
     * <p>This check throws directly rather than returning an {@code Optional<RuntimeException>} so
     * that a bucket mismatch bypasses {@code CommitRollback.tryToRollback} even when {@code
     * commit.auto-rollback-enabled} is true.
     */
    private void checkBucketKeepSameAfterOverwrite(
            List<SimpleFileEntry> deltaEntries, Collection<SimpleFileEntry> mergedEntries) {
        Map<BinaryRow, Integer> addedTotalBuckets = collectBucketPartitions(deltaEntries);
        if (addedTotalBuckets.isEmpty()) {
            return;
        }
        for (SimpleFileEntry entry : mergedEntries) {
            Integer added = addedTotalBuckets.get(entry.partition());
            if (added != null && entry.totalBuckets() > 0 && entry.totalBuckets() != added) {
                throwBucketNumMismatch(entry.partition(), added, entry.totalBuckets());
            }
        }
    }

    private void throwBucketNumMismatch(
            BinaryRow partition, int numBuckets, int previousNumBuckets) {
        throw bucketNumMismatch(partition, numBuckets, previousNumBuckets);
    }

    private RuntimeException bucketNumMismatch(
            BinaryRow partition, int numBuckets, int previousNumBuckets) {
        String partInfo =
                partitionType.getFieldCount() > 0
                        ? "partition {" + pathFactory.getPartitionString(partition) + "}"
                        : "table";
        return new RuntimeException(
                String.format(
                        "Try to write %s with a new bucket num %d, but the previous bucket num is %d. "
                                + "Please switch to batch mode, and perform INSERT OVERWRITE to rescale current data layout first.",
                        partInfo, numBuckets, previousNumBuckets));
    }

    private Function<Throwable, RuntimeException> conflictException(
            Snapshot latestSnapshot,
            CommitKind commitKind,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> deltaEntries) {
        return e ->
                conflict(
                        "File deletion conflicts detected! Give up committing.",
                        latestSnapshot,
                        commitKind,
                        baseEntries,
                        deltaEntries,
                        e);
    }

    /**
     * Builds the conflict exception to throw and logs it. The WARN record is a single line with
     * what conflicted and where, so line-based log filters keep it; the full entry lists are only
     * built and logged when DEBUG is enabled.
     */
    protected final RuntimeException conflict(
            String message,
            Snapshot latestSnapshot,
            CommitKind commitKind,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> changes,
            @Nullable Throwable cause) {
        String summary =
                summary(
                        message,
                        "commit kind "
                                + commitKind
                                + ", latest snapshot "
                                + latestSnapshot.id()
                                + ", ",
                        latestSnapshot.commitUser(),
                        baseEntries,
                        changes,
                        cause);
        LOG.warn(summary.replaceAll("\\s*\\n\\s*", " "));
        boolean debug = LOG.isDebugEnabled();
        Pair<RuntimeException, RuntimeException> exceptions =
                createConflictException(summary, baseEntries, changes, cause, debug);
        if (debug) {
            LOG.debug("Full conflict details:", exceptions.getLeft());
        }
        return exceptions.getRight();
    }

    private Optional<RuntimeException> checkDeleteInEntries(
            Collection<SimpleFileEntry> mergedEntries,
            Function<Throwable, RuntimeException> exceptionFunction) {
        try {
            for (SimpleFileEntry entry : mergedEntries) {
                checkState(
                        entry.kind() != FileKind.DELETE,
                        "Trying to delete file %s for table %s which is not previously added.",
                        entry.fileName(),
                        tableName);
            }
        } catch (Throwable e) {
            ExceptionUtils.rethrowIfFatalErrorOrOOM(e);
            Optional<RuntimeException> exception = checkConflictForPartitionExpire(mergedEntries);
            if (exception.isPresent()) {
                return exception;
            }
            return Optional.of(exceptionFunction.apply(e));
        }
        return Optional.empty();
    }

    private Optional<RuntimeException> checkConflictForPartitionExpire(
            Collection<SimpleFileEntry> mergedEntries) {
        if (partitionExpire != null && partitionExpire.isValueExpiration()) {
            Set<BinaryRow> deletedPartitions = new HashSet<>();
            for (SimpleFileEntry entry : mergedEntries) {
                if (entry.kind() == FileKind.DELETE) {
                    deletedPartitions.add(entry.partition());
                }
            }
            if (partitionExpire.isValueAllExpired(deletedPartitions)) {
                List<String> expiredPartitions =
                        deletedPartitions.stream()
                                .map(
                                        partition ->
                                                partToSimpleString(
                                                        partitionType, partition, "-", 200))
                                .collect(Collectors.toList());
                return Optional.of(
                        new RuntimeException(
                                "You are writing data to expired partitions, and you can filter this data to avoid job failover."
                                        + " Otherwise, continuous expired records will cause the job to failover restart continuously."
                                        + " Expired partitions are: "
                                        + expiredPartitions));
            }
        }
        return Optional.empty();
    }

    static List<SimpleFileEntry> buildBaseEntriesWithDV(
            List<SimpleFileEntry> baseEntries, List<IndexManifestEntry> baseIndexEntries) {
        if (baseEntries.isEmpty()) {
            return Collections.emptyList();
        }

        Map<String, String> fileNameToDVFileName = new HashMap<>();
        for (IndexManifestEntry indexManifestEntry : baseIndexEntries) {
            // Should not attach DELETE type dv index for base file.
            if (!indexManifestEntry.kind().equals(FileKind.DELETE)) {
                IndexFileMeta indexFile = indexManifestEntry.indexFile();
                LinkedHashMap<String, DeletionVectorMeta> dvRanges = indexFile.dvRanges();
                if (dvRanges != null) {
                    for (DeletionVectorMeta value : dvRanges.values()) {
                        checkState(
                                !fileNameToDVFileName.containsKey(value.dataFileName()),
                                "One file should correspond to only one dv entry.");
                        fileNameToDVFileName.put(value.dataFileName(), indexFile.fileName());
                    }
                }
            }
        }

        // Attach dv name to file entries.
        List<SimpleFileEntry> entriesWithDV = new ArrayList<>(baseEntries.size());
        for (SimpleFileEntry fileEntry : baseEntries) {
            entriesWithDV.add(
                    new SimpleFileEntryWithDV(
                            fileEntry, fileNameToDVFileName.get(fileEntry.fileName())));
        }
        return entriesWithDV;
    }

    static List<SimpleFileEntry> buildDeltaEntriesWithDV(
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> deltaEntries,
            List<IndexManifestEntry> deltaIndexEntries) {
        if (deltaEntries.isEmpty() && deltaIndexEntries.isEmpty()) {
            return Collections.emptyList();
        }

        List<SimpleFileEntry> entriesWithDV = new ArrayList<>(deltaEntries.size());

        // One file may correspond to more than one dv entries, for example, delete the old dv, and
        // create a new one.
        Map<String, List<IndexManifestEntry>> fileNameToDVEntry = new HashMap<>();
        for (IndexManifestEntry deltaIndexEntry : deltaIndexEntries) {
            LinkedHashMap<String, DeletionVectorMeta> dvRanges =
                    deltaIndexEntry.indexFile().dvRanges();
            if (dvRanges != null) {
                for (DeletionVectorMeta meta : dvRanges.values()) {
                    fileNameToDVEntry.putIfAbsent(meta.dataFileName(), new ArrayList<>());
                    fileNameToDVEntry.get(meta.dataFileName()).add(deltaIndexEntry);
                }
            }
        }

        Set<String> fileNotInDeltaEntries = new HashSet<>(fileNameToDVEntry.keySet());
        // 1. Attach dv name to delta file entries.
        for (SimpleFileEntry fileEntry : deltaEntries) {
            if (fileNameToDVEntry.containsKey(fileEntry.fileName())) {
                List<IndexManifestEntry> dvs = fileNameToDVEntry.get(fileEntry.fileName());
                checkState(dvs.size() == 1, "Delta entry only can have one dv file");
                entriesWithDV.add(
                        new SimpleFileEntryWithDV(fileEntry, dvs.get(0).indexFile().fileName()));
                fileNotInDeltaEntries.remove(fileEntry.fileName());
            } else {
                entriesWithDV.add(new SimpleFileEntryWithDV(fileEntry, null));
            }
        }

        // 2. For file not in delta entries, build entry with dv with baseEntries.
        if (!fileNotInDeltaEntries.isEmpty()) {
            Map<String, SimpleFileEntry> fileNameToFileEntry = new HashMap<>();
            for (SimpleFileEntry baseEntry : baseEntries) {
                if (baseEntry.kind().equals(FileKind.ADD)) {
                    fileNameToFileEntry.put(baseEntry.fileName(), baseEntry);
                }
            }

            for (String fileName : fileNotInDeltaEntries) {
                SimpleFileEntryWithDV simpleFileEntry =
                        (SimpleFileEntryWithDV) fileNameToFileEntry.get(fileName);
                checkState(
                        simpleFileEntry != null,
                        String.format(
                                "Trying to create deletion vector on file %s which is not previously added.",
                                fileName));
                List<IndexManifestEntry> dvEntries = fileNameToDVEntry.get(fileName);
                // If dv entry's type id DELETE, add DELETE<f, dv>
                // If dv entry's type id ADD, add ADD<f, dv>
                for (IndexManifestEntry dvEntry : dvEntries) {
                    entriesWithDV.add(
                            new SimpleFileEntryWithDV(
                                    dvEntry.kind().equals(FileKind.ADD)
                                            ? simpleFileEntry
                                            : simpleFileEntry.toDelete(),
                                    dvEntry.indexFile().fileName()));
                }

                // If one file correspond to only one dv entry and the type is ADD,
                // we need to add a DELETE<f, null>.
                // This happens when create a dv for a file that doesn't have dv before.
                if (dvEntries.size() == 1 && dvEntries.get(0).kind().equals(FileKind.ADD)) {
                    entriesWithDV.add(new SimpleFileEntryWithDV(simpleFileEntry.toDelete(), null));
                }
            }
        }

        return entriesWithDV;
    }

    /**
     * Construct detailed conflict exception. The returned exception is formed of (full exception,
     * simplified exception), The simplified exception is generated when the entry length is larger
     * than the max limit.
     */
    protected final Pair<RuntimeException, RuntimeException> createConflictException(
            String message,
            String baseCommitUser,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> changes,
            @Nullable Throwable cause) {
        return createConflictException(
                summary(message, "", baseCommitUser, baseEntries, changes, cause),
                baseEntries,
                changes,
                cause,
                true);
    }

    private String summary(
            String message,
            String context,
            String baseCommitUser,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> changes,
            @Nullable Throwable cause) {
        String summary =
                message
                        + "\nConflict summary: "
                        + context
                        + "base commit user "
                        + baseCommitUser
                        + ", current commit user "
                        + commitUser
                        + ", "
                        + baseEntries.size()
                        + " base entries, "
                        + changes.size()
                        + " changes.";
        if (cause != null && cause.getMessage() != null) {
            summary += "\nCause: " + cause.getMessage();
        }
        return summary;
    }

    /**
     * Returns (full exception, exception to throw). The thrown one lists at most {@code
     * MAX_ENTRIES} entries of each kind; the full one lists all of them, and is only built when
     * {@code buildFull} is set, otherwise it is the same as the thrown one.
     */
    private Pair<RuntimeException, RuntimeException> createConflictException(
            String summary,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> changes,
            @Nullable Throwable cause,
            boolean buildFull) {
        RuntimeException limited =
                buildConflictException(summary, baseEntries, changes, MAX_ENTRIES, cause);
        boolean truncated = baseEntries.size() > MAX_ENTRIES || changes.size() > MAX_ENTRIES;
        RuntimeException full =
                buildFull && truncated
                        ? buildConflictException(
                                summary, baseEntries, changes, Integer.MAX_VALUE, cause)
                        : limited;
        return Pair.of(full, limited);
    }

    private RuntimeException buildConflictException(
            String summary,
            List<SimpleFileEntry> baseEntries,
            List<SimpleFileEntry> changes,
            int limit,
            @Nullable Throwable cause) {
        String message =
                summary
                        + "\n\n"
                        + POSSIBLE_CAUSES
                        + "\n\n"
                        + entriesToString("Base entries are:", baseEntries, limit)
                        + "\n\n"
                        + entriesToString("Changes are:", changes, limit);
        if (baseEntries.size() > limit || changes.size() > limit) {
            message +=
                    "\n\nThe entry lists above are not fully displayed. Enable DEBUG logging for "
                            + ConflictDetection.class.getName()
                            + " to get the full lists in taskmanager.log.";
        }
        return new RuntimeException(message, cause);
    }

    private String entriesToString(String title, List<SimpleFileEntry> entries, int limit) {
        return title
                + "\n"
                + entries.stream()
                        .limit(limit)
                        .map(this::fileEntryToString)
                        .collect(Collectors.joining("\n"));
    }

    /**
     * Converts a file entry to a string with a readable partition, falling back to its original
     * representation if partition formatting fails.
     */
    protected final String fileEntryToString(SimpleFileEntry entry) {
        if (partitionType.getFieldCount() == 0) {
            return entry.toStringWithPartition("<non-partitioned>");
        }
        String partitionString;
        try {
            partitionString = pathFactory.getPartitionString(entry.partition());
        } catch (RuntimeException e) {
            // fallback to original representation
            return entry.toString();
        }
        return entry.toStringWithPartition(partitionString);
    }

    /** Factory to create {@link ConflictDetection}. */
    public interface Factory {
        ConflictDetection create(CommitScanner scanner);
    }
}
