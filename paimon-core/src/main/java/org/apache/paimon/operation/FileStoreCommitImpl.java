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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.RefreshState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.Snapshot.CommitKind;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.IndexManifestFile;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.operation.Lock.AcquireMode;
import org.apache.paimon.operation.commit.CommitChanges;
import org.apache.paimon.operation.commit.CommitChangesProvider;
import org.apache.paimon.operation.commit.CommitCleaner;
import org.apache.paimon.operation.commit.CommitResult;
import org.apache.paimon.operation.commit.CommitRollback;
import org.apache.paimon.operation.commit.CommitScanner;
import org.apache.paimon.operation.commit.ConflictDetection;
import org.apache.paimon.operation.commit.DataEvolutionChangesProvider;
import org.apache.paimon.operation.commit.DataEvolutionRowRangeConflictException;
import org.apache.paimon.operation.commit.DiscardingCompactChangesProvider;
import org.apache.paimon.operation.commit.ManifestEntryChanges;
import org.apache.paimon.operation.commit.PrimaryKeyConflictDetection;
import org.apache.paimon.operation.commit.RetryCommitResult;
import org.apache.paimon.operation.commit.RetryCommitResult.AppendDeltaManifest;
import org.apache.paimon.operation.commit.RetryCommitResult.CommitFailRetryResult;
import org.apache.paimon.operation.commit.RetryCommitResult.ManifestMergeResult;
import org.apache.paimon.operation.commit.RowIdConflictChecker;
import org.apache.paimon.operation.commit.RowTrackingCommitUtils.RowTrackingAssigned;
import org.apache.paimon.operation.commit.SnapshotConflictChecker;
import org.apache.paimon.operation.commit.SnapshotConflictChecker.BucketCompactionConflictException;
import org.apache.paimon.operation.commit.SnapshotConflictChecker.StrictModeHistoryExpiredException;
import org.apache.paimon.operation.commit.SuccessCommitResult;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.operation.metrics.CommitStats;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.stats.StatsFileHandler;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.sink.CommitCallback;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitPreCallback;
import org.apache.paimon.tag.TagPeriodHandler;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CompactedChangelogPathResolver;
import org.apache.paimon.utils.DataFilePathFactories;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.FileOperationThreadPool;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.IndexFilePathFactories;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.ListUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RetryWaiter;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.manifest.ManifestEntry.nullableRecordCount;
import static org.apache.paimon.manifest.ManifestEntry.recordCountAdd;
import static org.apache.paimon.manifest.ManifestEntry.recordCountDelete;
import static org.apache.paimon.operation.commit.ManifestEntryChanges.changedPartitions;
import static org.apache.paimon.operation.commit.RowTrackingCommitUtils.assignRowTracking;
import static org.apache.paimon.partition.PartitionPredicate.createBinaryPartitions;
import static org.apache.paimon.partition.PartitionPredicate.createPartitionPredicate;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * Default implementation of {@link FileStoreCommit}.
 *
 * <p>This class provides an atomic commit method to the user.
 *
 * <ol>
 *   <li>Before calling {@link #commit}, if user cannot determine if this commit is done before,
 *       user should first call {@link #filterCommitted}.
 *   <li>Before committing, it will first check for conflicts by checking if all files to be removed
 *       currently exists, and if modified files have overlapping key ranges with existing files.
 *   <li>The bound {@link SnapshotCommit} protects validation and preparation with its lock, then
 *       atomically publishes the snapshot through the catalog or file system.
 *   <li>If commit fails due to conflicts or exception it tries its best to clean up and aborts.
 *   <li>If atomic rename fails it tries again after reading the latest snapshot from step 2.
 * </ol>
 *
 * <p>NOTE: If you want to modify this class, any exception during commit MUST NOT BE IGNORED. They
 * must be thrown to restart the job. It is recommended to run FileStoreCommitTest thousands of
 * times to make sure that your changes are correct.
 */
public class FileStoreCommitImpl implements FileStoreCommit {

    private static final Logger LOG = LoggerFactory.getLogger(FileStoreCommitImpl.class);

    private enum RowIdCheck {
        DEFAULT,
        MATERIALIZE_DV,
        RANGE_SORT
    }

    private final SnapshotCommit snapshotCommit;
    private final FileIO fileIO;
    private final SchemaManager schemaManager;
    private final String tableName;
    private final String commitUser;
    private final RowType partitionType;
    private final CoreOptions options;
    private final FileStorePathFactory pathFactory;
    private final SnapshotManager snapshotManager;
    private final ManifestFile manifestFile;
    private final ManifestList manifestList;
    private final IndexManifestFile indexManifestFile;
    @Nullable private final CommitRollback rollback;
    private final CommitScanner scanner;
    private final List<CommitPreCallback> commitPreCallbacks;
    private final List<CommitCallback> commitCallbacks;
    private final StatsFileHandler statsFileHandler;
    private final BucketMode bucketMode;
    private final RetryWaiter retryWaiter;
    private final InternalRowPartitionComputer partitionComputer;
    private final SnapshotConflictChecker snapshotConflictChecker;
    private final ConflictDetection conflictDetection;
    private final CommitCleaner commitCleaner;

    /** True while the compact phase of a recovered compaction is being committed. */
    private boolean committingCompactRecovery = false;

    private boolean ignoreEmptyCommit;
    private CommitMetrics commitMetrics;
    private boolean appendCommitCheckConflict = false;
    private RowIdCheck rowIdCheck = RowIdCheck.DEFAULT;
    @Nullable private RuntimeException rangeSortConflict;
    private long lastCommittedSnapshotId = -1L;
    private long lastCommittedSchemaId = -1L;
    @Nullable private Snapshot.Operation operation;
    @Nullable private IOManager ioManager;

    public FileStoreCommitImpl(
            SnapshotCommit snapshotCommit,
            FileIO fileIO,
            SchemaManager schemaManager,
            String tableName,
            String commitUser,
            RowType partitionType,
            CoreOptions options,
            FileStorePathFactory pathFactory,
            SnapshotManager snapshotManager,
            ManifestFile.Factory manifestFileFactory,
            ManifestList.Factory manifestListFactory,
            IndexManifestFile.Factory indexManifestFileFactory,
            Supplier<FileStoreScan> scanSupplier,
            StatsFileHandler statsFileHandler,
            BucketMode bucketMode,
            List<CommitPreCallback> commitPreCallbacks,
            List<CommitCallback> commitCallbacks,
            ConflictDetection.Factory conflictDetectFactory,
            @Nullable CommitRollback rollback) {
        this.snapshotCommit = snapshotCommit;
        this.fileIO = fileIO;
        this.schemaManager = schemaManager;
        this.tableName = tableName;
        this.commitUser = commitUser;
        this.partitionType = partitionType;
        this.options = options;
        this.pathFactory = pathFactory;
        this.snapshotManager = snapshotManager;
        this.manifestFile = manifestFileFactory.create();
        this.manifestList = manifestListFactory.create();
        this.indexManifestFile = indexManifestFileFactory.create();
        this.rollback = rollback;
        this.scanner =
                new CommitScanner(
                        scanSupplier, schemaManager, snapshotManager, indexManifestFile, options);
        this.commitPreCallbacks = commitPreCallbacks;
        this.commitCallbacks = commitCallbacks;
        this.retryWaiter =
                new RetryWaiter(options.commitMinRetryWait(), options.commitMaxRetryWait());
        this.partitionComputer =
                new InternalRowPartitionComputer(
                        options.partitionDefaultName(),
                        partitionType,
                        partitionType.getFieldNames().toArray(new String[0]),
                        options.legacyPartitionName());
        this.ignoreEmptyCommit = true;
        this.commitMetrics = null;
        this.statsFileHandler = statsFileHandler;
        this.bucketMode = bucketMode;
        this.conflictDetection = conflictDetectFactory.create(scanner);
        this.snapshotConflictChecker =
                new SnapshotConflictChecker(
                        snapshotManager,
                        commitUser,
                        scanner,
                        options.dataEvolutionEnabled(),
                        options.commitLastSafeSnapshot()
                                .filter(ignored -> options.commitStrictModeEnabled())
                                .orElse(null),
                        conflictDetection instanceof PrimaryKeyConflictDetection
                                && options.deletionVectorsEnabled()
                                && !options.writeOnly());
        this.commitCleaner = new CommitCleaner(manifestList, manifestFile, indexManifestFile);
    }

    /** Run metadata preparation and publication with the given lock acquisition policy. */
    public <T> T runWithLock(Callable<T> callable, AcquireMode mode) {
        try {
            return snapshotCommit.runWithLock(callable, mode);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to run commit with table lock.", e);
        }
    }

    @Override
    public FileStoreCommit withIOManager(IOManager ioManager) {
        this.ioManager = ioManager;
        return this;
    }

    @Override
    public FileStoreCommit ignoreEmptyCommit(boolean ignoreEmptyCommit) {
        this.ignoreEmptyCommit = ignoreEmptyCommit;
        return this;
    }

    @Override
    public FileStoreCommit withPartitionExpire(PartitionExpire partitionExpire) {
        this.conflictDetection.withPartitionExpire(partitionExpire);
        return this;
    }

    @Override
    public FileStoreCommit appendCommitCheckConflict(boolean appendCommitCheckConflict) {
        this.appendCommitCheckConflict = appendCommitCheckConflict;
        return this;
    }

    @Override
    public FileStoreCommit materializeDvRowIdCheck() {
        rowIdCheck = RowIdCheck.MATERIALIZE_DV;
        return this;
    }

    @Override
    public FileStoreCommit dataEvolutionRangeSortCheck() {
        rowIdCheck = RowIdCheck.RANGE_SORT;
        return this;
    }

    @Override
    public void setMaterializedTableRefresh(boolean enabled) {
        conflictDetection.setMaterializedTableRefresh(enabled);
    }

    @Override
    public boolean isRangeSortConflict(RuntimeException failure) {
        return rangeSortConflict != null && rangeSortConflict == failure;
    }

    @Override
    public FileStoreCommit withOperation(Snapshot.Operation operation) {
        this.operation = operation;
        return this;
    }

    @Nullable
    @Override
    public Snapshot.Operation operation() {
        return operation;
    }

    @Override
    public List<ManifestCommittable> filterCommitted(List<ManifestCommittable> committables) {
        // nothing to filter, fast exit
        if (committables.isEmpty()) {
            return committables;
        }

        for (int i = 1; i < committables.size(); i++) {
            checkArgument(
                    committables.get(i).identifier() > committables.get(i - 1).identifier(),
                    "Committables must be sorted according to identifiers before filtering. This is unexpected.");
        }

        Optional<Long> lastSafeSnapshot = options.commitLastSafeSnapshot();
        Optional<Snapshot> latestSnapshot;
        if (lastSafeSnapshot.isPresent()) {
            latestSnapshot =
                    snapshotManager.latestSnapshotOfUser(
                            commitUser,
                            snapshotManager.latestSnapshotId(),
                            lastSafeSnapshot.get() + 1);
        } else {
            latestSnapshot = snapshotManager.latestSnapshotOfUser(commitUser);
        }

        if (latestSnapshot.isPresent()) {
            List<ManifestCommittable> result = new ArrayList<>();
            for (ManifestCommittable committable : committables) {
                // if committable is newer than latest snapshot, then it hasn't been committed
                if (committable.identifier() > latestSnapshot.get().commitIdentifier()) {
                    result.add(committable);
                } else {
                    commitCallbacks.forEach(callback -> callback.retry(committable));
                    Snapshot snapshot = latestSnapshot.get();
                    if (committable.identifier() == snapshot.commitIdentifier()
                            && (snapshot.commitKind() == CommitKind.APPEND
                                    || snapshot.commitKind() == CommitKind.OVERWRITE)) {
                        ManifestCommittable recovery = recoverCompact(committable);
                        if (recovery != null) {
                            result.add(recovery);
                        }
                    }
                }
            }
            return result;
        } else {
            // if there is no previous snapshots then nothing should be filtered
            return committables;
        }
    }

    @Nullable
    private ManifestCommittable recoverCompact(ManifestCommittable committable) {
        List<CommitMessage> messages = new ArrayList<>();
        Set<Path> outputs = new HashSet<>();
        DataFilePathFactories dataFactories = new DataFilePathFactories(pathFactory);
        IndexFilePathFactories indexFactories = new IndexFilePathFactories(pathFactory);
        for (CommitMessage message : committable.fileCommittables()) {
            CompactIncrement compact = ((CommitMessageImpl) message).compactIncrement();
            if (compact.isEmpty()) {
                continue;
            }
            messages.add(
                    new CommitMessageImpl(
                            message.partition(),
                            message.bucket(),
                            message.totalBuckets(),
                            DataIncrement.emptyIncrement(),
                            compact,
                            message.checkFromSnapshot()));
            DataFilePathFactory dataFactory =
                    dataFactories.get(message.partition(), message.bucket());
            compact.compactAfter().forEach(file -> outputs.addAll(file.collectFiles(dataFactory)));
            compact.changelogFiles()
                    .forEach(file -> outputs.addAll(file.collectFiles(dataFactory)));
            IndexPathFactory indexFactory =
                    indexFactories.get(message.partition(), message.bucket());
            compact.newIndexFiles().forEach(file -> outputs.add(indexFactory.toPath(file)));
        }
        if (messages.isEmpty()) {
            return null;
        }
        if (snapshotConflictChecker.hasCompactionWithoutBaseline(messages)) {
            // Messages from older serializer versions do not carry the restored snapshot, so the
            // bucket history cannot be checked. Ordinary commits still reject such messages.
            LOG.warn(
                    "Skipping compaction recovery for table {}, user {}, identifier {}: a compaction message has no restored snapshot to check the bucket history against",
                    tableName,
                    commitUser,
                    committable.identifier());
            return null;
        }
        // An expired or orphan-cleaned output cannot be replayed. Skip the whole identifier,
        // rather than publishing only some of its buckets. I/O failures must still fail recovery.
        for (Path output : outputs) {
            Path physicalPath =
                    CompactedChangelogPathResolver.resolveCompactedChangelogPath(output);
            try {
                if (!fileIO.exists(physicalPath)) {
                    LOG.warn(
                            "Skipping compaction recovery for table {}, user {}, identifier {}: output {} is missing",
                            tableName,
                            commitUser,
                            committable.identifier(),
                            physicalPath);
                    return null;
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        if (!compactInputsStillLive(committable) || !compactIndexDeletionsStillLive(committable)) {
            return null;
        }
        return new CompactRecoveryCommittable(committable, messages);
    }

    /**
     * A concurrent compaction may already have removed or upgraded some compact-before files.
     * Replaying such an increment would fail conflict detection on every restart, so only recover
     * it when all of its inputs are still live in the latest snapshot with the same {@link
     * FileEntry.Identifier}. Conflict detection compares the full identifier, so an in-place level
     * upgrade that keeps the file name still makes the recovery stale.
     */
    private boolean compactInputsStillLive(ManifestCommittable committable) {
        Set<FileEntry.Identifier> inputs = new HashSet<>();
        Set<String> inputNames = new HashSet<>();
        Set<BinaryRow> partitions = new HashSet<>();
        for (CommitMessage message : committable.fileCommittables()) {
            Integer totalBuckets = message.totalBuckets();
            for (DataFileMeta file :
                    ((CommitMessageImpl) message).compactIncrement().compactBefore()) {
                inputs.add(
                        ManifestEntry.create(
                                        FileKind.DELETE,
                                        message.partition(),
                                        message.bucket(),
                                        totalBuckets == null ? 0 : totalBuckets,
                                        file)
                                .identifier());
                inputNames.add(file.fileName());
                partitions.add(message.partition());
            }
        }
        if (inputs.isEmpty()) {
            return true;
        }
        Snapshot latest = snapshotManager.latestSnapshot();
        Set<FileEntry.Identifier> live = new HashSet<>();
        if (latest != null) {
            for (SimpleFileEntry entry :
                    scanner.readAllEntriesFromDataFiles(
                            latest, new ArrayList<>(partitions), inputNames)) {
                if (entry.kind() == FileKind.ADD) {
                    live.add(entry.identifier());
                }
            }
        }
        for (FileEntry.Identifier input : inputs) {
            if (!live.contains(input)) {
                LOG.warn(
                        "Skipping compaction recovery for table {}, user {}, identifier {}: input {} was removed or changed by a concurrent commit",
                        tableName,
                        commitUser,
                        committable.identifier(),
                        input);
                return false;
            }
        }
        return true;
    }

    /**
     * A compact increment can also delete index files, even without any compact-before file. A
     * concurrent commit such as DROP GLOBAL INDEX may already have removed such an index, and the
     * index manifest combiners reject deleting a missing or changed entry on every restart. Only
     * recover the increment when each deleted index file is still live in the latest snapshot.
     */
    private boolean compactIndexDeletionsStillLive(ManifestCommittable committable) {
        List<IndexManifestEntry> deletions = new ArrayList<>();
        for (CommitMessage message : committable.fileCommittables()) {
            for (IndexFileMeta file :
                    ((CommitMessageImpl) message).compactIncrement().deletedIndexFiles()) {
                deletions.add(
                        new IndexManifestEntry(
                                FileKind.DELETE, message.partition(), message.bucket(), file));
            }
        }
        if (deletions.isEmpty()) {
            return true;
        }
        Snapshot latest = snapshotManager.latestSnapshot();
        Map<String, IndexManifestEntry> live = new HashMap<>();
        if (latest != null && latest.indexManifest() != null) {
            for (IndexManifestEntry entry : indexManifestFile.read(latest.indexManifest())) {
                live.put(entry.indexFile().fileName(), entry);
            }
        }
        for (IndexManifestEntry deletion : deletions) {
            IndexManifestEntry current = live.get(deletion.indexFile().fileName());
            if (current == null
                    || !current.partition().equals(deletion.partition())
                    || current.bucket() != deletion.bucket()
                    || !current.indexFile().equals(deletion.indexFile())) {
                LOG.warn(
                        "Skipping compaction recovery for table {}, user {}, identifier {}: deleted index file {} was removed or changed by a concurrent commit",
                        tableName,
                        commitUser,
                        committable.identifier(),
                        deletion.indexFile().fileName());
                return false;
            }
        }
        return true;
    }

    /**
     * Conflict detection rejected a recovered compaction. A concurrent commit changed the files it
     * would replace, so replaying it would fail the same way after every restart.
     */
    private static class StaleCompactRecoveryException extends RuntimeException {

        private StaleCompactRecoveryException(RuntimeException conflict) {
            super(conflict.getMessage(), conflict);
        }
    }

    /**
     * Commits the compact phase of a committable. A conflict on a recovered compaction drops that
     * recovery with a warning: a concurrent commit changed the files it would replace, so a restart
     * would replay it and fail the same way. Other failures still propagate.
     *
     * @return the number of attempts, or -1 if the recovered compaction was dropped
     */
    private int tryCommitCompact(
            ManifestCommittable committable,
            CommitChangesProvider compactProvider,
            Map<Pair<BinaryRow, Integer>, Long> compactionBaselines) {
        committingCompactRecovery = committable instanceof CompactRecoveryCommittable;
        try {
            return tryCommit(
                    compactProvider,
                    compactionBaselines,
                    committable.identifier(),
                    committable.watermark(),
                    committable.properties(),
                    null,
                    CommitKind.COMPACT,
                    false,
                    true,
                    null);
        } catch (StaleCompactRecoveryException e) {
            // The compaction is optional work: drop it so the job can make progress.
            // Its output files are left for orphan file cleanup.
            LOG.warn(
                    "Skipping compaction recovery for table {}, user {}, identifier {}: {}",
                    tableName,
                    commitUser,
                    committable.identifier(),
                    e.getMessage());
            return -1;
        } finally {
            committingCompactRecovery = false;
        }
    }

    /** Runtime-only marker: the first phase was published, even if empty commits are enabled. */
    private static class CompactRecoveryCommittable extends ManifestCommittable {

        private CompactRecoveryCommittable(
                ManifestCommittable original, List<CommitMessage> messages) {
            super(
                    original.identifier(),
                    original.watermark(),
                    messages,
                    new HashMap<>(original.properties()));
        }
    }

    @Override
    public int commit(
            ManifestCommittable committable,
            boolean checkAppendFiles,
            @Nullable RefreshState refreshState) {
        LOG.info(
                "Ready to commit to table {}, number of commit messages: {}",
                tableName,
                committable.fileCommittables().size());
        if (LOG.isDebugEnabled()) {
            LOG.debug("Ready to commit\n{}", committable);
        }

        long started = System.nanoTime();
        int generatedSnapshot = 0;
        int attempts = 0;

        List<CommitMessage> commitMessages = committable.fileCommittables();
        Map<Pair<BinaryRow, Integer>, Long> compactionBaselines =
                prepareConflictChecks(commitMessages);
        ManifestEntryChanges changes = collectChanges(commitMessages);
        List<ManifestEntry> committedCompactFiles = changes.compactTableFiles;
        Set<Pair<BinaryRow, Integer>> materializedBuckets = materializedBuckets(commitMessages);
        try {
            List<SimpleFileEntry> appendSimpleEntries =
                    SimpleFileEntry.from(changes.appendTableFiles);
            if (!(committable instanceof CompactRecoveryCommittable)
                    && (refreshState != null
                            || !ignoreEmptyCommit
                            || !changes.appendTableFiles.isEmpty()
                            || !changes.appendChangelog.isEmpty()
                            || !changes.appendIndexFiles.isEmpty())) {
                CommitKind commitKind = CommitKind.APPEND;
                if (appendCommitCheckConflict
                        || conflictDetection.shouldCheckAppendFiles(appendSimpleEntries)) {
                    checkAppendFiles = true;
                }

                boolean allowRollback = false;
                if (conflictDetection.shouldBeOverwriteCommit(
                        appendSimpleEntries, changes.appendIndexFiles)) {
                    commitKind = CommitKind.OVERWRITE;
                    checkAppendFiles = true;
                    allowRollback = true;
                }
                if (conflictDetection.shouldCheckRowIdFromSnapshot(commitKind)) {
                    checkAppendFiles = true;
                    allowRollback = true;
                }
                if (changes.appendIndexFiles.stream()
                        .anyMatch(
                                entry ->
                                        entry.kind() == FileKind.ADD
                                                && entry.indexFile().globalIndexMeta() != null)) {
                    checkAppendFiles = true;
                }

                attempts +=
                        tryCommit(
                                dataEvolutionChangesProvider(
                                        new CommitChanges(
                                                changes.appendTableFiles,
                                                changes.appendChangelog,
                                                changes.appendIndexFiles),
                                        commitKind,
                                        Collections.emptySet()),
                                emptyMap(),
                                committable.identifier(),
                                committable.watermark(),
                                committable.properties(),
                                refreshState,
                                commitKind,
                                allowRollback,
                                checkAppendFiles,
                                null);
                generatedSnapshot += 1;
            }

            if (!changes.compactTableFiles.isEmpty()
                    || !changes.compactChangelog.isEmpty()
                    || !changes.compactIndexFiles.isEmpty()) {
                CommitChangesProvider compactProvider =
                        compactChangesProvider(changes, materializedBuckets, commitMessages);
                int compactAttempts =
                        tryCommitCompact(committable, compactProvider, compactionBaselines);
                if (compactAttempts < 0) {
                    committedCompactFiles = Collections.emptyList();
                } else {
                    attempts += compactAttempts;
                    if (compactProvider instanceof DiscardingCompactChangesProvider) {
                        committedCompactFiles =
                                ((DiscardingCompactChangesProvider) compactProvider)
                                        .retainedOriginalFiles();
                    }
                    generatedSnapshot += 1;
                }
            }
        } finally {
            long commitDuration = (System.nanoTime() - started) / 1_000_000;
            LOG.info(
                    "Finished (Uncertain of success) commit to table {}, duration {} ms",
                    tableName,
                    commitDuration);
            if (this.commitMetrics != null) {
                reportCommit(
                        changes.appendTableFiles,
                        changes.appendChangelog,
                        committedCompactFiles,
                        changes.compactChangelog,
                        commitDuration,
                        generatedSnapshot,
                        attempts,
                        lastCommittedSnapshotId,
                        lastCommittedSchemaId);
            }
        }
        return generatedSnapshot;
    }

    private void reportCommit(
            List<ManifestEntry> appendTableFiles,
            List<ManifestEntry> appendChangelogFiles,
            List<ManifestEntry> compactTableFiles,
            List<ManifestEntry> compactChangelogFiles,
            long commitDuration,
            int generatedSnapshots,
            int attempts,
            long lastCommittedSnapshotId,
            long lastCommittedSchemaId) {
        CommitStats commitStats =
                new CommitStats(
                        appendTableFiles,
                        appendChangelogFiles,
                        compactTableFiles,
                        compactChangelogFiles,
                        commitDuration,
                        generatedSnapshots,
                        attempts,
                        lastCommittedSnapshotId,
                        lastCommittedSchemaId);
        commitMetrics.reportCommit(commitStats);
    }

    @Override
    public int overwritePartition(
            Map<String, String> partition,
            ManifestCommittable committable,
            @Nullable RefreshState refreshState) {
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Ready to overwrite partition {}\nManifestCommittable: {}",
                    partition,
                    committable);
        }
        return overwritePartition(
                () -> {
                    Predicate partitionPredicate =
                            createPartitionPredicate(
                                    partition, partitionType, options.partitionDefaultName());
                    return PartitionPredicate.fromPredicate(partitionType, partitionPredicate);
                },
                committable,
                refreshState);
    }

    @Override
    public int overwriteStaticPartitions(
            List<BinaryRow> staticPartitions,
            ManifestCommittable committable,
            @Nullable RefreshState refreshState) {
        checkArgument(!staticPartitions.isEmpty(), "Partitions list cannot be empty.");
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Ready to overwrite partitions {}\nManifestCommittable: {}",
                    staticPartitions,
                    committable);
        }
        return overwritePartition(
                () -> PartitionPredicate.fromMultiple(partitionType, staticPartitions),
                committable,
                refreshState);
    }

    private int overwritePartition(
            Supplier<PartitionPredicate> staticPartitionFilter,
            ManifestCommittable committable,
            @Nullable RefreshState refreshState) {
        LOG.info(
                "Ready to overwrite to table {}, number of commit messages: {}",
                tableName,
                committable.fileCommittables().size());

        long started = System.nanoTime();
        int generatedSnapshot = 0;
        int attempts = 0;

        Map<Pair<BinaryRow, Integer>, Long> compactionBaselines =
                prepareConflictChecks(committable.fileCommittables());
        ManifestEntryChanges changes = collectChanges(committable.fileCommittables());
        boolean dynamicOverwrite =
                partitionType.getFieldCount() > 0 && options.dynamicPartitionOverwrite();
        if (refreshState != null && dynamicOverwrite && changes.appendTableFiles.isEmpty()) {
            // No partitions are selected for overwrite. Publish progress through the append path.
            return commit(committable, false, refreshState);
        }
        if (!changes.appendChangelog.isEmpty() || !changes.compactChangelog.isEmpty()) {
            StringBuilder warnMessage =
                    new StringBuilder(
                            "Overwrite mode currently does not commit any changelog.\n"
                                    + "Please make sure that the partition you're overwriting "
                                    + "is not being consumed by a streaming reader.\n"
                                    + "Ignored changelog files are:\n");
            for (ManifestEntry entry : changes.appendChangelog) {
                warnMessage.append("  * ").append(entry.toString()).append("\n");
            }
            for (ManifestEntry entry : changes.compactChangelog) {
                warnMessage.append("  * ").append(entry.toString()).append("\n");
            }
            LOG.warn(warnMessage.toString());
        }

        try {
            boolean skipOverwrite = committable instanceof CompactRecoveryCommittable;
            // partition filter is built from static or dynamic partitions
            PartitionPredicate partitionFilter = null;
            if (dynamicOverwrite) {
                if (changes.appendTableFiles.isEmpty()) {
                    // in dynamic mode, if there is no changes to commit, no data will be deleted
                    skipOverwrite = true;
                } else {
                    Set<BinaryRow> partitions =
                            changes.appendTableFiles.stream()
                                    .map(ManifestEntry::partition)
                                    .collect(Collectors.toSet());
                    partitionFilter = PartitionPredicate.fromMultiple(partitionType, partitions);
                }
            } else {
                partitionFilter = staticPartitionFilter.get();
                // sanity check, all changes must be done within the given partition
                if (partitionFilter != null) {
                    for (ManifestEntry entry : changes.appendTableFiles) {
                        if (!partitionFilter.test(entry.partition())) {
                            throw new IllegalArgumentException(
                                    "The changes in "
                                            + pathFactory.getPartitionString(entry.partition())
                                            + " does not belong to this partition");
                        }
                    }
                }
            }

            boolean withCompact =
                    !changes.compactTableFiles.isEmpty() || !changes.compactIndexFiles.isEmpty();

            if (!withCompact) {
                // try upgrade
                changes.appendTableFiles = tryUpgrade(changes.appendTableFiles);
            }

            // overwrite new files
            if (!skipOverwrite) {
                attempts +=
                        tryOverwritePartition(
                                partitionFilter,
                                changes.appendTableFiles,
                                changes.appendIndexFiles,
                                committable.identifier(),
                                committable.watermark(),
                                committable.properties(),
                                refreshState);
                generatedSnapshot += 1;
            }

            if (withCompact) {
                int compactAttempts =
                        tryCommitCompact(
                                committable,
                                dataEvolutionChangesProvider(
                                        new CommitChanges(
                                                changes.compactTableFiles,
                                                emptyList(),
                                                changes.compactIndexFiles),
                                        CommitKind.COMPACT,
                                        Collections.emptySet()),
                                compactionBaselines);
                if (compactAttempts >= 0) {
                    attempts += compactAttempts;
                    generatedSnapshot += 1;
                }
            }
        } finally {
            long commitDuration = (System.nanoTime() - started) / 1_000_000;
            LOG.info("Finished overwrite to table {}, duration {} ms", tableName, commitDuration);
            if (this.commitMetrics != null) {
                reportCommit(
                        changes.appendTableFiles,
                        emptyList(),
                        changes.compactTableFiles,
                        emptyList(),
                        commitDuration,
                        generatedSnapshot,
                        attempts,
                        lastCommittedSnapshotId,
                        lastCommittedSchemaId);
            }
        }
        return generatedSnapshot;
    }

    private List<ManifestEntry> tryUpgrade(List<ManifestEntry> appendFiles) {
        if (!options.overwriteUpgrade()) {
            return appendFiles;
        }
        if (options.pkClusteringOverride()) {
            return appendFiles;
        }
        Comparator<InternalRow> keyComparator = conflictDetection.keyComparator();
        if (keyComparator == null) {
            return appendFiles;
        }
        for (ManifestEntry entry : appendFiles) {
            if (entry.level() > 0 || entry.bucket() < 0) {
                return appendFiles;
            }
        }

        Map<Pair<BinaryRow, Integer>, List<ManifestEntry>> buckets = new HashMap<>();
        for (ManifestEntry entry : appendFiles) {
            buckets.computeIfAbsent(
                            Pair.of(entry.partition(), entry.bucket()), k -> new ArrayList<>())
                    .add(entry);
        }

        List<ManifestEntry> results = new ArrayList<>();
        int maxLevel = options.numLevels() - 1;
        outer:
        for (List<ManifestEntry> entries : buckets.values()) {
            List<ManifestEntry> newEntries = new ArrayList<>(entries);
            newEntries.sort((a, b) -> keyComparator.compare(a.minKey(), b.minKey()));
            for (int i = 0; i + 1 < newEntries.size(); i++) {
                ManifestEntry a = newEntries.get(i);
                ManifestEntry b = newEntries.get(i + 1);
                if (keyComparator.compare(a.maxKey(), b.minKey()) >= 0) {
                    results.addAll(entries);
                    continue outer;
                }
            }
            LOG.info("Upgraded for overwrite commit.");
            for (ManifestEntry entry : newEntries) {
                results.add(entry.upgrade(maxLevel));
            }
        }

        return results;
    }

    @Override
    public void dropPartitions(List<Map<String, String>> partitions, long commitIdentifier) {
        checkArgument(!partitions.isEmpty(), "Partitions list cannot be empty.");

        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Ready to drop partitions {}",
                    partitions.stream().map(Objects::toString).collect(Collectors.joining(",")));
        }

        boolean fullMode =
                partitions.stream().allMatch(part -> part.size() == partitionType.getFieldCount());
        PartitionPredicate partitionFilter;
        if (fullMode) {
            List<BinaryRow> binaryPartitions =
                    createBinaryPartitions(
                            partitions, partitionType, options.partitionDefaultName());
            partitionFilter = PartitionPredicate.fromMultiple(partitionType, binaryPartitions);
        } else {
            // partitions may be partial partition fields, so here must use predicate way.
            Predicate predicate =
                    partitions.stream()
                            .map(
                                    partition ->
                                            createPartitionPredicate(
                                                    partition,
                                                    partitionType,
                                                    options.partitionDefaultName()))
                            .reduce(PredicateBuilder::or)
                            .orElseThrow(
                                    () -> new RuntimeException("Failed to get partition filter."));
            partitionFilter = PartitionPredicate.fromPredicate(partitionType, predicate);
        }

        dropPartitions(partitionFilter, commitIdentifier);
    }

    @Override
    public void dropPartitions(PartitionPredicate partitionFilter, long commitIdentifier) {
        tryOverwritePartition(
                partitionFilter,
                emptyList(),
                emptyList(),
                commitIdentifier,
                null,
                new HashMap<>(),
                null);
    }

    @Override
    public void truncateTable(long commitIdentifier) {
        tryOverwritePartition(
                null, emptyList(), emptyList(), commitIdentifier, null, new HashMap<>(), null);
    }

    @Override
    public void abort(List<CommitMessage> commitMessages, int threadNum) {
        DataFilePathFactories dataFactories = new DataFilePathFactories(pathFactory);
        IndexFilePathFactories indexFactories = new IndexFilePathFactories(pathFactory);
        List<Path> filesToDelete = new ArrayList<>();
        for (CommitMessage message : commitMessages) {
            DataFilePathFactory dataPathFactory =
                    dataFactories.get(message.partition(), message.bucket());
            IndexPathFactory indexPathFactory =
                    indexFactories.get(message.partition(), message.bucket());
            CommitMessageImpl commitMessage = (CommitMessageImpl) message;
            List<DataFileMeta> dataFilesToDelete = new ArrayList<>();
            dataFilesToDelete.addAll(commitMessage.newFilesIncrement().newFiles());
            dataFilesToDelete.addAll(commitMessage.newFilesIncrement().changelogFiles());
            dataFilesToDelete.addAll(commitMessage.compactIncrement().changelogFiles());

            // New files may also be compaction inputs, but abort still owns their cleanup.
            for (DataFileMeta file : dataFilesToDelete) {
                filesToDelete.addAll(file.collectFiles(dataPathFactory));
            }

            // A level upgrade may reuse a main file while adding new auxiliary files.
            Set<Path> compactInputPaths =
                    commitMessage.compactIncrement().compactBefore().stream()
                            .flatMap(file -> file.collectFiles(dataPathFactory).stream())
                            .collect(Collectors.toSet());

            for (DataFileMeta file : commitMessage.compactIncrement().compactAfter()) {
                file.collectFiles(dataPathFactory).stream()
                        .filter(path -> !compactInputPaths.contains(path))
                        .forEach(filesToDelete::add);
            }

            List<IndexFileMeta> indexFilesToDelete = new ArrayList<>();
            indexFilesToDelete.addAll(commitMessage.newFilesIncrement().newIndexFiles());
            indexFilesToDelete.addAll(commitMessage.compactIncrement().newIndexFiles());
            for (IndexFileMeta file : indexFilesToDelete) {
                filesToDelete.add(indexPathFactory.toPath(file));
            }
        }
        deleteConcurrently(filesToDelete, threadNum);
    }

    /**
     * Attempts every delete and waits for all of them even when the caller is interrupted. The
     * first unchecked failure in input order is rethrown as is, later ones are suppressed into it.
     * Do not call this from a {@link FileOperationThreadPool} thread, it may wait for itself.
     */
    private void deleteConcurrently(List<Path> files, int threadNum) {
        if (files.isEmpty()) {
            return;
        }

        ExecutorService executor = FileOperationThreadPool.getExecutorService(threadNum);
        // The bounded executor runs a task without a permit if the caller is interrupted while
        // waiting for one, so abort bounds the deletes with its own permits and keeps waiting for
        // them under interrupts. A thread-num of 0 or below is bounded by the pool size only.
        Semaphore permits = new Semaphore(threadNum > 0 ? threadNum : files.size());
        boolean interrupted = false;
        // Run each delete with the caller's context class loader, as the sequential abort did.
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        List<FutureTask<?>> deletes = new ArrayList<>(files.size());
        for (Path file : files) {
            FutureTask<?> delete =
                    new FutureTask<>(
                            () -> {
                                Thread thread = Thread.currentThread();
                                ClassLoader previous = thread.getContextClassLoader();
                                thread.setContextClassLoader(classLoader);
                                try {
                                    fileIO.deleteQuietly(file);
                                } finally {
                                    thread.setContextClassLoader(previous);
                                    permits.release();
                                }
                            },
                            null);
            permits.acquireUninterruptibly();
            // Remember and clear the flag, so the bounded executor takes its permit as usual.
            interrupted |= Thread.interrupted();
            executor.execute(delete);
            deletes.add(delete);
        }

        Throwable failure = null;
        for (FutureTask<?> delete : deletes) {
            while (true) {
                try {
                    delete.get();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                } catch (ExecutionException e) {
                    failure = ExceptionUtils.firstOrSuppressed(e.getCause(), failure);
                    break;
                }
            }
        }

        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (failure != null) {
            ExceptionUtils.rethrow(failure);
        }
    }

    @Override
    public FileStoreCommit withMetrics(CommitMetrics metrics) {
        this.commitMetrics = metrics;
        return this;
    }

    @Override
    public void commitStatistics(Statistics stats, long commitIdentifier) {
        String statsFileName = statsFileHandler.writeStats(stats);
        tryCommit(
                CommitChangesProvider.provider(emptyList(), emptyList(), emptyList()),
                emptyMap(),
                commitIdentifier,
                null,
                Collections.emptyMap(),
                null,
                CommitKind.ANALYZE,
                false,
                false,
                statsFileName);
    }

    @Override
    public FileStorePathFactory pathFactory() {
        return pathFactory;
    }

    @Override
    public FileIO fileIO() {
        return fileIO;
    }

    private ManifestEntryChanges collectChanges(List<CommitMessage> commitMessages) {
        ManifestEntryChanges changes = new ManifestEntryChanges(options.bucket());
        commitMessages.forEach(changes::collect);
        LOG.info("Finished collecting changes, including: {}", changes);
        return changes;
    }

    private Map<Pair<BinaryRow, Integer>, Long> prepareConflictChecks(
            List<CommitMessage> commitMessages) {
        rangeSortConflict = null;
        if (options.dataEvolutionEnabled()) {
            configureRowIdCheckFromMessages(commitMessages);
        }
        return snapshotConflictChecker.prepareCompactionBaselines(commitMessages);
    }

    private void configureRowIdCheckFromMessages(List<CommitMessage> commitMessages) {
        Long checkFromSnapshot = null;
        for (CommitMessage message : commitMessages) {
            Long snapshotId = message.checkFromSnapshot();
            if (snapshotId == null) {
                continue;
            }
            checkArgument(snapshotId >= 0, "Invalid row-id check snapshot: %s", snapshotId);
            checkArgument(
                    checkFromSnapshot == null || checkFromSnapshot.equals(snapshotId),
                    "Commit messages have different row-id check snapshots: %s and %s",
                    checkFromSnapshot,
                    snapshotId);
            checkFromSnapshot = snapshotId;
        }
        String rewrite = rowIdCheck == RowIdCheck.RANGE_SORT ? "range-sort" : "materialize-DV";
        if (checkFromSnapshot != null) {
            for (CommitMessage message : commitMessages) {
                if (message.checkFromSnapshot() != null) {
                    continue;
                }
                checkArgument(
                        rowIdCheck == RowIdCheck.DEFAULT,
                        "A %s commit message is missing its check-from snapshot.",
                        rewrite);
                CommitMessageImpl commitMessage = (CommitMessageImpl) message;
                checkArgument(
                        commitMessage.newFilesIncrement().newFiles().stream()
                                        .noneMatch(file -> file.firstRowId() != null)
                                && commitMessage.newFilesIncrement().deletedFiles().stream()
                                        .noneMatch(file -> file.firstRowId() != null),
                        "A row-id commit message is missing its check-from snapshot.");
            }
        }
        if (rowIdCheck != RowIdCheck.DEFAULT) {
            checkArgument(
                    checkFromSnapshot != null || commitMessages.isEmpty(),
                    "A %s commit is missing its check-from snapshot.",
                    rewrite);
            conflictDetection.setRowIdCheckFromSnapshotForMaterializeDvCompaction(
                    checkFromSnapshot);
        } else {
            // A committer can be reused; an untagged commit must not inherit a previous baseline.
            conflictDetection.setRowIdCheckFromSnapshot(checkFromSnapshot);
        }
    }

    private Set<Pair<BinaryRow, Integer>> materializedBuckets(List<CommitMessage> commitMessages) {
        // A range sort replaces row IDs even on tables without deletion vectors. Recheck indexes
        // at every commit attempt, including indexes built after the rewrite was prepared.
        if (!options.dataEvolutionEnabled()
                || (!options.deletionVectorsEnabled() && rowIdCheck == RowIdCheck.DEFAULT)) {
            return Collections.emptySet();
        }

        Set<Pair<BinaryRow, Integer>> result = new HashSet<>();
        for (CommitMessage message : commitMessages) {
            CommitMessageImpl commitMessage = (CommitMessageImpl) message;
            if (commitMessage.compactIncrement().compactBefore().stream()
                            .noneMatch(
                                    file ->
                                            !isBlobFile(file.fileName())
                                                    && !isVectorStoreFile(file.fileName()))
                    || commitMessage.compactIncrement().compactAfter().stream()
                            .anyMatch(file -> file.firstRowId() != null)) {
                continue;
            }
            result.add(Pair.of(commitMessage.partition(), commitMessage.bucket()));
        }
        return result;
    }

    private CommitChangesProvider compactChangesProvider(
            ManifestEntryChanges changes,
            Set<Pair<BinaryRow, Integer>> materializedBuckets,
            List<CommitMessage> messages) {
        CommitChangesProvider provider =
                dataEvolutionChangesProvider(
                        new CommitChanges(
                                changes.compactTableFiles,
                                changes.compactChangelog,
                                changes.compactIndexFiles),
                        CommitKind.COMPACT,
                        materializedBuckets);
        if (!options.dataEvolutionEnabled()
                || !options.toConfiguration()
                        .get(CoreOptions.DATA_EVOLUTION_COMPACTION_DISCARD_CONFLICTING_TASKS)
                || !materializedBuckets.isEmpty()
                || conflictDetection.shouldCheckRowIdFromSnapshot(CommitKind.COMPACT)
                || !changes.appendTableFiles.isEmpty()
                || !changes.appendChangelog.isEmpty()
                || !changes.appendIndexFiles.isEmpty()
                || !changes.compactChangelog.isEmpty()
                || !changes.compactIndexFiles.isEmpty()) {
            return provider;
        }
        List<List<ManifestEntry>> tasks = new ArrayList<>();
        Set<FileEntry.Identifier> taskFiles = new HashSet<>();
        for (CommitMessage message : messages) {
            ManifestEntryChanges task = new ManifestEntryChanges(options.bucket());
            task.collect(message);
            if (task.compactTableFiles.stream().noneMatch(entry -> entry.kind() == FileKind.ADD)
                    || task.compactTableFiles.stream()
                            .noneMatch(entry -> entry.kind() == FileKind.DELETE)
                    || task.compactTableFiles.stream()
                            .anyMatch(
                                    entry ->
                                            entry.firstRowId() == null
                                                    || isBlobFile(entry.fileName())
                                                    || isVectorStoreFile(entry.fileName()))) {
                return provider;
            }
            for (ManifestEntry entry : task.compactTableFiles) {
                if (!taskFiles.add(entry.identifier())) {
                    return provider;
                }
            }
            tasks.add(task.compactTableFiles);
        }
        return new DiscardingCompactChangesProvider(provider, tasks);
    }

    @VisibleForTesting
    CommitChangesProvider dataEvolutionChangesProvider(
            CommitChanges changes,
            CommitKind commitKind,
            Set<Pair<BinaryRow, Integer>> materializedBuckets) {
        if (materializedBuckets.isEmpty()) {
            Long lastSafeSnapshot = options.commitLastSafeSnapshot().orElse(null);
            if (options.dataEvolutionEnabled()
                    && (commitKind == CommitKind.COMPACT
                            || (commitKind == CommitKind.APPEND
                                    && changes.tableFiles.isEmpty()
                                    && changes.changelogFiles.isEmpty()
                                    && !changes.indexFiles.isEmpty()))
                    && !conflictDetection.shouldCheckRowIdFromSnapshot(CommitKind.COMPACT)
                    && lastSafeSnapshot != null
                    && lastSafeSnapshot >= 0) {
                return new DataEvolutionChangesProvider(
                        fileIO, pathFactory, snapshotManager, lastSafeSnapshot, changes);
            }
            return CommitChangesProvider.provider(
                    changes.tableFiles, changes.changelogFiles, changes.indexFiles);
        }

        boolean rangeSort = rowIdCheck == RowIdCheck.RANGE_SORT;
        Map<Pair<BinaryRow, Integer>, RowRangeIndex> sortedRanges =
                rangeSort ? sortedInputRanges(changes.tableFiles) : Collections.emptyMap();
        return latestSnapshot -> {
            List<IndexManifestEntry> indexFiles = new ArrayList<>(changes.indexFiles);

            // This provider is invoked again after every optimistic-commit conflict. Scanning the
            // latest snapshot here guarantees that an index committed concurrently is either
            // deleted by this attempt or makes this attempt retry and is deleted by the next one.
            if (latestSnapshot != null && latestSnapshot.indexManifest() != null) {
                for (IndexManifestEntry entry :
                        indexManifestFile.read(latestSnapshot.indexManifest())) {
                    GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
                    if (meta == null) {
                        continue;
                    }
                    Pair<BinaryRow, Integer> bucket = Pair.of(entry.partition(), entry.bucket());
                    if (!materializedBuckets.contains(bucket)) {
                        continue;
                    }
                    RowRangeIndex ranges = sortedRanges.get(bucket);
                    if (!rangeSort
                            || (ranges != null
                                    && ranges.intersects(
                                            meta.rowRangeStart(), meta.rowRangeEnd()))) {
                        indexFiles.add(entry.toDeleteEntry());
                    }
                }
            }

            return new CommitChanges(changes.tableFiles, changes.changelogFiles, indexFiles);
        };
    }

    private static Map<Pair<BinaryRow, Integer>, RowRangeIndex> sortedInputRanges(
            List<ManifestEntry> changes) {
        Map<Pair<BinaryRow, Integer>, List<Range>> ranges = new HashMap<>();
        for (ManifestEntry entry : changes) {
            DataFileMeta file = entry.file();
            if (entry.kind() == FileKind.DELETE
                    && !isBlobFile(file.fileName())
                    && !isVectorStoreFile(file.fileName())) {
                ranges.computeIfAbsent(
                                Pair.of(entry.partition(), entry.bucket()),
                                ignored -> new ArrayList<>())
                        .add(file.nonNullRowIdRange());
            }
        }
        return ranges.entrySet().stream()
                .collect(
                        Collectors.toMap(
                                Map.Entry::getKey,
                                entry -> RowRangeIndex.create(entry.getValue())));
    }

    private int tryCommit(
            CommitChangesProvider changesProvider,
            Map<Pair<BinaryRow, Integer>, Long> compactionBaselines,
            long identifier,
            @Nullable Long watermark,
            Map<String, String> properties,
            @Nullable RefreshState refreshState,
            CommitKind commitKind,
            boolean allowRollback,
            boolean detectConflicts,
            @Nullable String statsFileName) {
        int retryCount = 0;
        RetryCommitResult retryResult = null;
        long startMillis = System.currentTimeMillis();
        while (true) {
            Exception failure;
            try {
                CommitResult result =
                        tryCommitOnce(
                                retryResult,
                                changesProvider,
                                compactionBaselines,
                                identifier,
                                watermark,
                                properties,
                                refreshState,
                                commitKind,
                                allowRollback,
                                snapshotManager::latestSnapshot,
                                detectConflicts,
                                statsFileName);
                notifyCommitSuccess(result);

                if (result.isSuccess()) {
                    break;
                }

                retryResult = (RetryCommitResult) result;
                failure = retryResult.exception;
            } catch (Lock.AcquisitionException e) {
                // Nothing was prepared or published. Retain any previous publication retry
                // state, including its head, conflict scan and merged manifests.
                failure = e;
                LOG.warn("Failed to acquire commit lock for table {}.", tableName, e);
            }

            if (System.currentTimeMillis() - startMillis > options.commitTimeout()
                    || retryCount >= options.commitMaxRetries()) {
                String message =
                        String.format(
                                "Commit failed for table %s after %s millis with %s retries, there maybe exist commit conflicts between multiple jobs.",
                                tableName, options.commitTimeout(), retryCount);
                if (refreshState != null
                        && retryResult == null
                        && failure instanceof Lock.AcquisitionException) {
                    throw new CommitLockAcquisitionException(message, failure, commitUser);
                }
                throw new RuntimeException(message, failure);
            }

            retryWaiter.retryWait(retryCount);
            retryCount++;
        }
        return retryCount + 1;
    }

    private void checkSameFixedBucketFromSnapshot(
            List<ManifestEntry> deltaFiles, @Nullable Snapshot latestSnapshot) {
        if (latestSnapshot == null) {
            return;
        }

        Map<BinaryRow, Integer> expectedTotalBuckets =
                conflictDetection.collectUncheckedFixedBucketPartitions(deltaFiles);
        if (expectedTotalBuckets.isEmpty()) {
            return;
        }

        Map<BinaryRow, Integer> previousTotalBuckets =
                scanner.readTotalBuckets(
                        latestSnapshot, new ArrayList<>(expectedTotalBuckets.keySet()));
        Optional<RuntimeException> exception =
                conflictDetection.checkSameFixedBucketByTotalBuckets(
                        expectedTotalBuckets, previousTotalBuckets);
        if (exception.isPresent()) {
            throw exception.get();
        }
    }

    private boolean shouldCheckSameFixedBucket(CommitKind commitKind) {
        return commitKind == CommitKind.APPEND
                && bucketMode == BucketMode.HASH_FIXED
                && (isUnorderedWriteOnlyAppend() || isWriteOnlySnapshotSequenceAppend());
    }

    private boolean isUnorderedWriteOnlyAppend() {
        return options.writeOnly() && !options.bucketAppendOrdered();
    }

    private boolean isWriteOnlySnapshotSequenceAppend() {
        return options.writeOnly()
                && options.writeSequenceNumberInitMode()
                        == CoreOptions.SequenceNumberInitMode.SNAPSHOT;
    }

    private OptionalLong maxSequenceNumber(List<ManifestFileMeta> manifests) {
        return manifests.stream()
                .flatMap(
                        manifest ->
                                manifestFile.read(manifest.fileName(), manifest.fileSize())
                                        .stream())
                .filter(entry -> entry.kind() == FileKind.ADD)
                .mapToLong(entry -> entry.file().maxSequenceNumber())
                .max();
    }

    /**
     * Try to overwrite partition.
     *
     * @param partitionFilter Partition filter indicating which partitions to overwrite, if {@code
     *     null}, overwrites the entire table.
     */
    private int tryOverwritePartition(
            @Nullable PartitionPredicate partitionFilter,
            List<ManifestEntry> changes,
            List<IndexManifestEntry> indexFiles,
            long identifier,
            @Nullable Long watermark,
            Map<String, String> properties,
            @Nullable RefreshState refreshState) {
        return tryCommit(
                scanner.overwriteChangesProvider(
                        options.bucket(), changes, indexFiles, partitionFilter),
                emptyMap(),
                identifier,
                watermark,
                properties,
                refreshState,
                CommitKind.OVERWRITE,
                false,
                true,
                null);
    }

    private boolean isRtasAfterTruncate(@Nullable Snapshot latestSnapshot, CommitKind commitKind) {
        if (latestSnapshot == null || operation == null) {
            return false;
        }

        return latestSnapshot.operation() == Snapshot.Operation.TRUNCATE
                && (operation == Snapshot.Operation.REPLACE_TABLE_AS_SELECT
                        || operation == Snapshot.Operation.CREATE_OR_REPLACE_TABLE_AS_SELECT);
    }

    @VisibleForTesting
    CommitResult tryCommitOnce(
            @Nullable RetryCommitResult retryResult,
            List<ManifestEntry> deltaFiles,
            List<ManifestEntry> changelogFiles,
            List<IndexManifestEntry> indexFiles,
            long identifier,
            @Nullable Long watermark,
            Map<String, String> properties,
            CommitKind commitKind,
            boolean allowRollback,
            @Nullable Snapshot latestSnapshot,
            boolean detectConflicts,
            @Nullable String newStatsFileName)
            throws Lock.AcquisitionException {
        CommitResult result =
                tryCommitOnce(
                        retryResult,
                        CommitChangesProvider.provider(deltaFiles, changelogFiles, indexFiles),
                        emptyMap(),
                        identifier,
                        watermark,
                        properties,
                        null,
                        commitKind,
                        allowRollback,
                        () -> latestSnapshot,
                        detectConflicts,
                        newStatsFileName);
        notifyCommitSuccess(result);
        return result;
    }

    private CommitResult tryCommitOnce(
            @Nullable RetryCommitResult retryResult,
            CommitChangesProvider changesProvider,
            Map<Pair<BinaryRow, Integer>, Long> compactionBaselines,
            long identifier,
            @Nullable Long watermark,
            Map<String, String> properties,
            @Nullable RefreshState refreshState,
            CommitKind commitKind,
            boolean allowRollback,
            Supplier<Snapshot> latestSnapshotSupplier,
            boolean detectConflicts,
            @Nullable String newStatsFileName)
            throws Lock.AcquisitionException {
        try {
            return snapshotCommit.runWithLock(
                    () ->
                            tryCommitOnceWithoutLock(
                                    retryResult,
                                    changesProvider,
                                    compactionBaselines,
                                    identifier,
                                    watermark,
                                    properties,
                                    refreshState,
                                    commitKind,
                                    allowRollback,
                                    latestSnapshotSupplier.get(),
                                    detectConflicts,
                                    newStatsFileName),
                    retryResult == null ? AcquireMode.OPTIMISTIC_ALLOWED : AcquireMode.REQUIRED);
        } catch (Lock.AcquisitionException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to run commit with table lock.", e);
        }
    }

    private CommitResult tryCommitOnceWithoutLock(
            @Nullable RetryCommitResult retryResult,
            CommitChangesProvider changesProvider,
            Map<Pair<BinaryRow, Integer>, Long> compactionBaselines,
            long identifier,
            @Nullable Long watermark,
            Map<String, String> properties,
            @Nullable RefreshState refreshState,
            CommitKind commitKind,
            boolean allowRollback,
            @Nullable Snapshot latestSnapshot,
            boolean detectConflicts,
            @Nullable String newStatsFileName) {
        long startMillis = System.currentTimeMillis();

        // Resolve an uncertain successful commit before preparing changes, which may refer
        // to inputs removed by that successful commit.
        boolean hasOverwriteSinceLastAttempt = false;
        if (retryResult instanceof CommitFailRetryResult && latestSnapshot != null) {
            CommitFailRetryResult commitFailRetry = (CommitFailRetryResult) retryResult;
            Map<Long, Snapshot> snapshotCache = new HashMap<>();
            snapshotCache.put(latestSnapshot.id(), latestSnapshot);
            long startCheckSnapshot = Snapshot.FIRST_SNAPSHOT_ID;
            if (commitFailRetry.latestSnapshot != null) {
                snapshotCache.put(
                        commitFailRetry.latestSnapshot.id(), commitFailRetry.latestSnapshot);
                startCheckSnapshot = commitFailRetry.latestSnapshot.id() + 1;
            }
            for (long i = startCheckSnapshot; i <= latestSnapshot.id(); i++) {
                Snapshot snapshot = snapshotCache.computeIfAbsent(i, snapshotManager::snapshot);
                hasOverwriteSinceLastAttempt |= snapshot.commitKind() == CommitKind.OVERWRITE;
                if (snapshot.commitUser().equals(commitUser)
                        && snapshot.commitIdentifier() == identifier
                        && snapshot.commitKind() == commitKind) {
                    lastCommittedSnapshotId = snapshot.id();
                    lastCommittedSchemaId = snapshot.schemaId();
                    return new SuccessCommitResult();
                }
            }
        }

        CommitChanges changes = changesProvider.provide(latestSnapshot);
        List<ManifestEntry> deltaFiles = changes.tableFiles;
        List<ManifestEntry> changelogFiles = changes.changelogFiles;
        List<IndexManifestEntry> indexFiles = changes.indexFiles;
        Set<Long> rebasedReassignments = changesProvider.rebasedReassignments();

        long newSnapshotId = Snapshot.FIRST_SNAPSHOT_ID;
        long firstRowIdStart = 0;
        if (latestSnapshot != null) {
            newSnapshotId = latestSnapshot.id() + 1;
            Long nextRowId = latestSnapshot.nextRowId();
            if (nextRowId != null) {
                firstRowIdStart = nextRowId;
            }
        }

        if (latestSnapshot == null) {
            conflictDetection.checkSameBucketWithinDelta(deltaFiles);
        }

        // Check snapshot history even when the file-level conflict scan can be skipped.
        List<BinaryRow> changedPartitions;
        try {
            changedPartitions =
                    snapshotConflictChecker.check(
                            newSnapshotId,
                            commitKind,
                            changes,
                            rebasedReassignments,
                            compactionBaselines);
        } catch (BucketCompactionConflictException | StrictModeHistoryExpiredException e) {
            if (committingCompactRecovery) {
                throw new StaleCompactRecoveryException(e);
            }
            throw e;
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("Ready to commit table files to snapshot {}", newSnapshotId);
            for (ManifestEntry entry : deltaFiles) {
                LOG.debug("  * {}", entry);
            }
            LOG.debug("Ready to commit changelog to snapshot {}", newSnapshotId);
            for (ManifestEntry entry : changelogFiles) {
                LOG.debug("  * {}", entry);
            }
        }

        List<SimpleFileEntry> baseDataFiles = new ArrayList<>();
        boolean discardDuplicate =
                options.commitDiscardDuplicateFiles() && commitKind == CommitKind.APPEND;
        boolean checkConflicts = latestSnapshot != null && (discardDuplicate || detectConflicts);
        // By default, if checkConflicts is required, we do not have to do the extra check bucket
        // here.
        if (!checkConflicts && shouldCheckSameFixedBucket(commitKind)) {
            checkSameFixedBucketFromSnapshot(deltaFiles, latestSnapshot);
        }
        if (checkConflicts
                && !conflictDetection.canSkipDataFileConflictDetection(
                        latestSnapshot, deltaFiles, indexFiles, commitKind)) {
            // latestSnapshotId is different from the snapshot id we've checked for conflicts,
            // so we have to check again
            if (changedPartitions == null) {
                changedPartitions = changedPartitions(deltaFiles, indexFiles);
            }
            CommitFailRetryResult commitFailRetry =
                    retryResult instanceof CommitFailRetryResult
                            ? (CommitFailRetryResult) retryResult
                            : null;
            baseDataFiles =
                    conflictDetection.scanBaseDataFiles(
                            latestSnapshot,
                            changedPartitions,
                            deltaFiles,
                            indexFiles,
                            commitKind,
                            commitFailRetry,
                            hasOverwriteSinceLastAttempt);
            if (discardDuplicate) {
                Set<FileEntry.Identifier> baseIdentifiers =
                        baseDataFiles.stream()
                                .map(FileEntry::identifier)
                                .collect(Collectors.toSet());
                deltaFiles =
                        deltaFiles.stream()
                                .filter(entry -> !baseIdentifiers.contains(entry.identifier()))
                                .collect(Collectors.toList());
            }
            RowIdConflictChecker rowIdConflictChecker =
                    conflictDetection.createRowIdConflictChecker(
                            schemaManager, deltaFiles, commitKind);
            Optional<RuntimeException> exception =
                    conflictDetection.checkConflicts(
                            latestSnapshot,
                            baseDataFiles,
                            SimpleFileEntry.from(deltaFiles),
                            indexFiles,
                            rowIdConflictChecker,
                            commitKind);
            while (exception.isPresent()
                    && exception.get() instanceof DataEvolutionRowRangeConflictException
                    && changesProvider instanceof DiscardingCompactChangesProvider
                    && ((DiscardingCompactChangesProvider) changesProvider)
                            .discard(
                                    ((DataEvolutionRowRangeConflictException) exception.get())
                                            .conflictingFiles())) {
                LOG.warn(
                        "Discarding conflicting compaction tasks for table {}: {}",
                        tableName,
                        exception.get().getMessage());
                deltaFiles = changesProvider.provide(latestSnapshot).tableFiles;
                exception =
                        conflictDetection.checkConflicts(
                                latestSnapshot,
                                baseDataFiles,
                                SimpleFileEntry.from(deltaFiles),
                                indexFiles,
                                rowIdConflictChecker,
                                commitKind);
            }
            if (exception.isPresent()) {
                if (allowRollback
                        && rollback != null
                        && options.toConfiguration()
                                .get(CoreOptions.COMMIT_AUTO_ROLLBACK_ENABLED)) {
                    snapshotCommit.ensureValid();
                    if (rollback.tryToRollback(latestSnapshot)) {
                        return RetryCommitResult.forRollback(exception.get());
                    }
                }
                if (committingCompactRecovery) {
                    throw new StaleCompactRecoveryException(exception.get());
                }
                if (rowIdCheck == RowIdCheck.RANGE_SORT && commitKind == CommitKind.COMPACT) {
                    rangeSortConflict = exception.get();
                }
                throw exception.get();
            }
        }
        if (latestSnapshot != null) {
            conflictDetection.checkRetainedGlobalIndexes(
                    latestSnapshot, deltaFiles, indexFiles, commitKind);
        }

        TableSchema latestSchema =
                schemaManager.latestOrThrow("Cannot get latest schema for table " + tableName);
        Long currentWatermark = latestSnapshot == null ? null : latestSnapshot.watermark();
        if (watermark != null && (currentWatermark == null || watermark > currentWatermark)) {
            TagPeriodHandler.validateWatermark(options, watermark);
            // A separate tag maintainer uses the persisted options, even with writer overrides.
            if (latestSchema.options().containsKey(CoreOptions.TAG_AUTOMATIC_CREATION.key())) {
                TagPeriodHandler.validateWatermark(
                        CoreOptions.fromMap(latestSchema.options()), watermark);
            }
            currentWatermark = watermark;
        }

        Snapshot newSnapshot;
        Pair<String, Long> baseManifestList = null;
        Pair<String, Long> deltaManifestList = null;
        List<PartitionEntry> deltaPartitionEntries;
        Pair<String, Long> changelogManifestList = null;
        String oldIndexManifest = null;
        String indexManifest = null;
        List<ManifestFileMeta> mergeBeforeManifests = new ArrayList<>();
        List<ManifestFileMeta> mergeAfterManifests = new ArrayList<>();
        AppendDeltaManifest previousDelta =
                retryResult instanceof CommitFailRetryResult
                        ? ((CommitFailRetryResult) retryResult).appendDelta
                        : null;
        boolean reusedDelta = false;
        boolean skipManifestMerge = false;
        long nextRowIdStart = firstRowIdStart;
        try {
            long previousTotalRecordCount = 0L;
            if (latestSnapshot != null) {
                previousTotalRecordCount = latestSnapshot.totalRecordCount();
                // read all previous manifest files
                mergeBeforeManifests = manifestList.readDataManifests(latestSnapshot);
                oldIndexManifest = latestSnapshot.indexManifest();
            }

            boolean resetSnapshotStateForRtas = isRtasAfterTruncate(latestSnapshot, commitKind);
            if (resetSnapshotStateForRtas) {
                mergeBeforeManifests = emptyList();
                mergeAfterManifests = emptyList();
                oldIndexManifest = null;
            } else {
                boolean skipManifestMergeForWriteOnly =
                        options.writeOnly() && options.manifestMergeSkipOnWriteOnly();
                ManifestMergeReuse manifestMergeReuse =
                        skipManifestMergeForWriteOnly
                                ? null
                                : tryReuseManifestMergeResult(retryResult, mergeBeforeManifests);
                skipManifestMerge =
                        skipManifestMergeForWriteOnly
                                || (manifestMergeReuse == null && retryResult != null);
                if (manifestMergeReuse != null) {
                    mergeBeforeManifests = manifestMergeReuse.preservedManifests;
                    mergeAfterManifests = manifestMergeReuse.mergeAfterManifests;
                } else if (skipManifestMerge) {
                    mergeAfterManifests = mergeBeforeManifests;
                } else {
                    mergeAfterManifests =
                            ManifestFileMerger.merge(
                                    mergeBeforeManifests,
                                    manifestFile,
                                    partitionType,
                                    options,
                                    ioManager);
                }
            }
            baseManifestList = manifestList.write(mergeAfterManifests);

            if (options.rowTrackingEnabled()) {
                if (options.rowTrackingPartitionGroupOnCommit()) {
                    Map<BinaryRow, List<ManifestEntry>> deltaFilesByPart =
                            deltaFiles.stream()
                                    .collect(Collectors.groupingBy(ManifestEntry::partition));
                    deltaFiles =
                            deltaFilesByPart.values().stream()
                                    .flatMap(Collection::stream)
                                    .collect(Collectors.toList());
                }
                RowTrackingAssigned assigned =
                        assignRowTracking(newSnapshotId, firstRowIdStart, deltaFiles);
                nextRowIdStart = assigned.nextRowIdStart;
                deltaFiles = assigned.assignedEntries;
            }

            if (options.snapshotSequenceOrdering()) {
                deltaFiles = stampSequenceWithSnapshotId(newSnapshotId, commitKind, deltaFiles);
            }

            // the added records subtract the deleted records from
            long deltaRecordCount = recordCountAdd(deltaFiles) - recordCountDelete(deltaFiles);
            long totalRecordCount = previousTotalRecordCount + deltaRecordCount;

            // write new delta files into manifest files
            deltaPartitionEntries = new ArrayList<>(PartitionEntry.merge(deltaFiles));
            reusedDelta = previousDelta != null && previousDelta.matches(deltaFiles);
            deltaManifestList =
                    reusedDelta
                            ? previousDelta.manifestList
                            : manifestList.write(manifestFile.write(deltaFiles));

            // write changelog into manifest files
            if (!changelogFiles.isEmpty()) {
                changelogManifestList = manifestList.write(manifestFile.write(changelogFiles));
            }

            indexManifest =
                    indexManifestFile.writeIndexFiles(oldIndexManifest, indexFiles, bucketMode);

            long latestSchemaId = latestSchema.id();

            // write new stats or inherit from the previous snapshot
            String statsFileName = null;
            if (newStatsFileName != null) {
                statsFileName = newStatsFileName;
            } else if (latestSnapshot != null && !resetSnapshotStateForRtas) {
                Optional<Statistics> previousStatistic = statsFileHandler.readStats(latestSnapshot);
                if (previousStatistic.isPresent()) {
                    if (previousStatistic.get().schemaId() != latestSchemaId) {
                        LOG.warn("Schema changed, stats will not be inherited");
                    } else {
                        statsFileName = latestSnapshot.statistics();
                    }
                }
            }

            if (options.writeSequenceNumberInitMode()
                    == CoreOptions.SequenceNumberInitMode.SNAPSHOT) {
                OptionalLong latestMaxSequenceNumber =
                        SequenceSnapshotProperties.maxSequenceNumber(latestSnapshot);
                if (!latestMaxSequenceNumber.isPresent() && latestSnapshot != null) {
                    latestMaxSequenceNumber = maxSequenceNumber(mergeBeforeManifests);
                }
                properties =
                        SequenceSnapshotProperties.mergeMaxSequenceNumber(
                                properties, latestMaxSequenceNumber, deltaFiles);
            }

            // An overwrite can change the rows through deletion vectors alone.
            if (refreshState == null
                    && latestSnapshot != null
                    && !resetSnapshotStateForRtas
                    && commitKind != CommitKind.OVERWRITE
                    && (commitKind == CommitKind.COMPACT || deltaFiles.isEmpty())) {
                refreshState = latestSnapshot.refreshState();
            }

            // prepare snapshot file
            newSnapshot =
                    new Snapshot(
                            newSnapshotId,
                            latestSchemaId,
                            baseManifestList.getLeft(),
                            baseManifestList.getRight(),
                            deltaManifestList.getKey(),
                            deltaManifestList.getRight(),
                            changelogManifestList == null ? null : changelogManifestList.getKey(),
                            changelogManifestList == null ? null : changelogManifestList.getRight(),
                            indexManifest,
                            commitUser,
                            CoreFullVersion.get(),
                            identifier,
                            commitKind,
                            System.currentTimeMillis(),
                            totalRecordCount,
                            deltaRecordCount,
                            nullableRecordCount(changelogFiles),
                            currentWatermark,
                            statsFileName,
                            // if empty properties, just set to null
                            properties.isEmpty() ? null : properties,
                            nextRowIdStart,
                            operation,
                            refreshState);
        } catch (Throwable e) {
            // fails when preparing for commit, we should clean up
            commitCleaner.cleanUpReuseTmpManifests(
                    reusedDelta ? null : deltaManifestList,
                    changelogManifestList,
                    oldIndexManifest,
                    indexManifest);
            commitCleaner.cleanUpNoReuseTmpManifests(
                    baseManifestList, mergeBeforeManifests, mergeAfterManifests);
            throw new RuntimeException(
                    String.format(
                            "Exception occurs when preparing snapshot #%d for table %s by user %s "
                                    + "with hash %s and kind %s. Clean up.",
                            newSnapshotId, tableName, commitUser, identifier, commitKind.name()),
                    e);
        }

        boolean success;
        final List<SimpleFileEntry> finalBaseFiles = baseDataFiles;
        final List<ManifestEntry> finalDeltaFiles = deltaFiles;
        commitPreCallbacks.forEach(
                callback ->
                        callback.call(finalBaseFiles, finalDeltaFiles, indexFiles, newSnapshot));
        try {
            success = commitSnapshotImpl(latestSnapshot, newSnapshot, deltaPartitionEntries);
        } catch (Exception e) {
            // commit exception, not sure about the situation and should not clean up the files
            LOG.warn(
                    "Retry commit for exception when committing snapshot #{} for table {} by user {}.",
                    newSnapshotId,
                    tableName,
                    commitUser,
                    e);
            return RetryCommitResult.forCommitFail(latestSnapshot, baseDataFiles, e, null);
        }

        if (!success) {
            long commitTime = (System.currentTimeMillis() - startMillis) / 1000;
            LOG.warn(
                    "Atomic commit failed for snapshot #{} for table {} by user {} "
                            + "with identifier {} and kind {} after {} seconds. "
                            + "Skip clean up and try again.",
                    newSnapshotId,
                    tableName,
                    commitUser,
                    identifier,
                    commitKind.name(),
                    commitTime);
            // Freeze the effective inputs only after a rejected publication. Pre-commit
            // callbacks can mutate entries after the manifest was written.
            AppendDeltaManifest appendDelta = null;
            if (commitKind == CommitKind.APPEND
                    && latestSchema.primaryKeys().isEmpty()
                    && !options.rowTrackingEnabled()
                    && !options.snapshotSequenceOrdering()
                    && commitPreCallbacks.isEmpty()
                    && !deltaFiles.isEmpty()
                    && deltaFiles.stream().allMatch(entry -> entry.kind() == FileKind.ADD)) {
                appendDelta =
                        reusedDelta
                                ? previousDelta
                                : new AppendDeltaManifest(deltaManifestList, deltaFiles);
            }
            return RetryCommitResult.forCommitFail(
                    latestSnapshot,
                    baseDataFiles,
                    null,
                    skipManifestMerge
                            ? null
                            : new ManifestMergeResult(mergeBeforeManifests, mergeAfterManifests),
                    appendDelta);
        }

        LOG.info(
                "Successfully commit snapshot {} to table {} by user {} "
                        + "with identifier {} and kind {}.",
                newSnapshotId,
                tableName,
                commitUser,
                identifier,
                commitKind.name());
        snapshotConflictChecker.onCommitSuccess(newSnapshotId);
        lastCommittedSnapshotId = newSnapshotId;
        lastCommittedSchemaId = newSnapshot.schemaId();
        CommitCallback.Context context =
                new CommitCallback.Context(
                        finalBaseFiles, finalDeltaFiles, indexFiles, newSnapshot, identifier);
        return new CompletedCommitResult(context);
    }

    @Nullable
    private ManifestMergeReuse tryReuseManifestMergeResult(
            @Nullable RetryCommitResult retryResult, List<ManifestFileMeta> currentManifests) {
        if (!(retryResult instanceof CommitFailRetryResult)) {
            return null;
        }

        CommitFailRetryResult commitFailRetry = (CommitFailRetryResult) retryResult;
        ManifestMergeResult previous = commitFailRetry.manifestMergeResult;
        if (previous == null) {
            return null;
        }
        if (previous.mergeBeforeManifests.isEmpty()) {
            return currentManifests.isEmpty()
                    ? new ManifestMergeReuse(currentManifests, previous.mergeAfterManifests)
                    : null;
        }

        List<ManifestFileMeta> mergeAfterManifests =
                ListUtils.tryReplace(
                        currentManifests,
                        previous.mergeBeforeManifests,
                        previous.mergeAfterManifests);
        if (mergeAfterManifests == null) {
            return null;
        }

        return new ManifestMergeReuse(currentManifests, mergeAfterManifests);
    }

    private static class ManifestMergeReuse {

        private final List<ManifestFileMeta> preservedManifests;
        private final List<ManifestFileMeta> mergeAfterManifests;

        private ManifestMergeReuse(
                List<ManifestFileMeta> preservedManifests,
                List<ManifestFileMeta> mergeAfterManifests) {
            this.preservedManifests = preservedManifests;
            this.mergeAfterManifests = mergeAfterManifests;
        }
    }

    public boolean replaceManifestList(
            Snapshot latest,
            long totalRecordCount,
            Pair<String, Long> baseManifestList,
            Pair<String, Long> deltaManifestList) {
        return replaceManifestList(
                latest,
                totalRecordCount,
                baseManifestList,
                deltaManifestList,
                latest.indexManifest(),
                latest.nextRowId());
    }

    /**
     * Replaces the manifest lists exactly as supplied, without manifest compaction or sorting.
     *
     * <p>This is intended for metadata-only operations which have already produced their final
     * manifest layout and must commit it without invoking {@link ManifestFileMerger}.
     */
    public boolean replaceManifestList(
            Snapshot latest,
            long totalRecordCount,
            Pair<String, Long> baseManifestList,
            Pair<String, Long> deltaManifestList,
            @Nullable String indexManifest,
            @Nullable Long nextRowId) {
        return replaceManifestList(
                latest,
                totalRecordCount,
                baseManifestList,
                deltaManifestList,
                indexManifest,
                nextRowId,
                latest.properties());
    }

    public boolean replaceManifestList(
            Snapshot latest,
            long totalRecordCount,
            Pair<String, Long> baseManifestList,
            Pair<String, Long> deltaManifestList,
            @Nullable String indexManifest,
            @Nullable Long nextRowId,
            @Nullable Map<String, String> properties) {
        return replaceManifestList(
                latest,
                totalRecordCount,
                baseManifestList,
                deltaManifestList,
                indexManifest,
                nextRowId,
                properties,
                latest.refreshState());
    }

    boolean replaceManifestList(
            Snapshot latest,
            long totalRecordCount,
            Pair<String, Long> baseManifestList,
            Pair<String, Long> deltaManifestList,
            @Nullable String indexManifest,
            @Nullable Long nextRowId,
            @Nullable Map<String, String> properties,
            @Nullable RefreshState refreshState) {
        return runWithLock(
                () ->
                        replaceManifestListOnceWithoutLock(
                                latest,
                                totalRecordCount,
                                baseManifestList,
                                deltaManifestList,
                                indexManifest,
                                nextRowId,
                                properties,
                                refreshState),
                AcquireMode.REQUIRED);
    }

    private boolean replaceManifestListOnceWithoutLock(
            Snapshot latest,
            long totalRecordCount,
            Pair<String, Long> baseManifestList,
            Pair<String, Long> deltaManifestList,
            @Nullable String indexManifest,
            @Nullable Long nextRowId,
            @Nullable Map<String, String> properties,
            @Nullable RefreshState refreshState) {
        Snapshot head = snapshotManager.latestSnapshot();
        if (head == null || !head.equals(latest)) {
            return false;
        }
        Snapshot newSnapshot =
                new Snapshot(
                        latest.id() + 1,
                        latest.schemaId(),
                        baseManifestList.getLeft(),
                        baseManifestList.getRight(),
                        deltaManifestList.getKey(),
                        deltaManifestList.getRight(),
                        null,
                        null,
                        indexManifest,
                        commitUser,
                        CoreFullVersion.get(),
                        Long.MAX_VALUE,
                        CommitKind.OVERWRITE,
                        System.currentTimeMillis(),
                        totalRecordCount,
                        0L,
                        null,
                        latest.watermark(),
                        latest.statistics(),
                        // if empty properties, just set to null
                        properties == null || properties.isEmpty() ? null : properties,
                        nextRowId,
                        null,
                        refreshState);

        return commitSnapshotImpl(latest, newSnapshot, emptyList());
    }

    @Override
    public boolean rollbackToAsLatest(Snapshot targetSnapshot) {
        Pair<Boolean, CommitCallback.Context> result = rollbackToAsLatestOnce(targetSnapshot);
        if (result.getRight() != null) {
            commitCallbacks.forEach(callback -> callback.call(result.getRight()));
        }
        return result.getLeft();
    }

    private Pair<Boolean, CommitCallback.Context> rollbackToAsLatestOnce(Snapshot targetSnapshot) {
        return runWithLock(
                () -> rollbackToAsLatestOnceWithoutLock(targetSnapshot), AcquireMode.REQUIRED);
    }

    private Pair<Boolean, CommitCallback.Context> rollbackToAsLatestOnceWithoutLock(
            Snapshot targetSnapshot) {
        Snapshot latest =
                checkNotNull(
                        snapshotManager.latestSnapshot(),
                        "Latest snapshot is null, can not roll back.");

        Map<FileEntry.Identifier, ManifestEntry> latestEntries = new HashMap<>();
        FileEntry.mergeEntries(
                manifestFile,
                manifestList.readDataManifests(latest),
                latestEntries,
                options.scanManifestParallelism());

        latestEntries.entrySet().removeIf(entry -> entry.getValue().kind() != FileKind.ADD);

        Map<FileEntry.Identifier, ManifestEntry> targetEntries = new HashMap<>();
        FileEntry.mergeEntries(
                manifestFile,
                manifestList.readDataManifests(targetSnapshot),
                targetEntries,
                options.scanManifestParallelism());
        targetEntries.entrySet().removeIf(entry -> entry.getValue().kind() != FileKind.ADD);

        List<ManifestEntry> deltaFiles = new ArrayList<>();
        for (Map.Entry<FileEntry.Identifier, ManifestEntry> entry : latestEntries.entrySet()) {
            if (!targetEntries.containsKey(entry.getKey())) {
                ManifestEntry manifestEntry = entry.getValue();
                deltaFiles.add(
                        ManifestEntry.create(
                                FileKind.DELETE,
                                manifestEntry.partition(),
                                manifestEntry.bucket(),
                                manifestEntry.totalBuckets(),
                                manifestEntry.file()));
            }
        }
        for (Map.Entry<FileEntry.Identifier, ManifestEntry> entry : targetEntries.entrySet()) {
            if (!latestEntries.containsKey(entry.getKey())) {
                ManifestEntry manifestEntry = entry.getValue();
                deltaFiles.add(
                        ManifestEntry.create(
                                FileKind.ADD,
                                manifestEntry.partition(),
                                manifestEntry.bucket(),
                                manifestEntry.totalBuckets(),
                                manifestEntry.file()));
            }
        }

        Pair<String, Long> baseManifestList =
                manifestList.write(manifestFile.write(new ArrayList<>(latestEntries.values())));
        Pair<String, Long> deltaManifestList = manifestList.write(manifestFile.write(deltaFiles));
        // For row-tracking tables nextRowId must stay monotonic: a rollback to an older snapshot
        // must not move it backwards, otherwise new appends would reuse row ids already assigned by
        // the snapshots between the target and the previous latest, breaking the global uniqueness
        // of _ROW_ID. Keep the larger of the previous latest and the target nextRowId.
        Long nextRowId = maxNextRowId(latest.nextRowId(), targetSnapshot.nextRowId());
        Snapshot newSnapshot =
                new Snapshot(
                        latest.id() + 1,
                        targetSnapshot.schemaId(),
                        baseManifestList.getKey(),
                        baseManifestList.getRight(),
                        deltaManifestList.getKey(),
                        deltaManifestList.getRight(),
                        null,
                        null,
                        targetSnapshot.indexManifest(),
                        commitUser,
                        CoreFullVersion.get(),
                        Long.MAX_VALUE,
                        CommitKind.OVERWRITE,
                        System.currentTimeMillis(),
                        targetSnapshot.totalRecordCount(),
                        recordCountAdd(deltaFiles) - recordCountDelete(deltaFiles),
                        null,
                        targetSnapshot.watermark(),
                        targetSnapshot.statistics(),
                        targetSnapshot.properties(),
                        nextRowId,
                        null,
                        null);

        // The rollback is an overwrite from the previous latest to the target, so the base files,
        // delta files and index changes describe the transition the callbacks need. These are
        // shared by the pre- and post-commit callbacks below.
        List<SimpleFileEntry> baseFiles =
                SimpleFileEntry.from(new ArrayList<>(latestEntries.values()));
        List<IndexManifestEntry> indexChanges = rollbackIndexChanges(latest, targetSnapshot);

        // Like a regular commit, run the pre-commit callbacks before the snapshot becomes visible.
        // They may veto the rollback by throwing (e.g. a chain-table snapshot branch rejects a
        // pure-DELETE overwrite that would drop a snapshot partition still anchoring delta
        // partitions), in which case the rollback snapshot is never created.
        commitPreCallbacks.forEach(
                callback -> callback.call(baseFiles, deltaFiles, indexChanges, newSnapshot));

        boolean success =
                commitSnapshotImpl(
                        latest, newSnapshot, new ArrayList<>(PartitionEntry.merge(deltaFiles)));
        if (success) {
            // Notify the post-commit callbacks so external views stay in sync with the rolled-back
            // state (e.g. Iceberg compatibility metadata and chain-table overwrite handling).
            CommitCallback.Context context =
                    new CommitCallback.Context(
                            baseFiles,
                            deltaFiles,
                            indexChanges,
                            newSnapshot,
                            newSnapshot.commitIdentifier());
            return Pair.of(true, context);
        }
        return Pair.of(false, null);
    }

    /**
     * Computes the index file changes between the previous latest snapshot and the rollback target,
     * mirroring how the data delta files are derived: entries that only exist in the previous
     * latest are marked as {@link FileKind#DELETE}, entries that only exist in the target are kept
     * as ADD.
     */
    private List<IndexManifestEntry> rollbackIndexChanges(Snapshot latest, Snapshot target) {
        Set<IndexManifestEntry> latestIndexEntries = readIndexEntries(latest.indexManifest());
        Set<IndexManifestEntry> targetIndexEntries = readIndexEntries(target.indexManifest());

        List<IndexManifestEntry> indexChanges = new ArrayList<>();
        for (IndexManifestEntry entry : latestIndexEntries) {
            if (!targetIndexEntries.contains(entry)) {
                indexChanges.add(entry.toDeleteEntry());
            }
        }
        for (IndexManifestEntry entry : targetIndexEntries) {
            if (!latestIndexEntries.contains(entry)) {
                indexChanges.add(entry);
            }
        }
        return indexChanges;
    }

    private Set<IndexManifestEntry> readIndexEntries(@Nullable String indexManifest) {
        if (indexManifest == null) {
            return Collections.emptySet();
        }
        return new HashSet<>(indexManifestFile.read(indexManifest));
    }

    @Nullable
    private static Long maxNextRowId(@Nullable Long left, @Nullable Long right) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        return Math.max(left, right);
    }

    public void compactManifest() {
        compactManifest(null);
    }

    @Override
    public void compactManifest(
            @Nullable Function<List<ManifestFileMeta>, List<ManifestFileMeta>> merger) {
        int retryCount = 0;
        long startMillis = System.currentTimeMillis();
        while (true) {
            boolean success =
                    compactManifestOnce(
                            merger,
                            retryCount == 0
                                    ? AcquireMode.OPTIMISTIC_ALLOWED
                                    : AcquireMode.REQUIRED);
            if (success) {
                break;
            }

            if (System.currentTimeMillis() - startMillis > options.commitTimeout()
                    || retryCount >= options.commitMaxRetries()) {
                throw new RuntimeException(
                        String.format(
                                "Commit failed for table %s after %s millis with %s retries, there maybe exist commit conflicts between multiple jobs.",
                                tableName, options.commitTimeout(), retryCount));
            }

            retryWaiter.retryWait(retryCount);
            retryCount++;
        }
    }

    private boolean compactManifestOnce(
            Function<List<ManifestFileMeta>, List<ManifestFileMeta>> merger, AcquireMode mode) {
        return runWithLock(() -> compactManifestOnceWithoutLock(merger), mode);
    }

    private boolean compactManifestOnceWithoutLock(
            Function<List<ManifestFileMeta>, List<ManifestFileMeta>> merger) {
        Snapshot latestSnapshot = snapshotManager.latestSnapshot();

        if (latestSnapshot == null) {
            return true;
        }

        List<ManifestFileMeta> mergeBeforeManifests =
                manifestList.readDataManifests(latestSnapshot);
        List<ManifestFileMeta> mergeAfterManifests;

        mergeAfterManifests =
                merger != null
                        ? merger.apply(mergeBeforeManifests)
                        : ManifestFileMerger.merge(
                                mergeBeforeManifests,
                                manifestFile,
                                partitionType,
                                manifestCompactionOptions(options),
                                ioManager,
                                true);

        if (new HashSet<>(mergeBeforeManifests).equals(new HashSet<>(mergeAfterManifests))) {
            // no need to commit this snapshot, because no compact were happened
            return true;
        }

        Pair<String, Long> baseManifestList = null;
        Pair<String, Long> deltaManifestList = null;
        Snapshot newSnapshot;
        try {
            baseManifestList = manifestList.write(mergeAfterManifests);
            deltaManifestList = manifestList.write(emptyList());
            newSnapshot =
                    new Snapshot(
                            latestSnapshot.id() + 1,
                            latestSnapshot.schemaId(),
                            baseManifestList.getLeft(),
                            baseManifestList.getRight(),
                            deltaManifestList.getLeft(),
                            deltaManifestList.getRight(),
                            null,
                            null,
                            latestSnapshot.indexManifest(),
                            commitUser,
                            CoreFullVersion.get(),
                            Long.MAX_VALUE,
                            CommitKind.COMPACT,
                            System.currentTimeMillis(),
                            latestSnapshot.totalRecordCount(),
                            0L,
                            null,
                            latestSnapshot.watermark(),
                            latestSnapshot.statistics(),
                            latestSnapshot.properties(),
                            latestSnapshot.nextRowId(),
                            null,
                            latestSnapshot.refreshState());

        } catch (Throwable failure) {
            try {
                commitCleaner.cleanUpNoReuseTmpManifests(
                        baseManifestList, mergeBeforeManifests, mergeAfterManifests);
            } catch (Throwable cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            if (deltaManifestList != null) {
                try {
                    manifestList.delete(deltaManifestList.getKey());
                } catch (Throwable cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            throw failure;
        }

        // A catalog retry can return false after publishing the snapshot. Once publication
        // starts, its manifests and lists may be referenced even if the caller sees a failure.
        return commitSnapshotImpl(latestSnapshot, newSnapshot, emptyList());
    }

    static CoreOptions manifestCompactionOptions(CoreOptions options) {
        // Use copied options so explicit manifest compaction always takes the full-compaction path
        // without changing the table options used by regular commits.
        Options compactOptions = Options.fromMap(options.toMap());
        compactOptions.set(CoreOptions.MANIFEST_MERGE_MIN_COUNT, 1);
        compactOptions.set(CoreOptions.MANIFEST_FULL_COMPACTION_FILE_SIZE, MemorySize.ofBytes(1));
        return new CoreOptions(compactOptions);
    }

    private boolean commitSnapshotImpl(
            @Nullable Snapshot baseSnapshot,
            Snapshot newSnapshot,
            List<PartitionEntry> deltaPartitionEntries) {
        try {
            List<PartitionStatistics> statistics = new ArrayList<>(deltaPartitionEntries.size());
            for (PartitionEntry entry : deltaPartitionEntries) {
                statistics.add(entry.toPartitionStatistics(partitionComputer));
            }
            return snapshotCommit.commit(
                    baseSnapshot == null ? null : baseSnapshot.uuid(),
                    newSnapshot,
                    options.branch(),
                    statistics);
        } catch (Throwable e) {
            // exception when performing the atomic rename,
            // we cannot clean up because we can't determine the success
            throw new RuntimeException(
                    String.format(
                            "Exception occurs when committing snapshot #%d for table %s by user %s "
                                    + "with identifier %s and kind %s. "
                                    + "Cannot clean up because we can't determine the success.",
                            newSnapshot.id(),
                            tableName,
                            newSnapshot.commitUser(),
                            newSnapshot.commitIdentifier(),
                            newSnapshot.commitKind().name()),
                    e);
        }
    }

    private void notifyCommitSuccess(CommitResult result) {
        if (result instanceof CompletedCommitResult) {
            CommitCallback.Context context = ((CompletedCommitResult) result).context;
            commitCallbacks.forEach(callback -> callback.call(context));
        }
    }

    private static class CompletedCommitResult extends SuccessCommitResult {
        private final CommitCallback.Context context;

        private CompletedCommitResult(CommitCallback.Context context) {
            this.context = context;
        }
    }

    @Override
    public void close() {
        IOUtils.closeAllQuietly(commitPreCallbacks);
        IOUtils.closeAllQuietly(commitCallbacks);
        IOUtils.closeQuietly(snapshotCommit);
    }

    /**
     * Stamps the commit snapshot id into {@link DataFileMeta#minSequenceNumber()} / {@link
     * DataFileMeta#maxSequenceNumber()} of APPEND files, reusing these fields instead of adding a
     * new one (same pattern as {@link RowTrackingCommitUtils#assignRowTracking}). COMPACT files are
     * returned unchanged: their input was read through the override path, so their per-record
     * {@code _SEQUENCE_NUMBER} already carries the snapshot id.
     *
     * <p>All records of a snapshot share one id, so intra-snapshot order is not preserved. This is
     * accepted: the default spillable writer collapses a commit's writes through the merge function
     * to one record per key before flush, and the feature targets cross-snapshot ordering only.
     */
    private static List<ManifestEntry> stampSequenceWithSnapshotId(
            long snapshotId, CommitKind commitKind, List<ManifestEntry> files) {
        if (commitKind == CommitKind.COMPACT) {
            return files;
        }
        List<ManifestEntry> result = new ArrayList<>(files.size());
        for (ManifestEntry entry : files) {
            if (entry.kind() == FileKind.ADD) {
                result.add(entry.assignSequenceNumber(snapshotId, snapshotId));
            } else {
                result.add(entry);
            }
        }
        return result;
    }
}
