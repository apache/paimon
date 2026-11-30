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

package org.apache.paimon.table.sink;

import org.apache.paimon.RefreshState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.FileStoreCommit;
import org.apache.paimon.operation.PartitionExpire;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.tag.TagAutoCreation;
import org.apache.paimon.tag.TagAutoManager;
import org.apache.paimon.tag.TagTimeExpire;
import org.apache.paimon.utils.CompactedChangelogPathResolver;
import org.apache.paimon.utils.DataFilePathFactories;
import org.apache.paimon.utils.ExecutorThreadFactory;
import org.apache.paimon.utils.FileOperationThreadPool;
import org.apache.paimon.utils.IndexFilePathFactories;

import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;
import org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.apache.paimon.CoreOptions.ExpireExecutionMode;
import static org.apache.paimon.table.sink.BatchWriteBuilder.COMMIT_IDENTIFIER;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;
import static org.apache.paimon.utils.ThreadPoolUtils.randomlyExecuteSequentialReturn;

/** An abstraction layer above {@link FileStoreCommit} to provide snapshot commit and expiration. */
public class TableCommitImpl implements InnerTableCommit {

    private static final Logger LOG = LoggerFactory.getLogger(TableCommitImpl.class);

    private final FileStoreCommit commit;
    @Nullable private final Runnable expireSnapshots;
    @Nullable private final PartitionExpire partitionExpire;
    @Nullable private final TagAutoManager tagAutoManager;
    @Nullable private final Duration consumerExpireTime;
    private final ConsumerManager consumerManager;
    private final ExecutorService maintainExecutor;
    private final AtomicReference<Throwable> maintainError;
    private final Identifier tableIdentifier;
    private final boolean forceCreatingSnapshot;
    private final int threadNum;
    private final ExecutorService fileCheckExecutor;

    @Nullable private Map<String, String> overwritePartitionSpec = null;
    @Nullable private List<BinaryRow> overwriteStaticPartitions = null;
    private boolean batchCommitted = false;
    private boolean expireForEmptyCommit = true;
    private boolean expireOnCommit = true;

    public TableCommitImpl(
            FileStoreCommit commit,
            @Nullable Runnable expireSnapshots,
            @Nullable PartitionExpire partitionExpire,
            @Nullable TagAutoManager tagAutoManager,
            @Nullable Duration consumerExpireTime,
            ConsumerManager consumerManager,
            ExpireExecutionMode expireExecutionMode,
            Identifier tableIdentifier,
            boolean forceCreatingSnapshot,
            int threadNum) {
        if (partitionExpire != null) {
            commit.withPartitionExpire(partitionExpire);
        }

        this.commit = commit;
        this.expireSnapshots = expireSnapshots;
        this.partitionExpire = partitionExpire;
        this.tagAutoManager = tagAutoManager;

        this.consumerExpireTime = consumerExpireTime;
        this.consumerManager = consumerManager;

        this.maintainExecutor =
                expireExecutionMode == ExpireExecutionMode.SYNC
                        ? MoreExecutors.newDirectExecutorService()
                        : Executors.newSingleThreadExecutor(
                                new ExecutorThreadFactory(
                                        Thread.currentThread().getName() + "expire-main-thread"));
        this.maintainError = new AtomicReference<>(null);

        this.tableIdentifier = tableIdentifier;
        this.forceCreatingSnapshot = forceCreatingSnapshot;
        this.threadNum = threadNum;
        this.fileCheckExecutor = FileOperationThreadPool.getExecutorService(threadNum);
    }

    public boolean forceCreatingSnapshot() {
        if (this.forceCreatingSnapshot) {
            return true;
        }
        if (overwritePartitionSpec != null || overwriteStaticPartitions != null) {
            return true;
        }
        return tagAutoManager != null
                && tagAutoManager.getTagAutoCreation() != null
                && tagAutoManager.getTagAutoCreation().forceCreatingSnapshot();
    }

    @Override
    public TableCommitImpl withOverwrite(@Nullable Map<String, String> spec) {
        this.overwritePartitionSpec = spec;
        this.overwriteStaticPartitions = null;
        return this;
    }

    @Override
    public TableCommitImpl withOverwriteStaticPartitions(List<BinaryRow> overwritePartitions) {
        this.overwritePartitionSpec = null;
        this.overwriteStaticPartitions = overwritePartitions;
        return this;
    }

    @Override
    public TableCommitImpl ignoreEmptyCommit(boolean ignoreEmptyCommit) {
        commit.ignoreEmptyCommit(ignoreEmptyCommit);
        return this;
    }

    @Override
    public TableCommitImpl expireForEmptyCommit(boolean expireForEmptyCommit) {
        this.expireForEmptyCommit = expireForEmptyCommit;
        return this;
    }

    /**
     * Controls automatic expiration after commits, without affecting explicit expiration or
     * automatic tag creation.
     */
    public TableCommitImpl expireOnCommit(boolean expireOnCommit) {
        this.expireOnCommit = expireOnCommit;
        return this;
    }

    @Override
    public TableCommitImpl appendCommitCheckConflict(boolean appendCommitCheckConflict) {
        commit.appendCommitCheckConflict(appendCommitCheckConflict);
        return this;
    }

    @Override
    public TableCommitImpl materializeDvRowIdCheck() {
        commit.materializeDvRowIdCheck();
        return this;
    }

    @Override
    public TableCommitImpl dataEvolutionRangeSortCheck() {
        commit.dataEvolutionRangeSortCheck();
        return this;
    }

    public boolean isRangeSortConflict(RuntimeException failure) {
        return commit.isRangeSortConflict(failure);
    }

    @Override
    public TableCommitImpl withOperation(Snapshot.Operation operation) {
        commit.withOperation(operation);
        return this;
    }

    @Override
    public TableCommitImpl withIOManager(IOManager ioManager) {
        commit.withIOManager(ioManager);
        return this;
    }

    @Override
    public InnerTableCommit withMetricRegistry(MetricRegistry registry) {
        commit.withMetrics(new CommitMetrics(registry, tableIdentifier));
        return this;
    }

    @Override
    public void commit(List<CommitMessage> commitMessages) {
        commitBatch(COMMIT_IDENTIFIER, commitMessages);
    }

    /** Commits once with a custom identifier and runs maintenance synchronously. */
    public void commitBatch(long identifier, List<CommitMessage> commitMessages) {
        checkCommitted();
        commit(identifier, commitMessages);
    }

    /** Publishes refreshed target data and its progress in the same snapshot. */
    public void commitRefresh(List<CommitMessage> commitMessages, RefreshState refreshState) {
        checkCommitted();
        commit.setMaterializedTableRefresh(true);
        try {
            commitMultiple(
                    singletonList(createManifestCommittable(COMMIT_IDENTIFIER, commitMessages)),
                    false,
                    refreshState);
        } finally {
            commit.setMaterializedTableRefresh(false);
        }
    }

    /** Returns the last snapshot published by this committer, or {@code -1} if none is known. */
    public long lastCommittedSnapshotId() {
        return commit.lastCommittedSnapshotId();
    }

    @Override
    public void truncateTable() {
        checkCommitted();
        withTemporaryOperation(
                Snapshot.Operation.TRUNCATE, () -> commit.truncateTable(COMMIT_IDENTIFIER));
    }

    @Override
    public void truncatePartitions(List<Map<String, String>> partitionSpecs) {
        withTemporaryOperation(
                Snapshot.Operation.TRUNCATE,
                () -> commit.dropPartitions(partitionSpecs, COMMIT_IDENTIFIER));
    }

    @Override
    public void truncatePartitions(PartitionPredicate partitionFilter) {
        checkNotNull(partitionFilter, "Partition filter cannot be null.");
        withTemporaryOperation(
                Snapshot.Operation.TRUNCATE,
                () -> commit.dropPartitions(partitionFilter, COMMIT_IDENTIFIER));
    }

    /**
     * Records {@code operation} only on snapshots produced by {@code action}. A reused committer
     * otherwise keeps the marker and later commits, including overwrite, inherit it.
     */
    private void withTemporaryOperation(Snapshot.Operation operation, Runnable action) {
        Snapshot.Operation previous = commit.operation();
        commit.withOperation(operation);
        try {
            action.run();
        } finally {
            commit.withOperation(previous);
        }
    }

    @Override
    public void updateStatistics(Statistics statistics) {
        commit.commitStatistics(statistics, COMMIT_IDENTIFIER);
    }

    @Override
    public void compactManifests() {
        commit.compactManifest();
    }

    @Override
    public void compactManifests(Function<List<ManifestFileMeta>, List<ManifestFileMeta>> merger) {
        commit.compactManifest(merger);
    }

    public boolean rollbackToAsLatest(Tag targetTag) {
        checkCommitted();
        boolean success = commit.rollbackToAsLatest(targetTag.trimToSnapshot());
        if (success) {
            // Skip automatic expiration for the rollback path. rollback_to_as_latest promises not
            // to
            // delete snapshots or tags whose snapshot id is larger than the target snapshot, but
            // the newly committed latest snapshot would otherwise let expiration (e.g. a low
            // snapshot.num-retained.max) immediately remove the rolled-back snapshot and the later
            // snapshots/tags it is meant to preserve.
            maintain(COMMIT_IDENTIFIER, maintainExecutor, false);
        }
        return success;
    }

    private void checkCommitted() {
        checkState(!batchCommitted, "BatchTableCommit only support one-time committing.");
        batchCommitted = true;
    }

    @Override
    public void commit(long identifier, List<CommitMessage> commitMessages) {
        commit(createManifestCommittable(identifier, commitMessages));
    }

    @Override
    public int filterAndCommit(Map<Long, List<CommitMessage>> commitIdentifiersAndMessages) {
        return filterAndCommitMultiple(
                commitIdentifiersAndMessages.entrySet().stream()
                        .map(e -> createManifestCommittable(e.getKey(), e.getValue()))
                        .collect(Collectors.toList()));
    }

    private ManifestCommittable createManifestCommittable(
            long identifier, List<CommitMessage> commitMessages) {
        ManifestCommittable committable = new ManifestCommittable(identifier);
        for (CommitMessage commitMessage : commitMessages) {
            committable.addFileCommittable(commitMessage);
        }
        return committable;
    }

    public void commit(ManifestCommittable committable) {
        commitMultiple(singletonList(committable), false);
    }

    public void commitMultiple(List<ManifestCommittable> committables, boolean checkAppendFiles) {
        commitMultiple(committables, checkAppendFiles, null);
    }

    private void commitMultiple(
            List<ManifestCommittable> committables,
            boolean checkAppendFiles,
            @Nullable RefreshState refreshState) {
        if (overwritePartitionSpec == null && overwriteStaticPartitions == null) {
            int newSnapshots = 0;
            for (ManifestCommittable committable : committables) {
                newSnapshots += commit.commit(committable, checkAppendFiles, refreshState);
            }
            if (!committables.isEmpty()) {
                maintain(
                        committables.get(committables.size() - 1).identifier(),
                        maintainExecutor,
                        newSnapshots > 0 || expireForEmptyCommit);
            }
        } else {
            ManifestCommittable committable;
            if (committables.size() > 1) {
                throw new RuntimeException(
                        "Multiple committables appear in overwrite mode, this may be a bug, please report it: "
                                + committables);
            } else if (committables.size() == 1) {
                committable = committables.get(0);
            } else {
                // create an empty committable
                // identifier is Long.MAX_VALUE, come from batch job
                // TODO maybe it can be produced by CommitterOperator
                committable = new ManifestCommittable(Long.MAX_VALUE);
            }
            int newSnapshots =
                    overwriteStaticPartitions == null
                            ? commit.overwritePartition(
                                    overwritePartitionSpec, committable, refreshState)
                            : commit.overwriteStaticPartitions(
                                    overwriteStaticPartitions, committable, refreshState);
            maintain(
                    committable.identifier(),
                    maintainExecutor,
                    newSnapshots > 0 || expireForEmptyCommit);
        }
    }

    public int filterAndCommitMultiple(List<ManifestCommittable> committables) {
        return filterAndCommitMultiple(committables, true);
    }

    public int filterAndCommitMultiple(
            List<ManifestCommittable> committables, boolean checkAppendFiles) {
        List<ManifestCommittable> sortedCommittables =
                committables.stream()
                        // identifier must be in increasing order
                        .sorted(Comparator.comparingLong(ManifestCommittable::identifier))
                        .collect(Collectors.toList());
        List<ManifestCommittable> retryCommittables = commit.filterCommitted(sortedCommittables);

        if (!retryCommittables.isEmpty()) {
            checkFilesExistence(retryCommittables);
            commitMultiple(retryCommittables, checkAppendFiles);
        }
        return retryCommittables.size();
    }

    private void checkFilesExistence(List<ManifestCommittable> committables) {
        List<Path> files = new ArrayList<>();
        DataFilePathFactories factories = new DataFilePathFactories(commit.pathFactory());
        IndexFilePathFactories indexFactories = new IndexFilePathFactories(commit.pathFactory());
        for (ManifestCommittable committable : committables) {
            for (CommitMessage message : committable.fileCommittables()) {
                CommitMessageImpl msg = (CommitMessageImpl) message;
                DataFilePathFactory pathFactory =
                        factories.get(message.partition(), message.bucket());
                IndexPathFactory indexFileFactory =
                        indexFactories.get(message.partition(), message.bucket());
                Consumer<DataFileMeta> collector = f -> files.addAll(f.collectFiles(pathFactory));
                msg.newFilesIncrement().newFiles().forEach(collector);
                msg.newFilesIncrement().changelogFiles().forEach(collector);
                msg.newFilesIncrement().newIndexFiles().stream()
                        .map(indexFileFactory::toPath)
                        .forEach(files::add);
                msg.compactIncrement().compactAfter().forEach(collector);
                msg.compactIncrement().changelogFiles().forEach(collector);
                msg.compactIncrement().newIndexFiles().stream()
                        .map(indexFileFactory::toPath)
                        .forEach(files::add);

                // skip compact before files, deleted index files
            }
        }

        // Resolve compacted changelog files to their real file paths
        List<Path> resolvedFiles = new ArrayList<>();
        for (Path file : files) {
            resolvedFiles.add(CompactedChangelogPathResolver.resolveCompactedChangelogPath(file));
        }
        // Deduplicate paths as multiple compacted changelog references may resolve to the same
        // physical file
        resolvedFiles = resolvedFiles.stream().distinct().collect(Collectors.toList());

        Predicate<Path> nonExists =
                p -> {
                    try {
                        return !commit.fileIO().exists(p);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                };

        List<Path> nonExistFiles =
                Lists.newArrayList(
                        randomlyExecuteSequentialReturn(
                                fileCheckExecutor,
                                f -> nonExists.test(f) ? singletonList(f) : emptyList(),
                                resolvedFiles));

        if (!nonExistFiles.isEmpty()) {
            String message =
                    String.join(
                            "\n",
                            "Cannot recover from this checkpoint because some files in the snapshot that"
                                    + " need to be resubmitted have been deleted:",
                            "    "
                                    + nonExistFiles.stream()
                                            .map(Object::toString)
                                            .collect(Collectors.joining(",")),
                            "    The most likely reason is because you are recovering from a very old savepoint that"
                                    + " contains some uncommitted files that have already been deleted.");
            throw new RuntimeException(message);
        }
    }

    private void maintain(long identifier, ExecutorService executor, boolean doExpire) {
        if (maintainError.get() != null) {
            throw new RuntimeException(maintainError.get());
        }

        if (batchCommitted) {
            maintain(identifier, doExpire);
        } else {
            executor.execute(
                    () -> {
                        try {
                            maintain(identifier, doExpire);
                        } catch (Throwable t) {
                            LOG.error("Executing maintain encountered an error.", t);
                            maintainError.compareAndSet(null, t);
                        }
                    });
        }
    }

    private void maintain(long identifier, boolean doExpire) {
        if (tagAutoManager != null) {
            TagAutoCreation tagAutoCreation = tagAutoManager.getTagAutoCreation();
            if (tagAutoCreation != null) {
                tagAutoCreation.run();
            }
        }

        if (doExpire && expireOnCommit) {
            expire(identifier);
        }
    }

    /** Runs configured tag, partition, consumer and snapshot expiration. */
    public void expire(long identifier) {
        if (tagAutoManager != null) {
            TagTimeExpire tagTimeExpire = tagAutoManager.getTagTimeExpire();
            if (tagTimeExpire != null) {
                tagTimeExpire.expire();
            }
        }

        if (partitionExpire != null) {
            partitionExpire.expire(identifier);
        }

        // expire consumer first to avoid preventing snapshot expiration
        if (consumerExpireTime != null) {
            consumerManager.expire(Instant.now().minus(consumerExpireTime).toEpochMilli());
        }

        // snapshot expiration usually take the most time, so put it at the end
        expireSnapshots();
    }

    public void expireSnapshots() {
        if (expireSnapshots != null) {
            expireSnapshots.run();
        }
    }

    @Override
    public void close() throws Exception {
        commit.close();
        maintainExecutor.shutdownNow();
    }

    @Override
    public void abort(List<CommitMessage> commitMessages) {
        commit.abort(commitMessages, threadNum);
    }

    @VisibleForTesting
    public ExecutorService getMaintainExecutor() {
        return maintainExecutor;
    }
}
