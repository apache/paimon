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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactCoordinator;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.AppendCompactTaskSerializer;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.snapshot.SnapshotReader;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.createCommitUser;
import static org.apache.paimon.spark.procedure.CompactProcedure.getPartitionsToCompact;
import static org.apache.paimon.spark.procedure.CompactTaskUtils.deserializeCommitMessagesAndReleaseSerializedBytes;
import static org.apache.paimon.spark.utils.SparkProcedureUtils.readParallelism;
import static org.apache.paimon.table.sink.BatchWriteBuilder.COMMIT_IDENTIFIER;
import static org.apache.paimon.utils.ExceptionUtils.rethrow;

/** Executes ordinary bucket-unaware append compaction in one or more Spark batches. */
final class AppendCompactExecutor {
    private static final Logger LOG = LoggerFactory.getLogger(AppendCompactExecutor.class);

    private AppendCompactExecutor() {}

    static void executeSingleBatch(
            FileStoreTable table,
            List<AppendCompactTask> tasks,
            JavaSparkContext context,
            SparkSession spark) {
        executeBatch(table, tasks, context, spark, null);
    }

    // Keep one coordinator and idle partition selection for the entire starting snapshot.
    // Each commit advances the table head independently of this scan.
    static void executeInBatches(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext,
            SparkSession sparkSession) {
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            return;
        }

        SnapshotReader snapshotReader = table.newSnapshotReader().withSnapshot(snapshot);
        if (partitionPredicate != null) {
            snapshotReader.withPartitionFilter(partitionPredicate);
        }
        Set<BinaryRow> partitionsToCompact =
                partitionIdleTime == null
                        ? null
                        : getPartitionsToCompact(snapshotReader, partitionIdleTime);
        AppendCompactCoordinator coordinator =
                AppendCompactCoordinator.forSnapshot(table, snapshot, partitionPredicate);
        AppendCompactCommitState commitState =
                new AppendCompactCommitState(
                        createCommitUser(table.coreOptions().toConfiguration()));
        Throwable failure = null;
        try {
            CompactTaskUtils.executeInBatches(
                    () -> planBatch(coordinator, partitionsToCompact),
                    tasks ->
                            executeBatch(
                                    table, tasks, javaSparkContext, sparkSession, commitState));

            if (!commitState.snapshotPublished) {
                LOG.info(
                        "No append compaction snapshot was published for table {}, skip deferred expiration.",
                        table.fullName());
            }
        } catch (RuntimeException | Error e) {
            failure = e;
            throw e;
        } finally {
            // Defer expiration until all scanning and rewriting in this invocation has ended.
            // Skip it when any batch's commit or snapshot confirmation fails: the last published
            // version may still reference the input files, so expiring them could corrupt external
            // readers.
            if (commitState.snapshotPublished && !commitState.publicationIncomplete) {
                try (TableCommitImpl commit = table.newCommit(commitState.commitUser)) {
                    commit.expire(COMMIT_IDENTIFIER);
                } catch (Throwable cleanupFailure) {
                    if (failure == null) {
                        rethrow(cleanupFailure);
                    } else if (failure != cleanupFailure) {
                        failure.addSuppressed(cleanupFailure);
                    }
                }
            } else if (commitState.publicationIncomplete) {
                // A commit or confirmation failure always unwinds past the batch loop.
                LOG.info(
                        "Skipping deferred expiration for table {} because a batch commit or snapshot "
                                + "confirmation failed; files referenced by the last published version "
                                + "are retained.",
                        table.fullName());
            }
        }
    }

    private static CompactTaskUtils.PlanResult<AppendCompactTask> planBatch(
            AppendCompactCoordinator coordinator, @Nullable Set<BinaryRow> partitionsToCompact) {
        List<AppendCompactTask> tasks;
        try {
            tasks = coordinator.run();
        } catch (EndOfScanException e) {
            return new CompactTaskUtils.PlanResult<>(Collections.emptyList(), true);
        }
        if (partitionsToCompact != null) {
            tasks =
                    tasks.stream()
                            .filter(task -> partitionsToCompact.contains(task.partition()))
                            .collect(Collectors.toList());
        }
        return new CompactTaskUtils.PlanResult<>(tasks, !coordinator.batchRemainFiles());
    }

    private static void executeBatch(
            FileStoreTable table,
            List<AppendCompactTask> compactionTasks,
            JavaSparkContext javaSparkContext,
            SparkSession sparkSession,
            @Nullable AppendCompactCommitState commitState) {
        List<byte[]> serializedTasks;
        try {
            serializedTasks =
                    CompactTaskUtils.serializeTasks(
                            compactionTasks, new AppendCompactTaskSerializer());
        } catch (IOException e) {
            throw new RuntimeException("serialize compaction task failed", e);
        }

        int readParallelism = readParallelism(serializedTasks, sparkSession);
        LOG.info(
                "Starting to execute {} append compact tasks of table {} with read parallelism {}.",
                serializedTasks.size(),
                table.fullName(),
                readParallelism);
        String commitUser =
                commitState == null
                        ? createCommitUser(table.coreOptions().toConfiguration())
                        : commitState.commitUser;
        // Allocate once per batch; retries inside the committer must reuse this identifier.
        long commitIdentifier =
                commitState == null ? COMMIT_IDENTIFIER : commitState.nextCommitIdentifier++;
        JavaRDD<byte[]> commitMessageJavaRDD =
                javaSparkContext
                        .parallelize(serializedTasks, readParallelism)
                        .mapPartitions(
                                (FlatMapFunction<Iterator<byte[]>, byte[]>)
                                        taskIterator -> {
                                            BaseAppendFileStoreWrite write =
                                                    (BaseAppendFileStoreWrite)
                                                            table.store().newWrite(commitUser);
                                            CoreOptions coreOptions = table.coreOptions();
                                            if (coreOptions.rowTrackingEnabled()) {
                                                write.withWriteType(
                                                        SpecialFields.rowTypeWithRowTracking(
                                                                table.rowType()));
                                            }
                                            try {
                                                return CompactTaskUtils.executePartition(
                                                        taskIterator,
                                                        new AppendCompactTaskSerializer(),
                                                        task -> task.doCompact(table, write));
                                            } finally {
                                                write.close();
                                            }
                                        });

        try (TableCommitImpl commit =
                table.newCommit(commitUser).expireOnCommit(commitState == null)) {
            CommitMessageSerializer messageSerializer = new CommitMessageSerializer();
            List<byte[]> serializedMessages = new ArrayList<>(commitMessageJavaRDD.collect());
            List<CommitMessage> messages =
                    deserializeCommitMessagesAndReleaseSerializedBytes(
                            messageSerializer, serializedMessages);
            if (commitState == null) {
                commit.commit(messages);
            } else {
                // Block expiration unless both the commit and confirmation return normally,
                // including when callbacks throw checked exceptions.
                commitState.publicationIncomplete = true;
                commit.commitBatch(commitIdentifier, messages);
                // This lookup reads snapshot files, so multi-batch requires filesystem-managed
                // snapshots.
                commitState.snapshotPublished |=
                        table.snapshotManager()
                                .latestSnapshotOfUser(commitState.commitUser)
                                .isPresent();
                commitState.publicationIncomplete = false;
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static class AppendCompactCommitState {

        private final String commitUser;
        private long nextCommitIdentifier;
        private boolean snapshotPublished;
        private boolean publicationIncomplete;

        private AppendCompactCommitState(String commitUser) {
            this.commitUser = commitUser;
        }
    }
}
