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

package org.apache.paimon.spark;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.AbstractCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.StagedTableReplace;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaMergingUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.spark.metric.SparkMetricRegistry;
import org.apache.paimon.spark.write.WriteHelper;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.RowType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Driver-side coordinator for a staged {@code REPLACE TABLE} or {@code REPLACE TABLE AS SELECT}
 * operation.
 */
final class StagedReplaceContext {

    private static final Logger LOG = LoggerFactory.getLogger(StagedReplaceContext.class);

    private static final ConcurrentHashMap<String, StagedReplaceContext> ACTIVE_CONTEXTS =
            new ConcurrentHashMap<>();

    private enum PublicationState {
        STAGING,
        PUBLISHING_DATA,
        PUBLISHED
    }

    private static final class BufferedCommit {
        private final String commitUser;
        private final List<CommitMessage> commitMessages;
        @Nullable private final Snapshot.Operation operation;

        private BufferedCommit(
                String commitUser,
                List<CommitMessage> commitMessages,
                @Nullable Snapshot.Operation operation) {
            this.commitUser = commitUser;
            this.commitMessages = new ArrayList<>(commitMessages);
            this.operation = operation;
        }
    }

    private final String stageId;
    private final Catalog catalog;
    private final Identifier tableIdent;
    private final Snapshot.Operation defaultOperation;
    private final List<BufferedCommit> bufferedCommits =
            Collections.synchronizedList(new ArrayList<>());

    private volatile StagedTableReplace stagedReplace;
    private volatile StagedReplaceFileStoreTable latestStagedTable;
    private volatile PublicationState publicationState = PublicationState.STAGING;
    private volatile boolean cleanupDone = false;

    StagedReplaceContext(
            String stageId,
            Catalog catalog,
            Identifier tableIdent,
            StagedTableReplace stagedReplace,
            StagedReplaceFileStoreTable initialStagedTable,
            Snapshot.Operation defaultOperation) {
        this.stageId = stageId;
        this.catalog = catalog;
        this.tableIdent = tableIdent;
        this.stagedReplace = stagedReplace;
        this.latestStagedTable = initialStagedTable;
        this.defaultOperation = defaultOperation;
    }

    static void register(StagedReplaceContext context) {
        ACTIVE_CONTEXTS.put(context.stageId, context);
    }

    @Nullable
    static StagedReplaceContext get(String stageId) {
        return ACTIVE_CONTEXTS.get(stageId);
    }

    String stageId() {
        return stageId;
    }

    TableSchema currentCandidateSchema() {
        return stagedReplace.candidateTableSchema();
    }

    void recordBufferedCommit(
            String commitUser,
            List<CommitMessage> commitMessages,
            @Nullable Snapshot.Operation operation) {
        bufferedCommits.add(new BufferedCommit(commitUser, commitMessages, operation));
    }

    boolean hasBufferedCommits() {
        return !bufferedCommits.isEmpty();
    }

    synchronized boolean mergeSchema(
            RowType dataRowType,
            boolean typeWidening,
            boolean allowExplicitCast,
            boolean caseSensitive) {
        if (publicationState != PublicationState.STAGING || hasBufferedCommits()) {
            throw new UnsupportedOperationException(
                    "Cannot evolve staged replacement schema after staged data commits have been buffered.");
        }
        TableSchema currentCandidate = stagedReplace.candidateTableSchema();
        TableSchema merged =
                SchemaMergingUtils.mergeSchemas(
                        currentCandidate,
                        dataRowType,
                        typeWidening,
                        allowExplicitCast,
                        caseSensitive);
        if (merged.equals(currentCandidate)) {
            return false;
        }
        TableSchema normalizedCandidate =
                StagedReplaceFileStoreTable.withSchemaId(merged, currentCandidate.id());
        if (normalizedCandidate.equals(currentCandidate)) {
            return false;
        }
        stagedReplace.existingTable().schemaManager().validateSchema(normalizedCandidate);
        Schema updatedUserSchema =
                new Schema(
                        normalizedCandidate.fields(),
                        normalizedCandidate.partitionKeys(),
                        normalizedCandidate.primaryKeys(),
                        stagedReplace.newSchema().options(),
                        normalizedCandidate.comment());
        this.stagedReplace =
                stagedReplace.withUpdatedSchema(updatedUserSchema, normalizedCandidate);
        this.latestStagedTable = latestStagedTable.withCandidateSchema(normalizedCandidate);
        return true;
    }

    void commit(RollbackStagedTable stagedTable) throws Exception {
        try {
            boolean writeStarted = stagedTable.hasWriteStarted() || hasBufferedCommits();
            if (!writeStarted) {
                catalog.commitStagedReplace(tableIdent, stagedReplace);
                verifyCatalogReplacePublished();
                publicationState = PublicationState.PUBLISHED;
                return;
            }

            List<BufferedCommit> snapshotOfBuffered;
            synchronized (bufferedCommits) {
                snapshotOfBuffered = new ArrayList<>(bufferedCommits);
            }

            List<CommitMessage> allMessages = new ArrayList<>();
            String commitUser = null;
            Snapshot.Operation operation = null;
            for (BufferedCommit buffered : snapshotOfBuffered) {
                allMessages.addAll(buffered.commitMessages);
                if (buffered.commitUser != null) {
                    commitUser = buffered.commitUser;
                }
                if (buffered.operation != null
                        && (defaultOperation == null
                                || (buffered.operation != Snapshot.Operation.WRITE
                                        && buffered.operation != Snapshot.Operation.OVERWRITE))) {
                    operation = buffered.operation;
                }
            }
            if (commitUser == null) {
                commitUser = UUID.randomUUID().toString();
            }
            Snapshot.Operation effectiveOperation =
                    operation != null ? operation : defaultOperation;

            final String finalCommitUser = commitUser;
            final SparkMetricRegistry metricRegistry = new SparkMetricRegistry();
            final AtomicReference<FileStoreTable> publishedTableRef = new AtomicReference<>();
            final AtomicReference<Long> expectedPreDataSnapshotIdRef = new AtomicReference<>();
            final AtomicReference<List<CommitMessage>> rebasedMessagesRef =
                    new AtomicReference<>(allMessages);

            Catalog.StagedDataPublisher dataPublisher =
                    new Catalog.StagedDataPublisher() {
                        @Override
                        public String commitUser() {
                            return finalCommitUser;
                        }

                        @Override
                        public void publish(
                                FileStoreTable replacedTable,
                                @Nullable Long expectedPreDataSnapshotId)
                                throws Exception {
                            publishedTableRef.set(replacedTable);
                            expectedPreDataSnapshotIdRef.set(expectedPreDataSnapshotId);
                            List<CommitMessage> rebasedMessages =
                                    rebaseCommitMessages(allMessages, expectedPreDataSnapshotId);
                            rebasedMessagesRef.set(rebasedMessages);

                            TableCommitImpl realCommit = replacedTable.newCommit(finalCommitUser);
                            try {
                                realCommit.withOperation(effectiveOperation);
                                realCommit.withExpectedLatestSnapshot(expectedPreDataSnapshotId);
                                realCommit.withMetricRegistry(metricRegistry);
                                // Always commit an RTAS snapshot, even for 0-row queries, so the
                                // replacement snapshot records the RTAS operation and resets
                                // manifests, index manifests, and statistics when replacing a
                                // previously populated table.
                                realCommit.ignoreEmptyCommit(false);
                                publicationState = PublicationState.PUBLISHING_DATA;
                                realCommit.commit(rebasedMessages);
                                publicationState = PublicationState.PUBLISHED;
                            } finally {
                                realCommit.close();
                            }
                        }
                    };

            try {
                catalog.commitStagedReplace(tableIdent, stagedReplace, dataPublisher);
                FileStoreTable publishedTable = publishedTableRef.get();
                if (publishedTable != null) {
                    WriteHelper.runPostCommit(
                            publishedTable, rebasedMessagesRef.get(), metricRegistry);
                }
            } catch (Exception e) {
                cleanupIfUnpublished(
                        publishedTableRef.get(),
                        expectedPreDataSnapshotIdRef.get(),
                        finalCommitUser,
                        rebasedMessagesRef.get());
                throw e;
            }
        } finally {
            ACTIVE_CONTEXTS.remove(stageId);
        }
    }

    static List<CommitMessage> rebaseCommitMessages(
            List<CommitMessage> messages, @Nullable Long expectedPreDataSnapshotId) {
        long rebasedCheckFromSnapshot =
                expectedPreDataSnapshotId != null
                        ? expectedPreDataSnapshotId
                        : Snapshot.FIRST_SNAPSHOT_ID - 1;
        List<CommitMessage> rebased = new ArrayList<>(messages.size());
        for (CommitMessage message : messages) {
            if (message instanceof CommitMessageImpl
                    && ((CommitMessageImpl) message).checkFromSnapshot() != null) {
                rebased.add(
                        ((CommitMessageImpl) message)
                                .withCheckFromSnapshot(rebasedCheckFromSnapshot));
            } else {
                rebased.add(message);
            }
        }
        return rebased;
    }

    private FileStoreTable verifyCatalogReplacePublished() throws Exception {
        Table reloaded = catalog.getTable(tableIdent);
        if (!(reloaded instanceof FileStoreTable)) {
            throw new IllegalStateException(
                    String.format(
                            "Expected FileStoreTable after replacing %s, but got %s.",
                            tableIdent.getFullName(), reloaded.getClass().getName()));
        }
        FileStoreTable replacedTable = (FileStoreTable) reloaded;

        long expectedFinalSchemaId = stagedReplace.candidateTableSchema().id();
        if (replacedTable.schema().id() != expectedFinalSchemaId) {
            throw new ConcurrentModificationException(
                    String.format(
                            "Table %s schema changed concurrently after staged replace (expected schemaId=%d, actual=%d).",
                            tableIdent.getFullName(),
                            expectedFinalSchemaId,
                            replacedTable.schema().id()));
        }

        Snapshot afterCatalogReplace = replacedTable.snapshotManager().latestSnapshot();
        if (stagedReplace.expectedSnapshotId() == null) {
            if (afterCatalogReplace != null) {
                throw new ConcurrentModificationException(
                        String.format(
                                "Table %s snapshot changed concurrently during staged replace (expected no snapshot, actual=%d).",
                                tableIdent.getFullName(), afterCatalogReplace.id()));
            }
        } else {
            long expectedTruncateId = stagedReplace.expectedSnapshotId() + 1;
            if (afterCatalogReplace == null
                    || afterCatalogReplace.id() != expectedTruncateId
                    || afterCatalogReplace.operation() != Snapshot.Operation.TRUNCATE) {
                throw new ConcurrentModificationException(
                        String.format(
                                "Table %s snapshot changed concurrently during staged replace (expected TRUNCATE snapshot %d, actual=%s).",
                                tableIdent.getFullName(),
                                expectedTruncateId,
                                afterCatalogReplace == null
                                        ? "null"
                                        : afterCatalogReplace.id()
                                                + ":"
                                                + afterCatalogReplace.operation()));
            }
        }
        return replacedTable;
    }

    synchronized void abort() {
        try {
            if (cleanupDone || publicationState != PublicationState.STAGING) {
                return;
            }
            cleanupDone = true;
            List<BufferedCommit> snapshotOfBuffered;
            synchronized (bufferedCommits) {
                snapshotOfBuffered = new ArrayList<>(bufferedCommits);
            }
            List<CommitMessage> allMessages = new ArrayList<>();
            String commitUser = null;
            for (BufferedCommit buffered : snapshotOfBuffered) {
                allMessages.addAll(buffered.commitMessages);
                if (buffered.commitUser != null) {
                    commitUser = buffered.commitUser;
                }
            }
            if (!allMessages.isEmpty()) {
                latestStagedTable.abortBufferedMessagesQuietly(
                        commitUser != null ? commitUser : UUID.randomUUID().toString(),
                        allMessages);
            }
            latestStagedTable.sweepStagedFilesQuietly();
        } finally {
            ACTIVE_CONTEXTS.remove(stageId);
        }
    }

    private synchronized void cleanupIfUnpublished(
            @Nullable FileStoreTable replacedTable,
            @Nullable Long expectedPreDataSnapshotId,
            String commitUser,
            List<CommitMessage> allMessages) {
        if (cleanupDone || publicationState == PublicationState.PUBLISHED) {
            return;
        }
        cleanupDone = true;
        if (publicationState == PublicationState.PUBLISHING_DATA) {
            if (replacedTable == null
                    || AbstractCatalog.hasPublishedDataSnapshotSafely(
                            replacedTable, expectedPreDataSnapshotId, commitUser)) {
                // Data snapshot may have already been published by this commitUser; never delete
                // its data files.
                LOG.warn(
                        "Skipping staged file cleanup for {} because a snapshot by commitUser {} may have been published.",
                        tableIdent.getFullName(),
                        commitUser);
                return;
            }
        }
        if (!allMessages.isEmpty()) {
            latestStagedTable.abortBufferedMessagesQuietly(commitUser, allMessages);
        }
        latestStagedTable.sweepStagedFilesQuietly();
    }
}
