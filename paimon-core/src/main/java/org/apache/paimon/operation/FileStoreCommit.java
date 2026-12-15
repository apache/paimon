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

import org.apache.paimon.RefreshState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.utils.FileStorePathFactory;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Commit operation which provides commit and overwrite. */
public interface FileStoreCommit extends AutoCloseable {

    FileStoreCommit withIOManager(IOManager ioManager);

    FileStoreCommit ignoreEmptyCommit(boolean ignoreEmptyCommit);

    FileStoreCommit withPartitionExpire(PartitionExpire partitionExpire);

    FileStoreCommit appendCommitCheckConflict(boolean appendCommitCheckConflict);

    /** Use the materialize-DV row-id conflict strategy with snapshots from commit messages. */
    FileStoreCommit materializeDvRowIdCheck();

    /**
     * Check a range sort against its planning snapshot and invalidate overlapping global indexes.
     */
    FileStoreCommit dataEvolutionRangeSortCheck();

    /** Use the row ID checks for a materialized table refresh. */
    void setMaterializedTableRefresh(boolean enabled);

    /** Whether this committer rejected its last range sort with this failure before publication. */
    boolean isRangeSortConflict(RuntimeException failure);

    FileStoreCommit withOperation(Snapshot.Operation operation);

    /**
     * Require the table's latest snapshot id at commit time to match {@code expectedSnapshotId}
     * (including {@code null} when the table must still have no snapshots), throwing {@link
     * java.util.ConcurrentModificationException} otherwise.
     */
    default FileStoreCommit withExpectedLatestSnapshot(@Nullable Long expectedSnapshotId) {
        throw new UnsupportedOperationException();
    }

    /** Operation recorded on snapshots committed by this instance, or null when unset. */
    @Nullable
    Snapshot.Operation operation();

    /** Find out which committables need to be retried when recovering from the failure. */
    List<ManifestCommittable> filterCommitted(List<ManifestCommittable> committables);

    /** Commit from manifest committable with checkAppendFiles. */
    default int commit(ManifestCommittable committable, boolean checkAppendFiles) {
        return commit(committable, checkAppendFiles, null);
    }

    /** Publish refresh progress in the snapshot contributed by the append changes. */
    int commit(
            ManifestCommittable committable,
            boolean checkAppendFiles,
            @Nullable RefreshState refreshState);

    /**
     * Overwrite from manifest committable and partition.
     *
     * @param partition A single partition maps each partition key to a partition value. Depending
     *     on the user-defined statement, the partition might not include all partition keys. Also
     *     note that this partition does not necessarily equal to the partitions of the newly added
     *     key-values. This is just the partition to be cleaned up.
     */
    default int overwritePartition(Map<String, String> partition, ManifestCommittable committable) {
        return overwritePartition(partition, committable, null);
    }

    /** Publish refresh progress together with the overwrite changes. */
    int overwritePartition(
            Map<String, String> partition,
            ManifestCommittable committable,
            @Nullable RefreshState refreshState);

    /** Overwrite from manifest committable and specified partitions. */
    default int overwriteStaticPartitions(
            List<BinaryRow> partitions, ManifestCommittable committable) {
        return overwriteStaticPartitions(partitions, committable, null);
    }

    /** Publish refresh progress together with the specified partition overwrite. */
    int overwriteStaticPartitions(
            List<BinaryRow> partitions,
            ManifestCommittable committable,
            @Nullable RefreshState refreshState);

    /**
     * Drop multiple partitions. The {@link Snapshot.CommitKind} of generated snapshot is {@link
     * Snapshot.CommitKind#OVERWRITE}.
     *
     * @param partitions A list of partition {@link Map}s. NOTE: cannot be empty!
     */
    void dropPartitions(List<Map<String, String>> partitions, long commitIdentifier);

    /**
     * Drop the partitions {@code partitionFilter} matches in the latest snapshot of each commit
     * attempt; a null filter matches every partition. The {@link Snapshot.CommitKind} of generated
     * snapshot is {@link Snapshot.CommitKind#OVERWRITE}.
     */
    void dropPartitions(PartitionPredicate partitionFilter, long commitIdentifier);

    void truncateTable(long commitIdentifier);

    /** Compact the manifest entries only. */
    void compactManifest();

    /** Compact using an engine-specific manifest merger and the normal snapshot publication. */
    default void compactManifest(Function<List<ManifestFileMeta>, List<ManifestFileMeta>> merger) {
        throw new UnsupportedOperationException("Engine manifest merge is not supported");
    }

    /** Roll back to the target snapshot and materialize it as the latest snapshot. */
    boolean rollbackToAsLatest(Snapshot targetSnapshot);

    /**
     * Abort an unsuccessful commit. The data files will be deleted, with {@code threadNum} bounding
     * the concurrent deletes as {@code file-operation.thread-num} does.
     */
    void abort(List<CommitMessage> commitMessages, int threadNum);

    /** With metrics to measure commits. */
    FileStoreCommit withMetrics(CommitMetrics metrics);

    /**
     * Commit new statistics. The {@link Snapshot.CommitKind} of generated snapshot is {@link
     * Snapshot.CommitKind#ANALYZE}.
     */
    void commitStatistics(Statistics stats, long commitIdentifier);

    FileStorePathFactory pathFactory();

    FileIO fileIO();

    @Override
    void close();

    /** A refresh couldn't acquire the lock for any commit attempt. */
    final class CommitLockAcquisitionException extends RuntimeException {

        private final String commitUser;

        CommitLockAcquisitionException(String message, Throwable cause, String commitUser) {
            super(message, cause);
            this.commitUser = commitUser;
        }

        public String commitUser() {
            return commitUser;
        }
    }
}
