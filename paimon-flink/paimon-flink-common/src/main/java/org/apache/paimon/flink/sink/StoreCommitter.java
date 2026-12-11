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

package org.apache.paimon.flink.sink;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.flink.metrics.FlinkMetricRegistry;
import org.apache.paimon.flink.sink.listener.CommitListeners;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommit;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.utils.IOUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** {@link Committer} for dynamic store. */
public class StoreCommitter implements Committer<Committable, ManifestCommittable> {

    // This committable is persisted in Flink state but must never reach the table commit.
    private static final String CHECKPOINT_WATERMARK_ONLY = "flink.checkpoint-watermark-only";

    private final TableCommitImpl commit;
    @Nullable private final CommitterMetrics committerMetrics;
    private final CommitListeners commitListeners;
    @Nullable private final IOManager commitIOManager;
    private final boolean allowLogOffsetDuplicate;

    public StoreCommitter(FileStoreTable table, TableCommit commit, Context context) {
        this.commit = (TableCommitImpl) commit;

        if (context.metricGroup() != null) {
            this.commit.withMetricRegistry(new FlinkMetricRegistry(context.metricGroup()));
            this.committerMetrics = new CommitterMetrics(context.metricGroup());
        } else {
            this.committerMetrics = null;
        }

        try {
            this.commitListeners = CommitListeners.create(context, table);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to create commit listeners for table " + table.name(), e);
        }

        String[] tempDirs = context.tempDirs();
        if (tempDirs == null) {
            this.commitIOManager = null;
        } else {
            this.commitIOManager = IOManager.create(tempDirs);
            this.commit.withIOManager(commitIOManager);
        }
        allowLogOffsetDuplicate = table.bucketMode() == BucketMode.BUCKET_UNAWARE;
    }

    @VisibleForTesting
    public CommitterMetrics getCommitterMetrics() {
        return committerMetrics;
    }

    @Override
    public boolean forceCreatingSnapshot() {
        return commit.forceCreatingSnapshot();
    }

    @Override
    public Optional<ManifestCommittable> checkpointWatermarkCommittable(
            long checkpointId, long watermark) {
        if (!commitListeners.usesPartitionEndWatermark() || watermark == Long.MIN_VALUE) {
            return Optional.empty();
        }
        ManifestCommittable progress = new ManifestCommittable(checkpointId, watermark);
        progress.addProperty(CHECKPOINT_WATERMARK_ONLY, "true");
        return Optional.of(progress);
    }

    @Override
    public ManifestCommittable combine(
            long checkpointId, long watermark, List<Committable> committables) {
        ManifestCommittable manifestCommittable = new ManifestCommittable(checkpointId, watermark);
        return combine(checkpointId, watermark, manifestCommittable, committables);
    }

    @Override
    public ManifestCommittable combine(
            long checkpointId,
            long watermark,
            ManifestCommittable manifestCommittable,
            List<Committable> committables) {
        for (Committable committable : committables) {
            CommitMessage file = committable.commitMessage();
            manifestCommittable.addFileCommittable(file);
        }
        return manifestCommittable;
    }

    @Override
    public void commit(List<ManifestCommittable> committables)
            throws IOException, InterruptedException {
        List<ManifestCommittable> tableCommittables = tableCommittables(committables);
        commit.commitMultiple(tableCommittables, false);
        calcNumBytesAndRecordsOut(tableCommittables);
        commitListeners.notifyCommittable(
                tableCommittables, true, checkpointWatermark(committables));
    }

    @Override
    public int filterAndCommit(
            List<ManifestCommittable> globalCommittables,
            boolean checkAppendFiles,
            boolean partitionMarkDoneRecoverFromState) {
        List<ManifestCommittable> tableCommittables = tableCommittables(globalCommittables);
        int committed = commit.filterAndCommitMultiple(tableCommittables, checkAppendFiles);
        // update bytes/records metrics for filter-and-commit path as well
        calcNumBytesAndRecordsOut(tableCommittables);
        commitListeners.notifyCommittable(
                tableCommittables,
                partitionMarkDoneRecoverFromState,
                checkpointWatermark(globalCommittables));

        return committed;
    }

    private List<ManifestCommittable> tableCommittables(List<ManifestCommittable> committables) {
        if (committables.stream().noneMatch(StoreCommitter::isCheckpointWatermarkOnly)) {
            return committables;
        }

        List<ManifestCommittable> files =
                committables.stream()
                        .filter(committable -> !isCheckpointWatermarkOnly(committable))
                        .collect(Collectors.toList());
        if (files.isEmpty() && forceCreatingSnapshot()) {
            // Preserve the existing forced empty snapshot with the checkpoint's watermark.
            ManifestCommittable latest = committables.get(committables.size() - 1);
            files.add(new ManifestCommittable(latest.identifier(), latest.watermark()));
        }
        return files;
    }

    private long checkpointWatermark(List<ManifestCommittable> committables) {
        return commitListeners.usesPartitionEndWatermark()
                ? committables.stream()
                        .filter(StoreCommitter::isCheckpointWatermarkOnly)
                        .mapToLong(ManifestCommittable::watermark)
                        .max()
                        .orElse(Long.MIN_VALUE)
                : Long.MIN_VALUE;
    }

    private static boolean isCheckpointWatermarkOnly(ManifestCommittable committable) {
        return committable.properties().containsKey(CHECKPOINT_WATERMARK_ONLY);
    }

    @Override
    public void snapshotState() throws Exception {
        commitListeners.snapshotState();
    }

    @Override
    public Map<Long, List<Committable>> groupByCheckpoint(Collection<Committable> committables) {
        Map<Long, List<Committable>> grouped = new HashMap<>();
        for (Committable c : committables) {
            grouped.computeIfAbsent(c.checkpointId(), k -> new ArrayList<>()).add(c);
        }
        return grouped;
    }

    @Override
    public void close() throws Exception {
        IOUtils.closeAll(commit, commitListeners, commitIOManager);
    }

    public boolean allowLogOffsetDuplicate() {
        return allowLogOffsetDuplicate;
    }

    private void calcNumBytesAndRecordsOut(List<ManifestCommittable> committables) {
        if (committerMetrics == null) {
            return;
        }

        long bytesOut = 0;
        long recordsOut = 0;
        for (ManifestCommittable committable : committables) {
            List<CommitMessage> commitMessages = committable.fileCommittables();
            for (CommitMessage commitMessage : commitMessages) {
                long dataFileSizeInc =
                        calcTotalFileSize(
                                ((CommitMessageImpl) commitMessage).newFilesIncrement().newFiles());
                long dataFileRowCountInc =
                        calcTotalFileRowCount(
                                ((CommitMessageImpl) commitMessage).newFilesIncrement().newFiles());
                bytesOut += dataFileSizeInc;
                recordsOut += dataFileRowCountInc;
            }
        }
        committerMetrics.increaseNumBytesOut(bytesOut);
        committerMetrics.increaseNumRecordsOut(recordsOut);
    }

    private static long calcTotalFileSize(List<DataFileMeta> files) {
        return files.stream().mapToLong(DataFileMeta::fileSize).reduce(Long::sum).orElse(0);
    }

    private static long calcTotalFileRowCount(List<DataFileMeta> files) {
        return files.stream().mapToLong(DataFileMeta::rowCount).reduce(Long::sum).orElse(0);
    }
}
