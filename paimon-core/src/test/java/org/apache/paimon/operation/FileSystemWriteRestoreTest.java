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
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.Optional;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Tests for {@link FileSystemWriteRestore}. */
class FileSystemWriteRestoreTest {

    @Test
    void testRestoreIndexesWithoutScanningDataFileMetas() {
        Snapshot snapshot = mock(Snapshot.class);
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        when(snapshotManager.latestSnapshotFromFileSystem()).thenReturn(snapshot);
        FileStoreScan scan = mock(FileStoreScan.class);
        IndexFileHandler handler = mock(IndexFileHandler.class);
        IndexFileMeta hash = new IndexFileMeta("HASH", "hash", 1, 3, null, null, null);
        IndexFileMeta dv = new IndexFileMeta(DELETION_VECTORS_INDEX, "dv", 1, 1, null, null, null);
        IndexFileMeta ann = new IndexFileMeta("test-vector-ann", "ann", 1, 1, null, null, null);
        when(handler.scanHashIndex(snapshot, EMPTY_ROW, 0)).thenReturn(Optional.of(hash));
        when(handler.scan(snapshot, DELETION_VECTORS_INDEX, EMPTY_ROW, 0))
                .thenReturn(Collections.singletonList(dv));
        when(handler.scanSourceIndexes(snapshot, EMPTY_ROW, 0))
                .thenReturn(Collections.singletonList(ann));

        FileSystemWriteRestore restore =
                new FileSystemWriteRestore(
                        new CoreOptions(new HashMap<>()), snapshotManager, scan, handler);
        RestoreFiles restored = restore.restoreFiles(EMPTY_ROW, 0, true, true, true, false);

        assertThat(restored.snapshot()).isSameAs(snapshot);
        assertThat(restored.dataFiles()).isEmpty();
        assertThat(restored.totalBuckets()).isNull();
        assertThat(restored.dynamicBucketIndex()).isSameAs(hash);
        assertThat(restored.deleteVectorsIndex()).containsExactly(dv);
        assertThat(restored.sourceIndexPayloads()).containsExactly(ann);
        verifyNoInteractions(scan);
    }

    @Test
    void testRestoreFromPinnedSnapshotForPostponeBucket() {
        Snapshot pinned = mock(Snapshot.class);
        Snapshot latest = mock(Snapshot.class);
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        when(snapshotManager.snapshotFromFileSystem(5L)).thenReturn(pinned);
        when(snapshotManager.latestSnapshotFromFileSystem()).thenReturn(latest);

        FileStoreScan scan = mock(FileStoreScan.class);
        FileStoreScan.Plan plan = mock(FileStoreScan.Plan.class);
        when(scan.withSnapshot(pinned)).thenReturn(scan);
        when(scan.withPartitionBucket(EMPTY_ROW, 0)).thenReturn(scan);
        when(scan.plan()).thenReturn(plan);
        when(plan.files()).thenReturn(Collections.emptyList());

        IndexFileMeta ann = new IndexFileMeta("test-vector-ann", "ann", 1, 1, null, null, null);
        IndexFileHandler indexFileHandler = mock(IndexFileHandler.class);
        when(indexFileHandler.scanSourceIndexes(pinned, EMPTY_ROW, 0))
                .thenReturn(Collections.singletonList(ann));

        FileSystemWriteRestore restore =
                new FileSystemWriteRestore(
                        new CoreOptions(new HashMap<>()),
                        snapshotManager,
                        scan,
                        indexFileHandler,
                        5L);

        RestoreFiles restored = restore.restoreFiles(EMPTY_ROW, 0, false, false, true, true);

        assertThat(restored.snapshot()).isSameAs(pinned);
        assertThat(restored.sourceIndexPayloads()).containsExactly(ann);
        verify(scan).withSnapshot(pinned);
        verify(indexFileHandler).scanSourceIndexes(pinned, EMPTY_ROW, 0);
        verify(snapshotManager, never()).latestSnapshotFromFileSystem();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRestoreSourceIndexPayloadsThroughLegacyWrapper(boolean scanDataFileMetas) {
        Snapshot snapshot = mock(Snapshot.class);
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        when(snapshotManager.latestSnapshotFromFileSystem()).thenReturn(snapshot);

        FileStoreScan scan = mock(FileStoreScan.class);
        FileStoreScan.Plan plan = mock(FileStoreScan.Plan.class);
        when(scan.withSnapshot(snapshot)).thenReturn(scan);
        when(scan.withPartitionBucket(EMPTY_ROW, 0)).thenReturn(scan);
        when(scan.plan()).thenReturn(plan);
        DataFileMeta dataFile = mock(DataFileMeta.class);
        ManifestEntry entry = mock(ManifestEntry.class);
        when(entry.file()).thenReturn(dataFile);
        when(entry.totalBuckets()).thenReturn(1);
        when(plan.files()).thenReturn(Collections.singletonList(entry));

        IndexFileMeta ann = new IndexFileMeta("test-vector-ann", "ann", 1, 1, null, null, null);
        IndexFileHandler indexFileHandler = mock(IndexFileHandler.class);
        when(indexFileHandler.scanSourceIndexes(snapshot, EMPTY_ROW, 0))
                .thenReturn(Collections.singletonList(ann));

        FileSystemWriteRestore restore =
                new FileSystemWriteRestore(
                        new CoreOptions(new HashMap<>()), snapshotManager, scan, indexFileHandler);

        // Simulate a legacy wrapper that implements only the five-argument overload.
        WriteRestore legacyRestore =
                new WriteRestore() {
                    @Override
                    public long latestCommittedIdentifier(String user) {
                        return restore.latestCommittedIdentifier(user);
                    }

                    @Override
                    public RestoreFiles restoreFiles(
                            BinaryRow partition,
                            int bucket,
                            boolean scanDynamicBucketIndex,
                            boolean scanDeleteVectorsIndex,
                            boolean scanSourceIndexPayloads) {
                        return restore.restoreFiles(
                                partition,
                                bucket,
                                scanDynamicBucketIndex,
                                scanDeleteVectorsIndex,
                                scanSourceIndexPayloads);
                    }
                };

        RestoreFiles restored =
                legacyRestore.restoreFiles(EMPTY_ROW, 0, false, false, true, scanDataFileMetas);

        // Legacy implementations keep scanning metadata even when the caller permits skipping it.
        assertThat(restored.snapshot()).isSameAs(snapshot);
        assertThat(restored.dataFiles()).containsExactly(dataFile);
        assertThat(restored.totalBuckets()).isEqualTo(1);
        assertThat(restored.sourceIndexPayloads()).containsExactly(ann);
        verify(scan).plan();
        verify(indexFileHandler, never()).scanHashIndex(snapshot, EMPTY_ROW, 0);
        verify(indexFileHandler, never()).scan(snapshot, DELETION_VECTORS_INDEX, EMPTY_ROW, 0);
    }
}
