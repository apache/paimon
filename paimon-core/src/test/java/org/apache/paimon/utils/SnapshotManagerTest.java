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

package org.apache.paimon.utils;

import org.apache.paimon.Changelog;
import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.paimon.SnapshotTest.newChangelogManager;
import static org.apache.paimon.SnapshotTest.newSnapshotManager;
import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/** Tests for {@link SnapshotManager}. */
public class SnapshotManagerTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testRetry() throws IOException {
        SnapshotManager snapshotManager =
                newSnapshotManager(LocalFileIO.create(), new Path(tempDir.toString()));
        File file = new File(tempDir.toFile(), "/snapshot/snapshot-1");
        file.getParentFile().mkdir();
        file.createNewFile();
        assertThatThrownBy(() -> snapshotManager.snapshot(1))
                .hasMessageContaining("Retry fail after 10 times");
    }

    @Test
    public void testFromPathRetriesMissingAndIncompleteFile() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Path path = new Path(tempDir.toString(), "snapshot-1");
        Snapshot snapshot = createSnapshotWithMillis(1, 1000);
        Mockito.when(fileIO.readFileUtf8(path))
                .thenThrow(new FileNotFoundException(path.toString()))
                .thenReturn("", snapshot.toJson());

        assertThat(SnapshotManager.fromPath(fileIO, path)).isEqualTo(snapshot);
        Mockito.verify(fileIO, Mockito.times(3)).readFileUtf8(path);
    }

    @Test
    public void testFromPathFailsWhenFileNotFoundAfterRetries() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Path path = new Path(tempDir.toString(), "snapshot-1");
        FileNotFoundException failure = new FileNotFoundException(path.toString());
        Mockito.when(fileIO.readFileUtf8(path)).thenThrow(failure);

        assertThatThrownBy(() -> SnapshotManager.fromPath(fileIO, path))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Snapshot file " + path + " does not exist.")
                .hasCause(failure);
        Mockito.verify(fileIO, Mockito.times(3)).readFileUtf8(path);
    }

    @Test
    public void testTryFromPathDoesNotRetryMissingFile() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Path path = new Path(tempDir.toString(), "snapshot-1");
        FileNotFoundException failure = new FileNotFoundException(path.toString());
        Mockito.when(fileIO.readFileUtf8(path)).thenThrow(failure);

        assertThatThrownBy(() -> SnapshotManager.tryFromPath(fileIO, path)).isSameAs(failure);
        Mockito.verify(fileIO).readFileUtf8(path);
    }

    @Test
    public void testFromPathDoesNotRetryOtherIOException() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Path path = new Path(tempDir.toString(), "snapshot-1");
        IOException failure = new IOException("Read failure");
        Mockito.when(fileIO.readFileUtf8(path)).thenThrow(failure);

        assertThatThrownBy(() -> SnapshotManager.fromPath(fileIO, path))
                .hasMessageContaining("Fails to read snapshot from path " + path)
                .hasCause(failure);
        Mockito.verify(fileIO).readFileUtf8(path);
    }

    @Test
    public void testFromPathRestoresInterruptedStatus() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Path path = new Path(tempDir.toString(), "snapshot-1");
        Mockito.when(fileIO.readFileUtf8(path))
                .thenThrow(new FileNotFoundException(path.toString()));

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> SnapshotManager.fromPath(fileIO, path))
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            Mockito.verify(fileIO).readFileUtf8(path);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testSnapshotPath() {
        SnapshotManager snapshotManager =
                newSnapshotManager(LocalFileIO.create(), new Path(tempDir.toString()));
        for (int i = 0; i < 20; i++) {
            assertThat(snapshotManager.snapshotPath(i))
                    .isEqualTo(new Path(tempDir.toString() + "/snapshot/snapshot-" + i));
        }
    }

    @Test
    public void testSnapshotRangeSkipsExpiredFilesAndRetriesLatest() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        SnapshotManager manager =
                Mockito.spy(newSnapshotManager(fileIO, new Path(tempDir.toString())));
        Mockito.doReturn(1L).when(manager).earliestSnapshotId();
        Mockito.doReturn(4L).when(manager).latestSnapshotId();
        Mockito.when(fileIO.readFileUtf8(manager.snapshotPath(1)))
                .thenThrow(new FileNotFoundException());
        Mockito.when(fileIO.readFileUtf8(manager.snapshotPath(2)))
                .thenThrow(new FileNotFoundException());
        Mockito.when(fileIO.readFileUtf8(manager.snapshotPath(3)))
                .thenReturn(createSnapshotWithMillis(3, 3000).toJson());
        Mockito.when(fileIO.readFileUtf8(manager.snapshotPath(4)))
                .thenThrow(new FileNotFoundException())
                .thenReturn(createSnapshotWithMillis(4, 4000).toJson());

        assertThat(manager.snapshotsWithinRange(Optional.empty(), Optional.empty()))
                .toIterable()
                .extracting(Snapshot::id)
                .containsExactly(3L, 4L);
    }

    @Test
    public void testSnapshotRangeSkipsExpiredLatest() throws IOException {
        FileIO fileIO = LocalFileIO.create();
        SnapshotManager manager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        fileIO.tryToWriteAtomic(
                manager.snapshotPath(1), createSnapshotWithMillis(1, 1000).toJson());
        fileIO.tryToWriteAtomic(
                manager.snapshotPath(2), createSnapshotWithMillis(2, 2000).toJson());

        Iterator<Snapshot> snapshots =
                manager.snapshotsWithinRange(Optional.empty(), Optional.empty());
        assertThat(snapshots.next().id()).isEqualTo(1L);

        fileIO.tryToWriteAtomic(
                manager.snapshotPath(3), createSnapshotWithMillis(3, 3000).toJson());
        manager.commitLatestHint(3);
        manager.deleteSnapshot(1);
        manager.deleteSnapshot(2);

        assertThat(snapshots.hasNext()).isFalse();
    }

    @Test
    public void testSnapshotRangePropagatesReadFailure() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        SnapshotManager manager =
                Mockito.spy(newSnapshotManager(fileIO, new Path(tempDir.toString())));
        Mockito.doReturn(1L).when(manager).earliestSnapshotId();
        Mockito.doReturn(2L).when(manager).latestSnapshotId();
        IOException failure = new IOException("Read failure");
        Mockito.when(fileIO.readFileUtf8(manager.snapshotPath(1))).thenThrow(failure);

        assertThatThrownBy(
                        () ->
                                manager.snapshotsWithinRange(Optional.empty(), Optional.empty())
                                        .hasNext())
                .hasCause(failure);
    }

    @Test
    public void testSnapshotsWithIdSkipsExpiredSnapshot() throws Exception {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Mockito.when(fileIO.exists(Mockito.any(Path.class))).thenReturn(true);
        Mockito.when(fileIO.readFileUtf8(Mockito.any(Path.class)))
                .thenThrow(new FileNotFoundException());
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));

        assertThat(snapshotManager.snapshotsWithId(Collections.singletonList(1L)).hasNext())
                .isFalse();
        Mockito.verify(fileIO).readFileUtf8(snapshotManager.snapshotPath(1L));
    }

    @Test
    public void testSnapshotExistsRetriesAfterIOException() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Mockito.when(fileIO.exists(Mockito.any(Path.class)))
                .thenThrow(new IOException("Temporary failure"))
                .thenReturn(true);
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));

        assertThat(snapshotManager.snapshotExists(2)).isTrue();
        Mockito.verify(fileIO, Mockito.times(2)).exists(Mockito.any(Path.class));
    }

    @Test
    public void testSnapshotExistsFailsAfterMaxAttempts() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Mockito.when(fileIO.exists(Mockito.any(Path.class)))
                .thenThrow(new IOException("Persistent failure"));
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));

        assertThatThrownBy(() -> snapshotManager.snapshotExists(2))
                .hasMessageContaining("Failed to check whether snapshot #2 exists")
                .hasMessageContaining("after 3 attempts")
                .hasRootCauseMessage("Persistent failure");
        Mockito.verify(fileIO, Mockito.times(3)).exists(Mockito.any(Path.class));
    }

    @Test
    public void testSnapshotExistsRestoresInterruptedStatus() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class);
        Mockito.when(fileIO.exists(Mockito.any(Path.class)))
                .thenThrow(new IOException("Temporary failure"));
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> snapshotManager.snapshotExists(2))
                    .hasMessageContaining("Interrupted while checking whether snapshot #2 exists")
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            Mockito.verify(fileIO).exists(Mockito.any(Path.class));
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testLatestSnapshotOfUserStopsAtSnapshotDeletedDuringRead() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        for (long id = 1; id <= 3; id++) {
            fileIO.tryToWriteAtomic(
                    snapshotManager.snapshotPath(id),
                    createSnapshotWithMillis(id, id * 1000).toJson());
        }
        Path expiring = snapshotManager.snapshotPath(1);
        Mockito.doAnswer(
                        invocation -> {
                            fileIO.deleteQuietly(expiring);
                            throw new IOException("404 Not Found");
                        })
                .when(fileIO)
                .newInputStream(expiring);

        assertThat(snapshotManager.latestSnapshotOfUser("currentCommitUser")).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testEarliestSnapshot(boolean isRaceCondition) throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), isRaceCondition);
        // create 10 snapshots
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis + i * 1000);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.earliestSnapshot().id()).isEqualTo(isRaceCondition ? 1 : 0);
    }

    @Test
    public void testLatestSnapshotWithConcurrentExpiration() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new LatestSnapshotRaceManager(localFileIO, new Path(tempDir.toString()), millis);
        Snapshot snapshot = createSnapshotWithMillis(0, millis);
        localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(0), snapshot.toJson());

        assertThat(snapshotManager.latestSnapshotFromFileSystem().id()).isEqualTo(1);
    }

    @Test
    public void testLatestSnapshotStillFailsWhenNoNewerSnapshotExists() {
        SnapshotManager snapshotManager =
                Mockito.spy(newSnapshotManager(LocalFileIO.create(), new Path(tempDir.toString())));
        Mockito.doReturn(1L).when(snapshotManager).latestSnapshotIdFromFileSystem();

        assertThatThrownBy(snapshotManager::latestSnapshotFromFileSystem)
                .hasMessageContaining("Snapshot file")
                .hasMessageContaining("does not exist");
    }

    @Test
    public void testRepairEarliestSnapshot() throws IOException {
        FileIO fileIO = LocalFileIO.create();
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(1), createSnapshotWithMillis(1, 1000).toJson());
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(5), createSnapshotWithMillis(5, 5000).toJson());
        snapshotManager.commitEarliestHint(1);
        snapshotManager.commitLatestHint(5);

        assertThat(snapshotManager.repairEarliestSnapshot(5)).isEqualTo(1);
        assertThat(snapshotManager.earliestSnapshotId()).isEqualTo(5);

        assertThat(snapshotManager.repairEarliestSnapshot(5)).isEqualTo(5);
        assertThat(snapshotManager.earliestSnapshotId()).isEqualTo(5);
    }

    @Test
    public void testRepairEarliestSnapshotRejectsBackwardTarget() throws IOException {
        FileIO fileIO = LocalFileIO.create();
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(1), createSnapshotWithMillis(1, 1000).toJson());
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(5), createSnapshotWithMillis(5, 5000).toJson());
        snapshotManager.commitEarliestHint(5);
        snapshotManager.commitLatestHint(5);

        assertThatThrownBy(() -> snapshotManager.repairEarliestSnapshot(1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be earlier than current earliest snapshot");
    }

    @Test
    public void testRepairEarliestSnapshotRejectsMissingTarget() throws IOException {
        FileIO fileIO = LocalFileIO.create();
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(1), createSnapshotWithMillis(1, 1000).toJson());
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(5), createSnapshotWithMillis(5, 5000).toJson());
        snapshotManager.commitEarliestHint(1);
        snapshotManager.commitLatestHint(5);

        assertThatThrownBy(() -> snapshotManager.repairEarliestSnapshot(4))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Snapshot 4 does not exist");
    }

    @Test
    public void testRepairEarliestSnapshotRejectsNonContinuousSuffix() throws IOException {
        FileIO fileIO = LocalFileIO.create();
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        for (long snapshotId : new long[] {1, 3, 5, 6}) {
            fileIO.tryToWriteAtomic(
                    snapshotManager.snapshotPath(snapshotId),
                    createSnapshotWithMillis(snapshotId, snapshotId * 1000).toJson());
        }
        snapshotManager.commitEarliestHint(1);
        snapshotManager.commitLatestHint(6);

        assertThatThrownBy(() -> snapshotManager.repairEarliestSnapshot(3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Snapshot 4 does not exist");
    }

    @Test
    public void testRepairEarliestSnapshotListsSnapshots() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        for (long snapshotId : new long[] {1, 3, 4, 5, 6}) {
            fileIO.tryToWriteAtomic(
                    snapshotManager.snapshotPath(snapshotId),
                    createSnapshotWithMillis(snapshotId, snapshotId * 1000).toJson());
        }
        snapshotManager.commitEarliestHint(1);
        snapshotManager.commitLatestHint(6);
        Mockito.clearInvocations(fileIO);

        assertThat(snapshotManager.repairEarliestSnapshot(3)).isEqualTo(1);
        Mockito.verify(fileIO).listStatus(snapshotManager.snapshotDirectory());
        Mockito.verify(fileIO, Mockito.never()).exists(snapshotManager.snapshotPath(4));
    }

    @Test
    public void testRepairEarliestSnapshotRejectsTargetAfterLatest() throws IOException {
        FileIO fileIO = LocalFileIO.create();
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(1), createSnapshotWithMillis(1, 1000).toJson());
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(5), createSnapshotWithMillis(5, 5000).toJson());
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(10), createSnapshotWithMillis(10, 10000).toJson());
        snapshotManager.commitEarliestHint(1);
        snapshotManager.commitLatestHint(5);

        assertThatThrownBy(() -> snapshotManager.repairEarliestSnapshot(10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be later than latest snapshot");
    }

    @Test
    public void testRepairEarliestSnapshotRejectsContinuousTarget() throws IOException {
        FileIO fileIO = LocalFileIO.create();
        SnapshotManager snapshotManager = newSnapshotManager(fileIO, new Path(tempDir.toString()));
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(1), createSnapshotWithMillis(1, 1000).toJson());
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(4), createSnapshotWithMillis(4, 4000).toJson());
        fileIO.tryToWriteAtomic(
                snapshotManager.snapshotPath(5), createSnapshotWithMillis(5, 5000).toJson());
        snapshotManager.commitEarliestHint(1);
        snapshotManager.commitLatestHint(5);

        assertThatThrownBy(() -> snapshotManager.repairEarliestSnapshot(5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not immediately follow a snapshot gap");
    }

    @Test
    public void testEarliestSnapshotThrowsWhenRetryExhausted() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), true);
        Snapshot snapshot = createSnapshotWithMillis(0, 1684726826L);
        localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(0), snapshot.toJson());

        assertThatThrownBy(snapshotManager::earliestSnapshot)
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Cannot find earliest snapshot");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testEarlierOrEqualWatermark(boolean isRaceCondition) throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), isRaceCondition);
        // create 10 snapshots
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis + i * 1000, millis + i * 1000);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        if (isRaceCondition) {
            // The earliest snapshot has expired, so no remaining snapshot carries a
            // watermark earlier than or equal to the requested one
            assertThat(snapshotManager.earlierOrEqualWatermark(millis + 999)).isNull();
        } else {
            assertThat(snapshotManager.earlierOrEqualWatermark(millis + 999).id()).isEqualTo(0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testEarlierThanTimeMillis(boolean isRaceCondition) throws IOException {
        long base = System.currentTimeMillis();
        ThreadLocalRandom random = ThreadLocalRandom.current();

        int numSnapshots = isRaceCondition ? random.nextInt(2, 20) : random.nextInt(1, 20);
        Set<Long> set = new HashSet<>();
        while (set.size() < numSnapshots) {
            set.add(base + random.nextLong(0, 1_000_000));
        }
        List<Long> millis = set.stream().sorted().collect(Collectors.toList());

        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), isRaceCondition);
        int firstSnapshotId = random.nextInt(1, 100);
        for (int i = 0; i < numSnapshots; i++) {
            Snapshot snapshot = createSnapshotWithMillis(firstSnapshotId + i, millis.get(i));
            localFileIO.tryToWriteAtomic(
                    snapshotManager.snapshotPath(firstSnapshotId + i), snapshot.toJson());
        }

        for (int tries = 0; tries < 10; tries++) {
            long time;
            if (random.nextBoolean()) {
                // pick a random time
                time = base + random.nextLong(0, 1_000_000);
            } else {
                // pick a random time equal to one of the snapshots
                time = millis.get(random.nextInt(numSnapshots));
            }
            Long actual =
                    TimeTravelUtil.earlierThanTimeMills(snapshotManager, null, time, false, false);

            if (millis.get(numSnapshots - 1) < time) {
                assertThat(actual).isEqualTo(firstSnapshotId + numSnapshots - 1);
            } else {
                for (int i = 0; i < numSnapshots; i++) {
                    if (millis.get(i) >= time) {
                        if (isRaceCondition && i == 0) {
                            // The first snapshot expired during invocation
                            assertThat(actual).isLessThanOrEqualTo(firstSnapshotId);
                        } else {
                            assertThat(actual).isLessThanOrEqualTo(firstSnapshotId + i - 1);
                        }
                        break;
                    }
                }
            }
        }
    }

    @Test
    public void testEarlierThanTimeMillisThrowsWhenEarliestRetryExhausted() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), true);
        Snapshot snapshot = createSnapshotWithMillis(0, 1684726826L);
        localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(0), snapshot.toJson());

        assertThatThrownBy(
                        () ->
                                TimeTravelUtil.earlierThanTimeMills(
                                        snapshotManager, null, 1684726827L, false, false))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Cannot find earliest snapshot");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testEarlierOrEqualTimeMills(boolean isRaceCondition) throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), isRaceCondition);
        // create 10 snapshots
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis + i * 1000);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        if (isRaceCondition) {
            // The earliest snapshot has expired, so always return the second snapshot, smaller than
            // the second snapshot return null
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis - 1L)).isEqualTo(null);
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis + 999)).isEqualTo(null);
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis + 1000).timeMillis())
                    .isEqualTo(millis + 1000L);
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis + 1001).timeMillis())
                    .isEqualTo(millis + 1000L);
        } else {
            // there is no snapshot smaller than "millis - 1L" return null
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis - 1L)).isEqualTo(null);

            // smaller than the second snapshot return the first snapshot
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis + 999).timeMillis())
                    .isEqualTo(millis);

            // equal to the second snapshot return the second snapshot
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis + 1000).timeMillis())
                    .isEqualTo(millis + 1000);
            // larger than the second snapshot return the second snapshot
            assertThat(snapshotManager.earlierOrEqualTimeMills(millis + 1001).timeMillis())
                    .isEqualTo(millis + 1000);
        }
    }

    @Test
    public void testLaterOrEqualTimeMills() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 10 snapshots
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis + i * 1000);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }
        // smaller than the second snapshot return the second snapshot
        assertThat(snapshotManager.laterOrEqualTimeMills(millis + 999).timeMillis())
                .isEqualTo(millis + 1000);
        // equal to the second snapshot return the second snapshot
        assertThat(snapshotManager.laterOrEqualTimeMills(millis + 1000).timeMillis())
                .isEqualTo(millis + 1000);
        // larger than the second snapshot return the third snapshot
        assertThat(snapshotManager.laterOrEqualTimeMills(millis + 1001).timeMillis())
                .isEqualTo(millis + 2000);

        // larger than the latest snapshot return null
        assertThat(snapshotManager.laterOrEqualTimeMills(millis + 10001)).isNull();
    }

    @Test
    public void testEarlierOrEqualTimeMillsWithDuplicateCommitTimes() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        for (long i = 0; i < 3; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.earlierOrEqualTimeMills(millis).id()).isEqualTo(2);
    }

    @Test
    public void testLaterOrEqualTimeMillsWithDuplicateCommitTimes() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        for (long i = 0; i < 3; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.laterOrEqualTimeMills(millis).id()).isEqualTo(0);
    }

    @Test
    public void testTimeMillsWithInteriorDuplicateCommitTimes() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        long[] commitTimes = {millis - 1, millis, millis, millis, millis + 1};
        for (int i = 0; i < commitTimes.length; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, commitTimes[i]);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.earlierOrEqualTimeMills(millis).id()).isEqualTo(3);
        assertThat(snapshotManager.laterOrEqualTimeMills(millis).id()).isEqualTo(1);
    }

    @Test
    public void testEarlierOrEqualTimeMillsWithConcurrentRollback() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new LatestSnapshotRollbackRaceManager(localFileIO, new Path(tempDir.toString()));
        for (long i = 0; i < 3; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }
        snapshotManager.commitLatestHint(2);

        assertThat(snapshotManager.earlierOrEqualTimeMills(millis).id()).isEqualTo(1);
    }

    @Test
    public void testLaterOrEqualTimeMillsWithConcurrentExpiration() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), true);
        for (long i = 0; i < 3; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }
        snapshotManager.commitEarliestHint(0);

        assertThat(snapshotManager.laterOrEqualTimeMills(millis).id()).isEqualTo(1);
    }

    @Test
    public void testEarlierOrEqualTimeMillsWithRollbackAfterEqualProbe() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new PostMatchRollbackSnapshotManager(
                        localFileIO, new Path(tempDir.toString()), 1, 4);
        long[] commitTimes = {millis - 1, millis, millis, millis, millis + 1};
        for (int i = 0; i < commitTimes.length; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, commitTimes[i]);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }
        snapshotManager.commitLatestHint(4);

        assertThat(snapshotManager.earlierOrEqualTimeMills(millis).id()).isEqualTo(1);
    }

    @Test
    public void testLaterOrEqualTimeMillsWithExpirationAfterEqualProbe() throws IOException {
        long millis = 1684726826L;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new PostMatchExpirationSnapshotManager(
                        localFileIO, new Path(tempDir.toString()), 2);
        long[] commitTimes = {millis - 1, millis, millis, millis, millis + 1};
        for (int i = 0; i < commitTimes.length; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, commitTimes[i]);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }
        snapshotManager.commitEarliestHint(0);

        assertThat(snapshotManager.laterOrEqualTimeMills(millis).id()).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLaterOrEqualWatermark(boolean isRaceCondition) throws IOException {
        long millis = Long.MIN_VALUE;
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                new TestSnapshotManager(localFileIO, new Path(tempDir.toString()), isRaceCondition);
        // create 10 snapshots
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis, Long.MIN_VALUE);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }
        // smaller than the second snapshot
        assertThat(snapshotManager.laterOrEqualWatermark(millis + 999)).isNull();
    }

    public static Snapshot createSnapshotWithMillis(long id, long millis) {
        return new Snapshot(
                id,
                0L,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                0L,
                Snapshot.CommitKind.APPEND,
                millis,
                0L,
                0L,
                null,
                null,
                null,
                null,
                null,
                null,
                null);
    }

    private Snapshot createSnapshotWithMillis(long id, long millis, @Nullable Long watermark) {
        return new Snapshot(
                id,
                0L,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                0L,
                Snapshot.CommitKind.APPEND,
                millis,
                0L,
                0L,
                null,
                watermark,
                null,
                null,
                null,
                null,
                null);
    }

    private static Map<Long, Long> watermarkMap(long... idsAndWatermarks) {
        Map<Long, Long> watermarks = new HashMap<>();
        for (int i = 0; i < idsAndWatermarks.length; i += 2) {
            watermarks.put(idsAndWatermarks[i], idsAndWatermarks[i + 1]);
        }
        return watermarks;
    }

    private Changelog createChangelogWithMillis(long id, long millis) {
        return new Changelog(
                new Snapshot(
                        id,
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        0L,
                        Snapshot.CommitKind.APPEND,
                        millis,
                        0L,
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null));
    }

    @Test
    public void testLatestSnapshotOfUser() throws IOException, InterruptedException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 100 snapshots using user "lastCommitUser"
        for (long i = 1; i <= 100; i++) {
            Snapshot snapshot =
                    new Snapshot(
                            i,
                            0L,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            "lastCommitUser",
                            null,
                            0L,
                            Snapshot.CommitKind.APPEND,
                            i * 1000,
                            0L,
                            0L,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // read the latest snapshot of user "currentCommitUser"
        AtomicReference<Exception> exception = new AtomicReference<>();
        Thread thread =
                new Thread(
                        () -> {
                            try {
                                snapshotManager.latestSnapshotOfUser("currentCommitUser");
                            } catch (Exception e) {
                                exception.set(e);
                            }
                        });
        thread.start();
        Thread.sleep(100);

        // expire snapshot
        localFileIO.deleteQuietly(snapshotManager.snapshotPath(1));
        thread.join();

        assertThat(exception.get()).isNull();
    }

    @Test
    public void testTraversalSnapshotsFromLatestSafely() throws IOException, InterruptedException {
        FileIO localFileIO = LocalFileIO.create();
        Path path = new Path(tempDir.toString());
        SnapshotManager snapshotManager = newSnapshotManager(localFileIO, path);
        // create 10 snapshots
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot =
                    new Snapshot(
                            i,
                            0L,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            0L,
                            Snapshot.CommitKind.APPEND,
                            i * 1000,
                            0L,
                            0L,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // read all
        List<Long> read = new ArrayList<>();
        snapshotManager.traversalSnapshotsFromLatestSafely(
                snapshot -> {
                    read.add(snapshot.id());
                    return false;
                });
        assertThat(read).containsExactly(9L, 8L, 7L, 6L, 5L, 4L, 3L, 2L, 1L, 0L);

        // test quit if return true
        snapshotManager.traversalSnapshotsFromLatestSafely(
                snapshot -> {
                    if (snapshot.id() == 5) {
                        return true;
                    } else if (snapshot.id() < 5) {
                        fail("snapshot id %s is less than 5", snapshot.id());
                    }
                    return false;
                });

        // test safely
        Filter<Snapshot> func =
                snapshot -> {
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException ignored) {
                    }
                    return false;
                };
        AtomicReference<Exception> exception = new AtomicReference<>();
        Thread thread =
                new Thread(
                        () -> {
                            try {
                                snapshotManager.traversalSnapshotsFromLatestSafely(func);
                            } catch (Exception e) {
                                exception.set(e);
                            }
                        });

        thread.start();
        Thread.sleep(100);
        localFileIO.deleteQuietly(snapshotManager.snapshotPath(0));
        thread.join();

        assertThat(exception.get()).isNull();

        // test throw exception
        thread =
                new Thread(
                        () -> {
                            try {
                                snapshotManager.traversalSnapshotsFromLatestSafely(func);
                            } catch (Exception e) {
                                exception.set(e);
                            }
                        });

        thread.start();
        Thread.sleep(100);
        localFileIO.deleteQuietly(snapshotManager.snapshotPath(3));
        thread.join();

        assertThat(exception.get())
                .hasMessageFindingMatch("Snapshot file .* does not exist")
                .hasMessageContaining("dedicated compaction job");
    }

    @Test
    public void testLongLivedChangelog() throws Exception {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        ChangelogManager changelogManager =
                newChangelogManager(localFileIO, new Path(tempDir.toString()));
        long millis = 1L;
        for (long i = 1; i <= 5; i++) {
            Changelog changelog = createChangelogWithMillis(i, millis + i * 1000);
            localFileIO.tryToWriteAtomic(
                    changelogManager.longLivedChangelogPath(i), changelog.toJson());
        }

        for (long i = 6; i <= 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, millis + i * 1000);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        Assertions.assertThat(changelogManager.earliestLongLivedChangelogId()).isEqualTo(1);
        Assertions.assertThat(changelogManager.latestLongLivedChangelogId()).isEqualTo(5);
        Assertions.assertThat(snapshotManager.earliestSnapshotId()).isEqualTo(6);
        Assertions.assertThat(snapshotManager.latestSnapshotId()).isEqualTo(10);
        Assertions.assertThat(changelogManager.changelog(1)).isNotNull();
    }

    @Test
    public void testCommitChangelogWhenSameChangelogCommitTwice() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        ChangelogManager snapshotManager =
                newChangelogManager(localFileIO, new Path(tempDir.toString()));
        long id = 1L;
        Changelog changelog = createChangelogWithMillis(id, 1L);
        snapshotManager.commitChangelog(changelog, id);
        assertDoesNotThrow(() -> snapshotManager.commitChangelog(changelog, id));
    }

    @Test
    @Timeout(60) // the search must terminate; defective code loops forever here
    public void testLaterOrEqualWatermarkWithInterleavedNullWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 10 snapshots, only snapshots 0, 4 and 9 carry a watermark
        Map<Long, Long> watermarks = watermarkMap(0, 100, 4, 200, 9, 300);
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // the null-watermark fallback must terminate and return snapshot 4
        assertThat(snapshotManager.laterOrEqualWatermark(150).id()).isEqualTo(4);
        assertThat(snapshotManager.laterOrEqualWatermark(250).id()).isEqualTo(9);
        // larger than the largest watermark returns null
        assertThat(snapshotManager.laterOrEqualWatermark(301)).isNull();
        // smaller than the smallest watermark returns the first snapshot with a watermark
        assertThat(snapshotManager.laterOrEqualWatermark(50).id()).isEqualTo(0);
    }

    @Test
    public void testLaterOrEqualWatermarkExactMatchWithNullWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 5 snapshots, snapshots 2 and 3 do not carry a watermark
        Map<Long, Long> watermarks = watermarkMap(0, 100, 1, 150, 4, 300);
        for (long i = 0; i < 5; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // the exact match is snapshot 1, not one of the null-watermark snapshots
        assertThat(snapshotManager.laterOrEqualWatermark(150).id()).isEqualTo(1);
    }

    @Test
    public void testLaterOrEqualWatermarkWithAllNullWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 5 snapshots without watermark
        for (long i = 0; i < 5; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.laterOrEqualWatermark(100)).isNull();
    }

    @Test
    public void testLaterOrEqualWatermarkWithNullWatermarkTail() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 4 snapshots, snapshots 2 and 3 do not carry a watermark
        Map<Long, Long> watermarks = watermarkMap(0, 100, 1, 200);
        for (long i = 0; i < 4; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.laterOrEqualWatermark(150).id()).isEqualTo(1);
        // the null-watermark tail does not extend the watermark range
        assertThat(snapshotManager.laterOrEqualWatermark(250)).isNull();
    }

    @Test
    public void testLaterOrEqualWatermarkWithRepeatedWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // a plateau of identical watermarks: snapshots 1, 2, 3 all carry 1000. Repeated
        // watermarks are normal because the commit watermark takes the maximum.
        Map<Long, Long> watermarks = watermarkMap(0, 500, 1, 1000, 2, 1000, 3, 1000, 4, 2000);
        for (long i = 0; i < 5; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // lower bound: the first snapshot of the plateau, not the binary-search midpoint
        assertThat(snapshotManager.laterOrEqualWatermark(1000).id()).isEqualTo(1);
        // a value inside the gap still resolves to the start of the next plateau
        assertThat(snapshotManager.laterOrEqualWatermark(501).id()).isEqualTo(1);
        // non-repeated watermarks are unaffected
        assertThat(snapshotManager.laterOrEqualWatermark(2000).id()).isEqualTo(4);
        assertThat(snapshotManager.laterOrEqualWatermark(500).id()).isEqualTo(0);
    }

    @Test
    public void testLaterOrEqualWatermarkWithPlateauAtTheEarliestSnapshot() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // the plateau starts at the earliest snapshot, so the left walk must stop there
        Map<Long, Long> watermarks = watermarkMap(0, 1000, 1, 1000, 2, 1000, 3, 2000);
        for (long i = 0; i < 4; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.laterOrEqualWatermark(1000).id()).isEqualTo(0);
    }

    @Test
    public void testLaterOrEqualWatermarkWithRepeatedWatermarksAndNullWatermarks()
            throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // snapshots 2 and 4 carry no watermark and sit inside a plateau of 1000s
        Map<Long, Long> watermarks = watermarkMap(0, 500, 1, 1000, 3, 1000, 5, 1000, 6, 2000);
        for (long i = 0; i < 7; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // null-watermark snapshots must not shadow the real start of the plateau
        assertThat(snapshotManager.laterOrEqualWatermark(1000).id()).isEqualTo(1);
    }

    @Test
    public void testEarlierOrEqualWatermarkBelowMinimum() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 3 snapshots with dense watermarks
        for (long i = 0; i < 3; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, 100 + i * 100);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // smaller than the smallest watermark returns null
        assertThat(snapshotManager.earlierOrEqualWatermark(50)).isNull();
    }

    @Test
    public void testEarlierOrEqualWatermarkWithRepeatedWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // a plateau of identical watermarks: snapshots 1, 2, 3 all carry 1000. Repeated
        // watermarks are normal because the commit watermark takes the maximum.
        Map<Long, Long> watermarks = watermarkMap(0, 500, 1, 1000, 2, 1000, 3, 1000, 4, 2000);
        for (long i = 0; i < 5; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // upper bound: the last snapshot of the plateau, not the binary-search midpoint
        assertThat(snapshotManager.earlierOrEqualWatermark(1000).id()).isEqualTo(3);
        // a value inside the gap still resolves to the end of the previous plateau
        assertThat(snapshotManager.earlierOrEqualWatermark(1999).id()).isEqualTo(3);
        // non-repeated watermarks are unaffected
        assertThat(snapshotManager.earlierOrEqualWatermark(2000).id()).isEqualTo(4);
        assertThat(snapshotManager.earlierOrEqualWatermark(500).id()).isEqualTo(0);
    }

    @Test
    public void testEarlierOrEqualWatermarkWithPlateauAtTheLatestSnapshot() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // the plateau ends at the latest snapshot, so the right walk must stop there
        Map<Long, Long> watermarks = watermarkMap(0, 500, 1, 1000, 2, 1000, 3, 1000);
        for (long i = 0; i < 4; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.earlierOrEqualWatermark(1000).id()).isEqualTo(3);
    }

    @Test
    public void testEarlierOrEqualWatermarkWithRepeatedWatermarksAndNullWatermarks()
            throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // snapshots 2 and 4 carry no watermark and sit inside a plateau of 1000s
        Map<Long, Long> watermarks = watermarkMap(0, 500, 1, 1000, 3, 1000, 5, 1000, 6, 2000);
        for (long i = 0; i < 7; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // null-watermark snapshots must not shadow the real end of the plateau
        assertThat(snapshotManager.earlierOrEqualWatermark(1000).id()).isEqualTo(5);
    }

    @Test
    @Timeout(60) // the search must terminate; defective code loops forever here
    public void testEarlierOrEqualWatermarkWithInterleavedNullWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 10 snapshots, only snapshots 0, 4 and 9 carry a watermark
        Map<Long, Long> watermarks = watermarkMap(0, 100, 4, 200, 9, 300);
        for (long i = 0; i < 10; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.earlierOrEqualWatermark(150).id()).isEqualTo(0);
        assertThat(snapshotManager.earlierOrEqualWatermark(250).id()).isEqualTo(4);
        assertThat(snapshotManager.earlierOrEqualWatermark(350).id()).isEqualTo(9);
    }

    @Test
    public void testEarlierOrEqualWatermarkExactMatchWithNullWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 5 snapshots, snapshots 2 and 3 do not carry a watermark
        Map<Long, Long> watermarks = watermarkMap(0, 100, 1, 150, 4, 300);
        for (long i = 0; i < 5; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // the exact match is snapshot 1, not one of the null-watermark snapshots
        assertThat(snapshotManager.earlierOrEqualWatermark(150).id()).isEqualTo(1);
        // null-watermark snapshots fall back to the nearest earlier watermark
        assertThat(snapshotManager.earlierOrEqualWatermark(200).id()).isEqualTo(1);
    }

    @Test
    public void testEarlierOrEqualWatermarkWithAllNullWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // create 5 snapshots without watermark
        for (long i = 0; i < 5; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000);
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        assertThat(snapshotManager.earlierOrEqualWatermark(100)).isNull();
    }

    @Test
    public void testWatermarkSearchWithMinValueSentinelAndNullWatermarks() throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // a mixed-engine history: snapshot 0 carries the Long.MIN_VALUE sentinel written by
        // engines without watermark semantics, snapshot 1 carries no watermark at all
        Map<Long, Long> watermarks = watermarkMap(0, Long.MIN_VALUE);
        for (long i = 0; i < 2; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // the Long.MIN_VALUE sentinel means "no watermark" and must never match a query;
        // in particular it must not be returned for a rollback to watermark 0
        assertThat(snapshotManager.earlierOrEqualWatermark(0)).isNull();
        assertThat(snapshotManager.laterOrEqualWatermark(0)).isNull();
    }

    @Test
    public void testWatermarkSearchWithMinValueSentinelMixedWithRealWatermarks()
            throws IOException {
        FileIO localFileIO = LocalFileIO.create();
        SnapshotManager snapshotManager =
                newSnapshotManager(localFileIO, new Path(tempDir.toString()));
        // snapshots 0 and 3 carry the Long.MIN_VALUE sentinel, snapshots 1 and 2 carry real
        // watermarks
        Map<Long, Long> watermarks =
                watermarkMap(0, Long.MIN_VALUE, 1, 100, 2, 200, 3, Long.MIN_VALUE);
        for (long i = 0; i < 4; i++) {
            Snapshot snapshot = createSnapshotWithMillis(i, 1000 + i * 1000, watermarks.get(i));
            localFileIO.tryToWriteAtomic(snapshotManager.snapshotPath(i), snapshot.toJson());
        }

        // the sentinel on the latest snapshot must not short-circuit the search
        assertThat(snapshotManager.earlierOrEqualWatermark(100).id()).isEqualTo(1);
        assertThat(snapshotManager.earlierOrEqualWatermark(250).id()).isEqualTo(2);
        assertThat(snapshotManager.laterOrEqualWatermark(150).id()).isEqualTo(2);
        // the leading sentinel must not shadow the real watermarks after it
        assertThat(snapshotManager.laterOrEqualWatermark(50).id()).isEqualTo(1);
        assertThat(snapshotManager.earlierOrEqualWatermark(50)).isNull();
    }

    /**
     * Test {@link SnapshotManager} to mock situations when there is a race condition, that the
     * earliest snapshot is deleted by another thread in the middle of the current thread's
     * invocation.
     */
    private static class TestSnapshotManager extends SnapshotManager {
        private final boolean isRaceCondition;

        private boolean deleteEarliestSnapshot = false;

        public TestSnapshotManager(FileIO fileIO, Path tablePath, boolean isRaceCondition) {
            super(fileIO, tablePath, DEFAULT_MAIN_BRANCH, null, null);
            this.isRaceCondition = isRaceCondition;
        }

        @Override
        public @Nullable Long earliestSnapshotId() {
            Long snapshotId = super.earliestSnapshotId();
            if (isRaceCondition && snapshotId != null && !deleteEarliestSnapshot) {
                Path snapshotPath = snapshotPath(snapshotId);
                try {
                    fileIO().delete(snapshotPath, true);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                deleteEarliestSnapshot = true;
            }
            return snapshotId;
        }
    }

    /** Simulates a commit and expiration between finding and reading the latest snapshot. */
    private static class LatestSnapshotRaceManager extends SnapshotManager {
        private final long millis;
        private boolean expireLatestSnapshot = true;

        private LatestSnapshotRaceManager(FileIO fileIO, Path tablePath, long millis) {
            super(fileIO, tablePath, DEFAULT_MAIN_BRANCH, null, null);
            this.millis = millis;
        }

        @Override
        public @Nullable Long latestSnapshotIdFromFileSystem() {
            Long snapshotId = super.latestSnapshotIdFromFileSystem();
            if (snapshotId != null && expireLatestSnapshot) {
                Snapshot nextSnapshot = createSnapshotWithMillis(snapshotId + 1, millis + 1000);
                try {
                    fileIO().tryToWriteAtomic(
                                    snapshotPath(nextSnapshot.id()), nextSnapshot.toJson());
                    fileIO().delete(snapshotPath(snapshotId), true);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                expireLatestSnapshot = false;
            }
            return snapshotId;
        }
    }

    /** Simulates a rollback after finding the latest snapshot ID. */
    private static class LatestSnapshotRollbackRaceManager extends SnapshotManager {
        private boolean rollbackLatestSnapshot = true;

        private LatestSnapshotRollbackRaceManager(FileIO fileIO, Path tablePath) {
            super(fileIO, tablePath, DEFAULT_MAIN_BRANCH, null, null);
        }

        @Override
        public @Nullable Long latestSnapshotIdFromFileSystem() {
            Long snapshotId = super.latestSnapshotIdFromFileSystem();
            if (snapshotId != null && rollbackLatestSnapshot) {
                try {
                    commitLatestHint(snapshotId - 1);
                    fileIO().delete(snapshotPath(snapshotId), true);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                rollbackLatestSnapshot = false;
            }
            return snapshotId;
        }
    }

    private static class PostMatchRollbackSnapshotManager extends SnapshotManager {
        private final long retainedSnapshotId;
        private final long latestSnapshotId;
        private boolean rollback = true;

        private PostMatchRollbackSnapshotManager(
                FileIO fileIO, Path tablePath, long retainedSnapshotId, long latestSnapshotId) {
            super(fileIO, tablePath, DEFAULT_MAIN_BRANCH, null, null);
            this.retainedSnapshotId = retainedSnapshotId;
            this.latestSnapshotId = latestSnapshotId;
        }

        @Override
        public Snapshot tryGetSnapshot(long snapshotId) throws FileNotFoundException {
            Snapshot snapshot = super.tryGetSnapshot(snapshotId);
            if (rollback && snapshotId == retainedSnapshotId) {
                try {
                    commitLatestHint(retainedSnapshotId);
                    for (long id = retainedSnapshotId + 1; id <= latestSnapshotId; id++) {
                        fileIO().delete(snapshotPath(id), true);
                    }
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                rollback = false;
            }
            return snapshot;
        }
    }

    private static class PostMatchExpirationSnapshotManager extends SnapshotManager {
        private final long retainedSnapshotId;
        private boolean expire = true;

        private PostMatchExpirationSnapshotManager(
                FileIO fileIO, Path tablePath, long retainedSnapshotId) {
            super(fileIO, tablePath, DEFAULT_MAIN_BRANCH, null, null);
            this.retainedSnapshotId = retainedSnapshotId;
        }

        @Override
        public Snapshot tryGetSnapshot(long snapshotId) throws FileNotFoundException {
            Snapshot snapshot = super.tryGetSnapshot(snapshotId);
            if (expire && snapshotId == retainedSnapshotId) {
                try {
                    commitEarliestHint(retainedSnapshotId);
                    for (long id = 0; id < retainedSnapshotId; id++) {
                        fileIO().delete(snapshotPath(id), true);
                    }
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                expire = false;
            }
            return snapshot;
        }
    }
}
