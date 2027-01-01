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

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.operation.AppendOnlyFileStoreScan;
import org.apache.paimon.operation.FileStoreCommit;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.ThrowingConsumer;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Real data-evolution compaction commits with concurrent column updates. */
public class DiscardingCompactChangesTest extends TableTestBase {

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("pt", DataTypes.STRING())
                .column("id", DataTypes.INT())
                .column("quality", DataTypes.INT())
                .partitionKeys("pt")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .build();
    }

    @Test
    void testDiscardOnlyConflictingTask() throws Exception {
        FileStoreTable table = prepare();
        CommitMessageImpl taskA = compact(table, "a");
        CommitMessageImpl taskB = compact(table, "b");
        updateQuality(table, "a", 0, 99);

        List<CommitMessage> messages = Arrays.asList(taskA, taskB);
        assertThatThrownBy(() -> commit(table, messages, false)).hasMessageContaining("data files");
        commit(table, messages, true);

        List<String> liveFiles = liveFiles(table);
        assertThat(liveFiles)
                .containsAll(fileNames(taskA.compactIncrement().compactBefore()))
                .containsAll(fileNames(taskB.compactIncrement().compactAfter()))
                .doesNotContainAnyElementsOf(fileNames(taskA.compactIncrement().compactAfter()))
                .doesNotContainAnyElementsOf(fileNames(taskB.compactIncrement().compactBefore()));
        assertRows(table, 99, 0, 0, 0);
    }

    @Test
    void testAllTasksConflictCreatesIdempotentEmptyCompact() throws Exception {
        FileStoreTable table = prepare();
        CommitMessageImpl taskA = compact(table, "a");
        updateQuality(table, "a", 0, 99);
        long before = table.snapshotManager().latestSnapshotId();

        FileStoreTable enabled =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_COMPACTION_DISCARD_CONFLICTING_TASKS
                                        .key(),
                                "true"));
        ManifestCommittable committable = new ManifestCommittable(42);
        committable.addFileCommittable(taskA);
        try (FileStoreCommit commit = enabled.store().newCommit("compact-task-filter", enabled)) {
            commit.commit(committable, false);
            assertThat(commit.filterCommitted(Collections.singletonList(committable))).isEmpty();
        }
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before + 1);
        assertThat(table.snapshotManager().latestSnapshot().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(liveFiles(table))
                .containsAll(fileNames(taskA.compactIncrement().compactBefore()))
                .doesNotContainAnyElementsOf(fileNames(taskA.compactIncrement().compactAfter()));
        assertRows(table, 99, 0, 0, 0);
    }

    @Test
    void testSharedInputTasksFailClosed() throws Exception {
        FileStoreTable table = prepare();
        CommitMessageImpl first = compact(table, "a");
        CommitMessageImpl second = compact(table, "a");
        CommitMessageImpl independent = compact(table, "b");
        updateQuality(table, "a", 0, 99);

        long before = table.snapshotManager().latestSnapshotId();
        assertThatThrownBy(() -> commit(table, Arrays.asList(first, second, independent), true))
                .hasStackTraceContaining("not previously added");
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before);
        assertRows(table, 99, 0, 0, 0);
    }

    @Test
    void testRetryChecksNewSnapshotAndDiscardsNewConflict() throws Exception {
        FileStoreTable table = prepare();
        CommitMessageImpl taskA = compact(table, "a");
        CommitMessageImpl taskB = compact(table, "b");
        updateQuality(table, "a", 0, 99);
        AtomicInteger attempts = new AtomicInteger();
        FileStoreTable committingTable =
                withConcurrentCommit(
                        table,
                        Snapshot.CommitKind.COMPACT,
                        attempts,
                        t -> updateQuality(t, "b", 2, 77));
        commit(committingTable, Arrays.asList(taskA, taskB), true);
        assertThat(attempts.get()).isEqualTo(2);
        assertThat(liveFiles(table))
                .containsAll(fileNames(taskA.compactIncrement().compactBefore()))
                .containsAll(fileNames(taskB.compactIncrement().compactBefore()))
                .doesNotContainAnyElementsOf(fileNames(taskA.compactIncrement().compactAfter()))
                .doesNotContainAnyElementsOf(fileNames(taskB.compactIncrement().compactAfter()));
        assertRows(table, 99, 0, 77, 0);
    }

    private FileStoreTable withConcurrentCommit(
            FileStoreTable table,
            Snapshot.CommitKind kind,
            AtomicInteger attempts,
            ThrowingConsumer<FileStoreTable, Exception> concurrent) {
        CatalogEnvironment environment =
                new CatalogEnvironment(null, null, null, null, null, null, false, false) {
                    @Override
                    public SnapshotCommit snapshotCommit(
                            SnapshotManager manager, CoreOptions options, String commitUser) {
                        SnapshotCommit delegate = new RenamingSnapshotCommit(manager, Lock.empty());
                        return new SnapshotCommit(Lock.empty()) {
                            @Override
                            protected boolean commitImpl(
                                    String baseUuid,
                                    Snapshot snapshot,
                                    String branch,
                                    List<PartitionStatistics> statistics)
                                    throws Exception {
                                if (snapshot.commitKind() == kind
                                        && attempts.getAndIncrement() == 0) {
                                    concurrent.accept(table);
                                }
                                return delegate.commit(baseUuid, snapshot, branch, statistics);
                            }

                            @Override
                            protected void closeImpl() throws Exception {
                                delegate.close();
                            }
                        };
                    }
                };
        return FileStoreTableFactory.create(
                table.fileIO(), table.location(), table.schema(), environment);
    }

    @Test
    void testRowIdBaselineConflictStillFails() throws Exception {
        FileStoreTable table = prepare();
        long baseline = table.snapshotManager().latestSnapshotId();
        CommitMessageImpl task = compact(table, "a");
        updateQuality(table, "a", 0, 99);
        long before = table.snapshotManager().latestSnapshotId();

        assertThatThrownBy(
                        () ->
                                commit(
                                        table,
                                        Collections.singletonList(
                                                task.withCheckFromSnapshot(baseline)),
                                        true))
                .hasStackTraceContaining("conflict");
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before);
        assertRows(table, 99, 0, 0, 0);
    }

    @Test
    void testOrdinaryWriteUnaffected() throws Exception {
        FileStoreTable table = prepare();
        FileStoreTable enabled =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_COMPACTION_DISCARD_CONFLICTING_TASKS
                                        .key(),
                                "true"));
        write(enabled, GenericRow.of(BinaryString.fromString("c"), 4, 7));
        assertThat(read(table)).hasSize(5);
    }

    @Test
    void testCompactOutputRebasedAfterRowIdReassignment() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(BinaryString.fromString("a"), 0, 0));
        write(table, GenericRow.of(BinaryString.fromString("a"), 1, 0));
        write(table, GenericRow.of(BinaryString.fromString("b"), 2, 0));
        write(table, GenericRow.of(BinaryString.fromString("b"), 3, 0));
        write(table, GenericRow.of(BinaryString.fromString("a"), 4, 0));
        CommitMessageImpl taskB = compact(table, "b");
        long planned = table.snapshotManager().latestSnapshotId();
        assertThat(new DataEvolutionRowIdReassigner(table).reassign().reassigned).isTrue();

        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(), Long.toString(planned));
        options.put(CoreOptions.DATA_EVOLUTION_COMPACTION_DISCARD_CONFLICTING_TASKS.key(), "true");
        try (BatchTableCommit commit = table.copy(options).newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(taskB));
        }
        assertThat(liveFiles(table))
                .containsAll(fileNames(taskB.compactIncrement().compactAfter()))
                .doesNotContainAnyElementsOf(fileNames(taskB.compactIncrement().compactBefore()));
        assertThat(read(table)).hasSize(5);
    }

    private FileStoreTable replayTable() throws Exception {
        createTableDefault();
        Map<String, String> options = new HashMap<>();
        options.put("commit.discard-duplicate-files", "true");
        options.put("write-only", "true");
        options.put("snapshot.num-retained.min", "1");
        options.put("snapshot.num-retained.max", "1");
        return getTableDefault().copy(options);
    }

    private List<CommitMessage> prepareAppend(FileStoreTable table, GenericRow row)
            throws Exception {
        try (BatchTableWrite writer = table.newBatchWriteBuilder().newWrite()) {
            writer.write(row);
            return writer.prepareCommit();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testExpiredCachedSnapshotDuringAppend(boolean mixed) throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        BinaryString b = BinaryString.fromString("b");
        List<CommitMessage> pending = new ArrayList<>(prepareAppend(table, GenericRow.of(a, 1, 1)));
        write(table, GenericRow.of(b, 2, 2));
        write(table, GenericRow.of(b, 3, 3));
        commit(table, Collections.singletonList(compact(table, "b")), false);
        long compactId = table.snapshotManager().latestSnapshotId();
        FileStoreTable other =
                FileStoreTableFactory.create(
                        table.fileIO(),
                        table.location(),
                        table.schema(),
                        new CatalogEnvironment(null, null, null, null, null, null, false, false));
        other.store().setSnapshotCache(Caffeine.newBuilder().build());
        try (BatchTableCommit c = table.newBatchWriteBuilder().newCommit()) {
            c.compactManifests();
        }
        write(table, GenericRow.of(b, 4, 4));
        if (mixed) {
            List<CommitMessage> live = prepareAppend(table, GenericRow.of(a, 5, 5));
            commit(table, live, false);
            pending.addAll(live);
        }
        long latest = table.snapshotManager().latestSnapshotId();
        for (long id = compactId; id <= latest; id++) {
            other.store().snapshotManager().snapshot(id);
        }
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();
        assertThat(table.snapshotManager().snapshotExists(compactId)).isFalse();
        assertThat(other.store().snapshotManager().snapshot(compactId).commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        try (BatchTableCommit c = other.newCommit("delayed")) {
            c.commit(pending);
        }
        if (mixed) {
            assertRows(table, 1, 5, 2, 3, 4);
        } else {
            assertRows(table, 1, 2, 3, 4);
        }
    }

    @Test
    void testMissingRetainedDeltaManifestList() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> pending = prepareAppend(table, GenericRow.of(a, 1, 1));
        write(table, GenericRow.of(a, 2, 2));
        write(table, GenericRow.of(a, 3, 3));
        commit(table, Collections.singletonList(compact(table, "a")), false);
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        try (BatchTableCommit c = table.newBatchWriteBuilder().newCommit()) {
            c.compactManifests();
        }
        assertThat(
                        table.fileIO()
                                .delete(
                                        table.store()
                                                .pathFactory()
                                                .toManifestListPath(snapshot.deltaManifestList()),
                                        false))
                .isTrue();
        assertThat(table.snapshotManager().snapshotExists(snapshot.id())).isTrue();
        assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        FileStoreTable fresh =
                FileStoreTableFactory.create(
                        table.fileIO(),
                        table.location(),
                        table.schema(),
                        new CatalogEnvironment(null, null, null, null, null, null, false, false));
        assertThatThrownBy(() -> commit(fresh, pending, false))
                .hasRootCauseInstanceOf(FileNotFoundException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAppendRetryChecksOnlyNewSnapshots(boolean overwrite) throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        BinaryString b = BinaryString.fromString("b");
        List<CommitMessage> original =
                new ArrayList<>(prepareAppend(table, GenericRow.of(a, 1, 1)));
        original.addAll(prepareAppend(table, GenericRow.of(b, 3, 3)));
        commit(table, original, false);
        write(table, GenericRow.of(a, 2, 2));
        write(table, GenericRow.of(b, 4, 4));
        commit(table, Collections.singletonList(compact(table, "a")), false);

        AtomicInteger attempts = new AtomicInteger();
        FileStoreTable retry =
                withConcurrentCommit(
                        table,
                        Snapshot.CommitKind.APPEND,
                        attempts,
                        t -> {
                            if (overwrite) {
                                try (BatchTableCommit c =
                                        t.newBatchWriteBuilder()
                                                .withOverwrite(Collections.singletonMap("pt", "b"))
                                                .newCommit()) {
                                    c.commit(prepareAppend(t, GenericRow.of(b, 6, 6)));
                                }
                            } else {
                                commit(t, Collections.singletonList(compact(t, "b")), false);
                            }
                        });
        ManifestCommittable append = new ManifestCommittable(1);
        original.forEach(append::addFileCommittable);
        prepareAppend(table, GenericRow.of(BinaryString.fromString("c"), 5, 5))
                .forEach(append::addFileCommittable);
        AppendOnlyFileStore store = spy((AppendOnlyFileStore) retry.store());
        SnapshotManager manager = spy(store.snapshotManager());
        doReturn(manager).when(store).snapshotManager();
        try (FileStoreCommit commit = store.newCommit("retry", retry)) {
            commit.commit(append, false);
        }
        assertThat(attempts.get()).isEqualTo(2);
        verify(manager).tryGetSnapshot(Snapshot.FIRST_SNAPSHOT_ID);
        if (overwrite) {
            assertRows(table, 1, 2, 6, 5);
        } else {
            assertRows(table, 1, 2, 3, 4, 5);
        }
    }

    @Test
    void testReplayAfterOverwrite() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> original = prepareAppend(table, GenericRow.of(a, 1, 1));
        commit(table, original, false);
        try (BatchTableCommit overwrite =
                table.newBatchWriteBuilder().withOverwrite().newCommit()) {
            overwrite.commit(prepareAppend(table, GenericRow.of(a, 2, 2)));
        }
        assertThat(table.snapshotManager().latestSnapshot().commitKind())
                .isEqualTo(Snapshot.CommitKind.OVERWRITE);
        try (BatchTableCommit committer = table.newBatchWriteBuilder().newCommit()) {
            committer.compactManifests();
        }
        commit(table, original, false);
        assertRows(table, 2);
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();
        assertRows(table, 2);
    }

    @Test
    void testPrepareSnapshotsAfterDuplicateFilteringDisabled() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> messages =
                new ArrayList<>(prepareAppend(table, GenericRow.of(a, 1, 1)));
        write(table, GenericRow.of(a, 2, 2));
        messages.addAll(prepareAppend(table, GenericRow.of(a, 3, 3)));
        assertThat(messages.get(0).checkFromSnapshot())
                .isNotEqualTo(messages.get(1).checkFromSnapshot());
        FileStoreTable disabled =
                table.copy(Collections.singletonMap("commit.discard-duplicate-files", "false"));
        commit(disabled, messages, false);
        assertRows(table, 1, 2, 3);
    }

    @Test
    void testMixedAppendSnapshotsAheadOfLatest() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        write(table, GenericRow.of(a, 1, 1));
        long latest = table.snapshotManager().latestSnapshotId();
        CommitMessage current = prepareAppend(table, GenericRow.of(a, 2, 2)).get(0);
        CommitMessageImpl future =
                (CommitMessageImpl) prepareAppend(table, GenericRow.of(a, 3, 3)).get(0);
        List<CommitMessage> mixed =
                Arrays.asList(current, future.withCheckFromSnapshot(latest + 1));
        assertThatThrownBy(() -> commit(table, mixed, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ahead of latest snapshot");
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(latest);
    }

    @Test
    void testInvalidAppendSnapshot() throws Exception {
        FileStoreTable table = replayTable();
        CommitMessageImpl message =
                (CommitMessageImpl)
                        prepareAppend(table, GenericRow.of(BinaryString.fromString("a"), 1, 1))
                                .get(0);
        assertThatThrownBy(
                        () ->
                                commit(
                                        table,
                                        Collections.singletonList(
                                                message.withCheckFromSnapshot(-1)),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid append snapshot");
    }

    @Test
    void testLiveReplayWithExpiredHistory() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> original = prepareAppend(table, GenericRow.of(a, 1, 1));
        commit(table, original, false);
        write(table, GenericRow.of(a, 2, 2));
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();
        commit(table, original, false);
        assertRows(table, 1, 2);

        // A fresh message has complete history even when its companion does not.
        List<CommitMessage> mixed = new ArrayList<>(original);
        try (BatchTableWrite writer = table.newBatchWriteBuilder().newWrite()) {
            writer.write(GenericRow.of(a, 3, 3));
            mixed.addAll(writer.prepareCommit());
        }
        commit(table, mixed, false);
        assertRows(table, 1, 2, 3);
    }

    @Test
    void testSkipUnrelatedCompactManifest() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString b = BinaryString.fromString("b");
        write(table, GenericRow.of(b, 1, 1));
        write(table, GenericRow.of(b, 2, 2));
        ManifestCommittable append = new ManifestCommittable(1);
        try (BatchTableWrite writer = table.newBatchWriteBuilder().newWrite()) {
            writer.write(GenericRow.of(BinaryString.fromString("a"), 3, 3));
            writer.prepareCommit().forEach(append::addFileCommittable);
        }
        commit(table, Collections.singletonList(compact(table, "b")), false);

        AppendOnlyFileStore store = spy((AppendOnlyFileStore) table.store());
        ManifestFile manifest = spy(store.manifestFileFactory().create());
        ManifestFile.Factory factory = mock(ManifestFile.Factory.class);
        when(factory.create()).thenReturn(manifest);
        doReturn(factory).when(store).manifestFileFactory();
        try (FileStoreCommit commit = store.newCommit("append-a", table)) {
            commit.commit(append, false);
        }
        verify(manifest, never()).readExpireFileEntries(any(), any(), any());
        assertRows(table, 3, 1, 2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAbortAfterRejectedReplayPreservesLiveFiles(boolean tagged) throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> original =
                new ArrayList<>(prepareAppend(table, GenericRow.of(a, 1, 1)));
        FileStoreTable writer =
                table.copy(
                        Collections.singletonMap(
                                "commit.discard-duplicate-files", Boolean.toString(tagged)));
        List<CommitMessage> live =
                prepareAppend(writer, GenericRow.of(BinaryString.fromString("b"), 4, 4));
        assertThat(live.get(0).checkFromSnapshot() != null).isEqualTo(tagged);
        original.addAll(live);
        Path path = appendPath(table, original.get(0));
        commit(table, original, false);
        write(table, GenericRow.of(a, 2, 2));
        commit(table, Collections.singletonList(compact(table, "a")), false);
        try (BatchTableCommit committer = table.newBatchWriteBuilder().newCommit()) {
            committer.compactManifests();
        }
        write(table, GenericRow.of(a, 3, 3));
        table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire();
        assertThat(table.fileIO().exists(path)).isFalse();
        long latest = table.snapshotManager().latestSnapshotId();

        try (BatchTableCommit committer = table.newBatchWriteBuilder().newCommit()) {
            assertThatThrownBy(() -> committer.commit(original))
                    .hasRootCauseInstanceOf(FileNotFoundException.class)
                    .hasStackTraceContaining(path.getName());
            assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(latest);
            assertRows(table, 1, 2, 3, 4);
            committer.abort(original);
        }
        assertRows(table, 1, 2, 3, 4);
    }

    @Test
    void testAbortPreservesUntaggedAppendsWithDeduplicationEnabled() throws Exception {
        FileStoreTable table = replayTable();
        FileStoreTable writer =
                table.copy(Collections.singletonMap("commit.discard-duplicate-files", "false"));
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> messages =
                new ArrayList<>(prepareAppend(writer, GenericRow.of(a, 1, 1)));
        commit(table, messages, false);
        messages.addAll(prepareAppend(writer, GenericRow.of(a, 2, 2)));
        messages.addAll(prepareAppend(writer, GenericRow.of(a, 3, 3)));
        assertThat(messages).allMatch(message -> message.checkFromSnapshot() == null);

        // Recovery cannot tell which of the remaining files was already committed.
        Path pending = appendPath(table, messages.get(1));
        assertThat(table.fileIO().delete(appendPath(table, messages.get(2)), false)).isTrue();
        try (StreamTableCommit committer = table.newCommit("recovery")) {
            assertThatThrownBy(
                            () ->
                                    committer.filterAndCommit(
                                            Collections.singletonMap(42L, messages)))
                    .hasMessageContaining("Cannot recover from this checkpoint");
            committer.abort(messages);
        }
        assertRows(table, 1);
        assertThat(table.fileIO().exists(pending)).isTrue();
    }

    @Test
    void testAbortCleansOnlyUntaggedAppendsWithDeduplicationDisabled() throws Exception {
        FileStoreTable table = replayTable();
        FileStoreTable disabled =
                table.copy(Collections.singletonMap("commit.discard-duplicate-files", "false"));
        BinaryString a = BinaryString.fromString("a");
        CommitMessage tagged = prepareAppend(table, GenericRow.of(a, 1, 1)).get(0);
        CommitMessage untagged = prepareAppend(disabled, GenericRow.of(a, 2, 2)).get(0);
        Path retained = appendPath(table, tagged);
        Path deleted = appendPath(table, untagged);
        assertThat(table.fileIO().exists(deleted)).isTrue();
        try (BatchTableCommit committer = disabled.newBatchWriteBuilder().newCommit()) {
            committer.abort(Arrays.asList(tagged, untagged));
        }
        assertThat(table.fileIO().exists(retained)).isTrue();
        assertThat(table.fileIO().exists(deleted)).isFalse();
    }

    private Path appendPath(FileStoreTable table, CommitMessage message) {
        DataFileMeta file = ((CommitMessageImpl) message).newFilesIncrement().newFiles().get(0);
        return table.store()
                .pathFactory()
                .createDataFilePathFactory(message.partition(), message.bucket())
                .toPath(file);
    }

    @Test
    void testDelayedExternalAppendAfterExpiration(@TempDir java.nio.file.Path external)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), external.toUri().toString());
        options.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(), "round-robin");
        FileStoreTable table = replayTable().copy(options);
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> delayed = prepareAppend(table, GenericRow.of(a, 1, 1));
        assertThat(
                        ((CommitMessageImpl) delayed.get(0))
                                .newFilesIncrement()
                                .newFiles()
                                .get(0)
                                .externalPath())
                .isPresent();
        write(table, GenericRow.of(a, 2, 2));
        write(table, GenericRow.of(a, 3, 3));
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();
        commit(table, delayed, false);
        assertRows(table, 1, 2, 3);
    }

    @Test
    void testDelayedAppendWithMissingIndex() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("file-index.bitmap.columns", "quality");
        options.put("file-index.in-manifest-threshold", "0 B");
        FileStoreTable table = replayTable().copy(options);
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> delayed = prepareAppend(table, GenericRow.of(a, 1, 1));
        write(table, GenericRow.of(a, 2, 2));
        write(table, GenericRow.of(a, 3, 3));
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();

        Path data = appendPath(table, delayed.get(0));
        Path index = new Path(data.getParent(), data.getName() + ".index");
        assertThat(table.fileIO().delete(index, false)).isTrue();
        assertThatThrownBy(() -> commit(table, delayed, false))
                .hasRootCauseInstanceOf(FileNotFoundException.class)
                .hasStackTraceContaining(index.getName());
        assertRows(table, 2, 3);
    }

    @Test
    void testLiveReplayWithDelayedFirstCommitAfterExpiration() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        List<CommitMessage> original = prepareAppend(table, GenericRow.of(a, 1, 1));
        List<CommitMessage> delayed = prepareAppend(table, GenericRow.of(a, 2, 2));
        commit(table, original, false);
        write(table, GenericRow.of(a, 3, 3));
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();

        // Both messages predate the gap. Only the first file is already live.
        List<CommitMessage> mixed = new ArrayList<>(original);
        mixed.addAll(delayed);
        commit(table, mixed, false);
        assertRows(table, 1, 2, 3);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void testReplayAfterCompaction(boolean expireAppends, boolean recovery) throws Exception {
        FileStoreTable table = replayTable();
        BinaryString partition = BinaryString.fromString("a");
        List<CommitMessage> original = prepareAppend(table, GenericRow.of(partition, 1, 1));
        List<CommitMessage> delayed = prepareAppend(table, GenericRow.of(partition, 3, 3));
        commit(table, original, false);
        write(table, GenericRow.of(partition, 2, 2));
        commit(table, Collections.singletonList(compact(table, "a")), false);
        if (expireAppends) {
            assertThat(
                            table.newExpireSnapshots()
                                    .config(table.coreOptions().expireConfig())
                                    .expire())
                    .isPositive();
        }
        try (BatchTableCommit committer = table.newBatchWriteBuilder().newCommit()) {
            committer.compactManifests();
        }

        // A history gap must not undo a confirmed deletion.
        CommitMessageSerializer serializer = new CommitMessageSerializer();
        List<CommitMessage> replay = new ArrayList<>();
        replay.add(
                serializer.deserialize(
                        serializer.getVersion(), serializer.serialize(original.get(0))));
        replay.addAll(delayed);
        replay(table, replay, recovery);
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();
        assertRows(table, 1, 2, 3);
    }

    @ParameterizedTest
    @CsvSource({
        "false, true, NONE",
        "true, true, NONE",
        "false, false, NONE",
        "true, false, NONE",
        "false, true, APPENDS",
        "true, true, APPENDS",
        "false, false, APPENDS",
        "true, false, APPENDS",
        "false, false, COMPACT",
        "true, false, COMPACT"
    })
    void testBlobReplay(boolean recovery, boolean compactBlob, String expired) throws Exception {
        boolean expire = !expired.equals("NONE");
        boolean expireCompact = expired.equals("COMPACT");
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("video", DataTypes.BLOB())
                        .option("data-evolution.enabled", "true")
                        .option("row-tracking.enabled", "true")
                        .build(),
                false);
        FileStoreTable table = replayTable();
        List<CommitMessage> original =
                prepareAppend(table, GenericRow.of(1, Blob.fromData(new byte[] {1})));
        commit(table, original, false);
        table.createTag("keep");
        List<CommitMessage> delayed =
                expireCompact
                        ? prepareAppend(table, GenericRow.of(5, Blob.fromData(new byte[] {5})))
                        : null;
        write(table, GenericRow.of(2, Blob.fromData(new byte[] {2})));
        write(table, GenericRow.of(3, Blob.fromData(new byte[] {3})));
        Map<Boolean, List<DataFileMeta>> files =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .sorted(Comparator.comparingLong(DataFileMeta::firstRowId))
                        .collect(Collectors.partitioningBy(f -> f.fileName().endsWith(".blob")));
        commit(
                table,
                Collections.singletonList(
                        new DataEvolutionNormalCompactTask(
                                        BinaryRow.EMPTY_ROW,
                                        files.get(false),
                                        Collections.emptyList(),
                                        false)
                                .doCompact(table, "worker")),
                false);
        if (compactBlob) {
            commit(
                    table,
                    Collections.singletonList(
                            new DataEvolutionBlobCompactTask(BinaryRow.EMPTY_ROW, files.get(true))
                                    .doCompact(table, "worker")),
                    false);
        }

        if (expireCompact) {
            try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
                commit.compactManifests();
            }
            write(table, GenericRow.of(4, Blob.fromData(new byte[] {4})));
        }
        if (expire) {
            assertThat(
                            table.newExpireSnapshots()
                                    .config(table.coreOptions().expireConfig())
                                    .expire())
                    .isPositive();
        }
        if (expireCompact) {
            table.snapshotManager().invalidateCache();
        }
        List<String> beforeReplay = liveFiles(table);
        AppendOnlyFileStore store = spy((AppendOnlyFileStore) table.store());
        AppendOnlyFileStoreScan scan = spy(store.newScan());
        doReturn(scan).when(store).newScan();
        AppendOnlyFileStoreTable replayTable = spy((AppendOnlyFileStoreTable) table);
        doReturn(store).when(replayTable).store();
        long before = table.snapshotManager().latestSnapshotId();
        if (expire && (compactBlob || expireCompact)) {
            // Only the tag still references the original Parquet file.
            assertThatThrownBy(() -> replay(replayTable, original, recovery))
                    .hasMessageContaining("partial append");
            assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before);
        } else {
            replay(replayTable, original, recovery);
        }
        if (!compactBlob) {
            // The original BLOB is still live. Reuse the normal file-name lookup.
            verify(scan).withDataFileNameFilter(any());
            verify(scan).readSimpleEntries();
        }
        assertThat(liveFiles(table)).containsExactlyInAnyOrderElementsOf(beforeReplay);
        assertThat(read(table)).hasSize(expireCompact ? 4 : 3);
        if (expireCompact) {
            // A complete delayed append and its fully live replay are both safe.
            replay(table, delayed, recovery);
            commit(table, delayed, false);
            assertThat(read(table)).hasSize(5);
        }
    }

    private void replay(FileStoreTable table, List<CommitMessage> messages, boolean recovery)
            throws Exception {
        if (recovery) {
            try (StreamTableCommit committer = table.newCommit("recovery-user")) {
                committer.filterAndCommit(Collections.singletonMap(42L, messages));
            }
        } else {
            try (BatchTableCommit committer = table.newBatchWriteBuilder().newCommit()) {
                committer.commit(messages);
            }
        }
    }

    @Test
    void testRecoveryRejectsMissingDelayedAppend() throws Exception {
        FileStoreTable table = replayTable();
        BinaryString partition = BinaryString.fromString("a");
        List<CommitMessage> replay =
                new ArrayList<>(prepareAppend(table, GenericRow.of(partition, 1, 1)));
        commit(table, replay, false);
        write(table, GenericRow.of(partition, 2, 2));
        commit(table, Collections.singletonList(compact(table, "a")), false);
        table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire();
        Path replaced = appendPath(table, replay.get(0));
        assertThat(table.fileIO().exists(replaced)).isFalse();

        replay.addAll(prepareAppend(table, GenericRow.of(partition, 3, 3)));
        Path missing = appendPath(table, replay.get(1));
        assertThat(table.fileIO().delete(missing, false)).isTrue();
        try (StreamTableCommit committer = table.newCommit("recovery-user")) {
            assertThatThrownBy(
                            () -> committer.filterAndCommit(Collections.singletonMap(42L, replay)))
                    .hasMessageContaining("Cannot recover from this checkpoint")
                    .hasMessageContaining(missing.getName())
                    .hasMessageNotContaining(replaced.getName());
        }
        assertRows(table, 1, 2);
    }

    @ParameterizedTest
    @CsvSource({
        "false, true, REPLACED",
        "true, true, REPLACED",
        "true, false, REPLACED",
        "true, true, MIXED",
        "true, false, MIXED",
        "true, false, LIVE"
    })
    void testReplayWithUnrelatedCompaction(
            boolean recovery, boolean ignoreEmptyCommit, String duplicates) throws Exception {
        FileStoreTable table = replayTable();
        BinaryString a = BinaryString.fromString("a");
        BinaryString b = BinaryString.fromString("b");
        boolean liveDuplicate = !duplicates.equals("REPLACED");
        List<CommitMessage> combined =
                new ArrayList<>(prepareAppend(table, GenericRow.of(a, 1, 1)));
        if (liveDuplicate) {
            combined.addAll(
                    prepareAppend(table, GenericRow.of(BinaryString.fromString("c"), 5, 5)));
        }
        commit(table, combined, false);
        write(table, GenericRow.of(a, 2, 2));
        commit(table, Collections.singletonList(compact(table, "a")), false);
        write(table, GenericRow.of(b, 3, 3));
        write(table, GenericRow.of(b, 4, 4));
        try (BatchTableCommit committer = table.newBatchWriteBuilder().newCommit()) {
            committer.compactManifests();
        }

        CommitMessageImpl task = compact(table, "b");
        List<CommitMessage> replay = new ArrayList<>(combined);
        if (duplicates.equals("LIVE")) {
            replay.remove(0);
        }
        replay.add(task);
        if (recovery) {
            long before = table.snapshotManager().latestSnapshotId();
            Map<Long, List<CommitMessage>> checkpoint = Collections.singletonMap(42L, replay);
            if (liveDuplicate) {
                FileStoreTable failing =
                        withConcurrentCommit(
                                        table,
                                        Snapshot.CommitKind.COMPACT,
                                        new AtomicInteger(),
                                        ignored -> {
                                            throw new IOException("Injected compact failure");
                                        })
                                .copy(Collections.singletonMap("commit.max-retries", "0"));
                try (StreamTableCommit committer =
                        failing.newCommit("recovery-user").ignoreEmptyCommit(ignoreEmptyCommit)) {
                    assertThatThrownBy(() -> committer.filterAndCommit(checkpoint))
                            .hasStackTraceContaining("Injected compact failure");
                }
                assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before);
            }
            try (StreamTableCommit committer =
                    table.newCommit("recovery-user").ignoreEmptyCommit(ignoreEmptyCommit)) {
                assertThat(committer.filterAndCommit(checkpoint)).isEqualTo(1);
                Snapshot snapshot = table.snapshotManager().latestSnapshot();
                assertThat(snapshot.id()).isEqualTo(before + 1);
                assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
                assertThat(snapshot.commitIdentifier()).isEqualTo(42L);
                assertThat(committer.filterAndCommit(checkpoint)).isZero();
                assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshot.id());
            }
        } else {
            commit(table, replay, false);
        }
        assertThat(liveFiles(table))
                .containsAll(fileNames(task.compactIncrement().compactAfter()))
                .doesNotContainAnyElementsOf(fileNames(task.compactIncrement().compactBefore()));
        int[] expected = liveDuplicate ? new int[] {1, 2, 3, 4, 5} : new int[] {1, 2, 3, 4};
        assertRows(table, expected);
        assertThat(table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire())
                .isPositive();
        assertRows(table, expected);
    }

    private FileStoreTable prepare() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        for (String partition : Arrays.asList("a", "b")) {
            for (int id = 0; id < 2; id++) {
                write(table, GenericRow.of(BinaryString.fromString(partition), id, 0));
            }
        }
        return table;
    }

    private CommitMessageImpl compact(FileStoreTable table, String partition) throws Exception {
        List<ManifestEntry> inputs =
                table.store().newScan().plan().files().stream()
                        .filter(
                                entry ->
                                        entry.partition().getString(0).toString().equals(partition))
                        .sorted(Comparator.comparingLong(ManifestEntry::firstRowId))
                        .collect(Collectors.toList());
        assertThat(inputs).hasSize(2);
        return (CommitMessageImpl)
                new DataEvolutionNormalCompactTask(
                                inputs.get(0).partition(),
                                inputs.stream()
                                        .map(ManifestEntry::file)
                                        .collect(Collectors.toList()),
                                Collections.emptyList(),
                                false)
                        .doCompact(table, "compact-worker");
    }

    private void updateQuality(FileStoreTable table, String partition, long firstRowId, int quality)
            throws Exception {
        try (BatchTableWrite write =
                        table.newBatchWriteBuilder()
                                .newWrite()
                                .withWriteType(table.rowType().project("pt", "quality"));
                BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            write.write(GenericRow.of(BinaryString.fromString(partition), quality));
            List<CommitMessage> messages = write.prepareCommit();
            for (CommitMessage message : messages) {
                List<DataFileMeta> files =
                        ((CommitMessageImpl) message).newFilesIncrement().newFiles();
                List<DataFileMeta> assigned =
                        files.stream()
                                .map(file -> file.assignFirstRowId(firstRowId))
                                .collect(Collectors.toList());
                files.clear();
                files.addAll(assigned);
            }
            commit.commit(messages);
        }
    }

    private void commit(FileStoreTable table, List<CommitMessage> messages, boolean discard)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(
                CoreOptions.DATA_EVOLUTION_COMPACTION_DISCARD_CONFLICTING_TASKS.key(),
                Boolean.toString(discard));
        try (BatchTableCommit commit = table.copy(options).newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
    }

    private List<String> liveFiles(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(ManifestEntry::fileName)
                .collect(Collectors.toList());
    }

    private List<String> fileNames(List<DataFileMeta> files) {
        return files.stream().map(DataFileMeta::fileName).collect(Collectors.toList());
    }

    private void assertRows(FileStoreTable table, int... expectedQuality) throws Exception {
        List<InternalRow> rows = new ArrayList<>(read(table));
        rows.sort(
                Comparator.comparing((InternalRow row) -> row.getString(0).toString())
                        .thenComparingInt(row -> row.getInt(1)));
        assertThat(rows).hasSize(expectedQuality.length);
        for (int i = 0; i < rows.size(); i++) {
            assertThat(rows.get(i).getInt(2)).isEqualTo(expectedQuality[i]);
        }
    }
}
