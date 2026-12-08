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

package org.apache.paimon.metastore;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactionCommitPreparation;
import org.apache.paimon.append.dataevolution.DataEvolutionDeletionVectorMaterializeCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionNormalCompactTask;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitCallback;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.SnapshotManager;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.splitByContiguousRowRange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** Tests for {@link VisibilityWaitCallback}. */
public class VisibilityWaitCallbackTest extends TableTestBase {

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("f0", DataTypes.INT())
                .column("f1", DataTypes.STRING())
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "true")
                .option(CoreOptions.VISIBILITY_CALLBACK_CHECK_INTERVAL.key(), "100 ms")
                .option(CoreOptions.VISIBILITY_CALLBACK_TIMEOUT.key(), "30 s")
                .build();
    }

    @Test
    public void testWaitForGlobalIndexBuildOfNewData() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);

        long indexedSnapshotId = table.snapshotManager().latestSnapshot().id();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> writeFuture =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                writeRows(getTableDefault(), 3, 2);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        },
                        executor);

        try {
            waitUntil(() -> table.snapshotManager().latestSnapshot().id() > indexedSnapshotId);
            Thread.sleep(300L);
            assertThat(writeFuture.isDone()).isFalse();

            buildIndex(getTableDefault(), true);
            writeFuture.get(10, TimeUnit.SECONDS);

            SortedGlobalIndexScanner builder =
                    new SortedGlobalIndexScanner(getTableDefault(), "btree")
                            .withIndexFields(Collections.singletonList("f1"));
            assertThat(builder.incrementalScan()).isNotPresent();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testRetryTransientLatestSnapshotRead() throws Exception {
        createTableDefault();
        FileStoreTable table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "false"));
        writeRows(table, 0, 3);
        buildIndex(table, false);
        writeRows(table, 3, 2);
        Snapshot append = table.snapshotManager().latestSnapshot();
        FileStoreScan.Plan delta =
                table.store().newScan().withSnapshot(append).withKind(ScanMode.DELTA).plan();
        buildIndex(table, true);
        Snapshot indexed = table.snapshotManager().latestSnapshot();

        FileIO fileIO = spy(table.fileIO());
        FileStoreTable pollingTable =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema());
        pollingTable.setSnapshotCache(Caffeine.newBuilder().build());
        assertThat(pollingTable.snapshotManager().snapshot(indexed.id())).isEqualTo(indexed);
        String snapshotName = table.snapshotManager().snapshotPath(indexed.id()).getName();
        doThrow(new IOException("Transient latest snapshot read"))
                .doCallRealMethod()
                .when(fileIO)
                .newInputStream(argThat(path -> path.getName().equals(snapshotName)));
        assertThat(pollingTable.snapshotManager().snapshot(indexed.id())).isEqualTo(indexed);

        new VisibilityWaitCallback(pollingTable)
                .call(
                        new CommitCallback.Context(
                                Collections.emptyList(),
                                delta.files(),
                                Collections.emptyList(),
                                append,
                                BatchWriteBuilder.COMMIT_IDENTIFIER));

        verify(fileIO, times(3))
                .newInputStream(argThat(path -> path.getName().equals(snapshotName)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFollowOnlyWaitedRowsAfterSnapshotExpiry(boolean relocate) throws Exception {
        createTableDefault();
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.setOption(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"),
                        SchemaChange.setOption(
                                CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "false")),
                false);
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite first = builder.newWrite();
                BatchTableWrite second = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            first.write(GenericRow.of(3, BinaryString.fromString("a3")));
            first.write(GenericRow.of(4, BinaryString.fromString("a4")));
            second.write(GenericRow.of(5, BinaryString.fromString("a5")));
            List<CommitMessage> messages = new ArrayList<>(first.prepareCommit());
            messages.addAll(second.prepareCommit());
            commit.commit(messages);
        }
        Snapshot append = table.snapshotManager().latestSnapshot();
        FileStoreScan.Plan delta =
                table.store().newScan().withSnapshot(append).withKind(ScanMode.DELTA).plan();
        assertThat(delta.files()).hasSize(2);
        DataFileMeta anchor =
                delta.files().stream()
                        .map(ManifestEntry::file)
                        .filter(file -> file.rowCount() == 2)
                        .findFirst()
                        .get();
        ManifestEntry intact =
                delta.files().stream()
                        .filter(entry -> entry.file().rowCount() == 1)
                        .findFirst()
                        .get();
        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(table, append, delta.files());
        assertThat(checker.visibleIn(append)).isFalse();
        buildIndex(table, true);
        assertThat(checker.visibleIn(table.snapshotManager().latestSnapshot())).isTrue();
        if (relocate) {
            commitDeletionVector(table, anchor, 0);
            Snapshot deleted = table.snapshotManager().latestSnapshot();
            materializeDeletionVectors(table, deleted);
            Snapshot rewritten = table.snapshotManager().latestSnapshot();
            assertThat(rewritten.nextRowId()).isGreaterThan(deleted.nextRowId());
            // Restore coverage for the intact file while leaving the relocated survivor unindexed.
            List<DataSplit> splits =
                    table.newSnapshotReader()
                            .withSnapshot(rewritten)
                            .withRowRanges(
                                    Collections.singletonList(intact.file().nonNullRowIdRange()))
                            .read()
                            .dataSplits();
            assertThat(splits).hasSize(1);
            try (BatchTableCommit commit = builder.newCommit()) {
                commit.commit(
                        SortedGlobalIndexTestUtils.buildIndex(
                                table, "btree", "f1", splits.get(0), rewritten.id()));
            }
        }
        writeRows(table, 6, 2);
        Snapshot latest = table.snapshotManager().latestSnapshot();
        assertThat(checker.visibleIn(latest)).isEqualTo(!relocate);
        assertThat(table.store().newScan().withSnapshot(latest).plan().files())
                .filteredOn(
                        entry ->
                                delta.files().stream()
                                        .anyMatch(
                                                original ->
                                                        original.identifier()
                                                                        .equals(entry.identifier())
                                                                && original.file()
                                                                        .nonNullRowIdRange()
                                                                        .equals(
                                                                                entry.file()
                                                                                        .nonNullRowIdRange())))
                .hasSize(relocate ? 1 : 2);
        assertThat(
                        new SortedGlobalIndexScanner(table, "btree")
                                .withIndexFields(Collections.singletonList("f1"))
                                .incrementalScan())
                .isPresent();

        GlobalIndexVisibilityChecker afterExpiry =
                GlobalIndexVisibilityChecker.create(table, append, delta.files());
        GlobalIndexVisibilityChecker intactFile =
                GlobalIndexVisibilityChecker.create(
                        table, append, Collections.singletonList(intact));
        expireAllButLatest(table);
        assertThat(table.snapshotManager().withoutCache().earliestSnapshotId())
                .isEqualTo(latest.id());
        assertThat(intactFile.visibleIn(latest)).isTrue();
        assertThat(afterExpiry.visibleIn(latest)).isEqualTo(!relocate);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDiscardExpiredCheckpointAfterRollback(boolean advanceAllocation)
            throws Exception {
        createTableWithDeletionVectors();
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);
        writeRows(table, 3, 2);
        Snapshot append = table.snapshotManager().latestSnapshot();
        List<ManifestEntry> appendedFiles =
                table.store()
                        .newScan()
                        .withSnapshot(append)
                        .withKind(ScanMode.DELTA)
                        .plan()
                        .files();
        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(table, append, appendedFiles);

        writeRows(table, 5, 10);
        Snapshot discarded = table.snapshotManager().latestSnapshot();
        assertThat(checker.visibleIn(discarded)).isFalse();
        table.rollbackTo(append.id());
        commitDeletionVector(table, appendedFiles.get(0).file(), 0);
        materializeDeletionVectors(table, table.snapshotManager().latestSnapshot());
        Snapshot materialized = table.snapshotManager().latestSnapshot();
        assertThat(materialized.id()).isGreaterThan(discarded.id());
        assertThat(materialized.nextRowId()).isLessThan(discarded.nextRowId());
        if (advanceAllocation) {
            writeRows(table, 15, 10);
        }
        Snapshot latest = table.snapshotManager().latestSnapshot();
        if (advanceAllocation) {
            assertThat(latest.nextRowId()).isGreaterThan(discarded.nextRowId());
        }
        expireAllButLatest(table);
        assertThat(table.snapshotManager().withoutCache().earliestSnapshotId())
                .isEqualTo(latest.id());

        assertThat(
                        GlobalIndexVisibilityChecker.create(table, append, appendedFiles)
                                .visibleIn(latest))
                .isFalse();
        assertThat(checker.visibleIn(latest)).isFalse();
        buildIndex(table, true);
        assertThat(checker.visibleIn(table.snapshotManager().latestSnapshot())).isTrue();
    }

    @Test
    public void testFollowReplacementAfterPredecessorExpires() throws Exception {
        createTableWithDeletionVectors();
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);
        writeRows(table, 3, 2);
        Snapshot append = table.snapshotManager().latestSnapshot();
        List<ManifestEntry> appendedFiles =
                table.store()
                        .newScan()
                        .withSnapshot(append)
                        .withKind(ScanMode.DELTA)
                        .plan()
                        .files();
        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(table, append, appendedFiles);

        writeRows(table, 5, 2);
        commitDeletionVector(table, appendedFiles.get(0).file(), 0);
        Snapshot deleted = table.snapshotManager().latestSnapshot();
        assertThat(checker.visibleIn(deleted)).isFalse();
        materializeDeletionVectors(table, deleted);
        Snapshot materialized = table.snapshotManager().latestSnapshot();
        buildIndex(table, true);
        Snapshot indexed = table.snapshotManager().latestSnapshot();
        expireSnapshots(table, 2);
        assertThat(table.snapshotManager().withoutCache().earliestSnapshotId())
                .isEqualTo(materialized.id());

        ManifestEntry anchor = appendedFiles.get(0);
        assertThat(
                        table.fileIO()
                                .exists(
                                        table.store()
                                                .pathFactory()
                                                .createDataFilePathFactory(
                                                        anchor.partition(), anchor.bucket())
                                                .toPath(anchor.file())))
                .isFalse();
        assertThat(
                        GlobalIndexVisibilityChecker.create(table, append, appendedFiles)
                                .visibleIn(indexed))
                .isTrue();
        assertThat(checker.visibleIn(indexed)).isTrue();

        // The expired interval does not include later appends.
        writeRows(table, 7, 1);
        assertThat(checker.visibleIn(table.snapshotManager().latestSnapshot())).isTrue();
    }

    private void createTableWithDeletionVectors() throws Exception {
        createTableDefault();
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.setOption(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"),
                        SchemaChange.setOption(
                                CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "false")),
                false);
    }

    @Test
    public void testStopWaitingWhenUnindexedRowsAreRemoved() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);

        long indexedSnapshotId = table.snapshotManager().latestSnapshot().id();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> writeFuture =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                writeRows(getTableDefault(), 3, 2);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        },
                        executor);

        try {
            waitUntil(() -> table.snapshotManager().latestSnapshot().id() > indexedSnapshotId);
            assertThat(writeFuture).isNotCompleted();
            List<DataFileMeta> files = new ArrayList<>();
            table.newSnapshotReader()
                    .withSnapshot(table.snapshotManager().latestSnapshot())
                    .withMode(ScanMode.DELTA)
                    .read()
                    .dataSplits()
                    .forEach(split -> files.addAll(split.dataFiles()));
            assertThat(files).isNotEmpty();

            CommitMessage remove =
                    new CommitMessageImpl(
                            BinaryRow.EMPTY_ROW,
                            0,
                            null,
                            new DataIncrement(
                                    Collections.emptyList(), files, Collections.emptyList()),
                            CompactIncrement.emptyIncrement());
            try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
                commit.commit(Collections.singletonList(remove));
            }
            writeFuture.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testWaitOnlyForLiveRowsWithDeletionVectors() throws Exception {
        createTableDefault();
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.setOption(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"),
                        SchemaChange.setOption(
                                CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "false")),
                false);
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);
        writeRows(table, 3, 2);

        Snapshot append = table.snapshotManager().latestSnapshot();
        FileStoreScan.Plan delta =
                table.store().newScan().withSnapshot(append).withKind(ScanMode.DELTA).plan();
        assertThat(delta.files()).hasSize(1);
        DataFileMeta anchor = delta.files().get(0).file();
        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(table, append, delta.files());
        assertThat(checker.visibleIn(append)).isFalse();

        commitDeletionVector(table, anchor, 0);
        assertThat(checker.visibleIn(table.snapshotManager().latestSnapshot())).isFalse();

        commitDeletionVector(table, anchor, 0, 1);
        Snapshot deleted = table.snapshotManager().latestSnapshot();
        assertThat(table.newSnapshotReader().withSnapshot(deleted).read().dataSplits())
                .anyMatch(split -> split.dataFiles().contains(anchor));
        assertThat(checker.visibleIn(deleted)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWaitAfterMaterializingDeletionVectors(boolean deleteAll) throws Exception {
        createTableDefault();
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.setOption(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"),
                        SchemaChange.setOption(
                                CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "false")),
                false);
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);
        writeRows(table, 3, 2);

        Snapshot append = table.snapshotManager().latestSnapshot();
        FileStoreScan.Plan delta =
                table.store().newScan().withSnapshot(append).withKind(ScanMode.DELTA).plan();
        DataFileMeta anchor = delta.files().get(0).file();
        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(table, append, delta.files());
        assertThat(checker.visibleIn(append)).isFalse();

        commitDeletionVector(table, anchor, deleteAll ? new long[] {0, 1} : new long[] {0});
        assertThat(checker.visibleIn(table.snapshotManager().latestSnapshot()))
                .isEqualTo(deleteAll);

        if (deleteAll) {
            // Materialize an unrelated file in the same partition in the same commit.
            writeRows(table, 5, 2);
            FileStoreScan.Plan other = table.store().newScan().withKind(ScanMode.DELTA).plan();
            commitDeletionVector(table, other.files().get(0).file(), 0);
        }

        Snapshot deleted = table.snapshotManager().latestSnapshot();
        materializeDeletionVectors(table, deleted);

        Snapshot materialized = table.snapshotManager().latestSnapshot();
        assertThat(materialized.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(materialized.nextRowId()).isGreaterThan(deleted.nextRowId());

        // Skip the materialization snapshot during polling, and add unrelated unindexed data.
        writeRows(table, 7, 1);
        Snapshot laterAppend = table.snapshotManager().latestSnapshot();
        SortedGlobalIndexScanner scanner =
                new SortedGlobalIndexScanner(table, "btree")
                        .withIndexFields(Collections.singletonList("f1"));
        assertThat(scanner.incrementalScan()).isPresent();
        assertThat(checker.visibleIn(laterAppend)).isEqualTo(deleteAll);

        if (deleteAll) {
            writeRows(table, 8, 1);
            SnapshotManager snapshots = table.snapshotManager().withoutCache();
            Snapshot latest = snapshots.latestSnapshot();
            for (long id = Snapshot.FIRST_SNAPSHOT_ID; id < latest.id(); id++) {
                snapshots.deleteSnapshot(id);
            }
            snapshots.commitEarliestHint(latest.id());
            // Without the checkpoint, the retained history cannot prove which rows relocated.
            assertThat(checker.visibleIn(latest)).isFalse();
            buildIndex(table, true);
            assertThat(checker.visibleIn(table.snapshotManager().latestSnapshot())).isTrue();
        } else {
            buildIndex(table, true);
            assertThat(
                            scanner.incrementalScan()
                                    .map(ScanResult::entries)
                                    .orElseGet(Collections::emptyList))
                    .isEmpty();
            assertThat(checker.visibleIn(table.snapshotManager().latestSnapshot())).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testJointVisibilityWithTransientManifestRead(boolean failRead) throws Exception {
        createTableDefault();
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.setOption(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"),
                        SchemaChange.setOption(
                                CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "false")),
                false);
        FileStoreTable table = getTableDefault();
        writeRows(table, 0, 3);
        buildIndex(table, false);
        writeRows(table, 3, 2);
        Snapshot append = table.snapshotManager().latestSnapshot();
        FileStoreScan.Plan delta =
                table.store().newScan().withSnapshot(append).withKind(ScanMode.DELTA).plan();
        assertThat(delta.files()).hasSize(1).allMatch(entry -> entry.level() == 0);

        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW,
                        Collections.singletonList(delta.files().get(0).file()),
                        Collections.emptyList(),
                        false);
        List<CommitMessage> messages = new ArrayList<>();
        messages.add(task.doCompact(table, "visibility-compact"));
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, append).prepare(messages));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
        Snapshot compacted = table.snapshotManager().latestSnapshot();
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(
                        GlobalIndexVisibilityChecker.create(table, append, delta.files())
                                .visibleIn(compacted))
                .isFalse();
        buildIndex(table, true);
        Snapshot indexed = table.snapshotManager().latestSnapshot();

        FileIO fileIO = spy(table.fileIO());
        if (failRead) {
            doThrow(new IOException("Transient data manifest list read"))
                    .doCallRealMethod()
                    .when(fileIO)
                    .newInputStream(
                            argThat(path -> path.getName().equals(indexed.baseManifestList())));
        }
        FileStoreTable pollingTable =
                spy(FileStoreTableFactory.create(fileIO, table.location(), table.schema()));
        // Replay the compacted snapshot, followed by the same indexed snapshot on every retry.
        SnapshotManager snapshots = spy(pollingTable.snapshotManager().withoutCache());
        doReturn(snapshots).when(pollingTable).snapshotManager();
        doReturn(snapshots).when(snapshots).withoutCache();
        doReturn(compacted, indexed).when(snapshots).latestSnapshot();

        new VisibilityWaitCallback(pollingTable)
                .call(
                        new CommitCallback.Context(
                                Collections.emptyList(),
                                delta.files(),
                                Collections.emptyList(),
                                append,
                                BatchWriteBuilder.COMMIT_IDENTIFIER));

        verify(snapshots, times(failRead ? 3 : 2)).latestSnapshot();
        verify(fileIO, times(failRead ? 2 : 1))
                .newInputStream(argThat(path -> path.getName().equals(indexed.baseManifestList())));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCommitWithoutRowTracking(boolean primaryKey) throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .option(CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "true");
        if (primaryKey) {
            schema.primaryKey("f0").option(CoreOptions.BUCKET.key(), "1");
        }
        catalog.createTable(identifier(), schema.build(), false);
        FileStoreTable table = getTableDefault();
        // The shared write helper supplies an IO manager for the primary-key writer.
        write(table, ioManager, GenericRow.of(1, BinaryString.fromString("a1")));
        assertThat(table.snapshotManager().latestSnapshot().totalRecordCount()).isEqualTo(1L);
    }

    private void commitDeletionVector(FileStoreTable table, DataFileMeta anchor, long... offsets)
            throws Exception {
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        table.store().newIndexFileHandler(),
                        table.snapshotManager().latestSnapshot(),
                        BinaryRow.EMPTY_ROW);
        DeletionVector vector = new BitmapDeletionVector();
        for (long offset : offsets) {
            vector.delete(offset);
        }
        maintainer.notifyNewDeletionVector(anchor.fileName(), vector);
        List<IndexFileMeta> added = new ArrayList<>();
        List<IndexFileMeta> removed = new ArrayList<>();
        for (IndexManifestEntry entry : maintainer.persist()) {
            (entry.kind() == FileKind.ADD ? added : removed).add(entry.indexFile());
        }
        List<DataFileMeta> empty = Collections.emptyList();
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        new DataIncrement(empty, empty, empty, added, removed),
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    @Test
    public void testDoNotWaitForGlobalIndexBuildOfUnindexedPartition() throws Exception {
        Identifier identifier = identifier("PartitionedTable");
        catalog.createTable(identifier, partitionedSchema(), false);
        FileStoreTable table = getTable(identifier);

        writePartitionRows(table, "a", 0, 3);
        buildPartitionIndex(table, "a");

        writePartitionRows(getTable(identifier), "b", 3, 2);
    }

    private Schema partitionedSchema() {
        return Schema.newBuilder()
                .column("pt", DataTypes.STRING())
                .column("f0", DataTypes.INT())
                .column("f1", DataTypes.STRING())
                .partitionKeys("pt")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.VISIBILITY_CALLBACK_ENABLED.key(), "true")
                .option(CoreOptions.VISIBILITY_CALLBACK_CHECK_INTERVAL.key(), "100 ms")
                .option(CoreOptions.VISIBILITY_CALLBACK_TIMEOUT.key(), "1 s")
                .build();
    }

    private void materializeDeletionVectors(FileStoreTable table, Snapshot deleted)
            throws Exception {
        String commitUser = "visibility-materialize";
        DataEvolutionDeletionVectorMaterializeCoordinator coordinator =
                new DataEvolutionDeletionVectorMaterializeCoordinator(table, null, deleted);
        List<CommitMessage> messages = new ArrayList<>();
        while (!coordinator.isScanFinished()) {
            for (DataEvolutionCompactTask task : coordinator.plan()) {
                messages.add(task.doCompact(table, commitUser));
            }
        }
        assertThat(messages).isNotEmpty();
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, deleted).prepare(messages));
        messages.replaceAll(
                message -> ((CommitMessageImpl) message).withCheckFromSnapshot(deleted.id()));
        try (TableCommitImpl commit = table.newCommit(commitUser)) {
            commit.materializeDvRowIdCheck().commit(messages);
        }
    }

    private void expireAllButLatest(FileStoreTable table) throws Exception {
        expireSnapshots(table, 1);
    }

    private void expireSnapshots(FileStoreTable table, int retained) throws Exception {
        Options retention = new Options();
        retention.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN, retained);
        retention.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, retained);
        try (TableCommitImpl commit =
                table.copy(retention.toMap()).newCommit("visibility-expire")) {
            commit.expireSnapshots();
        }
    }

    private void writeRows(FileStoreTable table, int start, int count) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = start; i < start + count; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString("a" + i)));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void writePartitionRows(FileStoreTable table, String partition, int start, int count)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = start; i < start + count; i++) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(partition),
                                i,
                                BinaryString.fromString("a" + i)));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void buildIndex(FileStoreTable table, boolean incremental) throws Exception {
        SortedGlobalIndexScanner builder =
                new SortedGlobalIndexScanner(table, "btree")
                        .withIndexFields(Collections.singletonList("f1"));
        Optional<ScanResult<DataSplit>> scan =
                incremental ? builder.incrementalScan() : builder.scan();
        assertThat(scan).isPresent();

        List<CommitMessage> commitMessages = new ArrayList<>();
        for (DataSplit dataSplit : splitByContiguousRowRange(scan.get().entries())) {
            commitMessages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "btree", "f1", dataSplit, scan.get().scanSnapshotId()));
        }

        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(commitMessages);
        }
    }

    private void buildPartitionIndex(FileStoreTable table, String partition) throws Exception {
        SortedGlobalIndexScanner builder =
                new SortedGlobalIndexScanner(table, "btree")
                        .withIndexFields(Collections.singletonList("f1"))
                        .withPartitionPredicate(partitionPredicate(table, partition));
        Optional<ScanResult<DataSplit>> scan = builder.scan();
        assertThat(scan).isPresent();

        List<CommitMessage> commitMessages = new ArrayList<>();
        for (DataSplit dataSplit : scan.get().entries()) {
            commitMessages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "btree", "f1", dataSplit, scan.get().scanSnapshotId()));
        }

        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(commitMessages);
        }
    }

    private PartitionPredicate partitionPredicate(FileStoreTable table, String partition) {
        RowType partType = table.rowType().project("pt");
        Predicate predicate =
                PartitionPredicate.createPartitionPredicate(
                        partType,
                        Collections.singletonMap("pt", BinaryString.fromString(partition)));
        return PartitionPredicate.fromPredicate(partType, predicate);
    }

    private void waitUntil(BooleanSupplier condition) throws Exception {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(10);
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Condition was not met before timeout.");
    }
}
