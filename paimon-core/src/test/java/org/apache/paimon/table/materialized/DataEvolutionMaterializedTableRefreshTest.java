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

package org.apache.paimon.table.materialized;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.DataEvolutionNormalCompactTask;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.VariantCastArgs;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitCallback;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.SOURCE_ROW_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** End-to-end tests for a Data Evolution projection materialized in ROW files. */
public class DataEvolutionMaterializedTableRefreshTest {

    private static final List<String> INPUT_COLUMNS = Arrays.asList("id", "payload", "enabled");

    @TempDir private Path warehouse;

    private Catalog catalog;
    private FileStoreTable source;
    private FileStoreTable target;

    @BeforeEach
    void setUp() throws Exception {
        catalog = openCatalog();
        catalog.createDatabase("db", false);
        source =
                createTable(
                        "events",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column("payload", DataTypes.VARIANT())
                                .column("enabled", DataTypes.BOOLEAN())
                                .column("annotation", DataTypes.INT()));
        target =
                createTable(
                        "poses",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column(SOURCE_ROW_ID, DataTypes.BIGINT().notNull())
                                .column("pose_200", DataTypes.ARRAY(DataTypes.FLOAT()))
                                .option(CoreOptions.FILE_FORMAT.key(), "row")
                                .option(CoreOptions.WRITE_ONLY.key(), "false")
                                .option(
                                        CoreOptions.COMMIT_CALLBACKS.key(),
                                        LostCommitResponse.class.getName()));
    }

    @AfterEach
    void tearDown() throws Exception {
        LostCommitResponse.FAIL_NEXT.set(false);
        catalog.close();
    }

    @Test
    void testBootstrapsAndRefreshesPartialColumns() throws Exception {
        append(source, event(10, 100, true), event(11, 110, false));
        Snapshot initial = append(source, event(12, 120, true));
        AtomicInteger projections = new AtomicInteger();
        DataEvolutionMaterializedTableRefresh refresh =
                refresh(
                        row -> {
                            projections.incrementAndGet();
                            return project(row);
                        });
        assertThat(refresh.refresh()).isEqualTo(initial.id());
        Snapshot bootstrapped = latest(target);
        assertThat(bootstrapped.commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertProgress(initial);
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(2L, 120F));

        assertThat(refresh.refresh()).isEqualTo(initial.id());
        assertThat(projections.get()).isEqualTo(3);
        assertThat(latest(target)).isEqualTo(bootstrapped);

        Snapshot unrelated = update(0, "annotation", GenericRow.of(7), GenericRow.of(8));
        projections.set(0);
        assertThat(refresh.refresh()).isEqualTo(unrelated.id());
        assertThat(projections.get()).isZero();
        assertProgress(unrelated);
        assertThat(latest(target).nextRowId()).isEqualTo(bootstrapped.nextRowId());
        assertThat(target.store().manifestListFactory().create().readDeltaManifests(latest(target)))
                .isEmpty();
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(2L, 120F));

        update(0, "payload", GenericRow.of(payload(101)), GenericRow.of(payload(111)));
        Snapshot head = update(0, "enabled", GenericRow.of(false), GenericRow.of(true));
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(projections.get()).isEqualTo(2);
        assertProgress(head);
        assertThat(readTarget(target)).containsOnly(entry(1L, 111F), entry(2L, 120F));

        Snapshot append = append(source, event(13, 130, true));
        assertThat(refresh.refresh()).isEqualTo(append.id());
        assertThat(projections.get()).isEqualTo(3);
        assertProgress(append);
        assertThat(readTarget(target))
                .containsOnly(entry(1L, 111F), entry(2L, 120F), entry(3L, 130F));
        assertThat(target.newReadBuilder().newScan().plan().splits())
                .allSatisfy(
                        split ->
                                assertThat(((DataSplit) split).dataFiles())
                                        .allSatisfy(
                                                file ->
                                                        assertThat(file.fileName())
                                                                .endsWith(".row")));
    }

    @Test
    void testRefreshesAfterDvDeletesAndPreservesEarlierSnapshot() throws Exception {
        Snapshot initial =
                append(source, event(10, 100, true), event(11, 110, true), event(12, 120, true));
        AtomicInteger projections = new AtomicInteger();
        DataEvolutionMaterializedTableRefresh refresh =
                refresh(
                        row -> {
                            projections.incrementAndGet();
                            return project(row);
                        });
        assertThat(refresh.refresh()).isEqualTo(initial.id());
        Snapshot earlierTarget = latest(target);

        Snapshot oneDeleted = deleteFromSource(1);
        assertThat(source.store().manifestListFactory().create().readDeltaManifests(oneDeleted))
                .isEmpty();
        projections.set(0);
        assertThat(refresh.refresh()).isEqualTo(oneDeleted.id());
        assertThat(projections.get()).isZero();
        assertProgress(oneDeleted);
        Snapshot firstDelete = latest(target);
        assertThat(firstDelete.indexManifest()).isNotNull();
        assertThat(firstDelete.nextRowId()).isEqualTo(earlierTarget.nextRowId());
        assertThat(target.store().manifestListFactory().create().readDeltaManifests(firstDelete))
                .isEmpty();
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(2L, 120F));

        Snapshot twoDeleted = deleteFromSource(2);
        assertThat(refresh.refresh()).isEqualTo(twoDeleted.id());
        assertThat(projections.get()).isZero();
        assertProgress(twoDeleted);
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F));

        FileStoreTable earlier =
                target.copy(
                        new Options()
                                .set(CoreOptions.SCAN_MODE, CoreOptions.StartupMode.FROM_SNAPSHOT)
                                .set(CoreOptions.SCAN_SNAPSHOT_ID, earlierTarget.id())
                                .toMap());
        assertThat(readTarget(earlier))
                .containsOnly(entry(0L, 100F), entry(1L, 110F), entry(2L, 120F));
    }

    @Test
    void testRetriesAfterDataAndProgressHaveBeenPublished() throws Exception {
        append(source, event(10, 100, true), event(11, 110, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot before = latest(target);
        Snapshot head =
                update(0, "payload", GenericRow.of(payload(101)), GenericRow.of(payload(110)));

        LostCommitResponse.FAIL_NEXT.set(true);
        assertThatThrownBy(refresh::refresh).hasMessageContaining("lost refresh response");

        Snapshot published = latest(target);
        assertThat(published.id()).isEqualTo(before.id() + 1);
        assertProgress(head);
        assertThat(readTarget(target)).containsOnly(entry(0L, 101F), entry(1L, 110F));

        assertThat(refresh(this::project).refresh()).isEqualTo(head.id());
        assertThat(latest(target)).isEqualTo(published);

        Snapshot next =
                update(0, "payload", GenericRow.of(payload(102)), GenericRow.of(payload(110)));
        assertThat(refresh.refresh()).isEqualTo(next.id());
        assertProgress(next);
        assertThat(readTarget(target)).containsOnly(entry(0L, 102F), entry(1L, 110F));
    }

    @Test
    void testCarriesProgressThroughTargetMetadataCommit() throws Exception {
        Snapshot head = append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot published = latest(target);

        Snapshot compacted = compact(target);
        assertThat(compacted.id()).isEqualTo(published.id() + 1);
        assertProgress(head);

        try (TableCommitImpl commit = target.newCommit("metadata")) {
            commit.ignoreEmptyCommit(false).commit(Collections.emptyList());
        }
        Snapshot maintenance = latest(target);
        assertThat(maintenance.id()).isEqualTo(compacted.id() + 1);
        assertProgress(head);
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(latest(target)).isEqualTo(maintenance);
    }

    @Test
    void testRebuildsWhenAnIntermediateSourceSnapshotIsMissing() throws Exception {
        Snapshot initial = append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        assertThat(refresh.refresh()).isEqualTo(initial.id());
        Snapshot intermediate = append(source, event(11, 110, true));
        Snapshot head = append(source, event(12, 120, true));
        source.snapshotManager().deleteSnapshot(intermediate.id());

        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(latest(target).commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertProgress(head);
        assertThat(readTarget(target))
                .containsOnly(entry(0L, 100F), entry(1L, 110F), entry(2L, 120F));
    }

    @Test
    void testRebuildToEmptyOverwritesAllTargetPartitions() throws Exception {
        target =
                createTable(
                        "partitioned_poses",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column(SOURCE_ROW_ID, DataTypes.BIGINT().notNull())
                                .column("pose_200", DataTypes.ARRAY(DataTypes.FLOAT()))
                                .partitionKeys("id")
                                .option(CoreOptions.FILE_FORMAT.key(), "row")
                                .option(CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "true"));
        append(source, event(10, 100, true), event(11, 110, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(1L, 110F));

        Snapshot intermediate = append(source, event(12, 120, false));
        Snapshot head = update(0, "enabled", GenericRow.of(false), GenericRow.of(false));
        source.snapshotManager().deleteSnapshot(intermediate.id());

        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(latest(target).commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertProgress(head);
        assertThat(readTarget(target)).isEmpty();
    }

    private Catalog openCatalog() {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private Schema.Builder dataEvolutionSchema() {
        return Schema.newBuilder()
                .option(CoreOptions.BUCKET.key(), "-1")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                .option(CoreOptions.WRITE_ONLY.key(), "true");
    }

    private FileStoreTable createTable(String name, Schema.Builder schema) throws Exception {
        Identifier id = new Identifier("db", name);
        catalog.createTable(id, schema.build(), false);
        return (FileStoreTable) catalog.getTable(id);
    }

    private DataEvolutionMaterializedTableRefresh refresh(
            DataEvolutionMaterializedTableRefresh.Projection projection) {
        return new DataEvolutionMaterializedTableRefresh(source, target, INPUT_COLUMNS, projection);
    }

    private InternalRow project(InternalRow row) {
        if (!row.getBoolean(2)) {
            return null;
        }
        Float pose =
                (Float)
                        row.getVariant(1)
                                .variantGet(
                                        "$.pose", DataTypes.FLOAT(), VariantCastArgs.defaultArgs());
        return GenericRow.of(row.getInt(0), new GenericArray(new Float[] {pose, null}));
    }

    private static GenericRow event(int id, int pose, boolean enabled) {
        return GenericRow.of(id, payload(pose), enabled, 0);
    }

    private static GenericVariant payload(int pose) {
        return GenericVariant.fromJson("{\"pose\":" + pose + "}");
    }

    private static Snapshot append(FileStoreTable table, InternalRow... rows) throws Exception {
        return write(table, table.rowType(), null, rows);
    }

    private Snapshot update(long firstRowId, String column, InternalRow... rows) throws Exception {
        return write(source, source.rowType().project(column), firstRowId, rows);
    }

    private static Snapshot write(
            FileStoreTable table, RowType type, Long firstRowId, InternalRow... rows)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(type);
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = write.prepareCommit();
            if (firstRowId != null) {
                assertThat(messages).hasSize(1);
                List<DataFileMeta> files =
                        ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles();
                assertThat(files).hasSize(1);
                files.set(0, files.get(0).assignFirstRowId(firstRowId));
            }
            commit.commit(messages);
        }
        return latest(table);
    }

    private static Snapshot compact(FileStoreTable table) throws Exception {
        List<DataSplit> splits =
                table.newReadBuilder().newScan().plan().splits().stream()
                        .map(split -> (DataSplit) split)
                        .collect(Collectors.toList());
        assertThat(splits).hasSize(1);
        DataSplit split = splits.get(0);
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        split.partition(),
                        new ArrayList<>(split.dataFiles()),
                        Collections.emptyList(),
                        false);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(task.doCompact(table, "compact")));
        }
        Snapshot compacted = latest(table);
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        return compacted;
    }

    private Snapshot deleteFromSource(long position) throws Exception {
        List<DataSplit> splits =
                source.newReadBuilder().newScan().plan().splits().stream()
                        .map(split -> (DataSplit) split)
                        .collect(Collectors.toList());
        assertThat(splits).hasSize(1);
        return deleteFromSource(splits.get(0), position);
    }

    private Snapshot deleteFromSource(DataSplit split, long position) throws Exception {
        Snapshot before = latest(source);
        assertThat(split.dataFiles()).hasSize(1);
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        source.store().newIndexFileHandler(), before, split.partition());
        DeletionVector deletion = new BitmapDeletionVector();
        deletion.delete(position);
        maintainer.notifyNewDeletionVector(split.dataFiles().get(0).fileName(), deletion);
        List<IndexFileMeta> added = new ArrayList<>();
        List<IndexFileMeta> removed = new ArrayList<>();
        for (IndexManifestEntry index : maintainer.persist()) {
            (index.kind() == FileKind.ADD ? added : removed).add(index.indexFile());
        }
        try (BatchTableCommit commit = source.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                            split.partition(),
                                            split.bucket(),
                                            null,
                                            new DataIncrement(
                                                    Collections.emptyList(),
                                                    Collections.emptyList(),
                                                    Collections.emptyList(),
                                                    added,
                                                    removed),
                                            CompactIncrement.emptyIncrement())
                                    .withCheckFromSnapshot(before.id())));
        }
        return latest(source);
    }

    private static Map<Long, Float> readTarget(FileStoreTable table) throws Exception {
        ReadBuilder builder = table.newReadBuilder();
        Map<Long, Float> result = new HashMap<>();
        try (RecordReaderIterator<InternalRow> iterator =
                new RecordReaderIterator<>(
                        builder.newRead().createReader(builder.newScan().plan()))) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                long sourceId = row.getLong(1);
                assertThat(row.getInt(0)).isEqualTo(10 + (int) sourceId);
                InternalArray array = row.getArray(2);
                assertThat(array.size()).isEqualTo(2);
                assertThat(array.isNullAt(1)).isTrue();
                assertThat(result.put(sourceId, array.getFloat(0))).isNull();
            }
        }
        return result;
    }

    private static Snapshot latest(FileStoreTable table) {
        return table.snapshotManager().latestSnapshot();
    }

    private void assertProgress(Snapshot head) {
        String sourceId = source.uuid() + "@" + source.snapshotManager().branch();
        assertThat(latest(target).refreshState().sourceSnapshots())
                .containsExactlyEntriesOf(Collections.singletonMap(sourceId, head.id()));
    }

    /** Simulates losing the acknowledgement after the target snapshot is already visible. */
    public static class LostCommitResponse implements CommitCallback {

        private static final AtomicBoolean FAIL_NEXT = new AtomicBoolean();

        @Override
        public void call(Context context) {
            if (FAIL_NEXT.getAndSet(false)) {
                throw new IllegalStateException("lost refresh response");
            }
        }

        @Override
        public void retry(ManifestCommittable committable) {}

        @Override
        public void close() {}
    }
}
