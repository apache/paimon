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
import org.apache.paimon.RefreshState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.DataEvolutionNormalCompactTask;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogLockContext;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.BlobRef;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.VariantCastArgs;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.operation.commit.DataEvolutionRowRangeConflictException;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.paimon.table.SpecialFields.rowTypeWithRowId;
import static org.apache.paimon.table.materialized.MaterializedTableFields.SOURCE_ROW_ID;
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

    @ParameterizedTest
    @ValueSource(strings = {"source", "target"})
    void testReadScopeRejectsPrimaryKeyTables(String role) throws Exception {
        FileStoreTable primaryKeyTable =
                createTable(
                        "primary_key",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT().notNull())
                                .primaryKey("id")
                                .option(CoreOptions.BUCKET.key(), "1"));

        assertThatThrownBy(
                        () ->
                                DataEvolutionMaterializedTableRefresh.validateReadScope(
                                        primaryKeyTable, role))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The materialized table %s must be an append-only table.", role);
    }

    @Test
    void testQueryRefreshRejectsPrimaryKeySourceWithTableTypeDiagnostic() throws Exception {
        FileStoreTable primaryKeyTable =
                createTable(
                        "primary_key_source",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT().notNull())
                                .primaryKey("id")
                                .option(CoreOptions.BUCKET.key(), "1"));

        assertThatThrownBy(
                        () ->
                                new DataEvolutionMaterializedQueryRefresh(
                                        target,
                                        Collections.singletonList(
                                                new DataEvolutionMaterializedQueryRefresh.Source(
                                                        primaryKeyTable,
                                                        Collections.singletonList("id")))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The materialized table source must be an append-only table.");
    }

    @Test
    void testReadScopeDistinguishesAppendTablesFromMultipleBranches() throws Exception {
        FileStoreTable appendTable =
                createTable("append_events", Schema.newBuilder().column("id", DataTypes.INT()));
        DataEvolutionMaterializedTableRefresh.validateReadScope(appendTable, "source");
        DataEvolutionMaterializedTableRefresh.validateReadScope(source, "source");

        FileStoreTable fallbackSource =
                appendTable.copy(
                        new Options().set(CoreOptions.SCAN_FALLBACK_BRANCH, "fallback").toMap());
        assertThatThrownBy(
                        () ->
                                DataEvolutionMaterializedTableRefresh.validateReadScope(
                                        fallbackSource, "source"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The materialized table source must read a single branch.");
    }

    @Test
    void testQueryRefreshRejectsCatalogLoadedFallbackSourceWithBranchDiagnostic() throws Exception {
        FileStoreTable appendTable =
                createTable("fallback_events", Schema.newBuilder().column("id", DataTypes.INT()));
        appendTable.createBranch("fallback");
        Identifier identifier = Identifier.create("db", "fallback_events");
        catalog.alterTable(
                identifier,
                SchemaChange.setOption(CoreOptions.SCAN_FALLBACK_BRANCH.key(), "fallback"),
                false);
        FileStoreTable reloaded = (FileStoreTable) catalog.getTable(identifier);
        assertThat(reloaded).isInstanceOf(FallbackReadFileStoreTable.class);

        assertThatThrownBy(
                        () ->
                                new DataEvolutionMaterializedQueryRefresh(
                                        target,
                                        Collections.singletonList(
                                                new DataEvolutionMaterializedQueryRefresh.Source(
                                                        reloaded,
                                                        Collections.singletonList("id")))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The materialized table source must read a single branch.");
    }

    @Test
    void testRejectsWritingToTheSourceThroughALocalPathAlias() throws Exception {
        Path local = warehouse.resolve("db.db/events");
        FileStoreTable alias =
                FileStoreTableFactory.create(
                        source.fileIO(), new org.apache.paimon.fs.Path(local.toString()));
        assertThat(alias.location()).isNotEqualTo(source.location());
        assertThat(alias.uuid()).isEqualTo(source.uuid());
        assertThatThrownBy(
                        () ->
                                new DataEvolutionMaterializedTableRefresh(
                                        source, alias, INPUT_COLUMNS, this::project))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Source and target must differ");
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
    void testAlignedRefreshRestoresFilteredRowsAndHistoricalRanges() throws Exception {
        target = createAlignedTarget();
        Snapshot first = append(source, event(10, 100, true), event(11, 110, true));
        BatchWriteBuilder overwrite = source.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = overwrite.newWrite();
                BatchTableCommit commit = overwrite.newCommit()) {
            write.write(event(12, 120, false));
            commit.commit(write.prepareCommit());
        }

        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        assertThat(refresh.refresh()).isEqualTo(latest(source).id());
        assertThat(readTarget(target)).isEmpty();
        assertThat(latest(target).nextRowId()).isEqualTo(3L);

        Snapshot visible = update(2, "enabled", GenericRow.of(true));
        assertThat(refresh.refresh()).isEqualTo(visible.id());
        assertThat(readTarget(target)).containsOnly(entry(2L, 120F));
        assertProgress(visible);

        source.rollbackTo(first.id());
        assertThat(refresh.refresh()).isEqualTo(first.id());
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(1L, 110F));
        assertThat(latest(target).nextRowId()).isEqualTo(3L);

        Snapshot appended = append(source, event(12, 140, true));
        assertThat(refresh.refresh()).isEqualTo(appended.id());
        assertThat(latest(target).commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
        assertThat(latest(target).deltaRecordCount()).isEqualTo(1L);
        assertThat(latest(target).nextRowId()).isEqualTo(3L);
        assertThat(readTarget(target))
                .containsOnly(entry(0L, 100F), entry(1L, 110F), entry(2L, 140F));
        assertProgress(appended);
    }

    @Test
    void testRefreshRejectsOverlappingImportedRangeWithoutPlanningSnapshot() throws Exception {
        target = createAlignedTarget();
        Snapshot before =
                append(target, project(event(10, 100, true)), project(event(11, 110, true)));
        BatchWriteBuilder builder = target.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                TableCommitImpl commit = (TableCommitImpl) builder.newCommit()) {
            write.write(project(event(12, 120, true)));
            List<CommitMessage> messages = write.prepareCommit();
            List<DataFileMeta> files =
                    ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles();
            files.set(0, files.get(0).assignFirstRowId(1L));

            RefreshState state = new RefreshState(Collections.singletonMap(sourceId(), 1L));
            assertThatThrownBy(() -> commit.commitRefresh(messages, state))
                    .isInstanceOf(DataEvolutionRowRangeConflictException.class);
            commit.abort(messages);
        }
        assertThat(latest(target)).isEqualTo(before);
    }

    @Test
    void testRefreshRejectsOverlappingImportedFilesWithStreamingMetadata() throws Exception {
        target =
                createTable(
                        "aligned_poses",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT().notNull())
                                .column("pose_200", DataTypes.ARRAY(DataTypes.FLOAT()))
                                .option(CoreOptions.FILE_FORMAT.key(), "row")
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "false")
                                .option(
                                        CoreOptions.DATA_EVOLUTION_METADATA_MEMORY_OPTIMIZATION_MODE
                                                .key(),
                                        "streaming"));
        Snapshot before =
                append(target, project(event(10, 100, true)), project(event(11, 110, true)));
        BatchWriteBuilder builder = target.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableWrite secondWrite = builder.newWrite();
                TableCommitImpl commit = (TableCommitImpl) builder.newCommit()) {
            write.write(project(event(12, 120, true)));
            write.write(project(event(13, 130, true)));
            secondWrite.write(project(event(14, 140, true)));
            List<CommitMessage> messages = new ArrayList<>(write.prepareCommit());
            messages.addAll(secondWrite.prepareCommit());
            // Both imports start beyond the existing rows, but their ranges overlap.
            for (int i = 0; i < messages.size(); i++) {
                List<DataFileMeta> files =
                        ((CommitMessageImpl) messages.get(i)).newFilesIncrement().newFiles();
                files.set(0, files.get(0).assignFirstRowId(before.nextRowId() + i));
            }

            RefreshState state = new RefreshState(Collections.singletonMap(sourceId(), 1L));
            assertThatThrownBy(() -> commit.commitRefresh(messages, state))
                    .isInstanceOf(DataEvolutionRowRangeConflictException.class);
            commit.abort(messages);
        }
        assertThat(latest(target)).isEqualTo(before);
    }

    @Test
    void testSkipsSchemaOnlyChangeUntilSourceSnapshotAdvances() throws Exception {
        source =
                createTable(
                        "rename_source",
                        dataEvolutionSchema()
                                .column("a", DataTypes.INT())
                                .column("b", DataTypes.INT()));
        target =
                createTable(
                        "rename_target",
                        dataEvolutionSchema()
                                .column(SOURCE_ROW_ID, DataTypes.BIGINT().notNull())
                                .column("value", DataTypes.INT())
                                .option(CoreOptions.FILE_FORMAT.key(), "row"));
        Snapshot head = append(source, GenericRow.of(10, 20));
        List<String> columns = Collections.singletonList("a");
        DataEvolutionMaterializedTableRefresh.Projection project =
                row -> GenericRow.of(row.getInt(0));
        assertThat(
                        new DataEvolutionMaterializedTableRefresh(source, target, columns, project)
                                .refresh())
                .isEqualTo(head.id());
        assertThat(readIntValues(target)).containsExactly(10);
        Snapshot initial = latest(target);

        Identifier identifier = new Identifier("db", "rename_source");
        catalog.alterTable(identifier, SchemaChange.renameColumn("a", "old_a"), false);
        catalog.alterTable(identifier, SchemaChange.renameColumn("b", "a"), false);
        source = (FileStoreTable) catalog.getTable(identifier);
        assertThat(latest(source)).isEqualTo(head);

        DataEvolutionMaterializedTableRefresh refresh =
                new DataEvolutionMaterializedTableRefresh(source, target, columns, project);
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(latest(target)).isEqualTo(initial);
        assertThat(readIntValues(target)).containsExactly(10);

        Snapshot next = append(source, GenericRow.of(30, 40));
        assertThat(refresh.refresh()).isEqualTo(next.id());
        assertThat(latest(target).commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertThat(readIntValues(target)).containsExactlyInAnyOrder(20, 40);
        assertProgress(next);
    }

    @Test
    void testRebuildsWhenTargetRowsExceedLookupBudget() throws Exception {
        source =
                createTable(
                        "wide_source", dataEvolutionSchema().column("value", DataTypes.BYTES()));
        target =
                createTable(
                        "wide_target",
                        dataEvolutionSchema()
                                .column(SOURCE_ROW_ID, DataTypes.BIGINT().notNull())
                                .column("value", DataTypes.BYTES())
                                .option(CoreOptions.FILE_FORMAT.key(), "row"));
        int rowCount = 32_768;
        byte[] value = new byte[4096];
        BatchWriteBuilder writes = source.newBatchWriteBuilder();
        try (BatchTableWrite write = writes.newWrite();
                BatchTableCommit commit = writes.newCommit()) {
            for (int i = 0; i < rowCount; i++) {
                write.write(GenericRow.of(value));
            }
            commit.commit(write.prepareCommit());
        }
        DataEvolutionMaterializedTableRefresh refresh =
                new DataEvolutionMaterializedTableRefresh(
                        source, target, Collections.singletonList("value"), row -> row);
        assertThat(refresh.refresh()).isEqualTo(latest(source).id());
        assertThat(latest(target).totalRecordCount()).isEqualTo(rowCount);
        ReadBuilder read = target.newReadBuilder();
        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(read.newRead().createReader(read.newScan().plan()))) {
            int count = 0;
            while (rows.hasNext()) {
                assertThat(rows.next().getBinary(1)).hasSize(value.length);
                count++;
            }
            assertThat(count).isEqualTo(rowCount);
        }

        try (TableCommitImpl commit = source.newCommit("truncate")) {
            commit.truncateTable();
        }
        Snapshot head = latest(source);
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertProgress(head);
        Snapshot rebuilt = latest(target);
        assertThat(rebuilt.totalRecordCount()).isZero();
        assertThat(rebuilt.indexManifest()).isNull();
        assertThat(target.store().manifestListFactory().create().readDeltaManifests(rebuilt))
                .isNotEmpty();
        assertThat(target.newReadBuilder().newScan().plan().splits()).isEmpty();
    }

    @Test
    void testMergesTargetDvsAcrossBitmapChanges() throws Exception {
        append(
                source,
                event(10, 100, true),
                event(11, 110, true),
                event(12, 120, true),
                event(13, 130, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot deleted = deleteFromSource(1);
        assertThat(refresh.refresh()).isEqualTo(deleted.id());
        assertProgress(deleted);

        target = target.copy(new Options().set(CoreOptions.DELETION_VECTOR_BITMAP64, true).toMap());
        Snapshot next = deleteFromSource(2);
        assertThat(refresh(this::project).refresh()).isEqualTo(next.id());
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(3L, 130F));
        assertProgress(next);

        target =
                target.copy(new Options().set(CoreOptions.DELETION_VECTOR_BITMAP64, false).toMap());
        Snapshot last = deleteFromSource(3);
        assertThat(refresh(this::project).refresh()).isEqualTo(last.id());
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F));
        assertProgress(last);
    }

    @Test
    void testAbortsStagedFilesWhenCommitLockCannotBeAcquired() throws Exception {
        append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot base = latest(target);
        Set<String> files = targetFiles();
        Snapshot head = update(0, "payload", GenericRow.of(payload(101)));
        CatalogEnvironment unavailable =
                new CatalogEnvironment(
                        new Identifier("db", "poses"),
                        null,
                        null,
                        new UnavailableLockFactory(),
                        CatalogLockContext.fromOptions(new Options()),
                        null,
                        false,
                        false);
        FileStoreTable noLock =
                new AppendOnlyFileStoreTable(
                                target.fileIO(), target.location(), target.schema(), unavailable)
                        .copy(new Options().set(CoreOptions.COMMIT_MAX_RETRIES, 1).toMap());
        DataEvolutionMaterializedTableRefresh blocked =
                new DataEvolutionMaterializedTableRefresh(
                        source, noLock, INPUT_COLUMNS, this::project);

        assertThatThrownBy(blocked::refresh).hasRootCauseMessage("Commit lock unavailable");
        assertThat(latest(target)).isEqualTo(base);
        assertThat(targetFiles()).isEqualTo(files);
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertProgress(head);
        assertThat(readTarget(target)).containsOnly(entry(0L, 101F));
    }

    @Test
    void testCopiesBlobReadAsDescriptor() throws Exception {
        source =
                createTable(
                        "blob_source",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column("value", DataTypes.BLOB()));
        target =
                createTable(
                        "blob_target",
                        dataEvolutionSchema()
                                .column(SOURCE_ROW_ID, DataTypes.BIGINT().notNull())
                                .column("value", DataTypes.BLOB())
                                .option(CoreOptions.FILE_FORMAT.key(), "row"));
        byte[] bytes = {5, 13, 27};
        Snapshot head = append(source, GenericRow.of(1, new BlobData(bytes)));
        FileStoreTable descriptorSource =
                source.copy(new Options().set(CoreOptions.BLOB_AS_DESCRIPTOR, true).toMap());
        DataEvolutionMaterializedTableRefresh refresh =
                new DataEvolutionMaterializedTableRefresh(
                        descriptorSource,
                        target,
                        Collections.singletonList("value"),
                        row -> {
                            assertThat(row.getBlob(0)).isInstanceOf(BlobRef.class);
                            return row;
                        });

        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertProgress(head);
        ReadBuilder read = target.newReadBuilder();
        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(read.newRead().createReader(read.newScan().plan()))) {
            assertThat(rows.hasNext()).isTrue();
            assertThat(rows.next().getBlob(1).toData()).containsExactly(bytes);
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRetriesAfterDataAndProgressHaveBeenPublished(boolean aligned) throws Exception {
        if (aligned) {
            target = createAlignedTarget();
        }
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

    @ParameterizedTest
    @EnumSource(CoreOptions.StreamScanMode.class)
    void testPinnedSnapshotIgnoresInternalStreamScanMode(CoreOptions.StreamScanMode mode)
            throws Exception {
        Snapshot first = append(source, event(10, 100, true));
        append(source, event(11, 110, true));
        FileStoreTable configured =
                source.copy(new Options().set(CoreOptions.STREAM_SCAN_MODE, mode).toMap());

        assertThat(readIds(DataEvolutionMaterializedTableRefresh.atSnapshot(configured, first)))
                .containsExactly(10);
        assertThat(configured.coreOptions().toConfiguration().get(CoreOptions.STREAM_SCAN_MODE))
                .isEqualTo(mode);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testQueryRefreshKeepsPinnedRowsAndProgressDuringConcurrentAppend(boolean fileMonitor)
            throws Exception {
        append(source, event(10, 100, true));
        Snapshot pinned = append(source, event(11, 110, true));
        FileStoreTable input =
                fileMonitor
                        ? source.copy(
                                new Options()
                                        .set(
                                                CoreOptions.STREAM_SCAN_MODE,
                                                CoreOptions.StreamScanMode.FILE_MONITOR)
                                        .toMap())
                        : source;
        FileStoreTable output =
                createTable("pinned_result", dataEvolutionSchema().column("id", DataTypes.INT()));
        DataEvolutionMaterializedQueryRefresh refresh =
                new DataEvolutionMaterializedQueryRefresh(
                        output,
                        Collections.singletonList(
                                new DataEvolutionMaterializedQueryRefresh.Source(
                                        input, Collections.singletonList("id"))));
        AtomicBoolean appendDuringRead = new AtomicBoolean(true);
        DataEvolutionMaterializedQueryRefresh.QueryWriter writer =
                (inputs, full, sink) -> {
                    if (appendDuringRead.getAndSet(false)) {
                        append(source, event(12, 120, true));
                    }
                    ReadBuilder read =
                            inputs.get(0).after().newReadBuilder().withReadType(output.rowType());
                    if (!full) {
                        read.withRowRanges(inputs.get(0).ranges());
                    }
                    try (RecordReaderIterator<InternalRow> rows =
                                    new RecordReaderIterator<>(
                                            read.newRead().createReader(read.newScan().plan()));
                            BatchTableWrite write =
                                    sink.writeTable().newBatchWriteBuilder().newWrite()) {
                        while (rows.hasNext()) {
                            write.write(rows.next());
                        }
                        sink.addFiles(write.prepareCommit());
                    }
                };
        refresh.refresh(writer);
        assertThat(readIds(output)).containsExactlyInAnyOrder(10, 11);
        assertThat(latest(output).refreshState().sourceSnapshots())
                .containsOnly(entry(source.name(), pinned.id()));

        refresh.refresh(writer);
        assertThat(readIds(output)).containsExactlyInAnyOrder(10, 11, 12);
        assertThat(latest(output).refreshState().sourceSnapshots())
                .containsOnly(entry(source.name(), latest(source).id()));
    }

    @Test
    void testQueryRebuildsWhenTheStartingSnapshotExpiresAfterPlanning() throws Exception {
        Snapshot initial = append(source, event(10, 100, true));
        FileStoreTable output =
                createTable("query_result", dataEvolutionSchema().column("id", DataTypes.INT()));
        DataEvolutionMaterializedQueryRefresh refresh =
                new DataEvolutionMaterializedQueryRefresh(
                        output,
                        Collections.singletonList(
                                new DataEvolutionMaterializedQueryRefresh.Source(
                                        source, Collections.singletonList("id"))));
        AtomicInteger attempts = new AtomicInteger();
        DataEvolutionMaterializedQueryRefresh.QueryWriter writer =
                (inputs, full, sink) -> {
                    if (!full) {
                        attempts.incrementAndGet();
                        source.snapshotManager().deleteSnapshot(initial.id());
                        DataEvolutionMaterializedQueryRefresh.readChangedInputs(
                                () -> inputs.get(0).before().newReadBuilder().newScan().plan());
                        return;
                    }
                    ReadBuilder read =
                            inputs.get(0).after().newReadBuilder().withReadType(output.rowType());
                    try (RecordReaderIterator<InternalRow> rows =
                                    new RecordReaderIterator<>(
                                            read.newRead().createReader(read.newScan().plan()));
                            BatchTableWrite write =
                                    sink.writeTable().newBatchWriteBuilder().newWrite()) {
                        while (rows.hasNext()) {
                            write.write(rows.next());
                        }
                        sink.addFiles(write.prepareCommit());
                    }
                };
        refresh.refresh(writer);
        Snapshot head = append(source, event(11, 110, true));
        refresh.refresh(writer);

        assertThat(attempts.get()).isEqualTo(1);
        Snapshot rebuilt = latest(output);
        assertThat(rebuilt.id()).isEqualTo(2);
        assertThat(rebuilt.commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertThat(rebuilt.totalRecordCount()).isEqualTo(2);
        assertThat(rebuilt.refreshState().sourceSnapshots())
                .containsOnly(entry(sourceId(), head.id()));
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

    private FileStoreTable createAlignedTarget() throws Exception {
        return createTable(
                "aligned_poses",
                dataEvolutionSchema()
                        .column("id", DataTypes.INT().notNull())
                        .column("pose_200", DataTypes.ARRAY(DataTypes.FLOAT()))
                        .option(CoreOptions.FILE_FORMAT.key(), "row")
                        .option(
                                CoreOptions.COMMIT_CALLBACKS.key(),
                                LostCommitResponse.class.getName()));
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
        RowType readType = table.rowType();
        int sourceIdIndex = readType.getFieldIndex(SOURCE_ROW_ID);
        if (sourceIdIndex < 0) {
            sourceIdIndex = readType.getFieldCount();
            readType = rowTypeWithRowId(readType);
        }
        int poseIndex = readType.getFieldIndex("pose_200");
        ReadBuilder builder = table.newReadBuilder().withReadType(readType);
        Map<Long, Float> result = new HashMap<>();
        try (RecordReaderIterator<InternalRow> iterator =
                new RecordReaderIterator<>(
                        builder.newRead().createReader(builder.newScan().plan()))) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                long sourceId = row.getLong(sourceIdIndex);
                assertThat(row.getInt(0)).isEqualTo(10 + (int) sourceId);
                InternalArray array = row.getArray(poseIndex);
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
        RefreshState progress = latest(target).refreshState();
        String sourceId = sourceId();
        assertThat(progress.sourceSnapshots())
                .containsExactlyEntriesOf(Collections.singletonMap(sourceId, head.id()));
    }

    private String sourceId() {
        return source.name();
    }

    private static List<Integer> readIds(FileStoreTable table) throws Exception {
        ReadBuilder read = table.newReadBuilder().withReadType(table.rowType().project("id"));
        List<Integer> values = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(read.newRead().createReader(read.newScan().plan()))) {
            rows.forEachRemaining(row -> values.add(row.getInt(0)));
        }
        return values;
    }

    private static List<Integer> readIntValues(FileStoreTable table) throws Exception {
        ReadBuilder read = table.newReadBuilder();
        List<Integer> values = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(read.newRead().createReader(read.newScan().plan()))) {
            rows.forEachRemaining(row -> values.add(row.getInt(1)));
        }
        return values;
    }

    private Set<String> targetFiles() throws IOException {
        return Arrays.stream(target.fileIO().listFiles(target.location(), true))
                .map(FileStatus::getPath)
                .map(Object::toString)
                .collect(Collectors.toSet());
    }

    private static class UnavailableLockFactory implements CatalogLockFactory {

        @Override
        public String identifier() {
            return "unavailable";
        }

        @Override
        public Lock createLock(
                CatalogLockContext context,
                Identifier identifier,
                String tableUuid,
                String commitUser,
                Options tableOptions) {
            return new Lock() {
                @Override
                public AutoCloseable acquire() throws IOException {
                    throw new IOException("Commit lock unavailable");
                }

                @Override
                public void close() {}
            };
        }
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
