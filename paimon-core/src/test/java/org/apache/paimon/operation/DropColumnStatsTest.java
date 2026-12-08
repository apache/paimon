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
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.stats.SimpleStatsEvolution;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.system.RowTrackingTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ProcedureUtils;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.FileStorePathFactory.MANIFEST_LIST_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** Tests removing selected statistics without modifying files or historical snapshots. */
class DropColumnStatsTest extends TableTestBase {

    @ParameterizedTest
    @CsvSource({
        "append,false,false",
        "append,true,true",
        "data-evolution,false,false",
        "data-evolution,true,true"
    })
    void testDropSelectedStats(String mode, boolean dense, boolean sort) throws Exception {
        FileStoreTable table = createTable(mode, dense, sort);
        write(table, row(1, 1, "payload", "retained"));
        write(table, row(2, 1, null, "retained"));
        Snapshot before = table.latestSnapshot().get();
        table.createTag("before", before.id());
        List<DataFileMeta> beforeFiles = files(table, before);
        assertThat(beforeFiles).hasSize(2);
        int manifestCount =
                table.store().manifestListFactory().create().readDataManifests(before).size();
        DataFileMeta beforeFile = beforeFiles.get(0);

        dropStats(table, Collections.singletonList("payload"));
        Snapshot after = table.latestSnapshot().get();
        assertThat(after.id()).isEqualTo(before.id() + 1);
        assertThat(after.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(after.totalRecordCount()).isEqualTo(before.totalRecordCount());
        assertThat(files(table, after)).hasSameSizeAs(beforeFiles);
        assertThat(table.store().manifestListFactory().create().readDataManifests(after))
                .hasSize(manifestCount);
        DataFileMeta afterFile = files(table, after).get(0);
        assertThat(afterFile.copyWithoutStats()).isEqualTo(beforeFile.copyWithoutStats());
        assertThat(afterFile.valueStatsCols()).doesNotContain("payload").contains("keep");
        SimpleStatsEvolution.Result stats = stats(table, afterFile);
        assertThat(stats.minValues().isNullAt(2)).isTrue();
        assertThat(stats.maxValues().isNullAt(2)).isTrue();
        assertThat(stats.nullCounts().isNullAt(2)).isTrue();
        assertThat(stats.minValues().getString(3))
                .isEqualTo(stats(table, beforeFile).minValues().getString(3));
        assertThat(stats.nullCounts().getLong(3))
                .isEqualTo(stats(table, beforeFile).nullCounts().getLong(3));
        assertThat(afterFile.valueStats().minValues().getSizeInBytes())
                .isLessThan(beforeFile.valueStats().minValues().getSizeInBytes());

        // Missing stats must not be treated as an all-null column or prune matching files.
        assertThat(
                        table.newReadBuilder()
                                .withFilter(
                                        new PredicateBuilder(table.rowType()).equal(2, "payload"))
                                .newScan()
                                .plan()
                                .splits())
                .isNotEmpty();
        assertThat(read(table))
                .containsExactlyInAnyOrderElementsOf(
                        read(
                                table.copy(
                                        Collections.singletonMap(
                                                CoreOptions.SCAN_TAG_NAME.key(), "before"))));
        assertThat(files(table, before)).containsExactlyElementsOf(beforeFiles);
        assertThat(read(diff(table, before.id(), after.id()))).isEmpty();

        // Repeating stats removal never creates an extra snapshot, even with sorting enabled.
        dropStats(table, Collections.singletonList("payload"));
        assertThat(table.latestSnapshot().get().id()).isEqualTo(after.id());
        assertThat(files(table, table.latestSnapshot().get()))
                .allSatisfy(file -> assertThat(file.valueStatsCols()).doesNotContain("payload"));
        GenericRow added = row(3, 2, "new payload", "new retained");
        write(table, added);
        assertThat(read(diff(table, before.id(), table.latestSnapshot().get().id())))
                .containsExactly(added);
        assertThat(
                        files(table, table.latestSnapshot().get()).stream()
                                .filter(file -> file.schemaId() == table.schema().id())
                                .anyMatch(
                                        file ->
                                                file.valueStatsCols() == null
                                                        || file.valueStatsCols()
                                                                .contains("payload")))
                .isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"append", "data-evolution"})
    void testReaderUpgradeConfirmationRequired(String mode) throws Exception {
        FileStoreTable table = createTable(mode, true, false);
        write(table, row(1, 1, "payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        Set<String> metadataBefore = metadataNames(table);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            assertThatThrownBy(() -> commit.dropColumnStats(Collections.singletonList("payload")))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Upgrade all DIFF readers")
                    .hasMessageContaining(CoreOptions.DROP_COLUMN_STATS_READERS_UPGRADED.key());
        }
        assertThat(table.latestSnapshot().get()).isEqualTo(before);
        assertThat(metadataNames(table)).isEqualTo(metadataBefore);
        dropStats(table, Collections.singletonList("payload"));
        assertThat(table.latestSnapshot().get().id()).isEqualTo(before.id() + 1);
    }

    @Test
    void testAppendDiffPrunesCandidatesWithoutStatsRewrite() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        for (int i = 0; i < 8; i++) {
            write(table, row(i, 1, "different", "retained"));
        }
        Snapshot before = table.latestSnapshot().get();
        write(table, row(8, 1, "match", "retained"));
        write(table, row(9, 1, "different", "retained"));
        org.apache.paimon.predicate.Predicate filter =
                new PredicateBuilder(table.rowType()).equal(2, BinaryString.fromString("match"));
        AppendOnlyFileStoreScan scan = (AppendOnlyFileStoreScan) table.store().newScan();
        scan.withSnapshot(table.latestSnapshot().get());
        scan.withFilter(filter);
        assertThat(scan.planForIncrementalDiff(true).files()).hasSize(1);
        ReadBuilder builder =
                diff(table, before.id(), table.latestSnapshot().get().id())
                        .newReadBuilder()
                        .withFilter(filter);
        assertThat(collect(table, builder, builder.newScan().plan()))
                .containsExactly(row(8, 1, "match", "retained"));
    }

    @Test
    void testFilteredAvroDiffIgnoresStatsOnlyRewrite() throws Exception {
        FileStoreTable table =
                createTable("append", true, false)
                        .copy(Collections.singletonMap(CoreOptions.FILE_FORMAT.key(), "avro"));
        write(table, row(1, 1, "before", "retained"));
        long before = table.latestSnapshot().get().id();
        dropStats(table, Collections.singletonList("payload"));
        org.apache.paimon.predicate.Predicate filter =
                new PredicateBuilder(table.rowType())
                        .equal(2, BinaryString.fromString("outside-range"));
        ReadBuilder builder =
                diff(table, before, table.latestSnapshot().get().id())
                        .newReadBuilder()
                        .withFilter(filter);
        TableScan.Plan plan = builder.newScan().plan();
        // Avro does not execute the row predicate by default: no old file may enter the diff.
        assertThat(collect(table, builder, plan)).isEmpty();
        assertThat(addedFileCount(plan)).isZero();

        write(table, row(2, 1, "outside-range", "retained"));
        write(table, row(3, 1, "different", "retained"));
        FileStoreTable incremental = diff(table, before, table.latestSnapshot().get().id());
        builder = incremental.newReadBuilder().withFilter(filter);
        plan = builder.newScan().plan();
        List<InternalRow> rows = collect(table, builder, plan);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(2);
        assertThat(addedFileCount(plan)).isEqualTo(1);

        builder = incremental.newReadBuilder().withLimit(1);
        rows = collect(table, builder, builder.newScan().plan());
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getInt(0)).isNotEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAppendDiffRestoresScanState(boolean dropStats) throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "before", "retained"));
        Snapshot before = table.latestSnapshot().get();
        dropStats(table, Collections.singletonList("payload"));
        write(table, row(2, 1, "match", "retained"));
        write(table, row(3, 1, "different", "retained"));
        Snapshot after = table.latestSnapshot().get();
        SnapshotReader reader =
                table.newSnapshotReader()
                        .withFilter(
                                new PredicateBuilder(table.rowType())
                                        .equal(2, BinaryString.fromString("match")));
        if (dropStats) {
            reader.dropStats();
        } else {
            reader.keepStats();
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            SnapshotReader.Plan plan = reader.withSnapshot(after).readIncrementalDiff(before);
            List<DataFileMeta> added =
                    plan.splits().stream()
                            .flatMap(split -> ((IncrementalSplit) split).afterFiles().stream())
                            .collect(Collectors.toList());
            assertThat(added).hasSize(1);
            assertThat(added.get(0).valueStats().minValues().getFieldCount())
                    .isEqualTo(dropStats ? 0 : 4);
        }
        assertThat(
                        reader.withSnapshot(after).read().splits().stream()
                                .mapToInt(split -> ((DataSplit) split).dataFiles().size())
                                .sum())
                .isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(strings = {" payload", "payload "})
    void testJavaColumnNamesAreExact(String selected) throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(" payload", DataTypes.STRING())
                        .column("payload", DataTypes.STRING())
                        .column("payload ", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.METADATA_STATS_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, row(1, "leading", "plain", "trailing"));
        dropStats(table, Collections.singletonList(selected));
        List<String> retained = new ArrayList<>(table.schema().fieldNames());
        retained.remove(selected);
        assertThat(files(table, table.latestSnapshot().get()).get(0).valueStatsCols())
                .containsExactlyElementsOf(retained);
    }

    @Test
    void testColumnListParsingPreservesQuotedNames() {
        assertThat(
                        ProcedureUtils.parseColumnNames(
                                " ` payload`, payload, `payload `, `with,comma`, `tick``name` "))
                .containsExactly(" payload", "payload", "payload ", "with,comma", "tick`name");
        for (String invalid : Arrays.asList("`unclosed", "`name`suffix", "prefix`name`")) {
            assertThatThrownBy(() -> ProcedureUtils.parseColumnNames(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void testDroppingAllValueStatsPreservesPartitionStats() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        List<ManifestFileMeta> beforeManifests =
                table.store().manifestListFactory().create().readDataManifests(before);
        dropStats(table, table.schema().fieldNames());
        DataFileMeta after = files(table, table.latestSnapshot().get()).get(0);
        assertThat(after.valueStatsCols()).isEmpty();
        assertThat(after.valueStats().minValues().getFieldCount()).isZero();
        assertThat(
                        table.store()
                                .manifestListFactory()
                                .create()
                                .readDataManifests(table.latestSnapshot().get())
                                .get(0)
                                .partitionStats())
                .isEqualTo(beforeManifests.get(0).partitionStats());
        assertThat(read(table)).hasSize(1);
    }

    @Test
    void testRenamedColumnIsMatchedById() throws Exception {
        FileStoreTable table = createTable("append", false, false);
        write(table, row(1, 1, "old payload", "retained"));
        catalog.alterTable(identifier(), SchemaChange.renameColumn("payload", "renamed"), false);
        catalog.alterTable(
                identifier(), SchemaChange.addColumn("payload", DataTypes.STRING()), false);
        table = getTableDefault();
        write(table, row(2, 2, "renamed payload", "retained", "new payload"));
        dropStats(table, Collections.singletonList("renamed"));
        for (DataFileMeta file : files(table, table.latestSnapshot().get())) {
            assertThat(file.valueStatsCols()).doesNotContain("renamed");
            if (file.schemaId() == table.schema().id()) {
                assertThat(file.valueStatsCols()).contains("payload");
            } else {
                assertThat(file.valueStatsCols()).doesNotContain("payload");
            }
        }
        assertThat(read(table)).hasSize(2);
    }

    @Test
    void testPartialColumnDataEvolutionStats() throws Exception {
        FileStoreTable table = createTable("data-evolution", true, false);
        write(table, row(1, 1, "old", "retained"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite().withWriteType(table.rowType().project("pt", "payload"));
                BatchTableCommit commit = builder.newCommit()) {
            write.write(row(1, "updated"));
            List<CommitMessage> messages = write.prepareCommit();
            for (CommitMessage message : messages) {
                List<DataFileMeta> newFiles =
                        ((CommitMessageImpl) message).newFilesIncrement().newFiles();
                for (int i = 0; i < newFiles.size(); i++) {
                    newFiles.set(i, newFiles.get(i).assignFirstRowId(0));
                }
            }
            commit.commit(messages);
        }
        List<DataFileMeta> before = files(table, table.latestSnapshot().get());
        assertThat(
                        before.stream()
                                .anyMatch(
                                        file ->
                                                file.writeCols() != null
                                                        && file.writeCols()
                                                                .equals(
                                                                        Arrays.asList(
                                                                                "pt", "payload"))))
                .isTrue();
        dropStats(table, Collections.singletonList("payload"));
        List<DataFileMeta> after = files(table, table.latestSnapshot().get());
        assertThat(after).hasSameSizeAs(before);
        assertThat(after)
                .allSatisfy(file -> assertThat(file.valueStatsCols()).doesNotContain("payload"));
        assertThat(read(table, new int[] {2, 3})).containsExactly(row("updated", "retained"));
    }

    @Test
    void testValidationAndEmptyTableDoNotCommit() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        dropStats(table, Collections.singletonList("payload"));
        assertThat(table.latestSnapshot()).isEmpty();
        write(table, row(1, 1, "payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        Set<String> metadataBefore = metadataNames(table);
        for (List<String> columns :
                Arrays.asList(
                        Collections.<String>emptyList(),
                        Collections.singletonList("missing"),
                        Collections.singletonList(""),
                        Collections.singletonList(" "))) {
            assertThatThrownBy(() -> dropStats(table, columns))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(table.latestSnapshot().get()).isEqualTo(before);
        assertThat(metadataNames(table)).isEqualTo(metadataBefore);
    }

    @Test
    void testPrimaryKeyTablesRejectStatsRemoval() throws Exception {
        FileStoreTable table = createTable("primary-key", true, false);
        write(table, row(1, 1, "payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        Set<String> metadataBefore = metadataNames(table);
        assertThatThrownBy(() -> dropStats(table, Collections.singletonList("payload")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only supported for append tables");
        assertThat(table.latestSnapshot().get()).isEqualTo(before);
        assertThat(metadataNames(table)).isEqualTo(metadataBefore);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testRewriteCleansUpWhenManifestListWriteFails(int failingWrite) throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        Set<String> metadataBefore = metadataNames(table);
        TraceableFileIO failingFileIO =
                new TraceableFileIO() {
                    private int listWrites;

                    @Override
                    public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                            throws IOException {
                        if (path.getName().startsWith(MANIFEST_LIST_PREFIX)
                                && ++listWrites == failingWrite) {
                            throw new IOException("Injected manifest list write failure");
                        }
                        return super.newOutputStream(path, overwrite);
                    }
                };
        FileStoreTable compactTable =
                FileStoreTableFactory.create(failingFileIO, table.location(), table.schema());

        assertThatThrownBy(() -> dropStats(compactTable, Collections.singletonList("payload")))
                .hasRootCauseMessage("Injected manifest list write failure");
        assertThat(table.latestSnapshot().get()).isEqualTo(before);
        assertThat(metadataNames(table)).isEqualTo(metadataBefore);
        assertThat(read(table)).containsExactly(row(1, 1, "payload", "retained"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRewritePublicationCleanup(boolean ambiguous) throws Exception {
        FileStoreTable table =
                createTable("append", true, false)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(), "1 B"));
        write(table, row(1, 1, "payload", "retained"));
        write(
                table.copy(Collections.singletonMap(CoreOptions.METADATA_STATS_MODE.key(), "none")),
                row(2, 2, "no stats", "retained"));
        Snapshot before = table.latestSnapshot().get();
        Set<String> metadataBefore = metadataNames(table);
        List<ManifestFileMeta> originalManifests =
                table.store().manifestListFactory().create().readDataManifests(before);
        assertThat(originalManifests).hasSize(2);
        SnapshotCommit publisher =
                new RenamingSnapshotCommit(table.snapshotManager(), Lock.empty()) {
                    private boolean firstAttempt = true;

                    @Override
                    protected boolean commitImpl(
                            String baseSnapshotUuid,
                            Snapshot snapshot,
                            String branch,
                            List<PartitionStatistics> statistics)
                            throws Exception {
                        if (firstAttempt) {
                            firstAttempt = false;
                            if (!ambiguous) {
                                return false;
                            }
                            assertThat(
                                            super.commitImpl(
                                                    baseSnapshotUuid, snapshot, branch, statistics))
                                    .isTrue();
                            throw new IOException("Lost publication response");
                        }
                        return super.commitImpl(baseSnapshotUuid, snapshot, branch, statistics);
                    }
                };
        FileStoreTable compactTable = withPublisher(table, publisher);

        if (ambiguous) {
            assertThatThrownBy(() -> dropStats(compactTable, Collections.singletonList("payload")))
                    .hasRootCauseMessage("Lost publication response");
        } else {
            dropStats(compactTable, Collections.singletonList("payload"));
        }

        Snapshot after = table.latestSnapshot().get();
        assertThat(after.id()).isEqualTo(before.id() + 1);
        List<ManifestFileMeta> currentManifests =
                table.store().manifestListFactory().create().readDataManifests(after);
        assertThat(currentManifests).hasSize(2).contains(originalManifests.get(1));
        Set<String> expectedMetadata = new HashSet<>(metadataBefore);
        expectedMetadata.add(after.baseManifestList());
        expectedMetadata.add(after.deltaManifestList());
        for (ManifestFileMeta manifest : currentManifests) {
            expectedMetadata.add(manifest.fileName());
            if (manifest.extraFiles() != null) {
                expectedMetadata.addAll(manifest.extraFiles());
            }
        }
        assertThat(metadataNames(table)).isEqualTo(expectedMetadata);
        assertThat(files(table, after))
                .hasSize(2)
                .allSatisfy(file -> assertThat(file.valueStatsCols()).doesNotContain("payload"));
    }

    private FileStoreTable withPublisher(FileStoreTable table, SnapshotCommit publisher) {
        CatalogEnvironment environment =
                new CatalogEnvironment(identifier(), null, null, null, null, null, false, false) {
                    @Override
                    public SnapshotCommit snapshotCommit(
                            SnapshotManager snapshotManager,
                            CoreOptions options,
                            String commitUser) {
                        return publisher;
                    }
                };
        return FileStoreTableFactory.create(
                table.fileIO(), table.location(), table.schema(), environment);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRowTrackingStatsAfterDataCompaction(boolean dense) throws Exception {
        createTable("append", dense, false);
        catalog.alterTable(
                identifier(),
                SchemaChange.setOption(CoreOptions.ROW_TRACKING_ENABLED.key(), "true"),
                false);
        FileStoreTable table = getTableDefault();
        RowType physicalType = SpecialFields.rowTypeWithRowTracking(table.rowType(), true, true);
        write(table, row(1, 1, "first payload", "retained"));
        write(table, row(2, 1, "second payload", "retained"));
        AppendCompactTask task =
                new AppendCompactTask(
                        new InternalRowSerializer(table.schema().logicalPartitionType())
                                .toBinaryRow(row(1)),
                        files(table, table.latestSnapshot().get()));
        BaseAppendFileStoreWrite write =
                (BaseAppendFileStoreWrite) table.store().newWrite(commitUser);
        write.withWriteType(physicalType);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(task.doCompact(table, write)));
        } finally {
            write.close();
        }
        List<DataFileMeta> compacted = files(table, table.latestSnapshot().get());
        assertThat(compacted).hasSize(1);
        DataFileMeta before = compacted.get(0);
        assertThat(before.writeCols())
                .containsExactly("id", "pt", "payload", "keep", "_ROW_ID", "_SEQUENCE_NUMBER");
        List<InternalRow> rowsBefore = read(new RowTrackingTable(table));
        dropStats(table, Collections.singletonList("payload"));
        DataFileMeta after = files(table, table.latestSnapshot().get()).get(0);
        assertThat(after.copyWithoutStats()).isEqualTo(before.copyWithoutStats());
        assertThat(after.valueStatsCols()).containsExactly("id", "pt", "keep");
        assertThat(
                        new SimpleStatsEvolution(physicalType, null, null)
                                .evolution(
                                        after.valueStats(),
                                        after.rowCount(),
                                        after.valueStatsCols())
                                .minValues()
                                .getString(3))
                .isEqualTo(BinaryString.fromString("retained"));
        assertThat(read(new RowTrackingTable(table)))
                .containsExactlyInAnyOrderElementsOf(rowsBefore);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRewriteFailureCleansNewManifests(boolean writing) throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "first", "retained"));
        write(table, row(2, 1, "second", "retained"));
        Snapshot before = table.latestSnapshot().get();
        Set<String> metadataBefore = metadataNames(table);
        List<ManifestFileMeta> manifests =
                table.store().manifestListFactory().create().readDataManifests(before);
        String failingManifest = manifests.get(1).fileName();
        TraceableFileIO fileIO =
                new TraceableFileIO() {
                    @Override
                    public org.apache.paimon.fs.SeekableInputStream newInputStream(Path path)
                            throws IOException {
                        if (!writing && path.getName().equals(failingManifest)) {
                            throw new IOException("Injected manifest failure");
                        }
                        return super.newInputStream(path);
                    }

                    @Override
                    public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                            throws IOException {
                        PositionOutputStream stream = super.newOutputStream(path, overwrite);
                        if (!writing || path.getName().startsWith(MANIFEST_LIST_PREFIX)) {
                            return stream;
                        }
                        return new org.apache.paimon.fs.PositionOutputStreamWrapper(stream) {
                            @Override
                            public void close() throws IOException {
                                super.close();
                                throw new IOException("Injected manifest failure");
                            }
                        };
                    }
                };
        FileStoreTable rewriteTable =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema());
        assertThatThrownBy(() -> dropStats(rewriteTable, Collections.singletonList("payload")))
                .hasRootCauseMessage("Injected manifest failure");
        assertThat(table.latestSnapshot().get()).isEqualTo(before);
        assertThat(metadataNames(table)).isEqualTo(metadataBefore);
    }

    @Test
    void testEmptyStatsWithoutColumnListDoNotCreateWriter() throws Exception {
        FileStoreTable table = createTable("data-evolution", true, false);
        BinaryRow partition =
                new InternalRowSerializer(table.schema().logicalPartitionType())
                        .toBinaryRow(row(1));
        DataFileMeta file =
                DataFileMeta.forAppend(
                        "data-0.vector",
                        100L,
                        1L,
                        SimpleStats.EMPTY_STATS,
                        0L,
                        0L,
                        table.schema().id(),
                        Collections.emptyList(),
                        null,
                        null,
                        null,
                        null,
                        0L,
                        Collections.singletonList("payload"));
        ManifestFile realManifest = table.store().manifestFileFactory().create();
        List<ManifestFileMeta> manifests =
                realManifest.write(
                        Collections.singletonList(
                                ManifestEntry.create(FileKind.ADD, partition, 0, 1, file)));
        ManifestFile manifestFile = spy(realManifest);
        ManifestStatsRewriter rewriter =
                new ManifestStatsRewriter(
                        table.schema(),
                        Collections.singletonList("payload"),
                        table.schemaManager()::schema);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThat(rewriter.rewrite(manifests, manifestFile, new java.util.ArrayList<>()))
                    .containsExactlyElementsOf(manifests);
        }
        verify(manifestFile, never()).createAvroWriter();
    }

    private Set<String> metadataNames(FileStoreTable table) throws Exception {
        return Arrays.stream(table.fileIO().listStatus(new Path(table.location(), "manifest")))
                .map(status -> status.getPath().getName())
                .collect(Collectors.toSet());
    }

    private static GenericRow row(Object... fields) {
        return GenericRow.of(
                Arrays.stream(fields)
                        .map(
                                value ->
                                        value instanceof String
                                                ? BinaryString.fromString((String) value)
                                                : value)
                        .toArray());
    }

    private FileStoreTable createTable(String mode, boolean dense, boolean sort) throws Exception {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .column("keep", DataTypes.STRING())
                        .partitionKeys("pt")
                        .option(CoreOptions.METADATA_STATS_MODE.key(), "full")
                        .option(CoreOptions.METADATA_STATS_DENSE_STORE.key(), String.valueOf(dense))
                        .option(CoreOptions.MANIFEST_SORT_ENABLED.key(), String.valueOf(sort))
                        .option(CoreOptions.WRITE_ONLY.key(), "true");
        if (mode.equals("primary-key")) {
            builder.primaryKey("id", "pt").option(CoreOptions.BUCKET.key(), "1");
        } else {
            builder.option(CoreOptions.BUCKET.key(), "-1");
        }
        if (mode.equals("data-evolution")) {
            builder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                    .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        }
        catalog.createTable(identifier(), builder.build(), false);
        return getTableDefault();
    }

    private FileStoreTable diff(FileStoreTable table, long before, long after) {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        options.put(CoreOptions.INCREMENTAL_BETWEEN.key(), before + "," + after);
        return table.copy(options);
    }

    private List<InternalRow> collect(
            FileStoreTable table, ReadBuilder builder, TableScan.Plan plan) throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        }
        return rows;
    }

    private int addedFileCount(TableScan.Plan plan) {
        return plan.splits().stream()
                .mapToInt(split -> ((IncrementalSplit) split).afterFiles().size())
                .sum();
    }

    private void dropStats(FileStoreTable table, List<String> columns) throws Exception {
        FileStoreTable confirmed =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DROP_COLUMN_STATS_READERS_UPGRADED.key(), "true"));
        try (BatchTableCommit commit = confirmed.newBatchWriteBuilder().newCommit()) {
            commit.dropColumnStats(columns);
        }
    }

    private List<DataFileMeta> files(FileStoreTable table, Snapshot snapshot) {
        return table.store().newScan().withSnapshot(snapshot).plan().files().stream()
                .map(ManifestEntry::file)
                .collect(Collectors.toList());
    }

    private SimpleStatsEvolution.Result stats(FileStoreTable table, DataFileMeta file) {
        RowType type =
                table.schemaManager()
                        .schema(file.schemaId())
                        .dataFileSchema(file.writeCols())
                        .logicalRowType();
        return new SimpleStatsEvolution(type, null, null)
                .evolution(file.valueStats(), file.rowCount(), file.valueStatsCols());
    }
}
