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
import org.apache.paimon.manifest.ManifestAvroWriter;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.manifest.ProjectedManifestEntry.Projection;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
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
import org.apache.paimon.table.system.RowTrackingTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests removing selected statistics without modifying files or historical snapshots. */
class CompactManifestDropStatsTest extends TableTestBase {

    @ParameterizedTest
    @CsvSource({
        "append,false,false",
        "append,true,true",
        "data-evolution,false,false",
        "data-evolution,true,true"
    })
    void testDropSelectedStats(String mode, boolean dense, boolean sort) throws Exception {
        FileStoreTable table = createTable(mode, dense, sort);
        write(table, row(1, 1, "payload", "retained"), row(2, 1, null, "retained"));
        Snapshot before = table.latestSnapshot().get();
        table.createTag("before", before.id());
        List<DataFileMeta> beforeFiles = files(table, before);
        assertThat(beforeFiles).hasSize(1);
        DataFileMeta beforeFile = beforeFiles.get(0);

        compact(table, Collections.singletonList("payload"));
        Snapshot after = table.latestSnapshot().get();
        assertThat(after.id()).isEqualTo(before.id() + 1);
        assertThat(after.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(after.totalRecordCount()).isEqualTo(before.totalRecordCount());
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

        // Repeating removal is safe; explicit manifest sorting may still create a snapshot.
        compact(table, Collections.singletonList("payload"));
        if (!sort) {
            assertThat(table.latestSnapshot().get().id()).isEqualTo(after.id());
        }
        assertThat(files(table, table.latestSnapshot().get()))
                .allSatisfy(file -> assertThat(file.valueStatsCols()).doesNotContain("payload"));
        write(table, row(3, 2, "new payload", "new retained"));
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
    void testDropStatsBeyondSortRewriteLimit(String mode) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(), "1 B");
        options.put(CoreOptions.MANIFEST_SORT_MAX_REWRITE_SIZE.key(), "1 B");
        FileStoreTable table = createTable(mode, true, true).copy(options);
        write(table, row(1, 1, "first payload", "retained"));
        write(table, row(2, 2, "second payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        List<ManifestFileMeta> manifests =
                table.store().manifestListFactory().create().readDataManifests(before);
        assertThat(manifests)
                .hasSize(2)
                .allSatisfy(meta -> assertThat(meta.fileSize()).isGreaterThan(1));

        // Ordinary cleanup may exceed the sort budget, but must preserve value stats.
        compact(table, Collections.emptyList());
        long snapshotBeforeDrop = table.latestSnapshot().get().id();
        assertThat(files(table, table.latestSnapshot().get()))
                .allSatisfy(file -> assertThat(file.valueStatsCols()).isNull());

        compact(table, Collections.singletonList("payload"));
        Snapshot after = table.latestSnapshot().get();
        assertThat(after.id()).isEqualTo(snapshotBeforeDrop + 1);
        assertThat(files(table, after))
                .hasSize(2)
                .allSatisfy(
                        file -> {
                            assertThat(file.valueStatsCols())
                                    .doesNotContain("payload")
                                    .contains("keep");
                            assertThat(stats(table, file).nullCounts().isNullAt(2)).isTrue();
                        });
        assertThat(read(table))
                .containsExactlyInAnyOrder(
                        row(1, 1, "first payload", "retained"),
                        row(2, 2, "second payload", "retained"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testStatsRemovalIsInvisibleToAppendSnapshotDiff(boolean dense) throws Exception {
        FileStoreTable table = createTable("append", dense, false);
        write(table, row(1, 1, "original", "retained"));
        long before = table.latestSnapshot().get().id();
        compact(table, Collections.singletonList("payload"));
        long rewritten = table.latestSnapshot().get().id();
        assertThat(rewritten).isGreaterThan(before);

        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        options.put(CoreOptions.INCREMENTAL_BETWEEN.key(), before + "," + rewritten);
        assertThat(read(table.copy(options))).isEmpty();

        GenericRow added = row(2, 1, "new", "retained");
        write(table, added);
        options.put(
                CoreOptions.INCREMENTAL_BETWEEN.key(),
                before + "," + table.latestSnapshot().get().id());
        assertThat(read(table.copy(options))).containsExactly(added);
    }

    @Test
    void testDroppingAllValueStatsPreservesPartitionStats() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        List<ManifestFileMeta> beforeManifests =
                table.store().manifestListFactory().create().readDataManifests(before);
        compact(table, table.schema().fieldNames());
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
        compact(table, Collections.singletonList("renamed"));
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
        compact(table, Collections.singletonList("payload"));
        List<DataFileMeta> after = files(table, table.latestSnapshot().get());
        assertThat(after).hasSameSizeAs(before);
        assertThat(after)
                .allSatisfy(file -> assertThat(file.valueStatsCols()).doesNotContain("payload"));
        assertThat(read(table, new int[] {2, 3})).containsExactly(row("updated", "retained"));
    }

    @Test
    void testInvalidColumnsAndDryRunDoNotCommit() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "payload", "retained"));
        long before = table.latestSnapshot().get().id();
        for (String column : Arrays.asList("missing", "", " ")) {
            assertThatThrownBy(() -> compact(table, Collections.singletonList(column)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(ManifestCompactDryRun.execute(table, Collections.singletonList("payload")))
                .contains("Value statistics to drop: [payload]");
        assertThat(table.latestSnapshot().get().id()).isEqualTo(before);
        assertThat(files(table, table.latestSnapshot().get()).get(0).valueStatsCols()).isNull();
    }

    @Test
    void testPrimaryKeyTablesRejectStatsRemoval() throws Exception {
        FileStoreTable table = createTable("primary-key", true, true);
        write(table, row(1, 1, "payload", "retained"));
        Snapshot before = table.latestSnapshot().get();
        Set<String> metadataBefore = metadataNames(table);
        List<String> columns = Collections.singletonList("payload");

        assertThatThrownBy(() -> compact(table, columns))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only supported for append tables");
        assertThatThrownBy(() -> ManifestCompactDryRun.execute(table, columns))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only supported for append tables");
        assertThat(table.latestSnapshot().get()).isEqualTo(before);
        assertThat(metadataNames(table)).isEqualTo(metadataBefore);

        assertThat(ManifestCompactDryRun.execute(table)).contains("Dry run:");
        compact(table, Collections.emptyList());
        assertThat(read(table)).containsExactly(row(1, 1, "payload", "retained"));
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

        assertThatThrownBy(() -> compact(compactTable, Collections.singletonList("payload")))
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
            assertThatThrownBy(() -> compact(compactTable, Collections.singletonList("payload")))
                    .hasRootCauseMessage("Lost publication response");
        } else {
            compact(compactTable, Collections.singletonList("payload"));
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
        List<DataFileMeta> compactedFiles =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        assertThat(compactedFiles).hasSize(1);
        DataFileMeta beforeFile = compactedFiles.get(0);
        assertThat(beforeFile.writeCols())
                .containsExactly("id", "pt", "payload", "keep", "_ROW_ID", "_SEQUENCE_NUMBER");
        SimpleStatsEvolution evolution = new SimpleStatsEvolution(physicalType, null, null);
        SimpleStatsEvolution.Result beforeStats =
                evolution.evolution(
                        beforeFile.valueStats(),
                        beforeFile.rowCount(),
                        beforeFile.valueStatsCols());
        List<InternalRow> rowsBefore = read(new RowTrackingTable(table));

        catalog.alterTable(identifier(), SchemaChange.renameColumn("payload", "renamed"), false);
        table = getTableDefault();
        compact(table, Collections.singletonList("renamed"));
        DataFileMeta afterFile = files(table, table.latestSnapshot().get()).get(0);
        assertThat(afterFile.copyWithoutStats()).isEqualTo(beforeFile.copyWithoutStats());
        assertThat(afterFile.valueStatsCols()).containsExactly("id", "pt", "keep");
        SimpleStatsEvolution.Result afterStats =
                evolution.evolution(
                        afterFile.valueStats(), afterFile.rowCount(), afterFile.valueStatsCols());
        assertThat(afterStats.minValues().isNullAt(2)).isTrue();
        assertThat(afterStats.maxValues().isNullAt(2)).isTrue();
        assertThat(afterStats.nullCounts().isNullAt(2)).isTrue();
        assertThat(afterStats.minValues().getString(3))
                .isEqualTo(beforeStats.minValues().getString(3));
        for (int index : new int[] {4, 5}) {
            assertThat(afterStats.minValues().isNullAt(index)).isTrue();
            assertThat(afterStats.maxValues().isNullAt(index)).isTrue();
            assertThat(afterStats.nullCounts().isNullAt(index)).isTrue();
        }
        assertThat(read(new RowTrackingTable(table)))
                .containsExactlyInAnyOrderElementsOf(rowsBefore);
        long snapshotId = table.latestSnapshot().get().id();
        compact(table, Collections.singletonList("renamed"));
        assertThat(table.latestSnapshot().get().id()).isEqualTo(snapshotId);
    }

    @Test
    void testRewriteFailureCleansNewManifests() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "payload", "retained"));
        ManifestFile realManifest = table.store().manifestFileFactory().create();
        String name =
                table.store()
                        .manifestListFactory()
                        .create()
                        .readDataManifests(table.latestSnapshot().get())
                        .get(0)
                        .fileName();
        List<ManifestEntry> entries = realManifest.read(name);
        ManifestFile manifestFile = mock(ManifestFile.class);
        ManifestFileMeta first = mock(ManifestFileMeta.class);
        ManifestFileMeta second = mock(ManifestFileMeta.class);
        ManifestFileMeta rewritten = mock(ManifestFileMeta.class);
        when(first.fileName()).thenReturn("first");
        when(second.fileName()).thenReturn("second");
        when(first.fileSize()).thenReturn(100L);
        when(second.fileSize()).thenReturn(100L);
        when(manifestFile.scan(eq("first"), any(Projection.class)))
                .thenAnswer(call -> realManifest.scan(name, call.getArgument(1)));
        when(manifestFile.scan(eq("second"), any(Projection.class)))
                .thenThrow(new RuntimeException("Injected read failure"));
        ManifestAvroWriter writer = mock(ManifestAvroWriter.class);
        when(manifestFile.createAvroWriter()).thenReturn(writer);
        when(writer.result()).thenReturn(Collections.singletonList(rewritten));
        Options options = Options.fromMap(table.options());
        options.set(CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(), "1 B");
        options.set(CoreOptions.MANIFEST_MERGE_OPTIMIZE_ENABLED, false);
        CoreOptions coreOptions = new CoreOptions(options);
        ManifestStatsRewriter rewriter =
                new ManifestStatsRewriter(
                        table.schema(),
                        Collections.singletonList("payload"),
                        table.schemaManager()::schema);
        assertThatThrownBy(
                        () ->
                                ManifestFileMerger.merge(
                                        Arrays.asList(first, second),
                                        manifestFile,
                                        table.schema().logicalPartitionType(),
                                        coreOptions,
                                        null,
                                        false,
                                        rewriter))
                .hasMessageContaining("Injected read failure");
        verify(manifestFile).delete(rewritten);
        verify(manifestFile, never()).delete(first);
        verify(manifestFile, never()).delete(second);
        assertThat(entries.get(0).file().valueStatsCols()).isNull();
    }

    @Test
    void testStreamingFailureAbortsWriter() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "payload", "retained"));
        ManifestFile realManifest = table.store().manifestFileFactory().create();
        ManifestFileMeta manifest =
                table.store()
                        .manifestListFactory()
                        .create()
                        .readDataManifests(table.latestSnapshot().get())
                        .get(0);
        ManifestFile manifestFile = mock(ManifestFile.class);
        ManifestAvroWriter writer = mock(ManifestAvroWriter.class);
        RuntimeException failure = new RuntimeException("Injected iteration failure");
        when(manifestFile.createAvroWriter()).thenReturn(writer);
        when(manifestFile.scan(eq(manifest.fileName()), any(Projection.class)))
                .thenAnswer(
                        call -> {
                            Projection projection = call.getArgument(1);
                            CloseableIterator<ProjectedManifestEntry> rows =
                                    realManifest.scan(manifest.fileName(), projection);
                            if (!projection
                                    .projectedType()
                                    .equals(ManifestEntry.MANIFEST_ROW_TYPE)) {
                                return rows;
                            }
                            return new CloseableIterator<ProjectedManifestEntry>() {
                                private boolean consumed;

                                @Override
                                public boolean hasNext() {
                                    if (consumed) {
                                        throw failure;
                                    }
                                    return rows.hasNext();
                                }

                                @Override
                                public ProjectedManifestEntry next() {
                                    consumed = true;
                                    return rows.next();
                                }

                                @Override
                                public void close() throws Exception {
                                    rows.close();
                                }
                            };
                        });
        ManifestStatsRewriter rewriter =
                new ManifestStatsRewriter(
                        table.schema(),
                        Collections.singletonList("payload"),
                        table.schemaManager()::schema);
        List<ManifestFileMeta> newFiles = new java.util.ArrayList<>();
        assertThatThrownBy(
                        () ->
                                rewriter.rewrite(
                                        Collections.singletonList(manifest),
                                        manifestFile,
                                        newFiles))
                .isSameAs(failure);
        verify(writer).abort(failure);
        assertThat(newFiles).isEmpty();
    }

    @Test
    void testUnchangedStatsDoNotCreateWriter() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "payload", "retained"));
        compact(table, Collections.singletonList("payload"));
        ManifestFile realManifest = table.store().manifestFileFactory().create();
        ManifestFileMeta manifest =
                table.store()
                        .manifestListFactory()
                        .create()
                        .readDataManifests(table.latestSnapshot().get())
                        .get(0);
        ManifestFile manifestFile = mock(ManifestFile.class);
        when(manifestFile.scan(eq(manifest.fileName()), any(Projection.class)))
                .thenAnswer(call -> realManifest.scan(manifest.fileName(), call.getArgument(1)));
        ManifestStatsRewriter rewriter =
                new ManifestStatsRewriter(
                        table.schema(),
                        Collections.singletonList("payload"),
                        table.schemaManager()::schema);
        assertThat(
                        rewriter.rewrite(
                                Collections.singletonList(manifest),
                                manifestFile,
                                new java.util.ArrayList<>()))
                .containsExactly(manifest);
        verify(manifestFile, never()).createAvroWriter();
    }

    @Test
    void testStatsProjectionIsReusedAcrossFiles() throws Exception {
        FileStoreTable table = createTable("append", false, false);
        write(table, row(1, 1, "first", "retained"));
        write(table, row(2, 1, "second", "retained"));
        compact(table, Collections.singletonList("keep"));
        List<DataFileMeta> files = files(table, table.latestSnapshot().get());
        assertThat(files).hasSize(2);
        assertThat(files.get(0).valueStatsCols()).contains("payload");
        assertThat(files.get(1).valueStatsCols()).isEqualTo(files.get(0).valueStatsCols());

        TableSchema schema = spy(table.schema());
        RowType fileType = spy(schema.logicalRowType());
        when(schema.logicalRowType()).thenReturn(fileType);
        ManifestStatsRewriter rewriter =
                new ManifestStatsRewriter(
                        schema, Collections.singletonList("payload"), id -> schema);
        for (DataFileMeta file : files) {
            assertThat(file.writeCols()).isNull();
            assertThat(rewriter.rewrite(file).valueStatsCols()).doesNotContain("payload");
        }
        verify(fileType).project(files.get(0).valueStatsCols());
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
        ManifestFile manifestFile = mock(ManifestFile.class);
        when(manifestFile.scan(eq(manifests.get(0).fileName()), any(Projection.class)))
                .thenAnswer(
                        call ->
                                realManifest.scan(
                                        manifests.get(0).fileName(), call.getArgument(1)));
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

    @Test
    void testIntermediateManifestsAreRemoved() throws Exception {
        FileStoreTable table = createTable("append", true, false);
        write(table, row(1, 1, "first payload", "retained"));
        write(table, row(2, 1, "second payload", "retained"));
        Set<String> expected = manifestNames(table);
        compact(table, Collections.singletonList("payload"));
        for (ManifestFileMeta manifest :
                table.store()
                        .manifestListFactory()
                        .create()
                        .readDataManifests(table.latestSnapshot().get())) {
            expected.add(manifest.fileName());
            if (manifest.extraFiles() != null) {
                expected.addAll(manifest.extraFiles());
            }
        }
        assertThat(manifestNames(table)).isEqualTo(expected);
        assertThat(read(table)).hasSize(2);
    }

    private Set<String> manifestNames(FileStoreTable table) throws Exception {
        return metadataNames(table).stream()
                .filter(name -> name.startsWith("manifest-") && !name.startsWith("manifest-list-"))
                .collect(Collectors.toSet());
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

    private void compact(FileStoreTable table, List<String> columns) throws Exception {
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests(columns);
        }
    }

    private List<DataFileMeta> files(FileStoreTable table, Snapshot snapshot) {
        ManifestFile manifest = table.store().manifestFileFactory().create();
        return table.store().manifestListFactory().create().readDataManifests(snapshot).stream()
                .flatMap(meta -> manifest.read(meta.fileName()).stream())
                .map(entry -> entry.file())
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
