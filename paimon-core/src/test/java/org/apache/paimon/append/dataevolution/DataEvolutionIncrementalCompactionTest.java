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

import org.apache.paimon.Changelog;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.LocalOrphanFilesClean;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.tag.TagRepacker;
import org.apache.paimon.tag.TagTimeExpire;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Behavioral tests for incremental normal-column compaction. */
public class DataEvolutionIncrementalCompactionTest extends TableTestBase {

    private static final int ROW_COUNT = 128;

    @Test
    public void testDroppedNestedLeafPreservesParentNullness() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("cold", DataTypes.STRING().notNull())
                        .column("x", DataTypes.INT())
                        .column(
                                "nest",
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "a", DataTypes.INT()),
                                        DataTypes.FIELD(1, "b", DataTypes.INT())))
                        .options(schemaDefault().options())
                        .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2")
                        .option(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = incrementalTable();
        Random random = new Random(42);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(
                        GenericRow.of(
                                i, coldValue(random), i, i % 2 == 0 ? null : GenericRow.of(i, i)));
            }
            commit.commit(write.prepareCommit());
        }
        writeNestedUpdate(table, "nest.b", i -> GenericRow.of(i + 100));
        update(table, "x", 200);
        catalog.alterTable(
                identifier(), SchemaChange.dropColumn(new String[] {"nest", "b"}), false);
        table = incrementalTable();
        List<InternalRow> expected = read(table);
        assertThat(expected)
                .allSatisfy(
                        row -> {
                            assertThat(row.isNullAt(3)).isFalse();
                            if (row.getInt(0) % 2 == 0) {
                                assertThat(row.getRow(3, 1).isNullAt(0)).isTrue();
                            } else {
                                assertThat(row.getRow(3, 1).getInt(0)).isEqualTo(row.getInt(0));
                            }
                        });
        DataEvolutionCompactTask task = plan(table);
        compact(table, task);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testDeepAddedLeafAllowsCompactionOfOlderWholeStruct() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("cold", DataTypes.STRING().notNull())
                        .column("x", DataTypes.INT())
                        .column(
                                "nest",
                                DataTypes.ROW(
                                        DataTypes.FIELD(
                                                0,
                                                "sub",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(1, "a", DataTypes.INT()))),
                                        DataTypes.FIELD(2, "kept", DataTypes.STRING())))
                        .options(schemaDefault().options())
                        .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2")
                        .option(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = incrementalTable();
        Random random = new Random(42);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                coldValue(random),
                                i,
                                GenericRow.of(
                                        GenericRow.of(i), BinaryString.fromString("kept_" + i))));
            }
            commit.commit(write.prepareCommit());
        }
        writeNestedUpdate(table, "nest.sub", i -> GenericRow.of(GenericRow.of(i + 100)));
        update(table, "x", 200);
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(
                        new String[] {"nest", "sub", "b"}, DataTypes.INT(), null, null),
                false);
        table = incrementalTable();
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        compact(table, task);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testProjectionReadsEachSchemaVersionOnce(boolean renameColumn) throws Exception {
        FileStoreTable table = writeVersions(true);
        if (renameColumn) {
            catalog.alterTable(identifier(), SchemaChange.renameColumn("b", "renamed_b"), false);
            table = incrementalTable();
            update(table, "c", 400);
        }
        DataEvolutionNormalCompactTask task = (DataEvolutionNormalCompactTask) plan(table);
        SchemaCountingFileIO fileIO = new SchemaCountingFileIO();
        FileStoreTable countingTable =
                new AppendOnlyFileStoreTable(
                        fileIO, table.location(), table.schema(), CatalogEnvironment.empty());
        assertThat(task.readWriteType(countingTable).getFieldNames())
                .containsExactly(renameColumn ? "renamed_b" : "b", "c");
        assertThat(fileIO.schemaReads)
                .isEqualTo(
                        (int)
                                task.compactBefore().stream()
                                        .map(DataFileMeta::schemaId)
                                        .distinct()
                                        .count());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWholeStructWithDottedNamesAfterAddedLeaf(boolean topLevelCollision)
            throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("cold", DataTypes.STRING().notNull())
                        .column("x", DataTypes.INT());
        if (topLevelCollision) {
            schema.column("nest.a", DataTypes.INT());
        }
        schema.column(
                        "nest",
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        0, topLevelCollision ? "a" : "a.b", DataTypes.INT()),
                                DataTypes.FIELD(1, "kept", DataTypes.STRING())))
                .options(schemaDefault().options())
                .option(CoreOptions.METADATA_STATS_MODE.key(), "none")
                .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2")
                .option(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key(), "true");
        catalog.createTable(identifier(), schema.build(), false);
        FileStoreTable table = incrementalTable();
        Random random = new Random(42);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                GenericRow nested = GenericRow.of(i, BinaryString.fromString("kept_" + i));
                write.write(
                        topLevelCollision
                                ? GenericRow.of(i, coldValue(random), i, i + 1000, nested)
                                : GenericRow.of(i, coldValue(random), i, nested));
            }
            commit.commit(write.prepareCommit());
        }
        writeNestedUpdate(
                table,
                "nest",
                i -> GenericRow.of(i + 100, BinaryString.fromString("updated_" + i)));
        update(table, "x", 200);
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(new String[] {"nest", "added"}, DataTypes.INT(), null, null),
                false);
        table = incrementalTable();
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        compact(table, task);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    private static class SchemaCountingFileIO extends TraceableFileIO {

        private static final long serialVersionUID = 1L;

        private int schemaReads;

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (path.getName().startsWith("schema-")) {
                schemaReads++;
            }
            return super.newInputStream(path);
        }
    }

    @Override
    public Schema schemaDefault() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("cold", DataTypes.STRING().notNull())
                .column("b", DataTypes.INT())
                .column("c", DataTypes.INT())
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "3")
                .option(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION.key(), "ignore")
                .build();
    }

    @Test
    public void testConcurrentUpdateWinsOverStagedCompaction() throws Exception {
        FileStoreTable table = writeVersions(true);
        DataEvolutionCompactTask task = plan(table);
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        List<CommitMessage> messages = new ArrayList<>();
        messages.add(task.doCompact(table, "staged-incremental-compact"));
        update(table, "b", 500);
        List<InternalRow> expected = read(table);
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot).prepare(messages));
        commit(table, messages);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(files(table)).hasSize(3);
    }

    @Test
    public void testRenameAndNewColumnDoNotChangeColumnProviders() throws Exception {
        writeVersions(true);
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn("b", "renamed_b"),
                        SchemaChange.addColumn("b", DataTypes.INT())),
                false);
        FileStoreTable table = incrementalTable();
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        compact(table, task);
        assertThat(task.compactAfter().get(0).writeCols()).containsExactly("renamed_b", "c");
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(read(table)).allSatisfy(row -> assertThat(row.isNullAt(4)).isTrue());
    }

    @Test
    public void testRetainedAnchorKeepsDeletionVector() throws Exception {
        FileStoreTable table = writeVersions(true);
        DataFileMeta anchor =
                files(table).stream()
                        .min(java.util.Comparator.comparingLong(DataFileMeta::maxSequenceNumber))
                        .get();
        deletePosition(table, anchor, 2);
        List<InternalRow> expected = read(table);
        assertThat(expected).hasSize(ROW_COUNT - 1);
        List<IndexManifestEntry> before = table.store().newIndexFileHandler().scanEntries();
        DataEvolutionCompactTask task = plan(table);
        compact(table, task);
        assertThat(files(table)).contains(anchor).hasSize(2);
        assertThat(task.compactAfter().get(0).rowCount()).isEqualTo(ROW_COUNT);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(table.store().newIndexFileHandler().scanEntries())
                .containsExactlyInAnyOrderElementsOf(before);
    }

    @Test
    public void testSpaceAmplificationFallsBackToFullCompaction() throws Exception {
        FileStoreTable table =
                writeVersions(true)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT.key(),
                                        "0"));
        List<DataFileMeta> input = files(table);
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).containsExactlyInAnyOrderElementsOf(input);
        compact(table, task);
        assertThat(files(table)).hasSize(1);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testDifferentColumnsDoNotCountAsRedundantSpace() throws Exception {
        FileStoreTable table =
                writeBase(true)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT.key(),
                                        "0"));
        update(table, "b", 100);
        update(table, "c", 200);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).hasSize(2);
        List<InternalRow> expected = read(table);
        compact(table, task);
        assertThat(files(table)).hasSize(2);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testPartialTaskKeepsItsRangeWhenExecutionOptionsChange() throws Exception {
        FileStoreTable table = writeVersions(true);
        DataEvolutionCompactTask task = plan(table);
        List<InternalRow> expected = read(table);
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.TARGET_FILE_SIZE.key(), "1 b");
        options.put(CoreOptions.TARGET_FILE_ROW_NUM.key(), "1");
        options.put(CoreOptions.DATA_EVOLUTION_COMPACTION_SPLIT_LARGE_FILES.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_COMPACTION_INCREMENTAL_ENABLED.key(), "false");
        compact(table.copy(options), task);
        assertThat(task.compactAfter()).hasSize(1);
        assertThat(task.compactAfter().get(0).rowCount()).isEqualTo(ROW_COUNT);
        assertThat(files(table)).hasSize(2);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testDroppedColumnPrefixUsesFullCompaction() throws Exception {
        writeVersions(true);
        catalog.alterTable(
                identifier(),
                Arrays.asList(SchemaChange.dropColumn("b"), SchemaChange.dropColumn("c")),
                false);
        FileStoreTable table = incrementalTable();
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).hasSize(4);
        compact(table, task);
        assertThat(files(table)).hasSize(1);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPartitionedCompactionRetainsDedicatedFiles(boolean splitLargeFiles)
            throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("p", DataTypes.STRING())
                        .column("id", DataTypes.INT().notNull())
                        .column("cold", DataTypes.STRING().notNull())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .column("blob", DataTypes.BLOB())
                        .partitionKeys("p")
                        .options(schemaDefault().options())
                        .build(),
                false);
        FileStoreTable table = incrementalTable();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        Random random = new Random(42);
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString("p0"),
                                i,
                                coldValue(random),
                                i,
                                i,
                                new BlobData(new byte[] {(byte) i})));
            }
            commit.commit(write.prepareCommit());
        }
        List<DataFileMeta> original = files(table);
        assertThat(original).hasSize(2);
        update(table, "b", 100);
        update(table, "c", 200);
        update(table, "b", 300);
        if (splitLargeFiles) {
            Map<String, String> options = new HashMap<>();
            options.put(CoreOptions.DATA_EVOLUTION_COMPACTION_SPLIT_LARGE_FILES.key(), "true");
            options.put(CoreOptions.TARGET_FILE_SIZE.key(), "1 kb");
            table = table.copy(options);
        }
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).hasSize(3).doesNotContainAnyElementsOf(original);
        compact(table, task);
        assertThat(files(table)).hasSize(3).containsAll(original);
        assertThat(task.compactAfter().get(0).writeCols())
                .contains("b", "c")
                .doesNotContain("id", "cold", "blob");
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testAdjacentVersionGroupsRemainIndependent() throws Exception {
        FileStoreTable table = writeBase(true);
        appendBase(table);
        List<DataFileMeta> bases = files(table);
        for (long firstRowId : new long[] {0L, ROW_COUNT}) {
            update(table, "b", 100, firstRowId);
            update(table, "c", 200, firstRowId);
            update(table, "b", 300, firstRowId);
        }
        List<InternalRow> expected = read(table);
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        List<DataEvolutionCompactTask> tasks =
                new DataEvolutionCompactCoordinator(table, false, false, snapshot).plan();
        assertThat(tasks).hasSize(2);
        List<CommitMessage> messages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            assertThat(task.compactBefore()).hasSize(3).doesNotContainAnyElementsOf(bases);
            messages.add(task.doCompact(table, "adjacent-incremental-compact"));
            assertThat(task.compactAfter()).hasSize(1);
            assertThat(task.compactAfter().get(0).rowCount()).isEqualTo(ROW_COUNT);
        }
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot).prepare(messages));
        commit(table, messages);
        assertThat(files(table)).hasSize(4).containsAll(bases);
        assertThat(read(table))
                .hasSize(2 * ROW_COUNT)
                .containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "data-evolution.compaction.split-large-files",
                "data-evolution.nested-field.enabled"
            })
    public void testIncrementalSelectionWithNestedAndSplitOptions(String option) throws Exception {
        FileStoreTable table = writeVersions(true).copy(Collections.singletonMap(option, "true"));
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).hasSize(3);
        compact(table, task);
        assertThat(files(table)).hasSize(2);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testOversizedBaseSplitsAllVersionsBelowFileCountThreshold(boolean updateColumns)
            throws Exception {
        FileStoreTable table = updateColumns ? writeVersions(true) : writeBase(true);
        DataFileMeta anchor =
                files(table).stream()
                        .min(java.util.Comparator.comparingLong(DataFileMeta::maxSequenceNumber))
                        .get();
        deletePosition(table, anchor, 2);
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.DATA_EVOLUTION_COMPACTION_SPLIT_LARGE_FILES.key(), "true");
        options.put(CoreOptions.TARGET_FILE_SIZE.key(), "1 kb");
        options.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "10");
        table = table.copy(options);
        List<DataFileMeta> input = files(table);
        List<InternalRow> expected = read(table);
        assertThat(expected).hasSize(ROW_COUNT - 1);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).containsExactlyInAnyOrderElementsOf(input);
        compact(table, task);
        assertThat(task.compactAfter().size()).isGreaterThan(1);
        assertThat(files(table)).doesNotContainAnyElementsOf(input);
        assertThat(task.compactAfter().stream().mapToLong(DataFileMeta::rowCount).sum())
                .isEqualTo(ROW_COUNT);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNestedLeafProjectionPreservesRetainedSiblings(boolean splitLargeFiles)
            throws Exception {
        FileStoreTable table = writeNestedVersions();
        Map<String, String> options = new HashMap<>();
        options.put(
                CoreOptions.DATA_EVOLUTION_COMPACTION_SPLIT_LARGE_FILES.key(),
                String.valueOf(splitLargeFiles));
        options.put(CoreOptions.COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT.key(), "0");
        table = table.copy(options);
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).hasSize(2);
        compact(table, task);
        assertThat(task.compactAfter().get(0).writeCols()).containsExactly("nest.a", "nest.b");
        assertThat(files(table)).hasSize(2);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
        // Both update files have a null parent for row 0. The retained sibling keeps the
        // logical struct non-null even when a query projects only an updated leaf.
        RowType projection = table.rowType().projectByPaths(Collections.singletonList("nest.a"));
        int[] projectedRows = {0};
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(projection);
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        assertThat(row.isNullAt(0)).isFalse();
                        int position = projectedRows[0]++;
                        InternalRow nested = row.getRow(0, 1);
                        if (position < 2) {
                            assertThat(nested.isNullAt(0)).isTrue();
                        } else {
                            assertThat(nested.getInt(0)).isEqualTo(position + 100);
                        }
                    });
        }
        assertThat(projectedRows[0]).isEqualTo(ROW_COUNT);
    }

    @Test
    public void testNestedRenameAndSameNameNewLeafKeepFieldIds() throws Exception {
        writeNestedVersions();
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn(new String[] {"nest", "a"}, "renamed_a"),
                        SchemaChange.addColumn(
                                new String[] {"nest", "a"}, DataTypes.INT(), null, null)),
                false);
        FileStoreTable table = incrementalTable();
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).hasSize(2);
        compact(table, task);
        assertThat(task.compactAfter().get(0).writeCols())
                .containsExactly("nest.renamed_a", "nest.b");
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(read(table))
                .allSatisfy(row -> assertThat(row.getRow(2, 4).isNullAt(3)).isTrue());
    }

    @Test
    public void testNestedVersionsSplitTogetherWithOversizedBase() throws Exception {
        FileStoreTable table = writeNestedVersions();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.DATA_EVOLUTION_COMPACTION_SPLIT_LARGE_FILES.key(), "true");
        options.put(CoreOptions.TARGET_FILE_SIZE.key(), "16 kb");
        options.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "10");
        table = table.copy(options);
        List<DataFileMeta> input = files(table);
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).containsExactlyInAnyOrderElementsOf(input);
        compact(table, task);
        assertThat(task.compactAfter().size()).isGreaterThan(1);
        assertThat(files(table)).doesNotContainAnyElementsOf(input);
        assertThat(read(table)).hasSize(ROW_COUNT).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testNestedCollectionColumnGroupsStayWhole() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("cold", DataTypes.STRING().notNull())
                        .column(
                                "nest",
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "a", DataTypes.INT()),
                                        DataTypes.FIELD(1, "kept", DataTypes.STRING()),
                                        DataTypes.FIELD(
                                                2,
                                                "payload",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                3,
                                                                "values",
                                                                DataTypes.ARRAY(DataTypes.INT())),
                                                        DataTypes.FIELD(
                                                                4,
                                                                "labels",
                                                                DataTypes.MAP(
                                                                        DataTypes.STRING(),
                                                                        DataTypes.INT()))))))
                        .options(schemaDefault().options())
                        .option(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = incrementalTable();
        Random random = new Random(42);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                coldValue(random),
                                GenericRow.of(i, BinaryString.fromString("kept_" + i), null)));
            }
            commit.commit(write.prepareCommit());
        }
        writeNestedUpdate(
                table,
                "nest.payload",
                i ->
                        GenericRow.of(
                                GenericRow.of(
                                        new GenericArray(new int[] {i + 100}),
                                        new GenericMap(
                                                Collections.singletonMap(
                                                        BinaryString.fromString("new"),
                                                        i + 200)))));
        writeNestedUpdate(table, "nest.a", i -> GenericRow.of(i + 300));
        table =
                table.copy(
                        Collections.singletonMap(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2"));
        List<InternalRow> expected = read(table);
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.compactBefore()).hasSize(2);
        compact(table, task);
        assertThat(task.compactAfter().get(0).writeCols())
                .containsExactly("nest.a", "nest.payload");
        assertThat(files(table)).hasSize(2);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    private FileStoreTable writeNestedVersions() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("cold", DataTypes.STRING().notNull())
                        .column(
                                "nest",
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "a", DataTypes.INT()),
                                        DataTypes.FIELD(1, "b", DataTypes.INT()),
                                        DataTypes.FIELD(2, "kept", DataTypes.STRING())))
                        .options(schemaDefault().options())
                        .option(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = incrementalTable();
        Random random = new Random(42);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                coldValue(random),
                                GenericRow.of(i, i, BinaryString.fromString("kept_" + i))));
            }
            commit.commit(write.prepareCommit());
        }
        for (String path : Arrays.asList("nest.a", "nest.b")) {
            writeNestedUpdate(
                    table, path, i -> i == 0 ? null : GenericRow.of(i == 1 ? null : i + 100));
        }
        return table;
    }

    private void writeNestedUpdate(
            FileStoreTable table, String path, IntFunction<InternalRow> values) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(
                                        table.rowType()
                                                .projectByPaths(Collections.singletonList(path)));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(GenericRow.of(values.apply(i)));
            }
            List<CommitMessage> messages = write.prepareCommit();
            for (CommitMessage message : messages) {
                ((CommitMessageImpl) message)
                        .newFilesIncrement()
                        .newFiles()
                        .replaceAll(file -> file.assignFirstRowId(0L));
            }
            commit.commit(messages);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRetainBaseAndCompactLatestColumns(boolean incremental) throws Exception {
        FileStoreTable table = writeVersions(incremental);
        List<DataFileMeta> input = files(table);
        DataFileMeta base =
                input.stream()
                        .min(java.util.Comparator.comparingLong(DataFileMeta::maxSequenceNumber))
                        .get();
        List<InternalRow> expected = read(table);
        long historicalSnapshot = table.snapshotManager().latestSnapshotId();
        DataEvolutionCompactTask task = plan(table);
        assertThat(task.type()).isEqualTo(DataEvolutionCompactTask.TaskType.NORMAL);
        assertThat(((DataEvolutionNormalCompactTask) task).partialRewrite()).isEqualTo(incremental);
        if (incremental) {
            assertThat(task.compactBefore()).hasSize(3).doesNotContain(base);
            assertThat(task.compactBefore().stream().mapToLong(DataFileMeta::fileSize).sum())
                    .isLessThan(base.fileSize());
        } else {
            assertThat(task.compactBefore()).containsExactlyInAnyOrderElementsOf(input);
        }

        compact(table, task);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(
                        read(
                                table.copy(
                                        Collections.singletonMap(
                                                CoreOptions.SCAN_SNAPSHOT_ID.key(),
                                                String.valueOf(historicalSnapshot)))))
                .containsExactlyInAnyOrderElementsOf(expected);
        assertThat(task.compactAfter()).hasSize(1);
        DataFileMeta output = task.compactAfter().get(0);
        assertThat(output.nonNullRowIdRange()).isEqualTo(base.nonNullRowIdRange());
        if (incremental) {
            assertThat(files(table)).contains(base).hasSize(2);
            assertThat(output.writeCols()).containsExactly("b", "c");
            assertThat(output.writeColsSequences())
                    .containsExactly(output.maxSequenceNumber(), output.maxSequenceNumber() - 1);
            assertThat(
                            new DataEvolutionCompactCoordinator(
                                            table,
                                            false,
                                            false,
                                            table.snapshotManager().latestSnapshot())
                                    .plan())
                    .isEmpty();
        } else {
            assertThat(files(table)).containsExactly(output);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRollbackAfterRepack(boolean repack) throws Exception {
        FileStoreTable table = writeBase(false);
        update(table, "b", 100);
        table.createTag("A");
        List<InternalRow> expected = read(table);
        update(table, "b", 200);
        update(table, "c", 300);
        table.createTag("B");
        compactAndExpire(table);
        if (repack) {
            new TagRepacker(reopen(table)).repack(null, false);
        }

        try (TableCommitImpl commit = table.newCommit("rollback")) {
            assertThat(commit.rollbackToAsLatest(table.tagManager().getOrThrow("A"))).isTrue();
        }
        update(table, "b", 400);
        update(table, "c", 500);
        compactAndExpire(table);
        assertThat(read(reopen(table).copy(Collections.singletonMap("scan.tag-name", "A"))))
                .containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testManifestAfterRepack(boolean repack) throws Exception {
        FileStoreTable table = writeBase(false);
        update(table, "b", 100);
        table.createTag("A");
        List<InternalRow> expected = read(table);
        update(table, "b", 200);
        update(table, "c", 300);
        table.createTag("B");
        update(table, "c", 400);
        table.createTag("C");
        compactAndExpire(table);
        if (repack) {
            new TagRepacker(reopen(table)).repack("B", false);
        }

        table.rollbackTo("C");
        // Leave B as the nearest preceding tag when the restored snapshot expires.
        table.deleteTag("C");
        table = reopen(table);
        update(table, "b", 500);
        compactAndExpire(table);
        assertThat(read(reopen(table).copy(Collections.singletonMap("scan.tag-name", "A"))))
                .containsExactlyInAnyOrderElementsOf(expected);
    }

    private void compactAndExpire(FileStoreTable table) throws Exception {
        compact(table, plan(table));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
        expireOldSnapshots(table);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNoTtlAfterRepack(boolean dryRun) throws Exception {
        FileStoreTable main = writeBase(false);
        main.createTag("base");
        main.createBranch("dev", "base");
        FileStoreTable dev = main.switchToBranch("dev");
        update(dev, "b", 100);
        update(dev, "c", 200);
        update(dev, "b", 300);
        dev.createTag("release");
        update(dev, "c", 400);
        compactAndExpire(dev);
        Path path = dev.tagManager().tagPath("release");
        Files.setLastModifiedTime(
                Paths.get(path.toUri().getPath()),
                FileTime.from(Instant.parse("2020-01-01T00:00:00Z")));
        assertThat(new TagRepacker(dev).repack("release", dryRun)).isOne();
        main.branchManager().fastForward("dev");
        FileStoreTable published = reopen(main);
        assertThat(published.tagManager().tagExists("release")).isTrue();
        assertThat(
                        TagTimeExpire.create(
                                        published.snapshotManager(),
                                        published.tagManager(),
                                        Collections.emptyList())
                                .withOlderThanTime(LocalDateTime.of(2021, 1, 1, 0, 0))
                                .expire())
                .isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"tag", "branch-tag", "snapshot", "changelog"})
    public void testMissingRepackReference(String kind) throws Exception {
        FileStoreTable table = writeBase(false);
        table.createTag("A");
        table.createBranch("dev", "A");
        FileStoreTable dev = table.switchToBranch("dev");
        Snapshot snapshot = dev.snapshotManager().latestSnapshot();
        dev.changelogManager().commitChangelog(new Changelog(snapshot), snapshot.id());
        update(table, "b", 100);
        update(table, "c", 200);
        update(table, "b", 300);
        table.createTag("B");
        update(table, "c", 400);
        compactAndExpire(table);
        assertThat(new TagRepacker(table).repack("B", true)).isOne();

        Map<String, Path> paths = new HashMap<>();
        paths.put("tag", table.tagManager().tagPath("A"));
        paths.put("branch-tag", dev.tagManager().tagPath("A"));
        paths.put("snapshot", dev.snapshotManager().snapshotPath(snapshot.id()));
        paths.put("changelog", dev.changelogManager().longLivedChangelogPath(snapshot.id()));
        Path target = table.tagManager().tagPath("B");
        String original = table.fileIO().readFileUtf8(target);
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.toUri().getPath().equals(paths.get(kind).toUri().getPath())) {
                            throw new FileNotFoundException("Missing reference");
                        }
                        return super.newInputStream(path);
                    }
                };
        TagRepacker repacker = new TagRepacker(FileStoreTableFactory.create(io, table.location()));
        assertThatThrownBy(() -> repacker.repack("B", false))
                .hasStackTraceContaining("Missing reference");
        assertThat(table.fileIO().readFileUtf8(target)).isEqualTo(original);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testRepackAfterBranchManifestCompaction(boolean dryRun) throws Exception {
        FileStoreTable table = writeBase(false);
        update(table, "b", 100);
        table.createTag("A");
        table.createBranch("dev", "A");
        List<InternalRow> expected = read(table);

        update(table, "b", 200);
        update(table, "c", 300);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
        table.createTag("B");
        update(table, "c", 400);
        expireOldSnapshots(table);
        table.deleteTag("A");
        assertThat(read(reopen(table).switchToBranch("dev")))
                .containsExactlyInAnyOrderElementsOf(expected);

        long removable = new TagRepacker(reopen(table)).repack("B", dryRun);
        compactAndExpire(table);
        assertThat(read(reopen(table).switchToBranch("dev")))
                .containsExactlyInAnyOrderElementsOf(expected);
        assertThat(removable).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testRepackSkipsSharedBranchManifests(boolean keepTag) throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("release");
        table.createBranch("dev", "release");
        FileStoreTable dev = table.switchToBranch("dev");
        List<InternalRow> expected = read(table);
        if (keepTag) {
            update(dev, "c", 500);
            compactAndExpire(dev);
            dev = dev.copy(Collections.singletonMap("scan.tag-name", "release"));
        } else {
            dev.deleteTag("release");
        }
        update(table, "c", 400);
        expireOldSnapshots(table);

        TagRepacker repacker = new TagRepacker(reopen(table));
        assertThat(repacker.repack(null, true)).isZero();
        assertThat(repacker.repack("release", false)).isZero();
        compactAndExpire(table);
        assertThat(read(dev)).containsExactlyInAnyOrderElementsOf(expected);

        table.branchManager().dropBranch("dev");
        table.createBranch("unrelated");
        assertThat(repacker.repack(null, false)).isOne();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testBranchCreatedAfterRepack(boolean dryRun) throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("B");
        try (TableCommitImpl commit = table.newCommit("empty")) {
            commit.ignoreEmptyCommit(false).commit(1L, Collections.emptyList());
        }
        table.createTag("C");
        update(table, "c", 400);
        expireOldSnapshots(table);
        long removable = new TagRepacker(reopen(table)).repack("B", dryRun);
        table.createBranch("dev", "C");
        table.deleteTag("C");
        List<InternalRow> old = read(reopen(table).switchToBranch("dev"));
        compactAndExpire(table);
        assertThat(read(reopen(table).switchToBranch("dev")))
                .containsExactlyInAnyOrderElementsOf(old);
        assertThat(removable).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testRetainedBranchChangelogAfterRepack(boolean dryRun) throws Exception {
        FileStoreTable table = writeBase(false);
        update(table, "b", 100);
        table.createTag("A");
        long id = table.tagManager().getOrThrow("A").id();
        table.createBranch("dev", "A");
        FileStoreTable dev = table.switchToBranch("dev");
        update(dev, "c", 500);
        update(dev, "b", 600);
        compact(dev, plan(dev));
        try (BatchTableCommit commit = dev.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
        dev.newExpireSnapshots()
                .config(
                        ExpireConfig.builder()
                                .snapshotRetainMin(1)
                                .snapshotRetainMax(1)
                                .changelogRetainMax(100)
                                .build())
                .expire();
        dev.deleteTag("A");
        update(table, "b", 200);
        update(table, "c", 300);
        table.createTag("B");
        update(table, "c", 400);
        expireOldSnapshots(table);
        table.deleteTag("A");
        long removable = new TagRepacker(reopen(table)).repack("B", dryRun);
        checkRestore(table, id);
        compactAndExpire(table);
        checkRestore(table, id);
        assertThat(removable).isZero();
    }

    private void checkRestore(FileStoreTable table, long id) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("snapshot.num-retained.min", "1");
        options.put("snapshot.num-retained.max", "1");
        options.put("changelog.num-retained.max", "100");
        StreamTableScan scan =
                reopen(table).switchToBranch("dev").copy(options).newReadBuilder().newStreamScan();
        scan.restore(id);
        assertThat(scan.plan().splits()).isNotEmpty();
    }

    @Test
    public void testFailedMarkerWrite() throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("release");
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public void writeFile(Path path, String content, boolean overwrite)
                            throws IOException {
                        super.writeFile(path, content, overwrite);
                        if (path.getName().startsWith("repack-")) {
                            throw new IOException("marker close failed");
                        }
                    }
                };
        FileStoreTable failing = FileStoreTableFactory.create(io, table.location());
        assertThatThrownBy(() -> new TagRepacker(failing).repack(null, false))
                .hasMessageContaining("marker close failed");
        table.createBranch("dev", "release");
        assertThat(new TagRepacker(table).repack(null, false)).isZero();
    }

    @Test
    public void testBranchCreationDuringRepack() throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("release");
        update(table, "c", 400);
        compactAndExpire(table);
        Path path = table.tagManager().tagPath("release");
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public void overwriteFileUtf8(Path target, String content) throws IOException {
                        if (target.equals(path)) {
                            CompletableFuture<Void> create =
                                    CompletableFuture.runAsync(
                                            () -> table.createBranch("dev", "release"));
                            assertThatThrownBy(create::join)
                                    .hasRootCauseInstanceOf(IllegalStateException.class)
                                    .hasMessageContaining("repack");
                        }
                        super.overwriteFileUtf8(target, content);
                    }
                };
        FileStoreTable other = FileStoreTableFactory.create(io, table.location());
        assertThat(new TagRepacker(other).repack(null, false)).isOne();
        table.createBranch("dev", "release");
        assertThat(read(table.switchToBranch("dev"))).hasSize(ROW_COUNT);
    }

    @Test
    public void testRepackDuringBranchCreation() throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("release");
        update(table, "c", 400);
        expireOldSnapshots(table);
        Path path = table.tagManager().tagPath("release");
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public void copyFile(Path source, Path target, boolean overwrite)
                            throws IOException {
                        if (source.equals(path)) {
                            assertThatThrownBy(() -> new TagRepacker(table).repack(null, false))
                                    .hasMessageContaining("branch");
                        }
                        super.copyFile(source, target, overwrite);
                    }
                };
        FileStoreTable other = FileStoreTableFactory.create(io, table.location());
        other.createBranch("dev", "release");
        assertThat(new TagRepacker(table).repack(null, false)).isZero();
    }

    @Test
    public void testRepackExpiredTag() throws Exception {
        FileStoreTable table = writeVersions(false);
        List<InternalRow> expected = read(table);
        table.createTag("release", Duration.ofDays(7));
        Tag before = table.tagManager().getOrThrow("release");
        TagRepacker repacker = new TagRepacker(table);
        assertThat(repacker.repack(null, false)).isZero();

        update(table, "c", 400);
        compact(table, plan(table));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
        List<InternalRow> current = read(table);
        expireOldSnapshots(table);
        assertThat(table.snapshotManager().snapshotExists(before.id())).isFalse();
        assertThat(repacker.repack("other", false)).isZero();
        assertThat(repacker.repack("release", true)).isEqualTo(1);
        assertThat(table.tagManager().getOrThrow("release").toJson()).isEqualTo(before.toJson());
        assertThat(
                        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000, true)
                                .clean()
                                .getDeletedFilesPath())
                .filteredOn(path -> path.getName().endsWith(".parquet"))
                .isEmpty();
        assertThat(repacker.repack("release", false)).isEqualTo(1);
        Tag after = table.tagManager().getOrThrow("release");
        assertThat(after.id()).isEqualTo(before.id());
        assertThat(after.totalRecordCount()).isEqualTo(before.totalRecordCount() - ROW_COUNT);
        assertThat(after.deltaRecordCount()).isEqualTo(before.deltaRecordCount());
        assertThat(after.baseManifestList()).isNotEqualTo(before.baseManifestList());
        assertThat(after.deltaManifestList()).isEqualTo(before.deltaManifestList());
        assertThat(after.getTagCreateTime()).isEqualTo(before.getTagCreateTime());
        assertThat(after.getTagTimeRetained()).isEqualTo(before.getTagTimeRetained());
        FileStoreTable tagged = table.copy(Collections.singletonMap("scan.tag-name", "release"));
        assertThat(read(tagged)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(current);
        assertThat(
                        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000)
                                .clean()
                                .getDeletedFilesPath())
                .filteredOn(path -> path.getName().endsWith(".parquet"))
                .hasSize(1);
        assertThat(read(tagged)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(current);
        assertThat(repacker.repack(null, false)).isZero();
        table.rollbackTo("release");
        assertThat(table.snapshotManager().latestSnapshot().totalRecordCount())
                .isEqualTo(3L * ROW_COUNT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "current", "alias"})
    public void testIneligibleTagSkipsManifests(String tag) throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("older");
        update(table, "c", 400);
        table.createTag("first");
        table.createTag("alias");
        update(table, "c", 500);
        table.createTag("current");
        expireOldSnapshots(table);

        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        assertThat(path.getName()).doesNotStartWith("manifest-");
                        return super.newInputStream(path);
                    }
                };
        TagRepacker repacker = new TagRepacker(FileStoreTableFactory.create(io, table.location()));
        assertThat(repacker.repack(tag, true)).isZero();
    }

    @Test
    public void testRepackRequiresExclusiveFile() throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("first");
        update(table, "c", 400);
        expireOldSnapshots(table);
        TagRepacker repacker = new TagRepacker(table);
        // Still referenced by the live snapshot.
        assertThat(repacker.repack("first", true)).isZero();
        table.createTag("second");
        compactAndExpire(table);
        // Both tags could independently discard the same update.
        assertThat(repacker.repack(null, true)).isZero();
        assertThat(repacker.repack(null, false)).isZero();
        table.deleteTag("second");
        assertThat(repacker.repack("first", true)).isOne();
        assertThat(repacker.repack("first", false)).isOne();
    }

    @Test
    public void testRepackSkipsAliases() throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("first");
        table.createTag("second");
        update(table, "c", 400);
        compactAndExpire(table);
        TagRepacker repacker = new TagRepacker(table);
        assertThat(repacker.repack(null, false)).isZero();
        table.deleteTag("second");
        assertThat(repacker.repack(null, true)).isEqualTo(1);
    }

    @Test
    public void testFailedTagOverwriteKeepsOriginal() throws Exception {
        FileStoreTable table = writeVersions(false);
        table.createTag("release");
        update(table, "c", 400);
        compactAndExpire(table);
        Path path = table.tagManager().tagPath("release");
        String before = table.fileIO().readFileUtf8(path);
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public void overwriteFileUtf8(Path target, String content) throws IOException {
                        if (target.equals(path)) {
                            throw new IOException("Failed to overwrite tag");
                        }
                        super.overwriteFileUtf8(target, content);
                    }
                };
        FileStoreTable failing = FileStoreTableFactory.create(io, table.location());
        assertThatThrownBy(() -> new TagRepacker(failing).repack(null, false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to overwrite tag");
        assertThat(io.readFileUtf8(path)).isEqualTo(before);
        assertThat(io.listStatus(path.getParent())).hasSize(1);
        assertThat(new TagRepacker(reopen(table)).repack(null, false)).isOne();
    }

    @Test
    public void testRepackPreservesSharedReferencesDuringExpiration() throws Exception {
        FileStoreTable table = writeBase(false);
        update(table, "b", 100);
        table.createTag("older");
        List<InternalRow> older = read(table);
        update(table, "b", 200);
        update(table, "c", 300);
        table.createTag("newer");
        update(table, "c", 400);
        expireOldSnapshots(table);

        // The old b file is obsolete for newer, but still shared by older and the first snapshot.
        TagRepacker repacker = new TagRepacker(reopen(table));
        assertThat(repacker.repack("newer", true)).isZero();
        assertThat(repacker.repack("newer", false)).isZero();
        compact(table, plan(table));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
        expireOldSnapshots(table);
        // Rolling back to older may reintroduce its files after the branch has compacted.
        assertThat(repacker.repack("newer", false)).isZero();
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        assertThat(read(reopen(table).copy(Collections.singletonMap("scan.tag-name", "older"))))
                .containsExactlyInAnyOrderElementsOf(older);
        table.deleteTag("older");
        assertThat(repacker.repack("newer", false)).isOne();
    }

    @ParameterizedTest
    @ValueSource(longs = {7, 42, 20261227})
    public void testRandomizedTagHistory(long seed) throws Exception {
        Random random = new Random(seed);
        FileStoreTable table = writeBase(false);
        Map<String, List<InternalRow>> expected = new HashMap<>();
        for (int round = 0; round < 6; round++) {
            int writes = 3 + random.nextInt(4);
            for (int i = 0; i < writes; i++) {
                update(
                        table,
                        random.nextBoolean() ? "b" : "c",
                        random.nextInt(),
                        0L,
                        random.nextInt(ROW_COUNT));
            }
            String tag = "v" + round;
            table.createTag(tag);
            expected.put(tag, read(table));
            if (round == 0) {
                // Give the first tag private files even when later tags share all their updates.
                compactAndExpire(table);
            } else if (random.nextBoolean()) {
                compact(table, plan(table));
            }
        }
        update(table, "b", 999);
        List<InternalRow> latest = read(table);
        expireOldSnapshots(table);
        TagRepacker repacker = new TagRepacker(reopen(table));
        long preview = repacker.repack(null, true);
        assertThat(preview).isPositive();
        assertThat(repacker.repack(null, false)).isEqualTo(preview);
        assertThat(repacker.repack(null, true)).isZero();
        for (int pass = 0; pass < 2; pass++) {
            if (pass == 1) {
                // Reclaim shared files only after the last referencing tag is gone.
                table.deleteTag("v2");
                expected.remove("v2");
                update(table, "b", 1000);
                latest = read(table);
                expireOldSnapshots(table);
            }
            new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
            FileStoreTable fresh = reopen(table);
            assertThat(read(fresh)).containsExactlyInAnyOrderElementsOf(latest);
            for (Map.Entry<String, List<InternalRow>> entry : expected.entrySet()) {
                assertThat(
                                read(
                                        fresh.copy(
                                                Collections.singletonMap(
                                                        "scan.tag-name", entry.getKey()))))
                        .as("seed %s, tag %s, pass %s", seed, entry.getKey(), pass)
                        .containsExactlyInAnyOrderElementsOf(entry.getValue());
            }
        }
    }

    @Test
    public void testRepackKeepsSharedFilesAndGlobalIndex() throws Exception {
        FileStoreTable table = writeBase(false);
        update(table, "b", 100);
        table.createTag("older");
        List<InternalRow> older = read(table);
        // Only the intermediate update is private to the newer tag.
        update(table, "b", 150);
        update(table, "b", 200);
        ScanResult<DataSplit> scan =
                new SortedGlobalIndexScanner(table, "btree")
                        .withIndexFields(Collections.singletonList("id"))
                        .scan()
                        .get();
        List<CommitMessage> indexes = new ArrayList<>();
        for (DataSplit split : scan.entries()) {
            indexes.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "btree", "id", split, scan.scanSnapshotId()));
        }
        commit(table, indexes);
        assertThat(table.snapshotManager().latestSnapshot().indexManifest()).isNotNull();
        table.createTag("newer");
        List<InternalRow> newer = read(table);
        compact(table, plan(table));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
        expireOldSnapshots(table);
        assertThat(new TagRepacker(reopen(table)).repack("newer", false)).isOne();
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        FileStoreTable fresh = reopen(table);
        assertThat(read(fresh.copy(Collections.singletonMap("scan.tag-name", "older"))))
                .containsExactlyInAnyOrderElementsOf(older);
        FileStoreTable tagged = fresh.copy(Collections.singletonMap("scan.tag-name", "newer"));
        assertThat(read(tagged)).containsExactlyInAnyOrderElementsOf(newer);
        ReadBuilder builder =
                tagged.newReadBuilder()
                        .withFilter(new PredicateBuilder(tagged.rowType()).equal(0, 5));
        List<Integer> hits = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        if (row.getInt(0) == 5) {
                            hits.add(row.getInt(2));
                        }
                    });
        }
        assertThat(hits).containsExactly(205);
    }

    @Test
    public void testRepackWithDeletionVectorAndSchemaChanges() throws Exception {
        FileStoreTable table = writeVersions(false);
        deletePosition(
                table,
                files(table).stream()
                        .min(java.util.Comparator.comparingLong(DataFileMeta::maxSequenceNumber))
                        .get(),
                2);
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn("b", "renamed_b"),
                        SchemaChange.dropColumn("c"),
                        SchemaChange.addColumn("b", DataTypes.INT())),
                false);
        table = getTableDefault();
        update(table, "b", 800);
        assertThat(read(table)).hasSize(ROW_COUNT - 1);
        checkRepackedRows(table, 1);
    }

    @Test
    public void testRepackNestedNulls() throws Exception {
        FileStoreTable table = writeNestedVersions();
        writeNestedUpdate(
                table, "nest.a", i -> i == 2 ? null : GenericRow.of(i == 3 ? null : i + 300));
        checkRepackedRows(table, 1);
    }

    @Test
    public void testRepackPartitionsWithBlobsAndVectors() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("p", DataTypes.STRING())
                        .column("id", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("blob", DataTypes.BLOB())
                        .column("v", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .partitionKeys("p")
                        .options(schemaDefault().options())
                        .option(CoreOptions.VECTOR_FILE_FORMAT.key(), "parquet")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        for (int group = 0; group < 3; group++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int i = 0; i < ROW_COUNT; i++) {
                    write.write(
                            GenericRow.of(
                                    BinaryString.fromString(group == 2 ? "p1" : "p0"),
                                    i,
                                    group,
                                    new BlobData(new byte[] {(byte) i}),
                                    BinaryVector.fromPrimitiveArray(new float[] {i, group})));
                }
                commit.commit(write.prepareCommit());
            }
            if (group < 2) {
                update(table, "b", 100, group * ROW_COUNT);
                update(table, "b", 200 + group, group * ROW_COUNT);
            }
        }
        checkRepackedRows(table, 2);
    }

    private void checkRepackedRows(FileStoreTable table, int count) throws Exception {
        List<InternalRow> expected = read(table);
        table.createTag("release");
        Tag original = table.tagManager().getOrThrow("release");
        compactAndExpire(table);
        assertThat(new TagRepacker(reopen(table)).repack(null, false)).isEqualTo(count);
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        FileStoreTable fresh = reopen(table);
        assertThat(fresh.tagManager().getOrThrow("release").indexManifest())
                .isEqualTo(original.indexManifest());
        assertThat(read(fresh.copy(Collections.singletonMap("scan.tag-name", "release"))))
                .containsExactlyInAnyOrderElementsOf(expected);
        assertThat(read(fresh)).containsExactlyInAnyOrderElementsOf(expected);
    }

    private FileStoreTable reopen(FileStoreTable table) {
        return FileStoreTableFactory.create(LocalFileIO.INSTANCE, table.location());
    }

    private void expireOldSnapshots(FileStoreTable table) {
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
    }

    private FileStoreTable writeVersions(boolean incremental) throws Exception {
        FileStoreTable table = writeBase(incremental);
        update(table, "b", 100);
        update(table, "c", 200);
        update(table, "b", 300);
        return table;
    }

    private FileStoreTable incrementalTable() throws Exception {
        return getTableDefault()
                .copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_COMPACTION_INCREMENTAL_ENABLED.key(),
                                "true"));
    }

    private FileStoreTable writeBase(boolean incremental) throws Exception {
        createTableDefault();
        FileStoreTable table = incremental ? incrementalTable() : getTableDefault();
        appendBase(table);
        return table;
    }

    private void appendBase(FileStoreTable table) throws Exception {
        Random random = new Random(42);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(GenericRow.of(i, coldValue(random), i, i));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void update(FileStoreTable table, String column, int offset) throws Exception {
        update(table, column, offset, 0L);
    }

    private void update(FileStoreTable table, String column, int offset, long firstRowId)
            throws Exception {
        update(table, column, offset, firstRowId, 0);
    }

    private void update(
            FileStoreTable table, String column, int offset, long firstRowId, int nullRow)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        List<String> columns = new ArrayList<>(table.partitionKeys());
        columns.add(column);
        try (BatchTableWrite write =
                        builder.newWrite().withWriteType(table.rowType().project(columns));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                Object value = i == nullRow ? null : i + offset;
                write.write(
                        columns.size() == 1
                                ? GenericRow.of(value)
                                : GenericRow.of(BinaryString.fromString("p0"), value));
            }
            List<CommitMessage> messages = write.prepareCommit();
            for (CommitMessage message : messages) {
                List<DataFileMeta> newFiles =
                        ((CommitMessageImpl) message).newFilesIncrement().newFiles();
                newFiles.replaceAll(file -> file.assignFirstRowId(firstRowId));
            }
            commit.commit(messages);
        }
    }

    private DataEvolutionCompactTask plan(FileStoreTable table) throws Exception {
        List<DataEvolutionCompactTask> tasks =
                new DataEvolutionCompactCoordinator(
                                table, false, false, table.snapshotManager().latestSnapshot())
                        .plan();
        assertThat(tasks).hasSize(1);
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(tasks.get(0)));
    }

    private void compact(FileStoreTable table, DataEvolutionCompactTask task) throws Exception {
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        List<CommitMessage> messages = new ArrayList<>();
        messages.add(task.doCompact(table, "incremental-compact"));
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot).prepare(messages));
        commit(table, messages);
    }

    private void commit(FileStoreTable table, List<CommitMessage> messages) throws Exception {
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
    }

    private void deletePosition(FileStoreTable table, DataFileMeta anchor, long position)
            throws Exception {
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        table.store().newIndexFileHandler(),
                        table.snapshotManager().latestSnapshot(),
                        BinaryRow.EMPTY_ROW);
        BitmapDeletionVector vector = new BitmapDeletionVector();
        vector.delete(position);
        maintainer.notifyNewDeletionVector(anchor.fileName(), vector);
        List<IndexFileMeta> indexes =
                maintainer.persist().stream()
                        .map(IndexManifestEntry::indexFile)
                        .collect(Collectors.toList());
        commit(
                table,
                Collections.singletonList(
                        new CommitMessageImpl(
                                BinaryRow.EMPTY_ROW,
                                0,
                                null,
                                DataIncrement.indexIncrement(indexes),
                                CompactIncrement.emptyIncrement())));
    }

    private List<DataFileMeta> files(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(ManifestEntry::file)
                .collect(Collectors.toList());
    }

    private BinaryString coldValue(Random random) {
        StringBuilder cold = new StringBuilder();
        for (int j = 0; j < 128; j++) {
            cold.append(Long.toHexString(random.nextLong()));
        }
        return BinaryString.fromString(cold.toString());
    }
}
