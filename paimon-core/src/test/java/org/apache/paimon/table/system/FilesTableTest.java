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

package org.apache.paimon.table.system;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.UpperTransform;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.paimon.SnapshotTest.newSnapshotManager;
import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.io.DataFileTestUtils.row;
import static org.apache.paimon.testutils.assertj.PaimonAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FilesTable}. */
public class FilesTableTest extends TableTestBase {

    private FileStoreTable table;
    private FileStoreScan scan;
    private FilesTable filesTable;
    private SnapshotManager snapshotManager;

    @BeforeEach
    public void before() throws Exception {
        String tableName = "MyTable";
        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt1", DataTypes.INT())
                        .column("pt2", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt1", "pt2")
                        .primaryKey("pk", "pt1", "pt2")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option(CoreOptions.BUCKET.key(), "2")
                        .option(CoreOptions.SEQUENCE_FIELD.key(), "col1")
                        .build();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(new FileSystemSchemaManager(fileIO, tablePath), schema);
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);
        scan = table.store().newScan();

        Identifier filesTableId = identifier(tableName + SYSTEM_TABLE_SPLITTER + FilesTable.FILES);
        filesTable = (FilesTable) catalog.getTable(filesTableId);
        snapshotManager = newSnapshotManager(fileIO, tablePath);

        // snapshot 1: append
        write(table, GenericRow.of(1, 1, 10, 1), GenericRow.of(1, 2, 20, 5));

        // snapshot 2: append
        write(table, GenericRow.of(2, 1, 10, 3), GenericRow.of(2, 2, 20, 4));
    }

    @Test
    public void testReadWithFilter() throws Exception {
        compact(table, row(2, 20), 0);
        write(table, GenericRow.of(3, 1, 10, 1));
        assertThat(readPartBucketLevel(null))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{1, 10}-1-0", "{2, 20}-0-5");

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{2, 20}")))
                .containsExactlyInAnyOrder("{2, 20}-0-5");
        assertThat(readPartBucketLevel(builder.equal(1, 1)))
                .containsExactlyInAnyOrder("{1, 10}-1-0");
        assertThat(readPartBucketLevel(builder.equal(5, 5)))
                .containsExactlyInAnyOrder("{2, 20}-0-5");
    }

    private List<String> readPartBucketLevel(Predicate predicate) throws IOException {
        ReadBuilder readBuilder = filesTable.newReadBuilder().withFilter(predicate);
        return readPartBucketLevel(readBuilder, readBuilder.newScan().plan());
    }

    private List<String> readPartBucketLevel(ReadBuilder readBuilder, TableScan.Plan plan)
            throws IOException {
        List<String> rows = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(plan)
                .forEachRemaining(
                        row ->
                                rows.add(
                                        row.getString(0)
                                                + "-"
                                                + row.getInt(1)
                                                + "-"
                                                + row.getInt(5)));
        return rows;
    }

    @Test
    public void testReadWithPartitionRange() throws Exception {
        compact(table, row(2, 20), 0);
        write(table, GenericRow.of(3, 1, 10, 1));

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);

        assertThat(readPartBucketLevel(builder.greaterThan(0, BinaryString.fromString("{1, 10}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-5");

        assertThat(
                        readPartBucketLevel(
                                builder.greaterOrEqual(0, BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-5");

        assertThat(readPartBucketLevel(builder.lessThan(0, BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder("{1, 10}-0-0", "{1, 10}-0-0", "{1, 10}-1-0");

        assertThat(readPartBucketLevel(builder.lessOrEqual(0, BinaryString.fromString("{1, 10}"))))
                .containsExactlyInAnyOrder("{1, 10}-0-0", "{1, 10}-0-0", "{1, 10}-1-0");
    }

    @Test
    public void testReadWithPartitionIn() throws Exception {
        compact(table, row(2, 20), 0);
        write(table, GenericRow.of(3, 1, 10, 1));

        assertThat(
                        readPartBucketLevel(
                                buildInPredicate(
                                        BinaryString.fromString("{1, 10}"),
                                        BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{1, 10}-1-0", "{2, 20}-0-5");

        assertThat(readPartBucketLevel(buildInPredicate(BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-5");

        assertThat(readPartBucketLevel(buildInPredicate(BinaryString.fromString("{3, 30}"))))
                .isEmpty();
    }

    private Predicate buildInPredicate(BinaryString... values) {
        DataField partitionField = FilesTable.TABLE_TYPE.getFields().get(0);
        return new LeafPredicate(
                In.INSTANCE,
                partitionField.type(),
                0,
                partitionField.name(),
                Arrays.asList(values));
    }

    @Test
    public void testReadFilesFromLatest() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(2L);
        List<InternalRow> result = read(filesTable);
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectedRow);
    }

    @Test
    public void testReadWithNotFullPartitionKey() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "[2]"))).isEmpty();
    }

    @Test
    public void testReadWithSchemaIdFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);

        assertThat(readPartBucketLevel(builder.equal(4, 0L)))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{2, 20}-0-0", "{2, 20}-0-0");
        assertThat(readPartBucketLevel(builder.equal(4, 999L))).isEmpty();
    }

    @Test
    public void testReadWithRecordCountFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);

        assertThat(readPartBucketLevel(builder.greaterThan(6, 0L)))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{2, 20}-0-0", "{2, 20}-0-0");
        assertThat(readPartBucketLevel(builder.greaterThan(6, 100L))).isEmpty();
    }

    @Test
    public void testReadWithCombinedPushdownAndPostFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);

        Predicate combined =
                PredicateBuilder.and(
                        builder.equal(0, BinaryString.fromString("{1, 10}")), builder.equal(4, 0L));
        assertThat(readPartBucketLevel(combined))
                .containsExactlyInAnyOrder("{1, 10}-0-0", "{1, 10}-0-0");

        Predicate combinedMiss =
                PredicateBuilder.and(
                        builder.equal(0, BinaryString.fromString("{1, 10}")),
                        builder.equal(4, 999L));
        assertThat(readPartBucketLevel(combinedMiss)).isEmpty();
    }

    @Test
    public void testReadWithPartitionTransformFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        DataField partitionField = FilesTable.TABLE_TYPE.getFields().get(0);
        UpperTransform upperPartition =
                new UpperTransform(
                        Collections.singletonList(
                                new FieldRef(0, partitionField.name(), partitionField.type())));

        assertThat(
                        readPartBucketLevel(
                                builder.equal(upperPartition, BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-0", "{2, 20}-0-0");
    }

    @Test
    public void testReadFilesFromSpecifiedSnapshot() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(1L);
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        List<InternalRow> result = read(filesTable);
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectedRow);
    }

    @Test
    public void testReadFilesFromNotExistSnapshot() {
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "3"));
        assertThatThrownBy(() -> read(filesTable))
                .satisfies(anyCauseMatches(IllegalArgumentException.class));
    }

    private void dropSecondPartition() throws Exception {
        Map<String, String> partition = new HashMap<>();
        partition.put("pt1", "2");
        partition.put("pt2", "20");
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.truncatePartitions(Collections.singletonList(partition));
        }
    }

    @Test
    public void testCompactedFullListsPartitionsDroppedLater() throws Exception {
        compact(table, row(2, 20), 0);
        List<InternalRow> expected = getExpectedResult(3L);
        dropSecondPartition();

        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_MODE.key(), "compacted-full"));
        assertThat(read(filesTable)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(
                        readPartBucketLevel(
                                new PredicateBuilder(FilesTable.TABLE_TYPE).equal(0, "{2, 20}")))
                .containsExactly("{2, 20}-0-5");
    }

    @Test
    public void testFilesPlanKeepsSnapshotAcrossCommits() throws Exception {
        dropSecondPartition();
        ReadBuilder builder = filesTable.newReadBuilder();
        TableScan.Plan plan = builder.newScan().plan();
        List<Split> splits = plan.splits();
        assertThat(splits).hasSize(1);

        // Add a file to an existing partition and bring the dropped partition back.
        write(table, GenericRow.of(3, 1, 10, 5), GenericRow.of(3, 2, 20, 6));
        assertThat(plan.splits()).isSameAs(splits);
        List<Split> restored =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(splits), getClass().getClassLoader());
        assertThat(readPartBucketLevel(builder, () -> restored))
                .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");
        assertThat(readPartBucketLevel(null)).hasSize(4);
    }

    @ParameterizedTest
    @CsvSource({
        "scan.tag-name,missing",
        "scan.version,missing",
        "scan.mode,latest-delta",
        "incremental-between,'1,2'"
    })
    public void testFileMonitorPinsLatestSnapshot(String option, String value) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.STREAM_SCAN_MODE.key(), "file-monitor");
        options.put(option, value);
        ReadBuilder builder = filesTable.copy(options).newReadBuilder();
        TableScan.Plan plan = builder.newScan().plan();

        write(table, GenericRow.of(3, 1, 10, 5));
        assertThat(readPartBucketLevel(builder, plan))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{2, 20}-0-0", "{2, 20}-0-0");
        assertThat(readPartBucketLevel(builder, builder.newScan().plan())).hasSize(5);
    }

    @Test
    public void testReadFilesSplitWithoutSnapshot() throws Exception {
        // Serialized at 7553d6b668, before FilesSplit carried a snapshot.
        try (InputStream input =
                getClass().getClassLoader().getResourceAsStream("compatibility/files-split-v1")) {
            assertThat(input).isNotNull();
            Split split = InstantiationUtil.deserializeObject(input, getClass().getClassLoader());
            assertThat(
                            readPartBucketLevel(
                                    filesTable.newReadBuilder(),
                                    () -> Collections.singletonList(split)))
                    .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");
        }
    }

    @Test
    public void testTimeTravelPlanSurvivesSnapshotExpiration() throws Exception {
        // Use a table without the catalog's snapshot cache so expiration is visible to the reader.
        filesTable = new FilesTable(table);
        table.createTag("tag2", 2L);
        ReadBuilder tagged =
                filesTable
                        .copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "tag2"))
                        .newReadBuilder();
        ReadBuilder byId =
                filesTable
                        .copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "2"))
                        .newReadBuilder();
        ReadBuilder byTime =
                filesTable
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
                                        Long.toString(snapshotManager.snapshot(2).timeMillis())))
                        .newReadBuilder();
        TableScan.Plan timePlan = byTime.newScan().plan();
        TableScan.Plan tagPlan = tagged.newScan().plan();
        TableScan.Plan idPlan = byId.newScan().plan();
        write(table, GenericRow.of(3, 1, 10, 5));
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(snapshotManager.snapshotExists(2)).isFalse();
        // The tag keeps the manifests alive. Only new scans need to resolve snapshot 2.
        List<String> expected = readPartBucketLevel(tagged, tagPlan);
        assertThat(expected).hasSize(4);
        assertThat(readPartBucketLevel(byId, idPlan)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(readPartBucketLevel(byTime, timePlan))
                .containsExactlyInAnyOrderElementsOf(expected);
        assertThatThrownBy(() -> byId.newScan().plan())
                .satisfies(anyCauseMatches(IllegalArgumentException.class));

        table.deleteTag("tag2");
        assertThatThrownBy(() -> readPartBucketLevel(tagged, tagPlan))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class, "Tag 'tag2' doesn't exist."));
    }

    @Test
    public void testWatermarkPlanKeepsSnapshotAfterExpiration() throws Exception {
        try (StreamTableWrite writer = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            for (int i = 1; i <= 2; i++) {
                writer.write(GenericRow.of(i, 3, 30, i));
                ManifestCommittable batch = new ManifestCommittable(i, i * 100L);
                writer.prepareCommit(true, i).forEach(batch::addFileCommittable);
                ((TableCommitImpl) commit).commit(batch);
            }
        }
        table.createTag("keepManifests", 3L);
        ReadBuilder builder =
                new FilesTable(table)
                        .copy(Collections.singletonMap(CoreOptions.SCAN_WATERMARK.key(), "100"))
                        .newReadBuilder();
        TableScan.Plan plan = builder.newScan().plan();
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(snapshotManager.snapshotExists(3)).isFalse();
        assertThat(readPartBucketLevel(builder, plan)).hasSize(5);
        assertThat(readPartBucketLevel(builder, builder.newScan().plan())).hasSize(6);
    }

    @Test
    public void testMissingManifestsDoNotSwitchToLatestSnapshot() throws Exception {
        ReadBuilder builder = new FilesTable(table).newReadBuilder();
        TableScan.Plan plan = builder.newScan().plan();
        write(table, GenericRow.of(3, 1, 10, 5));
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(snapshotManager.snapshotExists(2)).isFalse();
        assertThatThrownBy(() -> readPartBucketLevel(builder, plan))
                .satisfies(anyCauseMatches(FileNotFoundException.class));
        assertThat(readPartBucketLevel(builder, builder.newScan().plan())).hasSize(5);
    }

    @Test
    public void testCompactedFullPlanKeepsSnapshotBeforeFirstSplitsCall() throws Exception {
        compact(table, row(2, 20), 0);
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_MODE.key(), "compacted-full"));
        ReadBuilder builder = filesTable.newReadBuilder();
        TableScan.Plan plan = builder.newScan().plan();

        dropSecondPartition();
        compact(table, row(1, 10), 0);
        assertThat(readPartBucketLevel(builder, plan))
                .containsExactlyInAnyOrder("{1, 10}-0-0", "{1, 10}-0-0", "{2, 20}-0-5");
        assertThat(readPartBucketLevel(null)).containsExactly("{1, 10}-0-5");
    }

    @ParameterizedTest
    @CsvSource({"deletion-vectors.enabled,true", "merge-engine,first-row"})
    public void testFallbackListsLevelZeroFiles(String option, String value) throws Exception {
        Identifier id = identifier("levels");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("p", DataTypes.INT())
                        .primaryKey("pk", "p")
                        .partitionKeys("p")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .option(option, value)
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable main = getTable(id);
        write(main, ioManager, GenericRow.of(1, 1));
        main.createBranch("backup");
        FileStoreTable backup = main.switchToBranch("backup");
        write(backup, ioManager, GenericRow.of(11, 1), GenericRow.of(2, 2));

        filesTable = new FilesTable(new FallbackReadFileStoreTable(main, backup, true));
        // Partition 1 belongs to main even though both branches have level 0 files for it.
        assertThat(readPartBucketLevel(null)).containsExactlyInAnyOrder("{1}-0-0", "{2}-0-0");
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{2}"))).containsExactly("{2}-0-0");
        assertThat(readPartBucketLevel(builder.equal(5, 1))).isEmpty();
    }

    @Test
    public void testLevelZeroFallbackIsScopedToFilesTable() throws Exception {
        Identifier id = identifier("inventory");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("p", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("pk", "p")
                        .partitionKeys("p")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.MERGE_ENGINE.key(), "first-row")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .option("file-index.bitmap.columns", "v")
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable main = getTable(id);
        write(main, ioManager, GenericRow.of(1, 1, 10));
        main.createTag("old", 1L);
        main.createBranch("backup");
        FileStoreTable backup = main.switchToBranch("backup");
        backup.schemaManager().commitChanges(SchemaChange.setOption("custom-key", "value"));
        backup = backup.copyWithLatestSchema();
        write(backup, ioManager, GenericRow.of(2, 2, 20));
        backup.createTag("old", 1L);

        // Both partitions exist on main now, but only backup had partition 2 at the tag.
        write(main, ioManager, GenericRow.of(3, 2, 30));
        FileStoreTable tagged =
                new FallbackReadFileStoreTable(main, backup, true)
                        .copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "old"));
        assertThat(read(new FilesTable(tagged)))
                .extracting(row -> row.getString(0).toString())
                .containsExactlyInAnyOrder("{1}", "{2}");
        assertThat(read(new FileKeyRangesTable(tagged)))
                .extracting(row -> row.getString(8).toString())
                .containsExactly("[1]");
        assertThat(read(new FileIndexesTable(tagged)))
                .extracting(row -> row.getString(0).toString())
                .containsExactly("{1}");
    }

    @Test
    public void testFallbackPartitions() throws Exception {
        table.createBranch("backup");
        FileStoreTable backup = table.switchToBranch("backup");
        write(backup, GenericRow.of(3, 3, 30, 5), GenericRow.of(3, 1, 10, 5));
        filesTable = new FilesTable(new FallbackReadFileStoreTable(table, backup, true));
        // A bucket filter must not make a main partition eligible for fallback.
        assertThat(readPartBucketLevel(new PredicateBuilder(FilesTable.TABLE_TYPE).equal(1, 1)))
                .containsExactly("{3, 30}-1-0");
        assertThat(
                        readPartBucketLevel(
                                new PredicateBuilder(FilesTable.TABLE_TYPE).equal(0, "{3, 30}")))
                .containsExactly("{3, 30}-1-0");

        // The tag exists on the main branch only. A missing fallback tag used to be checked
        // only for matching main partitions.
        table.createTag("mainOnly", 2L);
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_TAG_NAME.key(), "mainOnly"));
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{3, 30}"))).isEmpty();
        assertThatThrownBy(() -> readPartBucketLevel(builder.equal(0, "{1, 10}")))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class, "Tag 'mainOnly' doesn't exist."));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testBranchFileStatistics(boolean wrappedFirst) throws Exception {
        table.createBranch("backup");
        FileStoreTable backup = table.switchToBranch("backup");
        // Schema 1 exists only on backup. It can be either the primary or the fallback branch.
        backup.schemaManager().commitChanges(SchemaChange.setOption("custom-key", "value"));
        backup = backup.copyWithLatestSchema();
        write(backup, GenericRow.of(3, 3, 30, 5));

        filesTable = new FilesTable(new FallbackReadFileStoreTable(table, backup, wrappedFirst));
        List<InternalRow> expected = read(new FilesTable(table));
        expected.addAll(read(new FilesTable(backup)));
        assertThat(read(filesTable)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testBranchFileStatisticsWithSameSchemaId() throws Exception {
        table.createBranch("backup");
        FileStoreTable backup = table.switchToBranch("backup");
        table.schemaManager().commitChanges(SchemaChange.setOption("custom-key", "value"));
        table = table.copyWithLatestSchema();

        // Both branches have schema 1, but only backup wrote col1 in the first position.
        backup.schemaManager()
                .commitChanges(SchemaChange.updateColumnPosition(SchemaChange.Move.first("col1")));
        backup = backup.copyWithLatestSchema();
        assertThat(backup.schema().id()).isEqualTo(table.schema().id());
        write(backup, GenericRow.of(77, 9, 3, 30));
        backup.schemaManager()
                .commitChanges(SchemaChange.updateColumnPosition(SchemaChange.Move.last("col1")));
        backup = backup.copyWithLatestSchema();

        filesTable = new FilesTable(new FallbackReadFileStoreTable(table, backup, true));
        InternalRow row =
                read(filesTable).stream()
                        .filter(r -> r.getString(0).toString().equals("{3, 30}"))
                        .findFirst()
                        .get();
        assertThat(row.getString(8).toString()).isEqualTo("[9]");
        assertThat(row.getString(11).toString()).isEqualTo("{col1=77, pk=9, pt1=3, pt2=30}");
        assertThat(row.getString(12).toString()).isEqualTo("{col1=77, pk=9, pt1=3, pt2=30}");
    }

    @Test
    public void testFileCreationTimeFilterWithPinnedSnapshot() throws Exception {
        write(table, GenericRow.of(3, 1, 10, 5));
        long newest =
                scan.plan().files(FileKind.ADD).stream()
                        .mapToLong(entry -> entry.file().creationTimeEpochMillis())
                        .max()
                        .getAsLong();
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(),
                                        Long.toString(newest)));
        // The same partition also contains two older files.
        assertThat(readPartBucketLevel(null)).containsExactly("{1, 10}-1-0");
    }

    @Test
    public void testIncrementalDiffKeepsEmptyPartitionSelection() throws Exception {
        dropSecondPartition();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.INCREMENTAL_BETWEEN.key(), "1,2");
        options.put(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        filesTable = (FilesTable) filesTable.copy(options);
        assertThat(
                        readPartBucketLevel(
                                new PredicateBuilder(FilesTable.TABLE_TYPE).equal(0, "{2, 20}")))
                .isEmpty();
    }

    @Test
    public void testTimeTravelListsPartitionsDroppedLater() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(2L);
        table.createTag("tag2", 2L);
        dropSecondPartition();

        assertThat(readPartBucketLevel(null))
                .containsExactlyInAnyOrder("{1, 10}-0-0", "{1, 10}-0-0");
        for (Map.Entry<String, String> option :
                Arrays.asList(
                        new SimpleEntry<>(CoreOptions.SCAN_SNAPSHOT_ID.key(), "2"),
                        new SimpleEntry<>(CoreOptions.SCAN_TAG_NAME.key(), "tag2"),
                        new SimpleEntry<>(CoreOptions.SCAN_VERSION.key(), "tag2"))) {
            FilesTable travelled =
                    (FilesTable)
                            filesTable.copy(
                                    Collections.singletonMap(option.getKey(), option.getValue()));
            assertThat(read(travelled)).containsExactlyInAnyOrderElementsOf(expectedRow);
        }

        // the partition filter still applies to the snapshot of the time travel
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "tag2"));
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-0", "{2, 20}-0-0");
        assertThat(
                        readPartBucketLevel(
                                buildInPredicate(
                                        BinaryString.fromString("{1, 10}"),
                                        BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{2, 20}-0-0", "{2, 20}-0-0");
        assertThat(readPartBucketLevel(builder.greaterThan(0, BinaryString.fromString("{1, 10}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-0", "{2, 20}-0-0");
    }

    @Test
    public void testTimeTravelListsPartitionsOverwrittenLater() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(2L);
        table.createTag("tag2", 2L);
        // a static overwrite of the whole table that only writes partition {1, 10}
        BatchWriteBuilder builder =
                table.copy(
                                Collections.singletonMap(
                                        CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false"))
                        .newBatchWriteBuilder()
                        .withOverwrite();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(9, 1, 10, 9));
            commit.commit(write.prepareCommit());
        }

        assertThat(readPartBucketLevel(null)).containsExactlyInAnyOrder("{1, 10}-1-5");
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "tag2"));
        assertThat(read(filesTable)).containsExactlyInAnyOrderElementsOf(expectedRow);
    }

    @ParameterizedTest
    @CsvSource({
        "scan.bucket,no",
        "stream-scan-mode,compact-bucket-table",
        "scan.file-creation-time-millis,bad"
    })
    public void testInvalidScanOptionOnlyFailsForMatchingPartitions(String option, String value)
            throws Exception {
        dropSecondPartition();
        filesTable = (FilesTable) filesTable.copy(Collections.singletonMap(option, value));
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{2, 20}"))).isEmpty();
        assertThat(readPartBucketLevel(builder.equal(0, "{9, 90}"))).isEmpty();
        assertThatThrownBy(() -> readPartBucketLevel(builder.equal(0, "{1, 10}")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testZeroDeltaCommitsOnlyFailsWhenCheckingCompactSnapshot() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), "compacted-full");
        options.put(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(), "0");

        // Without a COMPACT snapshot the scan falls back to the latest snapshot.
        assertThat(read(table.copy(options))).hasSize(4);
        assertThat(read(filesTable.copy(options))).hasSize(4);

        compact(table, row(2, 20), 0);
        assertInvalidScanForMatchingPartition(options, "full-compaction.delta-commits");

        options.put(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(), "-1");
        assertThat(read(table.copy(options))).hasSize(4);
    }

    @Test
    public void testMissingCreationTimestampOnlyFailsForMatchingPartitions() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), "from-creation-timestamp");
        assertInvalidScanForMatchingPartition(options, "scan.creation-time-millis");

        // File monitoring uses a full scan and does not require a creation timestamp.
        options.put(CoreOptions.STREAM_SCAN_MODE.key(), "file-monitor");
        assertThat(read(table.copy(options))).hasSize(4);
    }

    private void assertInvalidScanForMatchingPartition(Map<String, String> options, String key)
            throws IOException {
        filesTable = (FilesTable) filesTable.copy(options);
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{9, 90}"))).isEmpty();
        assertThatThrownBy(() -> readPartBucketLevel(builder.equal(0, "{1, 10}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(key);
        assertThatThrownBy(() -> table.copy(options).newScan().plan())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(key);
    }

    @Test
    public void testIncompatibleFallbackSchemaOnlyFailsForMatchingPartitions() throws Exception {
        table.createBranch("backup");
        FileStoreTable backup = table.switchToBranch("backup");
        backup.schemaManager().commitChanges(SchemaChange.addColumn("extra", DataTypes.STRING()));
        filesTable =
                new FilesTable(
                        new FallbackReadFileStoreTable(table, backup.copyWithLatestSchema(), true));

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{9, 90}"))).isEmpty();
        assertThatThrownBy(() -> readPartBucketLevel(builder.equal(0, "{1, 10}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not have the same row type");
    }

    @Test
    public void testMissingTagOnlyFailsForMatchingPartitions() throws Exception {
        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "nope"));
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{9, 90}"))).isEmpty();
        assertThat(readPartBucketLevel(builder.equal(0, "[2]"))).isEmpty();
        assertThatThrownBy(() -> read(filesTable))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class, "Tag 'nope' doesn't exist."));

        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.truncateTable();
        }
        assertThat(read(filesTable)).isEmpty();
    }

    @Test
    public void testReadStatsWithDataEvolutionWriteCols() throws Exception {
        String tableName = "DataEvolutionFilesTable";
        Identifier identifier = identifier(tableName);
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, true);

        // Write a data-evolution table.
        FileStoreTable dataEvolutionTable = getTable(identifier);
        BatchWriteBuilder writeBuilder = dataEvolutionTable.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        writeBuilder
                                .newWrite()
                                .withWriteType(
                                        schema.rowType().project(Collections.singletonList("f1")));
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(BinaryString.fromString("a")));
            commit.commit(write.prepareCommit());
        }

        catalog.alterTable(identifier, SchemaChange.addColumn("f2", DataTypes.INT()), false);
        dataEvolutionTable = getTable(identifier);
        writeBuilder = dataEvolutionTable.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        writeBuilder
                                .newWrite()
                                .withWriteType(
                                        dataEvolutionTable
                                                .schema()
                                                .logicalRowType()
                                                .project(Collections.singletonList("f2")));
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1));
            List<CommitMessage> commitables = write.prepareCommit();
            setFirstRowId(commitables, 0L);
            commit.commit(commitables);
        }

        FilesTable dataEvolutionFilesTable =
                (FilesTable)
                        catalog.getTable(
                                identifier(tableName + SYSTEM_TABLE_SPLITTER + FilesTable.FILES));
        List<InternalRow> result = read(dataEvolutionFilesTable);

        // Each file only contain partial data columns.
        assertThat(result).hasSize(2);
        assertThat(
                        result.stream()
                                .map(row -> row.getString(10).toString())
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder("{f0=1, f1=0, f2=1}", "{f0=1, f1=1, f2=0}");
        assertThat(
                        result.stream()
                                .map(row -> row.getString(11).toString())
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder("{f0=null, f1=a, f2=null}", "{f0=null, f1=null, f2=1}");
        assertThat(
                        result.stream()
                                .map(row -> row.getString(12).toString())
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder("{f0=null, f1=a, f2=null}", "{f0=null, f1=null, f2=1}");
    }

    @Test
    public void testReadStatsWithOmittedNonDedicatedWriteCols() throws Exception {
        String tableName = "DataEvolutionBlobFilesTable";
        Identifier identifier = identifier(tableName);
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("blob", DataTypes.BLOB())
                        .column("f1", DataTypes.STRING())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(
                                CoreOptions.DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED.key(),
                                "true")
                        .build();
        catalog.createTable(identifier, schema, true);

        FileStoreTable dataEvolutionTable = getTable(identifier);
        write(
                dataEvolutionTable,
                GenericRow.of(1, new BlobData(new byte[] {1, 2, 3}), BinaryString.fromString("a")));

        FilesTable dataEvolutionFilesTable =
                (FilesTable)
                        catalog.getTable(
                                identifier(tableName + SYSTEM_TABLE_SPLITTER + FilesTable.FILES));
        InternalRow normalFile =
                read(dataEvolutionFilesTable).stream()
                        .filter(row -> row.isNullAt(19))
                        .findFirst()
                        .get();

        assertThat(normalFile.getString(10).toString()).isEqualTo("{blob=1, f0=0, f1=0}");
        assertThat(normalFile.getString(11).toString()).isEqualTo("{blob=null, f0=1, f1=a}");
        assertThat(normalFile.getString(12).toString()).isEqualTo("{blob=null, f0=1, f1=a}");
    }

    private void setFirstRowId(List<CommitMessage> commitables, long firstRowId) {
        commitables.forEach(
                c -> {
                    CommitMessageImpl commitMessage = (CommitMessageImpl) c;
                    List<DataFileMeta> newFiles =
                            new ArrayList<>(commitMessage.newFilesIncrement().newFiles());
                    commitMessage.newFilesIncrement().newFiles().clear();
                    commitMessage
                            .newFilesIncrement()
                            .newFiles()
                            .addAll(
                                    newFiles.stream()
                                            .map(s -> s.assignFirstRowId(firstRowId))
                                            .collect(Collectors.toList()));
                });
    }

    private List<InternalRow> getExpectedResult(long snapshotId) {
        if (!snapshotManager.snapshotExists(snapshotId)) {
            return Collections.emptyList();
        }

        FileStoreScan.Plan plan = scan.withSnapshot(snapshotId).plan();

        List<ManifestEntry> files = plan.files(FileKind.ADD);

        List<InternalRow> expectedRow = new ArrayList<>();
        for (ManifestEntry fileEntry : files) {
            String partition1 = String.valueOf(fileEntry.partition().getInt(0));
            String partition2 = String.valueOf(fileEntry.partition().getInt(1));
            DataFileMeta file = fileEntry.file();
            String minKey = String.valueOf(file.minKey().getInt(0));
            String maxKey = String.valueOf(file.maxKey().getInt(0));
            String minCol1 = String.valueOf(file.valueStats().minValues().getInt(3));
            String maxCol1 = String.valueOf(file.valueStats().maxValues().getInt(3));
            expectedRow.add(
                    GenericRow.of(
                            BinaryString.fromString("{" + partition1 + ", " + partition2 + "}"),
                            fileEntry.bucket(),
                            BinaryString.fromString(
                                    table.location()
                                            + "/pt1="
                                            + partition1
                                            + "/pt2="
                                            + partition2
                                            + "/bucket-"
                                            + fileEntry.bucket()
                                            + "/"
                                            + file.fileName()),
                            BinaryString.fromString(file.fileFormat()),
                            file.schemaId(),
                            file.level(),
                            file.rowCount(),
                            file.fileSize(),
                            BinaryString.fromString(Arrays.toString(new String[] {minKey})),
                            BinaryString.fromString(Arrays.toString(new String[] {maxKey})),
                            BinaryString.fromString(
                                    String.format("{col1=%s, pk=%s, pt1=%s, pt2=%s}", 0, 0, 0, 0)),
                            BinaryString.fromString(
                                    String.format(
                                            "{col1=%s, pk=%s, pt1=%s, pt2=%s}",
                                            minCol1, minKey, partition1, partition2)),
                            BinaryString.fromString(
                                    String.format(
                                            "{col1=%s, pk=%s, pt1=%s, pt2=%s}",
                                            maxCol1, maxKey, partition1, partition2)),
                            file.minSequenceNumber(),
                            file.maxSequenceNumber(),
                            file.creationTime(),
                            file.deleteRowCount().orElse(null),
                            BinaryString.fromString(
                                    file.fileSource().map(Object::toString).orElse(null)),
                            file.firstRowId(),
                            null));
        }
        return expectedRow;
    }
}
