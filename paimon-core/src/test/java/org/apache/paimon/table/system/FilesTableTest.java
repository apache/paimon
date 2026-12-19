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
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.DateTimeUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.PartitionPredicateHelper;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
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
        assertThat(readPartBucketLevel(builder.equal(0, "{02, 20}")))
                .containsExactly("{2, 20}-0-5");
        assertThat(readPartBucketLevel(builder.equal(1, 1)))
                .containsExactlyInAnyOrder("{1, 10}-1-0");
        assertThat(readPartBucketLevel(builder.equal(5, 5)))
                .containsExactlyInAnyOrder("{2, 20}-0-5");
    }

    @Test
    public void testPartitionFilterOrder() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        Predicate first = builder.equal(0, BinaryString.fromString("{1, 10}"));
        Predicate second = builder.equal(0, BinaryString.fromString("{2, 20}"));
        assertThat(readPartBucketLevel(PredicateBuilder.and(first, second))).isEmpty();
        assertThat(readPartBucketLevel(PredicateBuilder.and(second, first))).isEmpty();
        assertThat(readPartBucketLevel(PredicateBuilder.and(first, first)))
                .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");

        Predicate different = builder.notEqual(0, BinaryString.fromString("{1, 20}"));
        assertThat(readPartBucketLevel(PredicateBuilder.and(different, first)))
                .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");
        assertThat(readPartBucketLevel(PredicateBuilder.and(first, different)))
                .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");
    }

    @Test
    public void testBucketFilterOrder() throws Exception {
        write(table, GenericRow.of(3, 1, 10, 1));

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        Predicate lower = builder.greaterThan(1, 0);
        Predicate upper = builder.lessThan(1, 2);
        assertThat(readPartBucketLevel(PredicateBuilder.and(lower, upper)))
                .containsExactly("{1, 10}-1-0");
        assertThat(readPartBucketLevel(PredicateBuilder.and(upper, lower)))
                .containsExactly("{1, 10}-1-0");
    }

    @Test
    public void testLevelFilterOrder() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        Predicate lower = builder.greaterThan(5, 0);
        Predicate upper = builder.lessThan(5, 3);
        assertThat(readPartBucketLevel(PredicateBuilder.and(lower, upper))).isEmpty();
        assertThat(readPartBucketLevel(PredicateBuilder.and(upper, lower))).isEmpty();
    }

    private List<String> readPartBucketLevel(Predicate predicate) throws IOException {
        ReadBuilder readBuilder = filesTable.newReadBuilder().withFilter(predicate);
        List<String> rows = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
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
    public void testPartitionPatternPushdown() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        for (Predicate predicate :
                Arrays.asList(
                        builder.like(0, BinaryString.fromString("%10}")),
                        builder.like(0, BinaryString.fromString("%10%")),
                        builder.like(0, BinaryString.fromString("{_, 10}")),
                        builder.notLike(0, BinaryString.fromString("{_, 20}")),
                        builder.startsWith(0, BinaryString.fromString("{2")).negate().get(),
                        builder.endsWith(0, BinaryString.fromString("20}")).negate().get(),
                        builder.contains(0, BinaryString.fromString("20")).negate().get())) {
            ReadBuilder readBuilder = filesTable.newReadBuilder().withFilter(predicate);
            assertThat(readBuilder.newScan().plan().splits()).hasSize(1);
            assertThat(readPartBucketLevel(predicate))
                    .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");
        }

        Predicate none = builder.notLike(0, BinaryString.fromString("{%"));
        ReadBuilder readBuilder = filesTable.newReadBuilder().withFilter(none);
        assertThat(readBuilder.newScan().plan().splits()).isEmpty();
        assertThat(readPartBucketLevel(none)).isEmpty();
    }

    @Test
    public void testPartitionManifestPruning() throws Exception {
        Identifier id = identifier("PartitionPruning");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .partitionKeys("pt")
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable partitioned = getTable(id);
        write(partitioned, GenericRow.of(1, BinaryString.fromString("a")));
        write(partitioned, GenericRow.of(2, BinaryString.fromString("b")));
        write(
                partitioned,
                GenericRow.of(3, BinaryString.fromString("a0")),
                GenericRow.of(4, BinaryString.fromString("a1")));
        filesTable = new FilesTable(partitioned);

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        Predicate aboveA = builder.greaterThan(0, BinaryString.fromString("{a}"));
        assertThat(filteredManifestCount(partitioned, aboveA)).isEqualTo(2);
        assertThat(readPartBucketLevel(aboveA))
                .containsExactlyInAnyOrder("{b}-0-0", "{a0}-0-0", "{a1}-0-0");
        Predicate prefix = builder.startsWith(0, BinaryString.fromString("{b"));
        assertThat(filteredManifestCount(partitioned, prefix)).isEqualTo(1);
        assertThat(readPartBucketLevel(prefix)).containsExactly("{b}-0-0");

        // Closing braces change the order of a string and its extensions.
        write(
                partitioned,
                GenericRow.of(5, BinaryString.fromString("c")),
                GenericRow.of(6, BinaryString.fromString("ca")),
                GenericRow.of(7, BinaryString.fromString("d")),
                GenericRow.of(8, BinaryString.fromString("da")));
        Predicate range =
                builder.between(
                        0, BinaryString.fromString("{c0}"), BinaryString.fromString("{cz}"));
        assertThat(readPartBucketLevel(range)).containsExactly("{ca}-0-0");
        assertThat(readPartBucketLevel(builder.greaterThan(0, BinaryString.fromString("{dz}"))))
                .isEmpty();
        Predicate missing = builder.startsWith(0, BinaryString.fromString("{dz"));
        assertThat(filteredManifestCount(partitioned, missing)).isZero();

        // A suffix starting with '~' sorts after the closing brace.
        write(
                partitioned,
                GenericRow.of(9, BinaryString.fromString("e")),
                GenericRow.of(10, BinaryString.fromString("e~")));
        assertThat(readPartBucketLevel(builder.greaterThan(0, BinaryString.fromString("{e}"))))
                .containsExactly("{e~}-0-0");

        // Both bounds are "a", but the same manifest also contains the null partition.
        write(
                partitioned,
                GenericRow.of(11, BinaryString.fromString("a")),
                GenericRow.of(12, null));
        assertThat(readPartBucketLevel(builder.startsWith(0, BinaryString.fromString("{nu"))))
                .containsExactly("{null}-0-0");

        // The closing brace can belong to the displayed partition or to the key itself.
        write(
                partitioned,
                GenericRow.of(13, BinaryString.fromString("d}x")),
                GenericRow.of(14, BinaryString.fromString("d}y")));
        Predicate withBrace = builder.startsWith(0, BinaryString.fromString("{d}"));
        assertThat(readPartBucketLevel(withBrace))
                .containsExactlyInAnyOrder("{d}-0-0", "{d}x}-0-0", "{d}y}-0-0");
    }

    @Test
    public void testDatePartitionManifestPruning() throws Exception {
        Identifier id = identifier("DatePartitionPruning");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.DATE())
                        .partitionKeys("pt")
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable partitioned = getTable(id);
        int leapDay = DateTimeUtils.parseDate("2024-02-29");
        write(partitioned, GenericRow.of(1, leapDay - 2), GenericRow.of(2, leapDay - 1));
        write(partitioned, GenericRow.of(3, leapDay), GenericRow.of(4, leapDay + 1));
        filesTable = new FilesTable(partitioned);

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        Predicate march = builder.startsWith(0, BinaryString.fromString("{2024-03"));
        // Both manifests contain multiple dates. Match the prefix on individual partitions.
        assertThat(filteredManifestCount(partitioned, march)).isEqualTo(2);
        assertThat(readPartBucketLevel(march)).containsExactly("{2024-03-01}-0-0");

        Predicate range = builder.greaterThan(0, BinaryString.fromString("{2024-02-29}"));
        assertThat(filteredManifestCount(partitioned, range)).isEqualTo(1);
        assertThat(readPartBucketLevel(range)).containsExactly("{2024-03-01}-0-0");

        Predicate missing = builder.greaterThan(0, BinaryString.fromString("{2024-03-01}"));
        assertThat(filteredManifestCount(partitioned, missing)).isZero();
        assertThat(readPartBucketLevel(missing)).isEmpty();

        write(partitioned, GenericRow.of(5, leapDay - 3), GenericRow.of(6, null));
        assertThat(filteredManifestCount(partitioned, missing)).isZero();
        assertThat(readPartBucketLevel(missing)).isEmpty();
    }

    private int filteredManifestCount(FileStoreTable partitioned, Predicate predicate) {
        SnapshotReader reader = partitioned.newSnapshotReader();
        PartitionPredicateHelper.applyPartitionFilter(
                reader,
                PartitionPredicateHelper.extractPartitionPredicates(predicate),
                partitioned);
        return reader.manifestsReader().read(null, ScanMode.ALL).filteredManifests.size();
    }

    @Test
    public void testReadWithMultiColumnPartitionBetween() throws Exception {
        write(table, GenericRow.of(1, 1, 20, 1), GenericRow.of(1, 2, 10, 1));

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        BinaryString lower = BinaryString.fromString("{1, 20}");
        BinaryString upper = BinaryString.fromString("{2, 10}");
        // The second partition key cannot be both >= 20 and <= 10.
        assertThat(readPartBucketLevel(builder.between(0, lower, upper))).isEmpty();
        assertThat(readPartBucketLevel(builder.between(0, lower, lower).negate().get()))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{2, 10}-0-0", "{2, 20}-0-0", "{2, 20}-0-0");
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

        assertThat(
                        readPartBucketLevel(
                                buildInPredicate(
                                        BinaryString.fromString("{01, 10}"),
                                        BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{1, 10}-1-0", "{2, 20}-0-5");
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
    public void testReadWithMultiColumnPartitionNotIn() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        BinaryString unpartitioned = BinaryString.fromString("{}");
        assertThat(readPartBucketLevel(builder.notEqual(0, unpartitioned)))
                .containsExactlyInAnyOrder(
                        "{1, 10}-0-0", "{1, 10}-0-0", "{2, 20}-0-0", "{2, 20}-0-0");

        List<Object> excluded = new ArrayList<>();
        excluded.add(BinaryString.fromString("{1, 20}"));
        excluded.add(BinaryString.fromString("{02, 20}"));
        excluded.add(unpartitioned);
        assertThat(readPartBucketLevel(builder.notIn(0, excluded)))
                .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");

        // Above the short IN threshold, NOT IN is a single leaf.
        for (int i = 3; i <= 20; i++) {
            excluded.add(BinaryString.fromString("{" + i + ", 10}"));
        }
        assertThat(readPartBucketLevel(builder.notIn(0, excluded)))
                .containsExactly("{1, 10}-0-0", "{1, 10}-0-0");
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
    public void testFilesPlanListsPartitionsOnce() throws Exception {
        TableScan.Plan plan = filesTable.newScan().plan();
        dropSecondPartition();

        List<Split> splits = plan.splits();
        assertThat(splits).hasSize(2);
        assertThat(plan.splits()).isSameAs(splits);
        assertThat(filesTable.newScan().plan().splits()).hasSize(1);
    }

    @Test
    public void testTimeTravelListsPartitionsDroppedLater() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(2L);
        table.createTag("tag2", 2L);
        dropSecondPartition();

        assertThat(readPartBucketLevel(null))
                .containsExactlyInAnyOrder("{1, 10}-0-0", "{1, 10}-0-0");
        String timestamp = Long.toString(snapshotManager.snapshot(2L).timeMillis());
        assertThat(read(filesTable, Pair.of(CoreOptions.SCAN_SNAPSHOT_ID, "2")))
                .containsExactlyInAnyOrderElementsOf(expectedRow);
        assertThat(
                        read(
                                filesTable,
                                Pair.of(CoreOptions.SCAN_MODE, "from-snapshot-full"),
                                Pair.of(CoreOptions.SCAN_SNAPSHOT_ID, "2")))
                .containsExactlyInAnyOrderElementsOf(expectedRow);
        assertThat(read(filesTable, Pair.of(CoreOptions.SCAN_VERSION, "tag2")))
                .containsExactlyInAnyOrderElementsOf(expectedRow);
        assertThat(read(filesTable, Pair.of(CoreOptions.SCAN_TIMESTAMP_MILLIS, timestamp)))
                .containsExactlyInAnyOrderElementsOf(expectedRow);
        assertThat(read(filesTable, Pair.of(CoreOptions.SCAN_CREATION_TIME_MILLIS, timestamp)))
                .containsExactlyInAnyOrderElementsOf(expectedRow);

        filesTable =
                (FilesTable)
                        filesTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "tag2"));
        assertThat(read(filesTable)).containsExactlyInAnyOrderElementsOf(expectedRow);
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{2, 20}")))
                .containsExactlyInAnyOrder("{2, 20}-0-0", "{2, 20}-0-0");
        assertThat(
                        readPartBucketLevel(
                                buildInPredicate(
                                        BinaryString.fromString("{9, 90}"),
                                        BinaryString.fromString("{2, 20}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-0", "{2, 20}-0-0");
        assertThat(readPartBucketLevel(builder.greaterThan(0, BinaryString.fromString("{1, 10}"))))
                .containsExactlyInAnyOrder("{2, 20}-0-0", "{2, 20}-0-0");
    }

    @Test
    public void testTimeTravelListsPartitionsOverwrittenLater() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(2L);
        table.createTag("tag2", 2L);
        // Statically overwrite the whole table with only partition {1, 10}.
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
        assertThat(read(filesTable, Pair.of(CoreOptions.SCAN_TAG_NAME, "tag2")))
                .containsExactlyInAnyOrderElementsOf(expectedRow);
    }

    @Test
    public void testWatermarkListsPartitionsDroppedLater() throws Exception {
        try (StreamTableWrite writer = table.newWrite(commitUser);
                TableCommitImpl commit = (TableCommitImpl) table.newCommit(commitUser)) {
            writer.write(GenericRow.of(3, 1, 10, 5));
            ManifestCommittable batch = new ManifestCommittable(1L, 100L);
            writer.prepareCommit(true, 1L).forEach(batch::addFileCommittable);
            commit.commit(batch);
        }
        List<InternalRow> expected = getExpectedResult(3L);
        dropSecondPartition();
        assertThat(read(filesTable, Pair.of(CoreOptions.SCAN_WATERMARK, "100")))
                .containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testTimeTravelIncludesLevelZeroFiles() throws Exception {
        Identifier id = identifier("levels");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("p", DataTypes.INT())
                        .primaryKey("pk", "p")
                        .partitionKeys("p")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .option(CoreOptions.MERGE_ENGINE.key(), "first-row")
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable levels = getTable(id);
        write(levels, ioManager, GenericRow.of(1, 1));
        filesTable =
                new FilesTable(
                        levels.copy(
                                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1")));
        assertThat(readPartBucketLevel(null)).containsExactly("{1}-0-0");
    }

    @Test
    public void testFileMonitorIgnoresMissingTag() throws Exception {
        assertThat(
                        read(
                                filesTable,
                                Pair.of(CoreOptions.STREAM_SCAN_MODE, "file-monitor"),
                                Pair.of(CoreOptions.SCAN_TAG_NAME, "missing")))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult(2L));
    }

    @ParameterizedTest
    @CsvSource({
        "scan.snapshot-id,999",
        "scan.watermark,999",
        "scan.timestamp,invalid",
        "scan.mode,from-creation-timestamp",
        "scan.file-creation-time-millis,bad"
    })
    public void testInvalidScanOnlyFailsForMatchingPartitions(String option, String value)
            throws Exception {
        filesTable = (FilesTable) filesTable.copy(Collections.singletonMap(option, value));
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{9, 90}"))).isEmpty();
        assertThatThrownBy(() -> readPartBucketLevel(builder.equal(0, "{1, 10}")))
                .isInstanceOf(RuntimeException.class);
    }

    @ParameterizedTest
    @CsvSource({
        "scan.bucket,no",
        "stream-scan-mode,compact-bucket-table",
        "stream-scan-mode,bad",
        "full-compaction.delta-commits,0"
    })
    public void testInvalidCompactedScanOnlyFailsForMatchingPartitions(String option, String value)
            throws Exception {
        compact(table, row(2, 20), 0);
        dropSecondPartition();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), "compacted-full");
        options.put(option, value);
        filesTable = (FilesTable) filesTable.copy(options);
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{2, 20}"))).isEmpty();
        assertThatThrownBy(() -> readPartBucketLevel(builder.equal(0, "{1, 10}")))
                .isInstanceOf(RuntimeException.class);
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

    @Test
    public void testFallbackBranchFilesTable() throws Exception {
        table.createBranch("backup");
        FileStoreTable backup = table.switchToBranch("backup");
        // Write a partition that exists only on backup, and also write a conflicting row on backup
        // for {2, 20} (main already has {1, 10} and {2, 20}).
        write(backup, GenericRow.of(10, 3, 30, 99), GenericRow.of(20, 2, 20, 88));
        compact(backup, row(2, 20), 0);

        FilesTable fallbackFilesTable =
                new FilesTable(new FallbackReadFileStoreTable(table, backup, true));
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);

        // Unfiltered query lists partitions from both main and backup, while {2, 20} stays on main.
        List<InternalRow> allRows = read(fallbackFilesTable);
        List<String> partitions =
                allRows.stream().map(r -> r.getString(0).toString()).collect(Collectors.toList());
        assertThat(partitions).contains("{1, 10}", "{2, 20}", "{3, 30}");
        // {2, 20} must come from main (level 0, min_key [1]/[2]), not backup (compacted level 5).
        assertThat(
                        allRows.stream()
                                .filter(r -> "{2, 20}".equals(r.getString(0).toString()))
                                .map(r -> r.getInt(5)))
                .containsOnly(0);

        // Filtered query on fallback-only partition {3, 30} returns the backup file.
        List<InternalRow> fallbackOnlyRows =
                readWithPredicate(fallbackFilesTable, builder.equal(0, "{3, 30}"));
        assertThat(fallbackOnlyRows).hasSize(1);
        assertThat(fallbackOnlyRows.get(0).getString(0).toString()).isEqualTo("{3, 30}");

        // Filtering by level=5 must not fall back to backup for {2, 20} which exists on main.
        assertThat(
                        readWithPredicate(
                                fallbackFilesTable,
                                PredicateBuilder.and(
                                        builder.equal(0, "{2, 20}"), builder.equal(5, 5))))
                .isEmpty();

        // Filtering by bucket=1 on {2, 20} must preserve main priority even if main has only
        // bucket 0 or different bucket files.
        assertThat(
                        readWithPredicate(
                                fallbackFilesTable,
                                PredicateBuilder.and(
                                        builder.equal(0, "{2, 20}"), builder.equal(1, 1))))
                .isEmpty();
    }

    @Test
    public void testFallbackBranchUsesBranchLocalSchemaForStats() throws Exception {
        table.createBranch("backup");
        table.schemaManager()
                .copyWithBranch("backup")
                .commitChanges(SchemaChange.setOption("snapshot.num-retained.min", "5"));
        FileStoreTable backup = table.switchToBranch("backup");
        write(backup, GenericRow.of(10, 3, 30, 99));

        FilesTable fallbackFilesTable =
                new FilesTable(new FallbackReadFileStoreTable(table, backup, true));
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);

        List<InternalRow> rows = readWithPredicate(fallbackFilesTable, builder.equal(0, "{3, 30}"));
        assertThat(rows).hasSize(1);
        InternalRow row = rows.get(0);
        // Schema ID 1 exists only on backup; stats must use backup's SchemaManager.
        assertThat(row.getLong(4)).isEqualTo(1L);
        assertThat(row.getString(11).toString()).contains("col1=99");
        assertThat(row.getString(12).toString()).contains("col1=99");
    }

    private List<InternalRow> readWithPredicate(FilesTable targetTable, Predicate predicate)
            throws IOException {
        ReadBuilder readBuilder = targetTable.newReadBuilder().withFilter(predicate);
        List<InternalRow> rows = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(rows::add);
        return rows;
    }
}
