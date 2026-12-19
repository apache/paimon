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
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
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
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.PartitionPredicateHelper;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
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
        for (String pattern : Arrays.asList("{1%", "%10}", "%10%", "{_, 10}")) {
            Predicate like = builder.like(0, BinaryString.fromString(pattern));
            assertThat(filesTable.newScan().withFilter(like).plan().splits()).hasSize(1);
            assertThat(readPartitions(like)).as("LIKE %s", pattern).containsOnly("{1, 10}");
            assertThat(readPartitions(like.negate().get()))
                    .as("NOT LIKE %s", pattern)
                    .containsOnly("{2, 20}");
        }
    }

    @Test
    public void testStringPartitionFilter() throws Exception {
        FileStoreTable partitioned = createPartitionedTable("StringPartitions", DataTypes.STRING());
        write(
                partitioned,
                GenericRow.of(1, BinaryString.fromString("a")),
                GenericRow.of(2, BinaryString.fromString("a, b")));
        write(partitioned, GenericRow.of(3, BinaryString.fromString("a}x")));
        filesTable = new FilesTable(partitioned);

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartitions(builder.equal(0, "{a, b}"))).containsExactly("{a, b}");
        // The closing brace can belong to the displayed partition or to the key itself.
        assertThat(readPartitions(builder.startsWith(0, "{a}")))
                .containsExactlyInAnyOrder("{a}", "{a}x}");

        SnapshotReader reader = partitioned.newSnapshotReader();
        Predicate missing = builder.startsWith(0, "{z");
        PartitionPredicateHelper.applyPartitionFilter(
                reader, PartitionPredicateHelper.extractPartitionPredicates(missing), partitioned);
        assertThat(reader.manifestsReader().read(null, ScanMode.ALL).filteredManifests).isEmpty();

        // Both bounds are "a", but the same manifest also contains the null partition.
        write(partitioned, GenericRow.of(4, BinaryString.fromString("a")), GenericRow.of(5, null));
        Predicate equal = builder.equal(0, "{null}");
        assertThat(readPartitions(equal)).containsExactly("{null}");
        assertThat(readPartitions(PredicateBuilder.and(equal, builder.isNotNull(0))))
                .containsExactly("{null}");
        write(partitioned, GenericRow.of(6, BinaryString.fromString("null")));
        assertThat(readPartitions(equal)).containsExactly("{null}", "{null}");

        // Both the null key and the literal string "null" are displayed as "{null}".
        for (int size : new int[] {1, 20, 21}) {
            List<Object> candidates = new ArrayList<>(Collections.nCopies(size - 1, "{missing}"));
            candidates.add("{null}");
            assertThat(readPartitions(builder.in(0, candidates)))
                    .containsExactly("{null}", "{null}");
        }

        // A STRING key can also contain invalid UTF-8 that is replaced when displayed.
        write(partitioned, GenericRow.of(7, BinaryString.fromBytes(new byte[] {'a', (byte) 0xFF})));
        Predicate in = builder.in(0, Arrays.asList("{a, b}", "{a\uFFFD}"));
        assertThat(readPartitions(in)).containsExactlyInAnyOrder("{a, b}", "{a\uFFFD}");

        // Both manifest bounds start with 0xFF, displayed as U+FFFD.
        write(
                partitioned,
                GenericRow.of(8, BinaryString.fromBytes(new byte[] {(byte) 0xFF, ',', ' ', 'a'})),
                GenericRow.of(9, BinaryString.fromBytes(new byte[] {(byte) 0xFF, ',', ' ', 'b'})));
        Predicate like = builder.like(0, BinaryString.fromString("{\uFFFD, a%"));
        assertThat(readPartitions(like)).containsExactly("{\uFFFD, a}");
    }

    @ParameterizedTest
    @CsvSource({
        "0, {00:00:00}, {00:00:01}",
        "1, {00:00:00.1}, {00:00:01.1}",
        "2, {00:00:00.12}, {00:00:01.12}",
        "3, {00:00:00.123}, {00:00:01.123}"
    })
    public void testPartitionInWithTimePrecision(int precision, String first, String second)
            throws Exception {
        FileStoreTable partitioned =
                createPartitionedTable("TimePartitions", DataTypes.TIME(precision));
        // TIME stores milliseconds even when the displayed precision is lower.
        write(partitioned, GenericRow.of(1, 123), GenericRow.of(2, 1123), GenericRow.of(3, 2123));
        filesTable = new FilesTable(partitioned);

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        Predicate in = builder.in(0, Arrays.asList(first, second));
        assertThat(readPartitions(in)).containsExactlyInAnyOrder(first, second);
        Predicate exclude = builder.notEqual(0, second);
        assertThat(readPartitions(PredicateBuilder.and(in, exclude))).containsExactly(first);
        assertThat(readPartitions(PredicateBuilder.and(exclude, in))).containsExactly(first);
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    public void testPartitionInWithOverlappingLocalTimes() throws Exception {
        TimeZone original = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
        try {
            FileStoreTable partitioned =
                    createPartitionedTable(
                            "TimestampPartitions", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3));
            // Both instants display as 01:30 when daylight saving time ends.
            Timestamp first = Timestamp.fromInstant(Instant.parse("2024-11-03T05:30:00Z"));
            Timestamp second = Timestamp.fromInstant(Instant.parse("2024-11-03T06:30:00Z"));
            write(
                    partitioned,
                    GenericRow.of(1, first),
                    GenericRow.of(2, second),
                    GenericRow.of(3, Timestamp.fromEpochMillis(0)));
            filesTable = new FilesTable(partitioned);

            PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
            String repeated = "{2024-11-03 01:30:00.000}";
            assertThat(readPartitions(builder.equal(0, repeated)))
                    .containsExactly(repeated, repeated);
            Predicate in = builder.in(0, Arrays.asList(repeated, "{2024-11-03 10:30:00.000}"));
            assertThat(readPartitions(in)).containsExactly(repeated, repeated);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testPartitionInWithInvalidUtf8() throws Exception {
        FileStoreTable partitioned = createPartitionedTable("BinaryPartitions", DataTypes.BYTES());
        write(
                partitioned,
                GenericRow.of(1, new byte[] {(byte) 0xFF}),
                GenericRow.of(2, new byte[] {'a'}));
        filesTable = new FilesTable(partitioned);

        // The invalid byte is displayed as the Unicode replacement character.
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        assertThat(readPartitions(builder.equal(0, "{\uFFFD}"))).containsExactly("{\uFFFD}");
        Predicate in = builder.in(0, Arrays.asList("{\uFFFD}", "{b}"));
        assertThat(readPartitions(in)).containsExactly("{\uFFFD}");
    }

    private FileStoreTable createPartitionedTable(String name, DataType type) throws Exception {
        Identifier id = identifier(name);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", type)
                        .partitionKeys("pt")
                        .build();
        catalog.createTable(id, schema, false);
        return getTable(id);
    }

    @Test
    public void testReadWithMultiColumnPartitionBetween() throws Exception {
        write(
                table,
                GenericRow.of(1, 1, 20, 1),
                GenericRow.of(1, 1, 3, 1),
                GenericRow.of(1, 2, 10, 1));

        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        String lower = "{1, 20}";
        String upper = "{2, 10}";
        Predicate between = builder.between(0, lower, upper);
        // In the displayed partition string, "{1, 3}" sorts after "{1, 20}".
        assertThat(readPartitions(between))
                .containsExactlyInAnyOrder("{1, 20}", "{1, 3}", "{2, 10}");
        assertThat(readPartitions(between.negate().get())).containsOnly("{1, 10}", "{2, 20}");

        Predicate from = builder.greaterOrEqual(0, lower);
        Predicate to = builder.lessThan(0, upper);
        assertThat(readPartitions(PredicateBuilder.and(from, to)))
                .containsExactlyInAnyOrder("{1, 20}", "{1, 3}");
        assertThat(readPartitions(PredicateBuilder.and(to, from)))
                .containsExactlyInAnyOrder("{1, 20}", "{1, 3}");
    }

    @Test
    public void testMultiColumnPartitionInAndNotIn() throws Exception {
        write(table, GenericRow.of(1, 1, 20, 1));

        // Exclude whole tuples, even when the retained partition shares one key.
        Predicate in =
                buildInPredicate(
                        BinaryString.fromString("{1, 20}"), BinaryString.fromString("{02, 20}"));
        assertThat(readPartitions(in)).containsExactly("{1, 20}");
        assertThat(readPartitions(in.negate().get())).containsOnly("{1, 10}", "{2, 20}");
    }

    @ParameterizedTest
    @ValueSource(strings = {"{unknown, 20}", "{2}"})
    public void testPartitionInFallsBackToDisplayedValues(String invalid) throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FilesTable.TABLE_TYPE);
        BinaryString padded = BinaryString.fromString("{02, 20}");
        BinaryString malformed = BinaryString.fromString(invalid);
        BinaryString valid = BinaryString.fromString("{1, 10}");

        // The entire IN uses the displayed strings, so "{02, 20}" cannot match "{2, 20}".
        Predicate shortIn = builder.in(0, Arrays.asList(malformed, padded, valid));
        assertThat(readPartitions(shortIn)).containsOnly("{1, 10}");
        assertThat(readPartitions(buildInPredicate(malformed, padded, valid)))
                .containsOnly("{1, 10}");
    }

    private List<String> readPartitions(Predicate filter) throws IOException {
        return readWithPredicate(filesTable, filter).stream()
                .map(row -> row.getString(0).toString())
                .collect(Collectors.toList());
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

    @Test
    public void testReadStatsOpensSchemaFileOncePerSplit() throws Exception {
        SchemaReadCountingFileIO fileIO = new SchemaReadCountingFileIO();
        FilesTable countingFilesTable =
                new FilesTable(
                        FileStoreTableFactory.create(fileIO, table.location(), table.schema()));

        // One read for each of the two partition splits.
        assertThat(countSchemaReads(countingFilesTable, fileIO, 4)).isEqualTo(2);
        for (int i = 0; i < 3; i++) {
            write(table, GenericRow.of(3, 1, 10, 1), GenericRow.of(3, 2, 20, 1));
        }
        assertThat(countSchemaReads(countingFilesTable, fileIO, 10)).isEqualTo(2);
    }

    private int countSchemaReads(
            FilesTable filesTable, SchemaReadCountingFileIO fileIO, int expectedFiles)
            throws Exception {
        fileIO.schemaReads.set(0);
        List<InternalRow> rows = read(filesTable);
        assertThat(rows).hasSize(expectedFiles);
        assertThat(rows).allSatisfy(row -> assertThat(row.getString(11).toString()).contains("pk"));
        return fileIO.schemaReads.get();
    }

    private static class SchemaReadCountingFileIO extends LocalFileIO {

        private static final long serialVersionUID = 1L;

        private final AtomicInteger schemaReads = new AtomicInteger();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (path.getName().startsWith("schema-")) {
                schemaReads.incrementAndGet();
            }
            return super.newInputStream(path);
        }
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
