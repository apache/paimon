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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.UpperTransform;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InstantiationUtil;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.io.DataFileTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FileKeyRangesTable}. */
public class FileKeyRangesTableTest extends TableTestBase {

    private static final String TABLE_NAME = "MyTable";

    private FileStoreTable table;
    private FileKeyRangesTable fileKeyRangesTable;

    @BeforeEach
    public void before() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("col", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "2")
                        .build();
        catalog.createTable(identifier(TABLE_NAME), schema, false);
        table = (FileStoreTable) catalog.getTable(identifier(TABLE_NAME));

        Identifier fileKeyRangesId =
                identifier(TABLE_NAME + SYSTEM_TABLE_SPLITTER + FileKeyRangesTable.FILE_KEY_RANGES);
        fileKeyRangesTable = (FileKeyRangesTable) catalog.getTable(fileKeyRangesId);

        // snapshot 1: write two partitions
        write(table, GenericRow.of(1, 1, 10), GenericRow.of(1, 2, 20));
        // snapshot 2: write more rows
        write(table, GenericRow.of(2, 1, 30), GenericRow.of(2, 2, 40));
    }

    @Test
    public void testKeyRangesAtTagBeforeTruncate() throws Exception {
        table.createTag("first", 1L);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.truncateTable();
        }

        assertThat(read(fileKeyRangesTable)).isEmpty();
        assertThat(
                        read(
                                fileKeyRangesTable.copy(
                                        Collections.singletonMap("scan.tag-name", "first"))))
                .extracting(row -> row.getString(0).toString())
                .containsExactlyInAnyOrder("{1}", "{2}");
    }

    @Test
    public void testReadOnlyFilesSelectedAtPlanning() throws Exception {
        ReadBuilder reader =
                fileKeyRangesTable
                        .copy(
                                Collections.singletonMap(
                                        "scan.timestamp-millis", String.valueOf(Long.MAX_VALUE)))
                        .newReadBuilder();
        List<Split> splits = reader.newScan().plan().splits();
        write(table, GenericRow.of(3, 1, 50), GenericRow.of(3, 3, 60));

        List<String> partitions = new ArrayList<>();
        for (Split split : splits) {
            Split restored = InstantiationUtil.clone(split);
            reader.newRead()
                    .createReader(restored)
                    .forEachRemaining(row -> partitions.add(row.getString(0).toString()));
        }
        assertThat(partitions).containsExactlyInAnyOrder("{1}", "{1}", "{2}", "{2}");
    }

    @Test
    public void testSnapshotDoesNotAddFallbackOnlyPartitions() throws Exception {
        table.createBranch("backup");
        table.schemaManager()
                .copyWithBranch("backup")
                .commitChanges(SchemaChange.setOption("snapshot.num-retained.min", "5"));
        FileStoreTable backup = table.switchToBranch("backup");
        write(backup, GenericRow.of(10, 3, 99));
        write(table, GenericRow.of(11, 1, 99));

        FileKeyRangesTable ranges =
                new FileKeyRangesTable(new FallbackReadFileStoreTable(table, backup, true));
        assertThat(read(ranges.copy(Collections.singletonMap("scan.snapshot-id", "3"))))
                .extracting(row -> row.getString(0).toString())
                .containsExactlyInAnyOrder("{1}", "{1}", "{1}", "{2}", "{2}");
    }

    @Test
    public void testReadBasic() throws Exception {
        List<String> rows = readPartBucketLevel(null);
        assertThat(rows).isNotEmpty();

        // verify that file_path, min_key and max_key fields are readable
        ReadBuilder rb = fileKeyRangesTable.newReadBuilder();
        rb.newRead()
                .createReader(rb.newScan().plan())
                .forEachRemaining(
                        row -> {
                            // file_path (index 2) should be non-null
                            assertThat(row.getString(2)).isNotNull();
                            // min_key (index 8) and max_key (index 9) should be non-null for
                            // primary key tables
                            assertThat(row.getString(8)).isNotNull();
                            assertThat(row.getString(9)).isNotNull();
                        });
    }

    @Test
    public void testPartitionFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        List<String> rows = readPartBucketLevel(builder.equal(0, BinaryString.fromString("{1}")));
        assertThat(rows).isNotEmpty();
        for (String row : rows) {
            assertThat(row).startsWith("{1}-");
        }
    }

    @Test
    public void testPartitionTransformFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        DataField partitionField = FileKeyRangesTable.TABLE_TYPE.getFields().get(0);
        UpperTransform upperPartition =
                new UpperTransform(
                        Collections.singletonList(
                                new FieldRef(0, partitionField.name(), partitionField.type())));
        List<String> rows =
                readPartBucketLevel(builder.equal(upperPartition, BinaryString.fromString("{1}")));
        assertThat(rows).isNotEmpty();
        for (String row : rows) {
            assertThat(row).startsWith("{1}-");
        }
    }

    @Test
    public void testBucketFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        List<String> rows = readPartBucketLevel(builder.equal(1, 0));
        assertThat(rows).isNotEmpty();
        for (String row : rows) {
            String[] parts = row.split("-");
            assertThat(parts[1]).isEqualTo("0");
        }
    }

    @Test
    public void testNullPartitionAndDefaultName() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .partitionKeys("pt")
                        .option("partition.default-name", "01")
                        .build();
        catalog.createTable(identifier("NullablePartition"), schema, false);
        FileStoreTable nullable = getTable(identifier("NullablePartition"));
        write(nullable, GenericRow.of(1, 1), GenericRow.of(2, null), GenericRow.of(3, 0));
        fileKeyRangesTable = new FileKeyRangesTable(nullable);

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.equal(0, "{1, 10}"))).isEmpty();
        assertThat(readPartBucketLevel(builder.equal(0, "{null}"))).containsExactly("{null}-0-0");
        assertThat(readPartBucketLevel(builder.notEqual(0, "{null}")))
                .containsExactlyInAnyOrder("{0}-0-0", "{1}-0-0");
        assertThat(readPartBucketLevel(builder.between(0, "{1}", "{null}"))).isEmpty();
        // The default partition name matches neither the displayed "{null}" nor "{1}".
        assertThat(readPartBucketLevel(builder.equal(0, "{01}"))).isEmpty();
        assertThat(readPartBucketLevel(builder.in(0, Arrays.asList("{01}", "{0}"))))
                .containsExactly("{0}-0-0");

        // Range bounds use the key type even when they match the default partition name.
        assertThat(readPartBucketLevel(builder.lessThan(0, "{01}"))).containsExactly("{0}-0-0");
        assertThat(readPartBucketLevel(builder.between(0, "{01}", "{1}")))
                .containsExactly("{1}-0-0");

        Predicate keep = builder.in(0, Arrays.asList("{null}", "{0}", "{1}"));
        Predicate exclude = builder.notEqual(0, "{1}");
        assertThat(readPartBucketLevel(exclude)).containsExactlyInAnyOrder("{0}-0-0", "{null}-0-0");
        assertThat(readPartBucketLevel(PredicateBuilder.and(exclude, keep)))
                .containsExactlyInAnyOrder("{0}-0-0", "{null}-0-0");
        assertThat(readPartBucketLevel(PredicateBuilder.and(keep, exclude)))
                .containsExactlyInAnyOrder("{0}-0-0", "{null}-0-0");

        List<Object> values = new ArrayList<>(Collections.nCopies(20, "{1}"));
        values.add("{null}");
        assertThat(readPartBucketLevel(builder.notIn(0, values))).containsExactly("{0}-0-0");
    }

    @Test
    public void testBucketFilterOrder() throws Exception {
        write(table, GenericRow.of(3, 1, 50));

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        Predicate lower = builder.greaterThan(1, 0);
        Predicate upper = builder.lessThan(1, 2);
        assertThat(readPartBucketLevel(PredicateBuilder.and(lower, upper)))
                .containsExactly("{1}-1-0");
        assertThat(readPartBucketLevel(PredicateBuilder.and(upper, lower)))
                .containsExactly("{1}-1-0");
    }

    @Test
    public void testLevelFilterOrder() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        Predicate lower = builder.greaterThan(5, 0);
        Predicate upper = builder.lessThan(5, 3);
        assertThat(readPartBucketLevel(PredicateBuilder.and(lower, upper))).isEmpty();
        assertThat(readPartBucketLevel(PredicateBuilder.and(upper, lower))).isEmpty();
    }

    @Test
    public void testLevelFilter() throws Exception {
        // compact to produce level-5 files
        compact(table, row(1), 0);
        compact(table, row(2), 0);

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        List<String> rows = readPartBucketLevel(builder.equal(5, 5));
        assertThat(rows).isNotEmpty();
        for (String row : rows) {
            String[] parts = row.split("-");
            assertThat(parts[2]).isEqualTo("5");
        }
    }

    @Test
    public void testFirstRowId() throws Exception {
        // first_row_id (index 10) is nullable BigInt; for a primary-key table without
        // first_row_id configured it will be null - just verify the field is accessible
        ReadBuilder rb = fileKeyRangesTable.newReadBuilder();
        rb.newRead()
                .createReader(rb.newScan().plan())
                .forEachRemaining(
                        row -> {
                            // accessing index 10 should not throw even if null
                            if (!row.isNullAt(10)) {
                                assertThat(row.getLong(10)).isGreaterThanOrEqualTo(0L);
                            }
                        });
    }

    @Test
    public void testSystemTableName() throws Exception {
        Identifier id =
                identifier(TABLE_NAME + SYSTEM_TABLE_SPLITTER + FileKeyRangesTable.FILE_KEY_RANGES);
        FileKeyRangesTable t = (FileKeyRangesTable) catalog.getTable(id);
        assertThat(t.rowType().getFieldCount()).isEqualTo(11);
    }

    @Test
    public void testPartitionInFilter() throws Exception {
        DataField partitionField = FileKeyRangesTable.TABLE_TYPE.getFields().get(0);
        Predicate inPredicate =
                new LeafPredicate(
                        In.INSTANCE,
                        partitionField.type(),
                        0,
                        partitionField.name(),
                        Arrays.asList(
                                BinaryString.fromString("{1}"), BinaryString.fromString("{2}")));
        List<String> rows = readPartBucketLevel(inPredicate);
        assertThat(rows).isNotEmpty();
        boolean hasPt1 = false;
        boolean hasPt2 = false;
        for (String row : rows) {
            if (row.startsWith("{1}-")) {
                hasPt1 = true;
            }
            if (row.startsWith("{2}-")) {
                hasPt2 = true;
            }
        }
        assertThat(hasPt1).isTrue();
        assertThat(hasPt2).isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 20, 21})
    public void testPartitionInAndNotInAtThreshold(int size) throws Exception {
        write(table, GenericRow.of(1, 20, 50));
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        // Check both the OR of equalities and the native IN predicate.
        List<Object> values =
                new ArrayList<>(Collections.nCopies(size - 1, BinaryString.fromString("{1}")));
        values.add(BinaryString.fromString("{02}"));
        Predicate in = builder.in(0, values);
        Predicate notIn = builder.notIn(0, values);
        assertThat(readPartBucketLevel(in)).containsExactly("{1}-0-0", "{1}-0-0");
        assertThat(readPartBucketLevel(PredicateBuilder.and(in, builder.greaterThan(0, "{1}"))))
                .isEmpty();
        // NOT IN compares displayed strings, so "{02}" does not exclude "{2}".
        assertThat(readPartBucketLevel(notIn))
                .containsExactlyInAnyOrder("{2}-0-0", "{2}-0-0", "{20}-0-0");
        assertThat(readPartBucketLevel(PredicateBuilder.and(in, notIn))).isEmpty();
        assertThat(readPartBucketLevel(PredicateBuilder.and(notIn, in))).isEmpty();
    }

    @Test
    public void testPartitionInWithNullLiteral() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        List<Object> values = Arrays.asList(BinaryString.fromString("{2}"), null);
        assertThat(readPartBucketLevel(builder.in(0, values)))
                .containsExactly("{2}-0-0", "{2}-0-0");
        assertThat(readPartBucketLevel(builder.notIn(0, values))).isEmpty();
        assertThat(readPartBucketLevel(builder.in(0, Collections.emptyList()))).isEmpty();
    }

    @Test
    public void testReadWithRecordCountPostFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        assertThat(readPartBucketLevel(builder.greaterOrEqual(6, 1L))).isNotEmpty();
        assertThat(readPartBucketLevel(builder.greaterThan(6, 100L))).isEmpty();
    }

    @Test
    public void testReadWithSchemaIdPostFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        List<String> baseline = readPartBucketLevel(null);
        assertThat(baseline).isNotEmpty();
        assertThat(readPartBucketLevel(builder.equal(4, 0L))).isEqualTo(baseline);
        assertThat(readPartBucketLevel(builder.equal(4, 9999L))).isEmpty();
    }

    @Test
    public void testReadWithCombinedScanAndPostFilter() throws Exception {
        // partition is scan-pushdown, record_count is post-filter only.
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        Predicate combined =
                PredicateBuilder.and(
                        builder.equal(0, BinaryString.fromString("{1}")),
                        builder.greaterOrEqual(6, 1L));
        List<String> rows = readPartBucketLevel(combined);
        assertThat(rows).isNotEmpty();
        for (String row : rows) {
            assertThat(row).startsWith("{1}-");
        }
        Predicate combinedEmpty =
                PredicateBuilder.and(
                        builder.equal(0, BinaryString.fromString("{1}")),
                        builder.greaterThan(6, 100L));
        assertThat(readPartBucketLevel(combinedEmpty)).isEmpty();
    }

    @Test
    public void testReadWithPartitionRangeScanPushdown() throws Exception {
        write(table, GenericRow.of(3, 11, 50));

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        List<String> rows =
                readPartBucketLevel(builder.lessThan(0, BinaryString.fromString("{11}")));

        assertThat(rows).isNotEmpty();
        for (String row : rows) {
            assertThat(row).doesNotStartWith("{11}-");
        }
        assertThat(rows.stream().anyMatch(r -> r.startsWith("{1}-"))).isTrue();
        assertThat(rows.stream().anyMatch(r -> r.startsWith("{2}-"))).isTrue();
    }

    @Test
    public void testIntegerPartitionFilter() throws Exception {
        write(table, GenericRow.of(1, 20, 50));

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        // Ranges compare integers, while prefixes match the displayed partition.
        Predicate range = builder.between(0, "{1}", "{2}");
        assertThat(readPartBucketLevel(range)).containsOnly("{1}-0-0", "{2}-0-0");
        assertThat(readPartBucketLevel(range.negate().get())).containsExactly("{20}-0-0");
        assertThat(readPartBucketLevel(builder.startsWith(0, "{2")))
                .containsOnly("{2}-0-0", "{20}-0-0");
        String defaultPartition = "{" + table.coreOptions().partitionDefaultName() + "}";
        assertThat(readPartBucketLevel(builder.lessThan(0, defaultPartition))).isEmpty();
        assertThatThrownBy(() -> readPartBucketLevel(builder.between(0, "{1}", "{bad}")))
                .isInstanceOf(NumberFormatException.class);
    }

    private List<String> readPartBucketLevel(Predicate predicate) throws IOException {
        ReadBuilder rb = fileKeyRangesTable.newReadBuilder();
        if (predicate != null) {
            rb = rb.withFilter(predicate);
        }
        List<String> rows = new ArrayList<>();
        rb.newRead()
                .createReader(rb.newScan().plan())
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
}
