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
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.UpperTransform;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.io.DataFileTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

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

        // Like List.of on JDK 9+, this list rejects null even for contains.
        List<Object> literals =
                new ArrayList<Object>() {
                    @Override
                    public boolean contains(Object value) {
                        return super.contains(Objects.requireNonNull(value));
                    }
                };
        literals.add(BinaryString.fromString("{1}"));
        DataField partition = FileKeyRangesTable.TABLE_TYPE.getFields().get(0);
        Predicate predicate =
                new LeafPredicate(Equal.INSTANCE, partition.type(), 0, partition.name(), literals);
        assertThat(readPartBucketLevel(predicate)).containsExactlyInAnyOrderElementsOf(rows);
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
    public void testPartitionFilterOrder() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        Predicate first = builder.equal(0, BinaryString.fromString("{1}"));
        Predicate second = builder.equal(0, BinaryString.fromString("{2}"));
        assertThat(readPartBucketLevel(PredicateBuilder.and(first, second))).isEmpty();
        assertThat(readPartBucketLevel(PredicateBuilder.and(second, first))).isEmpty();

        Predicate prefix = builder.startsWith(0, BinaryString.fromString("{1"));
        assertThat(readPartBucketLevel(PredicateBuilder.and(prefix, second))).isEmpty();
        assertThat(readPartBucketLevel(PredicateBuilder.and(second, prefix))).isEmpty();
    }

    @Test
    public void testNullablePartitionRange() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .partitionKeys("pt")
                        .option("bucket", "-1")
                        .build();
        catalog.createTable(identifier("NullablePartition"), schema, false);
        FileStoreTable nullable = getTable(identifier("NullablePartition"));
        write(nullable, GenericRow.of(1, 1), GenericRow.of(2, null), GenericRow.of(3, 0));
        fileKeyRangesTable = new FileKeyRangesTable(nullable);

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        BinaryString nullPartition = BinaryString.fromString("{null}");
        assertThat(readPartBucketLevel(builder.equal(0, nullPartition)))
                .containsExactly("{null}-0-0");
        assertThat(readPartBucketLevel(builder.notEqual(0, nullPartition)))
                .containsExactlyInAnyOrder("{0}-0-0", "{1}-0-0");
        assertThat(
                        readPartBucketLevel(
                                builder.between(0, BinaryString.fromString("{1}"), nullPartition)))
                .isEmpty();
        Predicate range = builder.greaterOrEqual(0, BinaryString.fromString("{1}"));
        assertThat(readPartBucketLevel(range)).containsExactly("{1}-0-0");
        Predicate different = builder.notEqual(0, BinaryString.fromString("{1}"));
        assertThat(readPartBucketLevel(PredicateBuilder.and(different, range))).isEmpty();
    }

    @Test
    public void testNullableStringPartitionFilter() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .partitionKeys("pt")
                        .option("bucket", "-1")
                        .build();
        catalog.createTable(identifier("NullableStringPartition"), schema, false);
        FileStoreTable nullable = getTable(identifier("NullableStringPartition"));
        write(
                nullable,
                GenericRow.of(1, null),
                GenericRow.of(2, BinaryString.fromString("null")),
                GenericRow.of(3, BinaryString.fromString("a")));
        fileKeyRangesTable = new FileKeyRangesTable(nullable);

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        BinaryString partition = BinaryString.fromString("{null}");
        assertThat(readPartBucketLevel(builder.equal(0, partition))).containsExactly("{null}-0-0");
        assertThat(readPartBucketLevel(builder.notEqual(0, partition))).containsExactly("{a}-0-0");

        List<Object> candidates = new ArrayList<>(Collections.nCopies(20, partition));
        candidates.add(BinaryString.fromString("{missing}"));
        assertThat(readPartBucketLevel(builder.in(0, candidates))).containsExactly("{null}-0-0");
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

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        Predicate lower = builder.greaterThan(0, BinaryString.fromString("{1}"));
        BinaryString two = BinaryString.fromString("{02}");
        write(table, GenericRow.of(3, 3, 50));
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.and(inPredicate, lower),
                        PredicateBuilder.and(lower, inPredicate),
                        builder.in(0, Arrays.asList(two, BinaryString.fromString("{4}"))),
                        builder.in(0, Collections.nCopies(21, two)))) {
            assertThat(readPartBucketLevel(filter)).containsExactly("{2}-0-0", "{2}-0-0");
        }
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
    public void testPartitionPatternPushdown() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        for (Predicate predicate :
                Arrays.asList(
                        builder.like(0, BinaryString.fromString("%1}")),
                        builder.like(0, BinaryString.fromString("%1%")),
                        builder.like(0, BinaryString.fromString("_1}")),
                        builder.notLike(0, BinaryString.fromString("{2%")),
                        builder.startsWith(0, BinaryString.fromString("{2")).negate().get())) {
            ReadBuilder readBuilder = fileKeyRangesTable.newReadBuilder().withFilter(predicate);
            assertThat(readBuilder.newScan().plan().splits()).hasSize(1);
            assertThat(readPartBucketLevel(predicate))
                    .extracting(row -> row.split("-")[0])
                    .containsExactly("{1}", "{1}");
        }

        Predicate none = builder.startsWith(0, BinaryString.fromString("{")).negate().get();
        ReadBuilder readBuilder = fileKeyRangesTable.newReadBuilder().withFilter(none);
        assertThat(readBuilder.newScan().plan().splits()).isEmpty();
        assertThat(readPartBucketLevel(none)).isEmpty();
    }

    @Test
    public void testReadWithPartitionRangeScanPushdown() throws Exception {
        write(table, GenericRow.of(3, 20, 50), GenericRow.of(4, 4, 60));

        PredicateBuilder builder = new PredicateBuilder(FileKeyRangesTable.TABLE_TYPE);
        Predicate range =
                builder.between(0, BinaryString.fromString("{1}"), BinaryString.fromString("{3}"));
        ReadBuilder readBuilder = fileKeyRangesTable.newReadBuilder().withFilter(range);
        assertThat(readBuilder.newScan().plan().splits()).hasSize(2);
        for (Predicate filter :
                Arrays.asList(
                        range,
                        PredicateBuilder.and(
                                builder.greaterOrEqual(0, BinaryString.fromString("{1}")),
                                builder.lessOrEqual(0, BinaryString.fromString("{3}"))),
                        builder.lessThan(0, BinaryString.fromString("{4}")))) {
            assertThat(readPartBucketLevel(filter))
                    .extracting(row -> row.split("-")[0])
                    .containsOnly("{1}", "{2}");
        }
        assertThat(readPartBucketLevel(builder.lessThan(0, BinaryString.fromString("{11}"))))
                .extracting(row -> row.split("-")[0])
                .containsOnly("{1}", "{2}", "{4}");
        assertThat(
                        readPartBucketLevel(
                                builder.notIn(
                                        0,
                                        Collections.nCopies(21, BinaryString.fromString("{02}")))))
                .extracting(row -> row.split("-")[0])
                .containsOnly("{1}", "{4}", "{20}");
        assertThat(readPartBucketLevel(range.negate().get()))
                .extracting(row -> row.split("-")[0])
                .containsOnly("{4}", "{20}");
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
