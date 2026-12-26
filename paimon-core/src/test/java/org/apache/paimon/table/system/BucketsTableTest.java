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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.UpperTransform;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Projection;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.table.system.BucketsTable.BUCKETS;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link BucketsTable}. */
public class BucketsTableTest extends TableTestBase {

    private Table bucketsTable;

    @BeforeEach
    public void before() throws Exception {
        String tableName = "MyTable";
        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "2")
                        .build();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(new FileSystemSchemaManager(fileIO, tablePath), schema);
        FileStoreTable table =
                FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);

        bucketsTable = catalog.getTable(identifier(tableName + SYSTEM_TABLE_SPLITTER + BUCKETS));

        write(table, GenericRow.of(1, 1, 1), GenericRow.of(1, 2, 5));
        write(table, GenericRow.of(1, 1, 3), GenericRow.of(1, 2, 4));
    }

    @Test
    public void testBucketsTable() throws Exception {
        assertThat(read(bucketsTable, new int[] {0, 1, 2, 4}))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("{1}"), 0, 2L, 2L),
                        GenericRow.of(BinaryString.fromString("{2}"), 0, 2L, 2L));
    }

    @Test
    public void testBucketsTableWithPartitionFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);

        Predicate filter = builder.equal(0, BinaryString.fromString("{1}"));
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4}))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("{1}"), 0, 2L, 2L));

        filter = builder.equal(0, BinaryString.fromString("{2}"));
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4}))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("{2}"), 0, 2L, 2L));

        filter =
                builder.in(
                        0,
                        Arrays.asList(
                                BinaryString.fromString("{1}"), BinaryString.fromString("{2}")));
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4}))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("{1}"), 0, 2L, 2L),
                        GenericRow.of(BinaryString.fromString("{2}"), 0, 2L, 2L));

        filter = builder.equal(0, BinaryString.fromString("{999}"));
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4})).isEmpty();
    }

    @Test
    public void testBucketsTableWithPartitionTransformFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);
        DataField partitionField = BucketsTable.TABLE_TYPE.getFields().get(0);
        UpperTransform upperPartition =
                new UpperTransform(
                        Collections.singletonList(
                                new FieldRef(0, partitionField.name(), partitionField.type())));

        Predicate filter = builder.equal(upperPartition, BinaryString.fromString("{2}"));
        assertThat(readWithFilter(bucketsTable, filter, new int[] {1, 2, 4}))
                .containsExactlyInAnyOrder(GenericRow.of(0, 2L, 2L));
    }

    @Test
    public void testBucketsTableWithPartitionRangeFilter() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier("RangeTable"), schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier("RangeTable"));
        write(table, GenericRow.of(1, 9), GenericRow.of(1, 10));
        Table rangeBucketsTable =
                catalog.getTable(identifier("RangeTable" + SYSTEM_TABLE_SPLITTER + BUCKETS));

        // The scan compares partition values as integers, so 10 > 9 although '{10}' < '{9}'.
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);
        Predicate lower = builder.greaterThan(0, BinaryString.fromString("{9}"));
        assertThat(readWithFilter(rangeBucketsTable, lower, new int[] {0}))
                .containsExactly(GenericRow.of(BinaryString.fromString("{10}")));

        write(table, GenericRow.of(1, 11));
        Predicate upper = builder.lessThan(0, BinaryString.fromString("{11}"));
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.and(lower, upper), PredicateBuilder.and(upper, lower))) {
            assertThat(readWithFilter(rangeBucketsTable, filter, new int[] {0}))
                    .containsExactly(GenericRow.of(BinaryString.fromString("{10}")));
        }
    }

    @Test
    public void testUnpartitionedTableFilter() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier("Unpartitioned"), schema, false);
        FileStoreTable table = getTable(identifier("Unpartitioned"));
        write(table, GenericRow.of(1));

        Table buckets = new BucketsTable(table);
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);
        int[] projection = {builder.indexOf("record_count")};
        BinaryString partition = BinaryString.fromString("{}");
        assertThat(readWithFilter(buckets, builder.greaterOrEqual(0, partition), projection))
                .containsExactly(GenericRow.of(1L));
        assertThat(readWithFilter(buckets, builder.greaterThan(0, partition), projection))
                .isEmpty();
    }

    @Test
    public void testPartitionWithDelimiter() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier("StringPartition"), schema, false);
        FileStoreTable table = getTable(identifier("StringPartition"));
        write(
                table,
                GenericRow.of(1, BinaryString.fromString("a, b")),
                GenericRow.of(2, BinaryString.fromString("c")),
                GenericRow.of(3, BinaryString.fromString("a, ")));

        Table buckets = new BucketsTable(table);
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);
        BinaryString partition = BinaryString.fromString("{a, b}");
        assertThat(readWithFilter(buckets, builder.between(0, partition, partition), new int[] {0}))
                .containsExactly(GenericRow.of(partition));
        assertThat(readWithFilter(buckets, builder.equal(0, "{a, }"), new int[] {0}))
                .containsExactly(GenericRow.of(BinaryString.fromString("{a, }")));

        List<Object> candidates = new ArrayList<>(Collections.nCopies(20, partition));
        candidates.add(BinaryString.fromString("{missing}"));
        assertThat(readWithFilter(buckets, builder.in(0, candidates), new int[] {0}))
                .containsExactly(GenericRow.of(partition));
    }

    @Test
    public void testBucketsTableWithBucketFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);

        Predicate filter = builder.equal(1, 0);
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4}))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("{1}"), 0, 2L, 2L),
                        GenericRow.of(BinaryString.fromString("{2}"), 0, 2L, 2L));

        filter = builder.equal(1, 1);
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4})).isEmpty();
    }

    @Test
    public void testPartitionFilterOrder() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);
        Predicate first = builder.equal(0, BinaryString.fromString("{1}"));
        Predicate second = builder.equal(0, BinaryString.fromString("{2}"));
        int[] projection = {builder.indexOf("record_count")};
        assertThat(readWithFilter(bucketsTable, PredicateBuilder.and(first, second), projection))
                .isEmpty();
        assertThat(readWithFilter(bucketsTable, PredicateBuilder.and(second, first), projection))
                .isEmpty();

        Predicate lower = builder.greaterThan(0, BinaryString.fromString("{1}"));
        Predicate different = builder.notEqual(0, BinaryString.fromString("{02}"));
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.and(different, lower),
                        PredicateBuilder.and(lower, different))) {
            assertThat(readWithFilter(bucketsTable, filter, projection)).isEmpty();
        }
    }

    @Test
    public void testBucketFilterOrder() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "4")
                        .build();
        catalog.createTable(identifier("FourBuckets"), schema, false);
        InternalRow[] rows = new InternalRow[64];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(i, i);
        }
        write(getTable(identifier("FourBuckets")), rows);

        Table table = catalog.getTable(identifier("FourBuckets" + SYSTEM_TABLE_SPLITTER + BUCKETS));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        int bucket = builder.indexOf("bucket");
        int count = builder.indexOf("record_count");
        Predicate lower = builder.greaterThan(bucket, 0);
        Predicate upper = builder.lessThan(bucket, 3);
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.and(lower, upper),
                        PredicateBuilder.and(upper, lower),
                        PredicateBuilder.and(
                                builder.greaterOrEqual(bucket, 1),
                                builder.lessOrEqual(bucket, 2)))) {
            assertThat(readWithFilter(table, filter, new int[] {bucket}))
                    .containsExactly(GenericRow.of(1), GenericRow.of(2));
            assertThat(readWithFilter(table, filter, new int[] {count})).hasSize(2);
        }

        Predicate empty =
                PredicateBuilder.and(builder.greaterThan(bucket, 2), builder.lessThan(bucket, 1));
        assertThat(readWithFilter(table, empty, null)).isEmpty();
        Predicate combined = PredicateBuilder.and(lower, upper, builder.greaterThan(count, 64L));
        assertThat(readWithFilter(table, combined, new int[] {bucket})).isEmpty();
    }

    @Test
    public void testBucketsTableWithCombinedFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(BucketsTable.TABLE_TYPE);

        Predicate filter =
                PredicateBuilder.and(
                        builder.equal(0, BinaryString.fromString("{1}")), builder.equal(1, 0));
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4}))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("{1}"), 0, 2L, 2L));

        filter =
                PredicateBuilder.and(
                        builder.equal(0, BinaryString.fromString("{1}")), builder.equal(1, 1));
        assertThat(readWithFilter(bucketsTable, filter, new int[] {0, 1, 2, 4})).isEmpty();
    }

    private List<InternalRow> readWithFilter(Table table, Predicate filter, int[] projection)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(filter);
        if (projection != null) {
            readBuilder.withProjection(projection);
        }
        RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer =
                new InternalRowSerializer(
                        projection == null
                                ? table.rowType()
                                : Projection.of(projection).project(table.rowType()));
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
