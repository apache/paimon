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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.memory.HeapMemorySegmentPool;
import org.apache.paimon.mergetree.SortBufferWriteBuffer;
import org.apache.paimon.mergetree.localmerge.SortBufferLocalMerger;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.PostponeMergePlan;
import org.apache.paimon.table.source.PostponeMergeReadBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.KeyComparatorSupplier;
import org.apache.paimon.utils.UserDefinedSeqComparator;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Test partial update table. */
public class PartialUpdateTableTest {

    @TempDir public static java.nio.file.Path tempDir;
    private Catalog catalog;
    private final Identifier identifier = Identifier.create("my_db", "my_table");

    @BeforeEach
    public void before() throws Exception {
        Options options = new Options();
        options.set(CatalogOptions.WAREHOUSE, new Path(path()).toUri().toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("my_db", true);
        catalog.createTable(identifier, schema(), true);
    }

    private String path() {
        return tempDir.toString() + "/" + PartialUpdateTableTest.class.getSimpleName();
    }

    private static Schema schema() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("biz_no", DataTypes.INT());
        schemaBuilder.column("customer_id", DataTypes.STRING());
        schemaBuilder.column("payable_amount", DataTypes.INT());
        schemaBuilder.column("g1", DataTypes.INT());
        schemaBuilder.primaryKey("biz_no");
        schemaBuilder.option("bucket", "1");
        schemaBuilder.option("file.format", "parquet");
        schemaBuilder.option("merge-engine", "partial-update");
        schemaBuilder.option("fields.g1.sequence-group", "payable_amount");
        schemaBuilder.option("fields.payable_amount.aggregation-function", "sum");
        schemaBuilder.option("deletion-vectors.enabled", "true");
        schemaBuilder.option("write-buffer-spillable", "true");
        return schemaBuilder.build();
    }

    private static Stream<Arguments> sequenceGroupDeleteColumnOrders() {
        return Stream.of(
                Arguments.of(
                        "id,b,w,a,v",
                        GenericRow.of(1, 10, 3, 10, 2),
                        GenericRow.ofKind(RowKind.DELETE, 1, 20, 3, 20, 2)),
                Arguments.of(
                        "id,a,b,v,w",
                        GenericRow.of(1, 10, 10, 2, 3),
                        GenericRow.ofKind(RowKind.DELETE, 1, 20, 20, 2, 3)));
    }

    @ParameterizedTest(name = "column order {0}")
    @MethodSource("sequenceGroupDeleteColumnOrders")
    public void testSequenceGroupDeletesRowRegardlessOfColumnOrder(
            String columnOrder, GenericRow insert, GenericRow delete) throws Exception {
        Schema.Builder schema = Schema.newBuilder();
        for (String column : columnOrder.split(",")) {
            schema.column(column, DataTypes.INT());
        }
        schema.primaryKey("id")
                .option("bucket", "1")
                .option("write-only", "true")
                .option("merge-engine", "partial-update")
                .option("fields.a.sequence-group", "v")
                .option("fields.b.sequence-group", "w")
                .option("fields.w.aggregate-function", "max")
                .option("partial-update.remove-record-on-sequence-group", "a");
        Identifier id = Identifier.create("my_db", columnOrder.replace(',', '_'));
        catalog.createTable(id, schema.build(), false);
        Table table = catalog.getTable(id);

        StreamWriteBuilder writer = table.newStreamWriteBuilder();
        try (StreamTableWrite write = writer.newWrite();
                StreamTableCommit commit = writer.newCommit()) {
            write.write(insert);
            write.write(delete);
            commit.commit(0, write.prepareCommit(true, 0));
        }

        ReadBuilder read = table.newReadBuilder();
        try (CloseableIterator<InternalRow> rows =
                read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @ParameterizedTest(name = "changelog-producer {0}")
    @ValueSource(strings = {"none", "lookup"})
    public void testNullSequenceGroupInSingleRecord(String changelogProducer) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("d", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("fields.ts.sequence-group", "a")
                        .option("changelog-producer", changelogProducer)
                        .build();
        Identifier id = Identifier.create("my_db", "null_sequence_group_" + changelogProducer);
        catalog.createTable(id, schema, false);
        Table table = catalog.getTable(id);

        StreamWriteBuilder writer = table.newStreamWriteBuilder();
        try (StreamTableWrite write = writer.newWrite();
                StreamTableCommit commit = writer.newCommit()) {
            write.withIOManager(new IOManagerImpl(tempDir.toString()));
            // the only record of key 1 has a null sequence, key 2 gets a second record
            write.write(GenericRow.of(1, 10, null, 7));
            write.write(GenericRow.of(2, 10, null, 7));
            write.write(GenericRow.of(2, null, null, 8));
            commit.commit(0, write.prepareCommit(true, 0));
            assertThat(readRows(table))
                    .containsExactlyInAnyOrder(
                            GenericRow.of(1, null, null, 7), GenericRow.of(2, null, null, 8));

            // an update of another column must not change the result of the group
            write.write(GenericRow.of(1, null, null, 8));
            commit.commit(1, write.prepareCommit(true, 1));
            assertThat(readRows(table))
                    .containsExactlyInAnyOrder(
                            GenericRow.of(1, null, null, 8), GenericRow.of(2, null, null, 8));
        }
    }

    @Test
    public void testNullSequenceGroupWithNotNullField() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("a", DataTypes.INT().notNull())
                        .column("ts", DataTypes.INT())
                        .column("d", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("fields.ts.sequence-group", "a")
                        .build();
        Identifier id = Identifier.create("my_db", "null_sequence_group_not_null");
        catalog.createTable(id, schema, false);
        Table table = catalog.getTable(id);

        StreamWriteBuilder writer = table.newStreamWriteBuilder();
        try (StreamTableWrite write = writer.newWrite();
                StreamTableCommit commit = writer.newCommit()) {
            write.withIOManager(new IOManagerImpl(tempDir.toString()));
            write.write(GenericRow.of(1, 50, 10, 6));
            commit.commit(0, write.prepareCommit(true, 0));

            // 'a' can't be null, so the written record keeps it and the null sequence skips it
            write.write(GenericRow.of(1, 10, null, 7));
            write.write(GenericRow.of(2, 10, null, 7));
            commit.commit(1, write.prepareCommit(true, 1));
            assertThat(readRows(table))
                    .containsExactlyInAnyOrder(
                            GenericRow.of(1, 50, 10, 7), GenericRow.of(2, 10, null, 7));
        }
    }

    @Test
    public void testNullSequenceGroupKeepsNotNullFieldOfOtherGroup() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("s", DataTypes.STRING().notNull())
                        .column("v", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("file.format", "parquet")
                        .option("merge-engine", "partial-update")
                        .option("fields.ts.sequence-group", "a")
                        .option("fields.v.sequence-group", "s")
                        .option("fields.s.aggregate-function", "listagg")
                        .build();
        Identifier id = Identifier.create("my_db", "null_sequence_group_listagg");
        catalog.createTable(id, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);

        // only the group of 'ts' is skipped, the listagg of the other group must not run
        BatchWriteBuilder writer = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writer.newWrite();
                BatchTableCommit commit = writer.newCommit()) {
            write.write(GenericRow.of(1, 10, null, BinaryString.fromString(""), 1));
            commit.commit(write.prepareCommit());
        }

        ReadBuilder read = table.newReadBuilder();
        assertThat(toRows(table.rowType(), read.newRead().createReader(read.newScan().plan())))
                .containsExactly(GenericRow.of(1, null, null, BinaryString.fromString(""), 1));
    }

    @Test
    public void testNullSequenceGroupInPostponeMergeOnRead() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("s", DataTypes.STRING())
                        .column("v", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "-2")
                        .option("postpone.batch-write-fixed-bucket", "false")
                        .option("postpone.merge-on-read", "true")
                        .option("merge-engine", "partial-update")
                        .option("fields.ts.sequence-group", "a")
                        .option("fields.v.sequence-group", "s")
                        .option("fields.s.aggregate-function", "listagg")
                        .build();
        Identifier id = Identifier.create("my_db", "null_sequence_group_postpone");
        catalog.createTable(id, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);

        BatchWriteBuilder writer = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writer.newWrite();
                BatchTableCommit commit = writer.newCommit()) {
            write.write(GenericRow.of(1, 10, null, BinaryString.fromString(""), 1));
            commit.commit(write.prepareCommit());
        }

        // the result of 's' must not depend on whether 'a' is read
        assertThat(readPostponeMerge(table, "s"))
                .containsExactly(GenericRow.of(BinaryString.fromString("")));
        assertThat(readPostponeMerge(table, "a", "s"))
                .containsExactly(GenericRow.of(null, BinaryString.fromString("")));
    }

    @Test
    public void testLocalMergeKeepsRowKindField() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("op", DataTypes.STRING())
                        .column("ts", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("rowkind.field", "op")
                        .option("fields.ts.sequence-group", "op")
                        .option("local-merge-buffer-size", "5m")
                        .build();
        Identifier id = Identifier.create("my_db", "null_sequence_group_local_merge");
        catalog.createTable(id, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);

        // the same local merger as LocalMergeOperator builds for a STRING value column
        TableSchema tableSchema = table.schema();
        CoreOptions options = table.coreOptions();
        RowType valueType = tableSchema.logicalRowType();
        RowType keyType =
                PrimaryKeyTableUtils.addKeyNamePrefix(tableSchema.logicalPrimaryKeysType());
        SortBufferLocalMerger merger =
                new SortBufferLocalMerger(
                        new SortBufferWriteBuffer(
                                keyType,
                                valueType,
                                UserDefinedSeqComparator.create(valueType, options),
                                new HeapMemorySegmentPool(
                                        options.localMergeBufferSize(), options.pageSize()),
                                false,
                                MemorySize.MAX_VALUE,
                                options.localSortMaxNumFileHandles(),
                                options.spillCompressOptions(),
                                null),
                        new KeyComparatorSupplier(keyType).get(),
                        PrimaryKeyTableUtils.createMergeFunctionFactory(tableSchema).create());
        assertThat(
                        merger.put(
                                RowKind.INSERT,
                                BinaryRow.singleColumn(1),
                                GenericRow.of(1, BinaryString.fromString("+I"), null)))
                .isTrue();
        InternalRowSerializer serializer = new InternalRowSerializer(valueType);
        List<InternalRow> merged = new ArrayList<>();
        merger.forEach(row -> merged.add(serializer.copy(row)));
        merger.clear();

        // the writer reads the row kind from 'op' again
        assertThat(merged).hasSize(1);
        assertThat(merged.get(0).getString(1).toString()).isEqualTo("+I");
        BatchWriteBuilder writer = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writer.newWrite();
                BatchTableCommit commit = writer.newCommit()) {
            write.write(merged.get(0));
            commit.commit(write.prepareCommit());
        }

        ReadBuilder read = table.newReadBuilder();
        assertThat(toRows(table.rowType(), read.newRead().createReader(read.newScan().plan())))
                .containsExactly(GenericRow.of(1, null, null));
    }

    private static List<GenericRow> readPostponeMerge(FileStoreTable table, String... fields)
            throws Exception {
        RowType readType = table.rowType().project(fields);
        PostponeMergeReadBuilder builder =
                PostponeMergeReadBuilder.create(table, null).get().withReadType(readType);
        PostponeMergePlan plan = builder.plan();
        assertThat(plan.realSplits()).isEmpty();
        assertThat(plan.postponeSplits()).hasSize(1);
        try (IOManager ioManager = IOManager.create(tempDir.toString())) {
            return toRows(
                    readType,
                    builder.newRead()
                            .withIOManager(ioManager)
                            .createBucketMergeReader(
                                    null,
                                    builder.newRead()
                                            .withIOManager(ioManager)
                                            .createPostponeReader(plan.postponeSplits().get(0))));
        }
    }

    private static List<GenericRow> toRows(RowType rowType, RecordReader<InternalRow> reader)
            throws Exception {
        InternalRow.FieldGetter[] getters =
                InternalRowUtils.createFieldGetters(rowType.getFieldTypes());
        List<GenericRow> result = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> rows = new RecordReaderIterator<>(reader)) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                GenericRow copy = new GenericRow(getters.length);
                for (int i = 0; i < getters.length; i++) {
                    Object field = getters[i].getFieldOrNull(row);
                    copy.setField(
                            i,
                            field instanceof BinaryString ? ((BinaryString) field).copy() : field);
                }
                result.add(copy);
            }
        }
        return result;
    }

    private static List<GenericRow> readRows(Table table) throws Exception {
        ReadBuilder read = table.newReadBuilder();
        List<GenericRow> result = new ArrayList<>();
        try (CloseableIterator<InternalRow> rows =
                read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                GenericRow copy = new GenericRow(row.getFieldCount());
                for (int i = 0; i < row.getFieldCount(); i++) {
                    copy.setField(i, row.isNullAt(i) ? null : row.getInt(i));
                }
                result.add(copy);
            }
        }
        return result;
    }

    @Test
    public void testWriteDeleteRecordWithNoInsertData() throws Exception {
        Table table = catalog.getTable(identifier);
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        try (StreamTableCommit commit = writeBuilder.newCommit();
                StreamTableWrite write = writeBuilder.newWrite()) {
            write.withIOManager(new IOManagerImpl(tempDir.toString()));
            for (int snapshotId = 0; snapshotId < 100; snapshotId++) {
                int bizNo = snapshotId;
                String customerId = String.valueOf(snapshotId);
                int payableAmount = 1;
                int g1 = 1;
                write.write(
                        GenericRow.ofKind(
                                snapshotId == 0 || snapshotId == 10
                                        ? RowKind.DELETE
                                        : RowKind.INSERT,
                                bizNo,
                                BinaryString.fromString(customerId),
                                payableAmount,
                                g1));
                commit.commit(snapshotId, write.prepareCommit(true, snapshotId));
            }
        }

        ReadBuilder builder = table.newReadBuilder();
        TableScan scan = builder.newScan();
        TableScan.Plan plan = scan.plan();

        AtomicInteger i = new AtomicInteger(0);
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(plan)) {
            reader.forEachRemaining(
                    row -> {
                        if (i.get() == 0 || i.get() == 10) {
                            i.incrementAndGet();
                        }
                        int index = i.get();
                        assertThat(row.getInt(0)).isEqualTo(index);
                        assertThat(row.getString(1).toString()).isEqualTo(String.valueOf(index));
                        assertThat(row.getInt(2)).isEqualTo(1);
                        assertThat(row.getInt(3)).isEqualTo(1);
                        i.incrementAndGet();
                    });
        }
    }
}
