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
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for {@link BinlogTable}. */
public class BinlogTableTest extends TableTestBase {

    @Test
    public void testSwitchToBranchPreservesBinlog() throws Exception {
        String name = "events";
        catalog.createTable(
                identifier(name),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier(name));
        table.createBranch("dev");
        write(table, GenericRow.of(1));
        write(table.switchToBranch("dev"), GenericRow.of(2));

        DataTable main = (DataTable) catalog.getTable(identifier(name + "$binlog"));
        DataTable dev =
                (DataTable) catalog.getTable(new Identifier(database, name, "dev", "binlog"));
        InternalRow expected =
                GenericRow.of(BinaryString.fromString("+I"), new GenericArray(new Object[] {2}));
        assertThat(read(dev)).containsExactly(expected);
        DataTable switched = main.switchToBranch("dev");
        assertThat(read(switched)).containsExactly(expected);
        assertThat(switched.rowType()).isEqualTo(dev.rowType());
        assertThat(switched.name()).isEqualTo(dev.name());
    }

    @Test
    public void testReadBatchSizerPropagatesToDataRead() {
        FileStoreTable wrapped = mock(FileStoreTable.class);
        InnerTableRead dataRead = mock(InnerTableRead.class);
        when(wrapped.options()).thenReturn(Collections.emptyMap());
        when(wrapped.rowType()).thenReturn(RowType.of(DataTypes.INT()));
        when(wrapped.newRead()).thenReturn(dataRead);
        when(dataRead.forceKeepDelete()).thenReturn(dataRead);
        ReadBatchSizer sizer = new ReadBatchSizer();

        new BinlogTable(wrapped).newRead().withReadBatchSizer(sizer);

        verify(dataRead).withReadBatchSizer(sizer);
    }

    @Test
    public void testReadBinlogFromLatest() throws Exception {
        BinlogTable binlogTable = createBinlogTable("binlog_table", false);
        assertThat(binlogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "pk", "pt", "col1");

        List<InternalRow> result = read(binlogTable);
        List<InternalRow> expectRow = getExpectedResult();
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectRow);
    }

    @Test
    public void testReadIncrementalDiff() throws Exception {
        BinlogTable table = createBinlogTable("binlog_diff", false);
        List<InternalRow> rows =
                read(
                        table,
                        new int[] {0, 3},
                        Pair.of(CoreOptions.INCREMENTAL_BETWEEN, "2,3"),
                        Pair.of(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE, "diff"));
        assertThat(rows)
                .containsExactly(
                        GenericRow.of(
                                BinaryString.fromString("+I"), new GenericArray(new Object[] {5})));
    }

    @Test
    public void testStreamingReadOverwrite() throws Exception {
        String name = "binlog_overwrite";
        catalog.createTable(
                identifier(name),
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", "1")
                        .option(CoreOptions.STREAMING_READ_OVERWRITE.key(), "true")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier(name));
        write(table, GenericRow.of(1, 10));
        long nextSnapshotId = table.snapshotManager().latestSnapshotId() + 1;
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(1, 20));
            commit.commit(write.prepareCommit());
        }

        ReadBuilder readBuilder =
                catalog.getTable(identifier(name + "$binlog"))
                        .newReadBuilder()
                        .withProjection(new int[] {0, 2});
        StreamTableScan scan = readBuilder.newStreamScan();
        scan.restore(nextSnapshotId);
        TableScan.Plan plan = scan.plan();
        assertThat(plan.splits())
                .singleElement()
                .isInstanceOfSatisfying(
                        IncrementalSplit.class, split -> assertThat(split.isStreaming()).isTrue());
        assertThat(readRows(readBuilder, plan, false))
                .containsExactly(
                        GenericRow.of(
                                BinaryString.fromString("-D"), new GenericArray(new Object[] {10})),
                        GenericRow.of(
                                BinaryString.fromString("+I"),
                                new GenericArray(new Object[] {20})));
    }

    @Test
    public void testExecuteFilter() throws Exception {
        BinlogTable table = createBinlogTable("binlog_filter", false);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        int kind = builder.indexOf("rowkind");
        Predicate before = builder.equal(kind, BinaryString.fromString("-U"));
        Predicate insert = builder.equal(kind, BinaryString.fromString("+I"));

        assertThat(readWithFilter(table, before, false))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult());
        assertThat(readWithFilter(table, null, true))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult());
        assertThat(readWithFilter(table, before, true)).isEmpty();
        assertThat(readWithFilter(table, insert, true, 2, 1))
                .containsExactly(
                        GenericRow.of(
                                new GenericArray(new Object[] {3}),
                                new GenericArray(new Object[] {2})));
    }

    @Test
    public void testArrayFilterOnPartitionColumn() throws Exception {
        BinlogTable table = createBinlogTable("binlog_partition_filter", false);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter = builder.arrayContains(builder.indexOf("pt"), 2);

        int col = builder.indexOf("col1");
        GenericRow expected = GenericRow.of(new GenericArray(new Object[] {6}));
        assertThat(readWithFilter(table, filter, false, col)).contains(expected);
        assertThat(readWithFilter(table, filter, true, col)).containsExactly(expected);

        ReadBuilder limited =
                table.newReadBuilder()
                        .withFilter(filter)
                        .withProjection(new int[] {col})
                        .withLimit(1);
        assertThat(readRows(limited, limited.newScan().plan(), true)).containsExactly(expected);
    }

    @Test
    public void testReadSequenceNumberWithTableOption() throws Exception {
        BinlogTable binlogTable = createBinlogTable("binlog_table_with_seq", true);
        assertThat(binlogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "_SEQUENCE_NUMBER", "pk", "pt", "col1");

        List<InternalRow> result = read(binlogTable);
        List<InternalRow> expectRow = getExpectedResultWithSequenceNumber();
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectRow);

        PredicateBuilder builder = new PredicateBuilder(binlogTable.rowType());
        Predicate filter = builder.equal(builder.indexOf("_SEQUENCE_NUMBER"), 2L);
        assertThat(readWithFilter(binlogTable, filter, true, 4))
                .containsExactly(GenericRow.of(new GenericArray(new Object[] {6})));
    }

    @Test
    public void testReadSequenceNumberWithAlterTable() throws Exception {
        String tableName = "binlog_table_alter_seq";
        // Create table without sequence-number option
        BinlogTable binlogTable = createBinlogTable(tableName, false);
        assertThat(binlogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "pk", "pt", "col1");

        // Add sequence-number option via alterTable
        catalog.alterTable(
                identifier(tableName),
                SchemaChange.setOption(
                        CoreOptions.TABLE_READ_SEQUENCE_NUMBER_ENABLED.key(), "true"),
                false);

        // Re-fetch the binlog table to get updated schema
        Identifier binlogTableId =
                identifier(tableName + SYSTEM_TABLE_SPLITTER + BinlogTable.BINLOG);
        BinlogTable updatedBinlogTable = (BinlogTable) catalog.getTable(binlogTableId);

        // Verify schema now includes _SEQUENCE_NUMBER
        assertThat(updatedBinlogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "_SEQUENCE_NUMBER", "pk", "pt", "col1");

        List<InternalRow> result = read(updatedBinlogTable);
        List<InternalRow> expectRow = getExpectedResultWithSequenceNumber();
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectRow);
    }

    @Test
    public void testStreamingUpdateWithSequenceNumber() throws Exception {
        String tableName = "binlog_stream_with_seq";
        catalog.createTable(
                identifier(tableName),
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .primaryKey("pk")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option(CoreOptions.TABLE_READ_SEQUENCE_NUMBER_ENABLED.key(), "true")
                        .option("bucket", "1")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier(tableName));
        BinaryString before = BinaryString.fromString("before");
        BinaryString after = BinaryString.fromString("after");
        write(table, GenericRow.of(1, before));
        long nextSnapshotId = table.snapshotManager().latestSnapshotId() + 1;
        write(
                table,
                GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, before),
                GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, after));

        BinlogTable binlogTable =
                (BinlogTable)
                        catalog.getTable(
                                identifier(tableName + SYSTEM_TABLE_SPLITTER + BinlogTable.BINLOG));
        StreamTableScan scan = binlogTable.newReadBuilder().newStreamScan();
        scan.restore(nextSnapshotId);
        TableScan.Plan plan = scan.plan();
        assertThat(plan.splits()).hasSize(1);
        assertThat(((DataSplit) plan.splits().get(0)).isStreaming()).isTrue();

        BinaryString rowKind = BinaryString.fromString(RowKind.UPDATE_AFTER.shortString());
        GenericArray keys = new GenericArray(new Object[] {1, 1});
        GenericArray values = new GenericArray(new Object[] {before, after});
        assertStreamingUpdate(
                binlogTable.newReadBuilder(), plan, GenericRow.of(rowKind, 1L, keys, values));
        assertStreamingUpdate(
                binlogTable.newReadBuilder().withProjection(new int[] {3, 1, 0}),
                plan,
                GenericRow.of(values, 1L, rowKind));
        assertStreamingUpdate(
                binlogTable.newReadBuilder().withProjection(new int[] {0, 3}),
                plan,
                GenericRow.of(rowKind, values));

        PredicateBuilder builder = new PredicateBuilder(binlogTable.rowType());
        Predicate update = builder.equal(0, rowKind);
        Predicate hasBefore = builder.arrayContains(3, before);
        ReadBuilder matching =
                binlogTable
                        .newReadBuilder()
                        .withFilter(PredicateBuilder.and(update, hasBefore))
                        .withProjection(new int[] {3});
        assertThat(readRows(matching, plan, true)).containsExactly(GenericRow.of(values));
        ReadBuilder nonMatching =
                binlogTable
                        .newReadBuilder()
                        .withFilter(builder.equal(0, BinaryString.fromString("-U")));
        assertThat(readRows(nonMatching, plan, true)).isEmpty();
    }

    private List<InternalRow> readWithFilter(
            BinlogTable table, Predicate predicate, boolean executeFilter, int... projection)
            throws Exception {
        ReadBuilder builder = table.newReadBuilder().withFilter(predicate);
        if (projection.length > 0) {
            builder.withProjection(projection);
        }
        return readRows(builder, builder.newScan().plan(), executeFilter);
    }

    private List<InternalRow> readRows(
            ReadBuilder builder, TableScan.Plan plan, boolean executeFilter) throws Exception {
        TableRead read = builder.newRead();
        if (executeFilter) {
            read.executeFilter();
        }
        InternalRowSerializer serializer = new InternalRowSerializer(builder.readType());
        List<InternalRow> rows = new ArrayList<>();
        read.createReader(plan).forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }

    private void assertStreamingUpdate(
            ReadBuilder readBuilder, TableScan.Plan plan, InternalRow expected) throws Exception {
        assertThat(readRows(readBuilder, plan, false)).containsExactly(expected);
    }

    private BinlogTable createBinlogTable(String tableName, boolean enableSequenceNumber)
            throws Exception {
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        FileIO fileIO = LocalFileIO.create();

        Schema.Builder schemaBuilder =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option("bucket", "1");
        if (enableSequenceNumber) {
            schemaBuilder.option(CoreOptions.TABLE_READ_SEQUENCE_NUMBER_ENABLED.key(), "true");
        }

        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(fileIO, tablePath), schemaBuilder.build());
        FileStoreTable table =
                FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);

        writeTestData(table);

        Identifier binlogTableId =
                identifier(tableName + SYSTEM_TABLE_SPLITTER + BinlogTable.BINLOG);
        return (BinlogTable) catalog.getTable(binlogTableId);
    }

    private void writeTestData(FileStoreTable table) throws Exception {
        write(table, GenericRow.ofKind(RowKind.INSERT, 1, 1, 1));
        write(table, GenericRow.ofKind(RowKind.DELETE, 1, 1, 1));
        write(table, GenericRow.ofKind(RowKind.INSERT, 1, 2, 5));
        write(table, GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 5));
        write(table, GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 2, 6));
        write(table, GenericRow.ofKind(RowKind.INSERT, 2, 3, 1));
    }

    private List<InternalRow> getExpectedResult() {
        List<InternalRow> expectedRow = new ArrayList<>();
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.DELETE.shortString()),
                        new GenericArray(new Object[] {1}),
                        new GenericArray(new Object[] {1}),
                        new GenericArray(new Object[] {1})));
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.UPDATE_AFTER.shortString()),
                        new GenericArray(new Object[] {1}),
                        new GenericArray(new Object[] {2}),
                        new GenericArray(new Object[] {6})));
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.INSERT.shortString()),
                        new GenericArray(new Object[] {2}),
                        new GenericArray(new Object[] {3}),
                        new GenericArray(new Object[] {1})));
        return expectedRow;
    }

    private List<InternalRow> getExpectedResultWithSequenceNumber() {
        List<InternalRow> expectedRow = new ArrayList<>();
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.DELETE.shortString()),
                        1L,
                        new GenericArray(new Object[] {1}),
                        new GenericArray(new Object[] {1}),
                        new GenericArray(new Object[] {1})));
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.UPDATE_AFTER.shortString()),
                        2L,
                        new GenericArray(new Object[] {1}),
                        new GenericArray(new Object[] {2}),
                        new GenericArray(new Object[] {6})));
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.INSERT.shortString()),
                        0L,
                        new GenericArray(new Object[] {2}),
                        new GenericArray(new Object[] {3}),
                        new GenericArray(new Object[] {1})));
        return expectedRow;
    }
}
