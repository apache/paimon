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
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FallbackReadFileStoreTable.FallbackSplit;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for {@link AuditLogTable}. */
public class AuditLogTableTest extends TableTestBase {

    @Test
    public void testReadBatchSizerPropagatesToDataRead() {
        FileStoreTable wrapped = mock(FileStoreTable.class);
        InnerTableRead dataRead = mock(InnerTableRead.class);
        when(wrapped.options()).thenReturn(Collections.emptyMap());
        when(wrapped.rowType()).thenReturn(RowType.of(DataTypes.INT()));
        when(wrapped.newRead()).thenReturn(dataRead);
        when(dataRead.forceKeepDelete()).thenReturn(dataRead);
        ReadBatchSizer sizer = new ReadBatchSizer();

        new AuditLogTable(wrapped).newRead().withReadBatchSizer(sizer);

        verify(dataRead).withReadBatchSizer(sizer);
    }

    @Test
    public void testReadAuditLogFromLatest() throws Exception {
        AuditLogTable auditLogTable = createAuditLogTable("audit_table", false);
        assertThat(auditLogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "pk", "pt", "col1");
        List<InternalRow> expectRow = getExpectedResult();
        List<InternalRow> result = read(auditLogTable);
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectRow);
    }

    @Test
    public void testExecuteFilter() throws Exception {
        AuditLogTable table = createAuditLogTable("audit_filter", false);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        int kind = builder.indexOf("rowkind");
        Predicate before = builder.equal(kind, BinaryString.fromString("-U"));
        Predicate insert = builder.equal(kind, BinaryString.fromString("+I"));

        assertThat(readWithFilter(table, before, false))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult());
        assertThat(readWithFilter(table, null, true))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult());
        assertThat(readWithFilter(table, before, true)).isEmpty();
        assertThat(readWithFilter(table, insert, true, 2, 1)).containsExactly(GenericRow.of(3, 2));

        Predicate update = builder.equal(kind, BinaryString.fromString("+U"));
        Predicate partition = builder.greaterOrEqual(builder.indexOf("pt"), 2);
        Predicate mixed = PredicateBuilder.and(partition, update);
        for (Predicate filter : Arrays.asList(update, mixed)) {
            ReadBuilder limited =
                    table.newReadBuilder()
                            .withFilter(filter)
                            .withProjection(new int[] {builder.indexOf("pk")})
                            .withLimit(1);
            assertThat(readRows(limited, true)).as("%s", filter).containsExactly(GenericRow.of(1));
        }

        assertThat(table.newScan().withLimit(1).plan().splits()).hasSize(1);
        assertThat(table.newScan().withLimit(1).withFilter(partition).plan().splits()).hasSize(1);
        assertThat(table.newScan().withLimit(1).withFilter(mixed).plan().splits()).hasSize(2);
    }

    @Test
    public void testExecuteFilterWithUnprojectedFields() throws Exception {
        catalog.createTable(
                identifier("t"),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .build(),
                false);
        FileStoreTable base = (FileStoreTable) catalog.getTable(identifier("t"));
        write(base, GenericRow.of(1, 1), GenericRow.of(2, 2));
        AuditLogTable table = new AuditLogTable(base);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        int id = builder.indexOf("id");
        int kind = builder.indexOf("rowkind");
        Predicate value = builder.equal(builder.indexOf("v"), 1);
        Predicate delete = builder.equal(kind, BinaryString.fromString("-D"));
        Predicate insert = builder.equal(kind, BinaryString.fromString("+I"));

        assertThat(readWithFilter(table, value, true, id)).containsExactly(GenericRow.of(1));
        assertThat(readWithFilter(table, delete, true, id)).isEmpty();
        assertThat(readWithFilter(table, PredicateBuilder.and(delete, value), true, id)).isEmpty();
        assertThat(readWithFilter(table, PredicateBuilder.and(insert, value), true, id))
                .containsExactly(GenericRow.of(1));
        assertThat(readWithFilter(table, PredicateBuilder.or(delete, value), true, id))
                .containsExactly(GenericRow.of(1));
    }

    @Test
    public void testResetFilterWithProjection() throws Exception {
        AuditLogTable table = createAuditLogTable("audit_reset_filter", false);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        InnerTableRead read = table.newRead().withReadType(table.rowType().project(new int[] {1}));
        read.withFilter(builder.equal(0, BinaryString.fromString("+I"))).executeFilter();
        TableScan.Plan plan = table.newReadBuilder().newScan().plan();
        List<Integer> keys = new ArrayList<>();
        read.createReader(plan).forEachRemaining(row -> keys.add(row.getInt(0)));
        assertThat(keys).containsExactly(2);

        read.withFilter((Predicate) null);
        keys.clear();
        read.createReader(plan)
                .forEachRemaining(
                        row -> {
                            assertThat(row.getFieldCount()).isEqualTo(1);
                            keys.add(row.getInt(0));
                        });
        assertThat(keys).containsExactlyInAnyOrder(1, 1, 2);
    }

    @Test
    public void testSnapshotReaderDisablesIndexFileHandler() throws Exception {
        AuditLogTable auditLogTable = createAuditLogTable("audit_table_index_handler", false);

        assertThat(auditLogTable.newSnapshotReader().indexFileHandler()).isNull();
    }

    @Test
    public void testReadAuditLogWithPrimaryKeySortedIndex() throws Exception {
        String tableName = "audit_table_with_sorted_index";
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        FileIO fileIO = LocalFileIO.create();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(fileIO, tablePath),
                        Schema.newBuilder()
                                .column("pk", DataTypes.INT())
                                .column("score", DataTypes.INT())
                                .primaryKey("pk")
                                .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                                .option(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "score")
                                .build());
        FileStoreTable dataTable = FileStoreTableFactory.create(fileIO, tablePath, tableSchema);
        write(dataTable, ioManager, GenericRow.of(1, 10));
        write(dataTable, ioManager, GenericRow.of(2, 20));
        compact(dataTable, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        Snapshot snapshot = dataTable.snapshotManager().latestSnapshot();
        assertThat(
                        dataTable
                                .store()
                                .newIndexFileHandler()
                                .scanSourceIndexes(snapshot, BinaryRow.EMPTY_ROW, 0))
                .isNotEmpty();

        AuditLogTable auditLogTable =
                (AuditLogTable)
                        catalog.getTable(
                                identifier(
                                        tableName
                                                + SYSTEM_TABLE_SPLITTER
                                                + AuditLogTable.AUDIT_LOG));
        PredicateBuilder predicateBuilder = new PredicateBuilder(auditLogTable.rowType());
        ReadBuilder readBuilder =
                auditLogTable.newReadBuilder().withFilter(predicateBuilder.equal(2, 10));
        TableScan.Plan plan = readBuilder.newScan().plan();
        assertThat(plan.splits()).isNotEmpty().noneMatch(IndexedSplit.class::isInstance);
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(ignored -> {});
        }
    }

    @Test
    public void testChainTableAuditLogPreservesChainScan() throws Exception {
        Path tablePath = new Path(String.format("%s/%s.db/chain_audit_table", warehouse, database));
        FileIO fileIO = LocalFileIO.create();
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("dt", DataTypes.STRING())
                        .column("pk", DataTypes.STRING())
                        .column("v", DataTypes.STRING())
                        .partitionKeys("dt")
                        .primaryKey("dt", "pk")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option(CoreOptions.MERGE_ENGINE.key(), "deduplicate")
                        .option(CoreOptions.SEQUENCE_FIELD.key(), "v")
                        .build());

        FileStoreTable initialTable =
                FileStoreTableFactory.create(
                        fileIO,
                        tablePath,
                        schemaManager.latest().get(),
                        CatalogEnvironment.empty());
        initialTable.createBranch("snapshot");
        initialTable.createBranch("delta");
        List<SchemaChange> chainOptions =
                Arrays.asList(
                        SchemaChange.setOption("chain-table.enabled", "true"),
                        SchemaChange.setOption("scan.fallback-snapshot-branch", "snapshot"),
                        SchemaChange.setOption("scan.fallback-delta-branch", "delta"),
                        SchemaChange.setOption("partition.timestamp-pattern", "$dt"),
                        SchemaChange.setOption("partition.timestamp-formatter", "yyyyMMdd"));
        schemaManager.commitChanges(chainOptions);
        new FileSystemSchemaManager(fileIO, tablePath, "snapshot").commitChanges(chainOptions);
        new FileSystemSchemaManager(fileIO, tablePath, "delta").commitChanges(chainOptions);

        FileStoreTable snapshotTable = branchTable(fileIO, tablePath, "snapshot");
        FileStoreTable deltaTable = branchTable(fileIO, tablePath, "delta");
        write(
                snapshotTable,
                ioManager,
                GenericRow.of(
                        BinaryString.fromString("20240101"),
                        BinaryString.fromString("k"),
                        BinaryString.fromString("snapshot")));
        write(
                deltaTable,
                ioManager,
                GenericRow.of(
                        BinaryString.fromString("20240102"),
                        BinaryString.fromString("k"),
                        BinaryString.fromString("delta")));

        FileStoreTable chainTable =
                FileStoreTableFactory.create(
                        fileIO,
                        tablePath,
                        schemaManager.latest().get(),
                        CatalogEnvironment.empty());
        AuditLogTable auditLogTable = new AuditLogTable(chainTable);
        PredicateBuilder predicateBuilder = new PredicateBuilder(auditLogTable.rowType());
        TableScan.Plan plan =
                auditLogTable
                        .newReadBuilder()
                        .withFilter(predicateBuilder.equal(1, BinaryString.fromString("20240102")))
                        .newScan()
                        .plan();

        assertThat(plan.splits())
                .singleElement()
                .satisfies(
                        split -> {
                            assertThat(split).isInstanceOf(FallbackSplit.class);
                            assertThat(((FallbackSplit) split).wrapped())
                                    .isInstanceOf(ChainSplit.class);
                        });
    }

    @Test
    public void testReadSequenceNumberWithTableOption() throws Exception {
        AuditLogTable auditLogTable = createAuditLogTable("audit_table_with_seq", true);
        assertThat(auditLogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "_SEQUENCE_NUMBER", "pk", "pt", "col1");

        List<InternalRow> result = read(auditLogTable);
        List<InternalRow> expectRow = getExpectedResultWithSequenceNumber();
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectRow);

        PredicateBuilder builder = new PredicateBuilder(auditLogTable.rowType());
        Predicate filter = builder.equal(builder.indexOf("_SEQUENCE_NUMBER"), 2L);
        assertThat(readWithFilter(auditLogTable, filter, true, 4, 2))
                .containsExactly(GenericRow.of(6, 1));
    }

    @Test
    public void testReadBaseTableAfterAuditLogDoesNotIncludeSequenceNumber() throws Exception {
        String tableName = "audit_table_share_check";
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        FileIO fileIO = LocalFileIO.create();

        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(fileIO, tablePath),
                        Schema.newBuilder()
                                .column("pk", DataTypes.INT())
                                .column("pt", DataTypes.INT())
                                .column("col1", DataTypes.INT())
                                .partitionKeys("pt")
                                .primaryKey("pk", "pt")
                                .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                                .option("bucket", "1")
                                .option(
                                        CoreOptions.TABLE_READ_SEQUENCE_NUMBER_ENABLED.key(),
                                        "true")
                                .build());
        FileStoreTable baseTable =
                FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);
        writeTestData(baseTable);

        // Wrap in AuditLogTable, this should NOT mutate the shared underlying options map.
        AuditLogTable auditLogTable = new AuditLogTable(baseTable);
        assertThat(auditLogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "_SEQUENCE_NUMBER", "pk", "pt", "col1");

        // Base table row type must remain unchanged - no leaked `_SEQUENCE_NUMBER` field.
        assertThat(baseTable.rowType().getFieldNames()).containsExactly("pk", "pt", "col1");
        assertThat(baseTable.options())
                .doesNotContainKey(CoreOptions.KEY_VALUE_SEQUENCE_NUMBER_ENABLED.key());
    }

    @Test
    public void testReadSequenceNumberWithAlterTable() throws Exception {
        String tableName = "audit_table_alter_seq";
        // Create table without sequence-number option
        AuditLogTable auditLogTable = createAuditLogTable(tableName, false);
        assertThat(auditLogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "pk", "pt", "col1");

        // Add sequence-number option via alterTable
        catalog.alterTable(
                identifier(tableName),
                SchemaChange.setOption(
                        CoreOptions.TABLE_READ_SEQUENCE_NUMBER_ENABLED.key(), "true"),
                false);

        // Re-fetch the audit_log table to get updated schema
        Identifier auditLogTableId =
                identifier(tableName + SYSTEM_TABLE_SPLITTER + AuditLogTable.AUDIT_LOG);
        AuditLogTable updatedAuditLogTable = (AuditLogTable) catalog.getTable(auditLogTableId);

        // Verify schema now includes _SEQUENCE_NUMBER
        assertThat(updatedAuditLogTable.rowType().getFieldNames())
                .containsExactly("rowkind", "_SEQUENCE_NUMBER", "pk", "pt", "col1");

        List<InternalRow> result = read(updatedAuditLogTable);
        List<InternalRow> expectRow = getExpectedResultWithSequenceNumber();
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectRow);
    }

    private List<InternalRow> readWithFilter(
            AuditLogTable table, Predicate predicate, boolean executeFilter, int... projection)
            throws Exception {
        ReadBuilder builder = table.newReadBuilder().withFilter(predicate);
        if (projection.length > 0) {
            builder.withProjection(projection);
        }
        return readRows(builder, executeFilter);
    }

    private List<InternalRow> readRows(ReadBuilder builder, boolean executeFilter)
            throws Exception {
        TableRead read = builder.newRead();
        if (executeFilter) {
            read.executeFilter();
        }
        InternalRowSerializer serializer = new InternalRowSerializer(builder.readType());
        List<InternalRow> rows = new ArrayList<>();
        read.createReader(builder.newScan().plan())
                .forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }

    private AuditLogTable createAuditLogTable(String tableName, boolean enableSequenceNumber)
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

        Identifier auditLogTableId =
                identifier(tableName + SYSTEM_TABLE_SPLITTER + AuditLogTable.AUDIT_LOG);
        return (AuditLogTable) catalog.getTable(auditLogTableId);
    }

    private FileStoreTable branchTable(FileIO fileIO, Path tablePath, String branch) {
        TableSchema branchSchema =
                new FileSystemSchemaManager(fileIO, tablePath, branch)
                        .latest()
                        .orElseThrow(AssertionError::new);
        Options dynamicOptions = new Options();
        dynamicOptions.set(CoreOptions.BRANCH, branch);
        return FileStoreTableFactory.create(
                fileIO, tablePath, branchSchema, dynamicOptions, CatalogEnvironment.empty());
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
                GenericRow.of(BinaryString.fromString(RowKind.DELETE.shortString()), 1, 1, 1));
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.UPDATE_AFTER.shortString()), 1, 2, 6));
        expectedRow.add(
                GenericRow.of(BinaryString.fromString(RowKind.INSERT.shortString()), 2, 3, 1));
        return expectedRow;
    }

    private List<InternalRow> getExpectedResultWithSequenceNumber() {
        List<InternalRow> expectedRow = new ArrayList<>();
        expectedRow.add(
                GenericRow.of(BinaryString.fromString(RowKind.DELETE.shortString()), 1L, 1, 1, 1));
        expectedRow.add(
                GenericRow.of(
                        BinaryString.fromString(RowKind.UPDATE_AFTER.shortString()), 2L, 1, 2, 6));
        expectedRow.add(
                GenericRow.of(BinaryString.fromString(RowKind.INSERT.shortString()), 0L, 2, 3, 1));
        return expectedRow;
    }
}
