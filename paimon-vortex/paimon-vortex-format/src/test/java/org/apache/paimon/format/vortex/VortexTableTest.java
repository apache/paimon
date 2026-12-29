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

package org.apache.paimon.format.vortex;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.append.AppendCompactCoordinator;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests Vortex files through Paimon tables. */
class VortexTableTest {

    @TempDir java.nio.file.Path tempDir;

    private Catalog catalog;

    @BeforeEach
    void before() throws Exception {
        catalog =
                CatalogFactory.createCatalog(
                        CatalogContext.create(new Path(tempDir.toUri().toString())));
        catalog.createDatabase("db", false);
    }

    @Test
    void testAppendTableHasFileStatsAndFilters() throws Exception {
        FileStoreTable table =
                createTable(
                        "append",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("name", DataTypes.STRING())
                                .option("file.format", "vortex")
                                .option("bucket", "-1")
                                .build());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < 10_000; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString("name-" + i)));
            }
            commit.commit(write.prepareCommit());
        }

        // Without a stats extractor, Paimon silently stored no stats for Vortex files, so scans
        // could never skip one.
        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        DataFileMeta file = splits.get(0).dataFiles().get(0);
        assertThat(file.valueStats().minValues().getInt(0)).isEqualTo(0);
        assertThat(file.valueStats().maxValues().getInt(0)).isEqualTo(9_999);
        assertThat(file.rowCount()).isEqualTo(10_000);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        assertThat(
                        table.newReadBuilder()
                                .withFilter(builder.greaterThan(0, 10_000))
                                .newScan()
                                .plan()
                                .splits())
                .isEmpty();

        List<String> rows = read(table, builder.between(0, 5_000, 5_004));
        assertThat(rows)
                .containsExactly(
                        "5000:name-5000",
                        "5001:name-5001",
                        "5002:name-5002",
                        "5003:name-5003",
                        "5004:name-5004");
    }

    @Test
    void testPrimaryKeyTableWithDeletionVectorsAndFilter() throws Exception {
        FileStoreTable table =
                createTable(
                        "pk",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("name", DataTypes.STRING())
                                .primaryKey("id")
                                .option("file.format", "vortex")
                                .option("bucket", "1")
                                .option("deletion-vectors.enabled", "true")
                                .build());

        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        try (IOManager ioManager = IOManager.create(tempDir.resolve("io").toString());
                StreamTableWrite write = writeBuilder.newWrite();
                StreamTableCommit commit = writeBuilder.newCommit()) {
            write.withIOManager(ioManager);
            for (int i = 0; i < 10_000; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString("v1-" + i)));
            }
            write.compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(0, write.prepareCommit(true, 0));

            // Updating keys of the compacted file marks their old rows in a deletion vector.
            for (int i = 9_990; i < 10_000; i += 3) {
                write.write(GenericRow.of(i, BinaryString.fromString("v2-" + i)));
            }
            write.compact(BinaryRow.EMPTY_ROW, 0, false);
            commit.commit(1, write.prepareCommit(true, 1));
        }

        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        assertThat(splits.get(0).deletionFiles()).isPresent();

        // The filter drops rows natively, so deletion vectors only hit the right rows when the
        // reader reports file positions.
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<String> rows = read(table, builder.greaterOrEqual(0, 9_988));
        List<String> expected = new ArrayList<>();
        for (int i = 9_988; i < 10_000; i++) {
            expected.add(i + ":" + ((i - 9_990) % 3 == 0 && i >= 9_990 ? "v2-" : "v1-") + i);
        }
        assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    void testUserColumnWithRowIndexAliasName() throws Exception {
        // The reader adds the row index to the projection under an alias. A user column can have
        // the same name, and must then keep its own values.
        FileStoreTable table =
                createTable(
                        "alias",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("_PAIMON_VORTEX_ROW_INDEX", DataTypes.BIGINT())
                                .option("file.format", "vortex")
                                .option("bucket", "-1")
                                .build());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < 10; i++) {
                write.write(GenericRow.of(i, i * 100L));
            }
            commit.commit(write.prepareCommit());
        }

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(builder.greaterOrEqual(0, 3));
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        readBuilder
                                .newRead()
                                .executeFilter()
                                .createReader(readBuilder.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                rows.add(row.getInt(0) + ":" + row.getLong(1));
            }
        }

        List<String> expected = new ArrayList<>();
        for (int i = 3; i < 10; i++) {
            expected.add(i + ":" + i * 100L);
        }
        assertThat(rows).containsExactlyElementsOf(expected);
    }

    @Test
    void testAppendTableRowTrackingWithNestedProjectionAndCompaction() throws Exception {
        Identifier identifier = Identifier.create("db", "append_row_tracking");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("label", DataTypes.STRING())
                        .column(
                                "payload",
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "a", DataTypes.INT()),
                                        DataTypes.FIELD(1, "b", DataTypes.INT())))
                        .option("file.format", "vortex")
                        .option("row-tracking.enabled", "true")
                        .option("bucket", "-1")
                        .option("compaction.min.file-num", "2")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(0, BinaryString.fromString("r0"), GenericRow.of(11, 22)));
            write.write(GenericRow.of(1, BinaryString.fromString("r1"), GenericRow.of(33, 44)));
            commit.commit(write.prepareCommit());
        }

        // Uncompacted Vortex file has no physical _ROW_ID or _SEQUENCE_NUMBER.
        DataField payloadField = table.rowType().getField("payload");
        DataField projectedPayload =
                payloadField.newType(
                        ((RowType) payloadField.type()).project(Collections.singletonList("b")));
        RowType nestedWithTracking =
                RowType.of(projectedPayload, SpecialFields.ROW_ID, SpecialFields.SEQUENCE_NUMBER);
        assertThat(readPayloadAndTracking(table, nestedWithTracking))
                .containsExactly("22:0:1", "44:1:1");

        // Projecting only _ROW_ID reads zero physical data columns and still synthesizes row IDs.
        List<Long> rowIds = new ArrayList<>();
        ReadBuilder rowIdOnlyRead =
                table.newReadBuilder().withReadType(RowType.of(SpecialFields.ROW_ID));
        try (RecordReader<InternalRow> reader =
                        rowIdOnlyRead.newRead().createReader(rowIdOnlyRead.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                rowIds.add(iterator.next().getLong(0));
            }
        }
        assertThat(rowIds).containsExactly(0L, 1L);

        // Dropping nested field payload.a and reading the older Vortex file with _ROW_ID.
        catalog.alterTable(
                identifier,
                Collections.singletonList(SchemaChange.dropColumn(new String[] {"payload", "a"})),
                false);
        table = (FileStoreTable) catalog.getTable(identifier);
        DataField evolvedPayload = table.rowType().getField("payload");
        RowType evolvedTracking =
                RowType.of(evolvedPayload, SpecialFields.ROW_ID, SpecialFields.SEQUENCE_NUMBER);
        assertThat(readPayloadAndTracking(table, evolvedTracking))
                .containsExactly("22:0:1", "44:1:1");

        // Write a second file and compact so the compacted Vortex file stores physical _ROW_ID
        // and _SEQUENCE_NUMBER with per-row values from snapshots 1 and 2.
        BatchWriteBuilder secondWriteBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = secondWriteBuilder.newWrite();
                BatchTableCommit commit = secondWriteBuilder.newCommit()) {
            write.write(GenericRow.of(2, BinaryString.fromString("r2"), GenericRow.of(66)));
            commit.commit(write.prepareCommit());
        }

        AppendCompactCoordinator coordinator = new AppendCompactCoordinator(table, false);
        List<AppendCompactTask> tasks = coordinator.run();
        assertThat(tasks).hasSize(1);
        BaseAppendFileStoreWrite storeWrite =
                ((AppendOnlyFileStoreTable) table).store().newWrite("compact");
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            storeWrite.withWriteType(SpecialFields.rowTypeWithRowTracking(table.rowType()));
            List<CommitMessage> compacted = new ArrayList<>();
            for (AppendCompactTask task : tasks) {
                compacted.add(task.doCompact(table, storeWrite));
            }
            commit.commit(compacted);
        } finally {
            storeWrite.close();
        }

        List<DataSplit> compactedSplits = table.newSnapshotReader().read().dataSplits();
        assertThat(compactedSplits).hasSize(1);
        assertThat(compactedSplits.get(0).dataFiles()).hasSize(1);
        assertThat(readPayloadAndTracking(table, evolvedTracking))
                .containsExactlyInAnyOrder("22:0:1", "44:1:1", "66:2:2");
    }

    @Test
    void testDataEvolutionTableWithNestedProjectionAndRowTracking() throws Exception {
        FileStoreTable table =
                createTable(
                        "de_nested_row_tracking",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column(
                                        "payload",
                                        DataTypes.ROW(
                                                DataTypes.FIELD(0, "a", DataTypes.INT()),
                                                DataTypes.FIELD(1, "b", DataTypes.INT())))
                                .column("extra", DataTypes.STRING())
                                .option("file.format", "vortex")
                                .option("row-tracking.enabled", "true")
                                .option("data-evolution.enabled", "true")
                                .option("bucket", "-1")
                                .build());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(0, GenericRow.of(11, 22), BinaryString.fromString("e0")));
            write.write(GenericRow.of(1, GenericRow.of(33, 44), BinaryString.fromString("e1")));
            write.write(GenericRow.of(2, GenericRow.of(55, 66), BinaryString.fromString("e2")));
            commit.commit(write.prepareCommit());
        }

        // Partial-column update on 'extra' covering the same row-ID range [0, 2].
        RowType extraWriteType = table.rowType().project(Collections.singletonList("extra"));
        try (BatchTableWrite write = writeBuilder.newWrite().withWriteType(extraWriteType);
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(BinaryString.fromString("u0")));
            write.write(GenericRow.of(BinaryString.fromString("u1")));
            write.write(GenericRow.of(BinaryString.fromString("u2")));
            List<CommitMessage> messages = write.prepareCommit();
            reassignFirstRowId(messages, 0L);
            commit.commit(messages);
        }

        DataField idField = table.rowType().getField("id");
        DataField payloadField = table.rowType().getField("payload");
        DataField projectedPayload =
                payloadField.newType(
                        ((RowType) payloadField.type()).project(Collections.singletonList("b")));
        DataField extraField = table.rowType().getField("extra");

        // Multi-file Data Evolution merge read with nested projection and row tracking.
        RowType mergeReadType =
                RowType.of(
                        projectedPayload,
                        extraField,
                        SpecialFields.ROW_ID,
                        SpecialFields.SEQUENCE_NUMBER);
        ReadBuilder mergeRead = table.newReadBuilder().withReadType(mergeReadType);
        List<String> mergedRows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        mergeRead.newRead().createReader(mergeRead.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                mergedRows.add(
                        row.getRow(0, 1).getInt(0)
                                + ":"
                                + row.getString(1)
                                + ":"
                                + row.getLong(2)
                                + ":"
                                + row.getLong(3));
            }
        }
        assertThat(mergedRows).containsExactly("22:u0:0:2", "44:u1:1:2", "66:u2:2:2");

        // Single-file Data Evolution read with pushed filter, nested projection, and _ROW_ID.
        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        RowType filteredReadType = RowType.of(idField, projectedPayload, SpecialFields.ROW_ID);
        ReadBuilder filteredRead =
                table.newReadBuilder()
                        .withReadType(filteredReadType)
                        .withFilter(predicateBuilder.greaterOrEqual(0, 1));
        List<String> filteredRows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        filteredRead
                                .newRead()
                                .executeFilter()
                                .createReader(filteredRead.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                filteredRows.add(
                        row.getInt(0) + ":" + row.getRow(1, 1).getInt(0) + ":" + row.getLong(2));
            }
        }
        assertThat(filteredRows).containsExactly("1:44:1", "2:66:2");
    }

    @Test
    void testSingleVortexVectorStoreFileUsesPhysicalSchema() throws Exception {
        FileStoreTable table =
                createTable(
                        "de_vortex_blob_vector",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("b", DataTypes.BLOB())
                                .column("u", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                                .option(CoreOptions.VECTOR_FILE_FORMAT.key(), "vortex")
                                .build());

        BatchWriteBuilder seedBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        seedBuilder
                                .newWrite()
                                .withWriteType(
                                        table.rowType().project(Collections.singletonList("id")));
                BatchTableCommit commit = seedBuilder.newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(GenericRow.of(i));
            }
            commit.commit(write.prepareCommit());
        }
        long base = table.latestSnapshot().get().id();

        BatchWriteBuilder vectorWriteBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        vectorWriteBuilder
                                .newWrite()
                                .withWriteType(
                                        table.rowType().project(Collections.singletonList("u")));
                BatchTableCommit commit = vectorWriteBuilder.newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(
                        GenericRow.of(BinaryVector.fromPrimitiveArray(new float[] {10 + i, i})));
            }
            List<CommitMessage> messages = write.prepareCommit();
            reassignFirstRowId(messages, 0L);
            commit.commit(messages);
        }

        BatchWriteBuilder blobWriteBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        blobWriteBuilder
                                .newWrite()
                                .withWriteType(
                                        table.rowType().project(Collections.singletonList("b")));
                BatchTableCommit commit = blobWriteBuilder.newCommit()) {
            write.write(GenericRow.of(new BlobData("b2".getBytes(StandardCharsets.UTF_8))));
            write.write(GenericRow.of(new BlobData("b3".getBytes(StandardCharsets.UTF_8))));
            List<CommitMessage> messages = write.prepareCommit();
            reassignFirstRowId(messages, 2L);
            commit.commit(messages);
        }

        FileStoreTable incremental =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.INCREMENTAL_BETWEEN.key(), base + "," + (base + 2)));
        DataField blobField = table.rowType().getField("b");
        DataField vectorField = table.rowType().getField("u");

        // Full range merges the Vortex vector file and the BLOB file.
        ReadBuilder fullRead =
                incremental
                        .newReadBuilder()
                        .withReadType(RowType.of(blobField, vectorField, SpecialFields.ROW_ID));
        assertThat(readBlobVectorRows(fullRead))
                .containsExactly("null@10.0@0", "null@11.0@1", "b2@12.0@2", "b3@13.0@3");

        // Range(0, 1) prunes the BLOB file, leaving a single Vortex vector-store file.
        ReadBuilder prefixRead = fullRead.withRowRanges(Collections.singletonList(new Range(0, 1)));
        assertThat(readBlobVectorRows(prefixRead)).containsExactly("null@10.0@0", "null@11.0@1");

        // Projecting only the BLOB column on that single Vortex vector file must not pass BLOB to
        // Vortex's Arrow schema converter.
        ReadBuilder blobOnlyPrefix =
                incremental
                        .newReadBuilder()
                        .withReadType(RowType.of(blobField, SpecialFields.ROW_ID))
                        .withRowRanges(Collections.singletonList(new Range(0, 1)));
        List<String> blobOnlyRows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        blobOnlyPrefix.newRead().createReader(blobOnlyPrefix.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                blobOnlyRows.add((row.isNullAt(0) ? "null" : "blob") + "@" + row.getLong(1));
            }
        }
        assertThat(blobOnlyRows).containsExactly("null@0", "null@1");
    }

    private static List<String> readBlobVectorRows(ReadBuilder builder) throws Exception {
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        builder.newRead().createReader(builder.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                String blob =
                        row.isNullAt(0)
                                ? "null"
                                : new String(row.getBlob(0).toData(), StandardCharsets.UTF_8);
                rows.add(blob + "@" + row.getVector(1).toFloatArray()[0] + "@" + row.getLong(2));
            }
        }
        return rows;
    }

    private static List<String> readPayloadAndTracking(FileStoreTable table, RowType readType)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(readType);
        List<String> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        readBuilder.newRead().createReader(readBuilder.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                result.add(
                        row.getRow(0, 1).getInt(0) + ":" + row.getLong(1) + ":" + row.getLong(2));
            }
        }
        return result;
    }

    private static void reassignFirstRowId(List<CommitMessage> messages, long firstRowId) {
        for (CommitMessage message : messages) {
            CommitMessageImpl impl = (CommitMessageImpl) message;
            List<DataFileMeta> newFiles = new ArrayList<>(impl.newFilesIncrement().newFiles());
            impl.newFilesIncrement().newFiles().clear();
            for (DataFileMeta file : newFiles) {
                impl.newFilesIncrement().newFiles().add(file.assignFirstRowId(firstRowId));
            }
        }
    }

    private FileStoreTable createTable(String name, Schema schema) throws Exception {
        Identifier identifier = Identifier.create("db", name);
        catalog.createTable(identifier, schema, false);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private static List<String> read(FileStoreTable table, Predicate filter) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(filter);
        List<String> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        readBuilder
                                .newRead()
                                .executeFilter()
                                .createReader(readBuilder.newScan().plan());
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                result.add(row.getInt(0) + ":" + row.getString(1));
            }
        }
        return result;
    }
}
