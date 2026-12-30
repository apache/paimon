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

package org.apache.paimon.append;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTask;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.DataEvolutionSplitRead.FieldBunch;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.paimon.append.dataevolution.DataEvolutionCompactTask.TaskType.BLOB;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.operation.DataEvolutionSplitRead.splitFieldBunches;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

/** Tests for table with blob. */
public class MultipleBlobTableTest extends TableTestBase {

    private final byte[] blobBytes1 = randomBytes();
    private final byte[] blobBytes2 = randomBytes();

    @Test
    public void testBasic() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(1000, 1));

        assertThat(getTableDefault().snapshotManager().latestSnapshot().totalRecordCount())
                .isEqualTo(3000L);
        assertThat(getTableDefault().snapshotManager().latestSnapshot().deltaRecordCount())
                .isEqualTo(3000L);

        AtomicInteger integer = new AtomicInteger(0);

        FileStoreTable table = getTableDefault();
        List<DataFileMeta> filesMetas =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());

        RowType rowType = table.schema().logicalRowType();
        List<FieldBunch> fieldGroups = splitFieldBunches(filesMetas, file -> rowType);

        assertThat(fieldGroups.size()).isEqualTo(3);
        assertThat(fieldGroups.get(0).files().size()).isEqualTo(1);
        assertThat(fieldGroups.get(1).files().size()).isEqualTo(10);
        assertThat(fieldGroups.get(2).files().size()).isEqualTo(10);

        readDefault(
                row -> {
                    integer.incrementAndGet();
                    if (integer.get() % 50 == 0) {
                        assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes1);
                        assertThat(row.getBlob(3).toData()).isEqualTo(blobBytes2);
                    }
                });

        assertThat(integer.get()).isEqualTo(1000);
    }

    @Test
    public void testDataEvolutionBlobCompaction() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(50, 20));

        FileStoreTable table = getTableDefault();
        List<DataFileMeta> before = currentDataFiles(table);
        long beforeBlobFileCount =
                before.stream().filter(file -> isBlobFile(file.fileName())).count();
        assertThat(beforeBlobFileCount).isEqualTo(40);

        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks.stream().anyMatch(task -> task.type() == BLOB)).isTrue();

        List<CommitMessage> compactMessages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            compactMessages.add(task.doCompact(table, commitUser));
        }
        commitDefault(compactMessages);

        List<DataFileMeta> after = currentDataFiles(table);
        long afterBlobFileCount =
                after.stream().filter(file -> isBlobFile(file.fileName())).count();
        assertThat(afterBlobFileCount).isLessThan(beforeBlobFileCount);
        coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        assertThat(coordinator.plan().stream().anyMatch(task -> task.type() == BLOB)).isFalse();

        AtomicInteger integer = new AtomicInteger(0);
        readDefault(
                row -> {
                    integer.incrementAndGet();
                    if (integer.get() % 50 == 0) {
                        assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes1);
                        assertThat(row.getBlob(3).toData()).isEqualTo(blobBytes2);
                    }
                });
        assertThat(integer.get()).isEqualTo(1000);
    }

    @Test
    public void testDataEvolutionBlobCompactionAfterDropBlobColumns() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(1000, 1));

        catalog.alterTable(
                identifier(),
                Arrays.asList(SchemaChange.dropColumn("f2"), SchemaChange.dropColumn("f3")),
                false);

        FileStoreTable table = getTableDefault();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks.stream().anyMatch(task -> task.type() == BLOB)).isFalse();

        List<DataFileMeta> after = currentDataFiles(getTableDefault());
        assertThat(after.stream().filter(file -> isBlobFile(file.fileName())).count())
                .isEqualTo(20);

        AtomicInteger integer = new AtomicInteger(0);
        readDefault(
                row -> {
                    integer.incrementAndGet();
                    assertThat(row.getFieldCount()).isEqualTo(2);
                });
        assertThat(integer.get()).isEqualTo(1000);
    }

    private List<DataFileMeta> currentDataFiles(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(ManifestEntry::file)
                .collect(Collectors.toList());
    }

    protected Schema schemaDefault() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.column("f3", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        return schemaBuilder.build();
    }

    protected InternalRow dataDefault(int time, int size) {
        return GenericRow.of(
                RANDOM.nextInt(),
                BinaryString.fromBytes(randomBytes()),
                new BlobData(blobBytes1),
                new BlobData(blobBytes2));
    }

    @Test
    public void testStreamScanReadsBlobOnlyDelta() throws Exception {
        createTableDefault();
        RowType rowType = getTableDefault().rowType();

        // normal file writes f0/f1 over row ids [0, 1]
        BatchWriteBuilder builder = getTableDefault().newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(rowType.project(Arrays.asList("f0", "f1")));
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(0, BinaryString.fromString("a")));
            write.write(GenericRow.of(1, BinaryString.fromString("b")));
            commit.commit(write.prepareCommit());
        }

        FileStoreTable table = getTableDefault();
        ReadBuilder readBuilder =
                table.newReadBuilder().withReadType(rowType.project(Arrays.asList("f2", "f3")));
        StreamTableScan streamScan = readBuilder.newStreamScan();
        assertThat(readBlobs(readBuilder, streamScan.plan()).size()).isEqualTo(2);

        // One commit updates both blob columns over [0, 1], so its delta holds only two .blob
        // files; their normal file is in the previous snapshot.
        builder = getTableDefault().newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(rowType.project(Arrays.asList("f2", "f3")));
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(new BlobData(blobBytes1), new BlobData(blobBytes2)));
            write.write(GenericRow.of(new BlobData(blobBytes2), new BlobData(blobBytes1)));
            List<CommitMessage> messages = write.prepareCommit();
            assignFirstRowId(messages, 0L);
            commit.commit(messages);
        }

        TableScan.Plan deltaPlan = streamScan.plan();
        assertThat(
                        deltaPlan.splits().stream()
                                .flatMap(split -> ((DataSplit) split).dataFiles().stream())
                                .allMatch(file -> isBlobFile(file.fileName())))
                .isTrue();
        List<byte[][]> delta = readBlobs(readBuilder, deltaPlan);
        assertThat(delta.size()).isEqualTo(2);
        assertThat(delta.get(0)[0]).isEqualTo(blobBytes1);
        assertThat(delta.get(0)[1]).isEqualTo(blobBytes2);
        assertThat(delta.get(1)[0]).isEqualTo(blobBytes2);
        assertThat(delta.get(1)[1]).isEqualTo(blobBytes1);

        ReadBuilder rowIdOnly =
                table.newReadBuilder().withReadType(RowType.of(SpecialFields.ROW_ID));
        assertRowIds(rowIdOnly.newRead().createReader(deltaPlan), 0, 1);
    }

    @Test
    public void testStreamScanReadsSingleBlobDelta() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        commitDefault(writeDataDefault(2, 1));
        RowType rowType = table.rowType();
        ReadBuilder readBuilder =
                table.newReadBuilder().withReadType(rowType.project(Arrays.asList("f2", "f3")));
        StreamTableScan streamScan = readBuilder.newStreamScan();
        streamScan.plan();

        writeBlobColumn("f3", blobBytes2, 1, 1);
        TableScan.Plan deltaPlan = streamScan.plan();
        assertThat(deltaPlan.splits().size()).isEqualTo(1);
        assertThat(((DataSplit) deltaPlan.splits().get(0)).dataFiles().size()).isEqualTo(1);
        List<byte[][]> delta = readBlobs(readBuilder, deltaPlan);
        assertThat(delta.size()).isEqualTo(1);
        assertThat(delta.get(0)[0]).isNull();
        assertThat(delta.get(0)[1]).isEqualTo(blobBytes2);

        ReadBuilder rowIdOnly =
                table.newReadBuilder().withReadType(RowType.of(SpecialFields.ROW_ID));
        assertRowIds(rowIdOnly.newRead().createReader(deltaPlan), 1);
    }

    @Test
    public void testStreamScanReadsPartiallyBackfilledBlobDelta() throws Exception {
        createTableDefault();
        RowType rowType = getTableDefault().rowType();

        // normal file writes f0/f1 over row ids [0, 3]
        BatchWriteBuilder builder = getTableDefault().newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(rowType.project(Arrays.asList("f0", "f1")));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString("row-" + i)));
            }
            commit.commit(write.prepareCommit());
        }

        FileStoreTable table = getTableDefault();
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(
                                RowType.of(
                                        rowType.getField("f2"),
                                        rowType.getField("f3"),
                                        SpecialFields.ROW_ID));
        StreamTableScan streamScan = readBuilder.newStreamScan();
        assertThat(readBlobs(readBuilder, streamScan.plan()).size()).isEqualTo(4);
        // Projecting only f3 must still emit the rows the f2 file covers.
        ReadBuilder f3Only =
                table.newReadBuilder()
                        .withReadType(RowType.of(rowType.getField("f3"), SpecialFields.ROW_ID));
        StreamTableScan f3Scan = f3Only.newStreamScan();
        f3Scan.plan();

        // One commit backfills f2 for rows [0, 3] and f3 for rows [2, 3]. Its delta holds only
        // blob files, so no normal file tells the reader the group's row ids.
        builder = getTableDefault().newBatchWriteBuilder();
        List<CommitMessage> messages = new ArrayList<>();
        try (BatchTableWrite write =
                builder.newWrite()
                        .withWriteType(rowType.project(Collections.singletonList("f2")))) {
            for (int i = 0; i < 4; i++) {
                write.write(GenericRow.of(new BlobData(blobBytes1)));
            }
            List<CommitMessage> f2Messages = write.prepareCommit();
            assignFirstRowId(f2Messages, 0L);
            messages.addAll(f2Messages);
        }
        try (BatchTableWrite write =
                builder.newWrite()
                        .withWriteType(rowType.project(Collections.singletonList("f3")))) {
            for (int i = 0; i < 2; i++) {
                write.write(GenericRow.of(new BlobData(blobBytes2)));
            }
            List<CommitMessage> f3Messages = write.prepareCommit();
            assignFirstRowId(f3Messages, 2L);
            messages.addAll(f3Messages);
        }
        try (BatchTableCommit commit = builder.newCommit()) {
            commit.commit(messages);
        }

        TableScan.Plan deltaPlan = streamScan.plan();
        assertThat(
                        deltaPlan.splits().stream()
                                .flatMap(split -> ((DataSplit) split).dataFiles().stream())
                                .allMatch(file -> isBlobFile(file.fileName())))
                .isTrue();
        assertBlobColumnsBackfilledForPartOfTheRange(readBuilder, deltaPlan, 0, 1, 2, 3);

        List<String> f3Rows = new ArrayList<>();
        f3Only.newRead()
                .createReader(f3Scan.plan())
                .forEachRemaining(
                        row ->
                                f3Rows.add(
                                        (row.isNullAt(0)
                                                        ? null
                                                        : new String(
                                                                row.getBlob(0).toData(),
                                                                StandardCharsets.UTF_8))
                                                + "@"
                                                + row.getLong(1)));
        String expectedF3 = new String(blobBytes2, StandardCharsets.UTF_8);
        assertThat(f3Rows.toArray(new String[0]))
                .containsExactly("null@0", "null@1", expectedF3 + "@2", expectedF3 + "@3");

        ReadBuilder rowIdOnly =
                table.newReadBuilder().withReadType(RowType.of(SpecialFields.ROW_ID));
        assertRowIds(rowIdOnly.newRead().createReader(deltaPlan), 0, 1, 2, 3);
        assertThat(deltaPlan.splits().size()).isEqualTo(1);
        DataSplit delta = (DataSplit) deltaPlan.splits().get(0);
        IndexedSplit selected =
                new IndexedSplit(delta, Arrays.asList(new Range(1, 1), new Range(3, 4)), null);
        assertRowIds(rowIdOnly.newRead().createReader(selected), 1, 3);
    }

    private static void assertRowIds(RecordReader<InternalRow> reader, long... expected)
            throws Exception {
        List<Long> rowIds = new ArrayList<>();
        reader.forEachRemaining(row -> rowIds.add(row.getLong(0)));
        assertThat(rowIds.stream().mapToLong(Long::longValue).toArray()).containsExactly(expected);
    }

    @Test
    public void testIncrementalCountsOverlappingBlobFiles() throws Exception {
        createTableDefault();
        commitDefault(writeDataDefault(5, 1));
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        writeBlobColumn("f2", blobBytes1, 3, 0);
        writeBlobColumn("f3", blobBytes2, 3, 2);
        ReadBuilder builder =
                table.copy(
                                Collections.singletonMap(
                                        CoreOptions.INCREMENTAL_BETWEEN.key(),
                                        base + "," + (base + 2)))
                        .newReadBuilder()
                        .withProjection(new int[0]);
        TableScan.Plan plan = builder.newScan().plan();
        assertThat(plan.splits().size()).isEqualTo(1);
        assertThat(plan.splits().get(0).mergedRowCount()).hasValue(5);

        AtomicInteger rowCount = new AtomicInteger();
        builder.newRead().createReader(plan).forEachRemaining(row -> rowCount.incrementAndGet());
        assertThat(rowCount.get()).isEqualTo(5);

        List<Long> sequences = new ArrayList<>();
        builder.withReadType(RowType.of(SpecialFields.SEQUENCE_NUMBER))
                .newRead()
                .createReader(plan)
                .forEachRemaining(row -> sequences.add(row.getLong(0)));
        assertThat(sequences.toArray(new Long[0]))
                .containsExactly(base + 1, base + 1, base + 2, base + 2, base + 2);
    }

    @Test
    public void testIncrementalReadOfBlobColumnsBackfilledForPartOfARange() throws Exception {
        createTableDefault();
        RowType rowType = getTableDefault().rowType();

        // normal file writes f0/f1 over row ids [0, 3]
        BatchWriteBuilder builder = getTableDefault().newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(rowType.project(Arrays.asList("f0", "f1")));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString("row-" + i)));
            }
            commit.commit(write.prepareCommit());
        }
        long base = getTableDefault().latestSnapshot().get().id();
        writeBlobColumn("f2", blobBytes1, 4, 0);
        writeBlobColumn("f3", blobBytes2, 2, 2);

        // The delta holds only the two blob files: no normal file covers its row ids.
        ReadBuilder readBuilder =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.INCREMENTAL_BETWEEN.key(),
                                        base + "," + (base + 2)))
                        .newReadBuilder()
                        .withReadType(
                                RowType.of(
                                        rowType.getField("f2"),
                                        rowType.getField("f3"),
                                        SpecialFields.ROW_ID));
        TableScan.Plan deltaPlan = readBuilder.newScan().plan();
        assertThat(
                        deltaPlan.splits().stream()
                                .flatMap(split -> ((DataSplit) split).dataFiles().stream())
                                .allMatch(file -> isBlobFile(file.fileName())))
                .isTrue();
        assertBlobColumnsBackfilledForPartOfTheRange(readBuilder, deltaPlan, 0, 1, 2, 3);

        // A narrow range still emits the selected rows at their own row ids.
        ReadBuilder ranged = readBuilder.withRowRanges(Collections.singletonList(new Range(1, 2)));
        assertBlobColumnsBackfilledForPartOfTheRange(ranged, ranged.newScan().plan(), 1, 2);

        // Reading both BLOB columns with _SEQUENCE_NUMBER merges per-row max sequences across
        // both BLOB bunches regardless of bunch iteration order.
        ReadBuilder seqRead =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.INCREMENTAL_BETWEEN.key(),
                                        base + "," + (base + 2)))
                        .newReadBuilder()
                        .withReadType(
                                RowType.of(
                                        rowType.getField("f2"),
                                        rowType.getField("f3"),
                                        SpecialFields.SEQUENCE_NUMBER));
        List<Long> sequences = new ArrayList<>();
        seqRead.newRead()
                .createReader(seqRead.newScan().plan())
                .forEachRemaining(row -> sequences.add(row.getLong(2)));
        assertThat(sequences.toArray(new Long[0]))
                .containsExactly(base + 1, base + 1, base + 2, base + 2);
    }

    private void assertBlobColumnsBackfilledForPartOfTheRange(
            ReadBuilder readBuilder, TableScan.Plan plan, long... expectedRowIds) throws Exception {
        List<byte[][]> blobs = new ArrayList<>();
        List<Long> rowIds = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(plan)
                .forEachRemaining(
                        row -> {
                            blobs.add(
                                    new byte[][] {
                                        row.isNullAt(0) ? null : row.getBlob(0).toData(),
                                        row.isNullAt(1) ? null : row.getBlob(1).toData()
                                    });
                            rowIds.add(row.getLong(2));
                        });
        assertThat(rowIds.stream().mapToLong(Long::longValue).toArray())
                .containsExactly(expectedRowIds);
        for (int i = 0; i < expectedRowIds.length; i++) {
            long rowId = expectedRowIds[i];
            assertThat(blobs.get(i)[0]).isEqualTo(blobBytes1);
            assertThat(blobs.get(i)[1]).isEqualTo(rowId >= 2 ? blobBytes2 : null);
        }
    }

    @ParameterizedTest
    @CsvSource({"0, 7, 3, 7", "2, 2, 6, 2"})
    public void testProjectTwoBlobColumnsCoveringDifferentSubRanges(
            int firstStart, int firstCount, int secondStart, int secondCount) throws Exception {
        // Cover both overlapping backfills and disjoint backfills with gaps before, between and
        // after the populated ranges. Each column must preserve its own values and NULLs.
        createTableDefault();
        RowType rowType = getTableDefault().rowType();
        BatchWriteBuilder builder = getTableDefault().newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(rowType.project(Arrays.asList("f0", "f1")));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 10; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString("row-" + i)));
            }
            commit.commit(write.prepareCommit());
        }
        writeBlobColumn("f2", blobBytes1, firstCount, firstStart);
        writeBlobColumn("f3", blobBytes2, secondCount, secondStart);

        ReadBuilder readBuilder =
                getTableDefault()
                        .newReadBuilder()
                        .withReadType(rowType.project(Arrays.asList("f2", "f3")));
        List<byte[][]> rows = readBlobs(readBuilder, readBuilder.newScan().plan());
        assertThat(rows.size()).isEqualTo(10);
        for (int i = 0; i < 10; i++) {
            assertThat(rows.get(i)[0])
                    .isEqualTo(i >= firstStart && i < firstStart + firstCount ? blobBytes1 : null);
            assertThat(rows.get(i)[1])
                    .isEqualTo(
                            i >= secondStart && i < secondStart + secondCount ? blobBytes2 : null);
        }
    }

    private void writeBlobColumn(String column, byte[] bytes, int count, long firstRowId)
            throws Exception {
        FileStoreTable table = getTableDefault();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(
                                        table.rowType()
                                                .project(Collections.singletonList(column)));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < count; i++) {
                write.write(GenericRow.of(new BlobData(bytes)));
            }
            List<CommitMessage> messages = write.prepareCommit();
            assignFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private static List<byte[][]> readBlobs(ReadBuilder readBuilder, TableScan.Plan plan)
            throws Exception {
        List<byte[][]> rows = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(plan)
                .forEachRemaining(
                        row ->
                                rows.add(
                                        new byte[][] {
                                            row.isNullAt(0) ? null : row.getBlob(0).toData(),
                                            row.isNullAt(1) ? null : row.getBlob(1).toData()
                                        }));
        return rows;
    }

    private static void assignFirstRowId(List<CommitMessage> messages, long firstRowId) {
        for (CommitMessage message : messages) {
            List<DataFileMeta> newFiles =
                    ((CommitMessageImpl) message).newFilesIncrement().newFiles();
            List<DataFileMeta> written = new ArrayList<>(newFiles);
            newFiles.clear();
            for (DataFileMeta file : written) {
                newFiles.add(file.assignFirstRowId(firstRowId));
            }
        }
    }

    @Test
    public void testProjectOnlyTwoBlobFields() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(100, 1));

        FileStoreTable table = getTableDefault();

        // Project only blob fields: f2 (index 2) and f3 (index 3)
        List<InternalRow> rows = read(table, new int[] {2, 3});

        assertThat(rows.size()).isEqualTo(100);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(2);
            assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes1);
            assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes2);
        }
    }

    @Test
    public void testProjectOneBlobAndOneNonBlob() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(100, 1));

        // Project f0 (INT, index 0) + f2 (BLOB, index 2)
        FileStoreTable table = getTableDefault();
        List<InternalRow> rows = read(table, new int[] {0, 2});

        assertThat(rows.size()).isEqualTo(100);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(2);
            assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes1);
        }
    }

    @Test
    public void testProjectSingleBlobField() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(100, 1));

        // Project only f2 (BLOB, index 2)
        FileStoreTable table = getTableDefault();
        List<InternalRow> rows = read(table, new int[] {2});

        assertThat(rows.size()).isEqualTo(100);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(1);
            assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes1);
        }
    }

    @Test
    public void testProjectOnlyNonBlobFields() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(100, 1));

        // Project only non-blob fields: f0 (index 0) and f1 (index 1)
        FileStoreTable table = getTableDefault();
        List<InternalRow> rows = read(table, new int[] {0, 1});

        assertThat(rows.size()).isEqualTo(100);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(2);
            assertThat(row.isNullAt(0)).isFalse();
            assertThat(row.isNullAt(1)).isFalse();
        }
    }

    @Test
    public void testProjectSecondBlobOnly() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(100, 1));

        // Project only f3 (BLOB, index 3) — the second blob field
        FileStoreTable table = getTableDefault();
        List<InternalRow> rows = read(table, new int[] {3});

        assertThat(rows.size()).isEqualTo(100);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(1);
            assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes2);
        }
    }

    @Test
    public void testMultiBatchThenReadBothBlobs() throws Exception {
        createTableDefault();

        // Write multiple batches
        for (int i = 0; i < 5; i++) {
            commitDefault(writeDataDefault(100, 1));
        }

        AtomicInteger count = new AtomicInteger(0);
        readDefault(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes1);
                    assertThat(row.getBlob(3).toData()).isEqualTo(blobBytes2);
                });
        assertThat(count.get()).isEqualTo(500);
    }

    @Test
    public void testDropOneBlobColumnKeepOther() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(100, 1));

        // Drop f2, keep f3
        catalog.alterTable(identifier(), Arrays.asList(SchemaChange.dropColumn("f2")), false);

        FileStoreTable table = getTableDefault();
        AtomicInteger count = new AtomicInteger(0);
        readDefault(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getFieldCount()).isEqualTo(3);
                    // f0, f1, f3 (f2 dropped)
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes2);
                });
        assertThat(count.get()).isEqualTo(100);
    }

    @Test
    public void testNullBlobValues() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.column("f3", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        FileStoreTable table = getTableDefault();
        org.apache.paimon.table.sink.BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (org.apache.paimon.table.sink.BatchTableWrite write = builder.newWrite()) {
            // Mix null and non-null blob values
            write.write(
                    GenericRow.of(1, BinaryString.fromString("a"), new BlobData(blobBytes1), null));
            write.write(
                    GenericRow.of(2, BinaryString.fromString("b"), null, new BlobData(blobBytes2)));
            write.write(
                    GenericRow.of(
                            3,
                            BinaryString.fromString("c"),
                            new BlobData(blobBytes1),
                            new BlobData(blobBytes2)));
            org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit();
            commit.commit(write.prepareCommit());
        }

        List<InternalRow> rows = read(table, new int[] {0, 2, 3});
        assertThat(rows.size()).isEqualTo(3);

        rows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        // Row 1: f2=blobBytes1, f3=null
        assertThat(rows.get(0).getBlob(1).toData()).isEqualTo(blobBytes1);
        assertThat(rows.get(0).isNullAt(2)).isTrue();
        // Row 2: f2=null, f3=blobBytes2
        assertThat(rows.get(1).isNullAt(1)).isTrue();
        assertThat(rows.get(1).getBlob(2).toData()).isEqualTo(blobBytes2);
        // Row 3: f2=blobBytes1, f3=blobBytes2
        assertThat(rows.get(2).getBlob(1).toData()).isEqualTo(blobBytes1);
        assertThat(rows.get(2).getBlob(2).toData()).isEqualTo(blobBytes2);
    }

    @Test
    public void testProjectTwoBlobsAfterCompaction() throws Exception {
        createTableDefault();

        // Write enough batches to trigger compaction
        commitDefault(writeDataDefault(50, 20));

        FileStoreTable table = getTableDefault();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();

        List<CommitMessage> compactMessages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            compactMessages.add(task.doCompact(table, commitUser));
        }
        commitDefault(compactMessages);

        // Project only both blob fields after compaction
        table = getTableDefault();
        List<InternalRow> rows = read(table, new int[] {2, 3});

        assertThat(rows.size()).isEqualTo(1000);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(2);
            assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes1);
            assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes2);
        }
    }

    @Test
    public void testAddBlobColumnThenProjectBothBlobs() throws Exception {
        // Start with table having only one blob column
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        // Write data with only f2 blob
        FileStoreTable table = getTableDefault();
        org.apache.paimon.table.sink.BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (org.apache.paimon.table.sink.BatchTableWrite write = builder.newWrite()) {
            for (int i = 0; i < 50; i++) {
                write.write(
                        GenericRow.of(
                                i, BinaryString.fromString("row" + i), new BlobData(blobBytes1)));
            }
            org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit();
            commit.commit(write.prepareCommit());
        }

        // Add new blob column f3
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.addColumn("f3", DataTypes.BLOB(), "__BLOB_FIELD", null)),
                false);

        // Write more data with both f2 and f3
        table = getTableDefault();
        builder = table.newBatchWriteBuilder();
        try (org.apache.paimon.table.sink.BatchTableWrite write = builder.newWrite()) {
            for (int i = 50; i < 100; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString("row" + i),
                                new BlobData(blobBytes1),
                                new BlobData(blobBytes2)));
            }
            org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit();
            commit.commit(write.prepareCommit());
        }

        // Project only both blob fields: f2 (index 2) and f3 (index 3)
        table = getTableDefault();
        List<InternalRow> rows = read(table, new int[] {2, 3});

        assertThat(rows.size()).isEqualTo(100);
        // Sort by checking which rows have null f3
        int nullF3Count = 0;
        int nonNullF3Count = 0;
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(2);
            assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes1);
            if (row.isNullAt(1)) {
                nullF3Count++;
            } else {
                assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes2);
                nonNullF3Count++;
            }
        }
        // First 50 rows have null f3 (added before schema evolution)
        assertThat(nullF3Count).isEqualTo(50);
        assertThat(nonNullF3Count).isEqualTo(50);
    }

    @Test
    public void testAsymmetricCompactionThenProjectBothBlobs() throws Exception {
        // Use smaller blob target to produce more blob files per field
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.column("f3", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "3");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        // Write multiple batches — each batch creates separate blob files
        FileStoreTable table = getTableDefault();
        org.apache.paimon.table.sink.BatchWriteBuilder builder = table.newBatchWriteBuilder();
        for (int batch = 0; batch < 6; batch++) {
            try (org.apache.paimon.table.sink.BatchTableWrite write = builder.newWrite()) {
                for (int i = 0; i < 10; i++) {
                    write.write(
                            GenericRow.of(
                                    batch * 10 + i,
                                    BinaryString.fromString("v" + i),
                                    new BlobData(blobBytes1),
                                    new BlobData(blobBytes2)));
                }
                org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit();
                commit.commit(write.prepareCommit());
            }
        }

        table = getTableDefault();

        // Run compaction
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        if (!tasks.isEmpty()) {
            List<CommitMessage> compactMessages = new ArrayList<>();
            for (DataEvolutionCompactTask task : tasks) {
                compactMessages.add(task.doCompact(table, commitUser));
            }
            commitDefault(compactMessages);
        }

        // Project only both blob fields after compaction
        table = getTableDefault();
        List<InternalRow> rows = read(table, new int[] {2, 3});
        assertThat(rows.size()).isEqualTo(60);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(2);
            assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes1);
            assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes2);
        }
    }

    @Test
    public void testBlobOnlyProjectionWithRowRanges() throws Exception {
        createTableDefault();

        // Write 1000 rows (will create ~10 blob files per field)
        commitDefault(writeDataDefault(1000, 1));

        FileStoreTable table = getTableDefault();

        // Read with row ranges [100, 199] — only blob projection
        org.apache.paimon.table.source.ReadBuilder readBuilder = table.newReadBuilder();
        readBuilder.withProjection(new int[] {2, 3});
        readBuilder.withRowRanges(Arrays.asList(new org.apache.paimon.utils.Range(100, 199)));
        org.apache.paimon.reader.RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);

        assertThat(rows.size()).isEqualTo(100);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(2);
            assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes1);
            assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes2);
        }
    }

    @Override
    protected byte[] randomBytes() {
        byte[] binary = new byte[2 * 1024 * 124];
        RANDOM.nextBytes(binary);
        return binary;
    }
}
