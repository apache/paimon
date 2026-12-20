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
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.AudioFrameDescriptor;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobArrayPlaceholder;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.BlobMapPlaceholder;
import org.apache.paimon.data.BlobPlaceholder;
import org.apache.paimon.data.BlobView;
import org.apache.paimon.data.BlobViewStruct;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.VideoFrameDescriptor;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.format.blob.AudioFileMeta;
import org.apache.paimon.format.blob.VideoFileMeta;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.DataEvolutionSplitRead;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.system.RowTrackingTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.UriReader;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.FILE_FORMAT_PARQUET;
import static org.apache.paimon.append.dataevolution.DataEvolutionCompactTask.TaskType.BLOB;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;

/** Tests for table with blob. */
public class BlobTableTest extends TableTestBase {

    private final byte[] blobBytes = randomBytes();

    @Test
    public void testBlobConsumer() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        List<BlobDescriptor> blobs = new ArrayList<>();
        try (BatchTableWrite write = table.newBatchWriteBuilder().newWrite()) {
            write.withBlobConsumer(
                    (blobFieldName, blobDescriptor) -> {
                        assertThat(blobFieldName).isEqualTo("f2");
                        blobs.add(blobDescriptor);
                        return true;
                    });
            write.write(dataDefault(0, 0));
            write.write(dataDefault(0, 0));
            write.write(GenericRow.of(1, BinaryString.fromString("nice"), null));
        }
        assertThat(blobs.size()).isEqualTo(3);
        FileIO fileIO = table.fileIO();
        UriReader uriReader = UriReader.fromFile(fileIO);
        for (int i = 0; i < 2; i++) {
            BlobDescriptor blob = blobs.get(i);
            assertThat(Blob.fromDescriptor(uriReader, blob).toData()).isEqualTo(blobBytes);
        }
        for (int i = 0; i < 2; i++) {
            BlobDescriptor blob = blobs.get(i);
            fileIO.deleteQuietly(new Path(blob.uri()));
        }
        assertThat(blobs.get(2)).isNull();
    }

    @Test
    public void testBasic() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(1000, 1));

        assertThat(getTableDefault().snapshotManager().latestSnapshot().totalRecordCount())
                .isEqualTo(2000L);
        assertThat(getTableDefault().snapshotManager().latestSnapshot().deltaRecordCount())
                .isEqualTo(2000L);

        AtomicInteger integer = new AtomicInteger(0);

        List<DataFileMeta> filesMetas =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());

        List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                DataEvolutionSplitRead.splitFieldBunches(
                        filesMetas, key -> makeBlobRowType(key.writeCols(), f -> 0));

        assertThat(fieldGroups.size()).isEqualTo(2);
        assertThat(fieldGroups.get(0).files().size()).isEqualTo(1);
        assertThat(fieldGroups.get(1).files().size()).isEqualTo(10);

        readDefault(
                row -> {
                    integer.incrementAndGet();
                    if (integer.get() % 50 == 0) {
                        assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                    }
                });

        assertThat(integer.get()).isEqualTo(1000);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testOmitWriteColsForAllNonDedicatedColumns(boolean optimizationEnabled)
            throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        if (optimizationEnabled) {
            schemaBuilder.option(
                    CoreOptions.DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED.key(), "true");
        }
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        FileStoreTable table = getTableDefault();
        writeRows(
                table,
                Collections.singletonList(
                        GenericRow.of(
                                1, BinaryString.fromString("before"), new BlobData(blobBytes))));

        List<DataFileMeta> initialFiles =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        DataFileMeta initialNormalFile =
                initialFiles.stream()
                        .filter(file -> !isBlobFile(file.fileName()))
                        .findFirst()
                        .get();
        assertThat(initialNormalFile.writeCols())
                .isEqualTo(optimizationEnabled ? null : Arrays.asList("f0", "f1"));
        assertThat(
                        initialFiles.stream()
                                .filter(file -> isBlobFile(file.fileName()))
                                .findFirst()
                                .get()
                                .writeCols())
                .isEqualTo(Collections.singletonList("f2"));

        RowType normalWriteType = table.schema().logicalRowType().project("f0", "f1");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(normalWriteType);
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(2, BinaryString.fromString("after")));
            List<CommitMessage> messages = write.prepareCommit();
            DataFileMeta updatedNormalFile =
                    ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles().get(0);
            assertThat(updatedNormalFile.writeCols())
                    .isEqualTo(optimizationEnabled ? null : Arrays.asList("f0", "f1"));
            assignFirstRowId(messages, 0L);
            commit.commit(messages);
        }

        List<InternalRow> rows = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        readDefault(row -> rows.add(serializer.copy(row)));
        assertThat(rows.size()).isEqualTo(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(2);
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("after");
        assertThat(rows.get(0).getBlob(2).toData()).isEqualTo(blobBytes);

        if (optimizationEnabled) {
            DataEvolutionCompactCoordinator coordinator =
                    new DataEvolutionCompactCoordinator(
                            table, false, false, table.latestSnapshot().get());
            List<CommitMessage> compactMessages = new ArrayList<>();
            for (DataEvolutionCompactTask task : coordinator.plan()) {
                compactMessages.add(task.doCompact(table, commitUser));
            }
            assertThat(compactMessages.size()).isGreaterThan(0);
            commitDefault(compactMessages);

            List<DataFileMeta> compactedNormalFiles =
                    table.store().newScan().plan().files().stream()
                            .map(ManifestEntry::file)
                            .filter(file -> !isBlobFile(file.fileName()))
                            .collect(Collectors.toList());
            assertThat(compactedNormalFiles.size()).isEqualTo(1);
            assertThat(compactedNormalFiles.get(0).writeCols()).isNull();
        }
    }

    @Test
    public void testArrayBlobField() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.ARRAY(DataTypes.BLOB()));
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        byte[] blob0 = "blob-0".getBytes();
        byte[] blob1 = "blob-1".getBytes();
        byte[] blob2 = "blob-2".getBytes();
        writeDataDefault(
                Arrays.asList(
                        GenericRow.of(
                                0,
                                new GenericArray(
                                        new Object[] {
                                            new BlobData(blob0), null, new BlobData(blob1)
                                        })),
                        GenericRow.of(1, null),
                        GenericRow.of(2, new GenericArray(new Object[] {new BlobData(blob2)}))));

        FileStoreTable table = getTableDefault();
        List<DataFileMeta> filesMetas =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                DataEvolutionSplitRead.splitFieldBunches(filesMetas, file -> table.rowType());
        assertThat(fieldGroups.size()).isEqualTo(2);
        assertThat(countFilesWithSuffix(table.fileIO(), table.location(), ".blob")).isEqualTo(1);

        assertArrayBlobRows(blob0, blob1, null, blob2);

        byte[] updatedBlob1 = "updated-blob-1".getBytes();
        RowType blobWriteType = table.schema().logicalRowType().project("f1");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(blobWriteType);
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(BlobArrayPlaceholder.INSTANCE));
            write.write(GenericRow.of(new GenericArray(new Object[] {new BlobData(updatedBlob1)})));
            write.write(GenericRow.of(BlobArrayPlaceholder.INSTANCE));

            List<CommitMessage> commitMessages = write.prepareCommit();
            assignFirstRowId(commitMessages, 0L);
            commit.commit(commitMessages);
        }

        assertArrayBlobRows(blob0, blob1, updatedBlob1, blob2);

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

        assertArrayBlobRows(blob0, blob1, updatedBlob1, blob2);
    }

    private void assertArrayBlobRows(byte[] blob0, byte[] blob1, byte[] updatedBlob1, byte[] blob2)
            throws Exception {
        Map<Integer, InternalArray> actual = new HashMap<>();
        readDefault(row -> actual.put(row.getInt(0), row.getArray(1)));

        assertThat(actual.size()).isEqualTo(3);
        InternalArray first = actual.get(0);
        assertThat(first.size()).isEqualTo(3);
        assertThat(first.getBlob(0).toData()).isEqualTo(blob0);
        assertThat(first.isNullAt(1)).isTrue();
        assertThat(first.getBlob(2).toData()).isEqualTo(blob1);

        if (updatedBlob1 == null) {
            assertThat(actual.get(1)).isNull();
        } else {
            InternalArray second = actual.get(1);
            assertThat(second.size()).isEqualTo(1);
            assertThat(second.getBlob(0).toData()).isEqualTo(updatedBlob1);
        }

        InternalArray third = actual.get(2);
        assertThat(third.size()).isEqualTo(1);
        assertThat(third.getBlob(0).toData()).isEqualTo(blob2);
    }

    @Test
    public void testMapBlobField() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB()));
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        byte[] blob0 = "blob-0".getBytes();
        byte[] empty = new byte[0];
        writeDataDefault(
                Arrays.asList(
                        GenericRow.of(
                                0,
                                blobMap(
                                        "a",
                                        new BlobData(blob0),
                                        "b",
                                        null,
                                        "c",
                                        new BlobData(empty))),
                        GenericRow.of(1, null),
                        GenericRow.of(2, blobMap())));

        FileStoreTable table = getTableDefault();
        List<DataFileMeta> filesMetas =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                DataEvolutionSplitRead.splitFieldBunches(filesMetas, file -> table.rowType());
        assertThat(fieldGroups.size()).isEqualTo(2);
        assertThat(countFilesWithSuffix(table.fileIO(), table.location(), ".blob")).isEqualTo(1);
        assertMapBlobRows(blob0, null);

        byte[] updated = "updated".getBytes();
        RowType blobWriteType = table.schema().logicalRowType().project("f1");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(blobWriteType);
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(BlobMapPlaceholder.INSTANCE));
            write.write(GenericRow.of(blobMap("updated", new BlobData(updated))));
            write.write(GenericRow.of(BlobMapPlaceholder.INSTANCE));

            List<CommitMessage> commitMessages = write.prepareCommit();
            assignFirstRowId(commitMessages, 0L);
            commit.commit(commitMessages);
        }
        assertMapBlobRows(blob0, updated);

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
        assertMapBlobRows(blob0, updated);
    }

    private void assertMapBlobRows(byte[] blob0, byte[] updated) throws Exception {
        Map<Integer, InternalMap> actual = new HashMap<>();
        readDefault(row -> actual.put(row.getInt(0), row.getMap(1)));

        assertThat(actual.size()).isEqualTo(3);
        Map<String, byte[]> first = blobMapData(actual.get(0));
        assertThat(new ArrayList<>(first.keySet())).isEqualTo(Arrays.asList("a", "b", "c"));
        assertThat(first.get("a")).isEqualTo(blob0);
        assertThat(first.get("b")).isNull();
        assertThat(first.get("c")).isEmpty();

        if (updated == null) {
            assertThat(actual.get(1)).isNull();
        } else {
            assertThat(blobMapData(actual.get(1)).get("updated")).isEqualTo(updated);
        }
        assertThat(actual.get(2).size()).isZero();
    }

    private static GenericMap blobMap(Object... keyValues) {
        Map<BinaryString, Blob> values = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            values.put(BinaryString.fromString((String) keyValues[i]), (Blob) keyValues[i + 1]);
        }
        return new GenericMap(values);
    }

    private static Map<String, byte[]> blobMapData(InternalMap map) {
        Map<String, byte[]> result = new LinkedHashMap<>();
        InternalArray keys = map.keyArray();
        InternalArray values = map.valueArray();
        for (int i = 0; i < map.size(); i++) {
            result.put(
                    keys.getString(i).toString(),
                    values.isNullAt(i) ? null : values.getBlob(i).toData());
        }
        return result;
    }

    @Test
    public void testUpdateBlobColumn() throws Exception {
        createTableDefault();

        byte[] blob0 = "blob-0".getBytes();
        byte[] blob1 = "blob-1".getBytes();
        byte[] blob2 = "blob-2".getBytes();
        writeDataDefault(
                Arrays.asList(
                        GenericRow.of(0, BinaryString.fromString("row-0"), new BlobData(blob0)),
                        GenericRow.of(1, BinaryString.fromString("row-1"), new BlobData(blob1)),
                        GenericRow.of(2, BinaryString.fromString("row-2"), new BlobData(blob2))));

        byte[] updatedBlob1 = "updated-blob-1".getBytes();
        FileStoreTable table = getTableDefault();
        RowType blobWriteType = table.schema().logicalRowType().project("f2");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(blobWriteType);
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(BlobPlaceholder.INSTANCE));
            write.write(GenericRow.of(new BlobData(updatedBlob1)));
            write.write(GenericRow.of(BlobPlaceholder.INSTANCE));

            List<CommitMessage> commitMessages = write.prepareCommit();
            assignFirstRowId(commitMessages, 0L);
            commit.commit(commitMessages);
        }

        Map<Integer, byte[]> actual = new HashMap<>();
        readDefault(row -> actual.put(row.getInt(0), row.getBlob(2).toData()));

        assertThat(actual.size()).isEqualTo(3);
        assertThat(actual.get(0)).isEqualTo(blob0);
        assertThat(actual.get(1)).isEqualTo(updatedBlob1);
        assertThat(actual.get(2)).isEqualTo(blob2);
    }

    @Test
    public void testCompactUpdatedBlobColumn() throws Exception {
        createTableDefault();

        byte[] blob0 = "blob-0".getBytes();
        byte[] blob1 = "blob-1".getBytes();
        byte[] blob2 = "blob-2".getBytes();
        writeDataDefault(
                Arrays.asList(
                        GenericRow.of(0, BinaryString.fromString("row-0"), new BlobData(blob0)),
                        GenericRow.of(1, BinaryString.fromString("row-1"), new BlobData(blob1)),
                        GenericRow.of(2, BinaryString.fromString("row-2"), new BlobData(blob2))));

        byte[] updatedBlob1 = "updated-blob-1".getBytes();
        FileStoreTable table = getTableDefault();
        RowType blobWriteType = table.schema().logicalRowType().project("f2");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(blobWriteType);
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(BlobPlaceholder.INSTANCE));
            write.write(GenericRow.of(new BlobData(updatedBlob1)));
            write.write(GenericRow.of(BlobPlaceholder.INSTANCE));

            List<CommitMessage> commitMessages = write.prepareCommit();
            assignFirstRowId(commitMessages, 0L);
            commit.commit(commitMessages);
        }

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

        Map<Integer, byte[]> actual = new HashMap<>();
        readDefault(row -> actual.put(row.getInt(0), row.getBlob(2).toData()));

        assertThat(actual.size()).isEqualTo(3);
        assertThat(actual.get(0)).isEqualTo(blob0);
        assertThat(actual.get(1)).isEqualTo(updatedBlob1);
        assertThat(actual.get(2)).isEqualTo(blob2);
    }

    @Test
    public void testWriteByInputStream() throws Exception {
        createTableDefault();
        ByteArrayInputStream byteArrayInputStream = new ByteArrayInputStream(blobBytes);

        GenericRow genericRow = new GenericRow(3);
        genericRow.setField(0, 0);
        genericRow.setField(1, BinaryString.fromString("nice"));
        genericRow.setField(
                2, Blob.fromInputStream(() -> SeekableInputStream.wrap(byteArrayInputStream)));

        writeDataDefault(Collections.singletonList(genericRow));

        readDefault(row -> assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes));
    }

    @Test
    public void testMultiBatch() throws Exception {
        createTableDefault();

        commitDefault(writeDataDefault(1000, 2));

        AtomicInteger integer = new AtomicInteger(0);

        List<DataFileMeta> filesMetas =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());

        List<List<DataFileMeta>> batches = DataEvolutionSplitRead.mergeRangesAndSort(filesMetas);
        assertThat(batches.size()).isEqualTo(2);
        for (List<DataFileMeta> batch : batches) {
            List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                    DataEvolutionSplitRead.splitFieldBunches(
                            batch, file -> makeBlobRowType(file.writeCols(), f -> 0));
            assertThat(fieldGroups.size()).isEqualTo(2);
            assertThat(fieldGroups.get(0).files().size()).isEqualTo(1);
            assertThat(fieldGroups.get(1).files().size()).isEqualTo(10);
        }

        readDefault(
                row -> {
                    if (integer.getAndIncrement() % 50 == 0) {
                        assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                    }
                });
        assertThat(integer.get()).isEqualTo(2000);
    }

    @Test
    public void testRowIdPushDown() throws Exception {
        createTableDefault();
        writeDataDefault(
                new Iterable<InternalRow>() {
                    @Nonnull
                    @Override
                    public Iterator<InternalRow> iterator() {
                        return new Iterator<InternalRow>() {
                            int i = 0;

                            @Override
                            public boolean hasNext() {
                                return i < 200;
                            }

                            @Override
                            public InternalRow next() {
                                i++;
                                return (i - 1) == 100
                                        ? GenericRow.of(
                                                i,
                                                BinaryString.fromString("nice"),
                                                new BlobData(
                                                        "This is the specified message".getBytes()))
                                        : dataDefault(0, 0);
                            }
                        };
                    }
                });

        Table table = getTableDefault();
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withRowRanges(Collections.singletonList(new Range(100L, 100L)));
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());

        AtomicInteger i = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    i.getAndIncrement();
                    assertThat(row.getBlob(2).toData())
                            .isEqualTo("This is the specified message".getBytes());
                });
        assertThat(i.get()).isEqualTo(1);
    }

    @Test
    public void testRolling() throws Exception {
        createTableDefault();
        commitDefault(writeDataDefault(1025, 1));
        AtomicInteger integer = new AtomicInteger(0);
        readDefault(
                row -> {
                    integer.incrementAndGet();
                    if (integer.get() % 50 == 0) {
                        assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                    }
                });
        assertThat(integer.get()).isEqualTo(1025);
    }

    @Test
    public void testDescriptorStorageModeReuseUpstreamBlobWithoutCopy() throws Exception {
        createDescriptorTable();
        FileStoreTable table = getTableDefault();

        // prepare an "upstream blob file" (any file) and write blob bytes into it
        Path external = new Path(tempPath.resolve("upstream-blob.bin").toString());
        writeFile(table.fileIO(), external, blobBytes);

        BlobDescriptor descriptor = new BlobDescriptor(external.toString(), 0, blobBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(1, BinaryString.fromString("nice"), blobRef)));

        readDefault(
                row -> {
                    assertThat(row.getBlob(2).toDescriptor()).isEqualTo(descriptor);
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                });

        long blobFiles = countFilesWithSuffix(table.fileIO(), table.location(), ".blob");
        assertThat(blobFiles).isEqualTo(0);
    }

    @Test
    public void testDescriptorStorageModeRejectsNonDescriptorInput() throws Exception {
        createDescriptorTable();

        assertThatThrownBy(
                        () ->
                                writeDataDefault(
                                        Collections.singletonList(
                                                GenericRow.of(
                                                        1,
                                                        BinaryString.fromString("bad"),
                                                        new BlobData(blobBytes)))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("blob-descriptor-field");
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "avro", "orc"})
    public void testMixedBlobStorageModeByFields(String format) throws Exception {
        createMixedModeTable(format);
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-mixed-blob.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("mixed"),
                                new BlobData(blobBytes),
                                blobRef)));

        readDefault(
                row -> {
                    assertThat(row.getString(1).toString()).isEqualTo("mixed");
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                    assertThat(row.getBlob(3).toDescriptor()).isEqualTo(descriptor);
                    assertThat(row.getBlob(3).toData()).isEqualTo(descriptorBytes);
                });

        long blobFiles = countFilesWithSuffix(table.fileIO(), table.location(), ".blob");
        assertThat(blobFiles).isEqualTo(1);
    }

    @Test
    public void testMixedBlobStorageModeRejectsNonDescriptorInput() throws Exception {
        createMixedModeTable();

        assertThatThrownBy(
                        () ->
                                writeDataDefault(
                                        Collections.singletonList(
                                                GenericRow.of(
                                                        1,
                                                        BinaryString.fromString("bad"),
                                                        new BlobData(blobBytes),
                                                        new BlobData(randomBytes())))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("blob-descriptor-field");
    }

    @Test
    public void testRawAndDescriptorBlobCoexistence() throws Exception {
        createRawAndDescriptorBlobTable();
        FileStoreTable table = getTableDefault();

        // Prepare external blob for the descriptor field
        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-three-type.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("mixed-types"),
                                new BlobData(blobBytes), // raw-data blob
                                blobRef))); // descriptor blob

        readDefault(
                row -> {
                    assertThat(row.getString(1).toString()).isEqualTo("mixed-types");
                    // Raw-data blob
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                    // Descriptor blob
                    assertThat(row.getBlob(3).toDescriptor()).isEqualTo(descriptor);
                    assertThat(row.getBlob(3).toData()).isEqualTo(descriptorBytes);
                });

        // Verify raw-data blob files exist (for f2)
        long blobFiles = countFilesWithSuffix(table.fileIO(), table.location(), ".blob");
        assertThat(blobFiles).isGreaterThanOrEqualTo(1);
    }

    @Test
    public void testBlobInlineFieldCanDeclareBlobWithoutBlobField() throws Exception {
        assertCreateBlobInlineFieldWithoutBlobField(
                "blob_descriptor_without_blob_field", CoreOptions.BLOB_DESCRIPTOR_FIELD.key());
        assertCreateBlobInlineFieldWithoutBlobField(
                "blob_view_without_blob_field", CoreOptions.BLOB_VIEW_FIELD.key());
    }

    @Test
    public void testBlobInlineFieldRejectsArrayBlob() {
        assertArrayBlobInlineOptionRejected(CoreOptions.BLOB_DESCRIPTOR_FIELD.key());
        assertArrayBlobInlineOptionRejected(CoreOptions.BLOB_VIEW_FIELD.key());
    }

    private void assertArrayBlobInlineOptionRejected(String optionKey) {
        assertThatThrownBy(
                        () -> {
                            Schema.Builder schemaBuilder = Schema.newBuilder();
                            schemaBuilder.column("f0", DataTypes.INT());
                            schemaBuilder.column("f1", DataTypes.ARRAY(DataTypes.BLOB()));
                            schemaBuilder.column("f2", DataTypes.BLOB());
                            schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
                            schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
                            schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
                            schemaBuilder.option(optionKey, "f1");
                            catalog.createTable(
                                    identifier(
                                            "array_blob_inline_reject_"
                                                    + optionKey
                                                            .replace('-', '_')
                                                            .replace('.', '_')),
                                    schemaBuilder.build(),
                                    true);
                        })
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage(
                        "Field 'f1' in '"
                                + optionKey
                                + "' must be a BLOB field in table schema. ARRAY<BLOB> and MAP<X, BLOB> are only supported by '"
                                + CoreOptions.BLOB_FIELD.key()
                                + "'.");
    }

    private void assertCreateBlobInlineFieldWithoutBlobField(String tableName, String optionKey)
            throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(optionKey, "f2");

        catalog.createTable(identifier(tableName), schemaBuilder.build(), true);

        assertThat(
                        catalog.getTable(identifier(tableName))
                                .rowType()
                                .getTypeAt(2)
                                .is(DataTypeRoot.BLOB))
                .isTrue();
    }

    @Test
    public void testReadRowTrackingWithBlobProjection() throws Exception {
        createTableDefault();
        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("test_row_id_projection"),
                                new BlobData(blobBytes))));

        // read from RowTrackingTable which appends _ROW_ID and _SEQUENCE_NUMBER to the schema
        FileStoreTable fileStoreTable = getTableDefault();
        RowTrackingTable rowTrackingTable = new RowTrackingTable(fileStoreTable);

        // read with projection: only _ROW_ID and f2 (blob)
        // row tracking schema indices: 0=f0, 1=f1, 2=f2, 3=_ROW_ID, 4=_SEQUENCE_NUMBER
        ReadBuilder projectedBuilder =
                rowTrackingTable.newReadBuilder().withProjection(new int[] {3, 2});
        RecordReader<InternalRow> projectedReader =
                projectedBuilder.newRead().createReader(projectedBuilder.newScan().plan());
        AtomicInteger projectedCount = new AtomicInteger(0);
        projectedReader.forEachRemaining(
                row -> {
                    projectedCount.incrementAndGet();
                    // field 0 = _ROW_ID
                    assertThat(row.isNullAt(0)).isFalse();
                    // field 1 = f2 (blob)
                    assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes);
                });
        assertThat(projectedCount.get()).isEqualTo(1);
    }

    @Test
    void testReadBlobAfterAlterTableAndCompaction() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "100 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        // Step 1: write data with schemaId=0
        commitDefault(writeDataDefault(100, 1));

        // Step 2: ALTER TABLE SET an unrelated option -> schemaId becomes 1
        catalog.alterTable(
                identifier(), SchemaChange.setOption("snapshot.num-retained.min", "5"), false);

        // Step 3: write more data with schemaId=1
        commitDefault(writeDataDefault(100, 1));

        // Step 4: compact blob table using DataEvolutionCompactCoordinator
        FileStoreTable table = getTableDefault();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, false, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks.size()).isGreaterThan(0);
        List<CommitMessage> compactMessages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            compactMessages.add(task.doCompact(table, commitUser));
        }
        commitDefault(compactMessages);

        // Step 5: read after compaction
        readDefault(row -> assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes));
    }

    @Test
    void testReadBlobAfterAddColumnAndCompaction() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "100 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        {
            FileStoreTable t = getTableDefault();
            StreamWriteBuilder b = t.newStreamWriteBuilder().withCommitUser(commitUser);
            try (StreamTableWrite w = b.newWrite()) {
                for (int j = 0; j < 100; j++) {
                    w.write(
                            GenericRow.of(
                                    1, BinaryString.fromString("batch1"), new BlobData(blobBytes)));
                }
                commitDefault(w.prepareCommit(false, Long.MAX_VALUE));
            }
        }

        catalog.alterTable(identifier(), SchemaChange.addColumn("f3", DataTypes.STRING()), false);

        {
            FileStoreTable t = getTableDefault();
            StreamWriteBuilder b = t.newStreamWriteBuilder().withCommitUser(commitUser);
            try (StreamTableWrite w = b.newWrite()) {
                for (int j = 0; j < 100; j++) {
                    w.write(
                            GenericRow.of(
                                    2,
                                    BinaryString.fromString("batch2"),
                                    new BlobData(blobBytes),
                                    BinaryString.fromString("after-add")));
                }
                commitDefault(w.prepareCommit(false, Long.MAX_VALUE));
            }
        }

        FileStoreTable table = getTableDefault();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, false, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks.size()).isGreaterThan(0);
        List<CommitMessage> compactMessages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            compactMessages.add(task.doCompact(table, commitUser));
        }
        commitDefault(compactMessages);

        AtomicInteger batch1Count = new AtomicInteger(0);
        AtomicInteger batch2Count = new AtomicInteger(0);
        readDefault(
                row -> {
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                    if (row.getInt(0) == 1) {
                        batch1Count.incrementAndGet();
                    } else if (row.getInt(0) == 2) {
                        batch2Count.incrementAndGet();
                    }
                });
        assertThat(batch1Count.get()).isEqualTo(100);
        assertThat(batch2Count.get()).isEqualTo(100);
    }

    @Test
    void testReadBlobAfterDropColumnAndCompaction() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.column("f3", DataTypes.STRING());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "100 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        {
            FileStoreTable t = getTableDefault();
            StreamWriteBuilder b = t.newStreamWriteBuilder().withCommitUser(commitUser);
            try (StreamTableWrite w = b.newWrite()) {
                for (int j = 0; j < 100; j++) {
                    w.write(
                            GenericRow.of(
                                    1,
                                    BinaryString.fromString("batch1"),
                                    new BlobData(blobBytes),
                                    BinaryString.fromString("before-drop")));
                }
                commitDefault(w.prepareCommit(false, Long.MAX_VALUE));
            }
        }

        catalog.alterTable(identifier(), SchemaChange.dropColumn("f3"), false);

        {
            FileStoreTable t = getTableDefault();
            StreamWriteBuilder b = t.newStreamWriteBuilder().withCommitUser(commitUser);
            try (StreamTableWrite w = b.newWrite()) {
                for (int j = 0; j < 100; j++) {
                    w.write(
                            GenericRow.of(
                                    2, BinaryString.fromString("batch2"), new BlobData(blobBytes)));
                }
                commitDefault(w.prepareCommit(false, Long.MAX_VALUE));
            }
        }

        FileStoreTable table = getTableDefault();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, false, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks.size()).isGreaterThan(0);
        List<CommitMessage> compactMessages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            compactMessages.add(task.doCompact(table, commitUser));
        }
        commitDefault(compactMessages);

        AtomicInteger batch1Count = new AtomicInteger(0);
        AtomicInteger batch2Count = new AtomicInteger(0);
        readDefault(
                row -> {
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                    if (row.getInt(0) == 1) {
                        batch1Count.incrementAndGet();
                    } else if (row.getInt(0) == 2) {
                        batch2Count.incrementAndGet();
                    }
                });
        assertThat(batch1Count.get()).isEqualTo(100);
        assertThat(batch2Count.get()).isEqualTo(100);
    }

    @Disabled("Reproduce: rename blob column causes read failure after compaction")
    @Test
    void testRenameBlobColumnReadFailure() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "100 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        // Step 1: write blob data — blob files record writeCols=["f2"]
        commitDefault(writeDataDefault(100, 1));

        // Step 2: rename blob column f2 -> f2_renamed
        catalog.alterTable(identifier(), SchemaChange.renameColumn("f2", "f2_renamed"), false);

        // Step 3: write more data — new blob files have writeCols=["f2_renamed"]
        commitDefault(writeDataDefault(100, 1));

        // Step 4: compact merges files into the same split
        FileStoreTable table = getTableDefault();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, false, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks.size()).isGreaterThan(0);
        List<CommitMessage> compactMessages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            compactMessages.add(task.doCompact(table, commitUser));
        }
        commitDefault(compactMessages);

        // Step 5: read fails —
        assertThatThrownBy(() -> readDefault(row -> {}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("All files in this bunch should have the same write columns");
    }

    @Test
    void testRenameBlobColumnShouldFail() throws Exception {
        createTableDefault();
        commitDefault(writeDataDefault(10, 1));

        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier(),
                                        SchemaChange.renameColumn("f2", "f2_renamed"),
                                        false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Cannot rename BLOB column");
    }

    @Test
    public void testBlobViewE2E() throws Exception {
        String upstreamTableName = "UpstreamBlob";
        Schema.Builder upstreamSchema = Schema.newBuilder();
        upstreamSchema.column("id", DataTypes.INT());
        upstreamSchema.column("name", DataTypes.STRING());
        upstreamSchema.column("image", DataTypes.BLOB());
        upstreamSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        upstreamSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        upstreamSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(upstreamTableName), upstreamSchema.build(), true);

        FileStoreTable upstreamTable = getTable(identifier(upstreamTableName));
        byte[] imageBytes1 = randomBytes();
        byte[] imageBytes2 = randomBytes();
        writeRows(
                upstreamTable,
                Arrays.asList(
                        GenericRow.of(
                                1, BinaryString.fromString("row1"), new BlobData(imageBytes1)),
                        GenericRow.of(
                                2, BinaryString.fromString("row2"), new BlobData(imageBytes2)),
                        GenericRow.of(3, BinaryString.fromString("row3"), null)));

        int imageFieldId =
                upstreamTable.rowType().getFields().stream()
                        .filter(f -> f.name().equals("image"))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException("image field not found"))
                        .id();

        RowTrackingTable upstreamRowTracking = new RowTrackingTable(upstreamTable);
        ReadBuilder rowIdReader =
                upstreamRowTracking.newReadBuilder().withProjection(new int[] {0, 3});
        Map<Integer, Long> idToRowId = new HashMap<>();
        Map<Integer, byte[]> idToBlob = new HashMap<>();
        idToBlob.put(1, imageBytes1);
        idToBlob.put(2, imageBytes2);
        idToBlob.put(3, null);
        rowIdReader
                .newRead()
                .createReader(rowIdReader.newScan().plan())
                .forEachRemaining(
                        row -> {
                            int id = row.getInt(0);
                            idToRowId.put(id, row.getLong(1));
                        });
        assertThat(idToRowId.size()).isEqualTo(3);

        String downstreamTableName = "DownstreamView";
        Schema.Builder downstreamSchema = Schema.newBuilder();
        downstreamSchema.column("id", DataTypes.INT());
        downstreamSchema.column("label", DataTypes.STRING());
        downstreamSchema.column("image", DataTypes.BLOB());
        downstreamSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        downstreamSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        downstreamSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        downstreamSchema.option(CoreOptions.BLOB_FIELD.key(), "image");
        downstreamSchema.option(CoreOptions.BLOB_VIEW_FIELD.key(), "image");
        catalog.createTable(identifier(downstreamTableName), downstreamSchema.build(), true);

        FileStoreTable downstreamTable = getTable(identifier(downstreamTableName));
        String upstreamFullName = database + "." + upstreamTableName;
        writeRows(
                downstreamTable,
                Arrays.asList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("label1"),
                                Blob.fromView(
                                        new BlobViewStruct(
                                                Identifier.fromString(upstreamFullName),
                                                imageFieldId,
                                                idToRowId.get(1)))),
                        GenericRow.of(
                                2,
                                BinaryString.fromString("label2"),
                                Blob.fromView(
                                        new BlobViewStruct(
                                                Identifier.fromString(upstreamFullName),
                                                imageFieldId,
                                                idToRowId.get(2)))),
                        GenericRow.of(
                                3,
                                BinaryString.fromString("label3"),
                                Blob.fromView(
                                        new BlobViewStruct(
                                                Identifier.fromString(upstreamFullName),
                                                imageFieldId,
                                                idToRowId.get(3))))));

        ReadBuilder downstreamReadBuilder = downstreamTable.newReadBuilder();
        downstreamReadBuilder
                .newRead()
                .createReader(downstreamReadBuilder.newScan().plan())
                .forEachRemaining(
                        row -> {
                            int id = row.getInt(0);
                            if (idToBlob.get(id) == null) {
                                assertThat(row.isNullAt(2)).isTrue();
                                assertThat(row.getBlob(2)).isNull();
                                return;
                            }
                            Blob blob = row.getBlob(2);
                            assertThat(blob).isInstanceOf(BlobView.class);
                            assertThat(((BlobView) blob).isResolved()).isTrue();
                            assertThat(blob.toData()).isEqualTo(idToBlob.get(id));
                        });
    }

    @Test
    public void testForwardBlobViewReference() throws Exception {
        String upstreamTableName = "UpstreamBlobForward";
        Schema.Builder upstreamSchema = Schema.newBuilder();
        upstreamSchema.column("id", DataTypes.INT());
        upstreamSchema.column("image", DataTypes.BLOB());
        upstreamSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        upstreamSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        upstreamSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(upstreamTableName), upstreamSchema.build(), true);

        FileStoreTable upstreamTable = getTable(identifier(upstreamTableName));
        byte[] imageBytes1 = randomBytes();
        byte[] imageBytes2 = randomBytes();
        writeRows(
                upstreamTable,
                Arrays.asList(
                        GenericRow.of(1, new BlobData(imageBytes1)),
                        GenericRow.of(2, new BlobData(imageBytes2))));

        int imageFieldId = upstreamTable.rowType().getField("image").id();
        RowTrackingTable upstreamRowTracking = new RowTrackingTable(upstreamTable);
        ReadBuilder rowIdReader =
                upstreamRowTracking.newReadBuilder().withProjection(new int[] {0, 2});
        Map<Integer, Long> idToRowId = new HashMap<>();
        rowIdReader
                .newRead()
                .createReader(rowIdReader.newScan().plan())
                .forEachRemaining(row -> idToRowId.put(row.getInt(0), row.getLong(1)));
        assertThat(idToRowId.size()).isEqualTo(2);

        String firstViewTableName = "FirstBlobView";
        Schema.Builder firstViewSchema = Schema.newBuilder();
        firstViewSchema.column("id", DataTypes.INT());
        firstViewSchema.column("image", DataTypes.BLOB());
        firstViewSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        firstViewSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        firstViewSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        firstViewSchema.option(CoreOptions.BLOB_FIELD.key(), "image");
        firstViewSchema.option(CoreOptions.BLOB_VIEW_FIELD.key(), "image");
        catalog.createTable(identifier(firstViewTableName), firstViewSchema.build(), true);

        String upstreamFullName = database + "." + upstreamTableName;
        BlobViewStruct viewStruct1 =
                new BlobViewStruct(
                        Identifier.fromString(upstreamFullName), imageFieldId, idToRowId.get(1));
        BlobViewStruct viewStruct2 =
                new BlobViewStruct(
                        Identifier.fromString(upstreamFullName), imageFieldId, idToRowId.get(2));
        FileStoreTable firstViewTable = getTable(identifier(firstViewTableName));
        writeRows(
                firstViewTable,
                Arrays.asList(
                        GenericRow.of(1, Blob.fromView(viewStruct1)),
                        GenericRow.of(2, Blob.fromView(viewStruct2))));

        String secondViewTableName = "SecondBlobView";
        Schema.Builder secondViewSchema = Schema.newBuilder();
        secondViewSchema.column("id", DataTypes.INT());
        secondViewSchema.column("image", DataTypes.BLOB());
        secondViewSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        secondViewSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        secondViewSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        secondViewSchema.option(CoreOptions.BLOB_FIELD.key(), "image");
        secondViewSchema.option(CoreOptions.BLOB_VIEW_FIELD.key(), "image");
        catalog.createTable(identifier(secondViewTableName), secondViewSchema.build(), true);

        Map<String, String> preserveBlobViewOptions = new HashMap<>();
        preserveBlobViewOptions.put(CoreOptions.BLOB_VIEW_RESOLVE_ENABLED.key(), "false");
        FileStoreTable firstViewWithoutResolve = firstViewTable.copy(preserveBlobViewOptions);
        ReadBuilder preserveReadBuilder = firstViewWithoutResolve.newReadBuilder();
        RecordReader<InternalRow> preserveReader =
                preserveReadBuilder.newRead().createReader(preserveReadBuilder.newScan().plan());
        List<InternalRow> rowsToForward = new ArrayList<>();
        InternalRowSerializer firstViewSerializer =
                new InternalRowSerializer(firstViewWithoutResolve.rowType());
        preserveReader.forEachRemaining(row -> rowsToForward.add(firstViewSerializer.copy(row)));
        preserveReader.close();

        rowsToForward.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        Blob preservedBlob1 = rowsToForward.get(0).getBlob(1);
        Blob preservedBlob2 = rowsToForward.get(1).getBlob(1);
        assertThat(preservedBlob1).isInstanceOf(BlobView.class);
        assertThat(preservedBlob2).isInstanceOf(BlobView.class);
        assertThat(((BlobView) preservedBlob1).isResolved()).isFalse();
        assertThat(((BlobView) preservedBlob2).isResolved()).isFalse();
        assertThat(((BlobView) preservedBlob1).viewStruct()).isEqualTo(viewStruct1);
        assertThat(((BlobView) preservedBlob2).viewStruct()).isEqualTo(viewStruct2);

        FileStoreTable secondViewTable = getTable(identifier(secondViewTableName));
        writeRows(secondViewTable, rowsToForward);

        FileStoreTable secondViewWithoutResolve = secondViewTable.copy(preserveBlobViewOptions);
        ReadBuilder verifyReferenceBuilder = secondViewWithoutResolve.newReadBuilder();
        RecordReader<InternalRow> verifyReferenceReader =
                verifyReferenceBuilder
                        .newRead()
                        .createReader(verifyReferenceBuilder.newScan().plan());
        List<InternalRow> secondViewRawRows = new ArrayList<>();
        InternalRowSerializer secondViewSerializer =
                new InternalRowSerializer(secondViewWithoutResolve.rowType());
        verifyReferenceReader.forEachRemaining(
                row -> secondViewRawRows.add(secondViewSerializer.copy(row)));
        verifyReferenceReader.close();

        secondViewRawRows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        assertThat(((BlobView) secondViewRawRows.get(0).getBlob(1)).viewStruct())
                .isEqualTo(viewStruct1);
        assertThat(((BlobView) secondViewRawRows.get(1).getBlob(1)).viewStruct())
                .isEqualTo(viewStruct2);

        Map<Integer, byte[]> idToBlob = new HashMap<>();
        idToBlob.put(1, imageBytes1);
        idToBlob.put(2, imageBytes2);
        ReadBuilder secondViewReadBuilder = secondViewTable.newReadBuilder();
        secondViewReadBuilder
                .newRead()
                .createReader(secondViewReadBuilder.newScan().plan())
                .forEachRemaining(
                        row -> {
                            int id = row.getInt(0);
                            Blob blob = row.getBlob(1);
                            assertThat(blob).isInstanceOf(BlobView.class);
                            assertThat(((BlobView) blob).isResolved()).isTrue();
                            assertThat(blob.toData()).isEqualTo(idToBlob.get(id));
                        });
    }

    @Test
    public void testBlobProjectionExcludesBlobColumn() throws Exception {
        createTableDefault();
        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                42, BinaryString.fromString("hello"), new BlobData(blobBytes))));

        Table table = getTableDefault();
        // Project only f0 and f1 (indices 0, 1), excluding blob column f2
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0, 1});
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getInt(0)).isEqualTo(42);
                    assertThat(row.getString(1).toString()).isEqualTo("hello");
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testBlobProjectionOnlyBlobColumn() throws Exception {
        createTableDefault();
        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                42, BinaryString.fromString("hello"), new BlobData(blobBytes))));

        Table table = getTableDefault();
        // Project only blob column f2 (index 2)
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {2});
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes);
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testNullBlobValues() throws Exception {
        createTableDefault();
        writeDataDefault(
                Arrays.asList(
                        GenericRow.of(0, BinaryString.fromString("a"), new BlobData(blobBytes)),
                        GenericRow.of(1, BinaryString.fromString("b"), null),
                        GenericRow.of(2, BinaryString.fromString("c"), new BlobData(blobBytes)),
                        GenericRow.of(3, BinaryString.fromString("d"), null),
                        GenericRow.of(4, BinaryString.fromString("e"), new BlobData(blobBytes))));

        Table table = getTableDefault();
        ReadBuilder readBuilder = table.newReadBuilder();
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());

        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(r -> rows.add(serializer.copy(r)));
        assertThat(rows.size()).isEqualTo(5);

        rows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        // Non-null blobs
        assertThat(rows.get(0).getBlob(2).toData()).isEqualTo(blobBytes);
        assertThat(rows.get(2).getBlob(2).toData()).isEqualTo(blobBytes);
        assertThat(rows.get(4).getBlob(2).toData()).isEqualTo(blobBytes);
        // Null blobs
        assertThat(rows.get(1).isNullAt(2)).isTrue();
        assertThat(rows.get(3).isNullAt(2)).isTrue();
    }

    @Test
    public void testBlobAsDescriptorReadMode() throws Exception {
        createTableDefault();
        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1, BinaryString.fromString("test"), new BlobData(blobBytes))));

        FileStoreTable table = getTableDefault();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true");
        Table tableWithDescriptorMode = table.copy(options);

        ReadBuilder readBuilder = tableWithDescriptorMode.newReadBuilder();
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    Blob blob = row.getBlob(2);
                    // In descriptor mode, toDescriptor() should work
                    BlobDescriptor descriptor = blob.toDescriptor();
                    assertThat(descriptor).isNotNull();
                    assertThat(descriptor.uri()).isNotNull();
                    assertThat(descriptor.length()).isGreaterThan(0);
                    // The data should still be accessible via toData()
                    assertThat(blob.toData()).isEqualTo(blobBytes);
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testBlobCompactionSingleField() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        // Write multiple batches to create multiple blob files
        commitDefault(writeDataDefault(50, 20));

        FileStoreTable table = getTableDefault();
        List<DataFileMeta> before =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        long beforeBlobCount =
                before.stream()
                        .filter(
                                file ->
                                        org.apache.paimon.format.blob.BlobFileFormat.isBlobFile(
                                                file.fileName()))
                        .count();
        assertThat(beforeBlobCount).isGreaterThan(1);

        // Run blob compaction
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

        // Read and verify data correctness
        AtomicInteger readCount = new AtomicInteger(0);
        readDefault(
                row -> {
                    readCount.incrementAndGet();
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                });
        assertThat(readCount.get()).isEqualTo(1000);

        // Verify no more blob compaction tasks needed
        table = getTableDefault();
        coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks2;
        try {
            tasks2 = coordinator.plan();
        } catch (EndOfScanException e) {
            tasks2 = Collections.emptyList();
        }
        assertThat(tasks2.stream().anyMatch(task -> task.type() == BLOB)).isFalse();
    }

    @Test
    public void testAddAudioFrameColumn() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        writeRows(getTableDefault(), Collections.singletonList(GenericRow.of(0)));
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(
                        "audio", DataTypes.BYTES(), "__AUDIO_FRAME_FIELD; recording"),
                false);
        FileStoreTable table = getTableDefault();
        assertThat(table.rowType().getField("audio").type()).isEqualTo(DataTypes.BLOB());
        assertThat(table.rowType().getField("audio").description()).isEqualTo("recording");
        assertThat(table.coreOptions().audioFrameFields())
                .isEqualTo(Collections.singleton("audio"));
        assertThat(read(table).get(0).isNullAt(1)).isTrue();
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier(),
                                        SchemaChange.updateColumnComment(
                                                "id", "__AUDIO_FRAME_FIELD"),
                                        false))
                .isInstanceOf(IllegalArgumentException.class);
        catalog.alterTable(identifier(), SchemaChange.dropColumn("audio"), false);
        assertThat(getTableDefault().coreOptions().audioFrameFields().isEmpty()).isTrue();
    }

    @Test
    public void testAddVideoColumnToExistingImages() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("image", DataTypes.BLOB())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable oldTable = getTableDefault();
        byte[] image = "original-image".getBytes();
        writeRows(oldTable, Collections.singletonList(GenericRow.of(0, new BlobData(image))));
        long oldSnapshot = oldTable.latestSnapshot().get().id();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("video", DataTypes.BYTES(), "__VIDEO_FRAME_FIELD"),
                false);
        FileStoreTable table = getTableDefault();
        List<InternalRow> rows = read(table);
        assertThat(rows.size()).isEqualTo(1);
        assertThat(rows.get(0).getBlob(1).toData()).isEqualTo(image);
        assertThat(rows.get(0).isNullAt(2)).isTrue();

        // An already running writer can still append rows using the old schema.
        writeRows(oldTable, Collections.singletonList(GenericRow.of(1, new BlobData(image))));
        byte[] payload = "complete-video".getBytes();
        java.nio.file.Path source = tempPath.resolve("evolved-video.mp4");
        java.nio.file.Files.write(source, payload);
        writeRows(
                table,
                Collections.singletonList(
                        GenericRow.of(
                                2,
                                new BlobData(image),
                                Blob.fromDescriptor(
                                        UriReader.fromFile(LocalFileIO.create()),
                                        new VideoFrameDescriptor(
                                                new Path(source.toUri()).toString(),
                                                0,
                                                payload.length,
                                                7)))));
        rows = read(table, org.apache.paimon.utils.Pair.of(CoreOptions.BLOB_AS_DESCRIPTOR, "true"));
        rows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        assertThat(rows.size()).isEqualTo(3);
        assertThat(rows.get(0).isNullAt(2)).isTrue();
        assertThat(rows.get(1).isNullAt(2)).isTrue();
        assertThat(rows.get(2).getBlob(2).toData()).isEqualTo(payload);
        assertThat(((VideoFrameDescriptor) rows.get(2).getBlob(2).toDescriptor()).frameIndex())
                .isEqualTo(7);
        assertThat(liveVideoFiles(table).size()).isEqualTo(1);
        assertThat(
                        read(table.copy(
                                        Collections.singletonMap(
                                                "scan.snapshot-id", "" + oldSnapshot)))
                                .size())
                .isEqualTo(1);

        // Adding another video column automatically preserves the existing video field.
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("second", DataTypes.BLOB(), "__VIDEO_FRAME_FIELD"),
                false);
        assertThat(getTableDefault().schema().options().get("video-frame-field"))
                .isEqualTo("video,second");
        for (InternalRow row : read(getTableDefault())) {
            assertThat(row.isNullAt(3)).isTrue();
        }

        catalog.alterTable(identifier(), SchemaChange.dropColumn("video"), false);
        assertThat(getTableDefault().schema().options().get("video-frame-field"))
                .isEqualTo("second");
        assertThat(read(getTableDefault()).size()).isEqualTo(3);
        catalog.alterTable(identifier(), SchemaChange.dropColumn("second"), false);
        assertThat(getTableDefault().schema().options().containsKey("video-frame-field")).isFalse();
        assertThat(read(getTableDefault()).size()).isEqualTo(3);
    }

    @Test
    public void testRejectUnsafeVideoColumnEvolution() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("image", DataTypes.BLOB())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        writeRows(
                getTableDefault(),
                Collections.singletonList(GenericRow.of(0, new BlobData(new byte[] {1}))));
        for (List<SchemaChange> changes :
                Arrays.asList(
                        Collections.singletonList(
                                SchemaChange.setOption("video-frame-field", "image")),
                        Arrays.asList(
                                SchemaChange.addColumn("bad", DataTypes.BLOB()),
                                SchemaChange.setOption("video-frame-field", "bad")))) {
            assertThatThrownBy(() -> catalog.alterTable(identifier(), changes, false))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(getTableDefault().schema().id()).isZero();
        }
        for (org.apache.paimon.types.DataType type :
                Arrays.asList(DataTypes.INT(), DataTypes.BLOB().notNull())) {
            assertThatThrownBy(
                            () ->
                                    catalog.alterTable(
                                            identifier(),
                                            SchemaChange.addColumn(
                                                    "bad", type, "__VIDEO_FRAME_FIELD"),
                                            false))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(getTableDefault().schema().id()).isZero();
        }
        // Editing an existing column's comment must not change its storage mode.
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier(),
                                        SchemaChange.updateColumnComment(
                                                "image", "__VIDEO_FRAME_FIELD"),
                                        false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(getTableDefault().schema().options().containsKey("video-frame-field")).isFalse();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("video", DataTypes.BLOB(), "__VIDEO_FRAME_FIELD"),
                false);
        for (String value : Arrays.asList("", "image", "video,image")) {
            assertThatThrownBy(
                            () ->
                                    catalog.alterTable(
                                            identifier(),
                                            SchemaChange.setOption("video-frame-field", value),
                                            false))
                    .isInstanceOf(UnsupportedOperationException.class);
        }
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier(),
                                        SchemaChange.removeOption("video-frame-field"),
                                        false))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(
                        () ->
                                getTableDefault()
                                        .copy(
                                                Collections.singletonMap(
                                                        "video-frame-field", "video,image")))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testStaggeredMediaRolling() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("audio", DataTypes.BLOB())
                        .column("video", DataTypes.BLOB())
                        .option(CoreOptions.TARGET_FILE_ROW_NUM.key(), "1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.AUDIO_FRAME_FIELD.key(), "audio")
                        .option(CoreOptions.VIDEO_FRAME_FIELD.key(), "video")
                        .build();
        catalog.createTable(identifier(), schema, true);
        java.nio.file.Path source = tempPath.resolve("media");
        java.nio.file.Files.write(source, new byte[4]);
        String uri = new Path(source.toUri()).toString();
        UriReader reader = UriReader.fromFile(LocalFileIO.create());
        // Audio changes on row 1, video on row 2. The new audio must not extend the first group.
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            rows.add(
                    GenericRow.of(
                            i,
                            Blob.fromDescriptor(
                                    reader, new AudioFrameDescriptor(uri, i == 0 ? 0 : 1, 1, i)),
                            Blob.fromDescriptor(
                                    reader, new VideoFrameDescriptor(uri, 2 + i / 2, 1, i % 2))));
        }
        FileStoreTable table = getTableDefault();
        writeRows(table, rows);
        assertThat(
                        table.store().newScan().plan().files().stream()
                                .map(org.apache.paimon.manifest.ManifestEntry::file)
                                .filter(file -> file.fileName().endsWith(".video"))
                                .map(DataFileMeta::rowCount)
                                .collect(Collectors.toList()))
                .isEqualTo(Arrays.asList(2L, 2L));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAudioRollingAndCompaction(boolean withVideo) throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("audio", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.TARGET_FILE_ROW_NUM.key(), "1");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.AUDIO_FRAME_FIELD.key(), "audio");
        if (withVideo) {
            schemaBuilder.column("video", DataTypes.BLOB());
            schemaBuilder.option(CoreOptions.VIDEO_FRAME_FIELD.key(), "video");
        }
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        byte[] firstBytes = "first-audio".getBytes();
        byte[] secondBytes = "second-audio".getBytes();
        java.nio.file.Path firstSource = tempPath.resolve("first-source.mp4");
        java.nio.file.Path secondSource = tempPath.resolve("second-source.mp4");
        java.nio.file.Files.write(firstSource, firstBytes);
        java.nio.file.Files.write(secondSource, secondBytes);
        UriReader sourceReader = UriReader.fromFile(LocalFileIO.create());
        String firstUri = new Path(firstSource.toUri()).toString();
        String secondUri = new Path(secondSource.toUri()).toString();

        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Blob audio =
                    Blob.fromDescriptor(
                            sourceReader,
                            new AudioFrameDescriptor(
                                    i < 3 ? firstUri : secondUri,
                                    0,
                                    i < 3 ? firstBytes.length : secondBytes.length,
                                    i < 3 ? i : i - 3));
            if (withVideo) {
                // Change video inside each recording while a row-count roll is pending.
                Blob video =
                        Blob.fromDescriptor(
                                sourceReader,
                                new VideoFrameDescriptor(
                                        i % 2 == 0 ? firstUri : secondUri,
                                        0,
                                        i % 2 == 0 ? firstBytes.length : secondBytes.length,
                                        i / 2));
                rows.add(GenericRow.of(i, audio, video));
            } else {
                rows.add(GenericRow.of(i, audio));
            }
        }
        writeRows(getTableDefault(), rows);

        FileStoreTable table = getTableDefault();
        List<DataFileMeta> audioFiles = liveAudioFiles(table);
        assertThat(audioFiles.size()).isEqualTo(2);
        assertThat(
                        audioFiles.stream()
                                .map(DataFileMeta::rowCount)
                                .sorted()
                                .collect(Collectors.toList()))
                .isEqualTo(Arrays.asList(2L, 3L));
        for (DataFileMeta audioFile : audioFiles) {
            Path path =
                    table.store()
                            .pathFactory()
                            .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                            .toPath(audioFile);
            try (SeekableInputStream in = table.fileIO().newInputStream(path)) {
                AudioFileMeta meta = new AudioFileMeta(in, table.fileIO().getFileSize(path), null);
                assertThat(meta.physicalAudioNumber()).isOne();
                assertThat(meta.spanNumber()).isOne();
                assertThat(meta.rowCount()).isEqualTo(audioFile.rowCount());
            }
        }
        assertAudioSampleRows(table, firstBytes, secondBytes);

        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        List<CommitMessage> compactMessages = new ArrayList<>();
        int blobTaskCount = 0;
        for (DataEvolutionCompactTask task : tasks) {
            if (task.type() == BLOB) {
                blobTaskCount++;
            }
            compactMessages.add(task.doCompact(table, commitUser));
        }
        assertThat(blobTaskCount).isEqualTo(withVideo ? 2 : 1);
        commitDefault(compactMessages);

        table = getTableDefault();
        audioFiles = liveAudioFiles(table);
        assertThat(audioFiles.size()).isEqualTo(1);
        DataFileMeta compacted = audioFiles.get(0);
        Path compactedPath =
                table.store()
                        .pathFactory()
                        .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                        .toPath(compacted);
        try (SeekableInputStream in = table.fileIO().newInputStream(compactedPath)) {
            AudioFileMeta meta =
                    new AudioFileMeta(in, table.fileIO().getFileSize(compactedPath), null);
            assertThat(meta.rowCount()).isEqualTo(5);
            assertThat(meta.physicalAudioNumber()).isEqualTo(2);
            assertThat(meta.spanNumber()).isEqualTo(2);
        }
        assertAudioSampleRows(table, firstBytes, secondBytes);
    }

    private void assertAudioSampleRows(FileStoreTable table, byte[] first, byte[] second)
            throws Exception {
        ReadBuilder builder =
                table.copy(Collections.singletonMap("blob-as-descriptor", "true")).newReadBuilder();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            AtomicInteger count = new AtomicInteger();
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        AudioFrameDescriptor descriptor =
                                (AudioFrameDescriptor) row.getBlob(1).toDescriptor();
                        assertThat(descriptor.startSample()).isEqualTo(id < 3 ? id : id - 3);
                        assertThat(descriptor.sampleCount()).isOne();
                        assertThat(row.getBlob(1).toData()).isEqualTo(id < 3 ? first : second);
                        if (row.getFieldCount() == 3) {
                            assertThat(row.getBlob(2).toData())
                                    .isEqualTo(id % 2 == 0 ? first : second);
                            assertThat(
                                            ((VideoFrameDescriptor) row.getBlob(2).toDescriptor())
                                                    .frameIndex())
                                    .isEqualTo(id / 2);
                        }
                        count.incrementAndGet();
                    });
            assertThat(count.get()).isEqualTo(5);
        }
    }

    @Test
    public void testAudioCompactionDoesNotRollAtIndexTarget() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("audio", DataTypes.BLOB())
                        .option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 kb")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.AUDIO_FRAME_FIELD.key(), "audio")
                        .build();
        catalog.createTable(identifier(), schema, true);
        FileStoreTable table = getTableDefault();
        String uri =
                java.nio.file.Files.write(tempPath.resolve("source.wav"), new byte[] {1})
                        .toUri()
                        .toString();
        UriReader reader = UriReader.fromFile(table.fileIO());
        Blob first = Blob.fromDescriptor(reader, new AudioFrameDescriptor(uri, 0, 1, 0));
        Blob second =
                Blob.fromDescriptor(reader, new AudioFrameDescriptor(uri, 0, 1, 1L << 40, 2, 1));
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < 160; i++) {
            rows.add(GenericRow.of(i, i % 2 == 0 ? first : second));
        }
        writeRows(table, rows);
        assertThat(liveAudioFiles(table).size()).isEqualTo(2);

        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks.size()).isOne();
        commitDefault(Collections.singletonList(tasks.get(0).doCompact(table, commitUser)));
        List<DataFileMeta> files = liveAudioFiles(table);
        assertThat(files.size()).isOne();
        assertThat(files.get(0).rowCount()).isEqualTo(rows.size());
        assertThat(files.get(0).fileSize()).isGreaterThan(1024L);
    }

    private List<DataFileMeta> liveAudioFiles(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(org.apache.paimon.manifest.ManifestEntry::file)
                .filter(file -> file.fileName().endsWith(".audio"))
                .collect(Collectors.toList());
    }

    @Test
    public void testVideoRollingAndCompaction() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("video", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.TARGET_FILE_ROW_NUM.key(), "1");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.VIDEO_FRAME_FIELD.key(), "video");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        byte[] firstBytes = "first-video".getBytes();
        byte[] secondBytes = "second-video".getBytes();
        java.nio.file.Path firstSource = tempPath.resolve("first-source.mp4");
        java.nio.file.Path secondSource = tempPath.resolve("second-source.mp4");
        java.nio.file.Files.write(firstSource, firstBytes);
        java.nio.file.Files.write(secondSource, secondBytes);
        UriReader sourceReader = UriReader.fromFile(LocalFileIO.create());
        String firstUri = new Path(firstSource.toUri()).toString();
        String secondUri = new Path(secondSource.toUri()).toString();

        writeRows(
                getTableDefault(),
                Arrays.asList(
                        GenericRow.of(
                                0,
                                Blob.fromDescriptor(
                                        sourceReader,
                                        new VideoFrameDescriptor(
                                                firstUri, 0, firstBytes.length, 0))),
                        GenericRow.of(
                                1,
                                Blob.fromDescriptor(
                                        sourceReader,
                                        new VideoFrameDescriptor(
                                                firstUri, 0, firstBytes.length, 1))),
                        GenericRow.of(
                                2,
                                Blob.fromDescriptor(
                                        sourceReader,
                                        new VideoFrameDescriptor(
                                                firstUri, 0, firstBytes.length, 2))),
                        GenericRow.of(
                                3,
                                Blob.fromDescriptor(
                                        sourceReader,
                                        new VideoFrameDescriptor(
                                                secondUri, 0, secondBytes.length, 0))),
                        GenericRow.of(
                                4,
                                Blob.fromDescriptor(
                                        sourceReader,
                                        new VideoFrameDescriptor(
                                                secondUri, 0, secondBytes.length, 1)))));

        FileStoreTable table = getTableDefault();
        List<DataFileMeta> videoFiles = liveVideoFiles(table);
        assertThat(videoFiles.size()).isEqualTo(2);
        assertThat(
                        videoFiles.stream()
                                .map(DataFileMeta::rowCount)
                                .sorted()
                                .collect(Collectors.toList()))
                .isEqualTo(Arrays.asList(2L, 3L));
        for (DataFileMeta videoFile : videoFiles) {
            Path path =
                    table.store()
                            .pathFactory()
                            .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                            .toPath(videoFile);
            try (SeekableInputStream in = table.fileIO().newInputStream(path)) {
                VideoFileMeta meta = new VideoFileMeta(in, table.fileIO().getFileSize(path), null);
                assertThat(meta.physicalVideoNumber()).isOne();
                assertThat(meta.runNumber()).isOne();
                assertThat(meta.recordNumber()).isEqualTo(videoFile.rowCount());
            }
        }
        assertVideoRows(table, firstBytes, secondBytes);

        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, true, false, table.latestSnapshot().get());
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        List<CommitMessage> compactMessages = new ArrayList<>();
        int blobTaskCount = 0;
        for (DataEvolutionCompactTask task : tasks) {
            if (task.type() == BLOB) {
                blobTaskCount++;
            }
            compactMessages.add(task.doCompact(table, commitUser));
        }
        assertThat(blobTaskCount).isEqualTo(1);
        commitDefault(compactMessages);

        table = getTableDefault();
        videoFiles = liveVideoFiles(table);
        assertThat(videoFiles.size()).isEqualTo(1);
        DataFileMeta compacted = videoFiles.get(0);
        Path compactedPath =
                table.store()
                        .pathFactory()
                        .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                        .toPath(compacted);
        try (SeekableInputStream in = table.fileIO().newInputStream(compactedPath)) {
            VideoFileMeta meta =
                    new VideoFileMeta(in, table.fileIO().getFileSize(compactedPath), null);
            assertThat(meta.recordNumber()).isEqualTo(5);
            assertThat(meta.physicalVideoNumber()).isEqualTo(2);
            assertThat(meta.runNumber()).isEqualTo(2);
        }
        assertVideoRows(table, firstBytes, secondBytes);
    }

    @Test
    public void testVideoRollingByBlobTargetSize() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("video", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "10 b");
        schemaBuilder.option(CoreOptions.TARGET_FILE_ROW_NUM.key(), "1000");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.VIDEO_FRAME_FIELD.key(), "video");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        byte[] firstBytes = "first-video".getBytes();
        byte[] secondBytes = "second-video".getBytes();
        java.nio.file.Path firstSource = tempPath.resolve("size-first-source.mp4");
        java.nio.file.Path secondSource = tempPath.resolve("size-second-source.mp4");
        java.nio.file.Files.write(firstSource, firstBytes);
        java.nio.file.Files.write(secondSource, secondBytes);
        UriReader sourceReader = UriReader.fromFile(LocalFileIO.create());
        String firstUri = new Path(firstSource.toUri()).toString();
        String secondUri = new Path(secondSource.toUri()).toString();

        List<InternalRow> rows = new ArrayList<>();
        for (int frame = 0; frame < 3; frame++) {
            rows.add(
                    GenericRow.of(
                            frame,
                            Blob.fromDescriptor(
                                    sourceReader,
                                    new VideoFrameDescriptor(
                                            firstUri, 0, firstBytes.length, frame))));
        }
        for (int frame = 0; frame < 2; frame++) {
            rows.add(
                    GenericRow.of(
                            frame + 3,
                            Blob.fromDescriptor(
                                    sourceReader,
                                    new VideoFrameDescriptor(
                                            secondUri, 0, secondBytes.length, frame))));
        }
        writeRows(getTableDefault(), rows);

        List<DataFileMeta> videoFiles = liveVideoFiles(getTableDefault());
        assertThat(videoFiles.size()).isEqualTo(2);
        assertThat(
                        videoFiles.stream()
                                .map(DataFileMeta::rowCount)
                                .sorted()
                                .collect(Collectors.toList()))
                .isEqualTo(Arrays.asList(2L, 3L));
    }

    @Test
    public void testMultipleVideoFieldsRollAtAlignedEpisodeBoundaries() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("camera_a", DataTypes.BLOB());
        schemaBuilder.column("camera_b", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.TARGET_FILE_ROW_NUM.key(), "2");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.VIDEO_FRAME_FIELD.key(), "camera_a,camera_b");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        byte[][] payloads = {
            "episode-0-camera-a".getBytes(),
            "episode-0-camera-b".getBytes(),
            "episode-1-camera-a".getBytes(),
            "episode-1-camera-b".getBytes()
        };
        String[] uris = new String[payloads.length];
        for (int i = 0; i < payloads.length; i++) {
            java.nio.file.Path source = tempPath.resolve("episode-source-" + i + ".mp4");
            java.nio.file.Files.write(source, payloads[i]);
            uris[i] = new Path(source.toUri()).toString();
        }

        UriReader sourceReader = UriReader.fromFile(LocalFileIO.create());
        List<InternalRow> input = new ArrayList<>();
        for (int row = 0; row < 5; row++) {
            int episode = row < 3 ? 0 : 1;
            int frame = row < 3 ? row : row - 3;
            int cameraA = episode * 2;
            int cameraB = cameraA + 1;
            input.add(
                    GenericRow.of(
                            row,
                            Blob.fromDescriptor(
                                    sourceReader,
                                    new VideoFrameDescriptor(
                                            uris[cameraA], 0, payloads[cameraA].length, frame)),
                            Blob.fromDescriptor(
                                    sourceReader,
                                    new VideoFrameDescriptor(
                                            uris[cameraB], 0, payloads[cameraB].length, frame))));
        }
        writeRows(getTableDefault(), input);

        List<DataFileMeta> files =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        List<DataFileMeta> normalFiles =
                files.stream()
                        .filter(file -> !file.fileName().endsWith(".video"))
                        .collect(Collectors.toList());
        assertThat(
                        normalFiles.stream()
                                .map(DataFileMeta::rowCount)
                                .sorted()
                                .collect(Collectors.toList()))
                .isEqualTo(Arrays.asList(2L, 3L));
        for (DataFileMeta normal : normalFiles) {
            assertThat(
                            files.stream()
                                    .filter(file -> file.fileName().endsWith(".video"))
                                    .filter(
                                            file ->
                                                    file.firstRowId().equals(normal.firstRowId())
                                                            && file.rowCount() == normal.rowCount())
                                    .map(file -> file.writeCols().get(0))
                                    .sorted()
                                    .collect(Collectors.toList()))
                    .isEqualTo(Arrays.asList("camera_a", "camera_b"));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    public void testMultipleVideoFieldsAllowNestedEpisodeBoundaries(int rowTarget)
            throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("camera_a", DataTypes.BLOB());
        schemaBuilder.column("camera_b", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 GB");
        schemaBuilder.option(CoreOptions.TARGET_FILE_ROW_NUM.key(), String.valueOf(rowTarget));
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.VIDEO_FRAME_FIELD.key(), "camera_a,camera_b");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        byte[] payload = "episode-video".getBytes();
        String[] uris = new String[3];
        for (int i = 0; i < uris.length; i++) {
            java.nio.file.Path source = tempPath.resolve("unaligned-source-" + i + ".mp4");
            java.nio.file.Files.write(source, payload);
            uris[i] = new Path(source.toUri()).toString();
        }
        UriReader sourceReader = UriReader.fromFile(LocalFileIO.create());

        List<InternalRow> rows = new ArrayList<>();
        for (int row = 0; row < 4; row++) {
            int cameraB = row < 2 ? 1 : 2;
            rows.add(
                    GenericRow.of(
                            row,
                            Blob.fromDescriptor(
                                    sourceReader,
                                    new VideoFrameDescriptor(uris[0], 0, payload.length, row)),
                            Blob.fromDescriptor(
                                    sourceReader,
                                    new VideoFrameDescriptor(
                                            uris[cameraB], 0, payload.length, row % 2))));
        }
        writeRows(getTableDefault(), rows);

        List<DataFileMeta> files =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        assertThat(
                        files.stream()
                                .filter(file -> !file.fileName().endsWith(".video"))
                                .map(DataFileMeta::rowCount)
                                .collect(Collectors.toList()))
                .isEqualTo(Collections.singletonList(4L));
        assertThat(
                        files.stream()
                                .filter(file -> file.fileName().endsWith(".video"))
                                .map(DataFileMeta::rowCount)
                                .sorted()
                                .collect(Collectors.toList()))
                .isEqualTo(Arrays.asList(4L, 4L));
    }

    private List<DataFileMeta> liveVideoFiles(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(ManifestEntry::file)
                .filter(file -> file.fileName().endsWith(".video"))
                .collect(Collectors.toList());
    }

    private void assertVideoRows(FileStoreTable table, byte[] firstBytes, byte[] secondBytes)
            throws Exception {
        Map<String, String> readOptions = new HashMap<>();
        readOptions.put(CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true");
        Table descriptorTable = table.copy(readOptions);
        ReadBuilder readBuilder = descriptorTable.newReadBuilder();
        List<InternalRow> rows = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(descriptorTable.rowType());
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        }
        rows.sort((left, right) -> Integer.compare(left.getInt(0), right.getInt(0)));
        assertThat(rows.size()).isEqualTo(5);
        assertThat(rows.get(0).getBlob(1).toData()).isEqualTo(firstBytes);
        VideoFrameDescriptor frame0 = (VideoFrameDescriptor) rows.get(0).getBlob(1).toDescriptor();
        VideoFrameDescriptor frame1 = (VideoFrameDescriptor) rows.get(1).getBlob(1).toDescriptor();
        VideoFrameDescriptor frame2 = (VideoFrameDescriptor) rows.get(2).getBlob(1).toDescriptor();
        assertThat(frame0.frameIndex()).isZero();
        assertThat(frame1.frameIndex()).isOne();
        assertThat(frame2.frameIndex()).isEqualTo(2);
        assertThat(frame1.payloadDescriptor()).isEqualTo(frame0.payloadDescriptor());
        assertThat(frame2.payloadDescriptor()).isEqualTo(frame0.payloadDescriptor());
        assertThat(rows.get(3).getBlob(1).toData()).isEqualTo(secondBytes);
        VideoFrameDescriptor frame3 = (VideoFrameDescriptor) rows.get(3).getBlob(1).toDescriptor();
        VideoFrameDescriptor frame4 = (VideoFrameDescriptor) rows.get(4).getBlob(1).toDescriptor();
        assertThat(frame3.frameIndex()).isZero();
        assertThat(frame4.frameIndex()).isOne();
        assertThat(frame4.payloadDescriptor()).isEqualTo(frame3.payloadDescriptor());
    }

    @Test
    public void testPartitionedTableWithBlob() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("pt", DataTypes.STRING());
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.BLOB());
        schemaBuilder.partitionKeys("pt");
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        FileStoreTable table = getTableDefault();
        byte[] blobP1 = randomBytes();
        byte[] blobP2 = randomBytes();

        writeRows(
                table,
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("p1"), 1, new BlobData(blobP1)),
                        GenericRow.of(BinaryString.fromString("p1"), 2, new BlobData(blobP1))));
        writeRows(
                table,
                Collections.singletonList(
                        GenericRow.of(BinaryString.fromString("p2"), 3, new BlobData(blobP2))));

        // Read all partitions
        ReadBuilder readBuilder = table.newReadBuilder();
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(r -> rows.add(serializer.copy(r)));
        assertThat(rows.size()).isEqualTo(3);

        rows.sort((a, b) -> Integer.compare(a.getInt(1), b.getInt(1)));
        // p1 rows
        assertThat(rows.get(0).getString(0).toString()).isEqualTo("p1");
        assertThat(rows.get(0).getBlob(2).toData()).isEqualTo(blobP1);
        assertThat(rows.get(1).getString(0).toString()).isEqualTo("p1");
        assertThat(rows.get(1).getBlob(2).toData()).isEqualTo(blobP1);
        // p2 row
        assertThat(rows.get(2).getString(0).toString()).isEqualTo("p2");
        assertThat(rows.get(2).getBlob(2).toData()).isEqualTo(blobP2);
    }

    @Test
    public void testBlobWithRowRangeFilterMultipleFiles() throws Exception {
        createTableDefault();

        // Write enough rows to create multiple blob file rolls (100 rows per batch * 10 batches)
        commitDefault(writeDataDefault(100, 10));

        Table table = getTableDefault();
        // Read only rows in range [50, 60] — a narrow subset
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withRowRanges(Collections.singletonList(new Range(50L, 60L)));
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getBlob(2).toData()).isEqualTo(blobBytes);
                });
        assertThat(count.get()).isEqualTo(11);
    }

    @Test
    public void testBlobConsumerFlushBehavior() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        List<BlobDescriptor> descriptors = new ArrayList<>();
        AtomicInteger flushCount = new AtomicInteger(0);

        try (BatchTableWrite write = table.newBatchWriteBuilder().newWrite()) {
            write.withBlobConsumer(
                    (blobFieldName, blobDescriptor) -> {
                        descriptors.add(blobDescriptor);
                        // Return true (flush) for every other blob
                        boolean shouldFlush = descriptors.size() % 2 == 0;
                        if (shouldFlush) {
                            flushCount.incrementAndGet();
                        }
                        return shouldFlush;
                    });
            for (int i = 0; i < 5; i++) {
                write.write(
                        GenericRow.of(
                                i, BinaryString.fromString("row" + i), new BlobData(blobBytes)));
            }
            BatchTableCommit commit = table.newBatchWriteBuilder().newCommit();
            commit.commit(write.prepareCommit());
            commit.close();
        }

        // All 5 descriptors collected
        assertThat(descriptors.size()).isEqualTo(5);
        assertThat(flushCount.get()).isEqualTo(2);

        // All descriptors should be valid and point to blob data
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        for (BlobDescriptor desc : descriptors) {
            assertThat(desc).isNotNull();
            assertThat(Blob.fromDescriptor(uriReader, desc).toData()).isEqualTo(blobBytes);
        }
    }

    @Test
    public void testMultipleBlobFieldsProjection() throws Exception {
        createMixedModeTable();
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-proj-test.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("proj"),
                                new BlobData(blobBytes),
                                blobRef)));

        // Project f0 and f2 only (indices 0, 2), skipping f1 and f3
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0, 2});
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getInt(0)).isEqualTo(1);
                    assertThat(row.getBlob(1).toData()).isEqualTo(blobBytes);
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testMultipleBlobFieldsProjectOnlyDescriptorBlob() throws Exception {
        createMixedModeTable();
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-proj-desc.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("test"),
                                new BlobData(blobBytes),
                                blobRef)));

        // Project only f3 (index 3) — the descriptor blob, skipping raw blob f2
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {3});
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getBlob(0).toDescriptor()).isEqualTo(descriptor);
                    assertThat(row.getBlob(0).toData()).isEqualTo(descriptorBytes);
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testMultipleBlobFieldsProjectBothBlobs() throws Exception {
        createMixedModeTable();
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-proj-both.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("test"),
                                new BlobData(blobBytes),
                                blobRef)));

        // Project only f2 and f3 (indices 2, 3) — both blob columns, no non-blob columns
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {2, 3});
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getBlob(0).toData()).isEqualTo(blobBytes);
                    assertThat(row.getBlob(1).toDescriptor()).isEqualTo(descriptor);
                    assertThat(row.getBlob(1).toData()).isEqualTo(descriptorBytes);
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testMultipleBlobFieldsProjectStringAndDescriptorBlob() throws Exception {
        createMixedModeTable();
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-proj-str-desc.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("test"),
                                new BlobData(blobBytes),
                                blobRef)));

        // Project f1 and f3 (indices 1, 3) — string + descriptor blob, skip raw blob
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {1, 3});
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getString(0).toString()).isEqualTo("test");
                    assertThat(row.getBlob(1).toDescriptor()).isEqualTo(descriptor);
                    assertThat(row.getBlob(1).toData()).isEqualTo(descriptorBytes);
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testMultipleBlobFieldsPartialNull() throws Exception {
        createMixedModeTable();
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-partial-null.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Arrays.asList(
                        // f2=blob, f3=null
                        GenericRow.of(
                                1, BinaryString.fromString("a"), new BlobData(blobBytes), null),
                        // f2=null, f3=descriptor
                        GenericRow.of(2, BinaryString.fromString("b"), null, blobRef),
                        // both non-null
                        GenericRow.of(
                                3, BinaryString.fromString("c"), new BlobData(blobBytes), blobRef),
                        // both null
                        GenericRow.of(4, BinaryString.fromString("d"), null, null)));

        ReadBuilder readBuilder = table.newReadBuilder();
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(r -> rows.add(serializer.copy(r)));
        assertThat(rows.size()).isEqualTo(4);
        rows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));

        // Row 1: f2=blob, f3=null
        assertThat(rows.get(0).getBlob(2).toData()).isEqualTo(blobBytes);
        assertThat(rows.get(0).isNullAt(3)).isTrue();

        // Row 2: f2=null, f3=descriptor
        assertThat(rows.get(1).isNullAt(2)).isTrue();
        assertThat(rows.get(1).getBlob(3).toDescriptor()).isEqualTo(descriptor);

        // Row 3: both non-null
        assertThat(rows.get(2).getBlob(2).toData()).isEqualTo(blobBytes);
        assertThat(rows.get(2).getBlob(3).toDescriptor()).isEqualTo(descriptor);

        // Row 4: both null
        assertThat(rows.get(3).isNullAt(2)).isTrue();
        assertThat(rows.get(3).isNullAt(3)).isTrue();
    }

    @Test
    public void testMultipleBlobFieldsWithRowRangeFilter() throws Exception {
        createMixedModeTable();
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-range-multi.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        List<InternalRow> inputRows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            inputRows.add(
                    GenericRow.of(
                            i,
                            BinaryString.fromString("row" + i),
                            new BlobData(blobBytes),
                            blobRef));
        }
        writeDataDefault(inputRows);

        // Read only rows [3, 5]
        ReadBuilder readBuilder =
                table.newReadBuilder().withRowRanges(Collections.singletonList(new Range(3L, 5L)));
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(r -> rows.add(serializer.copy(r)));
        assertThat(rows.size()).isEqualTo(3);

        rows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        for (int i = 0; i < 3; i++) {
            assertThat(rows.get(i).getInt(0)).isEqualTo(i + 3);
            assertThat(rows.get(i).getBlob(2).toData()).isEqualTo(blobBytes);
            assertThat(rows.get(i).getBlob(3).toDescriptor()).isEqualTo(descriptor);
        }
    }

    @Test
    public void testMultipleRawBlobFieldsAllProjections() throws Exception {
        // Create a table with two raw blob fields (both written to separate .blob files)
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.BLOB());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        FileStoreTable table = getTableDefault();
        byte[] blob1 = randomBytes();
        byte[] blob2 = randomBytes();

        writeRows(
                table,
                Arrays.asList(
                        GenericRow.of(1, new BlobData(blob1), new BlobData(blob2)),
                        GenericRow.of(2, new BlobData(blob1), new BlobData(blob2)),
                        GenericRow.of(3, new BlobData(blob1), new BlobData(blob2))));

        // Projection: f0 only
        ReadBuilder rb = table.newReadBuilder().withProjection(new int[] {0});
        RecordReader<InternalRow> reader = rb.newRead().createReader(rb.newScan().plan());
        InternalRowSerializer ser0 =
                new InternalRowSerializer(table.rowType().project(new int[] {0}));
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(r -> rows.add(ser0.copy(r)));
        assertThat(rows.size()).isEqualTo(3);
        rows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        for (int i = 0; i < 3; i++) {
            assertThat(rows.get(i).getInt(0)).isEqualTo(i + 1);
        }

        // Projection: f1 only (first blob)
        rb = table.newReadBuilder().withProjection(new int[] {1});
        reader = rb.newRead().createReader(rb.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getBlob(0).toData()).isEqualTo(blob1);
                });
        assertThat(count.get()).isEqualTo(3);

        // Projection: f2 only (second blob)
        rb = table.newReadBuilder().withProjection(new int[] {2});
        reader = rb.newRead().createReader(rb.newScan().plan());
        count.set(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    assertThat(row.getBlob(0).toData()).isEqualTo(blob2);
                });
        assertThat(count.get()).isEqualTo(3);

        // Projection: f0 + f2 (skip f1 blob)
        rb = table.newReadBuilder().withProjection(new int[] {0, 2});
        reader = rb.newRead().createReader(rb.newScan().plan());
        InternalRowSerializer ser02 =
                new InternalRowSerializer(table.rowType().project(new int[] {0, 2}));
        List<InternalRow> rows2 = new ArrayList<>();
        reader.forEachRemaining(r -> rows2.add(ser02.copy(r)));
        assertThat(rows2.size()).isEqualTo(3);
        rows2.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
        for (int i = 0; i < 3; i++) {
            assertThat(rows2.get(i).getInt(0)).isEqualTo(i + 1);
            assertThat(rows2.get(i).getBlob(1).toData()).isEqualTo(blob2);
        }
    }

    @Test
    public void testMultipleBlobFieldsAsDescriptorReadMode() throws Exception {
        createMixedModeTable();
        FileStoreTable table = getTableDefault();

        byte[] descriptorBytes = randomBytes();
        Path external = new Path(tempPath.resolve("upstream-as-desc-multi.bin").toString());
        writeFile(table.fileIO(), external, descriptorBytes);

        BlobDescriptor descriptor =
                new BlobDescriptor(external.toString(), 0, descriptorBytes.length);
        UriReader uriReader = UriReader.fromFile(table.fileIO());
        Blob blobRef = Blob.fromDescriptor(uriReader, descriptor);

        writeDataDefault(
                Collections.singletonList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("desc-mode"),
                                new BlobData(blobBytes),
                                blobRef)));

        // Read with BLOB_AS_DESCRIPTOR=true
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true");
        Table tableDescMode = table.copy(options);
        ReadBuilder readBuilder = tableDescMode.newReadBuilder();
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        AtomicInteger count = new AtomicInteger(0);
        reader.forEachRemaining(
                row -> {
                    count.incrementAndGet();
                    // f2 (raw blob) — should now return a descriptor (lazy reference)
                    Blob blob2 = row.getBlob(2);
                    BlobDescriptor desc2 = blob2.toDescriptor();
                    assertThat(desc2).isNotNull();
                    assertThat(desc2.uri()).contains(".blob");
                    assertThat(blob2.toData()).isEqualTo(blobBytes);

                    // f3 (descriptor blob) — already stored as descriptor, should work
                    Blob blob3 = row.getBlob(3);
                    assertThat(blob3.toDescriptor()).isEqualTo(descriptor);
                    assertThat(blob3.toData()).isEqualTo(descriptorBytes);
                });
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testBlobViewResolutionFailsOnMissingUpstream() throws Exception {
        // Create a downstream table with blob-view-field
        String downstreamName = "DownstreamViewFail";
        Schema.Builder downstreamSchema = Schema.newBuilder();
        downstreamSchema.column("id", DataTypes.INT());
        downstreamSchema.column("image", DataTypes.BLOB());
        downstreamSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        downstreamSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        downstreamSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        downstreamSchema.option(CoreOptions.BLOB_FIELD.key(), "image");
        downstreamSchema.option(CoreOptions.BLOB_VIEW_FIELD.key(), "image");
        catalog.createTable(identifier(downstreamName), downstreamSchema.build(), true);

        FileStoreTable downstreamTable = getTable(identifier(downstreamName));

        // Write a BlobView reference pointing to a non-existent upstream table
        BlobViewStruct viewStruct =
                new BlobViewStruct(Identifier.fromString("default.NonExistent"), 2, 0L);
        writeRows(
                downstreamTable,
                Collections.singletonList(GenericRow.of(1, Blob.fromView(viewStruct))));

        // Reading should fail because the upstream table doesn't exist
        ReadBuilder readBuilder = downstreamTable.newReadBuilder();
        assertThatThrownBy(() -> readBuilder.newRead().createReader(readBuilder.newScan().plan()))
                .isInstanceOf(RuntimeException.class);
    }

    private void writeRows(Table table, Iterable<InternalRow> rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        BatchTableWrite write = builder.newWrite();
        BatchTableCommit commit = builder.newCommit();
        for (InternalRow row : rows) {
            write.write(row);
        }
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();
    }

    private static void assignFirstRowId(List<CommitMessage> commitMessages, long firstRowId) {
        commitMessages.forEach(
                commitMessage -> {
                    CommitMessageImpl impl = (CommitMessageImpl) commitMessage;
                    List<DataFileMeta> newFiles =
                            new ArrayList<>(impl.newFilesIncrement().newFiles());
                    impl.newFilesIncrement().newFiles().clear();
                    impl.newFilesIncrement()
                            .newFiles()
                            .addAll(
                                    newFiles.stream()
                                            .map(file -> file.assignFirstRowId(firstRowId))
                                            .collect(Collectors.toList()));
                });
    }

    private void createRawAndDescriptorBlobTable() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB()); // raw-data blob
        schemaBuilder.column("f3", DataTypes.BLOB()); // descriptor blob
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_FIELD.key(), "f2,f3");
        schemaBuilder.option(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "f3");
        catalog.createTable(identifier(), schemaBuilder.build(), true);
    }

    private void createDescriptorTable() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_FIELD.key(), "f2");
        schemaBuilder.option(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "f2");
        catalog.createTable(identifier(), schemaBuilder.build(), true);
    }

    private void createMixedModeTable() throws Exception {
        createMixedModeTable(FILE_FORMAT_PARQUET);
    }

    private void createMixedModeTable(String format) throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.column("f3", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_FIELD.key(), "f2,f3");
        schemaBuilder.option(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "f3");
        schemaBuilder.option(CoreOptions.FILE_FORMAT.key(), format);
        catalog.createTable(identifier(), schemaBuilder.build(), true);
    }

    private static void writeFile(FileIO fileIO, Path path, byte[] bytes) throws IOException {
        try (org.apache.paimon.fs.PositionOutputStream out = fileIO.newOutputStream(path, true)) {
            out.write(bytes);
        }
    }

    private static byte[] concat(byte[] first, byte[] second) {
        byte[] result = Arrays.copyOf(first, first.length + second.length);
        System.arraycopy(second, 0, result, first.length, second.length);
        return result;
    }

    private static byte[] fromHex(String hex) {
        byte[] bytes = new byte[hex.length() / 2];
        for (int i = 0; i < bytes.length; i++) {
            int offset = i * 2;
            bytes[i] =
                    (byte)
                            ((Character.digit(hex.charAt(offset), 16) << 4)
                                    + Character.digit(hex.charAt(offset + 1), 16));
        }
        return bytes;
    }

    private static long countFilesWithSuffix(FileIO fileIO, Path root, String suffix)
            throws IOException {
        long count = 0;
        org.apache.paimon.fs.RemoteIterator<org.apache.paimon.fs.FileStatus> it =
                fileIO.listFilesIterative(root, true);
        while (it.hasNext()) {
            org.apache.paimon.fs.FileStatus status = it.next();
            if (status.getPath().getName().endsWith(suffix)) {
                count++;
            }
        }
        return count;
    }

    protected Schema schemaDefault() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "25 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        return schemaBuilder.build();
    }

    protected InternalRow dataDefault(int time, int size) {
        return GenericRow.of(
                RANDOM.nextInt(), BinaryString.fromBytes(randomBytes()), new BlobData(blobBytes));
    }

    private static RowType makeBlobRowType(
            List<String> fieldNames, Function<String, Integer> fieldIdFunc) {
        List<DataField> fields = new ArrayList<>();
        if (fieldNames == null) {
            fieldNames = Collections.emptyList();
        }
        for (String fieldName : fieldNames) {
            int fieldId = fieldIdFunc.apply(fieldName);
            DataField blobField = new DataField(fieldId, fieldName, DataTypes.BLOB());
            fields.add(blobField);
        }
        return new RowType(fields);
    }

    @Override
    protected byte[] randomBytes() {
        byte[] binary = new byte[2 * 1024 * 124];
        RANDOM.nextBytes(binary);
        return binary;
    }
}
