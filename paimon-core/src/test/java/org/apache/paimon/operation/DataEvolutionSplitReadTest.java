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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fileindex.FileIndexFormat;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.FileIndexWriter;
import org.apache.paimon.fileindex.bitmap.BitmapFileIndex;
import org.apache.paimon.fileindex.bitmap.BitmapFileIndexFactory;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringBitmap32;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataEvolutionSplitReadTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testDifferentRowIdRange() {
        DataFileMeta file1 = createFile("file1.parquet", 1L, 100, 10);
        DataFileMeta file2 = createFile("file2.parquet", 1L, 50, 20);

        List<DataFileMeta> files = Arrays.asList(file1, file2);
        assertThatThrownBy(() -> DataEvolutionSplitRead.mergeRangesAndSort(files))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testSplitWithSameFirstRowId() {
        DataFileMeta file1 = createFile("file1.parquet", 1L, 1, 10);
        DataFileMeta file2 = createFile("file2.parquet", 1L, 1, 20);
        DataFileMeta file3 = createFile("file3.parquet", 1L, 1, 30);

        List<DataFileMeta> files = Arrays.asList(file1, file2, file3);
        List<List<DataFileMeta>> result = DataEvolutionSplitRead.mergeRangesAndSort(files);

        assertEquals(1, result.size());
        assertEquals(Arrays.asList(file3, file2, file1), result.get(0));
    }

    @Test
    public void testSplitWithMixedFirstRowId() {
        DataFileMeta file1 = createFile("file1.parquet", 1L, 1, 1);
        DataFileMeta file2 = createFile("file2.parquet", 2L, 1, 2);
        DataFileMeta file3 = createFile("file3.parquet", 1L, 1, 3);
        DataFileMeta file4 = createFile("file4.parquet", 2L, 1, 4);
        DataFileMeta file5 = createFile("file5.parquet", 3L, 1, 5);

        List<DataFileMeta> files = Arrays.asList(file1, file2, file3, file4, file5);
        List<List<DataFileMeta>> result = DataEvolutionSplitRead.mergeRangesAndSort(files);

        assertEquals(3, result.size());
        assertEquals(Arrays.asList(file3, file1), result.get(0));
        assertEquals(Arrays.asList(file4, file2), result.get(1));
        assertEquals(Collections.singletonList(file5), result.get(2));
    }

    @Test
    public void testSplitWithComplexScenario() {
        DataFileMeta file1 = createFile("file1.parquet", 1L, 1, 1);
        DataFileMeta file2 = createFile("file2.parquet", 2L, 1, 3);
        DataFileMeta file3 = createFile("file3.parquet", 3L, 1, 5);
        DataFileMeta file4 = createFile("file4.parquet", 1L, 1, 2);
        DataFileMeta file5 = createFile("file5.parquet", 4L, 1, 8);
        DataFileMeta file6 = createFile("file6.parquet", 2L, 1, 4);
        DataFileMeta file7 = createFile("file7.parquet", 3L, 1, 6);
        DataFileMeta file8 = createFile("file8.parquet", 3L, 1, 7);
        DataFileMeta file9 = createFile("file9.parquet", 5L, 1, 9);

        List<DataFileMeta> files =
                Arrays.asList(file1, file2, file3, file4, file5, file6, file7, file8, file9);
        List<List<DataFileMeta>> result = DataEvolutionSplitRead.mergeRangesAndSort(files);

        assertEquals(5, result.size());
        assertEquals(Arrays.asList(file4, file1), result.get(0));
        assertEquals(Arrays.asList(file6, file2), result.get(1));
        assertEquals(Arrays.asList(file8, file7, file3), result.get(2));
        assertEquals(Collections.singletonList(file5), result.get(3));
        assertEquals(Collections.singletonList(file9), result.get(4));
    }

    @Test
    public void testSplitWithMultipleBlobFilesPerGroup() {
        DataFileMeta file1 = createFile("file1.parquet", 1L, 10, 1);
        DataFileMeta file2 = createFile("file2.blob", 1L, 1, 1);
        DataFileMeta file3 = createFile("file3.blob", 2L, 9, 1);
        DataFileMeta file4 = createFile("file4.parquet", 20L, 10, 2);
        DataFileMeta file5 = createFile("file5.blob", 20L, 5, 2);
        DataFileMeta file6 = createFile("file6.blob", 25L, 5, 2);
        DataFileMeta file7 = createFile("file7.parquet", 1L, 10, 3);

        List<DataFileMeta> files = Arrays.asList(file1, file2, file3, file4, file5, file6, file7);
        List<List<DataFileMeta>> result = DataEvolutionSplitRead.mergeRangesAndSort(files);

        assertEquals(2, result.size());
        assertEquals(Arrays.asList(file7, file1, file2, file3), result.get(0));
        assertEquals(Arrays.asList(file4, file5, file6), result.get(1));
    }

    @Test
    public void testSplitWithMultipleVectorStoreFilesPerGroup() {
        DataFileMeta file1 = createFile("file1.parquet", 1L, 10, 1);
        DataFileMeta file2 = createFile("file2.vector.json", 1L, 1, 1);
        DataFileMeta file3 = createFile("file3.vector.json", 2L, 9, 1);
        DataFileMeta file4 = createFile("file4.parquet", 20L, 10, 2);
        DataFileMeta file5 = createFile("file5.vector.json", 20L, 5, 2);
        DataFileMeta file6 = createFile("file6.vector.json", 25L, 5, 2);
        DataFileMeta file7 = createFile("file7.parquet", 1L, 10, 3);

        List<DataFileMeta> files = Arrays.asList(file1, file2, file3, file4, file5, file6, file7);
        List<List<DataFileMeta>> result = DataEvolutionSplitRead.mergeRangesAndSort(files);

        assertEquals(2, result.size());
        assertEquals(Arrays.asList(file7, file1, file2, file3), result.get(0));
        assertEquals(Arrays.asList(file4, file5, file6), result.get(1));
    }

    @Test
    public void testRowSidecarFileName() {
        DataFileMeta file =
                createFile(
                        "file1.parquet",
                        1L,
                        100,
                        1,
                        Arrays.asList("file1.parquet.index", "file1.row"));

        assertEquals("file1.row", DataEvolutionSplitRead.rowSidecarFileName(file));
    }

    @Test
    public void testRowSidecarFileNameWithNoOrAmbiguousSidecar() {
        DataFileMeta noSidecar =
                createFile(
                        "file1.parquet",
                        1L,
                        100,
                        1,
                        Arrays.asList("file1.parquet.index", "lookup.sst"));
        DataFileMeta ambiguousSidecar =
                createFile(
                        "file1.parquet", 1L, 100, 1, Arrays.asList("file1.row", "file1-copy.row"));

        assertNull(DataEvolutionSplitRead.rowSidecarFileName(noSidecar));
        assertNull(DataEvolutionSplitRead.rowSidecarFileName(ambiguousSidecar));
    }

    @Test
    public void testShouldReadRowSidecarRequiresSmallCountAndLowRatio() {
        DataFileMeta smallFile =
                createFile("file1.parquet", 10L, 100, 1, Collections.singletonList("file1.row"));
        DataFileMeta largeFile =
                createFile(
                        "file2.parquet", 10L, 1_000_000, 1, Collections.singletonList("file2.row"));

        assertTrue(
                DataEvolutionSplitRead.shouldReadRowSidecar(
                        largeFile, RoaringBitmap32.bitmapOfRange(0L, 4096L), 4096L, 0.05d));
        assertFalse(
                DataEvolutionSplitRead.shouldReadRowSidecar(
                        smallFile, RoaringBitmap32.bitmapOfRange(0L, 6L), 4096L, 0.05d));
        assertFalse(
                DataEvolutionSplitRead.shouldReadRowSidecar(
                        largeFile, RoaringBitmap32.bitmapOfRange(0L, 4097L), 4096L, 0.05d));
        assertTrue(
                DataEvolutionSplitRead.shouldReadRowSidecar(
                        smallFile, RoaringBitmap32.bitmapOfRange(0L, 6L), 64L, 0.25d));
    }

    @Test
    public void testDeletionVectorOnlyAffectsSidecarSelection() {
        DataFileMeta file =
                createFile("file1.parquet", 10L, 100, 1, Collections.singletonList("file1.row"));
        BitmapIndexResult bitmap =
                new BitmapIndexResult(() -> RoaringBitmap32.bitmapOf(1, 2, 4, 6, 8, 9));
        BitmapDeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.delete(14L); // file-local position 4 for anchor range starting at 0
        deletionVector.delete(18L); // file-local position 8
        deletionVector.delete(150L); // outside this file

        RoaringBitmap32 fileSelection =
                DataEvolutionSplitRead.fileSelection(
                        file, Collections.singletonList(new Range(12L, 18L)), bitmap);
        assertEquals(RoaringBitmap32.bitmapOf(2, 4, 6, 8), fileSelection);
        assertEquals(
                RoaringBitmap32.bitmapOf(2, 6),
                DataEvolutionSplitRead.sidecarSelection(
                        file, fileSelection, deletionVector, new Range(0L, 199L)));
    }

    @Test
    public void testShouldNotReadRowSidecarWithoutSparseSelection() {
        DataFileMeta file =
                createFile("file1.parquet", 10L, 100, 1, Collections.singletonList("file1.row"));

        assertFalse(DataEvolutionSplitRead.shouldReadRowSidecar(file, null, 4096L, 0.05d));
        assertFalse(
                DataEvolutionSplitRead.shouldReadRowSidecar(
                        file, new RoaringBitmap32(), 4096L, 0.05d));
        assertFalse(
                DataEvolutionSplitRead.shouldReadRowSidecar(
                        createFile("file2.parquet", 10L, 100, 1),
                        RoaringBitmap32.bitmapOf(0),
                        4096L,
                        0.05d));
        assertFalse(
                DataEvolutionSplitRead.shouldReadRowSidecar(
                        createFile(
                                "file3.blob", 10L, 100, 1, Collections.singletonList("file3.row")),
                        RoaringBitmap32.bitmapOf(0),
                        4096L,
                        0.05d));
    }

    @Test
    public void testSparseRowIdReadUsesRowSidecar() throws Exception {
        LocalFileIO fileIO = new LocalFileIO();
        Path tableRoot = new Path(tempDir.toUri().toString());
        CoreOptions coreOptions = new CoreOptions(new Options());
        FileStorePathFactory pathFactory =
                new FileStorePathFactory(
                        tableRoot,
                        RowType.of(),
                        coreOptions.partitionDefaultName(),
                        CoreOptions.FILE_FORMAT.defaultValue(),
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null,
                        null,
                        CoreOptions.ExternalPathStrategy.NONE,
                        null,
                        false,
                        null);

        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .build();
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tableRoot);
        TableSchema tableSchema = schemaManager.createTable(schema);
        RowType rowType = tableSchema.logicalRowType();

        Path bucketPath = pathFactory.bucketPath(EMPTY_ROW, 0);
        fileIO.mkdirs(bucketPath);
        String rowSidecarName = "data-0.row";
        writeRowFile(fileIO, new Path(bucketPath, rowSidecarName), rowType, 100);

        DataFileMeta dataFile =
                createFile(
                        "data-0.parquet", 10L, 100, 1, Collections.singletonList(rowSidecarName));
        DataSplit dataSplit =
                DataSplit.builder()
                        .withPartition(EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath(bucketPath.toString())
                        .withDataFiles(Collections.singletonList(dataFile))
                        .rawConvertible(false)
                        .build();

        DataEvolutionSplitRead splitRead =
                new DataEvolutionSplitRead(
                        fileIO, schemaManager, tableSchema, rowType, coreOptions, pathFactory);
        IndexedSplit indexedSplit =
                new IndexedSplit(
                        dataSplit, Arrays.asList(new Range(10L, 10L), new Range(42L, 42L)), null);

        List<Integer> actual = new ArrayList<>();
        try (RecordReader<InternalRow> reader = splitRead.createReader(indexedSplit)) {
            reader.forEachRemaining(row -> actual.add(row.getInt(0)));
        }

        assertEquals(Arrays.asList(1000, 1032), actual);
    }

    @Test
    public void testSparseRowIdReadUsesParquetRowsAtSelectedPositions() throws Exception {
        LocalFileIO fileIO = new LocalFileIO();
        Path tableRoot = new Path(tempDir.toUri().toString(), "sparse-parquet");
        Options options = new Options();
        options.set(CoreOptions.FILE_FORMAT, "parquet");
        CoreOptions coreOptions = new CoreOptions(options);
        FileStorePathFactory pathFactory =
                new FileStorePathFactory(
                        tableRoot,
                        RowType.of(),
                        coreOptions.partitionDefaultName(),
                        CoreOptions.FILE_FORMAT.defaultValue(),
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null,
                        null,
                        CoreOptions.ExternalPathStrategy.NONE,
                        null,
                        false,
                        null);

        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.ARRAY(DataTypes.INT()))
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build();
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tableRoot);
        TableSchema tableSchema = schemaManager.createTable(schema);
        RowType rowType = tableSchema.logicalRowType();

        Path bucketPath = pathFactory.bucketPath(EMPTY_ROW, 0);
        fileIO.mkdirs(bucketPath);
        String fileName = "data-0.parquet";
        Path filePath = new Path(bucketPath, fileName);
        Options parquetOptions = new Options();
        parquetOptions.set("parquet.block.size", "65536");
        parquetOptions.set("parquet.page.size", "4096");
        parquetOptions.set("parquet.writer.version", "v2");
        parquetOptions.set("parquet.page.size.row.check.min", "100");
        writeNestedParquetFile(fileIO, filePath, rowType, 10_000, parquetOptions);

        DataFileMeta dataFile =
                createFile(fileName, fileIO.getFileStatus(filePath).getLen(), 10L, 10_000, 1);
        DataSplit dataSplit =
                DataSplit.builder()
                        .withPartition(EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath(bucketPath.toString())
                        .withDataFiles(Collections.singletonList(dataFile))
                        .rawConvertible(false)
                        .build();

        DataEvolutionSplitRead splitRead =
                new DataEvolutionSplitRead(
                        fileIO, schemaManager, tableSchema, rowType, coreOptions, pathFactory);
        IndexedSplit indexedSplit =
                new IndexedSplit(
                        dataSplit,
                        Arrays.asList(new Range(10L, 10L), new Range(4210L, 4210L)),
                        new float[] {1.0F, 0.5F});

        List<String> actual = new ArrayList<>();
        try (RecordReader<InternalRow> reader = splitRead.createReader(indexedSplit)) {
            reader.forEachRemaining(
                    row ->
                            actual.add(
                                    String.format(
                                            "%d:[%d,%d]",
                                            row.getInt(0),
                                            row.getArray(1).getInt(0),
                                            row.getArray(1).getInt(1))));
        }

        assertEquals(Arrays.asList("1000:[0,1]", "5200:[4200,4201]"), actual);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDvSelectionNarrowsRowSidecarRead(boolean bitmap64) throws Exception {
        LocalFileIO fileIO = new LocalFileIO();
        Path tableRoot = new Path(tempDir.toUri().toString(), "dv-sidecar-" + bitmap64);
        CoreOptions coreOptions = new CoreOptions(new Options());
        FileStorePathFactory pathFactory =
                new FileStorePathFactory(
                        tableRoot,
                        RowType.of(),
                        coreOptions.partitionDefaultName(),
                        CoreOptions.FILE_FORMAT.defaultValue(),
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null,
                        null,
                        CoreOptions.ExternalPathStrategy.NONE,
                        null,
                        false,
                        null);

        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .build();
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tableRoot);
        TableSchema tableSchema = schemaManager.createTable(schema);
        RowType rowType = tableSchema.logicalRowType();

        Path bucketPath = pathFactory.bucketPath(EMPTY_ROW, 0);
        fileIO.mkdirs(bucketPath);
        int rowCount = 60_000;
        int liveRowCount = 500;
        String rowSidecarName = "data-0.row";
        Path rowSidecarPath = new Path(bucketPath, rowSidecarName);
        Options rowFormatOptions = new Options();
        rowFormatOptions.set(CoreOptions.FILE_BLOCK_SIZE, MemorySize.ofKibiBytes(4));
        writeFormatFile(fileIO, rowSidecarPath, rowType, rowCount, "row", rowFormatOptions);

        DeletionVector deletionVector =
                bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
        for (int i = 0; i < rowCount - liveRowCount; i++) {
            deletionVector.delete(i);
        }
        Path dvPath = new Path(bucketPath, "data-0.parquet.dv");
        long dvSize;
        try (PositionOutputStream out = fileIO.newOutputStream(dvPath, false);
                DataOutputStream dataOutput = new DataOutputStream(out)) {
            dvSize = deletionVector.serializeTo(dataOutput);
        }

        DataFileMeta dataFile =
                createFile(
                        "data-0.parquet",
                        0L,
                        rowCount,
                        1,
                        Collections.singletonList(rowSidecarName));
        DataSplit split =
                DataSplit.builder()
                        .withPartition(EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath(bucketPath.toString())
                        .withDataFiles(Collections.singletonList(dataFile))
                        .withDataDeletionFiles(
                                Collections.singletonList(
                                        new DeletionFile(
                                                dvPath.toString(),
                                                0,
                                                dvSize,
                                                (long) (rowCount - liveRowCount))))
                        .rawConvertible(false)
                        .build();

        CountingFileIO countingFileIO = new CountingFileIO(fileIO, rowSidecarPath);
        DataEvolutionSplitRead splitRead =
                new DataEvolutionSplitRead(
                        countingFileIO,
                        schemaManager,
                        tableSchema,
                        rowType,
                        coreOptions,
                        pathFactory);

        List<Integer> actual = new ArrayList<>();
        try (RecordReader<InternalRow> reader = splitRead.createReader(split)) {
            reader.forEachRemaining(row -> actual.add(row.getInt(0)));
        }

        assertEquals(liveRowCount, actual.size());
        assertEquals(1000 + rowCount - liveRowCount, (int) actual.get(0));
        assertEquals(1000 + rowCount - 1, (int) actual.get(actual.size() - 1));
        long sidecarSize = fileIO.getFileStatus(rowSidecarPath).getLen();

        CountingFileIO fullScanFileIO = new CountingFileIO(fileIO, rowSidecarPath);
        RecordReader<InternalRow> fullScanReader =
                FileFormat.fromIdentifier("row", rowFormatOptions)
                        .createReaderFactory(() -> rowType, rowType, null)
                        .createReader(
                                new FormatReaderContext(
                                        fullScanFileIO, rowSidecarPath, sidecarSize, null, null));
        fullScanReader.forEachRemaining(ignored -> {});

        assertTrue(
                countingFileIO.bytesRead() < fullScanFileIO.bytesRead(),
                "Selection read "
                        + countingFileIO.bytesRead()
                        + " sidecar bytes; full scan read "
                        + fullScanFileIO.bytesRead()
                        + ".");
    }

    @Test
    public void testContiguousDeletionLiveSelection() {
        DataFileMeta file = createFile("file1.parquet", 0L, 100, 1);
        Range range = new Range(0L, 99L);

        // prefix deletion [0, 50): live suffix
        assertEquals(
                RoaringBitmap32.bitmapOfRange(50L, 100L),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(0, 50), range, 0.25d));
        // in-file prefix plus positions outside the file: only in-file positions count
        BitmapDeletionVector mixed = deletionVector(0, 50);
        for (int position = 200; position < 250; position++) {
            mixed.delete(position);
        }
        assertEquals(
                RoaringBitmap32.bitmapOfRange(50L, 100L),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(file, mixed, range, 0.25d));
        // suffix deletion [70, 100): live prefix (30 deleted >= 25% ratio)
        assertEquals(
                RoaringBitmap32.bitmapOfRange(0L, 70L),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(70, 100), range, 0.25d));
        // middle deletion [20, 50): two live runs (30 deleted >= 25% ratio)
        assertEquals(
                RoaringBitmap32.or(
                        RoaringBitmap32.bitmapOfRange(0L, 20L),
                        RoaringBitmap32.bitmapOfRange(50L, 100L)),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(20, 50), range, 0.25d));
        // ratio boundary: exactly 25% deleted is accepted
        assertEquals(
                RoaringBitmap32.bitmapOfRange(25L, 100L),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(0, 25), range, 0.25d));
        // fully deleted file yields an empty selection
        assertEquals(
                new RoaringBitmap32(),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(0, 100), range, 0.25d));
        // Bitmap64 behaves identically
        assertEquals(
                RoaringBitmap32.bitmapOfRange(50L, 100L),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file,
                        Bitmap64DeletionVector.fromBitmapDeletionVector(deletionVector(0, 50)),
                        range,
                        0.25d));
        // null range means file-local positions
        assertEquals(
                RoaringBitmap32.bitmapOfRange(50L, 100L),
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(0, 50), null, 0.25d));
    }

    @Test
    public void testContiguousDeletionLiveSelectionRejections() {
        DataFileMeta file = createFile("file1.parquet", 0L, 100, 1);
        Range range = new Range(0L, 99L);

        // hole inside the span: positions [20, 80) except 50 (59 deleted, span is 60)
        BitmapDeletionVector withHole = deletionVector(20, 50);
        for (int position = 51; position < 80; position++) {
            withHole.delete(position);
        }
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, withHole, range, 0.25d));
        // scattered deletions: 50 even positions, span is 99
        BitmapDeletionVector scattered = new BitmapDeletionVector();
        for (int position = 0; position < 100; position += 2) {
            scattered.delete(position);
        }
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, scattered, range, 0.25d));
        // below the minimum deleted ratio
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(0, 10), range, 0.25d));
        // empty deletion vector
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, new BitmapDeletionVector(), range, 0.25d));
        // all positions outside the file
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(100, 150), range, 0.25d));
        // non-anchor file of a merged group: DV frame is not file-local
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        file, deletionVector(0, 50), new Range(5L, 104L), 0.25d));
        // null deletion vector
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(file, null, range, 0.25d));
        // small-file rounding: 1 of 3 rows deleted must not pass a 50% ratio
        DataFileMeta tinyFile = createFile("tiny.parquet", 0L, 3, 1);
        assertNull(
                DataEvolutionSplitRead.contiguousDeletionLiveSelection(
                        tinyFile, deletionVector(0, 1), new Range(0L, 2L), 0.5d));
    }

    @Test
    public void testDataFileDvPushdownPreservesResults() throws Exception {
        int rowCount = 10_000;

        // Contiguous deletion of the first 8_000 rows.
        BitmapDeletionVector contiguous = deletionVector(0, 8_000);
        List<Integer> expectedContiguous = new ArrayList<>();
        for (int i = 8_000; i < rowCount; i++) {
            expectedContiguous.add(1000 + i);
        }

        // Scattered deletion of 8_000 rows: every position not a multiple of 5.
        BitmapDeletionVector scattered = new BitmapDeletionVector();
        for (int position = 0; position < rowCount; position++) {
            if (position % 5 != 0) {
                scattered.delete(position);
            }
        }
        List<Integer> expectedScattered = new ArrayList<>();
        for (int position = 0; position < rowCount; position += 5) {
            expectedScattered.add(1000 + position);
        }

        // A fully deleted contiguous file.
        BitmapDeletionVector fullyDeleted = deletionVector(0, rowCount);

        // The pushdown must never change results: identical output enabled and disabled.
        long baselineContiguousBytes = 0L;
        long baselineScatteredBytes = 0L;
        for (boolean pushdownEnabled : new boolean[] {false, true}) {
            ScanOutcome contiguousOutcome =
                    scanWithDeletionVector(
                            rowCount, contiguous, pushdownEnabled, "contiguous", true);
            ScanOutcome scatteredOutcome =
                    scanWithDeletionVector(rowCount, scattered, pushdownEnabled, "scattered", true);
            ScanOutcome fullyDeletedOutcome =
                    scanWithDeletionVector(
                            rowCount, fullyDeleted, pushdownEnabled, "fully-deleted", true);

            assertEquals(expectedContiguous, contiguousOutcome.f0);
            assertEquals(expectedScattered, scatteredOutcome.f0);
            // Fully deleted: no rows either way, and zero bytes for BOTH settings — with the
            // default file-index read enabled, the pre-existing deletion-vector intersection
            // skips such files before the pushdown (FileIndexEvaluator.intersectDeletionVector).
            // The loop below disables file-index reading to pin the pushdown's own skip.
            assertEquals(Collections.emptyList(), fullyDeletedOutcome.f0);
            assertEquals(0L, fullyDeletedOutcome.bytesRead);

            if (pushdownEnabled) {
                // The contiguous span is pruned: strictly fewer bytes than the fallback read.
                // (The magnitude of the reduction is covered by the benchmark, not here.)
                assertTrue(
                        contiguousOutcome.bytesRead < baselineContiguousBytes,
                        "pushdown read "
                                + contiguousOutcome.bytesRead
                                + " bytes, baseline read "
                                + baselineContiguousBytes);
                // Scattered deletions keep the regular path: identical read volume.
                assertEquals(baselineScatteredBytes, scatteredOutcome.bytesRead);
            } else {
                baselineContiguousBytes = contiguousOutcome.bytesRead;
                baselineScatteredBytes = scatteredOutcome.bytesRead;
            }
        }

        // With file-index reading disabled, only the pushdown can skip a fully deleted
        // contiguous file: the pushdown-off run must actually read (and filter out) the data
        // file, while the pushdown-on run skips the data file read entirely.
        for (boolean pushdownEnabled : new boolean[] {false, true}) {
            ScanOutcome outcome =
                    scanWithDeletionVector(
                            rowCount,
                            fullyDeleted,
                            pushdownEnabled,
                            "fully-deleted-no-index",
                            false);
            assertEquals(Collections.emptyList(), outcome.f0);
            if (pushdownEnabled) {
                assertEquals(0L, outcome.bytesRead);
            } else {
                assertTrue(outcome.bytesRead > 0);
            }
        }
    }

    private ScanOutcome scanWithDeletionVector(
            int rowCount,
            BitmapDeletionVector deletionVector,
            boolean pushdownEnabled,
            String tag,
            boolean fileIndexReadEnabled)
            throws Exception {
        Path tableRoot =
                new Path(
                        tempDir.toUri().toString(),
                        "dv-pushdown-" + (pushdownEnabled ? "on" : "off") + "-" + tag);
        Options options = new Options();
        options.set(CoreOptions.FILE_FORMAT, "parquet");
        options.set(CoreOptions.ROW_TRACKING_ENABLED, true);
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        if (pushdownEnabled) {
            options.set(CoreOptions.DATA_EVOLUTION_DATA_FILE_DV_PUSHDOWN_ENABLED, true);
        }
        if (!fileIndexReadEnabled) {
            options.set(CoreOptions.FILE_INDEX_READ_ENABLED, false);
        }
        CoreOptions coreOptions = new CoreOptions(options);
        FileStorePathFactory pathFactory =
                new FileStorePathFactory(
                        tableRoot,
                        RowType.of(),
                        coreOptions.partitionDefaultName(),
                        CoreOptions.FILE_FORMAT.defaultValue(),
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null,
                        null,
                        CoreOptions.ExternalPathStrategy.NONE,
                        null,
                        false,
                        null);
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.ARRAY(DataTypes.INT()))
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build();
        Path bucketPath = pathFactory.bucketPath(EMPTY_ROW, 0);
        String fileName = "data-0.parquet";
        Path filePath = new Path(bucketPath, fileName);
        CountingFileIO fileIO = new CountingFileIO(new LocalFileIO(), filePath);
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tableRoot);
        TableSchema tableSchema = schemaManager.createTable(schema);
        RowType rowType = tableSchema.logicalRowType();

        fileIO.mkdirs(bucketPath);
        Options parquetOptions = new Options();
        parquetOptions.set("parquet.block.size", "65536");
        parquetOptions.set("parquet.page.size", "4096");
        parquetOptions.set("parquet.writer.version", "v2");
        writeNestedParquetFile(fileIO, filePath, rowType, rowCount, parquetOptions);

        DataFileMeta dataFile =
                createFile(fileName, fileIO.getFileStatus(filePath).getLen(), 0L, rowCount, 1);
        Path dvPath = new Path(bucketPath, fileName + ".dv");
        long dvSize;
        try (PositionOutputStream out = fileIO.newOutputStream(dvPath, false);
                DataOutputStream dataOutput = new DataOutputStream(out)) {
            dvSize = deletionVector.serializeTo(dataOutput);
        }
        DataSplit split =
                DataSplit.builder()
                        .withPartition(EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath(bucketPath.toString())
                        .withDataFiles(Collections.singletonList(dataFile))
                        .withDataDeletionFiles(
                                Collections.singletonList(
                                        new DeletionFile(
                                                dvPath.toString(),
                                                0,
                                                dvSize,
                                                deletionVector.getCardinality())))
                        .rawConvertible(false)
                        .build();

        DataEvolutionSplitRead splitRead =
                new DataEvolutionSplitRead(
                        fileIO, schemaManager, tableSchema, rowType, coreOptions, pathFactory);
        List<Integer> f0 = new ArrayList<>();
        try (RecordReader<InternalRow> reader = splitRead.createReader(split)) {
            reader.forEachRemaining(row -> f0.add(row.getInt(0)));
        }
        return new ScanOutcome(f0, fileIO.bytesRead());
    }

    private static final class ScanOutcome {

        private final List<Integer> f0;
        private final long bytesRead;

        private ScanOutcome(List<Integer> f0, long bytesRead) {
            this.f0 = f0;
            this.bytesRead = bytesRead;
        }
    }

    private static BitmapDeletionVector deletionVector(int fromInclusive, int toExclusive) {
        BitmapDeletionVector deletionVector = new BitmapDeletionVector();
        for (int position = fromInclusive; position < toExclusive; position++) {
            deletionVector.delete(position);
        }
        return deletionVector;
    }

    private static final class CountingFileIO extends LocalFileIO {

        private final LocalFileIO fileIO;
        private final Set<Path> countedPaths;
        private final AtomicLong bytesRead = new AtomicLong();

        private CountingFileIO(LocalFileIO fileIO, Path... countedPaths) {
            this.fileIO = fileIO;
            this.countedPaths = new HashSet<>(Arrays.asList(countedPaths));
        }

        private long bytesRead() {
            return bytesRead.get();
        }

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            SeekableInputStream input = fileIO.newInputStream(path);
            if (!countedPaths.contains(path)) {
                return input;
            }
            return new SeekableInputStream() {
                @Override
                public void seek(long desired) throws IOException {
                    input.seek(desired);
                }

                @Override
                public long getPos() throws IOException {
                    return input.getPos();
                }

                @Override
                public int read(byte[] buffer, int offset, int length) throws IOException {
                    int read = input.read(buffer, offset, length);
                    if (read > 0) {
                        bytesRead.addAndGet(read);
                    }
                    return read;
                }

                @Override
                public int read() throws IOException {
                    int read = input.read();
                    if (read >= 0) {
                        bytesRead.incrementAndGet();
                    }
                    return read;
                }

                @Override
                public void close() throws IOException {
                    input.close();
                }
            };
        }
    }

    private static void writeNestedParquetFile(
            LocalFileIO fileIO, Path path, RowType rowType, int rowCount, Options options)
            throws IOException {
        FileFormat format = FileFormat.fromIdentifier("parquet", options);
        try (PositionOutputStream out = fileIO.newOutputStream(path, false)) {
            FormatWriter writer = format.createWriterFactory(rowType).create(out, "zstd");
            for (int i = 0; i < rowCount; i++) {
                writer.addElement(GenericRow.of(1000 + i, new GenericArray(new int[] {i, i + 1})));
            }
            writer.close();
        }
    }

    private static void writeRowFile(LocalFileIO fileIO, Path path, RowType rowType, int rowCount)
            throws IOException {
        writeFormatFile(fileIO, path, rowType, rowCount, "row");
    }

    private static void writeFormatFile(
            LocalFileIO fileIO, Path path, RowType rowType, int rowCount, String formatIdentifier)
            throws IOException {
        writeFormatFile(fileIO, path, rowType, rowCount, formatIdentifier, new Options());
    }

    private static void writeFormatFile(
            LocalFileIO fileIO,
            Path path,
            RowType rowType,
            int rowCount,
            String formatIdentifier,
            Options options)
            throws IOException {
        FileFormat format = FileFormat.fromIdentifier(formatIdentifier, options);
        try (PositionOutputStream out = fileIO.newOutputStream(path, false)) {
            FormatWriter writer = format.createWriterFactory(rowType).create(out, "zstd");
            for (int i = 0; i < rowCount; i++) {
                writer.addElement(GenericRow.of(1000 + i, BinaryString.fromString("row-" + i)));
            }
            writer.close();
        }
    }

    @Test
    public void testEvaluateFileIndexFastPathSkipsFilesWithoutIndex() throws Exception {
        Path tableRoot = new Path(tempDir.toUri().toString(), "file-index-fast-path");
        Options options = new Options();
        options.set(CoreOptions.FILE_FORMAT, "parquet");
        options.set(CoreOptions.ROW_TRACKING_ENABLED, true);
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        CoreOptions coreOptions = new CoreOptions(options);

        LocalFileIO fileIO = LocalFileIO.create();
        SchemaManager realSchemaManager = new FileSystemSchemaManager(fileIO, tableRoot);
        TableSchema tableSchema =
                realSchemaManager.createTable(
                        Schema.newBuilder()
                                .column("f0", DataTypes.INT())
                                .column("f1", DataTypes.INT())
                                .options(options.toMap())
                                .build());

        AtomicInteger schemaLookups = new AtomicInteger();
        SchemaManager countingSchemaManager =
                new FileSystemSchemaManager(fileIO, tableRoot) {
                    @Override
                    public TableSchema schema(long id) {
                        schemaLookups.incrementAndGet();
                        return super.schema(id);
                    }
                };

        FileStorePathFactory pathFactory =
                new FileStorePathFactory(
                        tableRoot,
                        RowType.of(),
                        coreOptions.partitionDefaultName(),
                        CoreOptions.FILE_FORMAT.defaultValue(),
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null,
                        null,
                        CoreOptions.ExternalPathStrategy.NONE,
                        null,
                        false,
                        null);

        DataEvolutionSplitRead splitRead =
                new DataEvolutionSplitRead(
                        fileIO,
                        countingSchemaManager,
                        tableSchema,
                        tableSchema.logicalRowType(),
                        coreOptions,
                        pathFactory);

        Predicate filterF0 = new PredicateBuilder(tableSchema.logicalRowType()).equal(0, 10);
        Predicate filterF1 = new PredicateBuilder(tableSchema.logicalRowType()).equal(1, 200);
        List<Predicate> filters = Arrays.asList(filterF0, filterF1);
        DataFilePathFactory dataFilePathFactory =
                pathFactory.createDataFilePathFactory(EMPTY_ROW, 0);

        DataFileMeta noIndexFile1 =
                createFile("data-1.parquet", 0L, 2L, 1L, Collections.singletonList("data-1.row"));
        DataFileMeta noIndexFile2 =
                createFile("data-2.parquet", 0L, 2L, 2L, Collections.emptyList());

        Method evalSingle =
                DataEvolutionSplitRead.class.getDeclaredMethod(
                        "evaluateFileIndex",
                        List.class,
                        DataFileMeta.class,
                        DataFilePathFactory.class);
        evalSingle.setAccessible(true);
        Method evalGroup =
                DataEvolutionSplitRead.class.getDeclaredMethod(
                        "evaluateFileIndexes", List.class, List.class, DataFilePathFactory.class);
        evalGroup.setAccessible(true);

        // Single file without index short-circuits to REMAIN without fetching schema.
        FileIndexResult singleResult =
                (FileIndexResult)
                        evalSingle.invoke(splitRead, filters, noIndexFile1, dataFilePathFactory);
        assertEquals(FileIndexResult.REMAIN, singleResult);
        assertEquals(0, schemaLookups.get());

        // Merged group where no file has a file index short-circuits before winningFieldIds().
        List<?> groupNoIndexResults =
                (List<?>)
                        evalGroup.invoke(
                                splitRead,
                                filters,
                                Arrays.asList(noIndexFile2, noIndexFile1),
                                dataFilePathFactory);
        assertTrue(groupNoIndexResults.isEmpty());
        assertEquals(0, schemaLookups.get());

        // Merged group where older file has an embedded bitmap index on (f0, f1) and newer file
        // overwrote f1 WITHOUT a file index: stale f1 index must NOT prune, while winning f0 index
        // MUST prune.
        BitmapFileIndex bitmapIndex = new BitmapFileIndex(DataTypes.INT(), new Options());
        FileIndexWriter f0Writer = bitmapIndex.createWriter();
        f0Writer.write(10);
        f0Writer.write(20);
        FileIndexWriter f1Writer = bitmapIndex.createWriter();
        f1Writer.write(100);
        f1Writer.write(101);
        ByteArrayOutputStream indexOut = new ByteArrayOutputStream();
        try (FileIndexFormat.Writer writer = FileIndexFormat.createWriter(indexOut, 1)) {
            writer.writeIndex("f0", BitmapFileIndexFactory.BITMAP_INDEX, f0Writer::writeTo);
            writer.writeIndex("f1", BitmapFileIndexFactory.BITMAP_INDEX, f1Writer::writeTo);
            writer.finish();
        }

        DataFileMeta olderIndexedFile =
                DataFileMeta.forAppend(
                        "data-old.parquet",
                        1000L,
                        2L,
                        SimpleStats.EMPTY_STATS,
                        0L,
                        1L,
                        tableSchema.id(),
                        Collections.emptyList(),
                        indexOut.toByteArray(),
                        FileSource.APPEND,
                        null,
                        null,
                        0L,
                        Arrays.asList("f0", "f1"));
        DataFileMeta newerOverwriteNoIndex =
                DataFileMeta.forAppend(
                        "data-new.parquet",
                        1000L,
                        2L,
                        SimpleStats.EMPTY_STATS,
                        2L,
                        3L,
                        tableSchema.id(),
                        Collections.emptyList(),
                        null,
                        FileSource.APPEND,
                        null,
                        null,
                        0L,
                        Collections.singletonList("f1"));

        // Filter on overwritten f1 = 200 (absent from older file's index) must NOT skip because
        // newerOverwriteNoIndex won f1.
        List<?> overwrittenOnlyResults =
                (List<?>)
                        evalGroup.invoke(
                                splitRead,
                                Collections.singletonList(filterF1),
                                Arrays.asList(newerOverwriteNoIndex, olderIndexedFile),
                                dataFilePathFactory);
        assertTrue(overwrittenOnlyResults.isEmpty());

        // Filter on winning f0 = 10 matches row 0 via older file's bitmap index (and skips
        // newerOverwriteNoIndex during evaluation).
        List<?> mixedResults =
                (List<?>)
                        evalGroup.invoke(
                                splitRead,
                                filters,
                                Arrays.asList(newerOverwriteNoIndex, olderIndexedFile),
                                dataFilePathFactory);
        assertEquals(1, mixedResults.size());
        Field resultField = mixedResults.get(0).getClass().getDeclaredField("result");
        resultField.setAccessible(true);
        FileIndexResult mixedEntryResult = (FileIndexResult) resultField.get(mixedResults.get(0));
        assertTrue(mixedEntryResult instanceof BitmapIndexResult);
        assertEquals(RoaringBitmap32.bitmapOf(0), ((BitmapIndexResult) mixedEntryResult).get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMergedGroupFullyDeletedByDeletionVectorSkipsReadingDataFiles(boolean bitmap64)
            throws Exception {
        int rowCount = 100;
        Path tableRoot =
                new Path(
                        tempDir.toUri().toString(),
                        "merged-dv-skip-" + (bitmap64 ? "bitmap64" : "bitmap32"));
        Options options = new Options();
        options.set(CoreOptions.FILE_FORMAT, "parquet");
        options.set(CoreOptions.ROW_TRACKING_ENABLED, true);
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        CoreOptions coreOptions = new CoreOptions(options);
        FileStorePathFactory pathFactory =
                new FileStorePathFactory(
                        tableRoot,
                        RowType.of(),
                        coreOptions.partitionDefaultName(),
                        CoreOptions.FILE_FORMAT.defaultValue(),
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null,
                        null,
                        CoreOptions.ExternalPathStrategy.NONE,
                        null,
                        false,
                        null);

        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .options(options.toMap())
                        .build();
        Path bucketPath = pathFactory.bucketPath(EMPTY_ROW, 0);
        Path basePath = new Path(bucketPath, "data-base.parquet");
        Path updatePath = new Path(bucketPath, "data-update.parquet");
        LocalFileIO rawFileIO = new LocalFileIO();
        rawFileIO.mkdirs(bucketPath);

        SchemaManager schemaManager = new FileSystemSchemaManager(rawFileIO, tableRoot);
        TableSchema tableSchema = schemaManager.createTable(schema);
        RowType fullRowType = tableSchema.logicalRowType();
        RowType updateRowType = fullRowType.project("f0");

        // Write older base file (f0, f1) and newer file overwriting f0, neither with a file index.
        writeFormatFile(rawFileIO, basePath, fullRowType, rowCount, "parquet");
        FileFormat parquetFormat = FileFormat.fromIdentifier("parquet", new Options());
        try (PositionOutputStream out = rawFileIO.newOutputStream(updatePath, false)) {
            FormatWriter writer =
                    parquetFormat.createWriterFactory(updateRowType).create(out, "zstd");
            for (int i = 0; i < rowCount; i++) {
                writer.addElement(GenericRow.of(2000 + i));
            }
            writer.close();
        }

        DataFileMeta baseFile =
                DataFileMeta.forAppend(
                        "data-base.parquet",
                        rawFileIO.getFileStatus(basePath).getLen(),
                        rowCount,
                        SimpleStats.EMPTY_STATS,
                        0L,
                        rowCount - 1L,
                        tableSchema.id(),
                        Collections.emptyList(),
                        null,
                        FileSource.APPEND,
                        null,
                        null,
                        0L,
                        Arrays.asList("f0", "f1"));
        DataFileMeta updateFile =
                DataFileMeta.forAppend(
                        "data-update.parquet",
                        rawFileIO.getFileStatus(updatePath).getLen(),
                        rowCount,
                        SimpleStats.EMPTY_STATS,
                        rowCount,
                        rowCount * 2L - 1L,
                        tableSchema.id(),
                        Collections.emptyList(),
                        null,
                        FileSource.APPEND,
                        null,
                        null,
                        0L,
                        Collections.singletonList("f0"));

        Predicate filter = new PredicateBuilder(fullRowType).equal(0, 2042);

        // 1. Fully deleted merged group must return empty and read 0 bytes from both data files.
        DeletionVector fullyDeleted =
                bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
        for (int pos = 0; pos < rowCount; pos++) {
            fullyDeleted.delete(pos);
        }
        Path fullDvPath = new Path(bucketPath, "full.dv");
        long fullDvSize;
        try (PositionOutputStream out = rawFileIO.newOutputStream(fullDvPath, false);
                DataOutputStream dos = new DataOutputStream(out)) {
            fullDvSize = fullyDeleted.serializeTo(dos);
        }
        CountingFileIO fullCountingIO = new CountingFileIO(rawFileIO, basePath, updatePath);
        DataSplit fullDeletedSplit =
                DataSplit.builder()
                        .withPartition(EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath(bucketPath.toString())
                        .withDataFiles(Arrays.asList(baseFile, updateFile))
                        .withDataDeletionFiles(
                                Arrays.asList(
                                        new DeletionFile(
                                                fullDvPath.toString(),
                                                0,
                                                fullDvSize,
                                                fullyDeleted.getCardinality()),
                                        null))
                        .rawConvertible(false)
                        .build();
        DataEvolutionSplitRead fullRead =
                (DataEvolutionSplitRead)
                        new DataEvolutionSplitRead(
                                        fullCountingIO,
                                        schemaManager,
                                        tableSchema,
                                        fullRowType,
                                        coreOptions,
                                        pathFactory)
                                .withFilter(filter);
        List<String> fullDeletedRows = new ArrayList<>();
        try (RecordReader<InternalRow> reader = fullRead.createReader(fullDeletedSplit)) {
            reader.forEachRemaining(
                    row -> fullDeletedRows.add(row.getInt(0) + ":" + row.getString(1)));
        }
        assertEquals(Collections.emptyList(), fullDeletedRows);
        assertEquals(0L, fullCountingIO.bytesRead());

        // 2. Deleting 99 of 100 rows (leaving row 42 alive) must return the exact merged row.
        DeletionVector almostDeleted =
                bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
        for (int pos = 0; pos < rowCount; pos++) {
            if (pos != 42) {
                almostDeleted.delete(pos);
            }
        }
        Path partialDvPath = new Path(bucketPath, "partial.dv");
        long partialDvSize;
        try (PositionOutputStream out = rawFileIO.newOutputStream(partialDvPath, false);
                DataOutputStream dos = new DataOutputStream(out)) {
            partialDvSize = almostDeleted.serializeTo(dos);
        }
        CountingFileIO partialCountingIO = new CountingFileIO(rawFileIO, basePath, updatePath);
        DataSplit partialDeletedSplit =
                DataSplit.builder()
                        .withPartition(EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath(bucketPath.toString())
                        .withDataFiles(Arrays.asList(baseFile, updateFile))
                        .withDataDeletionFiles(
                                Arrays.asList(
                                        new DeletionFile(
                                                partialDvPath.toString(),
                                                0,
                                                partialDvSize,
                                                almostDeleted.getCardinality()),
                                        null))
                        .rawConvertible(false)
                        .build();
        DataEvolutionSplitRead partialRead =
                (DataEvolutionSplitRead)
                        new DataEvolutionSplitRead(
                                        partialCountingIO,
                                        schemaManager,
                                        tableSchema,
                                        fullRowType,
                                        coreOptions,
                                        pathFactory)
                                .withFilter(filter);
        List<String> partialRows = new ArrayList<>();
        try (RecordReader<InternalRow> reader = partialRead.createReader(partialDeletedSplit)) {
            reader.forEachRemaining(row -> partialRows.add(row.getInt(0) + ":" + row.getString(1)));
        }
        assertEquals(Collections.singletonList("2042:row-42"), partialRows);
        assertTrue(partialCountingIO.bytesRead() > 0L);
    }

    private static DataFileMeta createFile(
            String name, long firstRowId, long rowCount, long maxSequence) {
        return createFile(name, 10000L, firstRowId, rowCount, maxSequence);
    }

    private static DataFileMeta createFile(
            String name, long fileSize, long firstRowId, long rowCount, long maxSequence) {
        return createFile(
                name, fileSize, firstRowId, rowCount, maxSequence, Collections.emptyList());
    }

    private static DataFileMeta createFile(
            String name,
            long firstRowId,
            long rowCount,
            long maxSequence,
            List<String> extraFiles) {
        return createFile(name, 10000L, firstRowId, rowCount, maxSequence, extraFiles);
    }

    private static DataFileMeta createFile(
            String name,
            long fileSize,
            long firstRowId,
            long rowCount,
            long maxSequence,
            List<String> extraFiles) {
        return DataFileMeta.create(
                        name,
                        fileSize,
                        (int) rowCount,
                        EMPTY_ROW,
                        EMPTY_ROW,
                        null,
                        null,
                        0L,
                        maxSequence,
                        0,
                        0,
                        0L,
                        null,
                        FileSource.APPEND,
                        null,
                        firstRowId,
                        null)
                .copy(extraFiles);
    }
}
