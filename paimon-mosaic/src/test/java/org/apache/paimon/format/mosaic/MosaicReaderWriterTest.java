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

package org.apache.paimon.format.mosaic;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.arrow.ArrowBundleRecords;
import org.apache.paimon.arrow.ArrowUtils;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fileindex.FileIndexFormat;
import org.apache.paimon.fileindex.FileIndexOptions;
import org.apache.paimon.fileindex.FileIndexReader;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.format.BundleFormatWriter;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileRecordReader;
import org.apache.paimon.io.FileWriterContext;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.io.RowDataFileWriter;
import org.apache.paimon.io.VectorizedBundleRecords;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.VectorizedRecordIterator;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.LongCounter;
import org.apache.paimon.utils.RoaringBitmap32;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Integration tests for Mosaic reader and writer. */
class MosaicReaderWriterTest {

    @TempDir java.nio.file.Path tempDir;

    @BeforeAll
    static void checkNativeLibrary() {
        assumeTrue(isNativeAvailable(), "Mosaic native library not available");
    }

    @Test
    void testColumnBatchRoundTripThroughPublicWriter() throws IOException {
        RowType rowType =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("name", DataTypes.STRING())
                        .build();
        Path sourcePath = newPath();
        Path targetPath = newPath();
        writeRows(
                rowType,
                sourcePath,
                GenericRow.of(1, BinaryString.fromString("one")),
                GenericRow.of(2, null));
        LocalFileIO fileIO = new LocalFileIO();
        MosaicFileFormat format = createFormat();
        try (RecordReader<InternalRow> reader =
                        format.createReaderFactory(() -> rowType, rowType, null)
                                .createReader(
                                        new FormatReaderContext(
                                                fileIO,
                                                sourcePath,
                                                fileIO.getFileSize(sourcePath),
                                                null,
                                                null));
                FormatWriter writer =
                        format.createWriterFactory(rowType)
                                .create(fileIO.newOutputStream(targetPath, false), "zstd")) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                try {
                    assertThat(batch).isInstanceOf(VectorizedRecordIterator.class);
                    ((BundleFormatWriter) writer)
                            .writeBundle(
                                    new VectorizedBundleRecords(
                                            ((VectorizedRecordIterator) batch).batch(), null));
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        List<InternalRow> rows = readAll(rowType, rowType, targetPath, null);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getInt(0)).isEqualTo(1);
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("one");
        assertThat(rows.get(1).getInt(0)).isEqualTo(2);
        assertThat(rows.get(1).isNullAt(1)).isTrue();
    }

    @Test
    void testWriteAndRead() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();

        writeRows(
                rowType,
                path,
                GenericRow.of(1, BinaryString.fromString("hello")),
                GenericRow.of(2, BinaryString.fromString("world")));

        List<InternalRow> result = readAll(rowType, rowType, path, null);
        assertThat(result).hasSize(2);
        assertThat(result.get(0).getInt(0)).isEqualTo(1);
        assertThat(result.get(0).getString(1).toString()).isEqualTo("hello");
        assertThat(result.get(1).getInt(0)).isEqualTo(2);
        assertThat(result.get(1).getString(1).toString()).isEqualTo("world");
    }

    @Test
    void testColumnBatchRewritePreservesVinBitmap() throws IOException {
        RowType rowType = RowType.builder().field("vin", DataTypes.STRING()).build();
        Path sourcePath = newPath();
        Path targetPath = newPath();
        BinaryString a = BinaryString.fromString("A");
        BinaryString b = BinaryString.fromString("B");
        writeRows(rowType, sourcePath, GenericRow.of(a), GenericRow.of(b), GenericRow.of(a));

        LocalFileIO fileIO = new LocalFileIO();
        MosaicFileFormat format = createFormat("vin");
        Options options = new Options();
        options.set("file-index.bitmap.columns", "vin");
        FormatWriterFactory factory =
                (out, compression) ->
                        new MosaicRecordsWriter(
                                out,
                                rowType,
                                new FileFormatFactory.FormatContext(new Options(), 2, 2),
                                Collections.singletonList("vin"),
                                null) {
                            @Override
                            public void addElement(InternalRow row) {
                                throw new AssertionError(
                                        "Indexed column batches must not fall back to row writes");
                            }
                        };
        RowDataFileWriter writer =
                new RowDataFileWriter(
                        fileIO,
                        new FileWriterContext(
                                factory,
                                RollingFileWriter.createStatsProducer(
                                        format,
                                        rowType,
                                        SimpleColStatsCollector.createFullStatsFactories(1)),
                                "zstd"),
                        targetPath,
                        rowType,
                        0L,
                        LongCounter::new,
                        new FileIndexOptions(new CoreOptions(options)),
                        FileSource.COMPACT,
                        false,
                        false,
                        false,
                        null,
                        null,
                        null);
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, null)
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        sourcePath,
                                        fileIO.getFileSize(sourcePath),
                                        null,
                                        null))) {
            RecordReader.RecordIterator<InternalRow> records;
            while ((records = reader.readBatch()) != null) {
                try {
                    assertThat(records).isInstanceOf(VectorizedRecordIterator.class);
                    writer.writeBundle(
                            new VectorizedBundleRecords(
                                    ((VectorizedRecordIterator) records).batch(), null));
                } finally {
                    records.releaseBatch();
                }
            }
        }
        writer.close();

        assertThat(readAll(rowType, rowType, targetPath, null))
                .extracting(row -> row.getString(0))
                .containsExactly(a, b, a);
        DataFileMeta file = writer.result();
        assertThat(file.rowCount()).isEqualTo(3);
        assertThat(file.valueStats().minValues().getString(0)).isEqualTo(a);
        assertThat(file.valueStats().maxValues().getString(0)).isEqualTo(b);
        try (FileIndexFormat.Reader indexReader =
                FileIndexFormat.createReader(
                        new ByteArraySeekableStream(file.embeddedIndex()), rowType)) {
            FileIndexReader index = indexReader.readColumnIndex("vin").iterator().next();
            FieldRef field = new FieldRef(0, "vin", DataTypes.STRING());
            assertThat(((BitmapIndexResult) index.visitEqual(field, a)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(0, 2));
            assertThat(((BitmapIndexResult) index.visitEqual(field, b)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(1));
        }
    }

    @Test
    void testPublicWriterFactoryFallsBackForCrossRootArrowBundle() throws IOException {
        RowType rowType = RowType.builder().field("value", DataTypes.INT()).build();
        Path path = newPath();
        MosaicFileFormat format = createFormat();
        FormatWriterFactory writerFactory = format.createWriterFactory(rowType);
        LocalFileIO fileIO = new LocalFileIO();

        try (RootAllocator sourceAllocator = new RootAllocator();
                VectorSchemaRoot root =
                        ArrowUtils.createVectorSchemaRoot(rowType, sourceAllocator);
                BundleFormatWriter writer =
                        (BundleFormatWriter)
                                writerFactory.create(fileIO.newOutputStream(path, false), "zstd")) {
            IntVector vector = (IntVector) root.getVector("value");
            vector.allocateNew(2);
            vector.setSafe(0, 7);
            vector.setSafe(1, 9);
            vector.setValueCount(2);
            root.setRowCount(2);

            CountingArrowBundleRecords bundle = new CountingArrowBundleRecords(root, rowType);
            writer.writeBundle(bundle);
            assertThat(bundle.iteratorCalls()).isEqualTo(1);
        }

        List<InternalRow> result = readAll(rowType, rowType, path, null);
        assertThat(result).hasSize(2);
        assertThat(result.get(0).getInt(0)).isEqualTo(7);
        assertThat(result.get(1).getInt(0)).isEqualTo(9);
    }

    @Test
    void testNullValues() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();

        writeRows(
                rowType,
                path,
                GenericRow.of(1, null),
                GenericRow.of(null, BinaryString.fromString("test")),
                GenericRow.of(null, null));

        List<InternalRow> result = readAll(rowType, rowType, path, null);
        assertThat(result).hasSize(3);
        assertThat(result.get(0).isNullAt(1)).isTrue();
        assertThat(result.get(1).isNullAt(0)).isTrue();
        assertThat(result.get(2).isNullAt(0)).isTrue();
        assertThat(result.get(2).isNullAt(1)).isTrue();
    }

    @Test
    void testColumnProjection() throws IOException {
        RowType writeType =
                RowType.builder()
                        .field("f_int", DataTypes.INT())
                        .field("f_string", DataTypes.STRING())
                        .field("f_double", DataTypes.DOUBLE())
                        .build();
        RowType readType = RowType.builder().field("f_string", DataTypes.STRING()).build();
        Path path = newPath();

        writeRows(
                writeType,
                path,
                GenericRow.of(1, BinaryString.fromString("aaa"), 1.1),
                GenericRow.of(2, BinaryString.fromString("bbb"), 2.2));

        List<InternalRow> result = readAll(writeType, readType, path, null);
        assertThat(result).hasSize(2);
        assertThat(result.get(0).getString(0).toString()).isEqualTo("aaa");
        assertThat(result.get(1).getString(0).toString()).isEqualTo("bbb");
    }

    @Test
    void testLargeDataset() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();

        int numRows = 10000;
        GenericRow[] rows = new GenericRow[numRows];
        for (int i = 0; i < numRows; i++) {
            rows[i] = GenericRow.of(i, BinaryString.fromString("row" + i));
        }
        writeRows(rowType, path, rows);

        List<InternalRow> result = readAll(rowType, rowType, path, null);
        assertThat(result).hasSize(numRows);
        assertThat(result.get(0).getInt(0)).isEqualTo(0);
        assertThat(result.get(numRows - 1).getInt(0)).isEqualTo(numRows - 1);
    }

    @Test
    void testRowGroupPredicateFiltering() throws IOException {
        RowType rowType =
                RowType.builder()
                        .field("f_int", DataTypes.INT())
                        .field("f_string", DataTypes.STRING())
                        .build();
        Path path = newPath();

        int numRows = 10000;
        GenericRow[] rows = new GenericRow[numRows];
        for (int i = 0; i < numRows; i++) {
            rows[i] = GenericRow.of(i, BinaryString.fromString("v" + i));
        }
        writeRows(rowType, path, "f_int", rows);

        // Predicate that cannot match any row group (all values are 0..9999)
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate predicate = builder.greaterThan(0, 99999);
        List<InternalRow> result =
                readAll(rowType, rowType, path, Collections.singletonList(predicate));
        assertThat(result).isEmpty();

        // Predicate that matches the row group (values include range 0..9999)
        Predicate matchPredicate = builder.greaterThan(0, 5000);
        List<InternalRow> matchResult =
                readAll(rowType, rowType, path, Collections.singletonList(matchPredicate));
        assertThat(matchResult).hasSize(numRows);
    }

    @Test
    void testReturnedPosition() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();

        writeRows(
                rowType,
                path,
                GenericRow.of(1, BinaryString.fromString("a")),
                GenericRow.of(2, BinaryString.fromString("b")),
                GenericRow.of(3, BinaryString.fromString("c")));

        MosaicFileFormat format = createFormat();
        FormatReaderFactory readerFactory =
                format.createReaderFactory(() -> rowType, rowType, null);
        LocalFileIO fileIO = new LocalFileIO();
        RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, null));

        RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
        assertThat(batch).isNotNull();
        FileRecordIterator<InternalRow> fileIter = (FileRecordIterator<InternalRow>) batch;

        fileIter.next();
        assertThat(fileIter.returnedPosition()).isEqualTo(0);
        fileIter.next();
        assertThat(fileIter.returnedPosition()).isEqualTo(1);
        fileIter.next();
        assertThat(fileIter.returnedPosition()).isEqualTo(2);

        reader.close();
    }

    @Test
    void testEmptySelectionSkipsAllRowGroups() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();

        writeRows(
                rowType,
                path,
                GenericRow.of(1, BinaryString.fromString("a")),
                GenericRow.of(2, BinaryString.fromString("b")));

        MosaicFileFormat format = createFormat();
        FormatReaderFactory readerFactory =
                format.createReaderFactory(() -> rowType, rowType, null);
        LocalFileIO fileIO = new LocalFileIO();
        try (RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO,
                                path,
                                fileIO.getFileSize(path),
                                new RoaringBitmap32(),
                                null))) {
            assertThat(reader.readBatch()).isNull();
        }
    }

    @Test
    void testNonEmptySelectionThroughReaderFactory() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();

        writeRows(
                rowType,
                path,
                GenericRow.of(1, BinaryString.fromString("a")),
                GenericRow.of(2, BinaryString.fromString("b")),
                GenericRow.of(3, BinaryString.fromString("c")));

        MosaicFileFormat format = createFormat();
        FormatReaderFactory readerFactory =
                format.createReaderFactory(() -> rowType, rowType, null);
        LocalFileIO fileIO = new LocalFileIO();
        RoaringBitmap32 selection = RoaringBitmap32.bitmapOf(1);
        FileRecordReader<InternalRow> mosaicReader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), selection, null));
        try (DataFileRecordReader reader =
                new DataFileRecordReader(
                        rowType,
                        mosaicReader,
                        false,
                        false,
                        null,
                        null,
                        null,
                        false,
                        null,
                        0,
                        Collections.emptyMap(),
                        selection,
                        path)) {
            FileRecordIterator<InternalRow> batch =
                    (FileRecordIterator<InternalRow>) reader.readBatch();
            assertThat(batch).isNotNull();
            InternalRow row = batch.next();
            assertThat(row).isNotNull();
            assertThat(row.getInt(0)).isEqualTo(2);
            assertThat(row.getString(1).toString()).isEqualTo("b");
            assertThat(batch.returnedPosition()).isEqualTo(1);
            assertThat(batch.next()).isNull();
            batch.releaseBatch();
            assertThat(reader.readBatch()).isNull();
        }
    }

    @Test
    void testProjectionWithMissingColumns() throws IOException {
        RowType writeType =
                RowType.builder()
                        .field("f_int", DataTypes.INT())
                        .field("f_string", DataTypes.STRING())
                        .build();
        // Read type has a column that doesn't exist in the file (schema evolution)
        RowType readType =
                RowType.builder()
                        .field("f_int", DataTypes.INT())
                        .field("f_new_col", DataTypes.BIGINT())
                        .field("f_string", DataTypes.STRING())
                        .build();
        Path path = newPath();

        writeRows(
                writeType,
                path,
                GenericRow.of(1, BinaryString.fromString("aaa")),
                GenericRow.of(2, BinaryString.fromString("bbb")));

        List<InternalRow> result = readAll(writeType, readType, path, null);
        assertThat(result).hasSize(2);
        assertThat(result.get(0).getInt(0)).isEqualTo(1);
        assertThat(result.get(0).isNullAt(1)).isTrue();
        assertThat(result.get(0).getString(2).toString()).isEqualTo("aaa");
        assertThat(result.get(1).getInt(0)).isEqualTo(2);
        assertThat(result.get(1).isNullAt(1)).isTrue();
        assertThat(result.get(1).getString(2).toString()).isEqualTo("bbb");
    }

    @Test
    void testProjectionAllColumnsMissing() throws IOException {
        RowType writeType =
                RowType.builder()
                        .field("f_int", DataTypes.INT())
                        .field("f_string", DataTypes.STRING())
                        .build();
        // Read type has only columns that don't exist in the file
        RowType readType =
                RowType.builder()
                        .field("f_new_a", DataTypes.INT())
                        .field("f_new_b", DataTypes.STRING())
                        .build();
        Path path = newPath();

        writeRows(
                writeType,
                path,
                GenericRow.of(1, BinaryString.fromString("x")),
                GenericRow.of(2, BinaryString.fromString("y")));

        List<InternalRow> result = readAll(writeType, readType, path, null);
        assertThat(result).hasSize(2);
        assertThat(result.get(0).isNullAt(0)).isTrue();
        assertThat(result.get(0).isNullAt(1)).isTrue();
        assertThat(result.get(1).isNullAt(0)).isTrue();
        assertThat(result.get(1).isNullAt(1)).isTrue();
    }

    @Test
    void testUnsupportedCompressionThrows() {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();
        MosaicFileFormat format = createFormat();
        FormatWriterFactory writerFactory = format.createWriterFactory(rowType);
        LocalFileIO fileIO = new LocalFileIO();

        assertThatThrownBy(() -> writerFactory.create(fileIO.newOutputStream(path, false), "lz4"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("lz4");
    }

    @Test
    void testReachTargetSize() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();
        MosaicFileFormat format = createFormat();
        FormatWriterFactory writerFactory = format.createWriterFactory(rowType);

        LocalFileIO fileIO = new LocalFileIO();
        FormatWriter writer = writerFactory.create(fileIO.newOutputStream(path, false), "zstd");

        boolean reached = false;
        for (int i = 0; i < 100000; i++) {
            writer.addElement(GenericRow.of(i, BinaryString.fromString("value_" + i + "_padding")));
            if (writer.reachTargetSize(true, 1024)) {
                reached = true;
                break;
            }
        }
        writer.close();
        assertThat(reached).isTrue();
    }

    @Test
    void testPrefetchedReadMatchesSequentialRead() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();
        int numRows = 20_000;
        GenericRow[] rows = new GenericRow[numRows];
        for (int i = 0; i < numRows; i++) {
            rows[i] = GenericRow.of(i, BinaryString.fromString("value_" + i + "_padding"));
        }
        // A tiny row group size produces many row groups, so prefetching is exercised.
        Options writeOptions = new Options();
        writeOptions.set(MosaicFileFormat.STATS_COLUMNS, "f0");
        writeRows(rowType, path, writeOptions, MemorySize.ofKibiBytes(32), rows);

        List<Long> sequentialPositions = new ArrayList<>();
        List<InternalRow> sequential =
                readAllWithPrefetch(rowType, path, null, 0, sequentialPositions);
        assertThat(sequential).hasSize(numRows);

        List<Long> prefetchedPositions = new ArrayList<>();
        List<InternalRow> prefetched =
                readAllWithPrefetch(rowType, path, null, 3, prefetchedPositions);
        assertThat(prefetched).hasSize(numRows);
        assertThat(prefetchedPositions).isEqualTo(sequentialPositions);
        for (int i = 0; i < numRows; i++) {
            assertThat(prefetched.get(i).getInt(0)).isEqualTo(sequential.get(i).getInt(0));
            assertThat(prefetched.get(i).getString(1)).isEqualTo(sequential.get(i).getString(1));
        }

        // Row groups skipped by the predicate must still advance the returned position.
        Predicate predicate = new PredicateBuilder(rowType).greaterOrEqual(0, numRows - 1000);
        List<Long> filteredPositions = new ArrayList<>();
        List<InternalRow> filtered =
                readAllWithPrefetch(
                        rowType, path, Collections.singletonList(predicate), 3, filteredPositions);
        assertThat(filtered).isNotEmpty();
        assertThat(filtered.size()).isLessThan(numRows);
        assertThat(filteredPositions.get(0)).isEqualTo((long) filtered.get(0).getInt(0));
        assertThat(filteredPositions.get(filteredPositions.size() - 1))
                .isEqualTo((long) numRows - 1);
    }

    @Test
    void testClosingReaderWithPendingPrefetchReleasesResources() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();
        GenericRow[] rows = new GenericRow[20_000];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(i, BinaryString.fromString("value_" + i + "_padding"));
        }
        writeRows(rowType, path, new Options(), MemorySize.ofKibiBytes(32), rows);

        FormatReaderFactory readerFactory = createReaderFactory(rowType, null, 4);
        LocalFileIO fileIO = new LocalFileIO();
        RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, null));
        // Consume one batch only; the prefetched row groups are still in flight or buffered.
        assertThat(reader.readBatch()).isNotNull();
        // Closing must wait for and release them (an Arrow allocator leak would throw here).
        assertThatCode(reader::close).doesNotThrowAnyException();
    }

    @Test
    void testReaderOpensAtMostDepthPlusOneStreams() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.STRING());
        Path path = newPath();
        GenericRow[] rows = new GenericRow[20_000];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(i, BinaryString.fromString("value_" + i + "_padding"));
        }
        writeRows(rowType, path, new Options(), MemorySize.ofKibiBytes(32), rows);

        AtomicInteger opened = new AtomicInteger();
        LocalFileIO fileIO =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path file) throws IOException {
                        opened.incrementAndGet();
                        return super.newInputStream(file);
                    }
                };
        FormatReaderFactory readerFactory = createReaderFactory(rowType, null, 3);
        int count = 0;
        try (RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, null))) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                while (batch.next() != null) {
                    count++;
                }
                batch.releaseBatch();
            }
        }
        assertThat(count).isEqualTo(rows.length);
        // One stream per row group being opened plus one for the consumer.
        assertThat(opened.get()).isBetween(1, 4);
    }

    private void writeRows(
            RowType rowType, Path path, Options options, MemorySize blockSize, GenericRow... rows)
            throws IOException {
        MosaicFileFormat format =
                new MosaicFileFormat(
                        new FileFormatFactory.FormatContext(
                                options, 1024, 1024, MemorySize.VALUE_128_MB, 1, blockSize));
        FormatWriterFactory writerFactory = format.createWriterFactory(rowType);
        LocalFileIO fileIO = new LocalFileIO();
        FormatWriter writer = writerFactory.create(fileIO.newOutputStream(path, false), "zstd");
        for (GenericRow row : rows) {
            writer.addElement(row);
        }
        writer.close();
    }

    private List<InternalRow> readAllWithPrefetch(
            RowType rowType,
            Path path,
            List<Predicate> predicates,
            int prefetchRowGroups,
            List<Long> positions)
            throws IOException {
        FormatReaderFactory readerFactory =
                createReaderFactory(rowType, predicates, prefetchRowGroups);
        LocalFileIO fileIO = new LocalFileIO();
        RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, null));
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        List<InternalRow> result = new ArrayList<>();
        RecordReader.RecordIterator<InternalRow> batch;
        while ((batch = reader.readBatch()) != null) {
            FileRecordIterator<InternalRow> fileIterator = (FileRecordIterator<InternalRow>) batch;
            InternalRow row;
            while ((row = fileIterator.next()) != null) {
                positions.add(fileIterator.returnedPosition());
                result.add(serializer.copy(row));
            }
            batch.releaseBatch();
        }
        reader.close();
        return result;
    }

    private Path newPath() {
        return new Path(tempDir.toUri().toString(), UUID.randomUUID() + ".mosaic");
    }

    private void writeRows(RowType rowType, Path path, GenericRow... rows) throws IOException {
        writeRows(rowType, path, "", rows);
    }

    private void writeRows(RowType rowType, Path path, String statsColumns, GenericRow... rows)
            throws IOException {
        MosaicFileFormat format = createFormat(statsColumns);
        FormatWriterFactory writerFactory = format.createWriterFactory(rowType);
        LocalFileIO fileIO = new LocalFileIO();
        FormatWriter writer = writerFactory.create(fileIO.newOutputStream(path, false), "zstd");
        for (GenericRow row : rows) {
            writer.addElement(row);
        }
        writer.close();
    }

    private List<InternalRow> readAll(
            RowType dataType, RowType readType, Path path, List<Predicate> predicates)
            throws IOException {
        MosaicFileFormat format = createFormat();
        FormatReaderFactory readerFactory =
                format.createReaderFactory(() -> dataType, readType, predicates);
        LocalFileIO fileIO = new LocalFileIO();
        RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, null));

        InternalRowSerializer serializer = new InternalRowSerializer(readType);
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        reader.close();
        return result;
    }

    private static FormatReaderFactory createReaderFactory(
            RowType rowType, List<Predicate> predicates, int prefetchRowGroups) {
        return new MosaicReaderFactory(
                rowType,
                rowType,
                predicates,
                prefetchRowGroups,
                MosaicFileFormat.READ_PREFETCH_MAX_BYTES.defaultValue().getBytes());
    }

    private static MosaicFileFormat createFormat() {
        return createFormat("");
    }

    private static MosaicFileFormat createFormat(String statsColumns) {
        Options options = new Options();
        if (!statsColumns.isEmpty()) {
            options.set(MosaicFileFormat.STATS_COLUMNS, statsColumns);
        }
        return new MosaicFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
    }

    private static boolean isNativeAvailable() {
        try {
            Class.forName("org.apache.paimon.mosaic.NativeLib");
            return true;
        } catch (Throwable t) {
            return false;
        }
    }

    private static class CountingArrowBundleRecords extends ArrowBundleRecords {

        private int iteratorCalls;

        private CountingArrowBundleRecords(VectorSchemaRoot root, RowType rowType) {
            super(root, rowType, true);
        }

        @Override
        public Iterator<InternalRow> iterator() {
            iteratorCalls++;
            return super.iterator();
        }

        private int iteratorCalls() {
            return iteratorCalls;
        }
    }
}
