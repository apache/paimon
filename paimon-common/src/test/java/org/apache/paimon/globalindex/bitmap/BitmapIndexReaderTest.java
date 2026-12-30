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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link BitmapIndexReader}. */
public class BitmapIndexReaderTest {

    @TempDir java.nio.file.Path tempPath;

    private FileIO fileIO;
    private Path basePath;
    private GlobalIndexFileWriter fileWriter;
    private GlobalIndexFileReader fileReader;

    @BeforeEach
    public void setUp() {
        fileIO = LocalFileIO.create();
        basePath = new Path(tempPath.toUri());
        fileWriter =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return new Path(basePath, prefix + "-" + UUID.randomUUID() + ".index")
                                .toString();
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath)
                            throws IOException {
                        return fileIO.newOutputStream(new Path(filePath), true);
                    }
                };
        fileReader = meta -> fileIO.newInputStream(meta.filePath());
    }

    @Test
    public void testLargeDictionaryBlockBinarySearchStringKeys() throws IOException {
        DataField field = new DataField(1, "tag", new VarCharType(VarCharType.MAX_LENGTH));
        int keyCount = 2_000;
        Options options = new Options();
        // Default 16 KiB block keeps >1,000 entries per block; also test 256 B multi-block split.
        for (MemorySize blockSize :
                Arrays.asList(
                        BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE.defaultValue(),
                        MemorySize.ofBytes(256))) {
            options.set(BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE, blockSize);
            BitmapGlobalIndexer indexer = new BitmapGlobalIndexer(field, options);
            ResultEntry result;
            try (BitmapGlobalIndexWriter writer = indexer.createWriter(fileWriter)) {
                writer.write(null, 0L);
                for (int i = 0; i < keyCount; i++) {
                    BinaryString key =
                            BinaryString.fromString(String.format(Locale.ROOT, "k_%05d", i * 2));
                    writer.write(key, i + 1L);
                }
                result = writer.finish().get(0);
            }

            Path path = new Path(result.filePath());
            GlobalIndexIOMeta meta =
                    new GlobalIndexIOMeta(
                            path, fileIO.getFileSize(path), result.rowCount(), result.meta());
            KeySerializer serializer = KeySerializer.create(field.type());
            try (BitmapIndexReader reader =
                    new BitmapIndexReader(serializer, fileReader, meta, null)) {
                // Verify all present keys and gaps just below/between/above every key.
                for (int i = 0; i < keyCount; i++) {
                    BinaryString hit =
                            BinaryString.fromString(String.format(Locale.ROOT, "k_%05d", i * 2));
                    assertRows(reader.visitEqual(hit).get(), i + 1L);

                    BinaryString gap =
                            BinaryString.fromString(
                                    String.format(Locale.ROOT, "k_%05d", i * 2 + 1));
                    assertRows(reader.visitEqual(gap).get());
                }
                assertRows(reader.visitEqual(BinaryString.fromString("a_below")).get());
                assertRows(reader.visitEqual(BinaryString.fromString("z_above")).get());

                assertRows(
                        reader.visitStartsWith(BinaryString.fromString("k_0000")).get(),
                        LongStream.rangeClosed(1, 5).toArray());
                assertRows(
                        reader.visitStartsWith(BinaryString.fromString("k_0199")).get(),
                        LongStream.rangeClosed(996, 1000).toArray());
                assertRows(
                        reader.visitStartsWith(BinaryString.fromString("k_0399")).get(),
                        LongStream.rangeClosed(1996, 2000).toArray());
                assertRows(reader.visitStartsWith(BinaryString.fromString("k_01998")).get(), 1000L);
                assertRows(reader.visitStartsWith(BinaryString.fromString("k_00001")).get());
                assertRows(reader.visitStartsWith(BinaryString.fromString("a_below")).get());
                assertRows(reader.visitStartsWith(BinaryString.fromString("z_above")).get());
                assertRows(
                        reader.visitStartsWith(BinaryString.fromString("k_02")).get(),
                        LongStream.rangeClosed(1001, 1500).toArray());
                assertRows(
                        reader.visitStartsWith(BinaryString.fromString("")).get(),
                        LongStream.rangeClosed(1, keyCount).toArray());

                assertRows(
                        reader.visitIn(
                                        Arrays.asList(
                                                BinaryString.fromString("k_00000"),
                                                BinaryString.fromString("k_00001"),
                                                BinaryString.fromString("k_01998"),
                                                BinaryString.fromString("k_03998"),
                                                null))
                                .get(),
                        1L,
                        1000L,
                        2000L);

                GlobalIndexResult notEq =
                        reader.visitNotEqual(BinaryString.fromString("k_00000")).get();
                assertThat(notEq.results().contains(0L)).isFalse();
                assertThat(notEq.results().contains(1L)).isFalse();
                assertThat(notEq.results().getLongCardinality()).isEqualTo(keyCount - 1L);

                GlobalIndexResult notIn =
                        reader.visitNotIn(
                                        Arrays.asList(
                                                BinaryString.fromString("k_00000"),
                                                BinaryString.fromString("k_00001"),
                                                BinaryString.fromString("k_03998")))
                                .get();
                assertThat(notIn.results().contains(0L)).isFalse();
                assertThat(notIn.results().contains(1L)).isFalse();
                assertThat(notIn.results().contains(2000L)).isFalse();
                assertThat(notIn.results().getLongCardinality()).isEqualTo(keyCount - 2L);
            }
        }
    }

    @Test
    public void testDictionaryBlockBinarySearchSignedIntKeys() throws IOException {
        DataField field = new DataField(2, "score", DataTypes.INT());
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                MemorySize.ofBytes(256));
        BitmapGlobalIndexer indexer = new BitmapGlobalIndexer(field, options);

        int start = -1000;
        int count = 2000;
        ResultEntry result;
        try (BitmapGlobalIndexWriter writer = indexer.createWriter(fileWriter)) {
            for (int i = 0; i < count; i++) {
                writer.write((start + i) * 2, i);
            }
            result = writer.finish().get(0);
        }

        Path path = new Path(result.filePath());
        GlobalIndexIOMeta meta =
                new GlobalIndexIOMeta(
                        path, fileIO.getFileSize(path), result.rowCount(), result.meta());
        KeySerializer serializer = KeySerializer.create(field.type());
        try (BitmapIndexReader reader = new BitmapIndexReader(serializer, fileReader, meta, null)) {
            for (int i = 0; i < count; i++) {
                int val = (start + i) * 2;
                assertRows(reader.visitEqual(val).get(), i);
                assertRows(reader.visitEqual(val + 1).get());
            }
            assertRows(reader.visitEqual((start * 2) - 1).get());
            assertRows(reader.visitEqual(((start + count - 1) * 2) + 1).get());
            assertRows(
                    reader.visitIn(Arrays.asList(-2000, -1, 0, 1, 1998)).get(), 0L, 1000L, 1999L);
        }
    }

    @Test
    void testRangeSkipsUpperBoundForKeysBelowLowerBound() throws IOException {
        int keyCount = 512;
        ResultEntry result;
        try (BitmapGlobalIndexWriter writer =
                new BitmapGlobalIndexWriter(
                        fileWriter, new KeySerializer.IntSerializer(), 16 * 1024, null)) {
            for (int i = 0; i < keyCount; i++) {
                writer.write(i, i);
            }
            result = writer.finish().get(0);
        }

        Path path = new Path(result.filePath());
        GlobalIndexIOMeta meta =
                new GlobalIndexIOMeta(
                        path, fileIO.getFileSize(path), result.rowCount(), result.meta());
        AtomicInteger comparisons = new AtomicInteger();
        KeySerializer serializer =
                new KeySerializer.IntSerializer() {
                    @Override
                    public Comparator<Object> createComparator() {
                        Comparator<Object> delegate = super.createComparator();
                        return (left, right) -> {
                            comparisons.incrementAndGet();
                            return delegate.compare(left, right);
                        };
                    }
                };
        try (BitmapIndexReader reader = new BitmapIndexReader(serializer, fileReader, meta, null)) {
            // One bounds check and two block lookups. Only the last two keys pass the lower bound.
            assertRows(reader.visitBetween(510, 511).get(), 510L, 511L);
            assertThat(comparisons.get()).isLessThanOrEqualTo(keyCount + 3 + 2);

            comparisons.set(0);
            assertRows(reader.visitRange(510, 511, false, true).get(), 511L);
            assertThat(comparisons.get()).isLessThanOrEqualTo(keyCount + 3 + 1);
        }
    }

    @Test
    void testNullStringLiteralsAndInteriorBlockSkip() throws IOException {
        DataField field = new DataField(1, "tag", new VarCharType(VarCharType.MAX_LENGTH));
        ResultEntry strResult;
        try (BitmapGlobalIndexWriter writer =
                new BitmapGlobalIndexWriter(
                        fileWriter, KeySerializer.create(field.type()), 256, null)) {
            writer.write(BinaryString.fromString("alpha"), 0L);
            writer.write(null, 1L);
            strResult = writer.finish().get(0);
        }
        Path strPath = new Path(strResult.filePath());
        GlobalIndexIOMeta strMeta =
                new GlobalIndexIOMeta(
                        strPath,
                        fileIO.getFileSize(strPath),
                        strResult.rowCount(),
                        strResult.meta());
        try (BitmapIndexReader reader =
                new BitmapIndexReader(
                        KeySerializer.create(field.type()), fileReader, strMeta, null)) {
            assertRows(reader.visitStartsWith(null).get());
            assertRows(reader.visitEndsWith(null).get());
            assertRows(reader.visitContains(null).get());
        }

        int keyCount = 2_000;
        ResultEntry intResult;
        try (BitmapGlobalIndexWriter writer =
                new BitmapGlobalIndexWriter(
                        fileWriter, new KeySerializer.IntSerializer(), 256, null)) {
            for (int i = 0; i < keyCount; i++) {
                writer.write(i, i);
            }
            intResult = writer.finish().get(0);
        }
        Path intPath = new Path(intResult.filePath());
        GlobalIndexIOMeta intMeta =
                new GlobalIndexIOMeta(
                        intPath,
                        fileIO.getFileSize(intPath),
                        intResult.rowCount(),
                        intResult.meta());
        AtomicInteger deserializations = new AtomicInteger();
        KeySerializer countingSerializer =
                new KeySerializer.IntSerializer() {
                    @Override
                    public Object deserialize(MemorySlice slice) {
                        deserializations.incrementAndGet();
                        return super.deserialize(slice);
                    }
                };
        try (BitmapIndexReader reader =
                new BitmapIndexReader(countingSerializer, fileReader, intMeta, null)) {
            // Warm dictionary block index.
            reader.visitBetween(0, keyCount - 1).get();
            deserializations.set(0);

            GlobalIndexResult between = reader.visitBetween(10, 1990).get();
            int betweenDeser = deserializations.get();
            assertThat(between.results().getLongCardinality()).isEqualTo(1981L);
            assertThat(betweenDeser).isLessThan(150);

            deserializations.set(0);
            assertThat(
                            reader.visitRange(10, 1990, false, false)
                                    .get()
                                    .results()
                                    .getLongCardinality())
                    .isEqualTo(1979L);
            assertThat(reader.visitLessThan(1990).get().results().getLongCardinality())
                    .isEqualTo(1990L);
            assertThat(reader.visitLessOrEqual(1990).get().results().getLongCardinality())
                    .isEqualTo(1991L);
            assertThat(reader.visitGreaterThan(10).get().results().getLongCardinality())
                    .isEqualTo(1989L);
            assertThat(reader.visitGreaterOrEqual(10).get().results().getLongCardinality())
                    .isEqualTo(1990L);
            assertThat(
                            reader.visitBetween(-100, keyCount + 100)
                                    .get()
                                    .results()
                                    .getLongCardinality())
                    .isEqualTo(keyCount);

            // like() must still evaluate interior blocks element-by-element.
            RoaringNavigableMap64 evens = reader.like(k -> ((Integer) k) % 2 == 0);
            assertThat(evens.getLongCardinality()).isEqualTo(keyCount / 2);
        }
    }

    private static void assertRows(GlobalIndexResult result, long... expected) {
        RoaringNavigableMap64 bitmap = result.results();
        assertThat(bitmap.getLongCardinality()).isEqualTo(expected.length);
        for (long rowId : expected) {
            assertThat(bitmap.contains(rowId)).isTrue();
        }
    }
}
