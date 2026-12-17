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
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.SeekableInputStreamWrapper;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.SortedIndexFileMeta;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for {@link LazyFilteredBitmapReader}. */
public class LazyFilteredBitmapIndexReaderTest {

    private final VarCharType dataType = new VarCharType(VarCharType.MAX_LENGTH);
    private final DataField dataField = new DataField(1, "tag", dataType);
    private final FieldRef fieldRef = new FieldRef(1, "tag", dataType);

    private FileIO fileIO;
    private Path basePath;
    private GlobalIndexFileWriter fileWriter;
    private GlobalIndexFileReader fileReader;
    private BitmapGlobalIndexer globalIndexer;

    @TempDir java.nio.file.Path tempPath;

    @Test
    void centroidBitmapFilesShareALookupAndPreserveSparseRowIds() throws IOException {
        DataField state = new DataField(5, "state", DataTypes.INT());
        RowType fields = RowType.of(dataField, state);
        long rangeSize = 1L << 32;
        long first = CentroidBitmapIndex.encodeRowId(0, rangeSize, 90);
        long firstEnd = CentroidBitmapIndex.encodeRowId(0, rangeSize, rangeSize - 1);
        long lastStart = CentroidBitmapIndex.encodeRowId(2, rangeSize, 0);
        long last = CentroidBitmapIndex.encodeRowId(2, rangeSize, 90_000);
        Map<Integer, GlobalIndexIOMeta> bitmaps = new HashMap<>();
        bitmaps.put(
                dataField.id(),
                writeData(
                        Arrays.asList(
                                Pair.of(str("red"), first),
                                Pair.of(str("red"), firstEnd),
                                Pair.of(str("red"), lastStart),
                                Pair.of(str("red"), last))));
        try (BitmapGlobalIndexWriter writer =
                new BitmapGlobalIndexer(state, new Options()).createWriter(fileWriter)) {
            writer.write(1, first);
            writer.write(1, firstEnd);
            writer.write(null, lastStart);
            writer.write(null, last);
            ResultEntry result = writer.finish().get(0);
            Path path = new Path(result.filePath());
            bitmaps.put(
                    state.id(),
                    new GlobalIndexIOMeta(
                            path, fileIO.getFileSize(path), result.rowCount(), result.meta()));
        }
        PredicateBuilder builder = new PredicateBuilder(fields);
        Predicate predicate =
                PredicateBuilder.or(
                        PredicateBuilder.and(builder.equal(0, str("red")), builder.isNull(1)),
                        builder.isNotNull(1));
        AtomicInteger opens = new AtomicInteger();
        GlobalIndexFileReader countingReader =
                file -> {
                    opens.incrementAndGet();
                    return fileReader.getInputStream(file);
                };
        GlobalIndexCache cache = new GlobalIndexCache(1 << 20, 1 << 20);
        IOFunction<Integer, RoaringNavigableMap64> filter =
                CentroidBitmapIndex.filter(
                        countingReader, bitmaps, fields, fields, predicate, rangeSize, 3, cache);
        assertThat(opens).hasValue(0);
        RoaringNavigableMap64 matched = filter.apply(2);
        assertThat(matched).containsExactly(0L, 90_000L);
        assertThat(filter.apply(0)).containsExactly(90L, rangeSize - 1);
        assertThat(filter.apply(1)).isEmpty();
        matched.clear();
        assertThat(filter.apply(2)).containsExactly(0L, 90_000L);
        assertThat(opens).hasValue(2);

        IOFunction<Integer, RoaringNavigableMap64> nextScan =
                CentroidBitmapIndex.filter(
                        countingReader, bitmaps, fields, fields, predicate, rangeSize, 3, cache);
        assertThat(nextScan.apply(2)).containsExactly(0L, 90_000L);
        assertThat(opens).hasValue(2);
    }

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
        globalIndexer = new BitmapGlobalIndexer(dataField, new Options());
    }

    @Test
    void testCacheAcrossScansDoesNotExposeMutableBitmaps() throws Exception {
        disableFallbackScan();
        GlobalIndexIOMeta meta =
                writeData(
                        Arrays.asList(
                                Pair.of(str("A"), 0L), Pair.of(null, 1L), Pair.of(str("B"), 2L)));
        CountingGlobalIndexFileReader files = new CountingGlobalIndexFileReader();
        GlobalIndexCache cache = new GlobalIndexCache(1 << 20, 1 << 20);
        for (int scan = 0; scan < 2; scan++) {
            try (GlobalIndexReader reader =
                    globalIndexer.createReader(
                            files,
                            Collections.singletonList(meta),
                            3,
                            null,
                            newDirectExecutorService(),
                            cache)) {
                Optional<GlobalIndexResult> result = reader.visitEqual(fieldRef, str("A")).join();
                assertRows(result, 0L);
                result.get().results().clear();
                assertRows(reader.visitIsNull(fieldRef).join(), 1L);
                assertRows(reader.visitNotEqual(fieldRef, str("A")).join(), 2L);
            }
        }
        assertThat(files.openCount()).isOne();
        assertThat(cache.metadata().retainedBytes()).isPositive();
        assertThat(cache.content().retainedBytes()).isPositive();
    }

    @Test
    void testShardedCacheKeepsRowIdsRelativeToEachFile() throws Exception {
        GlobalIndexIOMeta meta = writeData(Collections.singletonList(Pair.of(str("A"), 0L)));
        CountingGlobalIndexFileReader files = new CountingGlobalIndexFileReader();
        GlobalIndexCache cache = new GlobalIndexCache(1 << 20, 1 << 20);
        for (long offset : new long[] {10L, 20L}) {
            try (GlobalIndexReader reader =
                    globalIndexer.createShardedReader(
                            files,
                            Collections.singletonMap(
                                    new Range(offset, offset), Collections.singletonList(meta)),
                            newDirectExecutorService(),
                            cache)) {
                assertRows(reader.visitEqual(fieldRef, str("A")).join(), offset);
            }
        }
        assertThat(files.openCount()).isOne();
    }

    @Test
    void testCacheAccountsForSparseBitmapContainers() throws Exception {
        List<Pair<BinaryString, Long>> rows = new ArrayList<>();
        for (long i = 0; i < 256; i++) {
            rows.add(Pair.of(str("dense"), i + 1));
            // One array container per value, despite having the same number of hits.
            rows.add(Pair.of(str("sparse"), i << 16));
        }
        GlobalIndexIOMeta meta = writeData(rows);
        GlobalIndexCache cache = new GlobalIndexCache(4096, 8192);
        AtomicInteger reads = new AtomicInteger();
        for (int scan = 0; scan < 2; scan++) {
            try (GlobalIndexReader reader =
                    globalIndexer.createReader(
                            countingReader(reads),
                            Collections.singletonList(meta),
                            1L << 24,
                            null,
                            newDirectExecutorService(),
                            cache)) {
                for (String tag : Arrays.asList("dense", "sparse")) {
                    assertThat(reader.visitEqual(fieldRef, str(tag)).join().get().results())
                            .hasSize(256);
                }
            }
            // Only the sparse posting exceeds the budget and needs a second read.
            assertThat(reads.getAndSet(0)).isEqualTo(scan == 0 ? 5 : 1);
        }
    }

    @Test
    public void testEqualityFamilyPredicates() throws Exception {
        disableFallbackScan();
        GlobalIndexIOMeta meta =
                writeData(
                        Arrays.asList(
                                Pair.of(str("A"), 0L),
                                Pair.of(str("B"), 1L),
                                Pair.of(null, 2L),
                                Pair.of(str("B"), 3L),
                                Pair.of(str("C"), 4L),
                                Pair.of(str("A"), 5L)));

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        6,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitEqual(fieldRef, str("A")).join(), 0L, 5L);
            assertRows(reader.visitEqual(fieldRef, null).join());
            assertRows(reader.visitEqual(fieldRef, str("missing")).join());
            assertRows(
                    reader.visitIn(fieldRef, Arrays.asList(str("B"), str("C"))).join(), 1L, 3L, 4L);
            assertRows(reader.visitIn(fieldRef, Arrays.asList(str("A"), null)).join(), 0L, 5L);
            assertRows(reader.visitStartsWith(fieldRef, str("A")).join(), 0L, 5L);
            assertRows(reader.visitStartsWith(fieldRef, str("")).join(), 0L, 1L, 3L, 4L, 5L);
            assertRows(reader.visitLike(fieldRef, str("A")).join(), 0L, 5L);
            assertRows(reader.visitLike(fieldRef, str("A%")).join(), 0L, 5L);
            assertRows(reader.visitNotEqual(fieldRef, str("A")).join(), 1L, 3L, 4L);
            assertRows(reader.visitNotEqual(fieldRef, null).join());
            assertRows(
                    reader.visitNotIn(fieldRef, Arrays.asList(str("B"), str("C"))).join(), 0L, 5L);
            assertRows(reader.visitNotIn(fieldRef, Arrays.asList(str("B"), null)).join());
            assertRows(reader.visitIsNull(fieldRef).join(), 2L);
            assertRows(reader.visitIsNotNull(fieldRef).join(), 0L, 1L, 3L, 4L, 5L);

            assertThat(reader.visitLessThan(fieldRef, str("B")).join()).isEmpty();
            assertThat(reader.visitBetween(fieldRef, str("A"), str("C")).join()).isEmpty();
            assertThat(reader.visitEndsWith(fieldRef, str("A")).join()).isEmpty();
            assertThat(reader.visitContains(fieldRef, str("A")).join()).isEmpty();
            assertThat(reader.visitLike(fieldRef, str("%A")).join()).isEmpty();
        }
    }

    @Test
    public void testTotalRowCountComplementAvoidsOpeningAllBitmapFiles() throws Exception {
        List<GlobalIndexIOMeta> written = new ArrayList<>();
        written.add(writeData(Collections.singletonList(Pair.of(null, 0L))));
        written.add(writeData(Collections.singletonList(Pair.of(str("A"), 1L))));
        written.add(writeData(Collections.singletonList(Pair.of(str("M"), 2L))));
        written.add(writeData(Collections.singletonList(Pair.of(str("Z"), 3L))));

        CountingGlobalIndexFileReader countingReader = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingReader, written, 4, null, newDirectExecutorService())) {
            assertRows(reader.visitNotEqual(fieldRef, null).join());
            assertRows(reader.visitNotIn(fieldRef, Arrays.asList(str("M"), null)).join());
            assertThat(countingReader.openCount()).isZero();

            assertRows(reader.visitNotEqual(fieldRef, str("M")).join(), 1L, 3L);
            assertThat(countingReader.openCount()).isEqualTo(2);

            assertRows(reader.visitNotIn(fieldRef, Arrays.asList(str("M"), str("Z"))).join(), 1L);
            assertThat(countingReader.openCount()).isEqualTo(3);

            assertRows(reader.visitIsNotNull(fieldRef).join(), 1L, 2L, 3L);
            assertThat(countingReader.openCount()).isEqualTo(3);
        }
    }

    @Test
    public void testComplementsEmptyRowDomain() throws Exception {
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader, Collections.emptyList(), 0, null, newDirectExecutorService())) {
            assertRows(reader.visitIsNotNull(fieldRef).join());
            assertRows(reader.visitNotEqual(fieldRef, str("A")).join());
            assertRows(reader.visitNotIn(fieldRef, Collections.singletonList(str("A"))).join());
        }
    }

    @Test
    public void testFlushesCompletedBitmapBeforeFinish() throws Exception {
        AtomicReference<ByteArrayPositionOutputStream> output = new AtomicReference<>();
        GlobalIndexFileWriter streamingFileWriter =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return "memory://test/" + prefix + ".index";
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath) {
                        ByteArrayPositionOutputStream stream = new ByteArrayPositionOutputStream();
                        output.set(stream);
                        return stream;
                    }
                };
        GlobalIndexSingleColumnWriter writer = globalIndexer.createWriter(streamingFileWriter);

        writer.write(str("A"), 0);
        writer.write(str("B"), 1);

        assertThat(output.get()).isNotNull();
        assertThat(output.get().getPos()).isPositive();
        writer.finish();
    }

    @Test
    public void testClosesWriterAfterWriteFailure() throws Exception {
        AtomicReference<ByteArrayPositionOutputStream> output = new AtomicReference<>();
        GlobalIndexFileWriter streamingFileWriter =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return "memory://test/" + prefix + ".index";
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath) {
                        ByteArrayPositionOutputStream stream = new ByteArrayPositionOutputStream();
                        output.set(stream);
                        return stream;
                    }
                };
        GlobalIndexSingleColumnWriter writer = globalIndexer.createWriter(streamingFileWriter);
        writer.write(str("A"), 0);
        writer.write(str("B"), 1);

        assertThatThrownBy(() -> writer.write(str("A"), 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(writer).isInstanceOf(AutoCloseable.class);
        ((AutoCloseable) writer).close();

        assertThat(output.get().closed).isTrue();
    }

    @Test
    public void testRejectsUnsortedKeys() throws Exception {
        GlobalIndexSingleColumnWriter writer = globalIndexer.createWriter(fileWriter);
        writer.write(str("B"), 0);

        assertThatThrownBy(() -> writer.write(str("A"), 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("monotonically increasing");
    }

    @Test
    public void testLogicalOrderForNumericKeys() throws Exception {
        DataField intField = new DataField(2, "number", DataTypes.INT());
        FieldRef intFieldRef = new FieldRef(2, "number", DataTypes.INT());
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(1));
        BitmapGlobalIndexer intIndexer = new BitmapGlobalIndexer(intField, options);
        GlobalIndexSingleColumnWriter writer = intIndexer.createWriter(fileWriter);
        int[] keys = {-1000, -256, -1, 0, 1, 255, 256, 1000};
        for (int i = 0; i < keys.length; i++) {
            writer.write(keys[i], i);
        }
        writer.write(null, keys.length);
        ResultEntry result = writer.finish().get(0);
        Path filePath = new Path(result.filePath());
        GlobalIndexIOMeta meta =
                new GlobalIndexIOMeta(filePath, fileIO.getFileSize(filePath), result.meta());

        try (GlobalIndexReader reader =
                intIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        keys.length + 1,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitEqual(intFieldRef, 0).join(), 3L);
            assertRows(reader.visitLessThan(intFieldRef, -256).join(), 0L);
            assertRows(reader.visitLessOrEqual(intFieldRef, -256).join(), 0L, 1L);
            assertRows(reader.visitGreaterThan(intFieldRef, 255).join(), 6L, 7L);
            assertRows(reader.visitGreaterOrEqual(intFieldRef, 255).join(), 5L, 6L, 7L);
            assertRows(reader.visitBetween(intFieldRef, -256, 255).join(), 1L, 2L, 3L, 4L, 5L);
            assertRows(
                    reader.visitRange(intFieldRef, -256, 255, false, true).join(), 2L, 3L, 4L, 5L);
            assertRows(
                    reader.visitRange(intFieldRef, -256, 255, true, false).join(), 1L, 2L, 3L, 4L);
            assertRows(reader.visitRange(intFieldRef, -256, 255, false, false).join(), 2L, 3L, 4L);
            assertRows(reader.visitRange(intFieldRef, -256, -256, false, true).join());
            assertRows(reader.visitBetween(intFieldRef, -255, 254).join(), 2L, 3L, 4L);
            assertRows(
                    reader.visitBetween(intFieldRef, -2000, 2000).join(),
                    0L,
                    1L,
                    2L,
                    3L,
                    4L,
                    5L,
                    6L,
                    7L);
            assertRows(reader.visitBetween(intFieldRef, 2, 254).join());
            assertRows(reader.visitBetween(intFieldRef, 1001, 2000).join());
            assertRows(reader.visitBetween(intFieldRef, -2000, -1001).join());
            assertRows(reader.visitBetween(intFieldRef, 1, -1).join());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "lz4", "zstd", "lzo"})
    public void testRangeLookupSkipsUnrelatedDictionaryBlocks(String compression) throws Exception {
        Options options = new Options();
        options.set(BitmapGlobalIndexOptions.BITMAP_INDEX_COMPRESSION, compression);
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(256));
        globalIndexer = new BitmapGlobalIndexer(dataField, options);
        List<Pair<BinaryString, Long>> rows = new ArrayList<>();
        for (int i = 0; i < 2000; i++) {
            rows.add(Pair.of(str(String.format("key-%04d", i)), (long) i));
        }
        GlobalIndexIOMeta meta = writeData(rows);
        CountingGlobalIndexFileReader countingReader = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingReader,
                        Collections.singletonList(meta),
                        rows.size(),
                        null,
                        newDirectExecutorService())) {
            assertRows(
                    reader.visitBetween(fieldRef, str("key-0998"), str("key-1002")).join(),
                    998L,
                    999L,
                    1000L,
                    1001L,
                    1002L);
            assertThat(countingReader.seekCount())
                    .as("footer, index, boundary dictionary blocks and matching bitmaps")
                    .isLessThanOrEqualTo(12);
        }
    }

    @Test
    public void testFallbackScanPredicates() throws Exception {
        GlobalIndexIOMeta meta =
                writeData(
                        Arrays.asList(
                                Pair.of(str("alpha"), 0L),
                                Pair.of(str("beta"), 1L),
                                Pair.of(str("alphabet"), 2L),
                                Pair.of(str("delta"), 3L),
                                Pair.of(null, 4L)));

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        5,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitEndsWith(fieldRef, str("ta")).join(), 1L, 3L);
            assertRows(reader.visitContains(fieldRef, str("ph")).join(), 0L, 2L);
            assertRows(reader.visitLike(fieldRef, str("%ha%")).join(), 0L, 2L);
            assertRows(reader.visitLessThan(fieldRef, str("delta")).join(), 0L, 1L, 2L);
            assertRows(reader.visitLessOrEqual(fieldRef, str("beta")).join(), 0L, 1L, 2L);
            assertRows(reader.visitGreaterThan(fieldRef, str("beta")).join(), 3L);
            assertRows(reader.visitGreaterOrEqual(fieldRef, str("beta")).join(), 1L, 3L);
            assertRows(reader.visitBetween(fieldRef, str("beta"), str("delta")).join(), 1L, 3L);
        }
    }

    @Test
    public void testCompressedDictionaryBlocks() throws Exception {
        Options compressedOptions = new Options();
        compressedOptions.set(BitmapGlobalIndexOptions.BITMAP_INDEX_COMPRESSION, "lz4");
        compressedOptions.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                org.apache.paimon.options.MemorySize.ofKibiBytes(256));
        globalIndexer = new BitmapGlobalIndexer(dataField, compressedOptions);

        List<Pair<BinaryString, Long>> rows = new ArrayList<>();
        String prefix =
                "very-long-common-prefix-for-bitmap-dictionary-compression-"
                        + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-";
        for (int i = 0; i < 300; i++) {
            rows.add(Pair.of(str(String.format("%s%05d", prefix, i)), (long) i));
        }
        GlobalIndexIOMeta compressed = writeData(rows);

        Options plainOptions = new Options();
        plainOptions.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                org.apache.paimon.options.MemorySize.ofKibiBytes(256));
        globalIndexer = new BitmapGlobalIndexer(dataField, plainOptions);
        GlobalIndexIOMeta plain = writeData(rows);

        assertThat(compressed.fileSize()).isLessThan(plain.fileSize());

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(compressed),
                        300,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitEqual(fieldRef, str(prefix + "00123")).join(), 123L);
            assertRows(
                    reader.visitStartsWith(fieldRef, str(prefix + "0012")).join(),
                    120L,
                    121L,
                    122L,
                    123L,
                    124L,
                    125L,
                    126L,
                    127L,
                    128L,
                    129L);
        }
    }

    @Test
    public void testFallbackScanDisabledByBudget() throws Exception {
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(1));
        globalIndexer = new BitmapGlobalIndexer(dataField, options);

        GlobalIndexIOMeta meta =
                writeData(Arrays.asList(Pair.of(str("alpha"), 0L), Pair.of(str("beta"), 1L)));

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        2,
                        null,
                        newDirectExecutorService())) {
            assertThat(reader.visitEndsWith(fieldRef, str("ta")).join()).isEmpty();
            assertThat(reader.visitContains(fieldRef, str("ph")).join()).isEmpty();
            assertThat(reader.visitLike(fieldRef, str("%ha%")).join()).isEmpty();
            assertThat(reader.visitLessThan(fieldRef, str("beta")).join()).isEmpty();
            assertRows(reader.visitEqual(fieldRef, str("beta")).join(), 1L);
        }
    }

    @Test
    public void testMultiFileComplementsUsePerFileOwnedRows() throws Exception {
        GlobalIndexIOMeta first =
                writeData(
                        Arrays.asList(
                                Pair.of(str("A"), 0L), Pair.of(str("B"), 1L), Pair.of(null, 2L)));
        GlobalIndexIOMeta second =
                writeData(
                        Arrays.asList(
                                Pair.of(str("B"), 3L),
                                Pair.of(str("C"), 4L),
                                Pair.of(str("A"), 5L)));

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Arrays.asList(first, second),
                        6,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitEqual(fieldRef, str("B")).join(), 1L, 3L);
            assertRows(reader.visitNotEqual(fieldRef, str("A")).join(), 1L, 3L, 4L);
            assertRows(
                    reader.visitNotIn(fieldRef, Collections.singletonList(str("B"))).join(),
                    0L,
                    4L,
                    5L);
            assertRows(reader.visitIsNotNull(fieldRef).join(), 0L, 1L, 3L, 4L, 5L);
        }
    }

    @Test
    public void testManifestMetaPrunesFilesBeforeLookup() throws Exception {
        GlobalIndexIOMeta first =
                writeData(Arrays.asList(Pair.of(str("A"), 0L), Pair.of(str("B"), 1L)));
        GlobalIndexIOMeta second =
                writeData(Arrays.asList(Pair.of(str("Y"), 2L), Pair.of(str("Z"), 3L)));

        CountingGlobalIndexFileReader countingFileReader = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingFileReader,
                        Arrays.asList(first, second),
                        4,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitEqual(fieldRef, str("Z")).join(), 3L);

            assertThat(countingFileReader.openCount())
                    .as("manifest min/max should skip the first index file")
                    .isEqualTo(1);

            assertRows(reader.visitStartsWith(fieldRef, str("Z")).join(), 3L);
            assertThat(countingFileReader.openCount())
                    .as("manifest prefix range should also skip the first index file")
                    .isEqualTo(1);

            assertRows(reader.visitNotEqual(fieldRef, null).join());
            assertThat(countingFileReader.openCount())
                    .as("null complement should not open extra index files")
                    .isEqualTo(1);
        }
    }

    @Test
    public void testFallbackBudgetUsesSelectedFiles() throws Exception {
        GlobalIndexIOMeta first =
                writeData(Arrays.asList(Pair.of(str("A"), 0L), Pair.of(str("B"), 1L)));
        GlobalIndexIOMeta second =
                writeData(Arrays.asList(Pair.of(str("Y"), 2L), Pair.of(str("Z"), 3L)));

        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(second.fileSize()));
        globalIndexer = new BitmapGlobalIndexer(dataField, options);

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Arrays.asList(first, second),
                        4,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitGreaterOrEqual(fieldRef, str("Y")).join(), 2L, 3L);
            assertThat(reader.visitContains(fieldRef, str("Z")).join()).isEmpty();
        }
    }

    @Test
    void testShardedFallbackBudgetIsCheckedBeforeOpeningAnyFiles() throws Exception {
        GlobalIndexIOMeta first = writeData(Collections.singletonList(Pair.of(str("Alpha"), 0L)));
        GlobalIndexIOMeta second = writeData(Collections.singletonList(Pair.of(str("Delta"), 0L)));
        Map<Range, List<GlobalIndexIOMeta>> shards = new HashMap<>();
        shards.put(new Range(0, 0), Collections.singletonList(first));
        shards.put(new Range(1L << 32, 1L << 32), Collections.singletonList(second));
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                MemorySize.ofBytes(Math.max(first.fileSize(), second.fileSize())));
        CountingGlobalIndexFileReader counting = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                new BitmapGlobalIndexer(dataField, options)
                        .createShardedReader(counting, shards, newDirectExecutorService())) {
            assertThat(reader.visitContains(fieldRef, str("a")).join()).isEmpty();
            assertThat(reader.visitLike(fieldRef, str("%a%")).join()).isEmpty();
            assertThat(reader.visitRange(fieldRef, str("Alpha"), str("Delta"), true, true).join())
                    .isEmpty();
            assertThat(counting.openCount()).isZero();
            assertRows(
                    reader.visitRange(fieldRef, str("Alpha"), str("Delta"), true, false).join(),
                    0L);
            assertThat(counting.openCount()).isEqualTo(1);
            assertRows(reader.visitEqual(fieldRef, str("Alpha")).join(), 0L);
            assertRows(reader.visitGreaterOrEqual(fieldRef, str("D")).join(), 1L << 32);
            assertThat(counting.openCount()).isEqualTo(2);
        }
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                MemorySize.ofBytes(first.fileSize() + second.fileSize()));
        try (GlobalIndexReader reader =
                new BitmapGlobalIndexer(dataField, options)
                        .createShardedReader(fileReader, shards, newDirectExecutorService())) {
            assertRows(reader.visitContains(fieldRef, str("a")).join(), 0L, 1L << 32);
        }
    }

    @Test
    void testContainsPrunesShardsWithSiblingCandidatesBeforeCheckingBudget() throws Exception {
        Map<Range, List<GlobalIndexIOMeta>> shards = new HashMap<>();
        long budget = 0;
        for (int i = 0; i < 10; i++) {
            GlobalIndexIOMeta file =
                    writeData(Arrays.asList(Pair.of(str("Alpha"), 0L), Pair.of(str("Beta"), 1L)));
            shards.put(new Range(i * 10L, i * 10L + 1), Collections.singletonList(file));
            budget = Math.max(budget, file.fileSize());
        }
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                MemorySize.ofBytes(budget));
        CountingGlobalIndexFileReader counting = new CountingGlobalIndexFileReader();
        GlobalIndexReader bitmap =
                new BitmapGlobalIndexer(dataField, options)
                        .createShardedReader(counting, shards, newDirectExecutorService());
        GlobalIndexReader sibling = mock(GlobalIndexReader.class);
        when(sibling.visitEqual(any(), eq(1)))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.fromRange(new Range(91, 91)))));
        RowType rowType = RowType.of(new DataField(0, "id", DataTypes.INT()), dataField);
        PredicateBuilder builder = new PredicateBuilder(rowType);
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(
                        rowType, id -> Collections.singletonList(id == 0 ? sibling : bitmap))) {
            Predicate filter =
                    PredicateBuilder.and(
                            builder.equal(0, 1),
                            builder.contains(1, str("a")),
                            builder.contains(1, str("et")));
            assertRows(
                    evaluator
                            .evaluateWithContributingFields(filter)
                            .map(GlobalIndexEvaluator.Evaluation::result),
                    91L);
            assertThat(counting.openCount()).isEqualTo(1);
        }
    }

    @Test
    void testShardedLookupDeclinesWhenAnyFileDeclines() throws Exception {
        BinaryString key = str("match");
        GlobalIndexIOMeta first = writeData(Collections.singletonList(Pair.of(key, 0L)));
        GlobalIndexIOMeta second = writeData(Collections.singletonList(Pair.of(key, 0L)));
        Map<Range, List<GlobalIndexIOMeta>> shards = new HashMap<>();
        shards.put(new Range(0, 0), Collections.singletonList(first));
        shards.put(new Range(10, 10), Collections.singletonList(second));
        BitmapIndexReader unsupported = mock(BitmapIndexReader.class);
        when(unsupported.visitEqual(key)).thenReturn(Optional.empty());
        try (LazyFilteredBitmapReader reader =
                new LazyFilteredBitmapReader(
                        fileReader,
                        shards,
                        KeySerializer.create(dataType),
                        Long.MAX_VALUE,
                        newDirectExecutorService(),
                        null) {
                    @Override
                    protected BitmapIndexReader openReader(GlobalIndexIOMeta meta) {
                        return meta.filePath().equals(second.filePath())
                                ? unsupported
                                : super.openReader(meta);
                    }
                }) {
            assertThat(reader.visitEqual(fieldRef, key).join()).isEmpty();
        }
    }

    @Test
    void testShardedNotNullMergesDenseRangesFromMetadata() throws Exception {
        Map<Range, List<GlobalIndexIOMeta>> shards = new HashMap<>();
        byte[] key = str("value").toBytes();
        byte[] metadata = new SortedIndexFileMeta(key, key, false).serialize();
        for (int shard = 0; shard < 1000; shard++) {
            long start = shard * 100_000L;
            shards.put(
                    new Range(start, start + 99_999),
                    Collections.singletonList(
                            new GlobalIndexIOMeta(new Path("bitmap-" + shard), 1, metadata)));
        }
        try (GlobalIndexReader reader =
                globalIndexer.createShardedReader(
                        file -> {
                            throw new AssertionError(
                                    "Unexpected bitmap file open: " + file.filePath());
                        },
                        shards,
                        newDirectExecutorService())) {
            assertThat(reader.visitIsNotNull(fieldRef).join().get().results().toRangeList())
                    .containsExactly(new Range(0, 99_999_999));
        }
    }

    @Test
    void testShardedComplementPreservesGapsAndOverlappingCoverage() throws Exception {
        GlobalIndexIOMeta first =
                writeData(Arrays.asList(Pair.of(null, 1L), Pair.of(str("A"), 0L)));
        GlobalIndexIOMeta second = writeData(Collections.singletonList(Pair.of(str("B"), 0L)));
        Map<Range, List<GlobalIndexIOMeta>> shards = new HashMap<>();
        shards.put(new Range(5, 6), Collections.singletonList(first));
        shards.put(new Range(10, 10), Collections.singletonList(second));
        try (GlobalIndexReader reader =
                globalIndexer.createShardedReader(fileReader, shards, newDirectExecutorService())) {
            assertRows(reader.visitIsNotNull(fieldRef).join(), 5L, 10L);
            assertRows(reader.visitNotEqual(fieldRef, str("B")).join(), 5L);
        }
        shards.put(new Range(6, 6), Collections.singletonList(second));
        try (GlobalIndexReader reader =
                globalIndexer.createShardedReader(fileReader, shards, newDirectExecutorService())) {
            assertRows(reader.visitIsNotNull(fieldRef).join(), 5L, 6L, 10L);
            assertRows(reader.visitEqual(fieldRef, str("B")).join(), 6L, 10L);
            assertRows(
                    reader.visitNotIn(fieldRef, Collections.singletonList(str("A"))).join(),
                    6L,
                    10L);
        }
    }

    @Test
    public void testStartsWithAcrossDictionaryBlockBoundary() throws Exception {
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(32));
        globalIndexer = new BitmapGlobalIndexer(dataField, options);

        GlobalIndexIOMeta meta =
                writeData(
                        Arrays.asList(
                                Pair.of(str("tag"), 1L),
                                Pair.of(str("tag-000"), 2L),
                                Pair.of(str("tag-001"), 3L),
                                Pair.of(str("tag."), 4L),
                                Pair.of(str("zzz"), 5L)));

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        6,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitStartsWith(fieldRef, str("tag-")).join(), 2L, 3L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testShortInUsesOneDictionaryWithoutAdmission(boolean negated) throws Exception {
        GlobalIndexIOMeta meta =
                writeData(
                        Arrays.asList(
                                Pair.of(str("a"), 0L),
                                Pair.of(str("b"), 1L),
                                Pair.of(str("c"), 2L),
                                Pair.of(str("d"), 3L),
                                Pair.of(null, 4L)));
        RowType rowType = RowType.of(dataField);
        PredicateBuilder builder = new PredicateBuilder(rowType);
        // PredicateBuilder expands short IN lists into individual comparisons.
        List<Object> keys = Arrays.asList(str("c"), str("a"), str("b"));
        Predicate predicate = negated ? builder.notIn(0, keys) : builder.in(0, keys);
        AtomicInteger reads = new AtomicInteger();
        GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingReader(reads),
                        Collections.singletonList(meta),
                        5,
                        null,
                        newDirectExecutorService(),
                        new GlobalIndexCache(4096, 0));
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, ignored -> Collections.singletonList(reader))) {
            assertRows(
                    evaluator.evaluate(predicate),
                    negated ? new Long[] {3L} : new Long[] {0L, 1L, 2L});
            // Footer, directory, dictionary, three postings and optionally the null bitmap.
            assertThat(reads.getAndSet(0)).isEqualTo(negated ? 7 : 6);

            // Flattening a surrounding AND or OR must not split the lookup back into singletons.
            Predicate mixed =
                    negated
                            ? PredicateBuilder.and(predicate, builder.equal(0, str("d")))
                            : PredicateBuilder.or(predicate, builder.isNull(0));
            assertRows(
                    evaluator.evaluate(mixed),
                    negated ? new Long[] {3L} : new Long[] {0L, 1L, 2L, 4L});
            assertThat(reads.get()).isEqualTo(negated ? 7 : 5);
        }
    }

    @Test
    void testContainsAllWithOnlySpanningKeys() throws Exception {
        GlobalIndexIOMeta left =
                writeData(Arrays.asList(Pair.of(str("a"), 0L), Pair.of(str("b"), 1L)));
        GlobalIndexIOMeta right =
                writeData(Arrays.asList(Pair.of(str("a"), 1L), Pair.of(str("b"), 0L)));
        AtomicInteger reads = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader reader =
                new MultiValueBitmapIndexReader(
                        countingReader(reads),
                        Arrays.asList(left, right),
                        KeySerializer.create(dataType),
                        2,
                        executor,
                        null)) {
            assertRows(
                    reader.visitArrayContainsAll(
                                    fieldRef, Arrays.asList(str("a"), str("b"), str("a")))
                            .join(),
                    0L,
                    1L);
            assertThat(reads.get()).isEqualTo(10);
            // Both files cover "aa" in their key range, but neither contains a posting for it.
            assertRows(
                    reader.visitArrayContainsAll(fieldRef, Arrays.asList(str("a"), str("aa")))
                            .join());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testContainsAllUnionsPostingsForAKeySpanningFiles() throws Exception {
        GlobalIndexIOMeta left =
                writeData(Arrays.asList(Pair.of(str("a"), 0L), Pair.of(str("b"), 1L)));
        GlobalIndexIOMeta right =
                writeData(Arrays.asList(Pair.of(str("b"), 0L), Pair.of(str("c"), 1L)));
        AtomicInteger reads = new AtomicInteger();
        try (GlobalIndexReader reader =
                new MultiValueBitmapIndexReader(
                        countingReader(reads),
                        Arrays.asList(left, right),
                        KeySerializer.create(dataType),
                        2,
                        newDirectExecutorService(),
                        new GlobalIndexCache(4096, 0))) {
            assertRows(
                    reader.visitArrayContainsAll(fieldRef, Arrays.asList(str("a"), str("b")))
                            .join(),
                    0L);
            // Two footers, two directories, two dictionaries and three postings.
            assertThat(reads.getAndSet(0)).isEqualTo(9);
            assertRows(
                    reader.visitArrayContainsAll(fieldRef, Arrays.asList(str("b"), str("c")))
                            .join(),
                    1L);
            assertThat(reads.getAndSet(0)).isEqualTo(5);
            assertRows(
                    reader.visitArrayContainsAll(fieldRef, Arrays.asList(str("a"), str("c")))
                            .join());
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void testMultiKeyPredicatesReadOneDictionaryOnceWithoutAdmission(long contentBytes)
            throws Exception {
        GlobalIndexIOMeta meta =
                writeData(
                        Arrays.asList(
                                Pair.of(str("a"), 0L),
                                Pair.of(str("b"), 1L),
                                Pair.of(str("c"), 2L)));
        AtomicInteger reads = new AtomicInteger();
        GlobalIndexFileReader counting = countingReader(reads);
        GlobalIndexCache cache = new GlobalIndexCache(1 << 20, contentBytes);
        List<Object> keys = Arrays.asList(str("c"), str("a"), str("a"), str("b"));
        List<GlobalIndexIOMeta> files = Collections.singletonList(meta);
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        counting, files, 3, null, newDirectExecutorService(), cache)) {
            assertRows(reader.visitIn(fieldRef, keys).join(), 0L, 1L, 2L);
            // Footer, directory, one dictionary and three distinct postings.
            assertThat(reads.getAndSet(0)).isEqualTo(6);
            assertRows(reader.visitNotIn(fieldRef, keys).join());
            assertThat(reads.getAndSet(0)).isEqualTo(4);
        }

        // Multivalue uses the same dictionary and posting format.
        try (GlobalIndexReader reader =
                new MultiValueBitmapIndexReader(
                        counting,
                        files,
                        KeySerializer.create(dataType),
                        3,
                        newDirectExecutorService(),
                        cache)) {
            assertRows(reader.visitArraysOverlap(fieldRef, keys).join(), 0L, 1L, 2L);
            assertThat(reads.getAndSet(0)).isEqualTo(4);
            assertRows(
                    reader.visitArrayContainsAll(fieldRef, Arrays.asList(str("a"), str("b")))
                            .join());
            assertThat(reads.get()).isEqualTo(3);
        }
        assertThat(cache.content().retainedBytes()).isZero();
    }

    @Test
    public void testStartsWithReadsOnlyMatchingDictionaryBlocks() throws Exception {
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(32));
        globalIndexer = new BitmapGlobalIndexer(dataField, options);

        List<Pair<BinaryString, Long>> rows = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            rows.add(Pair.of(str(String.format("other-%03d", i)), (long) i));
        }
        for (int i = 0; i < 3; i++) {
            rows.add(Pair.of(str(String.format("tag-match-%03d", i)), 100L + i));
        }
        for (int i = 0; i < 50; i++) {
            rows.add(Pair.of(str(String.format("zzz-%03d", i)), 200L + i));
        }
        GlobalIndexIOMeta meta = writeData(rows);

        CountingGlobalIndexFileReader countingFileReader = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingFileReader,
                        Collections.singletonList(meta),
                        250,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitStartsWith(fieldRef, str("tag-match")).join(), 100L, 101L, 102L);

            assertThat(countingFileReader.seekCount())
                    .as("footer, index, matching dictionary blocks and bitmaps")
                    .isLessThanOrEqualTo(9);
        }
    }

    @Test
    public void testEqualDoesNotReadAllDictionaryBlocks() throws Exception {
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(32));
        globalIndexer = new BitmapGlobalIndexer(dataField, options);

        List<Pair<BinaryString, Long>> rows = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            rows.add(Pair.of(str(String.format("tag-%03d", i)), (long) i));
        }
        GlobalIndexIOMeta meta = writeData(rows);

        CountingGlobalIndexFileReader countingFileReader = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingFileReader,
                        Collections.singletonList(meta),
                        100,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitEqual(fieldRef, str("tag-050")).join(), 50L);

            assertThat(countingFileReader.seekCount())
                    .as("footer, index, one dictionary block and one bitmap")
                    .isLessThanOrEqualTo(4);
        }
    }

    @Test
    public void testNullChecksDoNotReadDictionary() throws Exception {
        GlobalIndexIOMeta meta =
                writeData(
                        Arrays.asList(
                                Pair.of(str("A"), 0L), Pair.of(str("B"), 1L), Pair.of(null, 2L)));

        CountingGlobalIndexFileReader countingFileReader = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingFileReader,
                        Collections.singletonList(meta),
                        3,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitIsNull(fieldRef).join(), 2L);

            assertThat(countingFileReader.seekCount())
                    .as("footer and null bitmap")
                    .isLessThanOrEqualTo(2);
        }
    }

    private GlobalIndexFileReader countingReader(AtomicInteger reads) {
        return file ->
                new SeekableInputStreamWrapper(fileReader.getInputStream(file)) {
                    @Override
                    public void seek(long position) throws IOException {
                        reads.incrementAndGet();
                        super.seek(position);
                    }
                };
    }

    private GlobalIndexIOMeta writeData(List<Pair<BinaryString, Long>> data) throws IOException {
        GlobalIndexSingleColumnWriter writer = globalIndexer.createWriter(fileWriter);
        List<Pair<BinaryString, Long>> sortedData = new ArrayList<>(data);
        sortedData.sort(
                (left, right) -> {
                    if (left.getKey() == null) {
                        return right.getKey() == null ? 0 : -1;
                    }
                    return right.getKey() == null ? 1 : left.getKey().compareTo(right.getKey());
                });
        for (Pair<BinaryString, Long> pair : sortedData) {
            writer.write(pair.getKey(), pair.getValue());
        }

        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);
        ResultEntry resultEntry = results.get(0);
        Path filePath = new Path(resultEntry.filePath());
        return new GlobalIndexIOMeta(filePath, fileIO.getFileSize(filePath), resultEntry.meta());
    }

    private static BinaryString str(String value) {
        return BinaryString.fromString(value);
    }

    private void disableFallbackScan() {
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                org.apache.paimon.options.MemorySize.ofBytes(0));
        globalIndexer = new BitmapGlobalIndexer(dataField, options);
    }

    private static void assertRows(Optional<GlobalIndexResult> result, Long... expected) {
        assertThat(result).isPresent();

        Iterator<Long> iterator = result.get().results().iterator();
        List<Long> actual = new ArrayList<>();
        while (iterator.hasNext()) {
            actual.add(iterator.next());
        }
        assertThat(actual).containsExactlyInAnyOrder(expected);
    }

    private class CountingGlobalIndexFileReader implements GlobalIndexFileReader {

        private final AtomicInteger seekCount = new AtomicInteger();
        private final AtomicInteger openCount = new AtomicInteger();

        @Override
        public SeekableInputStream getInputStream(GlobalIndexIOMeta meta) throws IOException {
            openCount.incrementAndGet();
            return new CountingSeekableInputStream(fileReader.getInputStream(meta), seekCount);
        }

        int seekCount() {
            return seekCount.get();
        }

        int openCount() {
            return openCount.get();
        }
    }

    private static class CountingSeekableInputStream extends SeekableInputStreamWrapper {

        private final AtomicInteger seekCount;

        private CountingSeekableInputStream(SeekableInputStream wrapped, AtomicInteger seekCount) {
            super(wrapped);
            this.seekCount = seekCount;
        }

        @Override
        public void seek(long desired) throws IOException {
            if (desired != getPos()) {
                seekCount.incrementAndGet();
            }
            super.seek(desired);
        }
    }

    private static class ByteArrayPositionOutputStream extends PositionOutputStream {

        private final ByteArrayOutputStream output = new ByteArrayOutputStream();
        private boolean closed;

        @Override
        public long getPos() {
            return output.size();
        }

        @Override
        public void write(int b) {
            output.write(b);
        }

        @Override
        public void write(byte[] bytes) throws IOException {
            output.write(bytes);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) {
            output.write(bytes, offset, length);
        }

        @Override
        public void flush() throws IOException {
            output.flush();
        }

        @Override
        public void close() throws IOException {
            closed = true;
            output.close();
        }
    }
}
