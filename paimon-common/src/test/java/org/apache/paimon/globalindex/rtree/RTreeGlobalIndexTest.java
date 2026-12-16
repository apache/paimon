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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.VectoredReadable;
import org.apache.paimon.fs.cache.CachingSeekableInputStream;
import org.apache.paimon.fs.cache.LocalDiskCacheManager;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.UnionGlobalIndexReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.globalindex.sorted.SortedIndexOptions;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.BBoxIntersects;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.sort.hilbert.HilbertIndexer;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.SemaphoredDelegatingExecutor;

import org.apache.paimon.shade.guava30.com.google.common.io.Resources;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.geo.WkbTestUtils.line;
import static org.apache.paimon.geo.WkbTestUtils.point;
import static org.apache.paimon.globalindex.rtree.RTreeTestUtils.writeSorted;
import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Behavioral and corruption tests for a reloadable, bounded-memory XY R-tree index. */
class RTreeGlobalIndexTest {

    private final DataField field = new DataField(7, "geom", DataTypes.GEOMETRY("EPSG:3857"));
    private final FieldRef ref = new FieldRef(0, "geom", field.type());
    @TempDir java.nio.file.Path directory;

    private FileIO io;
    private Path base;
    private GlobalIndexFileWriter output;
    private GlobalIndexFileReader input;

    @BeforeEach
    void setUp() {
        io = LocalFileIO.create();
        base = new Path(directory.toUri());
        output =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return new Path(base, prefix + "-" + UUID.randomUUID() + ".index")
                                .toString();
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath)
                            throws IOException {
                        return io.newOutputStream(new Path(filePath), false);
                    }
                };
        input = file -> io.newInputStream(file.filePath());
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3, 16, 256, 5000})
    void testReloadedMultiFileIndexMatchesIndependentEnvelopeScan(int pageSize) throws Exception {
        RTreeGlobalIndexer indexer = indexer(pageSize, 4);
        List<byte[]> values = new ArrayList<>();
        List<double[]> rectangles = new ArrayList<>();
        List<Long> nulls = new ArrayList<>();
        List<Long> nonNulls = new ArrayList<>();
        Random random = new Random(20261117);
        for (int i = 0; i < 513; i++) {
            double x = random.nextDouble() * 200 - 100;
            double y = random.nextDouble() * 200 - 100;
            double width = random.nextDouble() * 30;
            double height = random.nextDouble() * 30;
            rectangles.add(new double[] {x, y, x + width, y + height});
            if (i % 17 == 0) {
                values.add(null);
                nulls.add((long) i);
            } else {
                nonNulls.add((long) i);
                values.add(i % 19 == 0 ? line() : line(x, y, x + width, y + height));
            }
        }
        List<GlobalIndexIOMeta> files = writeFiles(indexer, values, 37);
        assertThat(files).hasSize(14);
        assertThat(files.stream().mapToLong(GlobalIndexIOMeta::rowCount).sum()).isEqualTo(513);
        try (GlobalIndexReader reader = reader(indexer, files, values.size())) {
            assertRows(reader.visitIsNull(ref), nulls);
            assertRows(reader.visitIsNotNull(ref), nonNulls);
            for (int q = 0; q < 40; q++) {
                double x = random.nextDouble() * 200 - 100;
                double y = random.nextDouble() * 200 - 100;
                double right = x + random.nextDouble() * 100;
                double top = y + random.nextDouble() * 100;
                List<Long> expected = new ArrayList<>();
                for (int i = 0; i < values.size(); i++) {
                    double[] r = rectangles.get(i);
                    if (i % 17 != 0
                            && i % 19 != 0
                            && r[0] <= right
                            && r[2] >= x
                            && r[1] <= top
                            && r[3] >= y) {
                        expected.add((long) i);
                    }
                }
                assertRows(reader.visitBBoxIntersects(ref, x, y, right, top), expected);
            }
            assertThat(reader.visitEqual(ref, point(0, 0)).join()).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4, 5, 8, 9, 17})
    void testPageBoundariesEmptyNullAndDegenerateTrees(int count) throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<byte[]> values = new ArrayList<>();
        List<Long> expected = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            values.add(point(3, i));
            expected.add((long) i);
        }
        try (GlobalIndexReader reader = reader(indexer, write(indexer, values), count)) {
            assertRows(reader.visitBBoxIntersects(ref, 3, 0, 3, count), expected);
            assertRows(
                    reader.visitBBoxIntersects(ref, Math.nextUp(3d), 0, 4, count),
                    Collections.emptyList());
            assertRows(reader.visitIsNull(ref), Collections.emptyList());
        }
        values = Arrays.asList(null, point(Double.NaN, Double.NaN), line());
        try (GlobalIndexReader reader = reader(indexer, write(indexer, values), 3)) {
            assertRows(reader.visitBBoxIntersects(ref, -1, -1, 1, 1), Collections.emptyList());
            assertRows(reader.visitIsNull(ref), Collections.singletonList(0L));
            assertRows(reader.visitIsNotNull(ref), Arrays.asList(1L, 2L));
        }
    }

    @Test
    void testSparseLongRowIdsOffsetsAndCompoundEvaluation() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        long largeId = 1L << 33;
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            writer.write(BoundingBox.of(0, 0, 0, 0), largeId);
            writer.write(null, 8);
            writer.write(BoundingBox.of(1, 1, 1, 1), 3);
            files = metas(writer.finish());
        }
        try (GlobalIndexReader reader = reader(indexer, files, largeId + 1)) {
            assertRows(reader.visitBBoxIntersects(ref, 0, 0, 1, 1), Arrays.asList(3L, largeId));
        }
        List<GlobalIndexIOMeta> first = write(indexer, Arrays.asList(point(0, 0), point(10, 10)));
        List<GlobalIndexIOMeta> second = write(indexer, Arrays.asList(null, point(1, 1)));
        GlobalIndexReader union =
                new UnionGlobalIndexReader(
                        Arrays.asList(
                                new OffsetGlobalIndexReader(reader(indexer, first, 2), 100, 101),
                                new OffsetGlobalIndexReader(reader(indexer, second, 2), 200, 201)));
        RowType rowType = new RowType(Collections.singletonList(field));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, id -> Collections.singletonList(union))) {
            Predicate box = builder.bboxIntersects(0, 0, 0, 1, 1);
            assertThat(evaluator.evaluate(box).get().results().toRangeList())
                    .containsExactly(new Range(100, 100), new Range(201, 201));
            assertThat(
                            evaluator
                                    .evaluate(PredicateBuilder.or(box, builder.isNull(0)))
                                    .get()
                                    .results()
                                    .toRangeList())
                    .containsExactly(new Range(100, 100), new Range(200, 201));
            assertThat(
                            evaluator
                                    .evaluate(PredicateBuilder.and(box, builder.isNotNull(0)))
                                    .get()
                                    .results()
                                    .toRangeList())
                    .containsExactly(new Range(100, 100), new Range(201, 201));
        }
    }

    @Test
    void testLazyPruningCacheAndClosedReader() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 32);
        List<byte[]> points = new ArrayList<>();
        for (int i = 0; i < 128; i++) {
            points.add(point(i, 0));
        }
        List<GlobalIndexIOMeta> files = write(indexer, points);
        AtomicInteger opens = new AtomicInteger();
        GlobalIndexFileReader counted =
                file -> {
                    opens.incrementAndGet();
                    return input.getInputStream(file);
                };
        GlobalIndexReader reader =
                indexer.createReader(counted, files, 128, null, newDirectExecutorService());
        assertThat(opens).hasValue(0);
        assertRows(
                reader.visitBBoxIntersects(ref, 1000, 1000, 2000, 2000), Collections.emptyList());
        assertThat(opens).hasValue(0);
        assertRows(reader.visitBBoxIntersects(ref, 0, 0, 0, 0), Collections.singletonList(0L));
        assertThat(opens).hasValue(1);
        assertRows(reader.visitBBoxIntersects(ref, 0, 0, 0, 0), Collections.singletonList(0L));
        assertThat(opens).hasValue(1);
        reader.close();
        assertThatThrownBy(() -> reader.visitBBoxIntersects(ref, 0, 0, 0, 0).join())
                .hasRootCauseMessage("R-tree reader is closed.");
        try (GlobalIndexReader pruned =
                indexer.createReader(
                        counted,
                        files,
                        128,
                        Collections.singletonList(new Range(200, 300)),
                        newDirectExecutorService())) {
            assertRows(pruned.visitBBoxIntersects(ref, 0, 0, 127, 0), Collections.emptyList());
            assertThat(opens).hasValue(1);
        }
    }

    @Test
    void testClosePreventsQueuedQueryFromOpeningFile() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<GlobalIndexIOMeta> files = write(indexer, Collections.singletonList(point(0, 0)));
        AtomicInteger opens = new AtomicInteger();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch releaseWorker = new CountDownLatch(1);
        executor.submit(
                () -> {
                    releaseWorker.await();
                    return null;
                });
        GlobalIndexFileReader counted =
                file -> {
                    opens.incrementAndGet();
                    return input.getInputStream(file);
                };
        try (GlobalIndexReader reader = indexer.createReader(counted, files, 1, null, executor)) {
            CompletableFuture<Optional<GlobalIndexResult>> result =
                    reader.visitBBoxIntersects(ref, 0, 0, 0, 0);
            reader.close();
            releaseWorker.countDown();

            assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("R-tree reader is closed.");
            assertThat(opens).hasValue(0);
        } finally {
            releaseWorker.countDown();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCompletionCanWaitForAnotherQueryOnTheSameReader(boolean failFirst) throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<GlobalIndexIOMeta> files = write(indexer, Arrays.asList(null, point(0, 0)));
        CountDownLatch releaseRead = new CountDownLatch(1);
        AtomicInteger opens = new AtomicInteger();
        GlobalIndexFileReader gated =
                file -> {
                    if (!awaitUninterruptibly(releaseRead, 10, TimeUnit.SECONDS)) {
                        throw new IOException("Timed out waiting for callback registration");
                    }
                    if (failFirst && opens.getAndIncrement() == 0) {
                        throw new IOException("Injected read failure");
                    }
                    return input.getInputStream(file);
                };

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GlobalIndexReader reader = indexer.createReader(gated, files, 2, null, executor)) {
            CompletableFuture<Optional<GlobalIndexResult>> next =
                    reader.visitIsNull(ref)
                            .handle(
                                    (ignored, error) -> {
                                        assertThat(error != null).isEqualTo(failFirst);
                                        try {
                                            return reader.visitIsNotNull(ref)
                                                    .get(5, TimeUnit.SECONDS);
                                        } catch (Exception e) {
                                            throw new AssertionError(e);
                                        }
                                    });
            releaseRead.countDown();
            next.get(10, TimeUnit.SECONDS);
            assertRows(next, Collections.singletonList(1L));
        } finally {
            releaseRead.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void testCloseWaitsForActiveFileRead() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<GlobalIndexIOMeta> files = write(indexer, Collections.singletonList(point(0, 0)));
        byte[] bytes = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        CountDownLatch readingPage = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch closing = new CountDownLatch(1);
        MemoryInput stream =
                new MemoryInput(bytes) {
                    @Override
                    public int read(byte[] target, int offset, int length) {
                        if (reads.get() == 1) {
                            // Pause the tree page read after the footer has been read.
                            readingPage.countDown();
                            assertThat(awaitUninterruptibly(releaseRead, 10, TimeUnit.SECONDS))
                                    .isTrue();
                        }
                        return super.read(target, offset, length);
                    }
                };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader reader =
                indexer.createReader(file -> stream, files, 1, null, executor)) {
            CompletableFuture<Optional<GlobalIndexResult>> result =
                    reader.visitBBoxIntersects(ref, 0, 0, 0, 0);
            Future<?> close;
            try {
                assertThat(readingPage.await(10, TimeUnit.SECONDS)).isTrue();
                close =
                        executor.submit(
                                () -> {
                                    closing.countDown();
                                    reader.close();
                                    return null;
                                });
                assertThat(closing.await(10, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> close.get(100, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                assertThat(stream.closed).isFalse();
            } finally {
                releaseRead.countDown();
            }

            close.get(10, TimeUnit.SECONDS);
            result.get(10, TimeUnit.SECONDS);
            assertRows(result, Collections.singletonList(0L));
            assertThat(stream.closed).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testHilbertKeyUsesSharedEncoderOnEnvelopeCenter() throws IOException {
        RowType centerType = RowType.of(DataTypes.DOUBLE(), DataTypes.DOUBLE());
        HilbertIndexer indexer = new HilbertIndexer(centerType, centerType.getFieldNames());
        indexer.open();
        byte[] expected = indexer.index(GenericRow.of(3.0, 3.0));
        new RTreeIndexKeyExtractor()
                .extract(
                        line(1, 2, 5, 4),
                        value ->
                                assertThat(((InternalRow) value).getBinary(0)).isEqualTo(expected));
    }

    @Test
    void testExtremeFiniteBounds() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<byte[]> values =
                Arrays.asList(
                        point(-Double.MAX_VALUE, 0),
                        point(Double.MAX_VALUE, 0),
                        line(-Double.MAX_VALUE, -1, Double.MAX_VALUE, 1));
        try (GlobalIndexReader reader = reader(indexer, write(indexer, values), 3)) {
            assertRows(reader.visitBBoxIntersects(ref, 0, 0, 0, 0), Collections.singletonList(2L));
            assertRows(
                    reader.visitBBoxIntersects(ref, -Double.MAX_VALUE, 0, Double.MAX_VALUE, 0),
                    Arrays.asList(0L, 1L, 2L));
        }
    }

    @Test
    void testSharesBlockCacheAcrossOpenReaders() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 1024);
        List<GlobalIndexIOMeta> files =
                write(indexer, Arrays.asList(point(0, 0), point(1, 1), point(2, 2)));
        byte[] bytes = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        List<MemoryInput> streams = new ArrayList<>();
        GlobalIndexFileReader traced =
                file -> {
                    MemoryInput stream = new MemoryInput(bytes);
                    streams.add(stream);
                    return stream;
                };
        try (GlobalIndexReader first =
                        indexer.createReader(traced, files, 3, null, newDirectExecutorService());
                GlobalIndexReader second =
                        indexer.createReader(traced, files, 3, null, newDirectExecutorService())) {
            assertRows(first.visitBBoxIntersects(ref, 0, 0, 0, 0), Collections.singletonList(0L));
            assertRows(second.visitBBoxIntersects(ref, 0, 0, 0, 0), Collections.singletonList(0L));
            assertThat(streams).hasSize(1);
            assertThat(streams.get(0).reads).hasValue(3);
        }
        assertThat(streams).allMatch(stream -> stream.closed);
    }

    @ParameterizedTest
    @CsvSource({"4096,4096,0", "4096,0,3", "0,4096,2", "0,0,5", "128,128,5"})
    void testCatalogCacheAcrossIndexers(int metadataBytes, int contentBytes, int secondReads)
            throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 32);
        List<GlobalIndexIOMeta> files =
                write(indexer, Arrays.asList(point(0, 0), point(1, 1), point(2, 2), null));
        byte[] bytes = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        GlobalIndexCache cache = new GlobalIndexCache(metadataBytes, contentBytes);
        for (int i = 0; i < 3; i++) {
            // A second indexer can reuse the first one's blocks, but a second catalog cannot.
            RTreeGlobalIndexer scanner = i == 1 ? indexer(2, 32) : indexer;
            GlobalIndexCache catalog = i == 2 ? new GlobalIndexCache() : cache;
            MemoryInput stream = new MemoryInput(bytes);
            try (GlobalIndexReader reader =
                    scanner.createReader(
                            ignored -> stream,
                            files,
                            4,
                            null,
                            newDirectExecutorService(),
                            catalog)) {
                assertRows(
                        reader.visitBBoxIntersects(ref, 0, 0, 0, 0), Collections.singletonList(0L));
                assertRows(reader.visitIsNull(ref), Collections.singletonList(3L));
                assertRows(reader.visitIsNotNull(ref), Arrays.asList(0L, 1L, 2L));
            }
            // Footer and root go to metadata. One leaf and two bitmaps go to content.
            int expected = i == 1 ? secondReads : 5;
            assertThat(stream.reads).hasValue(expected);
            assertThat(stream.closed).isEqualTo(expected != 0);
        }
        assertThat(cache.metadata().retainedBytes()).isLessThanOrEqualTo(metadataBytes);
        assertThat(cache.content().retainedBytes()).isLessThanOrEqualTo(contentBytes);
    }

    @Test
    void testNullCountsCanAnswerEmptyResultsWithoutIo() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<GlobalIndexIOMeta> nonNull = write(indexer, Arrays.asList(point(1, 1), line()));
        List<GlobalIndexIOMeta> allNull = write(indexer, Arrays.asList(null, null));
        GlobalIndexFileReader noIo =
                file -> {
                    throw new AssertionError("No I/O expected for an empty null lookup");
                };
        try (GlobalIndexReader reader =
                indexer.createReader(noIo, nonNull, 2, null, newDirectExecutorService())) {
            assertRows(reader.visitIsNull(ref), Collections.emptyList());
        }
        try (GlobalIndexReader reader =
                indexer.createReader(noIo, allNull, 2, null, newDirectExecutorService())) {
            assertRows(reader.visitIsNotNull(ref), Collections.emptyList());
        }
    }

    @Test
    void testOpensOnlyFilesThatMayMatch() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<byte[]> values =
                Arrays.asList(
                        null,
                        point(0, 0),
                        null,
                        point(1, 0),
                        null,
                        point(2, 0),
                        null,
                        point(100, 0));
        List<GlobalIndexIOMeta> files = writeFiles(indexer, values, 2);
        AtomicInteger opens = new AtomicInteger();
        GlobalIndexFileReader counted =
                file -> {
                    opens.incrementAndGet();
                    return input.getInputStream(file);
                };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader reader = indexer.createReader(counted, files, 8, null, executor)) {
            assertRows(reader.visitBBoxIntersects(ref, 0, 0, 2, 0), Arrays.asList(1L, 3L, 5L));
            assertThat(opens).hasValue(3);
            assertRows(reader.visitIsNull(ref), Arrays.asList(0L, 2L, 4L, 6L));
            assertThat(opens).hasValue(4);
            assertRows(reader.visitIsNotNull(ref), Arrays.asList(1L, 3L, 5L, 7L));
            assertThat(opens).hasValue(4);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testPlanningAndReaderAgreeOnIndexedField() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<GlobalIndexIOMeta> files = write(indexer, Collections.singletonList(point(1, 2)));
        List<DataField> fields = Collections.singletonList(field);
        RTreeGlobalIndexerFactory factory = new RTreeGlobalIndexerFactory();
        List<Object> disjointBox = Arrays.asList(40.0, 40.0, 50.0, 50.0);
        LeafPredicate otherCrs =
                new LeafPredicate(
                        BBoxIntersects.INSTANCE,
                        DataTypes.GEOMETRY("EPSG:4326"),
                        ref.index(),
                        ref.name(),
                        disjointBox);
        LeafPredicate notNull =
                new LeafPredicate(
                        BBoxIntersects.INSTANCE,
                        field.type().notNull(),
                        ref.index(),
                        ref.name(),
                        disjointBox);

        assertThat(RTreeGlobalIndexerFactory.canEvaluate(fields, otherCrs)).isFalse();
        assertThat(RTreeGlobalIndexerFactory.canEvaluate(fields, notNull)).isTrue();
        assertThat(RTreeGlobalIndexerFactory.canEvaluate(Collections.emptyList(), notNull))
                .isFalse();
        assertThat(factory.selectFiles(fields, otherCrs, files)).containsExactlyElementsOf(files);
        assertThat(factory.selectFiles(fields, notNull, files)).isEmpty();

        try (GlobalIndexReader reader = reader(indexer, files, 1)) {
            assertThat(
                            reader.visitBBoxIntersects(
                                            otherCrs.fieldRefOptional().get(), 0, 0, 2, 3)
                                    .join())
                    .isEmpty();
            assertRows(
                    reader.visitBBoxIntersects(notNull.fieldRefOptional().get(), 0, 0, 2, 3),
                    Collections.singletonList(0L));
        }
    }

    @Test
    void testMetadataPruningCompletesWithoutSubmittingWork() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<GlobalIndexIOMeta> files =
                writeFiles(indexer, Arrays.asList(point(0, 0), point(1, 1)), 1);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        // A terminated executor rejects any attempt to submit a file worker.
        pool.shutdown();
        try (GlobalIndexReader reader =
                indexer.createReader(
                        f -> {
                            throw new AssertionError();
                        },
                        files,
                        2,
                        null,
                        pool)) {
            assertRows(reader.visitBBoxIntersects(ref, 2, 2, 3, 3), Collections.emptyList());
            assertRows(reader.visitIsNull(ref), Collections.emptyList());
        }
    }

    @Test
    void testChecksumUsesIndividualPageBoundariesInMergedRead() throws IOException {
        byte[] a = {1, 2, 3, 4, 0, 0, 0, 0};
        byte[] b = {5, 6, 7, 8, 0, 0, 0, 0};
        RTreeIndexFile.checksum(a);
        RTreeIndexFile.checksum(b);
        byte[] merged = ByteBuffer.allocate(16).put(a).put(b).array();
        RTreeIndexFile.verify(merged, 8, 8);
        merged[8] ^= 1;
        RTreeIndexFile.verify(merged, 0, 8);
        assertThatThrownBy(() -> RTreeIndexFile.verify(merged, 8, 8))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("checksum");
    }

    @Test
    void testCorruptMetadataIsRejectedBeforeRangePruning() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        GlobalIndexIOMeta file = write(indexer, Collections.singletonList(point(1, 2))).get(0);
        byte[] bad = file.metadata().clone();
        bad[12] ^= 1;
        GlobalIndexIOMeta corrupted = new GlobalIndexIOMeta(file.filePath(), file.fileSize(), bad);
        assertThatThrownBy(
                        () ->
                                indexer.createReader(
                                        input,
                                        Collections.singletonList(corrupted),
                                        1,
                                        Collections.emptyList(),
                                        newDirectExecutorService()))
                .hasRootCauseMessage("R-tree checksum mismatch.");
        byte[] version = file.metadata().clone();
        ByteBuffer.wrap(version).putInt(4, 2);
        RTreeIndexFile.checksum(version);
        assertThatThrownBy(
                        () ->
                                reader(
                                        indexer,
                                        Collections.singletonList(
                                                new GlobalIndexIOMeta(
                                                        file.filePath(), file.fileSize(), version)),
                                        1))
                .hasRootCauseMessage("Unsupported R-tree file format.");
        assertThatThrownBy(
                        () ->
                                reader(
                                        indexer,
                                        Collections.singletonList(
                                                new GlobalIndexIOMeta(
                                                        file.filePath(),
                                                        file.fileSize() - 1,
                                                        file.metadata())),
                                        1))
                .hasRootCauseMessage("R-tree file size or source row count mismatch.");
    }

    @Test
    void testRetryAfterFooterMismatch() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 32);
        List<GlobalIndexIOMeta> files = write(indexer, Arrays.asList(point(1, 1), null));
        byte[] bytes = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        bytes[bytes.length - 1] ^= 1;
        MemoryInput corrupt = new MemoryInput(bytes);
        GlobalIndexFileReader retrying =
                file -> corrupt.closed ? input.getInputStream(file) : corrupt;
        try (GlobalIndexReader reader =
                indexer.createReader(retrying, files, 2, null, newDirectExecutorService())) {
            assertThatThrownBy(() -> reader.visitIsNull(ref).join())
                    .hasRootCauseMessage("R-tree checksum mismatch.");
            assertThat(corrupt.closed).isTrue();
            assertRows(reader.visitIsNull(ref), Collections.singletonList(1L));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"manifest", "footer", "wrapped", "leaf", "waiter"})
    void testIndependentReadersOnColdCatalogLoad(String scenario) throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 32);
        List<GlobalIndexIOMeta> files = write(indexer, Collections.singletonList(point(1, 1)));
        GlobalIndexIOMeta file = files.get(0);
        boolean leaf = scenario.equals("leaf");
        boolean mismatch = scenario.equals("manifest");
        boolean cancelWaiter = scenario.equals("waiter");
        GlobalIndexIOMeta first =
                mismatch
                        ? new GlobalIndexIOMeta(
                                file.filePath(),
                                file.fileSize(),
                                write(indexer, Collections.singletonList(point(2, 2)))
                                        .get(0)
                                        .metadata())
                        : file;
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(file.filePath().toUri()));
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        class BlockedInput extends MemoryInput implements VectoredReadable {
            BlockedInput() {
                super(data);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length)
                    throws IOException {
                if ((position == 0) == leaf) {
                    reading.countDown();
                    assertThat(awaitUninterruptibly(release, 10, TimeUnit.SECONDS)).isTrue();
                    if (leaf) {
                        throw new IOException("Stream aborted");
                    }
                    if (scenario.equals("wrapped")) {
                        throw new UncheckedIOException(new IOException("Stream aborted"));
                    }
                    if (!mismatch && !cancelWaiter) {
                        throw new InterruptedIOException("Request cancelled");
                    }
                }
                System.arraycopy(data, (int) position, target, offset, length);
                return length;
            }
        }

        GlobalIndexCache catalog = new GlobalIndexCache();
        ExecutorService owner = Executors.newSingleThreadExecutor();
        ExecutorService waiter = Executors.newSingleThreadExecutor();
        MemoryInput other = new MemoryInput(data);
        try (GlobalIndexReader left =
                        indexer.createReader(
                                ignored -> new BlockedInput(),
                                Collections.singletonList(first),
                                1,
                                null,
                                owner,
                                catalog);
                GlobalIndexReader right =
                        indexer(2, 32)
                                .createReader(ignored -> other, files, 1, null, waiter, catalog)) {
            CompletableFuture<Optional<GlobalIndexResult>> a =
                    left.visitBBoxIntersects(ref, 0, 0, 3, 3);
            CompletableFuture<Optional<GlobalIndexResult>> b;
            try {
                assertThat(reading.await(10, TimeUnit.SECONDS)).isTrue();
                b = right.visitBBoxIntersects(ref, 0, 0, 3, 3);
                assertThatThrownBy(() -> b.get(100, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                if (cancelWaiter) {
                    waiter.shutdownNow();
                    assertThatThrownBy(() -> b.get(5, TimeUnit.SECONDS))
                            .hasRootCauseInstanceOf(InterruptedIOException.class);
                }
            } finally {
                release.countDown();
            }
            if (cancelWaiter) {
                assertRows(a, Collections.singletonList(0L));
                assertThat(other.reads).hasValue(0);
            } else {
                assertThatThrownBy(() -> a.get(5, TimeUnit.SECONDS))
                        .hasRootCauseInstanceOf(IOException.class);
                assertRows(b, Collections.singletonList(0L));
                assertThat(other.reads).hasValue(mismatch || leaf ? 1 : 2);
            }
        } finally {
            owner.shutdownNow();
            waiter.shutdownNow();
        }
    }

    @Test
    void testCachedFooterMustMatchReaderMetadata() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 32);
        List<GlobalIndexIOMeta> files = write(indexer, Collections.singletonList(point(1, 1)));
        try (GlobalIndexReader reader = reader(indexer, files, 1)) {
            assertRows(reader.visitIsNotNull(ref), Collections.singletonList(0L));
        }

        GlobalIndexIOMeta file = files.get(0);
        GlobalIndexIOMeta other = write(indexer, Collections.singletonList(point(2, 2))).get(0);
        GlobalIndexIOMeta mismatch =
                new GlobalIndexIOMeta(file.filePath(), file.fileSize(), other.metadata());
        try (GlobalIndexReader reader =
                indexer.createReader(
                        ignored -> {
                            throw new AssertionError("Cached footer should not open the file.");
                        },
                        Collections.singletonList(mismatch),
                        1,
                        null,
                        newDirectExecutorService())) {
            assertThatThrownBy(() -> reader.visitIsNotNull(ref).join())
                    .hasRootCauseMessage("R-tree file footer disagrees with container metadata.");
        }
    }

    @Test
    void testCorruptFooterPageNullBlockAndTruncationFailQueries() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        for (int kind = 0; kind < 4; kind++) {
            GlobalIndexIOMeta file =
                    write(indexer, Arrays.asList(point(0, 0), null, point(1, 1), point(2, 2)))
                            .get(0);
            RTreeIndexFile.Metadata meta = RTreeIndexFile.Metadata.read(file, 4);
            try (RandomAccessFile bytes =
                    new RandomAccessFile(file.filePath().toUri().getPath(), "rw")) {
                if (kind == 3) {
                    bytes.setLength(file.fileSize() - 1);
                } else {
                    long offset =
                            kind == 0
                                    ? file.fileSize() - RTreeIndexFile.FOOTER_SIZE
                                    : kind == 1
                                            ? (meta.pages - 1) * RTreeIndexFile.pageBytes(2) + 8
                                            : meta.rowsOffset();
                    bytes.seek(offset);
                    int original = bytes.read();
                    bytes.seek(offset);
                    bytes.write(original ^ 1);
                }
            }
            try (GlobalIndexReader reader = reader(indexer, Collections.singletonList(file), 4)) {
                final boolean nullQuery = kind == 2;
                assertThatThrownBy(
                                () ->
                                        (nullQuery
                                                        ? reader.visitIsNull(ref)
                                                        : reader.visitBBoxIntersects(
                                                                ref, -1, -1, 3, 3))
                                                .join())
                        .hasRootCauseInstanceOf(IOException.class);
            }
        }
    }

    @Test
    void testOptionsDiscoveryWriterLifecycleAndMalformedInput() throws Exception {
        Options options = new Options();
        options.set("global-index.rtree.index-columns", "geom");
        options.set("fields.geom.index-options", "{\"block-size\":\"92 b\"}");
        GlobalIndexer resolved =
                GlobalIndexer.create("rtree", Collections.singletonList(field), options);
        assertThat(resolved).isInstanceOf(RTreeGlobalIndexer.class);
        assertThatThrownBy(
                        () ->
                                new RTreeGlobalIndexerFactory()
                                        .create(
                                                Arrays.asList(
                                                        new DataField(0, "x", DataTypes.INT()),
                                                        new DataField(1, "y", DataTypes.INT())),
                                                new Options()))
                .hasMessageContaining("one GEOMETRY column");
        assertThat(CoreOptions.isVectorIndexType("rtree")).isFalse();
        RTreeGlobalIndexer indexer = (RTreeGlobalIndexer) resolved;
        assertThatThrownBy(() -> indexer.keyExtractor().extract(new byte[] {1}, ignored -> {}))
                .hasMessageContaining("Truncated");
        Object envelope = BoundingBox.of(1, 2, 1, 2);
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            assertThatThrownBy(() -> writer.write(envelope, -1))
                    .hasMessageContaining("non-negative");
            writer.write(envelope, 0);
            List<GlobalIndexIOMeta> files = metas(writer.finish());
            assertThat(RTreeIndexFile.Metadata.read(files.get(0), 1).pageSize).isEqualTo(2);
            assertThatThrownBy(() -> writer.write(envelope, 1)).hasMessageContaining("finished");
            assertThatThrownBy(writer::finish).hasMessageContaining("finished");
        }
        for (org.apache.paimon.types.DataType type :
                Arrays.asList(DataTypes.GEOGRAPHY(), DataTypes.BYTES())) {
            assertThatThrownBy(
                            () ->
                                    new RTreeGlobalIndexer(
                                            new DataField(1, "bad", type), new Options()))
                    .hasMessageContaining("GEOMETRY");
        }
        for (long blockSize : new long[] {0, 91, (long) Integer.MAX_VALUE + 1}) {
            Options invalid = new Options();
            invalid.set(RTreeIndexOptions.BLOCK_SIZE, MemorySize.ofBytes(blockSize));
            assertThatThrownBy(() -> new RTreeGlobalIndexer(field, invalid))
                    .hasMessageContaining("block size");
        }
    }

    @Test
    void testLargestInteroperableRowId() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            assertThatThrownBy(() -> writer.write(null, Long.MAX_VALUE))
                    .isInstanceOf(IllegalArgumentException.class);
            writer.write(null, Long.MAX_VALUE - 1);
            try (GlobalIndexReader reader =
                    reader(indexer, metas(writer.finish()), Long.MAX_VALUE)) {
                assertRows(reader.visitIsNull(ref), Collections.singletonList(Long.MAX_VALUE - 1));
            }
        }
    }

    @Test
    void testCreateWriterPropagatesOpenFailure() {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        GlobalIndexFileWriter failing =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return new Path(base, "failed.index").toString();
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath)
                            throws IOException {
                        throw new IOException("injected open failure");
                    }
                };
        assertThatThrownBy(() -> indexer.createWriter(failing))
                .isInstanceOf(IOException.class)
                .hasMessage("injected open failure");
    }

    @Test
    void testEmptyWriterCannotFinish() throws IOException {
        try (RTreeIndexWriter writer = indexer(2, 0).createWriter(output)) {
            assertThatThrownBy(writer::finish)
                    .hasMessage("Should never write an empty R-tree index file.");
            assertThatThrownBy(() -> writer.write(null, 0)).hasMessageContaining("closed");
        }
    }

    @Test
    void testUnorderedSourceIds() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        for (long last : new long[] {3, 5}) {
            try (RTreeIndexWriter writer = indexer.createWriter(output)) {
                writer.write(null, 5);
                writer.write(BoundingBox.of(0, 0, 0, 0), last);
                if (last == 5) {
                    assertThatThrownBy(writer::finish).hasMessageContaining("Duplicate");
                } else {
                    try (GlobalIndexReader reader = reader(indexer, metas(writer.finish()), 6)) {
                        assertRows(reader.visitIsNull(ref), Collections.singletonList(5L));
                        assertRows(reader.visitIsNotNull(ref), Collections.singletonList(3L));
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDuplicateSourceIdsWithinOneBitmap(boolean nullGeometry) throws IOException {
        try (RTreeIndexWriter writer = indexer(2, 0).createWriter(output)) {
            long rowId = (1L << 32) + 5;
            writer.write(nullGeometry ? null : BoundingBox.empty(), rowId);
            writer.write(nullGeometry ? null : BoundingBox.of(0, 0, 0, 0), rowId);
            assertThatThrownBy(writer::finish)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Duplicate R-tree source row ID.");
        }
    }

    @Test
    void testDirectWriterWritesOneFile() throws Exception {
        Options options = new Options();
        options.set(SortedIndexOptions.SORTED_INDEX_RECORDS_PER_FILE, 2L);
        RTreeGlobalIndexer indexer = new RTreeGlobalIndexer(field, options);
        List<GlobalIndexIOMeta> files = write(indexer, Arrays.asList(null, point(1, 1), line()));
        assertThat(files).extracting(GlobalIndexIOMeta::rowCount).containsExactly(3L);
        try (GlobalIndexReader reader = reader(indexer, files, 3)) {
            assertRows(reader.visitIsNotNull(ref), Arrays.asList(1L, 2L));
        }
    }

    @Test
    void testEmptyGeometryOnly() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        GlobalIndexIOMeta file = write(indexer, Collections.singletonList(line())).get(0);
        assertThat(RTreeIndexFile.Metadata.read(file, 1).pages).isZero();
        try (GlobalIndexReader reader = reader(indexer, Collections.singletonList(file), 1)) {
            assertRows(reader.visitBBoxIntersects(ref, 0, 0, 1, 1), Collections.emptyList());
            assertRows(reader.visitIsNotNull(ref), Collections.singletonList(0L));
        }
    }

    @Test
    void testSingleFileWithMoreThanTenMillionRows() throws Exception {
        int nullRows = 10_000_000;
        RTreeGlobalIndexer indexer = indexer(4096, 0);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            for (int rowId = 0; rowId < nullRows; rowId++) {
                writer.write(null, rowId);
            }
            writer.write(BoundingBox.of(1, 1, 1, 1), nullRows);
            files = metas(writer.finish());
        }
        assertThat(files).extracting(GlobalIndexIOMeta::rowCount).containsExactly(nullRows + 1L);
        try (GlobalIndexReader reader = reader(indexer, files, nullRows + 1L)) {
            assertThat(reader.visitIsNull(ref).join().get().results().getLongCardinality())
                    .isEqualTo(nullRows);
            assertRows(
                    reader.visitBBoxIntersects(ref, 1, 1, 1, 1),
                    Collections.singletonList((long) nullRows));
        }
    }

    @Test
    void testReadsNullBitmapWithMoreThanIntegerMaxRows() throws Exception {
        long rowCount = 1L << 31;
        RoaringNavigableMap64 nulls = new RoaringNavigableMap64();
        nulls.addRange(new Range(0, rowCount - 1));
        byte[] encoded = nulls.serialize();
        byte[] block = Arrays.copyOf(encoded, encoded.length + Integer.BYTES);
        RTreeIndexFile.checksum(block);
        RTreeIndexFile.Metadata footer =
                new RTreeIndexFile.Metadata(
                        2, 0, rowCount, 0, 0, rowCount - 1, BoundingBox.empty(), block.length, 0);
        byte[] fileBytes =
                ByteBuffer.allocate(block.length + RTreeIndexFile.FOOTER_SIZE)
                        .put(block)
                        .put(footer.bytes)
                        .array();
        GlobalIndexIOMeta file = fixtureFile(fileBytes, rowCount);

        try (GlobalIndexReader reader =
                reader(indexer(2, 0), Collections.singletonList(file), rowCount)) {
            RoaringNavigableMap64 matches = reader.visitIsNull(ref).join().get().results();
            assertThat(matches.getLongCardinality()).isEqualTo(rowCount);
            assertThat(matches.last()).isEqualTo(rowCount - 1);
        }
    }

    private GlobalIndexIOMeta fixtureFile(byte[] bytes, long rows) throws IOException {
        java.nio.file.Path path = Files.createTempFile(directory, "fixture-", ".index");
        Files.write(path, bytes);
        return new GlobalIndexIOMeta(
                new Path(path.toUri()),
                bytes.length,
                rows,
                Arrays.copyOfRange(bytes, bytes.length - RTreeIndexFile.FOOTER_SIZE, bytes.length));
    }

    private static byte[] fixture(String name) throws IOException {
        return Base64.getMimeDecoder()
                .decode(Resources.toByteArray(Resources.getResource("rtree/" + name + ".b64")));
    }

    @Test
    void testMixedInteropFixtures() throws Exception {
        RTreeGlobalIndexer indexer = indexer(3, 0);
        List<Long> spatial = new ArrayList<>();
        List<Long> nulls = new ArrayList<>();
        List<Long> nonNulls = new ArrayList<>();
        byte[] golden = fixture("mixed-v1");
        GlobalIndexIOMeta written;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            List<Pair<byte[], Long>> geometries = new ArrayList<>();
            for (int i = 0; i < 64; i++) {
                long id = (1L << 33) + i * 13;
                byte[] geometry = null;
                if (i % 7 == 0) {
                    nulls.add(id);
                } else {
                    nonNulls.add(id);
                    if (i % 11 == 0) {
                        geometry = point(Double.NaN, Double.NaN);
                    } else {
                        geometry = point(i % 9 - 4, i * i % 13 - 6);
                        spatial.add(id);
                    }
                }
                geometries.add(Pair.of(geometry, id));
            }
            writeSorted(writer, geometries);
            written = metas(writer.finish()).get(0);
            assertThat(written.metadata())
                    .isEqualTo(
                            Arrays.copyOfRange(
                                    golden,
                                    golden.length - RTreeIndexFile.FOOTER_SIZE,
                                    golden.length));
        }
        // Different Hilbert normalization can reorder pages within the same file format.
        for (GlobalIndexIOMeta file : Arrays.asList(written, fixtureFile(golden, 64))) {
            try (GlobalIndexReader reader =
                    reader(indexer, Collections.singletonList(file), (1L << 33) + 64 * 13)) {
                assertRows(reader.visitBBoxIntersects(ref, -4, -6, 4, 6), spatial);
                assertRows(reader.visitIsNull(ref), nulls);
                assertRows(reader.visitIsNotNull(ref), nonNulls);
            }
        }
    }

    @Test
    void testWriterStreamsDefaultSizeLeafPages() throws Exception {
        RTreeGlobalIndexer indexer = new RTreeGlobalIndexer(field, new Options());
        java.nio.file.Path path = directory.resolve("streamed.index");
        GlobalIndexFileWriter streamed =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return new Path(path.toUri()).toString();
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath)
                            throws IOException {
                        return output.newOutputStream(filePath);
                    }
                };
        int pageCapacity = 1638;
        Object point = BoundingBox.of(1, 1, 1, 1);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(streamed)) {
            assertThat(Files.size(path)).isZero();
            for (int i = 0; i < pageCapacity; i++) {
                writer.write(point, i);
            }
            assertThat(Files.size(path)).isEqualTo(65_532);
            writer.write(point, pageCapacity);
            files = metas(writer.finish());
        }

        RTreeIndexFile.Metadata footer =
                RTreeIndexFile.Metadata.read(files.get(0), pageCapacity + 1);
        assertThat(footer.pageSize).isEqualTo(pageCapacity);
        assertThat(footer.pages).isEqualTo(3);
        try (GlobalIndexReader reader = reader(indexer, files, pageCapacity + 1)) {
            assertThat(
                            reader.visitBBoxIntersects(ref, 1, 1, 1, 1)
                                    .join()
                                    .get()
                                    .results()
                                    .getLongCardinality())
                    .isEqualTo(pageCapacity + 1);
        }
    }

    @Test
    void testLargePartitionReadsCompressedRowBitmaps() throws Exception {
        int rowCount = 1_100_000;
        RTreeGlobalIndexer indexer = indexer(256, 0);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            writer.write(BoundingBox.of(1, 1, 1, 1), 0);
            for (int row = 1; row < rowCount - 1; row++) {
                writer.write(null, row);
            }
            writer.write(BoundingBox.of(2, 2, 2, 2), rowCount - 1);
            files = metas(writer.finish());
        }
        assertThat(files).hasSize(1);
        GlobalIndexIOMeta file = files.get(0);
        RTreeIndexFile.Metadata meta = RTreeIndexFile.Metadata.read(file, rowCount);
        assertThat(meta.rowCount()).isEqualTo(rowCount);
        try (GlobalIndexReader reader = reader(indexer, files, rowCount)) {
            assertRows(
                    reader.visitBBoxIntersects(ref, 2, 2, 2, 2),
                    Collections.singletonList((long) rowCount - 1));
            assertThat(reader.visitIsNull(ref).join().get().results().getLongCardinality())
                    .isEqualTo(rowCount - 2L);
            assertRows(reader.visitIsNotNull(ref), Arrays.asList(0L, (long) rowCount - 1));
        }
        try (RandomAccessFile stream =
                new RandomAccessFile(
                        java.nio.file.Paths.get(file.filePath().toUri()).toFile(), "rw")) {
            long checksumOffset = meta.rowsOffset() + meta.nullsSize - Integer.BYTES;
            stream.seek(checksumOffset);
            int checksum = stream.readInt();
            stream.seek(checksumOffset);
            stream.writeInt(checksum ^ 1);
        }
        try (GlobalIndexReader reader = reader(indexer, files, rowCount)) {
            assertThatThrownBy(() -> reader.visitIsNull(ref).join())
                    .hasRootCauseMessage("R-tree checksum mismatch.");
        }
    }

    @Test
    void testIndependentRowBlockReadsAndChecksums() throws Exception {
        byte[] bytes = fixture("mixed-v1");
        GlobalIndexIOMeta file = fixtureFile(bytes, 64);
        long totalRows = (1L << 33) + 64 * 13;
        RTreeIndexFile.Metadata meta = RTreeIndexFile.Metadata.read(file, totalRows);
        int rowsOffset = (int) meta.rowsOffset();
        int nonNullOffset = rowsOffset + meta.nullsSize;
        long footerOffset = bytes.length - RTreeIndexFile.FOOTER_SIZE;
        List<Long> offsets = new ArrayList<>();
        List<Integer> lengths = new ArrayList<>();
        GlobalIndexFileReader traced =
                ignored ->
                        new MemoryInput(bytes) {
                            @Override
                            public int read(byte[] target, int offset, int length) {
                                offsets.add(getPos());
                                lengths.add(length);
                                return super.read(target, offset, length);
                            }
                        };
        RTreeGlobalIndexer indexer = indexer(3, 0);
        List<GlobalIndexIOMeta> files = Collections.singletonList(file);
        try (GlobalIndexReader reader =
                indexer.createReader(traced, files, totalRows, null, newDirectExecutorService())) {
            reader.visitIsNull(ref).join();
            reader.visitIsNotNull(ref).join();
            reader.visitIsNull(ref).join();
            assertThat(offsets)
                    .containsExactly(footerOffset, (long) rowsOffset, (long) nonNullOffset);
            assertThat(lengths)
                    .containsExactly(RTreeIndexFile.FOOTER_SIZE, meta.nullsSize, meta.nonNullsSize);
        }
        bytes[rowsOffset] ^= 1;
        try (GlobalIndexReader reader =
                indexer.createReader(traced, files, totalRows, null, newDirectExecutorService())) {
            assertThatThrownBy(() -> reader.visitIsNull(ref).join())
                    .hasRootCauseMessage("R-tree checksum mismatch.");
            assertThat(reader.visitIsNotNull(ref).join().get().results().getLongCardinality())
                    .isEqualTo(54);
        }
        bytes[rowsOffset] ^= 1;
        bytes[nonNullOffset] ^= 1;
        try (GlobalIndexReader reader =
                indexer.createReader(traced, files, totalRows, null, newDirectExecutorService())) {
            assertThatThrownBy(() -> reader.visitIsNotNull(ref).join())
                    .hasRootCauseMessage("R-tree checksum mismatch.");
            assertThat(reader.visitIsNull(ref).join().get().results().getLongCardinality())
                    .isEqualTo(10);
        }
    }

    @Test
    void testWriterWritesPagesLevelByLevel() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        List<byte[]> points = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            points.add(point(i, 0));
        }
        GlobalIndexIOMeta file = write(indexer, points).get(0);
        RTreeIndexFile.Metadata metadata = RTreeIndexFile.Metadata.read(file, points.size());
        assertThat(metadata.pages).isEqualTo(11);
        byte[] fileBytes = Files.readAllBytes(java.nio.file.Paths.get(file.filePath().toUri()));
        ByteBuffer bytes = ByteBuffer.wrap(fileBytes);
        int pageBytes = RTreeIndexFile.pageBytes(metadata.pageSize);
        List<Integer> levels = new ArrayList<>();
        for (int pageId = 0; pageId < metadata.pages; pageId++) {
            levels.add(bytes.getInt(pageId * pageBytes + Integer.BYTES));
        }
        assertThat(levels).containsExactly(0, 0, 0, 0, 0, 1, 1, 1, 2, 2, 3);
    }

    @Test
    void testVisitsSiblingPagesInFileOrder() throws Exception {
        int pageBytes = RTreeIndexFile.pageBytes(2);
        byte[] bytes = fixture("interleaved-v1");
        GlobalIndexIOMeta file = fixtureFile(bytes, 8);
        List<Long> pageReads = new ArrayList<>();
        GlobalIndexFileReader traced =
                ignored ->
                        new MemoryInput(bytes) {
                            @Override
                            public int read(byte[] target, int offset, int length) {
                                if (length == pageBytes) {
                                    pageReads.add(getPos() / pageBytes);
                                }
                                return super.read(target, offset, length);
                            }
                        };
        try (GlobalIndexReader reader =
                indexer(2, 0)
                        .createReader(
                                traced,
                                Collections.singletonList(file),
                                8,
                                null,
                                newDirectExecutorService())) {
            assertRows(
                    reader.visitBBoxIntersects(ref, 0, 0, 7, 0),
                    Arrays.asList(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L));
        }
        assertThat(pageReads).containsExactly(6L, 2L, 0L, 1L, 5L, 3L, 4L);
    }

    @Test
    void testInterleavedChildPages() throws Exception {
        RTreeGlobalIndexer indexer = indexer(2, 0);
        byte[] bytes = fixture("interleaved-v1");
        try (GlobalIndexReader reader =
                reader(indexer, Collections.singletonList(fixtureFile(bytes, 8)), 8)) {
            assertRows(reader.visitBBoxIntersects(ref, 0, 0, 3, 0), Arrays.asList(0L, 1L, 2L, 3L));
        }
        for (long child : new long[] {0, 6}) {
            byte[] root = Arrays.copyOfRange(bytes, 6 * 92, 7 * 92);
            ByteBuffer.wrap(root).putLong(40, child);
            RTreeIndexFile.checksum(root);
            System.arraycopy(root, 0, bytes, 6 * 92, root.length);
            try (GlobalIndexReader reader =
                    reader(indexer, Collections.singletonList(fixtureFile(bytes, 8)), 8)) {
                assertThatThrownBy(() -> reader.visitBBoxIntersects(ref, 0, 0, 3, 0).join())
                        .hasRootCauseMessage(
                                child == 0
                                        ? "Invalid R-tree page header."
                                        : "Invalid R-tree child page.");
            }
        }
    }

    private List<GlobalIndexIOMeta> writePointFiles(
            RTreeGlobalIndexer indexer, int fileCount, int rowsPerFile) throws IOException {
        List<GlobalIndexIOMeta> files = new ArrayList<>();
        for (int f = 0; f < fileCount; f++) {
            try (RTreeIndexWriter writer = indexer.createWriter(output)) {
                for (int i = 0; i < rowsPerFile; i++) {
                    writer.write(BoundingBox.of(i, 0, i, 0), (long) f * rowsPerFile + i);
                }
                files.addAll(metas(writer.finish()));
            }
        }
        return files;
    }

    @Test
    void testAtMost64AdjacentLeavesPerRead() throws Exception {
        int rows = 65 * 65;
        int pageBytes = RTreeIndexFile.pageBytes(65);
        RTreeGlobalIndexer indexer = indexer(65, 0);
        List<GlobalIndexIOMeta> files = writePointFiles(indexer, 1, rows);
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        List<Integer> lengths = new ArrayList<>();
        class Positioned extends MemoryInput implements VectoredReadable {
            Positioned() {
                super(data);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length) {
                if (position < 65L * pageBytes) {
                    lengths.add(length);
                }
                System.arraycopy(data, (int) position, target, offset, length);
                return length;
            }
        }

        try (GlobalIndexReader reader =
                indexer.createReader(
                        ignored -> new Positioned(),
                        files,
                        rows,
                        null,
                        newDirectExecutorService())) {
            assertThat(
                            reader.visitBBoxIntersects(ref, 0, 0, rows, 0)
                                    .join()
                                    .get()
                                    .results()
                                    .getLongCardinality())
                    .isEqualTo(rows);
            assertThat(lengths).containsExactly(64 * pageBytes, pageBytes);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1024, 768, 256, 32})
    void testBoundConcurrentLeafBuffers(int blockKiB) throws Exception {
        int fileCount = 4;
        int rows = 24 * 1638;
        RTreeGlobalIndexer indexer = indexer(1638, 0);
        List<GlobalIndexIOMeta> files = writePointFiles(indexer, fileCount, rows);
        int window = 512 << 10;
        int blockBytes = blockKiB << 10;
        int pageBytes = RTreeIndexFile.pageBytes(1638);
        LocalDiskCacheManager disk =
                new LocalDiskCacheManager(directory.toString(), Long.MAX_VALUE, blockBytes);
        CountDownLatch reading = new CountDownLatch(fileCount);
        AtomicInteger allocated = new AtomicInteger();
        GlobalIndexFileReader source =
                file ->
                        new CachingSeekableInputStream(io, file.filePath(), disk) {
                            @Override
                            public int pread(long pos, byte[] target, int off, int len)
                                    throws IOException {
                                if (pos == 0) {
                                    allocated.addAndGet(target.length);
                                    reading.countDown();
                                    assertThat(awaitUninterruptibly(reading, 10, TimeUnit.SECONDS))
                                            .isTrue();
                                }
                                assertThat(target.length).isLessThanOrEqualTo(window);
                                if (len > pageBytes) {
                                    assertThat((pos + len - 1) / window).isEqualTo(pos / window);
                                    assertThat((pos + len - 1) / blockBytes)
                                            .isEqualTo(pos / blockBytes);
                                }
                                return super.pread(pos, target, off, len);
                            }
                        };
        ExecutorService executor = Executors.newFixedThreadPool(fileCount);
        try (GlobalIndexReader reader =
                indexer.createReader(source, files, (long) rows * fileCount, null, executor)) {
            assertThat(
                            reader.visitBBoxIntersects(ref, 0, 0, rows, 0)
                                    .get(15, TimeUnit.SECONDS)
                                    .get()
                                    .results()
                                    .toRangeList())
                    .containsExactly(new Range(0, (long) rows * fileCount - 1));
            // Fill the first batch in each file, even when the page cache is disabled.
            int pages = Math.max(1, Math.min(window, blockBytes) / pageBytes);
            assertThat(allocated.get()).isEqualTo(fileCount * pages * pageBytes);
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "1638, 0, 1024",
        "1638, 1, 1024",
        "1638, 15, 1024",
        "1639, 1, 1024",
        "2000, 3, 1024",
        "1638, 0, 256",
        "1638, 9, 768",
        "1638, 17, 384",
        "1638, 0, 100"
    })
    void testPointDoesNotWaitForNextDiskBlock(int entries, int firstLeaf, int blockKiB)
            throws Exception {
        int blockBytes = blockKiB << 10;
        int pageBytes = RTreeIndexFile.pageBytes(entries);
        int firstBlock = firstLeaf * pageBytes / blockBytes;
        // The point lookup needs only one block, even when the next leaf straddles two.
        assertThat(((firstLeaf + 1) * pageBytes - 1) / blockBytes).isEqualTo(firstBlock);
        int rows = 40 * entries;
        int first = firstLeaf * entries;
        RTreeGlobalIndexer indexer = indexer(entries, 64);
        List<GlobalIndexIOMeta> files = writePointFiles(indexer, 1, rows);
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        LocalDiskCacheManager disk =
                new LocalDiskCacheManager(directory.toString(), Long.MAX_VALUE, blockBytes) {
                    @Override
                    public byte[] getBlock(String path, int block) {
                        if (block == firstBlock + 1) {
                            reading.countDown();
                            assertThat(awaitUninterruptibly(release, 10, TimeUnit.SECONDS))
                                    .isTrue();
                        }
                        return super.getBlock(path, block);
                    }
                };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader reader =
                indexer.createReader(
                        file -> new CachingSeekableInputStream(io, file.filePath(), disk),
                        files,
                        rows,
                        null,
                        executor)) {
            CompletableFuture<Optional<GlobalIndexResult>> scan =
                    reader.visitBBoxIntersects(ref, first, 0, rows, 0);
            try {
                assertThat(reading.await(10, TimeUnit.SECONDS)).isTrue();
                assertThat(
                                reader.visitBBoxIntersects(ref, first, 0, first, 0)
                                        .get(3, TimeUnit.SECONDS)
                                        .get()
                                        .results()
                                        .toRangeList())
                        .containsExactly(new Range(first, first));
                assertThat(scan).isNotDone();
            } finally {
                release.countDown();
            }
            assertThat(scan.get(10, TimeUnit.SECONDS).get().results().toRangeList())
                    .containsExactly(new Range(first, rows - 1));
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 100})
    void testBatchOnlyAdjacentMissingLeaves(int cachePages) throws Exception {
        int bytes = RTreeIndexFile.pageBytes(4);
        RTreeGlobalIndexer indexer = indexer(4, cachePages);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            for (int i = 0; i < 15; i++) {
                writer.write(BoundingBox.of(i, 0, i, 0), i);
            }
            files = metas(writer.finish());
        }
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        List<Long> positions = new ArrayList<>();
        List<Integer> lengths = new ArrayList<>();
        class Positioned extends MemoryInput implements VectoredReadable {
            Positioned() {
                super(data);
            }

            @Override
            public int batchSizeForVectorReads() {
                return 2 * RTreeIndexFile.pageBytes(4);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length) {
                if (position < 4L * RTreeIndexFile.pageBytes(4)) {
                    positions.add(position);
                    lengths.add(length);
                }
                System.arraycopy(data, (int) position, target, offset, length);
                return length;
            }
        }

        try (GlobalIndexReader reader =
                indexer.createReader(
                        ignored -> new Positioned(),
                        files,
                        15,
                        Collections.singletonList(new Range(3, 14)),
                        newDirectExecutorService())) {
            assertRows(reader.visitBBoxIntersects(ref, 5, 0, 6, 0), Arrays.asList(5L, 6L));
            assertRows(
                    reader.visitBBoxIntersects(ref, 0, 0, 14, 0),
                    Arrays.asList(3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L, 13L, 14L));
            assertThat(positions).containsExactly((long) bytes, 0L, 2L * bytes);
            assertThat(lengths)
                    .containsExactly(bytes, cachePages == 0 ? 2 * bytes : bytes, 2 * bytes);
        }

        // A reader close keeps the verified pages in the indexer's cache. Use a fresh
        // indexer so the corrupt second page is read and fails the range.
        data[bytes + 8] ^= 1;
        try (GlobalIndexReader reader =
                indexer(4, cachePages)
                        .createReader(
                                ignored -> new Positioned(),
                                files,
                                15,
                                null,
                                newDirectExecutorService())) {
            assertThatThrownBy(() -> reader.visitBBoxIntersects(ref, 0, 0, 14, 0).join())
                    .hasRootCauseMessage("R-tree checksum mismatch.");
            assertRows(reader.visitBBoxIntersects(ref, 0, 0, 3, 0), Arrays.asList(0L, 1L, 2L, 3L));
            data[bytes + 8] ^= 1;
            assertRows(reader.visitBBoxIntersects(ref, 7, 0, 8, 0), Arrays.asList(7L, 8L));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 100})
    void testInvalidLeafWithValidChecksum(int cachePages) throws Exception {
        List<GlobalIndexIOMeta> files =
                write(indexer(4, cachePages), Arrays.asList(point(0, 0), point(1, 1)));
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        byte[] page = Arrays.copyOf(data, RTreeIndexFile.pageBytes(4));
        for (int offset : new int[] {0, 4, 8, 24, 40}) {
            System.arraycopy(data, 0, page, 0, page.length);
            ByteBuffer buffer = ByteBuffer.wrap(page);
            if (offset == 0) {
                buffer.putInt(0, 5);
            } else if (offset == 4) {
                buffer.putInt(4, 1);
            } else if (offset == 40) {
                buffer.putLong(40, 2);
            } else {
                buffer.putDouble(offset, offset == 8 ? Double.NaN : -1);
            }
            RTreeIndexFile.checksum(page);
            byte[] invalid = data.clone();
            System.arraycopy(page, 0, invalid, 0, page.length);
            // Each variant must load its own bytes even when the checksum is valid.
            try (GlobalIndexReader reader =
                    indexer(4, cachePages)
                            .createReader(
                                    ignored -> new MemoryInput(invalid),
                                    files,
                                    2,
                                    null,
                                    newDirectExecutorService())) {
                assertThatThrownBy(() -> reader.visitBBoxIntersects(ref, 1, 1, 1, 1).join())
                        .hasRootCauseInstanceOf(IOException.class);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testConcurrentBatchAndSinglePageShareLoads(boolean singlePage) throws Exception {
        checkConcurrentPageReads(singlePage, false);
    }

    @Test
    void testFailedBatchDoesNotFailReaderOfHealthyPage() throws Exception {
        checkConcurrentPageReads(true, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPageLoadCancellationDoesNotCancelWaiters(boolean batch) throws Exception {
        checkSerialPageLoad(
                batch,
                batch ? new ClosedByInterruptException() : new ClosedChannelException(),
                false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testInterruptedRequestDoesNotCancelWaiters(boolean interrupted) throws Exception {
        // I/O clients may consume the interrupt before throwing an exception without a cause.
        checkSerialPageLoad(
                false, new InterruptedIOException("Request aborted") {}, false, interrupted);
    }

    @Test
    void testInterruptStopsSparseSinglePageReads() throws Exception {
        RTreeGlobalIndexer indexer = indexer(8, 100);
        List<GlobalIndexIOMeta> files = alternatingLeaves(indexer);
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        AtomicInteger leaves = new AtomicInteger();
        class InterruptingInput extends MemoryInput implements VectoredReadable {
            InterruptingInput() {
                super(data);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length) {
                System.arraycopy(data, (int) position, target, offset, length);
                if (position < 6L * RTreeIndexFile.pageBytes(8)) {
                    leaves.incrementAndGet();
                    if (position == 0) {
                        Thread.currentThread().interrupt();
                    }
                }
                return length;
            }
        }

        ExecutorService executor = Executors.newFixedThreadPool(1);
        try (GlobalIndexReader reader =
                indexer.createReader(
                        ignored -> new InterruptingInput(), files, 48, null, executor)) {
            assertThatThrownBy(
                            () ->
                                    reader.visitBBoxIntersects(ref, 0, 0, 47, 0)
                                            .get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(InterruptedIOException.class);
            assertThat(leaves).hasValue(1);
            // The cancelled reader still published its complete page.
            assertThat(
                            reader.visitBBoxIntersects(ref, 0, 0, 7, 0)
                                    .get(5, TimeUnit.SECONDS)
                                    .get()
                                    .results()
                                    .getLongCardinality())
                    .isEqualTo(8);
            assertThat(leaves).hasValue(1);
        } finally {
            executor.shutdownNow();
        }
    }

    private List<GlobalIndexIOMeta> alternatingLeaves(RTreeGlobalIndexer indexer)
            throws IOException {
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            for (int i = 0; i < 48; i++) {
                int y = (i / 8) % 2;
                writer.write(BoundingBox.of(i, y, i, y), i);
            }
            return metas(writer.finish());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSerialBatchDoesNotReserveLaterRange(boolean onePermit) throws Exception {
        checkSerialPageLoad(true, null, onePermit);
    }

    private void checkSerialPageLoad(
            boolean batch, @Nullable IOException cancellation, boolean onePermit) throws Exception {
        checkSerialPageLoad(batch, cancellation, onePermit, false);
    }

    private void checkSerialPageLoad(
            boolean batch,
            @Nullable IOException cancellation,
            boolean onePermit,
            boolean interrupted)
            throws Exception {
        boolean cancel = cancellation != null;
        int pageBytes = RTreeIndexFile.pageBytes(4);
        RTreeGlobalIndexer indexer = indexer(4, 100);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            for (int i = 0; i < 16; i++) {
                int y = cancel && batch ? 0 : (i / 4) % 2;
                writer.write(BoundingBox.of(i, y, i, y), i);
            }
            files = metas(writer.finish());
        }
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger first = new AtomicInteger();
        AtomicInteger later = new AtomicInteger();
        class Positioned extends MemoryInput implements VectoredReadable {
            Positioned() {
                super(data);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length)
                    throws IOException {
                if (position == 0 && first.incrementAndGet() == 1) {
                    started.countDown();
                    assertThat(awaitUninterruptibly(release, 10, TimeUnit.SECONDS)).isTrue();
                    if (cancellation != null) {
                        assertThat(length).isEqualTo((batch ? 4 : 1) * pageBytes);
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        throw cancellation;
                    }
                }
                if (position == 2L * pageBytes) {
                    later.incrementAndGet();
                }
                System.arraycopy(data, (int) position, target, offset, length);
                return length;
            }
        }

        ExecutorService executor = Executors.newFixedThreadPool(4);
        ExecutorService ownerPool =
                onePermit ? new SemaphoredDelegatingExecutor(executor, 1, false) : executor;
        try (GlobalIndexReader reader =
                        indexer.createReader(
                                ignored -> new Positioned(), files, 16, null, ownerPool);
                GlobalIndexReader waiter =
                        indexer.createReader(
                                ignored -> new Positioned(), files, 16, null, executor)) {
            CompletableFuture<?> owner = reader.visitBBoxIntersects(ref, 0, 0, batch ? 15 : 3, 0);
            try {
                assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
                int x = cancel ? 0 : 8;
                CompletableFuture<Optional<GlobalIndexResult>> other =
                        waiter.visitBBoxIntersects(ref, x, 0, x + 3, 0);
                if (cancel) {
                    assertThatThrownBy(() -> other.get(100, TimeUnit.MILLISECONDS))
                            .isInstanceOf(TimeoutException.class);
                    // Interrupting another waiter must not wait for or cancel the shared load.
                    ExecutorService stopping = Executors.newFixedThreadPool(1);
                    try (GlobalIndexReader extra =
                            indexer.createReader(
                                    ignored -> new Positioned(), files, 16, null, stopping)) {
                        CompletableFuture<?> waiting = extra.visitBBoxIntersects(ref, 0, 0, 3, 0);
                        assertThatThrownBy(() -> waiting.get(100, TimeUnit.MILLISECONDS))
                                .isInstanceOf(TimeoutException.class);
                        stopping.shutdownNow();
                        assertThatThrownBy(() -> waiting.get(3, TimeUnit.SECONDS))
                                .hasRootCauseInstanceOf(InterruptedIOException.class);
                        assertThat(owner).isNotDone();
                        assertThat(other).isNotDone();
                    } finally {
                        stopping.shutdownNow();
                    }
                    release.countDown();
                    assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS))
                            .hasRootCause(cancellation);
                }
                assertThat(other.get(5, TimeUnit.SECONDS).get().results().getLongCardinality())
                        .isEqualTo(4);
            } finally {
                release.countDown();
            }
            if (!cancel) {
                owner.get(10, TimeUnit.SECONDS);
                assertThat(later).hasValue(1);
            }
            assertThat(first).hasValue(cancel ? 2 : 1);
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWaitersShareFailedPage(boolean coalesced) throws Exception {
        checkFailedLoad(coalesced, false, false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCancelledRetryReleasesOtherWaiters(boolean finalFailure) throws Exception {
        checkFailedLoad(true, true, finalFailure);
    }

    private void checkFailedLoad(boolean coalesced, boolean cancelRetry, boolean finalFailure)
            throws Exception {
        int pageBytes = RTreeIndexFile.pageBytes(4);
        RTreeGlobalIndexer indexer = indexer(4, 100);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            for (int i = 0; i < 16; i++) {
                int y = coalesced ? 0 : (i / 4) % 2;
                writer.write(BoundingBox.of(i, y, i, y), i);
            }
            files = metas(writer.finish());
        }
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        CountDownLatch failedPage = new CountDownLatch(1);
        CountDownLatch retryStarted = new CountDownLatch(1);
        CountDownLatch finishRetry = new CountDownLatch(1);
        CountDownLatch joined = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        class Positioned extends MemoryInput implements VectoredReadable {
            Positioned() {
                super(data);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length)
                    throws IOException {
                if (finalFailure && position == pageBytes && length == pageBytes) {
                    // The late reader has joined the retry of page 2 and is reading page 1.
                    joined.countDown();
                    assertThat(awaitUninterruptibly(resume, 10, TimeUnit.SECONDS)).isTrue();
                }
                if (position <= 2L * pageBytes && position + length > 2L * pageBytes) {
                    int attempt = attempts.incrementAndGet();
                    if (attempt == 2 && coalesced) {
                        retryStarted.countDown();
                        assertThat(awaitUninterruptibly(finishRetry, 10, TimeUnit.SECONDS))
                                .isTrue();
                        if (cancelRetry) {
                            throw new ClosedByInterruptException();
                        }
                    }
                    if (cancelRetry && attempt > 2) {
                        if (finalFailure) {
                            throw new IOException("Retry failed");
                        }
                        System.arraycopy(data, (int) position, target, offset, length);
                        return length;
                    }
                    failedPage.countDown();
                    assertThat(awaitUninterruptibly(release, 10, TimeUnit.SECONDS)).isTrue();
                    if (!coalesced) {
                        // A timeout without a thread interrupt is still a shared read failure.
                        throw new SocketTimeoutException("Unreadable page 2");
                    }
                    throw new IOException("Unreadable page 2");
                }
                System.arraycopy(data, (int) position, target, offset, length);
                return length;
            }
        }

        ExecutorService executor = Executors.newFixedThreadPool(8);
        try (GlobalIndexReader reader =
                indexer.createReader(ignored -> new Positioned(), files, 16, null, executor)) {
            CompletableFuture<?> batch = reader.visitBBoxIntersects(ref, 0, 0, 15, 0);
            List<CompletableFuture<?>> waiters = new ArrayList<>();
            try {
                assertThat(failedPage.await(10, TimeUnit.SECONDS)).isTrue();
                for (int i = 0; i < 6; i++) {
                    waiters.add(reader.visitBBoxIntersects(ref, 8, 0, 11, 0));
                }
                for (CompletableFuture<?> waiter : waiters) {
                    assertThatThrownBy(() -> waiter.get(50, TimeUnit.MILLISECONDS))
                            .isInstanceOf(TimeoutException.class);
                }
            } finally {
                release.countDown();
            }
            if (coalesced) {
                // A new batch arriving during the single-page retry must also join it.
                try {
                    assertThat(retryStarted.await(10, TimeUnit.SECONDS)).isTrue();
                    CompletableFuture<?> late = reader.visitBBoxIntersects(ref, 4, 0, 11, 0);
                    if (finalFailure) {
                        assertThat(joined.await(10, TimeUnit.SECONDS)).isTrue();
                        finishRetry.countDown();
                        // Let all early waiters observe the permanent failure before the
                        // late reader reaches page 2. It must not initiate a fourth read.
                        for (CompletableFuture<?> waiter : waiters) {
                            assertThatThrownBy(() -> waiter.get(5, TimeUnit.SECONDS))
                                    .isInstanceOf(ExecutionException.class);
                        }
                        assertThat(attempts).hasValue(3);
                    } else {
                        assertThatThrownBy(() -> late.get(100, TimeUnit.MILLISECONDS))
                                .isInstanceOf(TimeoutException.class);
                        assertThat(attempts).hasValue(2);
                    }
                    waiters.add(late);
                } finally {
                    resume.countDown();
                    finishRetry.countDown();
                }
            }
            if (cancelRetry) {
                assertThatThrownBy(() -> batch.get(10, TimeUnit.SECONDS))
                        .hasRootCauseMessage("Unreadable page 2");
                int cancelled = 0;
                int failed = 0;
                for (CompletableFuture<?> waiter : waiters) {
                    try {
                        waiter.get(10, TimeUnit.SECONDS);
                    } catch (ExecutionException failure) {
                        Throwable cause = failure;
                        while (cause.getCause() != null) {
                            cause = cause.getCause();
                        }
                        if (cause instanceof ClosedByInterruptException) {
                            cancelled++;
                        } else {
                            assertThat(cause)
                                    .isInstanceOf(IOException.class)
                                    .hasMessage("Retry failed");
                            failed++;
                        }
                    }
                }
                assertThat(cancelled).isEqualTo(1);
                assertThat(failed).isEqualTo(finalFailure ? waiters.size() - 1 : 0);
                assertThat(attempts).hasValue(3);
                return;
            }
            waiters.add(batch);
            for (CompletableFuture<?> waiter : waiters) {
                assertThatThrownBy(() -> waiter.get(10, TimeUnit.SECONDS))
                        .hasRootCauseMessage("Unreadable page 2");
            }
            // A failed multi-page read cannot identify the bad page. Allow one shared retry.
            assertThat(attempts).hasValue(coalesced ? 2 : 1);
            assertThat(
                            reader.visitBBoxIntersects(ref, 0, 0, 3, 0)
                                    .get(10, TimeUnit.SECONDS)
                                    .get()
                                    .results()
                                    .toRangeList())
                    .containsExactly(new Range(0, 3));
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 100})
    void testShareInFlightPagesBeforeAllocatingBuffers(int cachePages) throws Exception {
        int leafSize = RTreeIndexFile.pageBytes(4);
        RTreeGlobalIndexer indexer = indexer(4, cachePages);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            for (int i = 0; i < 16; i++) {
                writer.write(BoundingBox.of(i, 0, i, 0), i);
            }
            files = metas(writer.finish());
        }
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        boolean overlap = cachePages > 1;
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch firstPage = new CountDownLatch(1);
        AtomicInteger firstReads = new AtomicInteger();
        AtomicInteger allocated = new AtomicInteger();
        class Positioned extends MemoryInput implements VectoredReadable {
            Positioned() {
                super(data);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length) {
                if (position == 0) {
                    firstReads.incrementAndGet();
                    allocated.set(target.length);
                    firstPage.countDown();
                }
                if (position == (overlap ? leafSize : 0)) {
                    reading.countDown();
                    assertThat(awaitUninterruptibly(release, 10, TimeUnit.SECONDS)).isTrue();
                }
                System.arraycopy(data, (int) position, target, offset, length);
                return length;
            }
        }

        ExecutorService executor = Executors.newFixedThreadPool(2);
        long budget = (long) cachePages * leafSize;
        GlobalIndexCache cache = new GlobalIndexCache(budget, budget);
        GlobalIndexFileReader source = ignored -> new Positioned();
        try (GlobalIndexReader reader =
                        indexer.createReader(source, files, 16, null, executor, cache);
                GlobalIndexReader other =
                        indexer(4, cachePages)
                                .createReader(source, files, 16, null, executor, cache)) {
            CompletableFuture<Optional<GlobalIndexResult>> first =
                    reader.visitBBoxIntersects(ref, overlap ? 4 : 0, 0, overlap ? 15 : 3, 0);
            CompletableFuture<Optional<GlobalIndexResult>> second;
            try {
                assertThat(reading.await(10, TimeUnit.SECONDS)).isTrue();
                second = other.visitBBoxIntersects(ref, 0, 0, overlap ? 15 : 3, 0);
                assertThat(firstPage.await(10, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> second.get(100, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
            } finally {
                release.countDown();
            }
            assertThat(first.get(10, TimeUnit.SECONDS).get().results().getLongCardinality())
                    .isEqualTo(overlap ? 12 : 4);
            assertThat(second.get(10, TimeUnit.SECONDS).get().results().getLongCardinality())
                    .isEqualTo(overlap ? 16 : 4);
            assertThat(firstReads).hasValue(1);
            assertThat(allocated).hasValue(leafSize);
        } finally {
            executor.shutdownNow();
        }
    }

    private void checkConcurrentPageReads(boolean singlePage, boolean failBatch) throws Exception {
        int pageBytes = RTreeIndexFile.pageBytes(4);
        RTreeGlobalIndexer indexer = indexer(4, 100);
        List<GlobalIndexIOMeta> files;
        try (RTreeIndexWriter writer = indexer.createWriter(output)) {
            for (int i = 0; i < 16; i++) {
                // Select disjoint pages 0 and 2 for the failing batch.
                int y = failBatch ? (i / 4) % 2 : 0;
                writer.write(BoundingBox.of(i, y, i, y), i);
            }
            files = metas(writer.finish());
        }
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(files.get(0).filePath().toUri()));
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        AtomicInteger leafBytes = new AtomicInteger();
        class Positioned extends MemoryInput implements VectoredReadable {
            Positioned() {
                super(data);
            }

            @Override
            public int pread(long position, byte[] target, int offset, int length)
                    throws IOException {
                if (failBatch && position == 2L * pageBytes) {
                    blocked.countDown();
                    assertThat(awaitUninterruptibly(finish, 10, TimeUnit.SECONDS)).isTrue();
                    throw new IOException("Failed to read page 2");
                }
                if (position < 4L * pageBytes && leafBytes.getAndAdd(length) == 0) {
                    reading.countDown();
                    assertThat(awaitUninterruptibly(release, 10, TimeUnit.SECONDS)).isTrue();
                }
                System.arraycopy(data, (int) position, target, offset, length);
                return length;
            }
        }

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader first =
                        indexer.createReader(
                                ignored -> new Positioned(), files, 16, null, executor);
                GlobalIndexReader second =
                        indexer.createReader(
                                ignored -> new Positioned(), files, 16, null, executor)) {
            CompletableFuture<Optional<GlobalIndexResult>> all =
                    first.visitBBoxIntersects(ref, 0, 0, 15, 0);
            CompletableFuture<Optional<GlobalIndexResult>> subset;
            try {
                assertThat(reading.await(10, TimeUnit.SECONDS)).isTrue();
                subset =
                        failBatch
                                ? second.visitBBoxIntersects(ref, 0, 0, 3, 0)
                                : second.visitBBoxIntersects(ref, 4, 0, singlePage ? 7 : 15, 0);
                assertThatThrownBy(() -> subset.get(100, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
            } finally {
                release.countDown();
            }
            if (failBatch) {
                try {
                    assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();
                    assertThat(subset.get(3, TimeUnit.SECONDS).get().results().toRangeList())
                            .containsExactly(new Range(0, 3));
                    assertThat(all).isNotDone();
                    assertThat(leafBytes).hasValue(pageBytes);
                } finally {
                    finish.countDown();
                }
                assertThatThrownBy(() -> all.get(10, TimeUnit.SECONDS))
                        .hasRootCauseMessage("Failed to read page 2");
                return;
            }
            assertThat(all.get(10, TimeUnit.SECONDS).get().results().getLongCardinality())
                    .isEqualTo(16);
            assertThat(subset.get(10, TimeUnit.SECONDS).get().results().getLongCardinality())
                    .isEqualTo(singlePage ? 4 : 12);
            assertThat(leafBytes).hasValue(4 * pageBytes);
        } finally {
            executor.shutdownNow();
        }
    }

    private RTreeGlobalIndexer indexer(int pageSize, int cachePages) {
        Options options = new Options();
        int blockSize = RTreeIndexFile.pageBytes(pageSize);
        options.set(RTreeIndexOptions.BLOCK_SIZE, MemorySize.ofBytes(blockSize));
        if (cachePages > 1) {
            return new RTreeGlobalIndexer(field, options);
        }
        long bytes = (long) cachePages * blockSize;
        GlobalIndexCache cache = new GlobalIndexCache(bytes, bytes);
        return new RTreeGlobalIndexer(field, options) {
            @Override
            public GlobalIndexReader createReader(
                    GlobalIndexFileReader fileReader,
                    List<GlobalIndexIOMeta> files,
                    long totalRowCount,
                    @Nullable List<Range> rowRanges,
                    ExecutorService executor) {
                return super.createReader(
                        fileReader, files, totalRowCount, rowRanges, executor, cache);
            }
        };
    }

    private List<GlobalIndexIOMeta> write(RTreeGlobalIndexer indexer, List<byte[]> values)
            throws IOException {
        return writeFiles(indexer, values, Integer.MAX_VALUE);
    }

    private List<GlobalIndexIOMeta> writeFiles(
            RTreeGlobalIndexer indexer, List<byte[]> values, int rowsPerFile) throws IOException {
        List<ResultEntry> entries = new ArrayList<>();
        for (int from = 0; from < values.size(); ) {
            int to = from + Math.min(rowsPerFile, values.size() - from);
            try (RTreeIndexWriter writer = indexer.createWriter(output)) {
                List<Pair<byte[], Long>> rows = new ArrayList<>(to - from);
                for (int i = from; i < to; i++) {
                    rows.add(Pair.of(values.get(i), (long) i));
                }
                writeSorted(writer, rows);
                entries.addAll(writer.finish());
            }
            from = to;
        }
        return metas(entries);
    }

    private List<GlobalIndexIOMeta> metas(List<ResultEntry> entries) throws IOException {
        List<GlobalIndexIOMeta> files = new ArrayList<>();
        for (ResultEntry entry : entries) {
            Path path = new Path(entry.filePath());
            files.add(
                    new GlobalIndexIOMeta(
                            path, io.getFileSize(path), entry.rowCount(), entry.meta()));
        }
        return files;
    }

    private GlobalIndexReader reader(
            RTreeGlobalIndexer indexer, List<GlobalIndexIOMeta> files, long rows) {
        return indexer.createReader(input, files, rows, null, newDirectExecutorService());
    }

    private static void assertRows(
            CompletableFuture<Optional<GlobalIndexResult>> result, List<Long> expected) {
        List<Long> actual = new ArrayList<>();
        for (long row : result.join().get().results()) {
            actual.add(row);
        }
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    private static class MemoryInput extends SeekableInputStream {
        final byte[] bytes;
        final AtomicInteger reads = new AtomicInteger();
        int position;
        volatile boolean closed;

        MemoryInput(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public void seek(long desired) {
            position = (int) desired;
        }

        @Override
        public long getPos() {
            return position;
        }

        @Override
        public int read(byte[] target, int offset, int length) {
            reads.incrementAndGet();
            int count = Math.min(length, bytes.length - position);
            if (count == 0) {
                return -1;
            }
            System.arraycopy(bytes, position, target, offset, count);
            position += count;
            return count;
        }

        @Override
        public int read() {
            return position < bytes.length ? bytes[position++] & 255 : -1;
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
