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

package org.apache.paimon.table.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.GeometryIntersectsTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/** Tests for concurrent split evaluation in {@link FilteredRowIdReader}. */
public class FilteredRowIdReaderTest extends TableTestBase {

    @Test
    void testConcurrentSplitReadingMatchesSingleThread() throws Exception {
        FileStoreTable table = createMultiSplitTable("concurrent_matches", 12, 10);
        RowType rowType = table.rowType();
        PredicateBuilder pb = new PredicateBuilder(rowType);
        Predicate spatial =
                pb.equal(
                        new GeometryIntersectsTransform(
                                new FieldRef(3, "geom", rowType.getTypeAt(3)),
                                rectWkb(0.0, 0.0, 5.5, 5.5)),
                        true);
        Predicate filter =
                PredicateBuilder.and(
                        pb.equal(1, BinaryString.fromString("target")),
                        pb.greaterOrEqual(2, 50),
                        spatial);

        RoaringNavigableMap64 candidates = new RoaringNavigableMap64();
        for (long rowId = 0; rowId < 120; rowId++) {
            if (rowId % 3 != 2) {
                candidates.add(rowId);
            }
        }

        FileStoreTable singleThreadTable =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "1"));
        FileStoreTable fourThreadTable =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "4"));
        FileStoreTable overProvisionedTable =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "16"));

        List<Split> splits =
                table.newReadBuilder()
                        .withRowRanges(Collections.singletonList(new Range(0, 119)))
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(12);

        RoaringNavigableMap64 singleResult =
                new FilteredRowIdReader(
                                singleThreadTable,
                                singleThreadTable.latestSnapshot().get(),
                                null,
                                filter)
                        .matchingRowIds(candidates);
        RoaringNavigableMap64 fourThreadResult =
                new FilteredRowIdReader(
                                fourThreadTable,
                                fourThreadTable.latestSnapshot().get(),
                                null,
                                filter)
                        .matchingRowIds(candidates);
        RoaringNavigableMap64 overProvisionedResult =
                new FilteredRowIdReader(
                                overProvisionedTable,
                                overProvisionedTable.latestSnapshot().get(),
                                null,
                                filter)
                        .matchingRowIds(candidates);
        RoaringNavigableMap64 explicitSplitsResult =
                new FilteredRowIdReader(
                                fourThreadTable,
                                fourThreadTable.latestSnapshot().get(),
                                null,
                                filter)
                        .matchingRowIds(candidates, splits);

        RoaringNavigableMap64 expected = new RoaringNavigableMap64();
        for (int file = 0; file < 12; file++) {
            for (int offset = 0; offset < 10; offset++) {
                long rowId = file * 10L + offset;
                boolean insideFence = (file % 10) <= 5;
                boolean isTarget = offset % 2 == 0;
                boolean highScore = offset * 10 >= 50;
                if (candidates.contains(rowId) && insideFence && isTarget && highScore) {
                    expected.add(rowId);
                }
            }
        }

        assertThat(expected.isEmpty()).isFalse();
        assertThat(singleResult).isEqualTo(expected);
        assertThat(fourThreadResult).isEqualTo(expected);
        assertThat(overProvisionedResult).isEqualTo(expected);
        assertThat(explicitSplitsResult).isEqualTo(expected);
    }

    @Test
    void testMultipleSplitsReadConcurrently() throws Exception {
        FileStoreTable base = createMultiSplitTable("concurrent_execution", 6, 4);
        FileStoreTable configured =
                base.copy(Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "4"));

        Set<Path> seenDataFiles = ConcurrentHashMap.newKeySet();
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        CountDownLatch twoConcurrent = new CountDownLatch(2);

        FileIO spyFileIO = spy(configured.fileIO());
        doAnswer(
                        invocation -> {
                            Path path = invocation.getArgument(0);
                            if (path.getName().startsWith("data-") && seenDataFiles.add(path)) {
                                int current = active.incrementAndGet();
                                maxActive.accumulateAndGet(current, Math::max);
                                try {
                                    twoConcurrent.countDown();
                                    twoConcurrent.await(10, TimeUnit.SECONDS);
                                } finally {
                                    active.decrementAndGet();
                                }
                            }
                            return invocation.callRealMethod();
                        })
                .when(spyFileIO)
                .newInputStream(any(Path.class));

        FileStoreTable table =
                new AppendOnlyFileStoreTable(
                                spyFileIO,
                                base.location(),
                                base.schema(),
                                base.catalogEnvironment())
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "4"));
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("target"));
        RoaringNavigableMap64 candidates = new RoaringNavigableMap64();
        candidates.addRange(new Range(0, 23));

        RoaringNavigableMap64 matched =
                new FilteredRowIdReader(table, table.latestSnapshot().get(), null, filter)
                        .matchingRowIds(candidates);

        assertThat(twoConcurrent.getCount()).isZero();
        assertThat(maxActive.get()).isGreaterThanOrEqualTo(2).isLessThanOrEqualTo(4);
        assertThat(seenDataFiles).hasSize(6);
        assertThat(matched.getLongCardinality()).isEqualTo(12L);
    }

    @Test
    void testConcurrentSplitReadFailurePropagates() throws Exception {
        FileStoreTable base = createMultiSplitTable("concurrent_failure", 8, 4);
        FileStoreTable configured =
                base.copy(Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "4"));

        List<Split> splits = configured.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(8);
        String failingFileName = ((DataSplit) splits.get(3)).dataFiles().get(0).fileName();

        FileIO spyFileIO = spy(configured.fileIO());
        doAnswer(
                        invocation -> {
                            Path path = invocation.getArgument(0);
                            if (path.getName().equals(failingFileName)) {
                                throw new IOException("simulated split read failure");
                            }
                            return invocation.callRealMethod();
                        })
                .when(spyFileIO)
                .newInputStream(any(Path.class));

        FileStoreTable table =
                new AppendOnlyFileStoreTable(
                                spyFileIO,
                                base.location(),
                                base.schema(),
                                base.catalogEnvironment())
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "4"));
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("target"));
        RoaringNavigableMap64 candidates = new RoaringNavigableMap64();
        candidates.addRange(new Range(0, 31));

        assertThatThrownBy(
                        () ->
                                new FilteredRowIdReader(
                                                table, table.latestSnapshot().get(), null, filter)
                                        .matchingRowIds(candidates))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Failed to evaluate the row filter on table data.")
                .hasCauseInstanceOf(IOException.class)
                .hasRootCauseMessage("simulated split read failure");
    }

    @Test
    void testConcurrentSplitReadFailsFastWhenAnotherSplitBlocks() throws Exception {
        FileStoreTable base = createMultiSplitTable("concurrent_fail_fast", 4, 4);
        FileStoreTable configured =
                base.copy(Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "2"));

        AtomicReference<Thread> blockedThread = new AtomicReference<>();
        AtomicBoolean failingOnce = new AtomicBoolean(false);
        CountDownLatch blockedStarted = new CountDownLatch(1);
        CountDownLatch blockedInterrupted = new CountDownLatch(1);
        CountDownLatch unblock = new CountDownLatch(1);

        FileIO spyFileIO = spy(configured.fileIO());
        doAnswer(
                        invocation -> {
                            Path path = invocation.getArgument(0);
                            if (path.getName().startsWith("data-")) {
                                if (blockedThread.compareAndSet(null, Thread.currentThread())) {
                                    blockedStarted.countDown();
                                    try {
                                        unblock.await(15, TimeUnit.SECONDS);
                                    } catch (InterruptedException e) {
                                        blockedInterrupted.countDown();
                                        Thread.currentThread().interrupt();
                                        throw new IOException("blocked split interrupted", e);
                                    }
                                } else if (Thread.currentThread() != blockedThread.get()
                                        && failingOnce.compareAndSet(false, true)) {
                                    assertThat(blockedStarted.await(10, TimeUnit.SECONDS)).isTrue();
                                    throw new IOException("fast failure");
                                }
                            }
                            return invocation.callRealMethod();
                        })
                .when(spyFileIO)
                .newInputStream(any(Path.class));

        FileStoreTable table =
                new AppendOnlyFileStoreTable(
                                spyFileIO,
                                base.location(),
                                base.schema(),
                                base.catalogEnvironment())
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "2"));
        Snapshot snapshot = table.latestSnapshot().get();
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("target"));
        RoaringNavigableMap64 candidates = newCandidateRange(0, 15);

        long startNanos = System.nanoTime();
        try {
            assertThatThrownBy(
                            () ->
                                    new FilteredRowIdReader(table, snapshot, null, filter)
                                            .matchingRowIds(candidates))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("Failed to evaluate the row filter on table data.")
                    .hasCauseInstanceOf(IOException.class)
                    .hasRootCauseMessage("fast failure");
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertThat(elapsedMillis).isLessThan(5_000L);
            assertThat(Thread.currentThread().isInterrupted()).isFalse();
            assertThat(blockedInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            unblock.countDown();
        }
    }

    @Test
    void testExternalCallerInterruptCancelsWorkersAndPreservesInterrupt() throws Exception {
        FileStoreTable base = createMultiSplitTable("caller_interrupt_cancels_workers", 4, 4);
        FileStoreTable configured =
                base.copy(Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "2"));

        CountDownLatch workerStarted = new CountDownLatch(1);
        CountDownLatch workerInterrupted = new CountDownLatch(1);
        CountDownLatch unblock = new CountDownLatch(1);

        FileIO spyFileIO = spy(configured.fileIO());
        doAnswer(
                        invocation -> {
                            Path path = invocation.getArgument(0);
                            if (path.getName().startsWith("data-")) {
                                workerStarted.countDown();
                                try {
                                    unblock.await(15, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    workerInterrupted.countDown();
                                    Thread.currentThread().interrupt();
                                    throw new IOException("worker interrupted", e);
                                }
                            }
                            return invocation.callRealMethod();
                        })
                .when(spyFileIO)
                .newInputStream(any(Path.class));

        FileStoreTable table =
                new AppendOnlyFileStoreTable(
                                spyFileIO,
                                base.location(),
                                base.schema(),
                                base.catalogEnvironment())
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "2"));
        Snapshot snapshot = table.latestSnapshot().get();
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("target"));
        RoaringNavigableMap64 candidates = newCandidateRange(0, 15);

        Thread callerThread = Thread.currentThread();
        Thread interrupter =
                new Thread(
                        () -> {
                            try {
                                if (workerStarted.await(10, TimeUnit.SECONDS)) {
                                    callerThread.interrupt();
                                }
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                        });
        interrupter.start();

        long startNanos = System.nanoTime();
        try {
            assertThatThrownBy(
                            () ->
                                    new FilteredRowIdReader(table, snapshot, null, filter)
                                            .matchingRowIds(candidates))
                    .isInstanceOf(RuntimeException.class)
                    .hasCauseInstanceOf(InterruptedException.class);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertThat(elapsedMillis).isLessThan(5_000L);
            assertThat(Thread.interrupted()).isTrue();
            assertThat(workerInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            Thread.interrupted();
            unblock.countDown();
            interrupter.join(5_000L);
        }
    }

    @Test
    void testExternalCallerInterruptPreservedWhenWorkerFails() throws Exception {
        FileStoreTable base = createMultiSplitTable("preserve_caller_interrupt", 4, 4);
        FileStoreTable configured =
                base.copy(Collections.singletonMap(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "2"));

        AtomicBoolean workerOpened = new AtomicBoolean(false);
        CountDownLatch workerEntered = new CountDownLatch(1);
        CountDownLatch callerInterrupted = new CountDownLatch(1);

        FileIO spyFileIO = spy(configured.fileIO());
        doAnswer(
                        invocation -> {
                            Path path = invocation.getArgument(0);
                            if (path.getName().startsWith("data-")
                                    && workerOpened.compareAndSet(false, true)) {
                                workerEntered.countDown();
                                try {
                                    callerInterrupted.await(10, TimeUnit.SECONDS);
                                } catch (InterruptedException ignored) {
                                    Thread.currentThread().interrupt();
                                }
                                throw new IOException("worker failure");
                            }
                            return invocation.callRealMethod();
                        })
                .when(spyFileIO)
                .newInputStream(any(Path.class));

        FileStoreTable table =
                new AppendOnlyFileStoreTable(
                                spyFileIO,
                                base.location(),
                                base.schema(),
                                base.catalogEnvironment())
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "2"));
        Snapshot snapshot = table.latestSnapshot().get();
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("target"));
        RoaringNavigableMap64 candidates = newCandidateRange(0, 15);

        Thread callerThread = Thread.currentThread();
        Thread interrupter =
                new Thread(
                        () -> {
                            try {
                                if (workerEntered.await(10, TimeUnit.SECONDS)) {
                                    callerThread.interrupt();
                                    callerInterrupted.countDown();
                                }
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                        });
        interrupter.start();

        try {
            assertThatThrownBy(
                            () ->
                                    new FilteredRowIdReader(table, snapshot, null, filter)
                                            .matchingRowIds(candidates))
                    .isInstanceOf(RuntimeException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
            callerInterrupted.countDown();
            interrupter.join(5_000L);
        }
    }

    @Test
    void testEmptyInputsAndInvalidThreadNum() throws Exception {
        FileStoreTable table = createMultiSplitTable("empty_and_invalid", 2, 2);
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("target"));
        FilteredRowIdReader reader =
                new FilteredRowIdReader(table, table.latestSnapshot().get(), null, filter);

        assertThat(reader.matchingRowIds(new RoaringNavigableMap64()).isEmpty()).isTrue();
        RoaringNavigableMap64 candidates = RoaringNavigableMap64.bitmapOf(0L, 1L);
        assertThat(reader.matchingRowIds(candidates, Collections.emptyList()).isEmpty()).isTrue();

        Map<String, String> badOptions = new HashMap<>();
        badOptions.put(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "0");
        FileStoreTable badTable = table.copy(badOptions);
        assertThatThrownBy(
                        () ->
                                new FilteredRowIdReader(
                                                badTable,
                                                badTable.latestSnapshot().get(),
                                                null,
                                                filter)
                                        .matchingRowIds(candidates))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.GLOBAL_INDEX_THREAD_NUM.key());
    }

    @Test
    void testConcurrentReadFromGlobalIndexPoolDoesNotDeadlock() throws Exception {
        FileStoreTable table =
                createMultiSplitTable("nested_pool_no_deadlock", 6, 4)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "2"));
        Snapshot snapshot = table.latestSnapshot().get();
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("target"));

        // Saturate every thread of a bounded pool simultaneously before either caller submits
        // helper tasks back into the same pool. Use separate candidate bitmaps per caller because
        // Roaring64NavigableMap lazily populates internal caches on first cardinality/isEmpty
        // check.
        ExecutorService saturatedPool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch bothEntered = new CountDownLatch(2);
            Future<RoaringNavigableMap64> first =
                    saturatedPool.submit(
                            () -> {
                                RoaringNavigableMap64 candidates = newCandidateRange(0, 23);
                                bothEntered.countDown();
                                assertThat(bothEntered.await(10, TimeUnit.SECONDS)).isTrue();
                                return new FilteredRowIdReader(table, snapshot, null, filter)
                                        .matchingRowIds(candidates, null, saturatedPool);
                            });
            Future<RoaringNavigableMap64> second =
                    saturatedPool.submit(
                            () -> {
                                RoaringNavigableMap64 candidates = newCandidateRange(0, 23);
                                bothEntered.countDown();
                                assertThat(bothEntered.await(10, TimeUnit.SECONDS)).isTrue();
                                return new FilteredRowIdReader(table, snapshot, null, filter)
                                        .matchingRowIds(candidates, null, saturatedPool);
                            });

            assertThat(first.get(15, TimeUnit.SECONDS).getLongCardinality()).isEqualTo(12L);
            assertThat(second.get(15, TimeUnit.SECONDS).getLongCardinality()).isEqualTo(12L);
        } finally {
            saturatedPool.shutdownNow();
        }

        ExecutorService singleThreadPool = Executors.newSingleThreadExecutor();
        try {
            RoaringNavigableMap64 singleWorkerResult =
                    new FilteredRowIdReader(table, snapshot, null, filter)
                            .matchingRowIds(newCandidateRange(0, 23), null, singleThreadPool);
            assertThat(singleWorkerResult.getLongCardinality()).isEqualTo(12L);
        } finally {
            singleThreadPool.shutdownNow();
        }

        ExecutorService pool = GlobalIndexReadThreadPool.getExecutorService(2);
        Future<RoaringNavigableMap64> first =
                pool.submit(
                        () ->
                                new FilteredRowIdReader(table, snapshot, null, filter)
                                        .matchingRowIds(newCandidateRange(0, 23)));
        Future<RoaringNavigableMap64> second =
                pool.submit(
                        () ->
                                new FilteredRowIdReader(table, snapshot, null, filter)
                                        .matchingRowIds(newCandidateRange(0, 23)));

        assertThat(first.get(15, TimeUnit.SECONDS).getLongCardinality()).isEqualTo(12L);
        assertThat(second.get(15, TimeUnit.SECONDS).getLongCardinality()).isEqualTo(12L);
    }

    private static RoaringNavigableMap64 newCandidateRange(long from, long to) {
        RoaringNavigableMap64 candidates = new RoaringNavigableMap64();
        candidates.addRange(new Range(from, to));
        return candidates;
    }

    private FileStoreTable createMultiSplitTable(String name, int numFiles, int rowsPerFile)
            throws Exception {
        Identifier id = identifier(name);
        catalog.createTable(
                id,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("category", DataTypes.STRING())
                        .column("score", DataTypes.INT())
                        .column("geom", DataTypes.GEOMETRY())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b")
                        .option(CoreOptions.SOURCE_SPLIT_OPEN_FILE_COST.key(), "1 b")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        for (int file = 0; file < numFiles; file++) {
            try (BatchTableWrite write = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                for (int offset = 0; offset < rowsPerFile; offset++) {
                    int rowId = file * rowsPerFile + offset;
                    double coord = file % 10;
                    write.write(
                            GenericRow.of(
                                    rowId,
                                    BinaryString.fromString(offset % 2 == 0 ? "target" : "other"),
                                    offset * 10,
                                    pointWkb(coord, coord)));
                }
                commit.commit(write.prepareCommit());
            }
        }
        return table;
    }

    private static byte[] pointWkb(double x, double y) {
        return ByteBuffer.allocate(21)
                .order(ByteOrder.LITTLE_ENDIAN)
                .put((byte) 1)
                .putInt(1)
                .putDouble(x)
                .putDouble(y)
                .array();
    }

    private static byte[] rectWkb(double minX, double minY, double maxX, double maxY) {
        double[][] ring = {{minX, minY}, {maxX, minY}, {maxX, maxY}, {minX, maxY}, {minX, minY}};
        ByteBuffer buf =
                ByteBuffer.allocate(1 + 4 + 4 + 4 + ring.length * 16)
                        .order(ByteOrder.LITTLE_ENDIAN);
        buf.put((byte) 1);
        buf.putInt(3);
        buf.putInt(1);
        buf.putInt(ring.length);
        for (double[] pt : ring) {
            buf.putDouble(pt[0]);
            buf.putDouble(pt[1]);
        }
        return buf.array();
    }
}
