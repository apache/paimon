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

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.reader.ScoreRecordReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests the lifecycle of a bounded range result reader. */
class RangeChunkReaderTest {

    @Test
    @Timeout(10)
    @SuppressWarnings("unchecked")
    void readsFirstChunkBeforeProducerFinishesAndWakesItOnClose() throws Exception {
        ScoreRecordReader<InternalRow> chunkReader = mock(ScoreRecordReader.class);
        ScoreRecordIterator<InternalRow> batch = mock(ScoreRecordIterator.class);
        when(chunkReader.readBatch()).thenReturn(batch);
        CountDownLatch offeringFourthChunk = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        try (RangeChunkReader<Integer> reader =
                new RangeChunkReader<>(
                        consumer -> {
                            try {
                                consumer.accept(1);
                                consumer.accept(2);
                                consumer.accept(3);
                                offeringFourthChunk.countDown();
                                consumer.accept(4);
                            } finally {
                                finished.countDown();
                            }
                        },
                        chunk -> chunkReader)) {
            assertThat(reader.readBatch()).isSameAs(batch);
            assertThat(offeringFourthChunk.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(finished.getCount()).isOne();
            // A consumer may switch to a different reader while this producer waits for space.
            ScoreRecordReader<InternalRow> otherChunks = mock(ScoreRecordReader.class);
            when(otherChunks.readBatch()).thenReturn(batch);
            try (RangeChunkReader<Integer> other =
                    new RangeChunkReader<>(consumer -> consumer.accept(1), chunk -> otherChunks)) {
                assertThat(other.readBatch()).isSameAs(batch);
            }
            verify(otherChunks).close();
        }
        assertThat(finished.await(5, TimeUnit.SECONDS)).isTrue();
        verify(chunkReader).close();
    }

    @Test
    @Timeout(10)
    void signalsEmptyResultsAndPreservesProducerFailures() throws Exception {
        try (RangeChunkReader<Integer> empty =
                new RangeChunkReader<>(
                        consumer -> {},
                        chunk -> {
                            throw new AssertionError("Empty search opened a chunk.");
                        })) {
            assertThat(empty.readBatch()).isNull();
        }

        IOException failure = new IOException("Producer failed");
        try (RangeChunkReader<Integer> failed =
                new RangeChunkReader<>(
                        consumer -> {
                            throw failure;
                        },
                        chunk -> {
                            throw new AssertionError("Failed search opened a chunk.");
                        })) {
            assertThatThrownBy(failed::readBatch).isSameAs(failure);
        }

        for (Throwable cause :
                new Throwable[] {
                    new IllegalArgumentException("Invalid query"), new AssertionError("Failed")
                }) {
            try (RangeChunkReader<Integer> failed =
                    new RangeChunkReader<>(
                            consumer -> {
                                if (cause instanceof RuntimeException) {
                                    throw (RuntimeException) cause;
                                }
                                throw (Error) cause;
                            },
                            chunk -> {
                                throw new AssertionError("Failed search opened a chunk.");
                            })) {
                assertThatThrownBy(failed::readBatch).isSameAs(cause);
            }
        }
    }

    @Test
    @Timeout(10)
    @SuppressWarnings("unchecked")
    void closeWaitsForProducerCleanup() throws Exception {
        ScoreRecordReader<InternalRow> chunkReader = mock(ScoreRecordReader.class);
        ScoreRecordIterator<InternalRow> batch = mock(ScoreRecordIterator.class);
        when(chunkReader.readBatch()).thenReturn(batch);
        CountDownLatch cleanupStarted = new CountDownLatch(1);
        CountDownLatch releaseCleanup = new CountDownLatch(1);
        RangeChunkReader<Integer> reader =
                new RangeChunkReader<>(
                        consumer -> {
                            consumer.accept(1);
                            try {
                                new CountDownLatch(1).await();
                            } catch (InterruptedException expected) {
                                cleanupStarted.countDown();
                                try {
                                    releaseCleanup.await();
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException(interrupted);
                                }
                            }
                        },
                        chunk -> chunkReader);
        assertThat(reader.readBatch()).isSameAs(batch);
        CompletableFuture<Void> closed =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                reader.close();
                            } catch (IOException e) {
                                throw new UncheckedIOException(e);
                            }
                        });
        try {
            assertThat(cleanupStarted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> closed.get(100, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);
        } finally {
            releaseCleanup.countDown();
            closed.get(5, TimeUnit.SECONDS);
        }
        verify(chunkReader).close();
    }

    @Test
    @Timeout(10)
    void closeBeforeFirstReadSkipsSearch() throws Exception {
        try (RangeChunkReader<Integer> reader =
                new RangeChunkReader<>(
                        consumer -> {
                            throw new AssertionError("Closed reader started a search.");
                        },
                        chunk -> {
                            throw new AssertionError("Closed reader opened a chunk.");
                        })) {
            reader.close();
            assertThat(reader.readBatch()).isNull();
        }
    }

    @Test
    @Timeout(15)
    @SuppressWarnings("unchecked")
    void boundsConcurrentProducersAndOpenResourcesAcrossInterleavedReaders() throws Exception {
        int readerCount = 48;
        int chunksPerReader = 5;
        int maxProducers = 2;
        RangeChunkReader.ProducerPool pool = new RangeChunkReader.ProducerPool(maxProducers);
        AtomicInteger openSearchHandles = new AtomicInteger();
        AtomicInteger peakOpenSearchHandles = new AtomicInteger();
        List<RangeChunkReader<Integer>> readers = new ArrayList<>(readerCount);
        List<List<Integer>> delivered = new ArrayList<>(readerCount);
        try {
            for (int r = 0; r < readerCount; r++) {
                Set<Integer> emitted = new HashSet<>();
                List<Integer> received = new ArrayList<>();
                delivered.add(received);
                readers.add(
                        new RangeChunkReader<>(
                                consumer -> {
                                    int live = openSearchHandles.incrementAndGet();
                                    peakOpenSearchHandles.accumulateAndGet(live, Math::max);
                                    try {
                                        for (int c = 0; c < chunksPerReader; c++) {
                                            if (!emitted.contains(c)) {
                                                consumer.accept(c);
                                            }
                                        }
                                    } finally {
                                        openSearchHandles.decrementAndGet();
                                    }
                                },
                                emitted::add,
                                chunk -> {
                                    ScoreRecordReader<InternalRow> chunkReader =
                                            mock(ScoreRecordReader.class);
                                    ScoreRecordIterator<InternalRow> batch =
                                            mock(ScoreRecordIterator.class);
                                    when(chunkReader.readBatch())
                                            .thenAnswer(
                                                    inv -> {
                                                        received.add(chunk);
                                                        return batch;
                                                    })
                                            .thenReturn(null);
                                    return chunkReader;
                                },
                                pool));
            }

            // Interleave one batch at a time across all 48 readers until all complete.
            for (int round = 0; round <= chunksPerReader; round++) {
                for (int r = 0; r < readerCount; r++) {
                    ScoreRecordIterator<InternalRow> batch = readers.get(r).readBatch();
                    if (round < chunksPerReader) {
                        assertThat(batch).isNotNull();
                    } else {
                        assertThat(batch).isNull();
                    }
                    assertThat(pool.liveThreadCount()).isLessThanOrEqualTo(maxProducers);
                    assertThat(openSearchHandles.get()).isLessThanOrEqualTo(maxProducers);
                }
            }

            assertThat(peakOpenSearchHandles.get()).isLessThanOrEqualTo(maxProducers);
            for (int r = 0; r < readerCount; r++) {
                assertThat(delivered.get(r)).containsExactly(0, 1, 2, 3, 4);
            }
        } finally {
            for (RangeChunkReader<Integer> reader : readers) {
                reader.close();
            }
            pool.shutdown();
        }
        assertThat(openSearchHandles.get()).isZero();
    }

    @Test
    @Timeout(15)
    @SuppressWarnings("unchecked")
    void closeDoesNotInterruptNextReaderOnSharedSingleWorkerPool() throws Exception {
        RangeChunkReader.ProducerPool pool = new RangeChunkReader.ProducerPool(1);
        try {
            for (int round = 0; round < 64; round++) {
                AtomicReference<Thread> threadA = new AtomicReference<>();
                AtomicReference<Thread> bCaller = new AtomicReference<>();
                CountDownLatch aQueued = new CountDownLatch(1);
                CountDownLatch bCalling = new CountDownLatch(1);
                CountDownLatch releaseA = new CountDownLatch(1);
                CountDownLatch bStarted = new CountDownLatch(1);
                CountDownLatch aClosed = new CountDownLatch(1);

                RangeChunkReader<Integer> readerA =
                        new RangeChunkReader<>(
                                consumer -> {
                                    threadA.set(Thread.currentThread());
                                    consumer.accept(1);
                                    aQueued.countDown();
                                    try {
                                        releaseA.await();
                                    } catch (InterruptedException ignored) {
                                        // Expected when close() wins the race before A exits.
                                    }
                                },
                                ignored -> {},
                                chunk -> {
                                    ScoreRecordReader<InternalRow> r =
                                            mock(ScoreRecordReader.class);
                                    ScoreRecordIterator<InternalRow> b =
                                            mock(ScoreRecordIterator.class);
                                    when(r.readBatch()).thenReturn(b).thenReturn(null);
                                    return r;
                                },
                                pool);

                RangeChunkReader<Integer> readerB =
                        new RangeChunkReader<>(
                                consumer -> {
                                    assertThat(Thread.currentThread()).isSameAs(threadA.get());
                                    assertThat(Thread.currentThread().isInterrupted()).isFalse();
                                    bStarted.countDown();
                                    try {
                                        assertThat(aClosed.await(5, TimeUnit.SECONDS)).isTrue();
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        throw new IOException(
                                                "Unrelated reader B interrupted by A.close().", e);
                                    }
                                    assertThat(Thread.currentThread().isInterrupted()).isFalse();
                                    consumer.accept(42);
                                },
                                ignored -> {},
                                chunk -> {
                                    ScoreRecordReader<InternalRow> r =
                                            mock(ScoreRecordReader.class);
                                    ScoreRecordIterator<InternalRow> b =
                                            mock(ScoreRecordIterator.class);
                                    when(r.readBatch()).thenReturn(b).thenReturn(null);
                                    return r;
                                },
                                pool);

                assertThat(readerA.readBatch()).isNotNull();
                assertThat(aQueued.await(5, TimeUnit.SECONDS)).isTrue();

                // Queue B on the single-worker pool while A still holds the worker thread.
                CompletableFuture<ScoreRecordIterator<InternalRow>> bFirstBatch =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    bCaller.set(Thread.currentThread());
                                    bCalling.countDown();
                                    try {
                                        return readerB.readBatch();
                                    } catch (IOException e) {
                                        throw new UncheckedIOException(e);
                                    }
                                });
                assertThat(bCalling.await(5, TimeUnit.SECONDS)).isTrue();
                while (bCaller.get().getState() != Thread.State.WAITING) {
                    Thread.yield();
                }

                // Race A exiting its pass with A.close() while B is queued for the same worker.
                releaseA.countDown();
                if ((round & 1) == 1) {
                    Thread.yield();
                }
                readerA.close();
                aClosed.countDown();

                assertThat(bStarted.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(bFirstBatch.get(5, TimeUnit.SECONDS)).isNotNull();
                assertThat(readerB.readBatch()).isNull();
                readerB.close();
            }
        } finally {
            pool.shutdown();
        }
    }
}
