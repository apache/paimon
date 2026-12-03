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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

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
    void closeRemovesProducerThatIsStillQueued() throws Exception {
        CountDownLatch producerQueued = new CountDownLatch(1);
        LinkedBlockingQueue<Runnable> queue =
                new LinkedBlockingQueue<Runnable>() {
                    @Override
                    public boolean offer(Runnable task) {
                        boolean accepted = super.offer(task);
                        producerQueued.countDown();
                        return accepted;
                    }
                };
        ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, queue);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        try (RangeChunkReader<Integer> reader =
                new RangeChunkReader<>(
                        consumer -> {
                            throw new AssertionError("Cancelled producer ran.");
                        },
                        chunk -> {
                            throw new AssertionError("Cancelled producer produced a chunk.");
                        },
                        executor)) {
            executor.submit(
                    () -> {
                        releaseWorker.await();
                        return null;
                    });
            CompletableFuture<?> read =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return reader.readBatch();
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            });
            assertThat(producerQueued.await(5, TimeUnit.SECONDS)).isTrue();
            reader.close();
            assertThat(read.get(5, TimeUnit.SECONDS)).isNull();
            assertThat(queue).isEmpty();
        } finally {
            releaseWorker.countDown();
            executor.shutdownNow();
        }
    }
}
