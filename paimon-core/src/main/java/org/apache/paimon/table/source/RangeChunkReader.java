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
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.reader.ScoreRecordReader;
import org.apache.paimon.utils.IOFunction;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;

import static org.apache.paimon.utils.ThreadPoolUtils.createCachedThreadPool;

/** Bridges a range visitor to a pull reader without accumulating an entire range result. */
final class RangeChunkReader<T> implements ScoreRecordReader<InternalRow> {

    private static final int MAX_QUEUED_CHUNKS = 2;
    private static final int MAX_PRODUCERS = Runtime.getRuntime().availableProcessors();
    private static final ThreadPoolExecutor PRODUCERS =
            createCachedThreadPool(
                    MAX_PRODUCERS, "paimon-vector-range", new ArrayBlockingQueue<>(MAX_PRODUCERS));

    private final Deque<T> pending = new ArrayDeque<>(MAX_QUEUED_CHUNKS);
    private final FutureTask<Void> search;
    private final Runnable runSearch;
    private final CompletableFuture<Void> producerExited = new CompletableFuture<>();
    private final ThreadPoolExecutor executor;
    private final IOFunction<T, RecordReader<InternalRow>> openChunk;
    private boolean started;
    private boolean closed;
    @Nullable private RecordReader<InternalRow> current;

    RangeChunkReader(Producer<T> producer, IOFunction<T, RecordReader<InternalRow>> openChunk) {
        this(producer, openChunk, PRODUCERS);
    }

    RangeChunkReader(
            Producer<T> producer,
            IOFunction<T, RecordReader<InternalRow>> openChunk,
            ThreadPoolExecutor executor) {
        this.openChunk = openChunk;
        this.executor = executor;
        this.search =
                new FutureTask<Void>(
                        () -> {
                            producer.visit(this::offer);
                            return null;
                        }) {
                    @Override
                    protected void done() {
                        synchronized (pending) {
                            pending.notifyAll();
                        }
                    }
                };
        this.runSearch =
                () -> {
                    try {
                        search.run();
                    } finally {
                        producerExited.complete(null);
                    }
                };
    }

    @Nullable
    @Override
    public ScoreRecordIterator<InternalRow> readBatch() throws IOException {
        while (true) {
            RecordReader<InternalRow> reader;
            synchronized (pending) {
                if (closed) {
                    return null;
                }
                if (!started) {
                    executor.execute(runSearch);
                    started = true;
                }
                reader = current;
            }
            if (reader != null) {
                RecordIterator<InternalRow> batch = reader.readBatch();
                if (batch != null) {
                    return (ScoreRecordIterator<InternalRow>) batch;
                }
                closeCurrent();
            }
            T chunk = nextChunk();
            if (chunk == null) {
                return null;
            }
            RecordReader<InternalRow> next = openChunk.apply(chunk);
            synchronized (pending) {
                if (!closed) {
                    current = next;
                    continue;
                }
            }
            next.close();
            return null;
        }
    }

    private void offer(T chunk) throws IOException {
        try {
            synchronized (pending) {
                while (!closed && pending.size() == MAX_QUEUED_CHUNKS) {
                    pending.wait();
                }
                if (closed) {
                    throw new IOException("Vector range reader closed.");
                }
                pending.addLast(chunk);
                pending.notifyAll();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Vector range producer interrupted.", e);
        }
    }

    @Nullable
    private T nextChunk() throws IOException {
        try {
            synchronized (pending) {
                while (!closed && pending.isEmpty() && !search.isDone()) {
                    pending.wait();
                }
                if (closed) {
                    return null;
                }
                T chunk = pending.pollFirst();
                if (chunk != null) {
                    pending.notifyAll();
                    return chunk;
                }
            }
            search.get();
            return null;
        } catch (CancellationException e) {
            return null;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IOException("Vector range search failed.", cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Vector range reader interrupted.", e);
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (pending) {
            if (closed) {
                return;
            }
            closed = true;
            pending.clear();
            pending.notifyAll();
        }
        search.cancel(true);
        try {
            closeCurrent();
        } finally {
            // FutureTask cancellation can complete before the producer releases its resources.
            if (started && !executor.remove(runSearch)) {
                producerExited.join();
            }
        }
    }

    private void closeCurrent() throws IOException {
        RecordReader<InternalRow> reader;
        synchronized (pending) {
            reader = current;
            current = null;
        }
        if (reader != null) {
            reader.close();
        }
    }

    @FunctionalInterface
    interface Producer<T> {
        void visit(ChunkConsumer<T> consumer) throws IOException;
    }

    @FunctionalInterface
    interface ChunkConsumer<T> {
        void accept(T chunk) throws IOException;
    }
}
