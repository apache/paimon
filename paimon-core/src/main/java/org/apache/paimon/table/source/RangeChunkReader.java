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
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.ThreadUtils.newDaemonThreadFactory;

/**
 * Bridges a range visitor to a pull reader without accumulating an entire range result.
 *
 * <p>Active producers share a bounded pool. When a paused consumer fills its local queue and
 * another reader needs a producer slot, the parked producer yields its slot and closes its search
 * resources; reading past the buffered chunks resumes the search from the reader's saved progress.
 */
final class RangeChunkReader<T> implements ScoreRecordReader<InternalRow> {

    private static final int MAX_QUEUED_CHUNKS = 2;
    private static final int DEFAULT_MAX_PRODUCERS =
            Math.min(16, Math.max(2, Runtime.getRuntime().availableProcessors()));
    private static final ProducerPool DEFAULT_POOL = new ProducerPool(DEFAULT_MAX_PRODUCERS);

    private final Deque<T> pending = new ArrayDeque<>(MAX_QUEUED_CHUNKS);
    private final Producer<T> producer;
    private final Consumer<T> onChunkQueued;
    private final IOFunction<T, RecordReader<InternalRow>> openChunk;
    private final ProducerPool pool;

    private boolean scheduled;
    private boolean running;
    private boolean yieldRequested;
    private boolean exhausted;
    private boolean closed;
    @Nullable private Thread producerThread;
    @Nullable private Throwable failure;
    @Nullable private RecordReader<InternalRow> current;

    RangeChunkReader(Producer<T> producer, IOFunction<T, RecordReader<InternalRow>> openChunk) {
        this(producer, chunk -> {}, openChunk, DEFAULT_POOL);
    }

    RangeChunkReader(
            Producer<T> producer,
            Consumer<T> onChunkQueued,
            IOFunction<T, RecordReader<InternalRow>> openChunk) {
        this(producer, onChunkQueued, openChunk, DEFAULT_POOL);
    }

    RangeChunkReader(
            Producer<T> producer,
            Consumer<T> onChunkQueued,
            IOFunction<T, RecordReader<InternalRow>> openChunk,
            ProducerPool pool) {
        this.producer = producer;
        this.onChunkQueued = onChunkQueued;
        this.openChunk = openChunk;
        this.pool = pool;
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

    private void runPass() {
        Thread.interrupted();
        boolean earlyExit = false;
        synchronized (pending) {
            scheduled = false;
            if (closed || exhausted || failure != null) {
                pending.notifyAll();
                earlyExit = true;
            } else {
                running = true;
                yieldRequested = false;
                producerThread = Thread.currentThread();
            }
        }
        if (earlyExit) {
            pool.onPassFinished();
            return;
        }
        boolean completed = false;
        Throwable unhandled = null;
        try {
            producer.visit(this::offer);
            completed = true;
        } catch (ProducerYielded yielded) {
            // Unwound cleanly to release open search handles for another waiting reader.
        } catch (Throwable t) {
            unhandled = t;
        } finally {
            synchronized (pending) {
                running = false;
                producerThread = null;
                yieldRequested = false;
                // Clear any close-triggered interrupt under `pending` before handoff to the pool.
                Thread.interrupted();
                if (!closed) {
                    if (unhandled != null) {
                        failure = unhandled;
                    } else if (completed) {
                        exhausted = true;
                    }
                }
                pending.notifyAll();
            }
            pool.onPassFinished();
        }
    }

    private void offer(T chunk) throws IOException {
        while (true) {
            synchronized (pending) {
                if (closed) {
                    throw new IOException("Vector range reader closed.");
                }
                if (pending.size() < MAX_QUEUED_CHUNKS) {
                    onChunkQueued.accept(chunk);
                    pending.addLast(chunk);
                    pending.notifyAll();
                    return;
                }
                if (yieldRequested) {
                    throw ProducerYielded.INSTANCE;
                }
            }
            if (!pool.tryPark(this)) {
                throw ProducerYielded.INSTANCE;
            }
            try {
                synchronized (pending) {
                    while (!closed && !yieldRequested && pending.size() == MAX_QUEUED_CHUNKS) {
                        pending.wait();
                    }
                    if (closed) {
                        throw new IOException("Vector range reader closed.");
                    }
                    if (yieldRequested && pending.size() == MAX_QUEUED_CHUNKS) {
                        throw ProducerYielded.INSTANCE;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Vector range producer interrupted.", e);
            } finally {
                pool.unpark(this);
            }
        }
    }

    @Nullable
    private T nextChunk() throws IOException {
        try {
            while (true) {
                boolean needsSchedule = false;
                synchronized (pending) {
                    if (closed) {
                        return null;
                    }
                    T chunk = pending.pollFirst();
                    if (chunk != null) {
                        pending.notifyAll();
                        return chunk;
                    }
                    if (failure != null) {
                        rethrowFailure(failure);
                    }
                    if (exhausted) {
                        return null;
                    }
                    if (!running && !scheduled) {
                        scheduled = true;
                        needsSchedule = true;
                    } else {
                        pending.wait();
                    }
                }
                if (needsSchedule) {
                    pool.schedule(this);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Vector range reader interrupted.", e);
        }
    }

    private static void rethrowFailure(Throwable cause) throws IOException {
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
    }

    boolean isClosed() {
        synchronized (pending) {
            return closed;
        }
    }

    void requestYield() {
        synchronized (pending) {
            if (running && !closed) {
                yieldRequested = true;
                pending.notifyAll();
            }
        }
    }

    void onScheduleAborted() {
        synchronized (pending) {
            scheduled = false;
            pending.notifyAll();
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
            if (producerThread != null) {
                producerThread.interrupt();
            }
            pending.notifyAll();
        }
        if (pool.cancel(this)) {
            onScheduleAborted();
        }
        try {
            closeCurrent();
        } finally {
            boolean interrupted = false;
            synchronized (pending) {
                while (running || scheduled) {
                    try {
                        pending.wait();
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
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

    private static final class ProducerYielded extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private static final ProducerYielded INSTANCE = new ProducerYielded();

        private ProducerYielded() {
            super(null, null, false, false);
        }
    }

    /** Bounds concurrent producer threads and open search handles across pull readers. */
    static final class ProducerPool {
        private final int maxProducers;
        private final ThreadPoolExecutor workers;
        private final Deque<RangeChunkReader<?>> runnable = new ArrayDeque<>();
        private final Deque<RangeChunkReader<?>> parked = new ArrayDeque<>();
        private int activeProducers;

        ProducerPool(int maxProducers) {
            checkArgument(maxProducers > 0, "maxProducers must be positive.");
            this.maxProducers = maxProducers;
            this.workers =
                    new ThreadPoolExecutor(
                            maxProducers,
                            maxProducers,
                            60L,
                            TimeUnit.SECONDS,
                            new LinkedBlockingQueue<>(),
                            newDaemonThreadFactory("paimon-vector-range"));
            this.workers.allowCoreThreadTimeOut(true);
        }

        int liveThreadCount() {
            return workers.getPoolSize();
        }

        void schedule(RangeChunkReader<?> reader) {
            if (reader.isClosed()) {
                reader.onScheduleAborted();
                return;
            }
            RangeChunkReader<?> toRun = null;
            RangeChunkReader<?> toEvict = null;
            synchronized (this) {
                if (reader.isClosed()) {
                    reader.onScheduleAborted();
                    return;
                }
                if (activeProducers < maxProducers) {
                    activeProducers++;
                    toRun = reader;
                } else {
                    runnable.addLast(reader);
                    toEvict = parked.pollFirst();
                }
            }
            if (toRun != null) {
                workers.execute(toRun::runPass);
            } else if (toEvict != null) {
                toEvict.requestYield();
            }
        }

        boolean tryPark(RangeChunkReader<?> reader) {
            synchronized (this) {
                if (!runnable.isEmpty()) {
                    return false;
                }
                parked.addLast(reader);
                return true;
            }
        }

        void unpark(RangeChunkReader<?> reader) {
            synchronized (this) {
                parked.remove(reader);
            }
        }

        boolean cancel(RangeChunkReader<?> reader) {
            synchronized (this) {
                parked.remove(reader);
                return runnable.remove(reader);
            }
        }

        void onPassFinished() {
            RangeChunkReader<?> next = null;
            RangeChunkReader<?> toEvict = null;
            synchronized (this) {
                while (!runnable.isEmpty() && next == null) {
                    RangeChunkReader<?> candidate = runnable.pollFirst();
                    if (candidate.isClosed()) {
                        candidate.onScheduleAborted();
                    } else {
                        next = candidate;
                    }
                }
                if (next == null) {
                    activeProducers--;
                } else if (!runnable.isEmpty()) {
                    toEvict = parked.pollFirst();
                }
            }
            if (next != null) {
                workers.execute(next::runPass);
            }
            if (toEvict != null) {
                toEvict.requestYield();
            }
        }

        void shutdown() {
            workers.shutdownNow();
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
