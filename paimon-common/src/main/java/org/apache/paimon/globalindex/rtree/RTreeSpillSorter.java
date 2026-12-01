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

import org.apache.paimon.globalindex.rtree.RTreeSpillBuffer.Codec;
import org.apache.paimon.globalindex.rtree.RTreeSpillBuffer.Cursor;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Sorts bounded runs on local disk and streams the final merge. */
final class RTreeSpillSorter<T> implements Closeable {

    private static final int MERGE_FAN_IN = 32;

    private final int memoryRows;
    private final Codec<T> codec;
    private final Comparator<T> comparator;
    private final List<T> batch = new ArrayList<>();
    private final List<RTreeSpillBuffer<T>> runs = new ArrayList<>();
    private boolean sealed;

    RTreeSpillSorter(int memoryRows, Codec<T> codec, Comparator<T> comparator) {
        checkArgument(memoryRows > 0, "R-tree sort buffer must hold at least one row.");
        this.memoryRows = memoryRows;
        this.codec = codec;
        this.comparator = comparator;
    }

    void add(T value) throws IOException {
        checkState(!sealed, "Cannot append to a sealed R-tree sorter.");
        if (batch.size() == memoryRows) {
            spillBatch();
        }
        batch.add(value);
    }

    Cursor<T> open() throws IOException {
        sealed = true;
        if (runs.isEmpty()) {
            batch.sort(comparator);
            return RTreeSpillBuffer.inMemory(batch);
        }
        if (!batch.isEmpty()) {
            spillBatch();
        }
        while (runs.size() > MERGE_FAN_IN) {
            List<RTreeSpillBuffer<T>> sources = new ArrayList<>(runs.subList(0, MERGE_FAN_IN));
            RTreeSpillBuffer<T> merged = newRun();
            try (Cursor<T> cursor = new MergeCursor(sources)) {
                for (T value = cursor.next(); value != null; value = cursor.next()) {
                    merged.add(value);
                }
            }
            merged.seal();
            closeAll(sources);
            runs.subList(0, MERGE_FAN_IN).clear();
        }
        return new MergeCursor(runs);
    }

    private void spillBatch() throws IOException {
        batch.sort(comparator);
        RTreeSpillBuffer<T> run = newRun();
        for (T value : batch) {
            run.add(value);
        }
        run.seal();
        batch.clear();
    }

    private RTreeSpillBuffer<T> newRun() {
        RTreeSpillBuffer<T> run = new RTreeSpillBuffer<>(0, codec);
        runs.add(run);
        return run;
    }

    @Override
    public void close() throws IOException {
        sealed = true;
        batch.clear();
        closeAll(runs);
        runs.clear();
    }

    private final class MergeCursor implements Cursor<T> {
        private final List<Cursor<T>> sources = new ArrayList<>();
        private final PriorityQueue<Head> heap =
                new PriorityQueue<>((a, b) -> comparator.compare(a.value, b.value));

        private MergeCursor(List<RTreeSpillBuffer<T>> inputs) throws IOException {
            try {
                for (RTreeSpillBuffer<T> input : inputs) {
                    Cursor<T> cursor = input.open();
                    sources.add(cursor);
                    T value = cursor.next();
                    if (value != null) {
                        heap.add(new Head(cursor, value));
                    }
                }
            } catch (IOException | RuntimeException e) {
                try {
                    close();
                } catch (IOException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw e;
            }
        }

        @Nullable
        @Override
        public T next() throws IOException {
            Head head = heap.poll();
            if (head == null) {
                return null;
            }
            T value = head.value;
            T next = head.cursor.next();
            if (next != null) {
                head.value = next;
                heap.add(head);
            }
            return value;
        }

        @Override
        public void close() throws IOException {
            heap.clear();
            closeAll(sources);
        }
    }

    private final class Head {
        private final Cursor<T> cursor;
        private T value;

        private Head(Cursor<T> cursor, T value) {
            this.cursor = cursor;
            this.value = value;
        }
    }

    static void closeAll(Iterable<? extends Closeable> closeables) throws IOException {
        IOException failure = null;
        for (Closeable closeable : closeables) {
            try {
                closeable.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
