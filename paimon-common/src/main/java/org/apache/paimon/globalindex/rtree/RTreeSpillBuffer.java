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

import javax.annotation.Nullable;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkState;

/** A repeatable stream of build records, backed by a local file when it outgrows memory. */
final class RTreeSpillBuffer<T> implements Closeable {

    private final int memoryRows;
    private final Codec<T> codec;
    private final @Nullable SpillBudget budget;
    private final int recordBytes;
    private final List<T> memory = new ArrayList<>();
    private @Nullable Path file;
    private @Nullable DataOutputStream output;
    private boolean sealed;
    private int size;
    private long spillBytes;

    RTreeSpillBuffer(int memoryRows, Codec<T> codec) {
        this(memoryRows, codec, null, 0);
    }

    RTreeSpillBuffer(
            int memoryRows, Codec<T> codec, @Nullable SpillBudget budget, int recordBytes) {
        this.memoryRows = memoryRows;
        this.codec = codec;
        this.budget = budget;
        this.recordBytes = recordBytes;
    }

    void add(T value) throws IOException {
        checkState(!sealed, "Cannot append to a sealed R-tree build buffer.");
        if (output == null && memory.size() == memoryRows) {
            Path directory = budget == null ? null : budget.directory;
            file =
                    directory == null
                            ? Files.createTempFile("paimon-rtree-", ".run")
                            : Files.createTempFile(directory, "paimon-rtree-", ".run");
            output = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(file)));
            for (T record : memory) {
                writeRecord(output, record);
            }
            memory.clear();
        }
        if (output == null) {
            memory.add(value);
        } else {
            writeRecord(output, value);
        }
        size++;
    }

    private void writeRecord(DataOutputStream output, T value) throws IOException {
        if (budget != null) {
            budget.reserve(recordBytes);
            spillBytes += recordBytes;
        }
        codec.write(output, value);
    }

    int size() {
        return size;
    }

    Cursor<T> open() throws IOException {
        seal();
        if (file == null) {
            return inMemory(memory);
        }
        DataInputStream input =
                new DataInputStream(new BufferedInputStream(Files.newInputStream(file)));
        return new Cursor<T>() {
            private int remaining = size;

            @Nullable
            @Override
            public T next() throws IOException {
                if (remaining == 0) {
                    return null;
                }
                remaining--;
                return codec.read(input);
            }

            @Override
            public void close() throws IOException {
                input.close();
            }
        };
    }

    void seal() throws IOException {
        sealed = true;
        closeOutput();
    }

    static <T> Cursor<T> inMemory(List<T> records) {
        Iterator<T> iterator = records.iterator();
        return () -> iterator.hasNext() ? iterator.next() : null;
    }

    private void closeOutput() throws IOException {
        if (output != null) {
            DataOutputStream stream = output;
            output = null;
            stream.close();
        }
    }

    @Override
    public void close() throws IOException {
        sealed = true;
        memory.clear();
        try {
            closeOutput();
        } finally {
            if (file != null) {
                Files.deleteIfExists(file);
                file = null;
                if (budget != null) {
                    budget.used -= spillBytes;
                    spillBytes = 0;
                }
            }
        }
    }

    static final class SpillBudget {
        private final @Nullable Path directory;
        private final long limit;
        private long used;

        SpillBudget(@Nullable Path directory, long limit) {
            this.directory = directory;
            this.limit = limit;
        }

        private void reserve(int bytes) throws IOException {
            if (bytes > limit - used) {
                throw new IOException(
                        "R-tree build exceeded the configured spill disk budget of "
                                + limit
                                + " bytes.");
            }
            used += bytes;
        }
    }

    interface Codec<T> {
        void write(DataOutputStream output, T value) throws IOException;

        T read(DataInputStream input) throws IOException;
    }

    @FunctionalInterface
    interface Cursor<T> extends Closeable {
        @Nullable
        T next() throws IOException;

        @Override
        default void close() throws IOException {}
    }
}
