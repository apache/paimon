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

package org.apache.paimon.io;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.ReadBufferIOException;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.InterruptedByTimeoutException;
import java.nio.file.Files;
import java.util.Collections;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipError;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DataFileRecordReader}. */
class DataFileRecordReaderTest {

    private static final RowType ROW_TYPE = RowType.builder().field("a", DataTypes.INT()).build();

    @Test
    void testCreateReaderDoesNotIgnoreReadBufferFailure(@TempDir java.nio.file.Path dir)
            throws IOException {
        Path path = new Path(Files.createFile(dir.resolve("data.parquet")).toUri());
        IOException failure =
                new ReadBufferIOException("Read buffer failed", new IOException("Null IO stream"));
        FormatReaderFactory factory =
                context -> {
                    throw failure;
                };
        assertThatThrownBy(() -> newReader(LocalFileIO.create(), path, factory, true, false))
                .isSameAs(failure);
    }

    @Test
    void testCreateReaderDoesNotIgnoreInterruptionOrTimeout(@TempDir java.nio.file.Path dir)
            throws IOException {
        Path path = new Path(Files.createFile(dir.resolve("data.parquet")).toUri());

        Throwable[] nonIgnorable =
                new Throwable[] {
                    new InterruptedIOException("interrupted"),
                    new SocketTimeoutException("timed out"),
                    new InterruptedByTimeoutException(),
                    new AsynchronousCloseException(),
                    new ClosedChannelException(),
                    new ConnectTimeoutException("connect timed out"),
                    new ClosedByInterruptException(),
                    new AsynchronousCloseException(),
                    new ClosedChannelException(),
                    new CancellationException("cancelled"),
                    new UncheckedIOException(new SocketTimeoutException("wrapped timeout")),
                    new IOException(new InterruptedException("interrupted")),
                    new IOException(new TimeoutException("timed out"))
                };
        for (Throwable failure : nonIgnorable) {
            AtomicInteger existsCalls = new AtomicInteger();
            FileIO io = countingExistsIO(existsCalls);
            FormatReaderFactory factory =
                    context -> {
                        if (failure instanceof IOException) {
                            throw (IOException) failure;
                        }
                        throw (RuntimeException) failure;
                    };
            assertThatThrownBy(() -> newReader(io, path, factory, true, true)).isSameAs(failure);
            assertThat(existsCalls).hasValue(0);
        }

        // A plain IOException on an already-interrupted thread is also not treated as corruption.
        AtomicInteger existsCalls = new AtomicInteger();
        IOException plainFailure = new IOException("aborted");
        FormatReaderFactory factory =
                context -> {
                    Thread.currentThread().interrupt();
                    throw plainFailure;
                };
        try {
            assertThatThrownBy(
                            () ->
                                    newReader(
                                            countingExistsIO(existsCalls),
                                            path,
                                            factory,
                                            true,
                                            true))
                    .isSameAs(plainFailure);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(existsCalls).hasValue(0);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testReadBatchDoesNotIgnoreInterruptionOrTimeout(@TempDir java.nio.file.Path dir)
            throws IOException {
        Path path = new Path(Files.createFile(dir.resolve("data.parquet")).toUri());
        for (IOException failure :
                new IOException[] {
                    new InterruptedIOException("interrupted"),
                    new SocketTimeoutException("timed out"),
                    new InterruptedByTimeoutException(),
                    new AsynchronousCloseException(),
                    new ClosedChannelException(),
                    new ConnectTimeoutException("connect timed out")
                }) {
            FileRecordReader<InternalRow> inner =
                    new FileRecordReader<InternalRow>() {
                        @Override
                        public FileRecordIterator<InternalRow> readBatch() throws IOException {
                            throw failure;
                        }

                        @Override
                        public void close() {}
                    };
            try (DataFileRecordReader reader =
                    newReader(LocalFileIO.INSTANCE, path, ctx -> inner, true, false)) {
                assertThatThrownBy(reader::readBatch).isSameAs(failure);
            }
        }
    }

    @Test
    void testRowIteratorDoesNotIgnoreInterruptionOrTimeout(@TempDir java.nio.file.Path dir)
            throws IOException {
        Path path = new Path(Files.createFile(dir.resolve("data.csv")).toUri());
        for (IOException failure :
                new IOException[] {
                    new InterruptedIOException("interrupted"),
                    new SocketTimeoutException("timed out"),
                    new InterruptedByTimeoutException(),
                    new AsynchronousCloseException(),
                    new ClosedChannelException(),
                    new ConnectTimeoutException("connect timed out")
                }) {
            FileRecordReader<InternalRow> inner = singleBatchRowReader(path, failure, failure);
            try (DataFileRecordReader reader =
                    newReader(LocalFileIO.INSTANCE, path, ctx -> inner, true, false)) {
                FileRecordIterator<InternalRow> batch = reader.readBatch();
                assertThat(batch).isNotNull();
                assertThat(batch.next().getInt(0)).isEqualTo(1);
                assertThatThrownBy(batch::next).isSameAs(failure);
                assertThatThrownBy(batch::skip).isSameAs(failure);
            }
        }
    }

    @Test
    void testCyclicCauseChainDoesNotHang(@TempDir java.nio.file.Path dir) throws IOException {
        Path path = new Path(Files.createFile(dir.resolve("cyclic.parquet")).toUri());
        IOException a = new IOException("a");
        IOException b = new IOException("b");
        a.initCause(b);
        b.initCause(a);
        try (DataFileRecordReader reader =
                newReader(
                        LocalFileIO.INSTANCE,
                        path,
                        ctx -> {
                            throw a;
                        },
                        true,
                        false)) {
            assertThat(reader.readBatch()).isNull();
        }
    }

    @Test
    void testGenuineCorruptionIsStillIgnored(@TempDir java.nio.file.Path dir) throws IOException {
        Path path = new Path(Files.createFile(dir.resolve("corrupt.parquet")).toUri());
        try (DataFileRecordReader openCorrupt =
                newReader(
                        LocalFileIO.INSTANCE,
                        path,
                        ctx -> {
                            throw new ZipError("corrupt zip");
                        },
                        true,
                        false)) {
            assertThat(openCorrupt.readBatch()).isNull();
        }

        FileRecordReader<InternalRow> midFileCorrupt =
                singleBatchRowReader(path, new IOException("truncated"), new IOException("skip"));
        try (DataFileRecordReader reader =
                newReader(LocalFileIO.INSTANCE, path, ctx -> midFileCorrupt, true, false)) {
            FileRecordIterator<InternalRow> batch = reader.readBatch();
            assertThat(batch).isNotNull();
            assertThat(batch.next().getInt(0)).isEqualTo(1);
            assertThat(batch.next()).isNull();
        }
    }

    private static DataFileRecordReader newReader(
            FileIO io,
            Path path,
            FormatReaderFactory factory,
            boolean ignoreCorrupt,
            boolean ignoreLost)
            throws IOException {
        return new DataFileRecordReader(
                ROW_TYPE,
                factory,
                new FormatReaderContext(io, path, 10, null, null),
                ignoreCorrupt,
                ignoreLost,
                null,
                null,
                null,
                false,
                null,
                -1,
                Collections.emptyMap());
    }

    private static FileIO countingExistsIO(AtomicInteger existsCalls) {
        return new LocalFileIO() {
            @Override
            public boolean exists(Path path) throws IOException {
                existsCalls.incrementAndGet();
                return super.exists(path);
            }
        };
    }

    private static FileRecordReader<InternalRow> singleBatchRowReader(
            Path path, IOException nextFailure, IOException skipFailure) {
        return new FileRecordReader<InternalRow>() {
            private boolean served;

            @Override
            public FileRecordIterator<InternalRow> readBatch() {
                if (served) {
                    return null;
                }
                served = true;
                return new FileRecordIterator<InternalRow>() {
                    private int index;

                    @Override
                    public long returnedPosition() {
                        return index;
                    }

                    @Override
                    public Path filePath() {
                        return path;
                    }

                    @Override
                    public InternalRow next() throws IOException {
                        if (index == 0) {
                            index++;
                            return GenericRow.of(1);
                        }
                        throw nextFailure;
                    }

                    @Override
                    public boolean skip() throws IOException {
                        throw skipFailure;
                    }

                    @Override
                    public void releaseBatch() {}
                };
            }

            @Override
            public void close() {}
        };
    }

    private static final class ConnectTimeoutException extends InterruptedIOException {
        private ConnectTimeoutException(String message) {
            super(message);
        }
    }
}
