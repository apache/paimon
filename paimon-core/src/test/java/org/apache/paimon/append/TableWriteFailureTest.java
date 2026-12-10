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

package org.apache.paimon.append;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.compression.CompressOptions;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fileindex.FileIndexOptions;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.PositionOutputStreamWrapper;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.BundleRecords;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.memory.HeapMemorySegmentPool;
import org.apache.paimon.operation.BlobFileContext;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.LongCounter;
import org.apache.paimon.utils.SinkWriter;
import org.apache.paimon.utils.StatsCollectorFactories;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for reusing table writers after a write or close failure. */
class TableWriteFailureTest {

    private static final RowType SCHEMA =
            RowType.builder()
                    .field("id", DataTypes.INT())
                    .field("payload", DataTypes.BLOB())
                    .build();
    private static final byte[] PAYLOAD = new byte[] {1, 2, 3};

    @TempDir java.nio.file.Path tempDir;

    @ParameterizedTest
    @ValueSource(strings = {"blob", "blob-consumer", "parquet", "primary-key-blob"})
    void testStreamWriteRejectsRetryAfterCloseFailure(String mode) throws Exception {
        boolean blob = !mode.equals("parquet");
        boolean consumer = mode.equals("blob-consumer");
        boolean primaryKey = mode.equals("primary-key-blob");
        IOException failure = new IOException("Injected file close failure");
        FailingFileIO fileIO =
                new FailingFileIO(
                        failure, primaryKey ? ".managed.blob" : blob ? ".blob" : ".parquet");
        Options options = new Options();
        options.set(CoreOptions.WRITE_ONLY, true);
        options.set(CoreOptions.TARGET_FILE_ROW_NUM, 2L);
        options.set(CoreOptions.FILE_COMPRESSION, "none");
        options.set(CoreOptions.WRITE_BUFFER_FOR_APPEND, false);
        options.set(CoreOptions.ASYNC_FILE_WRITE, false);
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, blob && !primaryKey);
        options.set(CoreOptions.ROW_TRACKING_ENABLED, blob && !primaryKey);
        if (primaryKey) {
            options.set(CoreOptions.BUCKET, 1);
            options.set(CoreOptions.BLOB_FIELD, "payload");
        }
        Path tablePath = new Path(tempDir.toUri());
        new FileSystemSchemaManager(fileIO, tablePath)
                .createTable(
                        new Schema(
                                (blob ? SCHEMA : SCHEMA.project("id")).getFields(),
                                Collections.emptyList(),
                                primaryKey
                                        ? Collections.singletonList("id")
                                        : Collections.emptyList(),
                                options.toMap(),
                                null));
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath);
        StreamWriteBuilder builder = table.newStreamWriteBuilder();

        try (StreamTableWrite write = builder.newWrite()) {
            if (consumer) {
                write.withBlobConsumer((field, descriptor) -> false);
            }
            write.write(row(0, blob));
            write.write(row(1, blob));
            List<java.nio.file.Path> priorFiles = dataFiles();
            assertThat(priorFiles).hasSize(blob && !primaryKey ? 2 : 1);
            write.write(row(2, blob));
            fileIO.failClose = true;

            assertThatThrownBy(() -> write.prepareCommit(false, 0)).isSameAs(failure);
            assertThat(priorFiles)
                    .allSatisfy(
                            file ->
                                    assertThat(Files.exists(file))
                                            .isEqualTo(
                                                    consumer && file.toString().endsWith(".blob")));
            // A custom application catches the error and retries with the same writer.
            assertThatThrownBy(() -> write.prepareCommit(false, 0)).hasCause(failure);
            assertThatThrownBy(() -> write.prepareCommit(false, 1)).hasCause(failure);
            assertThatThrownBy(() -> write.write(row(3, blob))).hasCause(failure);
            assertThat(table.snapshotManager().latestSnapshotId()).isNull();
        }

        fileIO.failClose = false;
        try (StreamTableWrite write = builder.newWrite();
                StreamTableCommit commit = builder.newCommit()) {
            // Recover by replaying uncommitted rows into a new writer.
            for (int id = 0; id < 3; id++) {
                write.write(row(id, blob));
            }
            commit.commit(0, write.prepareCommit(false, 0));
            write.write(row(3, blob));
            commit.commit(1, write.prepareCommit(false, 1));
        }
        ReadBuilder read = table.newReadBuilder();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            List<Integer> ids = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        ids.add(row.getInt(0));
                        if (blob) {
                            assertThat(row.getBlob(1).toData()).isEqualTo(PAYLOAD);
                        }
                    });
            assertThat(ids).containsExactlyInAnyOrder(0, 1, 2, 3);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"write", "close"})
    void testFailedWriterRejectsReuseAndAllowsClose(String operation) throws Exception {
        boolean writeFailure = operation.equals("write");
        RuntimeException failure =
                new IllegalStateException("Injected blob " + operation + " failure");
        FailingFileIO fileIO = new FailingFileIO(failure);
        DedicatedFormatRollingFileWriter writer = createWriter(fileIO, writeFailure);
        writer.write(row(0));
        writer.write(row(1));
        List<java.nio.file.Path> priorFiles = dataFiles();
        assertThat(priorFiles).hasSize(2);

        if (writeFailure) {
            fileIO.failWrite = true;
            assertThatThrownBy(() -> writer.write(row(2))).isSameAs(failure);
        } else {
            writer.write(row(2));
            fileIO.failClose = true;
            assertThatThrownBy(writer::close).isSameAs(failure);
        }
        for (java.nio.file.Path file : priorFiles) {
            assertThat(Files.exists(file))
                    .isEqualTo(writeFailure && file.toString().endsWith(".blob"));
        }
        writer.close();
        writer.close();
        assertThatThrownBy(writer::result).hasCause(failure);
        assertThatThrownBy(() -> writer.write(row(3))).hasCause(failure);
        writer.abort();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAbortRejectsResultAndReuse(boolean closeBeforeAbort) throws Exception {
        DedicatedFormatRollingFileWriter writer =
                createWriter(new FailingFileIO(new IOException("unused")), false);
        try {
            writer.write(row(0));
            writer.write(row(1));
            List<DataFileMeta> results = null;
            if (closeBeforeAbort) {
                writer.close();
                results = writer.result();
                assertThat(results).hasSize(2);
                assertThatThrownBy(() -> writer.write(row(2)))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> writer.writeBundle(new EmptyBundleRecords()))
                        .isInstanceOf(IllegalStateException.class);
                assertThat(writer.result()).hasSize(2);
            }
            writer.abort();
            if (results != null) {
                assertThat(results).isEmpty();
            }
            assertThatThrownBy(writer::result).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> writer.write(row(2)))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> writer.writeBundle(new EmptyBundleRecords()))
                    .isInstanceOf(IllegalStateException.class);
            writer.close();
            writer.close();
            assertThatThrownBy(writer::result).isInstanceOf(IllegalStateException.class);
            assertThat(dataFiles()).isEmpty();
        } finally {
            writer.abort();
        }
    }

    @Test
    void testAbortRetriesFailedDeletion() throws Exception {
        IOException failure = new IOException("Injected blob write failure");
        FailingFileIO fileIO = new FailingFileIO(failure);
        DedicatedFormatRollingFileWriter writer = createWriter(fileIO, false);
        try {
            writer.write(row(0));
            writer.write(row(1));
            List<java.nio.file.Path> rolledFiles = dataFiles();
            assertThat(rolledFiles).hasSize(2);
            java.nio.file.Path rolledFile = rolledFiles.get(0);
            fileIO.failDeletePath = new Path(rolledFile.toUri());
            fileIO.failWrite = true;
            assertThatThrownBy(() -> writer.write(row(2))).isSameAs(failure);
            assertThat(Files.exists(rolledFile)).isTrue();
            assertThatThrownBy(writer::result).hasCause(failure);
            writer.abort();
            assertThat(dataFiles()).isEmpty();
        } finally {
            writer.abort();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"runtime", "error", "abort-failure"})
    void testBufferedFailureAbortsPartialFiles(String mode) throws Exception {
        Throwable failure =
                mode.equals("error")
                        ? new AssertionError("Injected buffer conversion failure")
                        : new IllegalArgumentException("Injected buffer conversion failure");
        RuntimeException abortFailure = new IllegalStateException("Injected abort failure");
        FailingFileIO fileIO = new FailingFileIO(failure);
        if (mode.equals("abort-failure")) {
            fileIO.abortFailure = abortFailure;
        }
        DedicatedFormatRollingFileWriter writer = createWriter(fileIO, false);
        SinkWriter.BufferedSinkWriter<InternalRow> sink =
                new SinkWriter.BufferedSinkWriter<>(
                        () -> writer,
                        row -> row,
                        row -> {
                            if (row.getInt(0) == 3) {
                                if (failure instanceof Error) {
                                    throw (Error) failure;
                                }
                                throw (RuntimeException) failure;
                            }
                            return row;
                        },
                        null,
                        SCHEMA,
                        false,
                        new MemorySize(1024 * 1024),
                        CompressOptions.defaultOptions());
        sink.setMemoryPool(new HeapMemorySegmentPool(1024 * 1024, 1024));
        try {
            for (int id = 0; id < 4; id++) {
                assertThat(sink.write(row(id))).isTrue();
            }
            assertThatThrownBy(sink::flush).isSameAs(failure);
            assertThat(writer.recordCount()).isEqualTo(3);
            assertThatThrownBy(writer::result).isInstanceOf(IllegalStateException.class);
            if (mode.equals("abort-failure")) {
                assertThat(failure.getSuppressed()).containsExactly(abortFailure);
                writer.abort();
            }
            assertThat(dataFiles()).isEmpty();
        } finally {
            sink.close();
            fileIO.abortFailure = null;
            writer.abort();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBundleIteratorFailureRejectsPartialResults(boolean failHasNext) throws Exception {
        RuntimeException failure = new IllegalStateException("Injected bundle iterator failure");
        DedicatedFormatRollingFileWriter writer = createWriter(new FailingFileIO(failure), false);
        BundleRecords bundle =
                new BundleRecords() {
                    @Override
                    public Iterator<InternalRow> iterator() {
                        return new Iterator<InternalRow>() {
                            private int index;

                            @Override
                            public boolean hasNext() {
                                if (index == 3 && failHasNext) {
                                    throw failure;
                                }
                                return index < 4;
                            }

                            @Override
                            public InternalRow next() {
                                if (index == 3 && !failHasNext) {
                                    throw failure;
                                }
                                return row(index++);
                            }
                        };
                    }

                    @Override
                    public long rowCount() {
                        return 4;
                    }
                };
        // The first two rows roll successfully; the third belongs to the current file.
        assertThatThrownBy(() -> writer.writeBundle(bundle)).isSameAs(failure);
        assertThat(writer.recordCount()).isEqualTo(3);
        writer.close();
        assertThatThrownBy(writer::result).hasCause(failure);
        assertThat(dataFiles()).isEmpty();
        assertThatThrownBy(() -> writer.write(row(4))).hasCause(failure);
        assertThatThrownBy(() -> writer.writeBundle(bundle)).hasCause(failure);
        writer.abort();
    }

    private DedicatedFormatRollingFileWriter createWriter(FailingFileIO fileIO, boolean consumer) {
        CoreOptions options = new CoreOptions(new Options());
        BlobFileContext context = BlobFileContext.create(SCHEMA, options);
        if (consumer) {
            context.withBlobConsumer((field, descriptor) -> false);
        }
        return new DedicatedFormatRollingFileWriter(
                fileIO,
                0,
                FileFormat.fromIdentifier("parquet", new Options()),
                null,
                Long.MAX_VALUE,
                Long.MAX_VALUE,
                Long.MAX_VALUE,
                2L,
                SCHEMA,
                new DataFilePathFactory(
                        new Path(tempDir.toUri()),
                        "parquet",
                        "data-",
                        "changelog",
                        false,
                        null,
                        null),
                LongCounter::new,
                "none",
                new StatsCollectorFactories(options),
                new FileIndexOptions(),
                FileSource.APPEND,
                false,
                context,
                false);
    }

    private static GenericRow row(int id) {
        return row(id, true);
    }

    private static GenericRow row(int id, boolean blob) {
        return blob ? GenericRow.of(id, new BlobData(PAYLOAD)) : GenericRow.of(id);
    }

    private List<java.nio.file.Path> dataFiles() throws IOException {
        try (Stream<java.nio.file.Path> files = Files.walk(tempDir)) {
            return files.filter(Files::isRegularFile)
                    .filter(
                            file ->
                                    file.toString().endsWith(".parquet")
                                            || file.toString().endsWith(".blob"))
                    .collect(Collectors.toList());
        }
    }

    private static class EmptyBundleRecords implements BundleRecords {
        @Override
        public Iterator<InternalRow> iterator() {
            return Collections.emptyIterator();
        }

        @Override
        public long rowCount() {
            return 0;
        }
    }

    private static class FailingFileIO extends LocalFileIO {
        private final Throwable failure;
        private final String suffix;
        private boolean failWrite;
        private boolean failClose;
        private RuntimeException abortFailure;
        private Path failDeletePath;

        private FailingFileIO(Throwable failure) {
            this(failure, ".blob");
        }

        private FailingFileIO(Throwable failure, String suffix) {
            this.failure = failure;
            this.suffix = suffix;
        }

        @Override
        public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                throws IOException {
            PositionOutputStream out = super.newOutputStream(path, overwrite);
            if (!path.getName().endsWith(suffix)) {
                return out;
            }
            return new PositionOutputStreamWrapper(out) {
                @Override
                public void write(byte[] bytes) throws IOException {
                    write(bytes, 0, bytes.length);
                }

                @Override
                public void write(byte[] bytes, int offset, int length) throws IOException {
                    if (failWrite) {
                        fail();
                    }
                    super.write(bytes, offset, length);
                }

                @Override
                public void close() throws IOException {
                    super.close();
                    if (failClose) {
                        fail();
                    }
                }
            };
        }

        @Override
        public boolean delete(Path path, boolean recursive) throws IOException {
            if (path.equals(failDeletePath)) {
                failDeletePath = null;
                throw new IOException("Injected temporary delete failure");
            }
            return super.delete(path, recursive);
        }

        @Override
        public void deleteQuietly(Path path) {
            if (abortFailure != null) {
                RuntimeException failure = abortFailure;
                abortFailure = null;
                throw failure;
            }
            super.deleteQuietly(path);
        }

        private void fail() throws IOException {
            if (failure instanceof IOException) {
                throw (IOException) failure;
            }
            throw (RuntimeException) failure;
        }
    }
}
