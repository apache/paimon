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
import org.apache.paimon.format.FileAwareFormatWriter;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.SupportsDirectWrite;
import org.apache.paimon.fs.AsyncPositionOutputStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.PositionOutputStreamWrapper;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/** Test for {@link SingleFileWriter}. */
public class SingleFileWriterTest {

    @TempDir java.nio.file.Path tempDir;

    private FileIO fileIO;
    private Path path;

    @BeforeEach
    public void beforeEach() {
        fileIO = LocalFileIO.create();
        path = new Path(tempDir.toString(), "data-0.orc");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRuntimeExceptionWhileOpeningDeletesFile(boolean asyncWrite) throws IOException {
        // for example an unknown value of file.compression, which ORC rejects with
        // IllegalArgumentException from CompressionKind.valueOf
        assertThatThrownBy(
                        () ->
                                newWriter(
                                        (out, compression) -> {
                                            throw new IllegalArgumentException("bad compression");
                                        },
                                        asyncWrite))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("bad compression");

        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testIOExceptionWhileOpeningDeletesFile() throws IOException {
        assertThatThrownBy(
                        () ->
                                newWriter(
                                        (out, compression) -> {
                                            throw new IOException("boom");
                                        }))
                .isInstanceOf(UncheckedIOException.class);

        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testExistingFileIsKeptWhenOpeningFails() throws IOException {
        fileIO.writeFile(path, "keep me", false);

        // newOutputStream refuses to overwrite, and that file is not ours to delete
        assertThatThrownBy(() -> newWriter((out, compression) -> new NoOpFormatWriter()))
                .isInstanceOf(UncheckedIOException.class);

        assertThat(fileIO.exists(path)).isTrue();
        assertThat(fileIO.readFileUtf8(path)).isEqualTo("keep me");
    }

    @Test
    public void testCleanupWhenOnlyFormatWriterWasCreated() throws IOException {
        DirectWriteFactory factory = new DirectWriteFactory();

        assertThatThrownBy(() -> newWriter(factory))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("cannot set file");

        assertThat(factory.writer.isClosed()).isTrue();
        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testSubclassAbortIsNotCalledWhileOpening() throws IOException {
        // a subclass whose abort() touches state assigned after super(...) must not be driven from
        // the super constructor, otherwise the real failure is replaced by a NullPointerException
        assertThatThrownBy(
                        () ->
                                new LateFieldWriter(
                                        fileIO,
                                        (out, compression) -> {
                                            throw new IllegalArgumentException("bad compression");
                                        },
                                        path))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("bad compression");

        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testSubclassAbortIsNotCalledWhileOpeningOnIOException() throws IOException {
        assertThatThrownBy(
                        () ->
                                new LateFieldWriter(
                                        fileIO,
                                        (out, compression) -> {
                                            throw new IOException("boom");
                                        },
                                        path))
                .isInstanceOf(UncheckedIOException.class);

        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testRuntimeExceptionWhileClosingDeletesFile() throws IOException {
        // several format writers wrap IO failures in unchecked exceptions on the close path
        TestSingleFileWriter writer =
                newWriter(
                        (out, compression) ->
                                new ThrowingCloseWriter(new IllegalStateException("cannot close")));

        assertThatThrownBy(writer::close)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("cannot close");

        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testIOExceptionWhileClosingDeletesFile() throws IOException {
        TestSingleFileWriter writer =
                newWriter((out, compression) -> new ThrowingCloseWriter(new IOException("boom")));

        // the checked failure must still reach the caller unwrapped
        assertThatThrownBy(writer::close).isInstanceOf(IOException.class).hasMessage("boom");

        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testRuntimeExceptionWhileFlushingClosesStream() throws IOException {
        // the output stream can fail with an unchecked exception too, for example
        // AsyncPositionOutputStream when the writing thread is interrupted
        FileIO trackedFileIO = new FlushFailingFileIO();
        TestSingleFileWriter writer =
                new TestSingleFileWriter(
                        trackedFileIO, (out, compression) -> new NoOpFormatWriter(), path, false);

        assertThatThrownBy(writer::close)
                .isExactlyInstanceOf(RuntimeException.class)
                .hasMessage("cannot flush");

        assertThat(TraceableFileIO.openOutputStreams(path::equals)).isEmpty();
        assertThat(trackedFileIO.exists(path)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testInterruptedAbortDeletesFileAfterAsyncClose(boolean bufferedData)
            throws Exception {
        PublishOnCloseFileIO publishingFileIO = new PublishOnCloseFileIO(false);
        TestSingleFileWriter writer =
                new TestSingleFileWriter(
                        publishingFileIO,
                        (out, compression) -> {
                            if (bufferedData) {
                                out.write(new byte[] {1, 2, 3});
                            }
                            return new NoOpFormatWriter();
                        },
                        path,
                        true);

        Thread.currentThread().interrupt();
        try {
            writer.abort();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }

        // the background worker must close, and so publish, the file before abort deletes it
        assertThat(publishingFileIO.published.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(publishingFileIO.deleted.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(publishingFileIO.exists(path)).isFalse();
    }

    @Test
    public void testInterruptedAbortAfterWorkerCompletionDeletesFile() throws Exception {
        CountDownLatch deleteAttempted = new CountDownLatch(1);
        AtomicBoolean deleteInterrupted = new AtomicBoolean();
        PublishOnCloseFileIO publishingFileIO =
                new PublishOnCloseFileIO(false) {
                    @Override
                    public boolean delete(Path f, boolean recursive) throws IOException {
                        try {
                            if (Thread.currentThread().isInterrupted()) {
                                deleteInterrupted.set(true);
                                throw new IOException("delete interrupted");
                            }
                            return super.delete(f, recursive);
                        } finally {
                            deleteAttempted.countDown();
                        }
                    }
                };
        AtomicReference<AsyncPositionOutputStream> stream = new AtomicReference<>();
        TestSingleFileWriter writer =
                new TestSingleFileWriter(
                        publishingFileIO,
                        (out, compression) -> {
                            stream.set((AsyncPositionOutputStream) out);
                            return new NoOpFormatWriter();
                        },
                        path,
                        true);
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(stream.get()::flush).hasCauseInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
        }
        CountDownLatch workerFinished = new CountDownLatch(1);
        stream.get().closeQuietly(workerFinished::countDown);
        assertThat(workerFinished.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(publishingFileIO.exists(path)).isTrue();

        Thread.currentThread().interrupt();
        try {
            writer.abort();
            writer.abort();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        assertThat(deleteAttempted.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(deleteInterrupted).isFalse();
        assertThat(publishingFileIO.exists(path)).isFalse();
    }

    @Test
    public void testRollingWriterAbortRetriesFailedAsyncDelete() throws Exception {
        AtomicInteger deleteAttempts = new AtomicInteger();
        LocalFileIO fileIO =
                new LocalFileIO() {
                    @Override
                    public boolean delete(Path f, boolean recursive) throws IOException {
                        if (deleteAttempts.incrementAndGet() == 1) {
                            throw new IOException("transient delete failure");
                        }
                        return super.delete(f, recursive);
                    }
                };
        RollingFileWriterImpl<InternalRow, Void> writer =
                new RollingFileWriterImpl<>(
                        () ->
                                new TestSingleFileWriter(
                                        fileIO,
                                        (out, compression) ->
                                                new FormatWriter() {
                                                    @Override
                                                    public void addElement(InternalRow row)
                                                            throws IOException {
                                                        throw new IOException("boom");
                                                    }

                                                    @Override
                                                    public boolean reachTargetSize(
                                                            boolean suggested, long target) {
                                                        return false;
                                                    }

                                                    @Override
                                                    public void close() {}
                                                },
                                        path,
                                        true),
                        Long.MAX_VALUE,
                        Long.MAX_VALUE);

        // the writer aborts and the rolling writer aborts it again, which retries the delete
        assertThatThrownBy(() -> writer.write(GenericRow.of(1))).hasMessage("boom");
        assertThat(deleteAttempts).hasValue(2);
        assertThat(fileIO.exists(path)).isFalse();
    }

    @Test
    public void testInterruptedAbortDoesNotWaitForBlockedWrite() throws Exception {
        PublishOnCloseFileIO publishingFileIO = new PublishOnCloseFileIO(true);
        TestSingleFileWriter writer =
                new TestSingleFileWriter(
                        publishingFileIO,
                        (out, compression) -> {
                            // hands a full buffer to the worker, which then blocks in storage
                            out.write(new byte[AsyncPositionOutputStream.BUFFER_SIZE + 1]);
                            return new NoOpFormatWriter();
                        },
                        path,
                        true);
        assertThat(publishingFileIO.writing.await(10, TimeUnit.SECONDS)).isTrue();

        try {
            // a cancelled task aborts the writer while the storage write is still blocked
            boolean interrupted =
                    assertTimeoutPreemptively(
                            Duration.ofSeconds(10),
                            () -> {
                                Thread.currentThread().interrupt();
                                writer.abort();
                                return Thread.interrupted();
                            });
            assertThat(interrupted).isTrue();
            assertThat(publishingFileIO.published.getCount()).isOne();
        } finally {
            publishingFileIO.releaseWrite.countDown();
        }

        // once the write returns, the worker closes, and so publishes, the file, then deletes it
        assertThat(publishingFileIO.deleted.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(publishingFileIO.published.getCount()).isZero();
        assertThat(publishingFileIO.exists(path)).isFalse();
    }

    @Test
    public void testRollingWriterRepeatedAbortDoesNotDeleteBeforeClose() throws Exception {
        CountDownLatch releaseEarlyDelete = new CountDownLatch(1);
        AtomicBoolean outputClosed = new AtomicBoolean();
        AtomicBoolean deletedBeforeClose = new AtomicBoolean();
        PublishOnCloseFileIO publishingFileIO =
                new PublishOnCloseFileIO(true) {
                    @Override
                    public PositionOutputStream newOutputStream(Path f, boolean overwrite)
                            throws IOException {
                        return new PositionOutputStreamWrapper(
                                super.newOutputStream(f, overwrite)) {
                            @Override
                            public void close() throws IOException {
                                super.close();
                                outputClosed.set(true);
                            }
                        };
                    }

                    @Override
                    public boolean delete(Path f, boolean recursive) throws IOException {
                        if (!outputClosed.get()) {
                            deletedBeforeClose.set(true);
                            boolean interrupted = false;
                            while (true) {
                                try {
                                    releaseEarlyDelete.await();
                                    break;
                                } catch (InterruptedException e) {
                                    interrupted = true;
                                }
                            }
                            if (interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return super.delete(f, recursive);
                    }
                };
        RollingFileWriterImpl<InternalRow, Void> writer =
                new RollingFileWriterImpl<>(
                        () ->
                                new TestSingleFileWriter(
                                        publishingFileIO,
                                        (out, compression) ->
                                                new FormatWriter() {
                                                    @Override
                                                    public void addElement(InternalRow row)
                                                            throws IOException {
                                                        out.write(
                                                                new byte
                                                                        [AsyncPositionOutputStream
                                                                                        .BUFFER_SIZE
                                                                                + 1]);
                                                        out.flush();
                                                    }

                                                    @Override
                                                    public boolean reachTargetSize(
                                                            boolean suggested, long target) {
                                                        return false;
                                                    }

                                                    @Override
                                                    public void close() {}
                                                },
                                        path,
                                        true),
                        Long.MAX_VALUE,
                        Long.MAX_VALUE);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean callerInterrupted = new AtomicBoolean();
        CountDownLatch returned = new CountDownLatch(1);
        Thread caller =
                new Thread(
                        () -> {
                            try {
                                writer.write(GenericRow.of(1));
                            } catch (Throwable e) {
                                failure.set(e);
                            } finally {
                                callerInterrupted.set(Thread.interrupted());
                                returned.countDown();
                            }
                        });
        caller.start();
        try {
            assertThat(publishingFileIO.writing.await(10, TimeUnit.SECONDS)).isTrue();
            caller.interrupt();
            assertThat(returned.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(deletedBeforeClose).isFalse();
            assertThat(callerInterrupted).isTrue();
            assertThat(failure.get()).hasRootCauseInstanceOf(InterruptedException.class);
        } finally {
            releaseEarlyDelete.countDown();
            publishingFileIO.releaseWrite.countDown();
            caller.join(10000);
            assertThat(caller.isAlive()).isFalse();
            assertThat(publishingFileIO.deleted.await(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(publishingFileIO.exists(path)).isFalse();
    }

    @Test
    public void testCleanupFailureDoesNotReplaceOriginalException() {
        TestSingleFileWriter writer =
                new TestSingleFileWriter(
                        new DeleteFailingFileIO(),
                        (out, compression) ->
                                new ThrowingCloseWriter(new IllegalStateException("cannot close")),
                        path,
                        false);

        assertThatThrownBy(writer::close)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("cannot close")
                .hasSuppressedException(new RuntimeException("cannot delete"));
    }

    @Test
    public void testSuccessfulOpenKeepsFile() throws IOException {
        NoOpFormatWriter formatWriter = new NoOpFormatWriter();
        TestSingleFileWriter writer = newWriter((out, compression) -> formatWriter);

        assertThat(fileIO.exists(path)).isTrue();
        assertThat(formatWriter.isClosed()).isFalse();

        writer.close();

        assertThat(fileIO.exists(path)).isTrue();
        assertThat(formatWriter.isClosed()).isTrue();
    }

    private TestSingleFileWriter newWriter(FormatWriterFactory factory) {
        return newWriter(factory, false);
    }

    private TestSingleFileWriter newWriter(FormatWriterFactory factory, boolean asyncWrite) {
        return new TestSingleFileWriter(fileIO, factory, path, asyncWrite);
    }

    private static class TestSingleFileWriter extends SingleFileWriter<InternalRow, Void> {

        private TestSingleFileWriter(
                FileIO fileIO, FormatWriterFactory factory, Path path, boolean asyncWrite) {
            super(fileIO, factory, path, Function.identity(), "zstd", asyncWrite);
        }

        @Override
        public Void result() {
            return null;
        }
    }

    /** Mirrors {@link RowDataFileWriter}, whose auxiliary writers are assigned after super(...). */
    private static class LateFieldWriter extends SingleFileWriter<InternalRow, Void> {

        private final List<String> assignedAfterSuper;

        private LateFieldWriter(FileIO fileIO, FormatWriterFactory factory, Path path) {
            super(fileIO, factory, path, Function.identity(), "zstd", false);
            this.assignedAfterSuper = Collections.emptyList();
        }

        @Override
        public void abort() {
            if (!assignedAfterSuper.isEmpty()) {
                throw new IllegalStateException("unreachable");
            }
            super.abort();
        }

        @Override
        public Void result() {
            return null;
        }
    }

    private static class NoOpFormatWriter implements FormatWriter {

        private boolean closed;

        boolean isClosed() {
            return closed;
        }

        @Override
        public void addElement(InternalRow element) {}

        @Override
        public boolean reachTargetSize(boolean suggestedCheck, long targetSize) {
            return false;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static class ThrowingCloseWriter implements FormatWriter {

        private final Throwable failure;

        private ThrowingCloseWriter(Throwable failure) {
            this.failure = failure;
        }

        @Override
        public void addElement(InternalRow element) {}

        @Override
        public boolean reachTargetSize(boolean suggestedCheck, long targetSize) {
            return false;
        }

        @Override
        public void close() throws IOException {
            if (failure instanceof IOException) {
                throw (IOException) failure;
            }
            throw (RuntimeException) failure;
        }
    }

    private static class DeleteFailingFileIO extends LocalFileIO {

        @Override
        public boolean delete(Path f, boolean recursive) {
            throw new RuntimeException("cannot delete");
        }
    }

    private static class FlushFailingFileIO extends TraceableFileIO {

        @Override
        public PositionOutputStream newOutputStream(Path f, boolean overwrite) throws IOException {
            return new PositionOutputStreamWrapper(super.newOutputStream(f, overwrite)) {
                @Override
                public void flush() {
                    throw new RuntimeException("cannot flush");
                }
            };
        }
    }

    /** Publishes the file only when its stream is closed, like an object store uploading it. */
    private static class PublishOnCloseFileIO extends LocalFileIO {

        private final CountDownLatch writing = new CountDownLatch(1);
        private final CountDownLatch releaseWrite;
        private final CountDownLatch published = new CountDownLatch(1);
        private final CountDownLatch deleted = new CountDownLatch(1);

        private PublishOnCloseFileIO(boolean blockWrite) {
            this.releaseWrite = new CountDownLatch(blockWrite ? 1 : 0);
        }

        @Override
        public boolean delete(Path f, boolean recursive) throws IOException {
            boolean result = super.delete(f, recursive);
            deleted.countDown();
            return result;
        }

        @Override
        public PositionOutputStream newOutputStream(Path f, boolean overwrite) throws IOException {
            Path staged = new Path(f.getParent(), "_staged-" + f.getName());
            return new PositionOutputStreamWrapper(super.newOutputStream(staged, overwrite)) {
                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    writing.countDown();
                    try {
                        // a storage call that does not respond to interrupts
                        releaseWrite.await();
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    super.write(b, off, len);
                }

                @Override
                public void close() throws IOException {
                    super.close();
                    try {
                        // the upload takes a while
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    rename(staged, f);
                    published.countDown();
                }
            };
        }
    }

    private static class DirectWriteFactory implements FormatWriterFactory, SupportsDirectWrite {

        private final FileAwareWriter writer = new FileAwareWriter();

        @Override
        public FormatWriter create(PositionOutputStream out, String compression) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FormatWriter create(FileIO fileIO, Path path, String compression)
                throws IOException {
            // the format owns the file here, so it is created before the writer is handed out
            fileIO.writeFile(path, "partial", false);
            return writer;
        }
    }

    private static class FileAwareWriter extends NoOpFormatWriter implements FileAwareFormatWriter {

        @Override
        public void setFile(Path file) {
            throw new IllegalStateException("cannot set file");
        }

        @Override
        public boolean deleteFileUponAbort() {
            return true;
        }
    }
}
