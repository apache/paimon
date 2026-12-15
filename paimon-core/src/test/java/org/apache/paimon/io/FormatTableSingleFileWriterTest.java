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

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.MultiPartUploadStore;
import org.apache.paimon.fs.MultiPartUploadTwoPhaseOutputStream;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.PositionOutputStreamWrapper;
import org.apache.paimon.fs.TwoPhaseOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Test for {@link FormatTableSingleFileWriter}. */
public class FormatTableSingleFileWriterTest {

    @TempDir java.nio.file.Path tempDir;

    private FileIO fileIO;
    private Path path;

    @BeforeEach
    public void beforeEach() {
        fileIO = LocalFileIO.create();
        path = new Path(tempDir.toString(), "data-0.orc");
    }

    @Test
    public void testRuntimeExceptionWhileOpeningLeavesNoFileBehind() throws IOException {
        assertThatThrownBy(
                        () ->
                                newWriter(
                                        (out, compression) -> {
                                            throw new IllegalArgumentException("bad compression");
                                        }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("bad compression");

        // the two phase stream writes to a staging file, so no file may survive anywhere below
        assertThat(fileIO.listFiles(new Path(tempDir.toString()), true)).isEmpty();
    }

    @Test
    public void testIOExceptionWhileOpeningLeavesNoFileBehind() throws IOException {
        assertThatThrownBy(
                        () ->
                                newWriter(
                                        (out, compression) -> {
                                            throw new IOException("boom");
                                        }))
                .isInstanceOf(UncheckedIOException.class);

        assertThat(fileIO.listFiles(new Path(tempDir.toString()), true)).isEmpty();
    }

    @Test
    public void testExistingFileIsKeptWhenOpeningFails() throws IOException {
        fileIO.writeFile(path, "keep me", false);

        assertThatThrownBy(() -> newWriter((out, compression) -> new NoOpFormatWriter()))
                .isInstanceOf(UncheckedIOException.class);

        assertThat(fileIO.exists(path)).isTrue();
        assertThat(fileIO.readFileUtf8(path)).isEqualTo("keep me");
    }

    @Test
    public void testRuntimeExceptionWhileClosingLeavesNoFileBehind() throws IOException {
        // several format writers wrap IO failures in unchecked exceptions on the close path
        FormatTableSingleFileWriter writer =
                newWriter(
                        (out, compression) ->
                                new ThrowingCloseWriter(new IllegalStateException("cannot close")));

        assertThatThrownBy(writer::close)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("cannot close");

        assertThat(fileIO.listFiles(new Path(tempDir.toString()), true)).isEmpty();
    }

    @Test
    public void testIOExceptionWhileClosingLeavesNoFileBehind() throws IOException {
        FormatTableSingleFileWriter writer =
                newWriter((out, compression) -> new ThrowingCloseWriter(new IOException("boom")));

        // the checked failure must still reach the caller unwrapped
        assertThatThrownBy(writer::close).isInstanceOf(IOException.class).hasMessage("boom");

        assertThat(fileIO.listFiles(new Path(tempDir.toString()), true)).isEmpty();
    }

    @Test
    public void testCleanupFailureDoesNotReplaceOriginalException() {
        FormatTableSingleFileWriter writer =
                new FormatTableSingleFileWriter(
                        new DeleteFailingFileIO(),
                        (out, compression) ->
                                new ThrowingCloseWriter(new IllegalStateException("cannot close")),
                        path,
                        "zstd");

        assertThatThrownBy(writer::close)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("cannot close")
                .hasSuppressedException(new RuntimeException("cannot delete"));
    }

    @Test
    public void testFinalMultipartUploadFailureAbortsStaging() throws IOException {
        @SuppressWarnings("unchecked")
        MultiPartUploadStore<String, String> store = mock(MultiPartUploadStore.class);
        when(store.pathToObject(any())).thenReturn("data-0.orc");
        when(store.startMultiPartUpload(anyString())).thenReturn("upload-1");
        when(store.uploadPart(anyString(), anyString(), anyInt(), any(File.class), anyInt()))
                .thenReturn("part-1")
                .thenThrow(new IOException("last part failed"));
        MultiPartUploadTwoPhaseOutputStream<String, String> stream =
                new MultiPartUploadTwoPhaseOutputStream<String, String>(
                        store, new org.apache.hadoop.fs.Path(path.toUri()), path) {
                    @Override
                    public int partSizeThreshold() {
                        return 5;
                    }

                    @Override
                    public Committer committer() {
                        throw new AssertionError("Failed upload must not produce a committer");
                    }
                };
        FileIO multipartIO =
                new LocalFileIO() {
                    @Override
                    public TwoPhaseOutputStream newTwoPhaseOutputStream(
                            Path path, boolean overwrite) {
                        return stream;
                    }
                };
        FormatTableSingleFileWriter writer =
                new FormatTableSingleFileWriter(
                        multipartIO,
                        (out, compression) -> {
                            out.write(new byte[6]);
                            return new NoOpFormatWriter();
                        },
                        path,
                        "zstd");
        assertThatThrownBy(writer::close)
                .isInstanceOf(IOException.class)
                .hasRootCauseMessage("last part failed");
        verify(store).abortMultipartUpload(eq("data-0.orc"), eq("upload-1"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testUnderlyingCloseFailureCleansStaging(boolean unchecked) throws IOException {
        Path otherStagedFile = new Path(path.getParent(), "_temporary/another-writer");
        fileIO.writeFile(otherStagedFile, "keep me", false);
        Throwable failure =
                unchecked
                        ? new IllegalStateException("close failed")
                        : new IOException("close failed");
        FileIO failingFileIO =
                new LocalFileIO() {
                    @Override
                    public PositionOutputStream newOutputStream(Path f, boolean overwrite)
                            throws IOException {
                        return new PositionOutputStreamWrapper(
                                super.newOutputStream(f, overwrite)) {
                            @Override
                            public void close() throws IOException {
                                super.close();
                                if (failure instanceof IOException) {
                                    throw (IOException) failure;
                                }
                                throw (RuntimeException) failure;
                            }
                        };
                    }
                };
        FormatTableSingleFileWriter writer =
                new FormatTableSingleFileWriter(
                        failingFileIO,
                        (out, compression) -> {
                            out.write(new byte[] {1, 2, 3});
                            return new NoOpFormatWriter();
                        },
                        path,
                        "zstd");
        assertThatThrownBy(writer::close).isSameAs(failure);
        assertThat(fileIO.exists(path)).isFalse();
        assertThat(fileIO.readFileUtf8(otherStagedFile)).isEqualTo("keep me");
        assertThat(fileIO.listFiles(path.getParent(), true))
                .extracting(status -> status.getPath().getName())
                .containsExactly(otherStagedFile.getName());
    }

    private FormatTableSingleFileWriter newWriter(FormatWriterFactory factory) {
        return new FormatTableSingleFileWriter(fileIO, factory, path, "zstd");
    }

    private static class NoOpFormatWriter implements FormatWriter {

        @Override
        public void addElement(InternalRow element) {}

        @Override
        public boolean reachTargetSize(boolean suggestedCheck, long targetSize) {
            return false;
        }

        @Override
        public void close() {}
    }

    private static class DeleteFailingFileIO extends LocalFileIO {

        @Override
        public boolean delete(Path f, boolean recursive) {
            throw new RuntimeException("cannot delete");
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
}
