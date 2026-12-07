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
import org.apache.paimon.format.BundleFormatWriter;
import org.apache.paimon.format.FileAwareFormatWriter;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.SupportsDirectWrite;
import org.apache.paimon.fs.AsyncPositionOutputStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.utils.IOUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A {@link FileWriter} to produce a single file.
 *
 * @param <T> type of records to write.
 * @param <R> type of result to produce after writing a file.
 */
public abstract class SingleFileWriter<T, R> implements FileWriter<T, R> {

    private static final Logger LOG = LoggerFactory.getLogger(SingleFileWriter.class);

    protected final FileIO fileIO;
    protected final Path path;
    private final Function<T, InternalRow> converter;

    private boolean deleteFileUponAbort;
    /** Cleanup after an async close, done once the worker has closed the stream and it ran. */
    @Nullable private CompletableFuture<?> asyncCleanup;

    private FormatWriter writer;
    @Nullable private PositionOutputStream out;

    @Nullable private Long outputBytes;
    @Nullable private Object writerMetadata;
    private long recordCount;
    protected boolean closed;

    public SingleFileWriter(
            FileIO fileIO,
            FormatWriterFactory factory,
            Path path,
            Function<T, InternalRow> converter,
            String compression,
            boolean asyncWrite) {
        this.fileIO = fileIO;
        this.path = path;
        this.converter = converter;
        // true first to clean file in exception
        this.deleteFileUponAbort = true;

        boolean opened = false;
        try {
            if (factory instanceof SupportsDirectWrite) {
                writer = ((SupportsDirectWrite) factory).create(fileIO, path, compression);
            } else {
                out = fileIO.newOutputStream(path, false);
                if (asyncWrite) {
                    out = new AsyncPositionOutputStream(out);
                }
                writer = factory.create(out, compression);
            }

            if (writer instanceof FileAwareFormatWriter) {
                FileAwareFormatWriter fileAwareFormatWriter = (FileAwareFormatWriter) writer;
                fileAwareFormatWriter.setFile(path);
                deleteFileUponAbort = fileAwareFormatWriter.deleteFileUponAbort();
            }
            opened = true;
        } catch (IOException e) {
            LOG.warn(
                    "Failed to open the bulk writer, closing the output stream and throw the error.",
                    e);
            throw new UncheckedIOException(e);
        } finally {
            // only clean up what this writer managed to create, a failure before that (for example
            // the file already exists) must not delete someone else's file
            if (!opened && (out != null || writer != null)) {
                cleanUpFailedOpen();
            }
        }

        this.recordCount = 0;
        this.closed = false;
    }

    /**
     * Cleans up after a failed open. This must not call the overridable {@link #abort()}, because
     * subclass fields are still unassigned while the super constructor runs.
     */
    private void cleanUpFailedOpen() {
        try {
            IOUtils.closeQuietly(writer);
            writer = null;
            boolean deleteFile = deleteFileUponAbort;
            closeOutputQuietly(
                    () -> {
                        if (deleteFile) {
                            fileIO.deleteQuietly(path);
                        }
                    });
        } catch (Throwable t) {
            // never let the cleanup replace the failure that caused it
            LOG.warn("Failed to clean up {} after the writer could not be opened.", path, t);
        }
    }

    public Path path() {
        return path;
    }

    @Override
    public void write(T record) throws IOException {
        writeImpl(record);
    }

    public void writeBundle(BundleRecords bundle) throws IOException {
        if (closed) {
            throw new RuntimeException("Writer has already closed!");
        }

        try {
            long rowCount = bundle.rowCount();
            checkArgument(rowCount >= 0, "Row count must not be negative.");
            if (writer instanceof BundleFormatWriter) {
                ((BundleFormatWriter) writer).writeBundle(bundle);
            } else {
                for (InternalRow row : bundle) {
                    writer.addElement(row);
                }
            }
            recordCount += rowCount;
        } catch (Throwable e) {
            LOG.warn("Exception occurs when writing file {}. Cleaning up.", path, e);
            abort();
            throw e;
        }
    }

    protected InternalRow writeImpl(T record) throws IOException {
        if (closed) {
            throw new RuntimeException("Writer has already closed!");
        }

        try {
            InternalRow rowData = converter.apply(record);
            writeRowInternal(rowData);
            return rowData;
        } catch (Throwable e) {
            LOG.warn("Exception occurs when writing file {}. Cleaning up.", path, e);
            abort();
            throw e;
        }
    }

    /** Writes an already converted row without invoking this writer's record converter. */
    protected InternalRow writeRow(InternalRow rowData) throws IOException {
        if (closed) {
            throw new RuntimeException("Writer has already closed!");
        }

        try {
            writeRowInternal(rowData);
            return rowData;
        } catch (Throwable e) {
            LOG.warn("Exception occurs when writing file {}. Cleaning up.", path, e);
            abort();
            throw e;
        }
    }

    private void writeRowInternal(InternalRow rowData) throws IOException {
        writer.addElement(rowData);
        recordCount++;
    }

    @Override
    public long recordCount() {
        return recordCount;
    }

    public boolean reachTargetSize(boolean suggestedCheck, long targetSize) throws IOException {
        return writer.reachTargetSize(suggestedCheck, targetSize);
    }

    @Override
    public void abort() {
        if (writer != null) {
            IOUtils.closeQuietly(writer);
            writer = null;
        }
        Optional<FileWriterAbortExecutor> abortExecutor = abortExecutor();
        closeOutputQuietly(() -> abortExecutor.ifPresent(FileWriterAbortExecutor::abort));
    }

    /**
     * Closes the output stream quietly, then runs {@code afterClose}. The worker of an async stream
     * may still be closing the underlying stream after an interrupted close returned, and an object
     * store may publish the file only then, so the worker runs {@code afterClose} after that.
     */
    private void closeOutputQuietly(Runnable afterClose) {
        if (asyncCleanup != null && !asyncCleanup.isDone()) {
            // Repeated aborts must stay with the cleanup owned by the pending async close.
            return;
        }
        if (out instanceof AsyncPositionOutputStream) {
            asyncCleanup = ((AsyncPositionOutputStream) out).closeQuietly(afterClose);
        } else if (asyncCleanup != null) {
            // The async cleanup has finished, but its delete may have failed. Retry it like a
            // sync abort does, still off an interrupted caller.
            asyncCleanup = AsyncPositionOutputStream.runAfter(asyncCleanup, afterClose);
        } else {
            IOUtils.closeQuietly(out);
            afterClose.run();
        }
        out = null;
    }

    public Optional<FileWriterAbortExecutor> abortExecutor() {
        return deleteFileUponAbort
                ? Optional.of(new FileWriterAbortExecutor(fileIO, path))
                : Optional.empty();
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("Closing file {}", path);
        }

        try {
            if (writer != null) {
                writer.close();
                writerMetadata = writer.writerMetadata();
                writer = null;
            }
            if (out != null) {
                out.flush();
                outputBytes = out.getPos();
                out.close();
                out = null;
            }
        } catch (Throwable e) {
            LOG.warn("Exception occurs when closing file {}. Cleaning up.", path, e);
            try {
                abort();
            } catch (Throwable t) {
                e.addSuppressed(t);
            }
            throw e;
        } finally {
            closed = true;
        }
    }

    protected long outputBytes() throws IOException {
        if (outputBytes == null) {
            outputBytes = fileIO.getFileSize(path);
        }
        return outputBytes;
    }

    /**
     * Returns cached writer metadata from the format writer. Available after {@link #close()} is
     * called. Can be used by stats extractors to avoid re-reading the file from object storage.
     */
    @Nullable
    protected Object writerMetadata() {
        return writerMetadata;
    }
}
