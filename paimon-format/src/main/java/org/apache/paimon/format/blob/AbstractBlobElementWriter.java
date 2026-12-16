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

package org.apache.paimon.format.blob;

import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobConsumer;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.BlobFetchMetricReporter;
import org.apache.paimon.data.BlobRef;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.ReusingBlobRefStreamProvider;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.rest.HttpClientUtils;
import org.apache.paimon.utils.SensitiveConfigUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.EOFException;
import java.io.IOException;
import java.util.zip.CRC32;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.StreamUtils.intToLittleEndian;
import static org.apache.paimon.utils.StreamUtils.longToLittleEndian;

/** Common writer functionality shared by blob element formats. */
abstract class AbstractBlobElementWriter implements BlobElementSerializer.Writer {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractBlobElementWriter.class);

    private final PositionOutputStream out;
    private final String blobFieldName;
    private final @Nullable BlobConsumer writeConsumer;
    private final boolean writeNullOnMissingFile;
    private final boolean writeNullOnFetchFailure;
    private final BlobFetchMetricReporter blobFetchMetricReporter;
    private final boolean transferMetricsEnabled;
    private final CRC32 crc32;
    private final int copyBufferSize;
    private final ReusingBlobRefStreamProvider reuseSource;

    private byte[] copyBuffer;
    private String pathString;

    AbstractBlobElementWriter(
            PositionOutputStream out,
            String blobFieldName,
            @Nullable BlobConsumer writeConsumer,
            boolean writeNullOnMissingFile,
            boolean writeNullOnFetchFailure,
            BlobFetchMetricReporter blobFetchMetricReporter,
            int copyBufferSize) {
        checkArgument(
                copyBufferSize > 0,
                "BLOB copy buffer size must be positive, but was %s.",
                copyBufferSize);
        this.out = out;
        this.blobFieldName = blobFieldName;
        this.writeConsumer = writeConsumer;
        this.writeNullOnMissingFile = writeNullOnMissingFile;
        this.writeNullOnFetchFailure = writeNullOnFetchFailure;
        this.blobFetchMetricReporter = blobFetchMetricReporter;
        this.transferMetricsEnabled = transferMetricsEnabled(blobFetchMetricReporter);
        this.crc32 = new CRC32();
        this.copyBufferSize = copyBufferSize;
        this.reuseSource = new ReusingBlobRefStreamProvider();
    }

    @Override
    public final void setFile(Path file) {
        this.pathString = file.toString();
    }

    protected final long startRecord() throws IOException {
        long position = out.getPos();
        crc32.reset();
        write(BlobFormatWriter.MAGIC_NUMBER_BYTES);
        return position;
    }

    protected final long finishRecord(long recordPosition) throws IOException {
        long recordLength = out.getPos() - recordPosition + 12;
        write(longToLittleEndian(recordLength));
        out.write(intToLittleEndian((int) crc32.getValue()));
        return recordLength;
    }

    protected final long writeNullElement() throws IOException {
        if (writeConsumer != null) {
            writeConsumer.accept(blobFieldName, null);
        }
        return BlobFormatWriter.NULL_LENGTH;
    }

    protected final long writePlaceholderElement() {
        return BlobFormatWriter.PLACE_HOLDER_LENGTH;
    }

    protected final BlobFetchResult getBlob(BlobGetter getter) {
        try {
            return new BlobFetchResult(getter.get(), false);
        } catch (RuntimeException e) {
            if (shouldWriteNullOnFetchFailure(e)) {
                logWriteNullOnFetchFailure(e, null);
                blobFetchMetricReporter.recordFetchFailureNullWritten(e);
                return new BlobFetchResult(null, true);
            }
            blobFetchMetricReporter.recordFetchFailure(e);
            throw e;
        }
    }

    /**
     * Prepares the byte source for a blob, or returns {@code null} to write it as NULL (missing
     * file / fetch failure). An exact {@link BlobData} supplies its payload array directly. An
     * exact {@link BlobRef} with known length reuses one source stream bounded to the descriptor.
     */
    protected final @Nullable BlobCopySource prepareBlobSource(Blob blob) throws IOException {
        // Exact class only: subclasses may override newInputStream() and must not be bypassed.
        if (blob != null && blob.getClass() == BlobData.class) {
            byte[] data = blob.toData();
            if (data != null) {
                return new BlobCopySource(data);
            }
        }
        if (blob != null && blob.getClass() == BlobRef.class) {
            BlobRef ref = (BlobRef) blob;
            long length = ref.toDescriptor().length();
            if (length >= 0) {
                // Position/release the previous source first; its cleanup error is not this blob's
                // fetch failure and must not be turned into a NULL write.
                reuseSource.prepareFor(ref);
                SeekableInputStream source = openStream(ref, () -> reuseSource.openBounded(ref));
                if (source == null) {
                    return null;
                }
                return new BlobCopySource(source, length);
            }
        }

        SeekableInputStream source = openStream(blob, blob::newInputStream);
        if (source == null) {
            return null;
        }
        return new BlobCopySource(source, -1L);
    }

    @Nullable
    private SeekableInputStream openStream(Blob blob, StreamOpener opener) throws IOException {
        try {
            return opener.open();
        } catch (IOException | RuntimeException e) {
            if (handleFetchFailure(e, blob)) {
                return null;
            }
            throw e;
        }
    }

    /** Applies the configured fallback and metrics before any destination bytes are written. */
    protected final boolean handleFetchFailure(Throwable e, Blob blob) {
        if (writeNullOnMissingFile && HttpClientUtils.isNotFoundError(e)) {
            LOG.warn(
                    "Failed to open blob from {} (HTTP 404), writing NULL for BLOB field {}.",
                    blobUri(blob),
                    blobFieldName,
                    e);
            blobFetchMetricReporter.recordMissingFileNullWritten(true);
            return true;
        }
        if (shouldWriteNullOnFetchFailure(e)) {
            logWriteNullOnFetchFailure(e, blob);
            blobFetchMetricReporter.recordFetchFailureNullWritten(e);
            return true;
        }
        blobFetchMetricReporter.recordFetchFailure(e);
        return false;
    }

    protected final BlobDescriptor writeBlobData(BlobCopySource source) throws IOException {
        long blobPosition = out.getPos();
        boolean reused = source.stream != null && source.length >= 0;
        try (SeekableInputStream streamToClose = reused ? null : source.stream) {
            if (transferMetricsEnabled) {
                copyWithMetrics(source);
            } else if (source.data != null) {
                writeData(source.data);
            } else if (reused) {
                copyExactly(source.stream, source.length);
            } else {
                byte[] buffer = copyBufferFor(-1);
                int bytesRead = streamToClose.read(buffer);
                while (bytesRead >= 0) {
                    write(buffer, 0, bytesRead);
                    bytesRead = streamToClose.read(buffer);
                }
            }
        } catch (IOException | RuntimeException e) {
            blobFetchMetricReporter.recordFetchFailure(e);
            if (reused) {
                // Source is at an unknown position now; drop it so the next blob reopens.
                reuseSource.discardQuietly();
            }
            throw e;
        }
        return new BlobDescriptor(pathString, blobPosition, out.getPos() - blobPosition);
    }

    private byte[] copyBufferFor(long length) {
        int required = length < 0 ? copyBufferSize : (int) Math.min(copyBufferSize, length);
        if (copyBuffer == null) {
            copyBuffer = new byte[required];
        } else if (copyBuffer.length < required) {
            int capacity =
                    (int) Math.min(copyBufferSize, Math.max(required, 2L * copyBuffer.length));
            // Let the GC reclaim the old scratch array while allocating its replacement.
            copyBuffer = null;
            copyBuffer = new byte[capacity];
        }
        return copyBuffer;
    }

    private void writeData(byte[] data) throws IOException {
        int offset = 0;
        while (offset < data.length) {
            int length = Math.min(copyBufferSize, data.length - offset);
            write(data, offset, length);
            offset += length;
        }
    }

    /** Copies exactly {@code length} bytes from {@code stream}, throwing on premature EOF. */
    private void copyExactly(SeekableInputStream stream, long length) throws IOException {
        if (length == 0) {
            return;
        }
        byte[] buffer = copyBufferFor(length);
        long remaining = length;
        while (remaining > 0) {
            int toRead = (int) Math.min(buffer.length, remaining);
            int bytesRead = stream.read(buffer, 0, toRead);
            if (bytesRead < 0) {
                throw new EOFException(
                        String.format(
                                "Unexpected EOF while copying BLOB payload for field %s: expected %d "
                                        + "bytes but source ended %d bytes early.",
                                blobFieldName, length, remaining));
            }
            if (bytesRead == 0) {
                throw new IOException(
                        "Source returned 0 bytes while copying BLOB payload for field "
                                + blobFieldName);
            }
            write(buffer, 0, bytesRead);
            remaining -= bytesRead;
        }
    }

    private static boolean transferMetricsEnabled(BlobFetchMetricReporter reporter) {
        try {
            return reporter.isTransferMetricsEnabled();
        } catch (RuntimeException ignored) {
            // Optional telemetry must not prevent a Blob from being written.
            return false;
        }
    }

    /** Opt-in accounting around the payload-copy loop only. */
    private void copyWithMetrics(BlobCopySource source) throws IOException {
        long started = System.nanoTime();
        long length = source.length;
        long readBytes = 0;
        long writtenBytes = 0;
        long remaining = length;
        boolean completed = false;
        try {
            byte[] buffer = source.data;
            if (buffer == null && length != 0) {
                buffer = copyBufferFor(length);
            }
            while (length < 0 || remaining > 0) {
                int toRead =
                        length < 0 ? copyBufferSize : (int) Math.min(copyBufferSize, remaining);
                int offset = source.data == null ? 0 : (int) readBytes;
                int bytesRead;
                if (source.data != null) {
                    bytesRead = toRead;
                } else if (length < 0) {
                    bytesRead = source.stream.read(buffer);
                } else {
                    bytesRead = source.stream.read(buffer, 0, toRead);
                }
                if (bytesRead < 0) {
                    if (length >= 0) {
                        throw new EOFException(
                                String.format(
                                        "Unexpected EOF while copying BLOB payload for field %s: expected %d "
                                                + "bytes but source ended %d bytes early.",
                                        blobFieldName, length, remaining));
                    }
                    break;
                }
                if (bytesRead == 0 && length >= 0) {
                    throw new IOException(
                            "Source returned 0 bytes while copying BLOB payload for field "
                                    + blobFieldName);
                }
                readBytes += bytesRead;
                write(buffer, offset, bytesRead);
                writtenBytes += bytesRead;
                remaining -= bytesRead;
            }
            completed = true;
        } finally {
            long durationNanos = Math.max(0L, System.nanoTime() - started);
            try {
                blobFetchMetricReporter.recordTransfer(
                        readBytes, writtenBytes, durationNanos, completed);
            } catch (RuntimeException ignored) {
                // Do not replace a business exception or fail a successful copy for telemetry.
            }
        }
    }

    protected final boolean accept(BlobDescriptor descriptor) throws IOException {
        return writeConsumer != null && writeConsumer.accept(blobFieldName, descriptor);
    }

    protected final void flush() throws IOException {
        out.flush();
    }

    protected final void recordSuccess(long length) {
        blobFetchMetricReporter.recordSuccess(length);
    }

    protected final void recordPreCheckedMissingFileNull(InternalRow row) {
        if (!writeNullOnMissingFile) {
            return;
        }
        Blob blob = row.getBlob(0);
        if (blob instanceof BlobRef) {
            BlobDescriptor descriptor = ((BlobRef) blob).toDescriptor();
            blobFetchMetricReporter.recordMissingFileNullWritten(isHttpUri(descriptor.uri()));
        }
    }

    protected final void write(byte[] bytes) throws IOException {
        write(bytes, 0, bytes.length);
    }

    private void write(byte[] bytes, int offset, int length) throws IOException {
        crc32.update(bytes, offset, length);
        out.write(bytes, offset, length);
    }

    private boolean shouldWriteNullOnFetchFailure(Throwable e) {
        return writeNullOnFetchFailure && !HttpClientUtils.isNotFoundError(e);
    }

    private void logWriteNullOnFetchFailure(Throwable e, @Nullable Blob blob) {
        Integer statusCode = HttpClientUtils.getHttpStatusCode(e);
        if (statusCode != null) {
            LOG.warn(
                    "Failed to open blob from {} (HTTP {}), writing NULL for BLOB field {}.",
                    blobUri(blob),
                    statusCode,
                    blobFieldName,
                    e);
        } else if (HttpClientUtils.isInvalidUriException(e)) {
            LOG.warn(
                    "Invalid blob URI {} while opening blob, writing NULL for BLOB field {}.",
                    blobUri(blob),
                    blobFieldName,
                    e);
        } else {
            LOG.warn(
                    "Failed to open blob from {} due to fetch failure, writing NULL for BLOB field {}.",
                    blobUri(blob),
                    blobFieldName,
                    e);
        }
    }

    private static String blobUri(@Nullable Blob blob) {
        if (blob instanceof BlobRef) {
            // Sanitize: a signed URL carries token/signature in its query.
            return SensitiveConfigUtils.sanitizeUri(((BlobRef) blob).toDescriptor().uri());
        }
        return "unknown";
    }

    private static boolean isHttpUri(String uri) {
        return uri.regionMatches(true, 0, "http://", 0, "http://".length())
                || uri.regionMatches(true, 0, "https://", 0, "https://".length());
    }

    @Override
    public final void close() throws IOException {
        reuseSource.close();
    }

    @FunctionalInterface
    private interface StreamOpener {
        SeekableInputStream open() throws IOException;
    }

    /** The byte source of a single blob payload to be copied into the blob file. */
    protected static final class BlobCopySource {

        private final @Nullable SeekableInputStream stream;
        private final @Nullable byte[] data;
        private final long length;

        private BlobCopySource(SeekableInputStream stream, long length) {
            this.stream = stream;
            this.data = null;
            this.length = length;
        }

        private BlobCopySource(byte[] data) {
            this.stream = null;
            this.data = data;
            this.length = data.length;
        }
    }

    /** Lazily gets a Blob from a row or array. */
    interface BlobGetter {
        Blob get();
    }

    /** Result of getting a Blob, preserving whether a null came from fetch fallback. */
    static final class BlobFetchResult {

        private final @Nullable Blob blob;
        private final boolean fetchFailure;

        private BlobFetchResult(@Nullable Blob blob, boolean fetchFailure) {
            this.blob = blob;
            this.fetchFailure = fetchFailure;
        }

        @Nullable
        Blob blob() {
            return blob;
        }

        boolean fetchFailure() {
            return fetchFailure;
        }
    }
}
