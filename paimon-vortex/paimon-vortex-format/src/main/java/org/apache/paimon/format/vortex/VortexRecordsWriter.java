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

package org.apache.paimon.format.vortex;

import org.apache.paimon.arrow.ArrowBundleRecords;
import org.apache.paimon.arrow.ArrowUtils;
import org.apache.paimon.arrow.vector.ArrowFormatCWriter;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.BundleFormatWriter;
import org.apache.paimon.io.BundleRecords;

import dev.vortex.api.Session;
import dev.vortex.api.VortexWriteSummary;
import dev.vortex.api.VortexWriter;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.util.function.Supplier;

/**
 * Vortex records writer using the Arrow C Data Interface.
 *
 * <p>The native writer moves each exported Arrow array and keeps references to its buffers until
 * the batch is encoded, which can be after {@code writeArray} returns. The exported array holds its
 * own reference to each buffer, so after the export this writer clears its vectors instead of
 * overwriting buffers that the native writer can still read.
 */
public class VortexRecordsWriter implements BundleFormatWriter {

    private static final Logger LOG = LoggerFactory.getLogger(VortexRecordsWriter.class);

    private final ArrowFormatCWriter arrowWriter;
    private final VortexWriter nativeWriter;
    @Nullable private final Closeable output;
    private final String path;

    private long acceptedBytes;
    private long writeNanos;
    @Nullable private VortexWriteSummary summary;
    private boolean closed;

    VortexRecordsWriter(
            Supplier<ArrowFormatCWriter> writerSupplier,
            VortexOutput output,
            Session session,
            boolean compact)
            throws IOException {
        this.output = output.writable();
        this.path = output.name();

        ArrowFormatCWriter writer = null;
        try {
            writer = writerSupplier.get();
            this.arrowWriter = writer;
            this.nativeWriter =
                    output.open(
                            session,
                            arrowWriter.getVectorSchemaRoot().getSchema(),
                            arrowWriter.getAllocator(),
                            compact);
        } catch (Throwable t) {
            closeQuietly(this.output, t);
            closeQuietly(writer, t);
            throw t;
        }
    }

    @Override
    public void addElement(InternalRow internalRow) throws IOException {
        checkOpen();
        try {
            writeRow(internalRow);
        } catch (Throwable failure) {
            abort(failure);
            throw failure;
        }
    }

    private void writeRow(InternalRow internalRow) throws IOException {
        if (!arrowWriter.write(internalRow)) {
            flush();
            if (!arrowWriter.write(internalRow)) {
                throw new RuntimeException("Exception happens while write to vortex file");
            }
        }
    }

    @Override
    public void writeBundle(BundleRecords bundleRecords) throws IOException {
        checkOpen();
        try {
            writeBundleInternal(bundleRecords);
        } catch (Throwable failure) {
            abort(failure);
            throw failure;
        }
    }

    private void writeBundleInternal(BundleRecords bundleRecords) throws IOException {
        if (bundleRecords instanceof ArrowBundleRecords) {
            ArrowBundleRecords arrowBundle = (ArrowBundleRecords) bundleRecords;
            if (arrowWriter.formatWriter().isArrowBundleSchemaCompatible(arrowBundle)) {
                flush();
                writeBundleRoot(arrowBundle.getVectorSchemaRoot());
                return;
            }
        }

        for (InternalRow row : bundleRecords) {
            writeRow(row);
        }
    }

    @Override
    public boolean reachTargetSize(boolean suggestedCheck, long targetSize) {
        return suggestedCheck && estimatedFileSize() >= targetSize;
    }

    /** The exact file size after close, or the size the file would have if it closed now. */
    long estimatedFileSize() {
        if (summary != null) {
            return summary.fileSize();
        }

        // The native writer writes the file header in the background, so without any rows the
        // byte count depends on timing. An empty file must never count as full.
        if (acceptedBytes == 0 && arrowWriter.empty()) {
            return 0;
        }

        // Native accounting includes queued batches. Only the current Arrow batch is missing.
        long size = nativeWriter.estimatedSize();
        if (!arrowWriter.empty()) {
            size +=
                    (long)
                            (arrowWriter.formatWriter().memoryUsed()
                                    * nativeWriter.compressionRatio());
        }
        return size;
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("Vortex writer already closed");
        }
    }

    private void abort(Throwable failure) {
        closed = true;
        try {
            nativeWriter.abort();
        } catch (Throwable t) {
            failure.addSuppressed(t);
        }
        closeQuietly(output, failure);
        closeQuietly(arrowWriter, failure);
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;

        try {
            flush();
            summary = nativeWriter.finish();
        } catch (Throwable failure) {
            // finish consumes the writer even on error. abort is then a no-op.
            abort(failure);
            throw failure;
        }

        Throwable failure = closeQuietly(output, null);
        failure = closeQuietly(arrowWriter, failure);

        LOG.debug(
                "Wrote {} uncompressed Arrow bytes in {} ms of native calls to {}.",
                acceptedBytes,
                writeNanos / 1_000_000,
                path);

        if (failure != null) {
            rethrow(failure);
        }
    }

    /** The native write summary, available after {@link #close()}. */
    @Nullable
    @Override
    public Object writerMetadata() {
        return summary;
    }

    private void flush() throws IOException {
        arrowWriter.flush();
        if (arrowWriter.empty()) {
            return;
        }

        VectorSchemaRoot root = arrowWriter.getVectorSchemaRoot();
        writeRoot(root, arrowWriter.getAllocator());

        if (closed) {
            // The last batch needs no replacement buffers.
            return;
        }

        // The exported array keeps the buffers alive for the native writer. Clear the vectors so
        // that the next batch allocates new buffers instead of resetting the exported ones, and
        // size the new buffers like this batch, so they do not grow value by value.
        int rowCount = root.getRowCount();
        double[] densities = new double[root.getFieldVectors().size()];
        for (int i = 0; i < densities.length; i++) {
            FieldVector vector = root.getVector(i);
            if (vector instanceof BaseVariableWidthVector && rowCount > 0) {
                long bytes = ((BaseVariableWidthVector) vector).getStartOffset(rowCount);
                densities[i] = Math.max(1.0, (double) bytes / rowCount);
            }
        }
        root.clear();
        for (int i = 0; i < densities.length; i++) {
            FieldVector vector = root.getVector(i);
            if (densities[i] > 0) {
                ((BaseVariableWidthVector) vector).setInitialCapacity(rowCount, densities[i]);
            } else {
                vector.setInitialCapacity(rowCount);
            }
            vector.allocateNew();
        }
        arrowWriter.reset();
    }

    /** Copies an external root, which its owner can reuse after this call, then writes the copy. */
    private void writeBundleRoot(VectorSchemaRoot root) throws IOException {
        byte[] ipc = ArrowUtils.serializeToIpc(root);
        BufferAllocator allocator = arrowWriter.getAllocator();
        try (ArrowStreamReader reader =
                new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator)) {
            if (!reader.loadNextBatch()) {
                throw new IOException("Arrow IPC copy did not contain a record batch.");
            }
            writeRoot(reader.getVectorSchemaRoot(), allocator);
        }
    }

    private void writeRoot(VectorSchemaRoot root, BufferAllocator allocator) throws IOException {
        acceptedBytes += bufferBytes(root);
        // The writer owns the schema. Bundle roots pass the same schema check before export.
        try (ArrowArray array = ArrowArray.allocateNew(allocator)) {
            Data.exportVectorSchemaRoot(allocator, root, null, array);
            long start = System.nanoTime();
            try {
                nativeWriter.writeArray(array.memoryAddress());
            } finally {
                writeNanos += System.nanoTime() - start;
                // Release any export the native writer did not take ownership of.
                if (array.snapshot().release != 0) {
                    array.release();
                }
            }
        }
    }

    private static long bufferBytes(VectorSchemaRoot root) {
        long bytes = 0;
        for (int i = 0; i < root.getFieldVectors().size(); i++) {
            bytes += root.getFieldVectors().get(i).getBufferSize();
        }
        return bytes;
    }

    @Nullable
    private static Throwable closeQuietly(
            @Nullable AutoCloseable closeable, @Nullable Throwable failure) {
        if (closeable == null) {
            return failure;
        }

        try {
            closeable.close();
        } catch (Throwable t) {
            return addSuppressed(failure, t);
        }
        return failure;
    }

    private static Throwable addSuppressed(@Nullable Throwable failure, Throwable suppressed) {
        if (failure == null) {
            return suppressed;
        }
        failure.addSuppressed(suppressed);
        return failure;
    }

    private static void rethrow(Throwable throwable) throws IOException {
        if (throwable instanceof IOException) {
            throw (IOException) throwable;
        }
        if (throwable instanceof RuntimeException) {
            throw (RuntimeException) throwable;
        }
        if (throwable instanceof Error) {
            throw (Error) throwable;
        }
        throw new IOException(throwable);
    }
}
