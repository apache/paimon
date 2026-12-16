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

package dev.vortex.jni;

import dev.vortex.api.VortexWriteSummary;

import java.util.Map;

/** Native methods for Vortex writer operations. */
public final class NativeWriter {

    static {
        NativeLoader.loadJni();
    }

    private NativeWriter() {}

    /**
     * Opens a writer at {@code uri}. The native side takes ownership of the Arrow schema at
     * {@code arrowSchemaAddr} once imported.
     */
    public static native long create(
            long sessionPtr,
            String uri,
            long arrowSchemaAddr,
            Map<String, String> options,
            Map<String, byte[]> metadata,
            boolean compact);

    /**
     * Opens a writer that streams the file into a caller-provided {@code
     * dev.vortex.io.NativeWritable}. The native side writes and flushes but never closes it.
     */
    public static native long createStream(
            long sessionPtr,
            Object writable,
            long arrowSchemaAddr,
            Map<String, byte[]> metadata,
            boolean compact);

    /** Takes ownership of the Arrow array and schema once imported. */
    public static native boolean writeBatch(
            long writerPtr, long arrowArrayAddr, long arrowSchemaAddr);

    /** Imports an Arrow array using the schema supplied at writer creation. */
    public static native boolean writeArray(long writerPtr, long arrowArrayAddr);

    /** Compressed bytes that reached the sink so far. */
    public static native long bytesWritten(long writerPtr);

    /** Compressed bytes held by the writer that have not reached the sink yet. */
    public static native long bufferedBytes(long writerPtr);

    /** Estimated size including queued and partially compressed batches, excluding the footer. */
    public static native long estimatedSize(long writerPtr);

    /** Ratio of compressed to uncompressed bytes. */
    public static native double compressionRatio(long writerPtr);

    /** Cancels the write and consumes the writer without writing a footer. */
    public static native void abort(long writerPtr);

    /** Flushes and closes the writer. Consumes the writer like {@link #finish} and {@link #abort}. */
    public static native void close(long writerPtr);

    /** Flushes and closes the writer, optionally adding metadata, and returns its summary. */
    public static native VortexWriteSummary finish(long writerPtr, Map<String, byte[]> metadata);
}
