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

package dev.vortex.api;

import dev.vortex.io.NativeReadable;
import dev.vortex.jni.NativeDataSource;
import dev.vortex.jni.NativeScan;

import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.NativeUtil;
import org.apache.arrow.memory.BufferAllocator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

/** A Vortex data source opened from one or more URIs. */
public final class DataSource implements AutoCloseable {

    private final Session session;
    private long pointer;

    private DataSource(Session session, long pointer) {
        this.session = session;
        this.pointer = pointer;
    }

    public static DataSource open(Session session, String uri, Map<String, String> options) {
        long ptr =
                NativeDataSource.open(
                        session.nativePointer(), new String[] {uri}, options);
        if (ptr == 0 || ptr == -1) {
            throw new RuntimeException("Failed to open Vortex data source: " + uri);
        }
        return new DataSource(session, ptr);
    }

    /**
     * Opens one file through a caller-provided byte source instead of a native storage client.
     * The readable must stay open until this data source and all its scans are closed.
     *
     * @param readConcurrency maximum in-flight reads, or 0 for the native default
     */
    public static DataSource open(Session session, NativeReadable readable, int readConcurrency) {
        long ptr =
                NativeDataSource.openFiles(
                        session.nativePointer(),
                        new Object[] {readable},
                        new String[] {readable.name()},
                        new long[] {readable.length()},
                        readConcurrency);
        if (ptr == 0 || ptr == -1) {
            throw new RuntimeException("Failed to open Vortex data source: " + readable.name());
        }
        return new DataSource(session, ptr);
    }

    /**
     * Returns the top-level field names of this data source without importing Arrow data types, so
     * files containing view types are also supported under Arrow Java 15.
     */
    public synchronized List<String> fieldNames(BufferAllocator allocator) {
        checkOpen();
        try (ArrowSchema cSchema = ArrowSchema.allocateNew(allocator)) {
            NativeDataSource.arrowSchema(
                    session.nativePointer(), pointer, cSchema.memoryAddress());
            try {
                ArrowSchema.Snapshot root = cSchema.snapshot();
                if (root.n_children <= 0 || root.children == 0) {
                    return Collections.emptyList();
                }
                long[] children = NativeUtil.toJavaArray(root.children, (int) root.n_children);
                List<String> names = new ArrayList<>(children.length);
                for (long childAddr : children) {
                    ArrowSchema.Snapshot child = ArrowSchema.wrap(childAddr).snapshot();
                    names.add(child.name == 0 ? "" : NativeUtil.toJavaString(child.name));
                }
                return names;
            } finally {
                if (cSchema.snapshot().release != 0) {
                    cSchema.release();
                }
            }
        }
    }

    public synchronized long rowCount() {
        checkOpen();
        long[] out = new long[2];
        NativeDataSource.rowCount(pointer, out);
        // out[1]: 2=exact, 1=estimate, other=unknown
        if (out[1] == 2 || out[1] == 1) {
            return out[0];
        }
        return -1;
    }

    public synchronized Scan scan(ScanOptions options) {
        checkOpen();
        long projectionPtr =
                options.projection().isPresent()
                        ? options.projection().get().nativePointer()
                        : 0;
        long filterPtr =
                options.filter().isPresent() ? options.filter().get().nativePointer() : 0;
        OptionalLong rangeBegin = options.rowRangeBegin();
        OptionalLong rangeEnd = options.rowRangeEnd();
        long[] selectionIndices =
                options.selectionIndices().isPresent()
                        ? options.selectionIndices().get()
                        : null;
        byte[] selectionRoaringBitmap =
                options.selectionRoaringBitmap().isPresent()
                        ? options.selectionRoaringBitmap().get()
                        : null;
        byte selectionMode = options.selectionMode().code();
        OptionalLong limit = options.limit();
        boolean ordered = options.ordered();

        long scanPtr =
                NativeScan.create(
                        pointer,
                        projectionPtr,
                        filterPtr,
                        rangeBegin.isPresent(),
                        rangeBegin.orElse(0),
                        rangeEnd.isPresent(),
                        rangeEnd.orElse(0),
                        selectionIndices,
                        selectionRoaringBitmap,
                        selectionMode,
                        limit.isPresent(),
                        limit.orElse(0),
                        ordered,
                        0);
        return Scan.fromPointer(session, scanPtr);
    }

    private void checkOpen() {
        if (pointer == 0) {
            throw new IllegalStateException("data source already closed");
        }
    }

    @Override
    public synchronized void close() {
        if (pointer != 0) {
            NativeDataSource.free(pointer);
            pointer = 0;
        }
    }
}
