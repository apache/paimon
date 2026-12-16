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

import dev.vortex.arrow.ArrowBatchStream;
import dev.vortex.jni.NativePartition;

import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.memory.BufferAllocator;

import java.io.IOException;

/** A partition from a Vortex scan, consumable once as an Arrow stream. */
public final class Partition implements AutoCloseable {

    private final Session session;
    private long pointer;

    private Partition(Session session, long pointer) {
        if (pointer == 0 || pointer == -1) {
            throw new IllegalArgumentException("invalid partition pointer");
        }
        this.session = session;
        this.pointer = pointer;
    }

    static Partition fromPointer(Session session, long pointer) {
        return new Partition(session, pointer);
    }

    /**
     * Consumes the partition as a stream of record batches. Closing the stream releases the native
     * partition.
     */
    public synchronized ArrowBatchStream scanArrow(BufferAllocator allocator) throws IOException {
        if (pointer == 0) {
            throw new IllegalStateException("partition already closed or consumed");
        }
        long sessionPtr = session.nativePointer();
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator);
        try {
            // JNI takes ownership even when the scan fails. Until this point close() still
            // owns the partition, including when stream allocation fails.
            long partitionPtr = pointer;
            pointer = 0;
            NativePartition.scanArrow(sessionPtr, partitionPtr, stream.memoryAddress());
        } catch (RuntimeException | Error failure) {
            if (stream.snapshot().release != 0) {
                stream.release();
            }
            stream.close();
            throw failure;
        }
        return ArrowBatchStream.open(allocator, stream);
    }

    @Override
    public synchronized void close() {
        if (pointer != 0) {
            NativePartition.free(pointer);
            pointer = 0;
        }
    }
}
