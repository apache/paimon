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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.memory.MemorySlice;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;

/** Short-lived reservations for overlapping R-tree reads, including pages too large to cache. */
public final class RTreePageLoads {
    final ConcurrentMap<FileReadCache.Key<MemorySlice>, PageLoad> loading =
            new ConcurrentHashMap<>();

    static final class PageLoad extends CompletableFuture<MemorySlice> {
        @Nullable PageLoad retry;

        @Nullable private SeekableInputStream failedInput;

        void failRead(Throwable failure, SeekableInputStream input) {
            // Some file systems report a cancelled request as a plain IOException.
            // Do not propagate a stream-specific failure to another reader.
            if (isDone()) {
                return;
            }
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof SocketTimeoutException) {
                    failedInput = null;
                    break;
                }
                if (cause instanceof IOException) {
                    failedInput = input;
                }
            }
            fail(failure);
        }

        void fail(Throwable failure) {
            // Cancellation belongs to the loader. Let the owner release its claim in
            // finally before waking others to retry with their own streams.
            if (!cancelled(failure)) {
                completeExceptionally(failure);
            }
        }

        private static boolean cancelled(Throwable failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof ClosedChannelException
                        || cause instanceof InterruptedException
                        || cause instanceof CancellationException) {
                    return true;
                }
                // The client may already have cleared the interrupt flag. A socket timeout
                // also extends InterruptedIOException but is a failure of the shared read.
                if (cause instanceof InterruptedIOException) {
                    return !(cause instanceof SocketTimeoutException);
                }
            }
            return false;
        }

        @Nullable
        MemorySlice await(SeekableInputStream input) throws InterruptedIOException {
            try {
                return get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted waiting for an R-tree page.");
            } catch (ExecutionException e) {
                if (failedInput != null && failedInput != input) {
                    return null;
                }
                throw new CompletionException(e.getCause());
            }
        }
    }
}
