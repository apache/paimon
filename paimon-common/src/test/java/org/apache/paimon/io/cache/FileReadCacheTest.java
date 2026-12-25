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

package org.apache.paimon.io.cache;

import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.ReadBufferIOException;
import org.apache.paimon.io.cache.FileReadCache.Key;
import org.apache.paimon.utils.SupplierWithIOException;

import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.InterruptedByTimeoutException;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.utils.CommonTestUtils.waitUtil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FileReadCache}. */
class FileReadCacheTest {

    private final Path path = new Path("file:///table/index");
    private final Key<byte[]> first = new Key<>(path, 32, byte[].class, 0, 8, 0);
    private final Key<byte[]> second = new Key<>(path, 32, byte[].class, 8, 8, 0);
    private final Key<byte[]> third = new Key<>(path, 32, byte[].class, 16, 8, 0);

    @Test
    void evictionUsesDecodedSizeAndAccessOrder() throws IOException {
        long weight = Key.overhead(path) + 16;
        FileReadCache cache = new FileReadCache(2 * weight);
        byte[] bytes = new byte[16];
        cache.put(first, bytes, bytes.length);
        cache.put(second, bytes, bytes.length);
        FileReadCache.Entry held = cache.entry(second);
        assertThat(cache.get(first)).isSameAs(bytes);
        assertThat(cache.contains(second)).isTrue();
        cache.put(third, bytes, bytes.length);
        assertThat(held.value()).isNull();
        assertThat(cache.get(second)).isNull();
        assertThat(cache.get(first)).isSameAs(bytes);
        assertThat(cache.get(third)).isSameAs(bytes);
        assertThat(cache.retainedBytes()).isEqualTo(2 * weight);

        // An oversized result is still returned and leaves the working set intact.
        assertThat(cache.getOrLoad(second, () -> bytes, b -> Long.MAX_VALUE)).isSameAs(bytes);
        assertThat(cache.get(second)).isNull();
        assertThat(cache.retainedBytes()).isEqualTo(2 * weight);
        cache.put(first, bytes, 1);
        assertThat(cache.retainedBytes()).isEqualTo(2 * weight - 15);
    }

    @Test
    void keysIsolateFilesRangesAndDecoders() {
        FileReadCache cache = new FileReadCache(4096);
        byte[] bytes = new byte[8];
        cache.put(first, bytes, bytes.length);
        assertThat(cache.get(new Key<>(path, 32, byte[].class, 0, 8, 0))).isSameAs(bytes);
        assertThat(cache.get(new Key<>(new Path("other"), 32, byte[].class, 0, 8, 0))).isNull();
        assertThat(cache.get(new Key<>(path, 33, byte[].class, 0, 8, 0))).isNull();
        assertThat(cache.get(new Key<>(path, 32, int[].class, 0, 8, 0))).isNull();
        assertThat(cache.get(new Key<>(path, 32, byte[].class, 0, 8, 1))).isNull();
        assertThat(cache.get(second)).isNull();
    }

    @Test
    void failedLoadsAreRetriedAndZeroDisablesRetention() throws IOException {
        for (int size : new int[] {0, 4096}) {
            FileReadCache cache = new FileReadCache(size);
            assertThatThrownBy(
                            () ->
                                    cache.getOrLoad(
                                            first,
                                            () -> {
                                                throw new IOException("failed");
                                            },
                                            b -> b.length))
                    .isInstanceOf(IOException.class);
            assertThat(cache.retainedBytes()).isZero();
            byte[] bytes = cache.getOrLoad(first, () -> new byte[8], b -> b.length);
            assertThat(cache.get(first)).isSameAs(size == 0 ? null : bytes);
        }
    }

    @Test
    void waitersRetryAfterReadBufferFailureWithoutInterrupt() throws Exception {
        ReadBufferIOException failure =
                new ReadBufferIOException("Read buffer failed", new IOException("Null IO stream"));
        checkFailedLoad(failure, false, true);
        checkFailedLoad(new IOException(failure), false, true);
        checkFailedLoad(new IOException("Null IO stream"), false, false);
    }

    @Test
    void waitersShareOneReplacementAfterCancellation() throws Exception {
        checkFailedLoad(new IOException(new InterruptedException()), false, true);
        checkFailedLoad(new ClosedByInterruptException(), false, true);
        checkFailedLoad(new AsynchronousCloseException(), false, true);
        checkFailedLoad(new ClosedChannelException(), false, true);
        checkFailedLoad(new InterruptedIOException("cancelled"), false, true);
        checkFailedLoad(new CancellationException("cancelled"), false, true);
        checkFailedLoad(new IOException("aborted"), true, true);

        ClosedChannelException closedWithTimeout = new ClosedChannelException();
        closedWithTimeout.initCause(new SocketTimeoutException("timed out"));
        checkFailedLoad(closedWithTimeout, false, false);
        ClosedChannelException closedWithNotFound = new ClosedChannelException();
        closedWithNotFound.initCause(new FileNotFoundException("missing"));
        checkFailedLoad(closedWithNotFound, false, false);

        checkFailedLoad(new IOException("failed"), false, false);
        checkFailedLoad(new SocketTimeoutException(), false, false);
        checkFailedLoad(new SocketTimeoutException(), true, false);
        checkFailedLoad(new InterruptedByTimeoutException(), false, false);
        checkFailedLoad(new InterruptedByTimeoutException(), true, false);
        checkFailedLoad(new ConnectTimeoutException("connect timed out"), false, false);
        checkFailedLoad(new ConnectTimeoutException("connect timed out"), true, false);
        checkFailedLoad(
                new ConnectTimeoutException("anonymous connect timed out") {}, false, false);
        checkFailedLoad(new ConnectTimeoutException("anonymous connect timed out") {}, true, false);
        InterruptedIOException wrappedTimeout = new InterruptedIOException("read failed");
        wrappedTimeout.initCause(new SocketTimeoutException());
        checkFailedLoad(wrappedTimeout, false, false);
        CancellationException cancelledTimeout = new CancellationException("cancelled");
        cancelledTimeout.initCause(new SocketTimeoutException());
        checkFailedLoad(cancelledTimeout, false, false);
        CancellationException cancelledNotFound = new CancellationException("cancelled");
        cancelledNotFound.initCause(new FileNotFoundException("missing"));
        checkFailedLoad(cancelledNotFound, false, false);
        checkFailedLoad(new IOException(new TimeoutException("timed out")), true, false);
        checkFailedLoad(new FileNotFoundException("missing"), false, false);
        checkFailedLoad(new FileNotFoundException("missing"), true, false);
        InterruptedIOException wrappedNotFound = new InterruptedIOException("missing");
        wrappedNotFound.initCause(new FileNotFoundException("missing"));
        checkFailedLoad(wrappedNotFound, false, false);
        checkFailedLoad(new IOException(new NoSuchFileException("missing")), true, false);

        IOException cyclicA = new IOException("cyclic-a");
        IOException cyclicB = new IOException("cyclic-b");
        cyclicA.initCause(cyclicB);
        cyclicB.initCause(cyclicA);
        checkFailedLoad(cyclicA, false, false);
    }

    @Test
    void failedLoadReleasesKeyBeforeWakingWaiters() throws Exception {
        FileReadCache cache = new FileReadCache(4096);
        IOException failure = new IOException("transient");
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SupplierWithIOException<byte[]> failing = failingLoader(started, release, failure, false);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<byte[]> owner =
                    pool.submit(() -> cache.getOrLoad(first, failing, b -> b.length));
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            Future<byte[]> waiter =
                    pool.submit(
                            () -> {
                                assertThatThrownBy(
                                                () ->
                                                        cache.getOrLoad(
                                                                first,
                                                                () -> new byte[4],
                                                                b -> b.length))
                                        .isSameAs(failure);
                                return cache.getOrLoad(first, () -> new byte[8], b -> b.length);
                            });
            waitUtil(
                    () -> cache.waitingReaders(path) == 1,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5));
            release.countDown();
            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(failure);
            byte[] loaded = waiter.get(10, TimeUnit.SECONDS);
            assertThat(loaded).hasSize(8);
            assertThat(cache.get(first)).isSameAs(loaded);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private static SupplierWithIOException<byte[]> failingLoader(
            CountDownLatch started,
            CountDownLatch release,
            Throwable failure,
            boolean setInterruptFlag) {
        return () -> {
            started.countDown();
            try {
                assertThat(release.await(30, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                throw new IOException(e);
            }
            if (setInterruptFlag) {
                Thread.currentThread().interrupt();
            }
            if (failure instanceof IOException) {
                throw (IOException) failure;
            }
            throw (RuntimeException) failure;
        };
    }

    private void checkFailedLoad(Throwable failure, boolean setInterruptFlag, boolean retry)
            throws Exception {
        FileReadCache cache = new FileReadCache(4096);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SupplierWithIOException<byte[]> loader =
                failingLoader(started, release, failure, setInterruptFlag);
        AtomicInteger replacements = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            Future<byte[]> owner = pool.submit(() -> cache.getOrLoad(first, loader, b -> b.length));
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            Callable<byte[]> read =
                    () ->
                            cache.getOrLoad(
                                    first,
                                    () -> new byte[8 + replacements.incrementAndGet()],
                                    b -> b.length);
            Future<byte[]> a = pool.submit(read);
            Future<byte[]> b = pool.submit(read);
            waitUtil(
                    () -> cache.waitingReaders(path) == 2,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5));
            release.countDown();
            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(failure);
            if (retry) {
                byte[] replacement = a.get(10, TimeUnit.SECONDS);
                assertThat(b.get(10, TimeUnit.SECONDS)).isSameAs(replacement);
                assertThat(replacements).hasValue(1);
                assertThat(cache.get(first)).isSameAs(replacement);
            } else {
                assertThatThrownBy(() -> a.get(10, TimeUnit.SECONDS)).hasCause(failure);
                assertThatThrownBy(() -> b.get(10, TimeUnit.SECONDS)).hasCause(failure);
                assertThat(replacements).hasValue(0);
                assertThat(cache.retainedBytes()).isZero();
            }
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void concurrentReadersShareOneLoadWithoutBlockingOtherFiles() throws Exception {
        FileReadCache cache = new FileReadCache(4096);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<byte[]> firstRead =
                    pool.submit(
                            () ->
                                    cache.getOrLoad(
                                            first,
                                            () -> {
                                                loads.incrementAndGet();
                                                started.countDown();
                                                try {
                                                    assertThat(release.await(10, TimeUnit.SECONDS))
                                                            .isTrue();
                                                } catch (InterruptedException e) {
                                                    throw new IOException(e);
                                                }
                                                return new byte[8];
                                            },
                                            b -> b.length));
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(cache.retainedBytes()).isZero();
            Future<byte[]> secondRead =
                    pool.submit(
                            () ->
                                    cache.getOrLoad(
                                            first,
                                            () -> new byte[loads.incrementAndGet()],
                                            b -> b.length));
            cache.getOrLoad(second, () -> new byte[8], b -> b.length);
            waitUtil(
                    () -> cache.waitingReaders(path) == 1,
                    Duration.ofSeconds(5),
                    Duration.ofMillis(5));
            // Interrupting another waiter must leave the shared load running and preserve cause.
            try {
                Thread.currentThread().interrupt();
                assertThatThrownBy(() -> cache.getOrLoad(first, () -> new byte[8], b -> b.length))
                        .isInstanceOf(InterruptedIOException.class)
                        .hasCauseInstanceOf(InterruptedException.class);
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
            }
            release.countDown();
            assertThat(secondRead.get(10, TimeUnit.SECONDS)).isSameAs(firstRead.get());
            assertThat(loads).hasValue(1);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /** Mirrors Apache HttpClient's ConnectTimeoutException extending InterruptedIOException. */
    private static class ConnectTimeoutException extends InterruptedIOException {
        private ConnectTimeoutException(String message) {
            super(message);
        }
    }
}
