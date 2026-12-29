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
import org.apache.paimon.io.cache.FileReadCache.Key;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.SupplierWithIOException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.InterruptedByTimeoutException;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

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
            release.countDown();
            assertThat(secondRead.get(10, TimeUnit.SECONDS)).isSameAs(firstRead.get());
            assertThat(loads).hasValue(1);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void interruptedReaderCanHitButCannotStartALoad() throws Exception {
        try (Readers readers = new Readers()) {
            FutureTask<Boolean> miss =
                    new FutureTask<>(
                            () -> {
                                assertThatThrownBy(() -> readers.read(() -> new byte[8]))
                                        .isInstanceOf(InterruptedIOException.class);
                                return Thread.currentThread().isInterrupted();
                            });
            Thread worker = new Thread(miss);
            synchronized (readers.cache) {
                worker.start();
                waitUtil(
                        () -> worker.getState() == Thread.State.BLOCKED,
                        Duration.ofSeconds(10),
                        Duration.ofMillis(5));
                worker.interrupt();
            }
            assertThat(miss.get(10, TimeUnit.SECONDS)).isTrue();
            assertThat(readers.loads).hasValue(0);
            assertThat(readers.cache.waitingReaders(path)).isZero();

            byte[] value = readers.read(() -> new byte[8]);
            assertThat(readers.cache.get(first)).isSameAs(value);
            Future<byte[]> hit =
                    readers.pool.submit(
                            () -> {
                                Thread.currentThread().interrupt();
                                return readers.read(() -> new byte[8]);
                            });
            assertThat(hit.get(10, TimeUnit.SECONDS)).isSameAs(value);
            assertThat(readers.loads).hasValue(1);
        }
    }

    @Test
    void interruptedWaiterLeavesSharedLoadRunning() throws Exception {
        try (Readers readers = new Readers()) {
            Future<byte[]> owner = readers.startOwner(() -> new byte[8]);
            Future<byte[]> waiter = readers.submit(() -> new byte[8]);
            AtomicReference<Thread> thread = new AtomicReference<>();
            Future<?> interrupted =
                    readers.pool.submit(
                            () -> {
                                thread.set(Thread.currentThread());
                                assertThatThrownBy(() -> readers.read(() -> new byte[8]))
                                        .isInstanceOf(InterruptedIOException.class)
                                        .hasCauseInstanceOf(InterruptedException.class);
                                assertThat(Thread.currentThread().isInterrupted()).isTrue();
                            });

            readers.awaitWaiters(2);
            thread.get().interrupt();
            interrupted.get(10, TimeUnit.SECONDS);
            readers.awaitWaiters(1);
            readers.release.countDown();

            byte[] value = owner.get(10, TimeUnit.SECONDS);
            assertThat(waiter.get(10, TimeUnit.SECONDS)).isSameAs(value);
            assertThat(readers.read(() -> new byte[8])).isSameAs(value);
            assertThat(readers.loads).hasValue(1);
        }
    }

    @ParameterizedTest
    @MethodSource("streamFailures")
    void waitersShareOneReplacementLoad(Throwable failure, boolean interrupt) throws Exception {
        try (Readers readers = new Readers()) {
            Future<byte[]> owner = readers.startOwner(failingLoader(failure, interrupt));
            CountDownLatch releaseReplacement = new CountDownLatch(1);
            SupplierWithIOException<byte[]> replacement =
                    () -> {
                        await(releaseReplacement);
                        return new byte[8];
                    };
            Future<byte[]> a = readers.submit(replacement);
            Future<byte[]> b = readers.submit(replacement);
            readers.awaitWaiters(2);
            readers.release.countDown();
            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(failure);

            readers.awaitWaiters(1);
            releaseReplacement.countDown();
            byte[] value = a.get(10, TimeUnit.SECONDS);
            assertThat(b.get(10, TimeUnit.SECONDS)).isSameAs(value);
            assertThat(readers.cache.get(first)).isSameAs(value);
            assertThat(readers.loads).hasValue(2);
        }
    }

    private static Stream<Arguments> streamFailures() {
        IOException cyclic = new IOException("cyclic");
        cyclic.initCause(new IOException(cyclic));
        return Stream.of(
                Arguments.of(new InterruptedIOException(), false),
                Arguments.of(new ClosedByInterruptException(), false),
                Arguments.of(new AsynchronousCloseException(), false),
                Arguments.of(new CancellationException(), false),
                Arguments.of(new IOException("aborted"), true),
                Arguments.of(new IOException("Null IO stream"), false),
                Arguments.of(new IOException("Stream is closed."), false),
                Arguments.of(new UncheckedIOException(new IOException()), false),
                Arguments.of(new RuntimeException(new InterruptedException()), false),
                Arguments.of(new RuntimeException("interrupted"), true),
                Arguments.of(cyclic, false));
    }

    @Test
    void repeatedFailuresTryEachReaderOnce() throws Exception {
        try (Readers readers = new Readers()) {
            IOException firstFailure = new IOException("first");
            IOException secondFailure = new IOException("second");
            IOException thirdFailure = new IOException("third");
            Future<byte[]> owner = readers.startOwner(failingLoader(firstFailure, false));
            Future<byte[]> a = readers.submit(failingLoader(secondFailure, false));
            Future<byte[]> b = readers.submit(failingLoader(thirdFailure, false));
            readers.awaitWaiters(2);
            readers.release.countDown();

            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(firstFailure);
            assertThatThrownBy(() -> a.get(10, TimeUnit.SECONDS)).hasCause(secondFailure);
            assertThatThrownBy(() -> b.get(10, TimeUnit.SECONDS)).hasCause(thirdFailure);
            assertThat(readers.loads).hasValue(3);
            assertThat(readers.cache.waitingReaders(path)).isZero();
            byte[] value = readers.read(() -> new byte[8]);
            assertThat(readers.cache.get(first)).isSameAs(value);
            assertThat(readers.loads).hasValue(4);
        }
    }

    @ParameterizedTest
    @MethodSource("sharedFailures")
    void waitersPropagateSharedFailure(Throwable failure, boolean interrupt) throws Exception {
        try (Readers readers = new Readers()) {
            Future<byte[]> owner = readers.startOwner(failingLoader(failure, interrupt));
            Future<byte[]> a = readers.submit(() -> new byte[8]);
            Future<byte[]> b = readers.submit(() -> new byte[8]);
            readers.awaitWaiters(2);
            readers.release.countDown();

            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(failure);
            assertThatThrownBy(() -> a.get(10, TimeUnit.SECONDS)).hasCause(failure);
            assertThatThrownBy(() -> b.get(10, TimeUnit.SECONDS)).hasCause(failure);
            assertThat(readers.loads).hasValue(1);
            assertThat(readers.cache.get(first)).isNull();
        }
    }

    private static Stream<Arguments> sharedFailures() {
        return Stream.of(
                Arguments.of(new SocketTimeoutException(), false),
                Arguments.of(new IOException(new TimeoutException()), true),
                Arguments.of(new InterruptedByTimeoutException(), false),
                Arguments.of(new CustomTimeoutException(), false),
                Arguments.of(new CustomTimeoutException() {}, true),
                Arguments.of(new CustomConnectTimeoutException(), false),
                Arguments.of(new CustomConnectTimeoutException() {}, true),
                Arguments.of(new IOException(new CustomRuntimeTimeoutException()), false),
                Arguments.of(new FileNotFoundException("missing"), false),
                Arguments.of(new NoSuchFileException("missing"), false),
                Arguments.of(new IOException(new NoSuchFileException("missing")), true),
                Arguments.of(new IllegalStateException(), false),
                Arguments.of(new AssertionError(), true));
    }

    private static class CustomTimeoutException extends InterruptedIOException {}

    private static class CustomConnectTimeoutException extends ConnectException {}

    private static class CustomRuntimeTimeoutException extends RuntimeException {}

    private static SupplierWithIOException<byte[]> failingLoader(
            Throwable failure, boolean interrupt) {
        return () -> {
            if (interrupt) {
                Thread.currentThread().interrupt();
            }
            ExceptionUtils.rethrowIOException(failure);
            throw new AssertionError("Unreachable");
        };
    }

    private static void await(CountDownLatch latch) throws IOException {
        try {
            assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    private class Readers implements AutoCloseable {
        private final FileReadCache cache = new FileReadCache(4096);
        private final ExecutorService pool = Executors.newFixedThreadPool(3);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicInteger loads = new AtomicInteger();

        private Future<byte[]> startOwner(SupplierWithIOException<byte[]> loader) throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            Future<byte[]> owner =
                    submit(
                            () -> {
                                started.countDown();
                                await(release);
                                return loader.get();
                            });
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            return owner;
        }

        private Future<byte[]> submit(SupplierWithIOException<byte[]> loader) {
            return pool.submit(() -> read(loader));
        }

        private byte[] read(SupplierWithIOException<byte[]> loader) throws IOException {
            return cache.getOrLoad(
                    first,
                    () -> {
                        loads.incrementAndGet();
                        return loader.get();
                    },
                    b -> b.length);
        }

        private void awaitWaiters(int count) throws Exception {
            waitUtil(
                    () -> cache.waitingReaders(path) == count,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5));
        }

        @Override
        public void close() {
            release.countDown();
            pool.shutdownNow();
        }
    }
}
