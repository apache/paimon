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

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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
}
