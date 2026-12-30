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

package org.apache.paimon.utils;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.metrics.TestMetricRegistry;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.apache.paimon.utils.ObjectsCache.Filters;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link ObjectsCache}. */
public class ObjectsCacheTest {

    @Test
    void testConcurrentMissLoadsOnceAndFailedLoadCanRetry() throws Exception {
        CountDownLatch misses = new CountDownLatch(2);
        AtomicInteger loads = new AtomicInteger();
        SimpleObjectsCache<String, String> cache =
                new SimpleObjectsCache<>(
                        new SegmentsCache<>(1024, MemorySize.ofKibiBytes(5), Long.MAX_VALUE),
                        new StringSerializer(),
                        RowType.of(DataTypes.STRING()),
                        key -> {
                            misses.countDown();
                            try {
                                assertThat(misses.await(10, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                            return 1L;
                        },
                        (key, size) -> {
                            if (loads.incrementAndGet() == 1) {
                                throw new IOException("failed load");
                            }
                            return CloseableIterator.adapterForIterator(
                                    Collections.<InternalRow>singletonList(
                                                    GenericRow.of(BinaryString.fromString(key)))
                                            .iterator());
                        });
        Filters<String> all = new Filters<>(Filter.alwaysTrue(), Filter.alwaysTrue());
        assertThatThrownBy(() -> cache.read("key", 1L, all)).hasRootCauseMessage("failed load");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<List<String>> first = executor.submit(() -> cache.read("key", null, all));
            Future<List<String>> second = executor.submit(() -> cache.read("key", null, all));
            assertThat(first.get(20, TimeUnit.SECONDS)).containsExactly("key");
            assertThat(second.get(20, TimeUnit.SECONDS)).containsExactly("key");
            assertThat(loads).hasValue(2);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testObjectsCacheAndMetrics() throws IOException {
        Map<String, List<String>> map = new HashMap<>();
        SimpleObjectsCache<String, String> cache =
                new SimpleObjectsCache<>(
                        new SegmentsCache<>(1024, MemorySize.ofKibiBytes(5), Long.MAX_VALUE),
                        new StringSerializer(),
                        RowType.of(DataTypes.STRING()),
                        k -> 1L,
                        (k, size) ->
                                CloseableIterator.adapterForIterator(
                                        map.get(k).stream()
                                                .map(BinaryString::fromString)
                                                .map(GenericRow::of)
                                                .map(r -> (InternalRow) r)
                                                .iterator()));

        ScanMetrics scanMetrics =
                new ScanMetrics(new TestMetricRegistry(), Identifier.create("db", "table"));
        cache.withCacheMetrics(scanMetrics.getCacheMetrics());
        // test empty
        map.put("k1", Collections.emptyList());
        List<String> values =
                cache.read(
                        "k1",
                        null,
                        new Filters<>(Filter.alwaysTrue(), Filter.alwaysTrue()),
                        Function.identity());
        assertThat(values).isEmpty();
        assertThat(scanMetrics.getCacheMetrics().getMissedObject()).hasValue(1);

        // test values
        List<String> expect = Arrays.asList("v1", "v2", "v3");
        map.put("k2", expect);
        values =
                cache.read(
                        "k2",
                        null,
                        new Filters<>(Filter.alwaysTrue(), Filter.alwaysTrue()),
                        Function.identity());
        assertThat(values).containsExactlyElementsOf(expect);
        assertThat(scanMetrics.getCacheMetrics().getMissedObject()).hasValue(2);

        // test cache
        values =
                cache.read(
                        "k2",
                        null,
                        new Filters<>(Filter.alwaysTrue(), Filter.alwaysTrue()),
                        Function.identity());
        assertThat(values).containsExactlyElementsOf(expect);
        assertThat(scanMetrics.getCacheMetrics().getHitObject()).hasValue(1);

        // test filter
        values =
                cache.read(
                        "k2",
                        null,
                        new Filters<>(
                                r -> r.getString(0).toString().endsWith("2"), Filter.alwaysTrue()),
                        Function.identity());
        assertThat(values).containsExactly("v2");

        // test filter with loadFilter semantics moved to readFilter
        expect = Arrays.asList("v1", "v2", "v3");
        map.put("k3", expect);
        values =
                cache.read(
                        "k3",
                        null,
                        new Filters<>(
                                r -> r.getString(0).toString().endsWith("2"), Filter.alwaysTrue()),
                        Function.identity());
        assertThat(values).containsExactly("v2");

        // test filter empty
        expect = Arrays.asList("v1", "v2", "v3");
        map.put("k4", expect);
        values =
                cache.read(
                        "k4",
                        null,
                        new Filters<>(
                                r -> r.getString(0).toString().endsWith("5"), Filter.alwaysTrue()),
                        Function.identity());
        assertThat(values).isEmpty();

        // test read concurrently
        map.clear();
        for (int i = 0; i < 10; i++) {
            map.put(String.valueOf(i), Collections.singletonList(String.valueOf(i)));
        }
        map.keySet().stream()
                .parallel()
                .forEach(
                        k -> {
                            try {
                                assertThat(
                                                cache.read(
                                                        k,
                                                        null,
                                                        new Filters<>(
                                                                Filter.alwaysTrue(),
                                                                Filter.alwaysTrue()),
                                                        Function.identity()))
                                        .containsExactly(k);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        });
    }

    private static class StringSerializer extends ObjectSerializer<String> {

        public StringSerializer() {
            super(RowType.of(DataTypes.STRING()));
        }

        @Override
        public InternalRow toRow(String record) {
            return GenericRow.of(BinaryString.fromString(record));
        }

        @Override
        public String fromRow(InternalRow rowData) {
            return rowData.getString(0).toString();
        }
    }
}
