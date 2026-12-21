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

package org.apache.paimon.oss;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;

import com.aliyun.oss.OSSClient;
import com.aliyun.oss.OSSException;
import com.aliyun.oss.model.DeleteObjectsRequest;
import com.aliyun.oss.model.DeleteObjectsResult;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link OSSBatchDeleter} and {@link OSSFileIO#deleteFilesQuietly(List)}. */
public class OSSBatchDeleterTest {

    @Test
    public void testOSSFileIOBatchDeletesInChunksAndGroupsByBucket() {
        OSSClient client = mock(OSSClient.class);
        List<DeleteObjectsRequest> captured = new ArrayList<>();
        when(client.deleteObjects(any(DeleteObjectsRequest.class)))
                .thenAnswer(
                        inv -> {
                            DeleteObjectsRequest req = inv.getArgument(0);
                            captured.add(req);
                            return new DeleteObjectsResult(Collections.emptyList());
                        });

        TestBatchOSSFileIO fileIO = new TestBatchOSSFileIO(client);
        Options options = new Options();
        options.set(OSSBatchDeleter.OSS_BATCH_DELETE_SIZE, "2");
        fileIO.configure(CatalogContext.create(options));

        Path a1 = new Path("oss://bucket-a/table/dt=2026-01-01/data-1.parquet");
        Path b1 = new Path("oss://bucket-b/table/dt=2026-01-01/data-1.parquet");
        Path a2 = new Path("oss://bucket-a/table/dt=2026-01-01/data-2.parquet");
        Path a3 = new Path("oss://bucket-a/table/dt=2026-01-01/data-3.parquet");
        Path rootPath = new Path("oss://bucket-a/");

        assertThat(fileIO.supportsBatchDelete(a1)).isTrue();
        assertThat(fileIO.supportsBatchDelete(rootPath)).isFalse();
        assertThat(fileIO.supportsBatchDelete(new Path("hdfs://ns/table/a"))).isFalse();

        fileIO.deleteFilesQuietly(Arrays.asList(a1, b1, a2, a3, rootPath));

        assertThat(captured).hasSize(3);
        assertThat(captured.get(0).getBucketName()).isEqualTo("bucket-a");
        assertThat(captured.get(0).isQuiet()).isTrue();
        assertThat(captured.get(0).getEncodingType()).isEqualTo("url");
        assertThat(captured.get(0).getKeys())
                .containsExactly(
                        "table/dt=2026-01-01/data-1.parquet", "table/dt=2026-01-01/data-2.parquet");
        assertThat(captured.get(1).getBucketName()).isEqualTo("bucket-a");
        assertThat(captured.get(1).getKeys()).containsExactly("table/dt=2026-01-01/data-3.parquet");
        assertThat(captured.get(2).getBucketName()).isEqualTo("bucket-b");
        assertThat(captured.get(2).getKeys()).containsExactly("table/dt=2026-01-01/data-1.parquet");

        // Only the bucket-root path (no object key) falls back to single delete.
        assertThat(fileIO.singleDeletes).containsExactly(rootPath);
    }

    @Test
    public void testPartialFailureAndExceptionFallbackToSingleDelete() {
        OSSClient client = mock(OSSClient.class);
        DeleteObjectsResult partial =
                new DeleteObjectsResult(
                        Collections.singletonList("table/dt%3D2026-01-01/data-2.parquet"));
        partial.setEncodingType("url");

        when(client.deleteObjects(any(DeleteObjectsRequest.class)))
                .thenReturn(partial)
                .thenThrow(new OSSException("throttled"));

        TestBatchOSSFileIO fileIO = new TestBatchOSSFileIO(client);
        Options options = new Options();
        options.set(OSSBatchDeleter.OSS_BATCH_DELETE_SIZE, "2");
        fileIO.configure(CatalogContext.create(options));

        Path p1 = new Path("oss://bucket/table/dt=2026-01-01/data-1.parquet");
        Path p2 = new Path("oss://bucket/table/dt=2026-01-01/data-2.parquet");
        Path p3 = new Path("oss://bucket/table/dt=2026-01-01/data-3.parquet");

        fileIO.deleteFilesQuietly(Arrays.asList(p1, p2, p3));

        // p2 failed in batch 1 (URL-decoded match); p3 failed when batch 2 threw.
        assertThat(fileIO.singleDeletes).containsExactly(p2, p3);
    }

    @Test
    public void testBatchDeleteDisabledFallsBackToSingleDelete() {
        OSSClient client = mock(OSSClient.class);
        TestBatchOSSFileIO fileIO = new TestBatchOSSFileIO(client);
        Options options = new Options();
        options.set(OSSBatchDeleter.OSS_BATCH_DELETE_ENABLED, "false");
        fileIO.configure(CatalogContext.create(options));

        Path p1 = new Path("oss://bucket/table/data-1.parquet");
        Path p2 = new Path("oss://bucket/table/data-2.parquet");

        assertThat(fileIO.supportsBatchDelete(p1)).isFalse();
        fileIO.deleteFilesQuietly(Arrays.asList(p1, p2));

        verify(client, never()).deleteObjects(any());
        assertThat(fileIO.singleDeletes).containsExactly(p1, p2);
    }

    @Test
    public void testConcurrencyLimiterBoundsInFlightBatchRequests() throws Exception {
        int maxConcurrency = 2;
        int totalTasks = 6;
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxObserved = new AtomicInteger();
        CountDownLatch twoEntered = new CountDownLatch(maxConcurrency);
        CountDownLatch release = new CountDownLatch(1);

        OSSClient client = mock(OSSClient.class);
        when(client.deleteObjects(any(DeleteObjectsRequest.class)))
                .thenAnswer(
                        inv -> {
                            int current = inFlight.incrementAndGet();
                            maxObserved.accumulateAndGet(current, Math::max);
                            twoEntered.countDown();
                            release.await(5, TimeUnit.SECONDS);
                            inFlight.decrementAndGet();
                            return new DeleteObjectsResult(Collections.emptyList());
                        });

        Semaphore limiter = new Semaphore(maxConcurrency);
        ExecutorService pool = Executors.newFixedThreadPool(totalTasks);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < totalTasks; i++) {
                Path p = new Path("oss://bucket/table/data-" + i + ".parquet");
                String key = "table/data-" + i + ".parquet";
                futures.add(
                        pool.submit(
                                () ->
                                        OSSBatchDeleter.deleteObjects(
                                                client,
                                                "bucket",
                                                Collections.singletonList(p),
                                                Collections.singletonList(key),
                                                1000,
                                                limiter)));
            }
            assertThat(twoEntered.await(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(50);
            assertThat(maxObserved.get()).isEqualTo(maxConcurrency);
            release.countDown();
            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(maxObserved.get()).isLessThanOrEqualTo(maxConcurrency);
    }

    private static class TestBatchOSSFileIO extends OSSFileIO {

        private final OSSClient client;
        private final List<Path> singleDeletes = new CopyOnWriteArrayList<>();

        private TestBatchOSSFileIO(OSSClient client) {
            this.client = client;
        }

        @Override
        OSSClient ossClient(Path path) {
            return client;
        }

        @Override
        public void deleteQuietly(Path file) {
            singleDeletes.add(file);
        }
    }
}
