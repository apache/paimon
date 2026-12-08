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

package org.apache.paimon.s3;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link S3FileIO} uncached lifecycle and {@code file-io.allow-cache} handling. */
class S3FileIOLifecycleTest {

    private static final Path PATH = new Path("s3://lifecycle-bucket/table/file");

    @BeforeEach
    void setUp() {
        S3FileIO.clearCache();
    }

    @AfterEach
    void tearDown() {
        S3FileIO.clearCache();
    }

    @Test
    void testAllowCacheFalseBypassesStaticCacheAndClosesOnClose() throws Exception {
        AtomicInteger createdCount = new AtomicInteger();
        AtomicInteger closedCount = new AtomicInteger();
        S3FileIO first = newStubS3FileIO(createdCount, closedCount);
        S3FileIO second = newStubS3FileIO(createdCount, closedCount);

        Options options = baseOptions();
        options.set(CatalogOptions.FILE_IO_ALLOW_CACHE, false);
        first.configure(CatalogContext.create(options));
        second.configure(CatalogContext.create(options));

        FileSystem fs1 = first.getFileSystem(PATH);
        FileSystem fs2 = second.getFileSystem(PATH);
        assertThat(fs1).isNotSameAs(fs2);
        assertThat(createdCount.get()).isEqualTo(2);

        // Same instance reuses its own fsMap entry.
        assertThat(first.getFileSystem(PATH)).isSameAs(fs1);
        assertThat(createdCount.get()).isEqualTo(2);

        first.close();
        first.close();
        assertThat(closedCount.get()).isEqualTo(1);

        // Second instance remains usable until closed.
        assertThat(second.getFileSystem(PATH)).isSameAs(fs2);
        second.close();
        assertThat(closedCount.get()).isEqualTo(2);

        // Closing before first use (fsMap == null) is a no-op.
        S3FileIO unused = newStubS3FileIO(createdCount, closedCount);
        unused.configure(CatalogContext.create(options));
        unused.close();
        assertThat(closedCount.get()).isEqualTo(2);
    }

    @Test
    void testAllowCacheTrueSharesStaticCacheAndDoesNotCloseOnFileIOClose() throws Exception {
        AtomicInteger createdCount = new AtomicInteger();
        AtomicInteger closedCount = new AtomicInteger();
        S3FileIO first = newStubS3FileIO(createdCount, closedCount);
        S3FileIO second = newStubS3FileIO(createdCount, closedCount);

        Options options = baseOptions();
        first.configure(CatalogContext.create(options));
        second.configure(CatalogContext.create(options));

        FileSystem fs1 = first.getFileSystem(PATH);
        FileSystem fs2 = second.getFileSystem(PATH);
        assertThat(fs1).isSameAs(fs2);
        assertThat(createdCount.get()).isEqualTo(1);

        first.close();
        assertThat(closedCount.get()).isZero();
    }

    @Test
    void testConcurrentUncachedReadsInitializeOneFileSystem() throws Exception {
        AtomicInteger createdCount = new AtomicInteger();
        AtomicInteger closedCount = new AtomicInteger();
        S3FileIO fileIO = newStubS3FileIO(createdCount, closedCount);
        Options options = baseOptions();
        options.set(CatalogOptions.FILE_IO_ALLOW_CACHE, false);
        fileIO.configure(CatalogContext.create(options));

        int readers = 8;
        CyclicBarrier start = new CyclicBarrier(readers);
        ExecutorService executor = Executors.newFixedThreadPool(readers);
        List<Future<FileSystem>> results = new ArrayList<>();
        try {
            for (int i = 0; i < readers; i++) {
                results.add(
                        executor.submit(
                                () -> {
                                    start.await();
                                    return fileIO.getFileSystem(PATH);
                                }));
            }
            FileSystem first = results.get(0).get(5, TimeUnit.SECONDS);
            for (Future<FileSystem> result : results) {
                assertThat(result.get(5, TimeUnit.SECONDS)).isSameAs(first);
            }
            assertThat(createdCount.get()).isEqualTo(1);
            assertThat(closedCount.get()).isZero();
        } finally {
            executor.shutdownNow();
            fileIO.close();
        }
        assertThat(closedCount.get()).isEqualTo(1);
    }

    @Test
    void testUncachedFileSystemRecoversAfterPoolShutdown() throws Exception {
        AtomicInteger createdCount = new AtomicInteger();
        AtomicInteger closedCount = new AtomicInteger();
        S3FileIO fileIO = newStubS3FileIO(createdCount, closedCount);
        Options options = baseOptions();
        options.set(CatalogOptions.FILE_IO_ALLOW_CACHE, false);
        fileIO.configure(CatalogContext.create(options));

        RecoverableS3AFileSystem first = (RecoverableS3AFileSystem) fileIO.getFileSystem(PATH);
        first.handleExecutionFailure(new IllegalStateException("Connection pool shut down"));
        assertThat(first.isUsable()).isFalse();

        RecoverableS3AFileSystem second = (RecoverableS3AFileSystem) fileIO.getFileSystem(PATH);
        assertThat(second).isNotSameAs(first);
        assertThat(second.isUsable()).isTrue();
        assertThat(createdCount.get()).isEqualTo(2);

        fileIO.close();
        assertThat(closedCount.get()).isEqualTo(2);
    }

    private static S3FileIO newStubS3FileIO(AtomicInteger createdCount, AtomicInteger closedCount) {
        return new S3FileIO() {
            @Override
            RecoverableS3AFileSystem newRecoverableFileSystem() {
                createdCount.incrementAndGet();
                return new StubRecoverableS3AFileSystem(closedCount);
            }
        };
    }

    private static Options baseOptions() {
        Options options = new Options();
        options.set("s3.bucket.probe", "0");
        options.set("s3.endpoint", "http://localhost:1");
        options.set("s3.endpoint.region", "us-east-1");
        options.set("s3.access-key", "ak");
        options.set("s3.secret-key", "sk");
        return options;
    }

    private static final class StubRecoverableS3AFileSystem extends RecoverableS3AFileSystem {
        private final AtomicInteger closedCount;

        private StubRecoverableS3AFileSystem(AtomicInteger closedCount) {
            this.closedCount = closedCount;
        }

        @Override
        public void initialize(URI name, Configuration conf) {
            setConf(conf);
        }

        @Override
        public void close() {
            closedCount.incrementAndGet();
        }
    }
}
