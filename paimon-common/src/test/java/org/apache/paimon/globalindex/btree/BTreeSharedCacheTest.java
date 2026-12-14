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

package org.apache.paimon.globalindex.btree;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.LazySeekableInputStream;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.sst.BlockCache;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.IntType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests that BTree index blocks are kept in a shared cache across readers. */
public class BTreeSharedCacheTest {

    private static final int RECORD_NUM = 1000;
    private static final IntType DATA_TYPE = new IntType();
    private static final DataField FIELD = new DataField(1, "testField", DATA_TYPE);

    @TempDir private java.nio.file.Path tempPath;

    private final AtomicInteger opened = new AtomicInteger();
    private FileIO fileIO;
    private KeySerializer keySerializer;
    private GlobalIndexIOMeta meta;
    private GlobalIndexFileReader fileReader;

    @BeforeEach
    public void setUp() throws Exception {
        fileIO = LocalFileIO.create();
        keySerializer = KeySerializer.create(DATA_TYPE);
        fileReader =
                ioMeta -> {
                    opened.incrementAndGet();
                    return fileIO.newInputStream(ioMeta.filePath());
                };

        GlobalIndexFileWriter fileWriter =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return new Path(
                                        new Path(tempPath.toUri()),
                                        "test-btree-" + UUID.randomUUID() + prefix)
                                .toString();
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath)
                            throws IOException {
                        return fileIO.newOutputStream(new Path(filePath), true);
                    }
                };
        GlobalIndexSingleColumnWriter writer =
                new BTreeGlobalIndexer(Collections.singletonList(FIELD), new Options())
                        .createWriter(fileWriter);
        for (int i = 0; i < RECORD_NUM; i++) {
            writer.write(i, (long) i);
        }
        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);
        Path filePath = new Path(results.get(0).filePath());
        meta = new GlobalIndexIOMeta(filePath, fileIO.getFileSize(filePath), results.get(0).meta());
    }

    @Test
    public void testLaterScansAreServedFromSharedCache() throws Exception {
        GlobalIndexCache sharedCache = new GlobalIndexCache(1 << 20, 8 << 20);
        assertThat(scanEqual(500, sharedCache)).isEqualTo(1);
        assertThat(opened).hasValue(1);

        // a new indexer, as created for a new scan, reuses blocks loaded by the closed reader
        assertThat(scanEqual(500, sharedCache)).isEqualTo(1);
        assertThat(opened).hasValue(1);
    }

    @Test
    public void testIndependentBudgets() throws Exception {
        for (boolean metadata : new boolean[] {false, true}) {
            GlobalIndexCache cache =
                    new GlobalIndexCache(metadata ? 1 << 20 : 0, metadata ? 0 : 1 << 20);
            opened.set(0);
            assertThat(scanEqual(500, cache)).isOne();
            assertThat(scanEqual(500, cache)).isOne();
            assertThat(opened).hasValue(2);
            assertThat(cache.metadata().retainedBytes() > 0).isEqualTo(metadata);
            assertThat(cache.content().retainedBytes() > 0).isEqualTo(!metadata);
        }
    }

    @Test
    public void testScansWithoutSharedCacheReloadTheFile() throws Exception {
        BTreeGlobalIndexer indexer =
                new BTreeGlobalIndexer(Collections.singletonList(FIELD), new Options());
        assertThat(scanEqual(indexer, 500, null)).isOne();
        assertThat(scanEqual(500, null)).isOne();
        assertThat(opened).hasValue(2);

        // Reusing the same indexer must not mask a missing file after its reader closed.
        java.nio.file.Files.delete(java.nio.file.Paths.get(meta.filePath().toUri()));
        assertThatThrownBy(() -> scanEqual(indexer, 500, null))
                .hasRootCauseInstanceOf(IOException.class);
    }

    @Test
    public void testClosingReaderKeepsPagesUntilCacheManagerCloses() throws Exception {
        CacheManager manager = new CacheManager(MemorySize.VALUE_8_MB, 0);
        try {
            lookup(BlockCache.forReader(manager));
            assertThat(manager.dataCache().asMap()).isNotEmpty();
        } finally {
            manager.close();
        }
        assertThat(manager.dataCache().asMap()).isEmpty();
    }

    @Test
    public void testSharedCacheIsKeptOnCloseAndInputIsOpenedLazily() throws Exception {
        GlobalIndexCache cache = new GlobalIndexCache(1 << 20, 8 << 20);
        lookup(BlockCache.forCatalog(cache.metadata(), cache.content()));
        assertThat(opened).hasValue(1);

        lookup(BlockCache.forCatalog(cache.metadata(), cache.content()));
        assertThat(opened).hasValue(1);
    }

    @Test
    public void testCloseDoesNotBlockOnPendingLazyOpen() throws Exception {
        CountDownLatch openStarted = new CountDownLatch(1);
        CountDownLatch allowOpen = new CountDownLatch(1);
        AtomicBoolean underlyingClosed = new AtomicBoolean(false);
        LazySeekableInputStream stream =
                new LazySeekableInputStream(
                        () -> {
                            openStarted.countDown();
                            try {
                                assertThat(allowOpen.await(10, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                            return new SeekableInputStream() {
                                @Override
                                public void seek(long desired) {}

                                @Override
                                public long getPos() {
                                    return 0;
                                }

                                @Override
                                public int read() {
                                    return -1;
                                }

                                @Override
                                public int read(byte[] b, int off, int len) {
                                    return -1;
                                }

                                @Override
                                public void close() {
                                    underlyingClosed.set(true);
                                }
                            };
                        });

        CompletableFuture<Integer> readFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return stream.pread(0, new byte[4], 0, 4);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        });

        assertThat(openStarted.await(5, TimeUnit.SECONDS)).isTrue();
        // close must return immediately without waiting for allowOpen
        stream.close();
        assertThat(readFuture.isDone()).isFalse();

        allowOpen.countDown();
        assertThatThrownBy(readFuture::get)
                .isInstanceOf(ExecutionException.class)
                .hasRootCauseInstanceOf(IOException.class);
        assertThat(underlyingClosed).isTrue();
    }

    @Test
    public void testInvalidFooterIsNotKeptInSharedCache() throws Exception {
        java.nio.file.Path file = java.nio.file.Paths.get(meta.filePath().toUri());
        byte[] original = java.nio.file.Files.readAllBytes(file);
        int footer = original.length - BTreeFileFooter.ENCODED_LENGTH;
        // magic, version, and the index block offset (after the 20-byte bloom filter handle)
        int[][] corruptions = {
            {original.length - 1, 1}, {original.length - 8, 4}, {footer + 20, 8}
        };
        String[] errors = {"bad magic number", "Unsupported BTree index version", "index block"};
        for (int i = 0; i < corruptions.length; i++) {
            // a fresh cache per case, otherwise the valid footer of the previous case is a hit
            GlobalIndexCache cache = new GlobalIndexCache(1 << 20, 8 << 20);
            byte[] corrupt = original.clone();
            java.util.Arrays.fill(
                    corrupt, corruptions[i][0], corruptions[i][0] + corruptions[i][1], (byte) 0x7e);
            java.nio.file.Files.write(file, corrupt);
            assertThatThrownBy(
                            () -> lookup(BlockCache.forCatalog(cache.metadata(), cache.content())))
                    .hasStackTraceContaining(errors[i]);

            // once the file is readable again, the shared cache must not replay the bad footer
            java.nio.file.Files.write(file, original);
            lookup(BlockCache.forCatalog(cache.metadata(), cache.content()));
        }
    }

    private long scanEqual(int key, @Nullable GlobalIndexCache sharedCache) throws Exception {
        BTreeGlobalIndexer indexer =
                new BTreeGlobalIndexer(Collections.singletonList(FIELD), new Options());
        return scanEqual(indexer, key, sharedCache);
    }

    private long scanEqual(
            BTreeGlobalIndexer indexer, int key, @Nullable GlobalIndexCache sharedCache)
            throws Exception {
        try (GlobalIndexReader reader =
                indexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        RECORD_NUM,
                        null,
                        newDirectExecutorService(),
                        sharedCache)) {
            GlobalIndexResult result =
                    reader.visitEqual(new FieldRef(1, "testField", DATA_TYPE), key).join().get();
            assertThat(result.results().contains(key)).isTrue();
            return result.results().getLongCardinality();
        }
    }

    private void lookup(BlockCache.Factory cacheFactory) throws Exception {
        try (BTreeIndexReader reader =
                new BTreeIndexReader(keySerializer, fileReader, meta, cacheFactory, null)) {
            assertThat(reader.visitEqual(500).get().results().contains(500L)).isTrue();
        }
    }
}
