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
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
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
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.IntType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.assertj.core.api.Assertions.assertThat;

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
        assertThat(scanEqual(500)).isEqualTo(1);
        assertThat(opened).hasValue(1);

        // a new indexer, as created for a new scan, reuses blocks loaded by the closed reader
        assertThat(scanEqual(500)).isEqualTo(1);
        assertThat(opened).hasValue(1);

        assertThat(
                        BTreeGlobalIndexer.sharedCacheManager(
                                BTreeIndexOptions.BTREE_INDEX_CACHE_SIZE.defaultValue(),
                                BTreeIndexOptions.BTREE_INDEX_HIGH_PRIORITY_POOL_RATIO
                                        .defaultValue()))
                .isSameAs(
                        BTreeGlobalIndexer.sharedCacheManager(
                                BTreeIndexOptions.BTREE_INDEX_CACHE_SIZE.defaultValue(),
                                BTreeIndexOptions.BTREE_INDEX_HIGH_PRIORITY_POOL_RATIO
                                        .defaultValue()));
    }

    @Test
    public void testPrivateCacheIsInvalidatedOnClose() throws Exception {
        CacheManager cacheManager = new CacheManager(MemorySize.VALUE_8_MB, 0);
        lookup(cacheManager, false);
        lookup(cacheManager, false);
        assertThat(opened).hasValue(2);
    }

    @Test
    public void testSharedCacheIsKeptOnCloseAndInputIsOpenedLazily() throws Exception {
        CacheManager cacheManager = new CacheManager(MemorySize.VALUE_8_MB, 0);
        lookup(cacheManager, true);
        assertThat(opened).hasValue(1);

        lookup(cacheManager, true);
        assertThat(opened).hasValue(1);
    }

    private long scanEqual(int key) throws Exception {
        BTreeGlobalIndexer indexer =
                new BTreeGlobalIndexer(Collections.singletonList(FIELD), new Options());
        try (GlobalIndexReader reader =
                indexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        RECORD_NUM,
                        null,
                        newDirectExecutorService())) {
            GlobalIndexResult result =
                    reader.visitEqual(new FieldRef(1, "testField", DATA_TYPE), key).join().get();
            assertThat(result.results().contains(key)).isTrue();
            return result.results().getLongCardinality();
        }
    }

    private void lookup(CacheManager cacheManager, boolean sharedCache) throws Exception {
        try (BTreeIndexReader reader =
                new BTreeIndexReader(
                        keySerializer, fileReader, meta, cacheManager, sharedCache, null)) {
            assertThat(reader.visitEqual(500).get().results().contains(500L)).isTrue();
        }
    }
}
