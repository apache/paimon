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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.compression.BlockCompressionFactory;
import org.apache.paimon.compression.CompressOptions;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.SortedGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;

/** The {@link GlobalIndexer} for bitmap index. */
public class BitmapGlobalIndexer implements SortedGlobalIndexer {

    private final KeySerializer keySerializer;
    private final GlobalIndexKeyExtractor keyExtractor;
    private final int dictionaryBlockSize;
    @Nullable private final BlockCompressionFactory compressionFactory;
    private final long fallbackScanMaxSize;

    public BitmapGlobalIndexer(DataField dataField, Options options) {
        this.keySerializer = KeySerializer.create(dataField.type());
        this.keyExtractor = GlobalIndexKeyExtractor.identity(dataField.type());
        this.dictionaryBlockSize =
                (int)
                        options.get(BitmapGlobalIndexOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE)
                                .getBytes();
        CompressOptions compressOptions =
                new CompressOptions(
                        options.get(BitmapGlobalIndexOptions.BITMAP_INDEX_COMPRESSION),
                        options.get(BitmapGlobalIndexOptions.BITMAP_INDEX_COMPRESSION_LEVEL));
        this.compressionFactory = BlockCompressionFactory.create(compressOptions);
        this.fallbackScanMaxSize =
                options.get(BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE)
                        .getBytes();
    }

    @Override
    public GlobalIndexKeyExtractor keyExtractor() {
        return keyExtractor;
    }

    @Override
    public BitmapGlobalIndexWriter createWriter(GlobalIndexFileWriter fileWriter)
            throws IOException {
        return new BitmapGlobalIndexWriter(
                fileWriter, keySerializer, dictionaryBlockSize, compressionFactory);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor) {
        return createReader(fileReader, files, totalRowCount, rowRanges, executor, null);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor,
            @Nullable GlobalIndexCache sharedCache) {
        return new LazyFilteredBitmapReader(
                fileReader,
                files,
                keySerializer,
                fallbackScanMaxSize,
                totalRowCount,
                executor,
                sharedCache);
    }

    /** Builds one lookup across bitmap files whose row IDs are relative to different ranges. */
    public GlobalIndexReader createShardedReader(
            GlobalIndexFileReader fileReader,
            Map<Range, List<GlobalIndexIOMeta>> shards,
            ExecutorService executor) {
        return createShardedReader(fileReader, shards, executor, null);
    }

    public GlobalIndexReader createShardedReader(
            GlobalIndexFileReader fileReader,
            Map<Range, List<GlobalIndexIOMeta>> shards,
            ExecutorService executor,
            @Nullable GlobalIndexCache sharedCache) {
        return new LazyFilteredBitmapReader(
                fileReader, shards, keySerializer, fallbackScanMaxSize, executor, sharedCache);
    }
}
