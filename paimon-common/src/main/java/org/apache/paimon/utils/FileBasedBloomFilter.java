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

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.sst.BlockCache;
import org.apache.paimon.sst.BloomFilterHandle;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Util to apply a built bloom filter . */
public class FileBasedBloomFilter implements Closeable {

    private final BlockCache cache;
    private final BloomFilter filter;
    private final long offset;
    private final int length;
    private final boolean cacheable;

    public FileBasedBloomFilter(
            SeekableInputStream input,
            Path filePath,
            CacheManager cacheManager,
            long expectedEntries,
            long readOffset,
            int readLength) {
        this(input, filePath, cacheManager, expectedEntries, readOffset, readLength, true);
    }

    public FileBasedBloomFilter(
            SeekableInputStream input,
            Path filePath,
            CacheManager cacheManager,
            long expectedEntries,
            long readOffset,
            int readLength,
            boolean invalidateOnClose) {
        this(
                new BlockCache(filePath, input, cacheManager, invalidateOnClose),
                expectedEntries,
                readOffset,
                readLength);
    }

    private FileBasedBloomFilter(
            BlockCache cache, long expectedEntries, long readOffset, int readLength) {
        checkArgument(expectedEntries >= 0);
        this.cache = cache;
        this.filter = new BloomFilter(expectedEntries, readLength);
        this.offset = readOffset;
        this.length = readLength;
        this.cacheable = cache.canCacheIndex(length);
    }

    @Nullable
    public static FileBasedBloomFilter create(
            SeekableInputStream input,
            Path filePath,
            CacheManager cacheManager,
            @Nullable BloomFilterHandle bloomFilterHandle) {
        return create(input, filePath, cacheManager, bloomFilterHandle, true);
    }

    @Nullable
    public static FileBasedBloomFilter create(
            SeekableInputStream input,
            Path filePath,
            CacheManager cacheManager,
            @Nullable BloomFilterHandle bloomFilterHandle,
            boolean invalidateOnClose) {
        return create(
                new BlockCache(filePath, input, cacheManager, invalidateOnClose),
                bloomFilterHandle);
    }

    @Nullable
    public static FileBasedBloomFilter create(
            BlockCache cache, @Nullable BloomFilterHandle handle) {
        return handle == null
                ? null
                : new FileBasedBloomFilter(
                        cache, handle.expectedEntries(), handle.offset(), handle.size());
    }

    /** Whether the complete filter fits the configured index cache budget. */
    public boolean isCacheable() {
        return cacheable;
    }

    /** Whether the filter is currently resident; fitting the budget does not imply admission. */
    public boolean isCached() {
        return cache.getBlockSliceIfPresent(offset, length, true) != null;
    }

    /** Number of bytes needed to read the complete filter. */
    public int size() {
        return length;
    }

    /** Tests a resident filter, or returns null without reading the file on a cache miss. */
    @Nullable
    public Boolean testHashIfPresent(int hash) {
        MemorySlice cached = cache.getBlockSliceIfPresent(offset, length, true);
        return cached == null ? null : filter.testHash(hash, cached.segment());
    }

    public boolean testHash(int hash) {
        MemorySegment segment = cache.getBlock(offset, length, b -> b, true);
        return filter.testHash(hash, segment);
    }

    @VisibleForTesting
    BloomFilter bloomFilter() {
        return filter;
    }

    @Override
    public void close() throws IOException {
        cache.invalidateIndexOnClose(offset, length);
    }
}
