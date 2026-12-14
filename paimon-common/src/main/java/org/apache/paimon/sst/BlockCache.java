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

package org.apache.paimon.sst;

import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.VectoredReadable;
import org.apache.paimon.io.cache.CacheKey;
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.utils.IOUtils;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.function.Function;

/** Cache for block reading. */
public class BlockCache implements Closeable {

    /** Binds the cache policy to each file opened by a reader. */
    @FunctionalInterface
    public interface Factory {
        BlockCache create(Path path, long fileSize, SeekableInputStream input);
    }

    public static Factory forReader(CacheManager manager) {
        return (path, size, stream) -> new BlockCache(path, stream, manager);
    }

    public static Factory forCatalog(FileReadCache metadata, FileReadCache content) {
        return (path, size, stream) -> new BlockCache(path, size, stream, metadata, content);
    }

    private final Path filePath;
    private final SeekableInputStream input;
    @Nullable private final CacheManager cacheManager;
    @Nullable private final FileReadCache metadata;
    @Nullable private final FileReadCache content;
    private final long fileSize;

    public BlockCache(Path filePath, SeekableInputStream input, CacheManager cacheManager) {
        this.filePath = filePath;
        this.input = input;
        this.cacheManager = cacheManager;
        this.metadata = null;
        this.content = null;
        this.fileSize = -1;
    }

    private BlockCache(
            Path filePath,
            long fileSize,
            SeekableInputStream input,
            FileReadCache metadata,
            FileReadCache content) {
        this.filePath = filePath;
        this.fileSize = fileSize;
        this.input = input;
        this.metadata = metadata;
        this.content = content;
        this.cacheManager = null;
    }

    private FileReadCache.Key<MemorySlice> key(long position, int length) {
        return new FileReadCache.Key<>(filePath, fileSize, MemorySlice.class, position, length, 0);
    }

    public boolean canCacheIndex(int length) {
        return metadata == null
                ? cacheManager.canFitPage(length, true)
                : length <= metadata.maxBytes() - FileReadCache.Key.overhead(filePath);
    }

    public boolean containsIndex(long position, int length) {
        return metadata == null
                ? cacheManager.contains(CacheKey.forPosition(filePath, position, length, true))
                : metadata.contains(key(position, length));
    }

    /** Cache a decoded metadata object only for immutable files in the catalog. */
    public <T> T readMetadata(
            long offset, int length, Class<T> type, long weight, Function<byte[], T> decode)
            throws IOException {
        if (metadata == null) {
            return decode.apply(readFrom(offset, length));
        }
        return metadata.getOrLoad(
                new FileReadCache.Key<>(filePath, fileSize, type, offset, length, 0),
                () -> decode.apply(readFrom(offset, length)),
                ignored -> weight);
    }

    private byte[] readFrom(long offset, int length) throws IOException {
        byte[] buffer = new byte[length];
        if (input instanceof VectoredReadable) {
            ((VectoredReadable) input).preadFully(offset, buffer, 0, length);
        } else {
            synchronized (input) {
                input.seek(offset);
                IOUtils.readFully(input, buffer);
            }
        }
        return buffer;
    }

    public MemorySegment getBlock(
            long position, int length, Function<byte[], byte[]> decompressFunc, boolean isIndex) {
        if (metadata != null) {
            return CacheManager.asSegment(
                    getBlockSlice(
                            position,
                            length,
                            b -> MemorySlice.wrap(decompressFunc.apply(b)),
                            isIndex));
        }
        CacheKey cacheKey = CacheKey.forPosition(filePath, position, length, isIndex);

        // Construct the capturing loader only on misses; hits use the shared cache directly.
        MemorySegment cached = cacheManager.getPageIfPresent(cacheKey);
        if (cached != null) {
            return cached;
        }
        return cacheManager.getPage(
                cacheKey,
                key -> {
                    byte[] bytes = readFrom(position, length);
                    return decompressFunc.apply(bytes);
                });
    }

    /** Returns a decoded block if resident, without reading the file. */
    @Nullable
    public MemorySlice getBlockSliceIfPresent(long position, int length, boolean isIndex) {
        if (metadata != null) {
            return (isIndex ? metadata : content).get(key(position, length));
        }
        return cacheManager.getPageSliceIfPresent(
                CacheKey.forPosition(filePath, position, length, isIndex));
    }

    /**
     * Reads and caches a decoded block without copying an uncompressed payload out of its buffer.
     */
    public MemorySlice getBlockSlice(
            long position, int length, Function<byte[], MemorySlice> decoder, boolean isIndex) {
        if (metadata != null) {
            try {
                return (isIndex ? metadata : content)
                        .getOrLoad(
                                key(position, length),
                                () -> decoder.apply(readFrom(position, length)),
                                slice -> slice.segment().size());
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
        CacheKey cacheKey = CacheKey.forPosition(filePath, position, length, isIndex);
        MemorySlice cached = cacheManager.getPageSliceIfPresent(cacheKey);
        if (cached != null) {
            return cached;
        }
        return cacheManager.getPageSlice(cacheKey, key -> readFrom(position, length), decoder);
    }

    public void invalidateIndex(long position, int length) {
        if (cacheManager != null) {
            cacheManager.invalidPage(CacheKey.forPosition(filePath, position, length, true));
        }
    }

    @Override
    public void close() throws IOException {
        if (cacheManager != null) {
            cacheManager.invalidFile(filePath);
        }
    }
}
