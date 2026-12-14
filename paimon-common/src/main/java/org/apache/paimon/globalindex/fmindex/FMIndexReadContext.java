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

package org.apache.paimon.globalindex.fmindex;

import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.io.cache.FileReadCache;

import javax.annotation.Nullable;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.function.Supplier;

/** Shared bounded LRU and read-concurrency guard for FM blocks. */
final class FMIndexReadContext {

    private static final int DEFAULT_MAX_CONCURRENT_FILE_READS = 8;
    // A full decoded quaternary rank block contains packed words plus four rank-prefix integers
    // per 64 words and one terminal prefix. It is larger than a bit-rank or sampled-value block.
    private static final long QUAD_BLOCK_WORD_BYTES = FMIndexFile.BLOCK_WORDS * Long.BYTES;
    private static final long QUAD_BLOCK_PREFIX_BYTES =
            ((FMIndexFile.BLOCK_WORDS + 63L) / 64L + 1L) * 4L * Integer.BYTES;
    // A locate must at least retain its largest decoded block; otherwise repeated access performs
    // another physical read every time.
    private static final long MIN_LOCATE_CACHE_BYTES =
            QUAD_BLOCK_WORD_BYTES + QUAD_BLOCK_PREFIX_BYTES;

    final GlobalIndexCache cache;
    private final Semaphore fileReadPermits = new Semaphore(DEFAULT_MAX_CONCURRENT_FILE_READS);

    FMIndexReadContext(GlobalIndexCache cache) {
        this.cache = cache;
    }

    int effectiveDemandPageSize(int configuredPageSize) {
        return (int) Math.min(configuredPageSize, cache.content().maxBytes());
    }

    boolean supportsLocate(GlobalIndexIOMeta file) {
        return cache.content().maxBytes()
                >= MIN_LOCATE_CACHE_BYTES + FileReadCache.Key.overhead(file.filePath());
    }

    private static <T> FileReadCache.Key<T> key(
            GlobalIndexIOMeta file, FMIndexFile.BlockInfo block, Class<T> type) {
        return new FileReadCache.Key<>(
                file.filePath(),
                file.fileSize(),
                type,
                block.offset,
                block.storedLength,
                block.checksum);
    }

    Object pageLock(GlobalIndexIOMeta file, FMIndexFile.BlockInfo first, Class<?> type) {
        return cache.fmPageLock(key(file, first, type));
    }

    boolean contains(GlobalIndexIOMeta file, FMIndexFile.BlockInfo block, Class<?> type) {
        return cache.content().contains(key(file, block, type));
    }

    @Nullable
    <T> T get(GlobalIndexIOMeta file, FMIndexFile.BlockInfo block, Class<T> type) {
        return cache.content().get(key(file, block, type));
    }

    <T> void put(
            GlobalIndexIOMeta file,
            FMIndexFile.BlockInfo block,
            Class<T> type,
            T value,
            int retainedBytes) {
        cache.content().put(key(file, block, type), value, retainedBytes);
    }

    <T> T withFileReadPermit(Supplier<T> supplier) {
        boolean acquired = false;
        try {
            fileReadPermits.acquire();
            acquired = true;
            return supplier.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting to read an FM index file.", e);
        } finally {
            if (acquired) {
                fileReadPermits.release();
            }
        }
    }

    /** Reuse rank blocks during a locate without locking the LRU on every LF step. */
    final class LocateBlocks {
        private final GlobalIndexIOMeta file;
        private final Map<FMIndexFile.BlockInfo, FileReadCache.Entry> seen =
                new IdentityHashMap<>();

        LocateBlocks(GlobalIndexIOMeta file) {
            this.file = file;
        }

        @Nullable
        <T> T get(FMIndexFile.BlockInfo block, Class<T> type) {
            FileReadCache.Entry entry = seen.get(block);
            Object value = entry == null ? null : entry.value();
            if (value == null) {
                entry = cache.content().entry(key(file, block, type));
                if (entry == null) {
                    return null;
                }
                seen.put(block, entry);
                value = entry.value();
            }
            return type.cast(value);
        }
    }
}
