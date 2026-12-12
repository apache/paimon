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

import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.cache.CachingSeekableInputStream;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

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

    private final long cacheBudget;
    private final Semaphore fileReadPermits = new Semaphore(DEFAULT_MAX_CONCURRENT_FILE_READS);
    final DecodedCache localCache;
    @Nullable private CacheSlot owner;
    @Nullable private DecodedCache sharedCache;

    FMIndexReadContext(long cacheBudget) {
        this.cacheBudget = cacheBudget;
        this.localCache = new DecodedCache(cacheBudget);
    }

    synchronized DecodedCache cache(SeekableInputStream input) {
        if (cacheBudget == 0 || !(input instanceof CachingSeekableInputStream)) {
            return localCache;
        }
        CacheSlot slot =
                ((CachingSeekableInputStream) input).readerCache(CacheSlot.class, CacheSlot::new);
        // Pin the budget once per indexer, including when other scans change the active budget.
        if (owner == null) {
            sharedCache = slot.acquire(cacheBudget);
            owner = slot;
        }
        return slot == owner ? sharedCache : localCache;
    }

    int effectiveDemandPageSize(int configuredPageSize) {
        return (int) Math.min(configuredPageSize, Math.min(cacheBudget, Integer.MAX_VALUE));
    }

    boolean supportsLocate() {
        return cacheBudget >= MIN_LOCATE_CACHE_BYTES;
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

    // Retain only one budget per caching FileIO. Existing readers keep their original cache.
    private static final class CacheSlot {
        @Nullable private DecodedCache current;

        synchronized DecodedCache acquire(long budget) {
            if (current == null || current.budget != budget) {
                current = new DecodedCache(budget);
            }
            return current;
        }
    }

    interface Loader<T> {
        T load() throws IOException;
    }

    static final class DecodedCache {
        private final long budget;
        private final LinkedHashMap<Object, CacheEntry> entries =
                new LinkedHashMap<>(32, 0.75f, true);
        private final Map<Object, LoadGate> pending = new HashMap<>();
        private long cachedBytes;

        private DecodedCache(long budget) {
            this.budget = budget;
        }

        synchronized boolean contains(FMIndexFile.BlockInfo block) {
            return entries.containsKey(block);
        }

        @Nullable
        synchronized <T> T get(Object key, Class<T> type) {
            CacheEntry entry = entries.get(key);
            return entry == null ? null : type.cast(entry.value);
        }

        private static final class LoadGate {
            int users;
        }

        // Share cold initialization by partition. Never hold the LRU monitor during I/O.
        <T> T getOrLoad(Object key, Class<T> type, Loader<T> loader, ToLongFunction<T> weight)
                throws IOException {
            LoadGate gate;
            synchronized (this) {
                T hit = get(key, type);
                if (hit != null) {
                    return hit;
                }
                gate = pending.computeIfAbsent(key, ignored -> new LoadGate());
                gate.users++;
            }
            try {
                synchronized (gate) {
                    T hit = get(key, type);
                    if (hit != null) {
                        return hit;
                    }
                    T value = loader.load();
                    return putIfAbsent(key, type, value, weight.applyAsLong(value));
                }
            } finally {
                synchronized (this) {
                    if (--gate.users == 0) {
                        pending.remove(key);
                    }
                }
            }
        }

        synchronized <T> T putIfAbsent(Object key, Class<T> type, T value, long retainedBytes) {
            if (retainedBytes > budget) {
                return value;
            }
            CacheEntry previous = entries.putIfAbsent(key, new CacheEntry(value, retainedBytes));
            if (previous != null) {
                return type.cast(previous.value);
            }
            cachedBytes += retainedBytes;
            while (cachedBytes > budget) {
                CacheEntry eldest = entries.remove(entries.keySet().iterator().next());
                cachedBytes -= eldest.retainedBytes;
                eldest.value = null;
            }
            return value;
        }
    }

    /**
     * Per-locate hints avoid locking the shared LRU on each LF step. Eviction clears the payload
     * even if a reader still holds the entry.
     */
    static final class LocateBlocks {
        private final DecodedCache cache;
        private final Map<FMIndexFile.BlockInfo, CacheEntry> seen = new IdentityHashMap<>();

        LocateBlocks(DecodedCache cache) {
            this.cache = cache;
        }

        @Nullable
        <T> T get(FMIndexFile.BlockInfo key, Class<T> type) {
            CacheEntry entry = seen.get(key);
            Object value = entry == null ? null : entry.value;
            if (value == null) {
                synchronized (cache) {
                    entry = cache.entries.get(key);
                    if (entry == null) {
                        return null;
                    }
                    seen.put(key, entry);
                    value = entry.value;
                }
            }
            return type.cast(value);
        }
    }

    private static final class CacheEntry {
        @Nullable private volatile Object value;
        private final long retainedBytes;

        private CacheEntry(Object value, long retainedBytes) {
            this.value = value;
            this.retainedBytes = retainedBytes;
        }
    }
}
