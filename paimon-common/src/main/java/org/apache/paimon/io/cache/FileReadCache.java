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

package org.apache.paimon.io.cache;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.fs.Path;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.SupplierWithIOException;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.ToLongFunction;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Byte-bounded LRU for immutable file metadata and decoded blocks. Concurrent misses for the same
 * key share a load. Only completed loads count towards the budget and I/O runs outside the lock.
 */
public final class FileReadCache {

    private final long maxBytes;
    private final LinkedHashMap<Key<?>, Entry> entries = new LinkedHashMap<>(32, 0.75f, true);
    private final Map<Key<?>, CompletableFuture<Object>> loading = new HashMap<>();
    private long retainedBytes;

    public FileReadCache(long maxBytes) {
        checkArgument(maxBytes >= 0, "Cache size must be non-negative.");
        this.maxBytes = maxBytes;
    }

    public long maxBytes() {
        return maxBytes;
    }

    @VisibleForTesting
    public synchronized long retainedBytes() {
        return retainedBytes;
    }

    /** Check residency without updating the eviction order, for read-ahead planning. */
    public synchronized boolean contains(Key<?> key) {
        return entries.containsKey(key);
    }

    @Nullable
    public synchronized Entry entry(Key<?> key) {
        return entries.get(key);
    }

    @Nullable
    public synchronized <T> T get(Key<T> key) {
        Entry entry = entries.get(key);
        return entry == null ? null : key.type.cast(entry.value);
    }

    public <T> T getOrLoad(Key<T> key, SupplierWithIOException<T> loader, ToLongFunction<T> size)
            throws IOException {
        if (maxBytes == 0 || maxBytes < Key.overhead(key.path)) {
            return loader.get();
        }

        CompletableFuture<Object> load;
        boolean owner;
        synchronized (this) {
            T hit = get(key);
            if (hit != null) {
                return hit;
            }
            load = loading.get(key);
            owner = load == null;
            if (owner) {
                load = new CompletableFuture<>();
                loading.put(key, load);
            }
        }

        if (!owner) {
            try {
                return key.type.cast(load.join());
            } catch (CompletionException e) {
                ExceptionUtils.rethrowIOException(e.getCause());
                throw e;
            }
        }

        try {
            T value = loader.get();
            put(key, value, size.applyAsLong(value));
            load.complete(value);
            return value;
        } catch (IOException | RuntimeException | Error e) {
            load.completeExceptionally(e);
            throw e;
        } finally {
            synchronized (this) {
                loading.remove(key);
            }
        }
    }

    public synchronized <T> void put(Key<T> key, T value, long size) {
        // Include an allowance for the key, path, entry and map node, even for empty values.
        long overhead = Key.overhead(key.path);
        if (size < 0 || size > maxBytes - overhead) {
            return;
        }
        long weight = overhead + size;
        remove(key);
        while (retainedBytes > maxBytes - weight) {
            remove(entries.keySet().iterator().next());
        }
        entries.put(key, new Entry(value, weight));
        retainedBytes += weight;
    }

    private void remove(Key<?> key) {
        Entry removed = entries.remove(key);
        if (removed != null) {
            retainedBytes -= removed.weight;
            removed.value = null;
        }
    }

    /** A fast repeated lookup can hold the entry without pinning an evicted block. */
    public static final class Entry {
        @Nullable private volatile Object value;
        private final long weight;

        private Entry(Object value, long weight) {
            this.value = value;
            this.weight = weight;
        }

        @Nullable
        public Object value() {
            return value;
        }
    }

    /** The same byte range can be decoded into different types or with different options. */
    public static final class Key<T> {
        private final Path path;
        private final long fileSize;
        private final Class<T> type;
        private final long offset;
        private final long length;
        private final int variant;

        public Key(Path path, long fileSize, Class<T> type) {
            this(path, fileSize, type, 0, fileSize, 0);
        }

        public Key(Path path, long fileSize, Class<T> type, long offset, long length, int variant) {
            this.path = path;
            this.fileSize = fileSize;
            this.type = type;
            this.offset = offset;
            this.length = length;
            this.variant = variant;
        }

        public static long overhead(Path path) {
            return 160L + 2L * path.toUri().toString().length();
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Key)) {
                return false;
            }
            Key<?> that = (Key<?>) o;
            return fileSize == that.fileSize
                    && offset == that.offset
                    && length == that.length
                    && variant == that.variant
                    && type == that.type
                    && path.equals(that.path);
        }

        @Override
        public int hashCode() {
            int hash = 31 * path.hashCode() + Long.hashCode(fileSize);
            hash = 31 * hash + type.hashCode();
            hash = 31 * hash + Long.hashCode(offset);
            hash = 31 * hash + Long.hashCode(length);
            return 31 * hash + variant;
        }
    }
}
