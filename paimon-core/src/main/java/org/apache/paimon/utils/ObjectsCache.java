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

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Segments;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.operation.metrics.CacheMetrics;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.io.IOException;
import java.util.List;
import java.util.function.Function;

import static org.apache.paimon.utils.ObjectsFile.readFromIterator;

/** Cache records to {@link SegmentsCache} by compacted serializer. */
@ThreadSafe
public abstract class ObjectsCache<K, V, S extends Segments> {

    protected final SegmentsCache<K> cache;
    protected final ObjectSerializer<V> projectedSerializer;
    protected final ThreadLocal<InternalRowSerializer> formatSerializer;
    protected final FunctionWithIOException<K, Long> fileSizeFunction;
    protected final BiFunctionWithIOE<K, Long, CloseableIterator<InternalRow>> reader;

    @Nullable protected CacheMetrics cacheMetrics;

    protected ObjectsCache(
            SegmentsCache<K> cache,
            ObjectSerializer<V> projectedSerializer,
            RowType formatSchema,
            FunctionWithIOException<K, Long> fileSizeFunction,
            BiFunctionWithIOE<K, Long, CloseableIterator<InternalRow>> reader) {
        this.cache = cache;
        this.projectedSerializer = projectedSerializer;
        this.formatSerializer =
                ThreadLocal.withInitial(() -> new InternalRowSerializer(formatSchema));
        this.fileSizeFunction = fileSizeFunction;
        this.reader = reader;
    }

    public void withCacheMetrics(@Nullable CacheMetrics cacheMetrics) {
        this.cacheMetrics = cacheMetrics;
    }

    /** Shares the byte cache with consumers using distinct whole-file and block keys. */
    @SuppressWarnings("unchecked")
    public SegmentsCache<Object> segmentsCache() {
        return (SegmentsCache<Object>) (SegmentsCache<?>) cache;
    }

    public List<V> read(K key, @Nullable Long fileSize, Filters<V> filters) throws IOException {
        return read(key, fileSize, filters, Function.identity());
    }

    public <R> List<R> read(
            K key, @Nullable Long fileSize, Filters<V> filters, Function<V, R> convertor)
            throws IOException {
        S segments = getCachedSegments(key);
        if (segments == null) {
            long size = fileSize == null ? fileSizeFunction.apply(key) : fileSize;
            if (size > cache.maxElementSize()) {
                return readFromIterator(
                        createFilteredIterator(key, size, filters),
                        projectedSerializer,
                        filters.readFilter(),
                        filters.readVFilter(),
                        convertor);
            }
            segments = loadSegments(key, size);
        }
        return readFromSegments(segments, filters, convertor);
    }

    @Nullable
    @SuppressWarnings("unchecked")
    protected S getCachedSegments(K key) {
        S segments = (S) cache.getIfPresents(key);
        if (cacheMetrics != null) {
            if (segments == null) {
                cacheMetrics.increaseMissedObject();
            } else {
                cacheMetrics.increaseHitObject();
            }
        }
        return segments;
    }

    @SuppressWarnings("unchecked")
    protected S loadSegments(K key, long fileSize) {
        return (S) cache.get(key, k -> createSegments(k, fileSize));
    }

    /** Iterator for a file too large to cache; subclasses may push {@code filters} into it. */
    protected CloseableIterator<InternalRow> createFilteredIterator(
            K key, @Nullable Long fileSize, Filters<V> filters) throws IOException {
        return reader.apply(key, fileSize);
    }

    protected abstract <R> List<R> readFromSegments(
            S segments, Filters<V> filters, Function<V, R> convertor) throws IOException;

    protected abstract S createSegments(K k, @Nullable Long fileSize);

    /** Filter context for reading. */
    public static class Filters<V> {

        private final Filter<InternalRow> readFilter;
        private final Filter<V> readVFilter;

        public Filters(Filter<InternalRow> readFilter, Filter<V> readVFilter) {
            this.readFilter = readFilter;
            this.readVFilter = readVFilter;
        }

        public Filter<InternalRow> readFilter() {
            return readFilter;
        }

        public Filter<V> readVFilter() {
            return readVFilter;
        }
    }
}
