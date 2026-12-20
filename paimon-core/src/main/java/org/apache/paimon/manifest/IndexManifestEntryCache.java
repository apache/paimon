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

package org.apache.paimon.manifest;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.RandomAccessInputView;
import org.apache.paimon.data.Segments;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.LongArrayList;
import org.apache.paimon.utils.ObjectSerializer;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SegmentsCache;
import org.apache.paimon.utils.SimpleObjectsCache;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Keeps one copy of the manifest in file order and indexes row offsets by partition and bucket. */
final class IndexManifestEntryCache extends SimpleObjectsCache<Path, IndexManifestEntry> {

    IndexManifestEntryCache(
            SegmentsCache<Path> cache,
            ObjectSerializer<IndexManifestEntry> serializer,
            RowType formatType,
            IndexManifestFile file) {
        super(cache, serializer, formatType, file::fileSize, file::createIterator);
    }

    private static Pair<BinaryRow, Integer> bucket(InternalRow row) {
        return Pair.of(
                IndexManifestEntrySerializer.partitionGetter().apply(row),
                IndexManifestEntrySerializer.bucketGetter().apply(row));
    }

    @Override
    protected Segments createSegments(Path path, @Nullable Long fileSize) {
        Map<Pair<BinaryRow, Integer>, LongArrayList> offsets = new HashMap<>();
        Segments rows =
                createSegments(
                        path,
                        fileSize,
                        (row, offset) ->
                                offsets.computeIfAbsent(bucket(row), k -> new LongArrayList(1))
                                        .add(offset));
        return new IndexedSegments(rows, offsets);
    }

    @Override
    protected <R> List<R> readFromSegments(
            Segments segments,
            Filters<IndexManifestEntry> filters,
            Function<IndexManifestEntry, R> convertor)
            throws IOException {
        IndexedSegments indexed = (IndexedSegments) segments;
        if (!(filters.readFilter() instanceof BucketFilter)) {
            return super.readFromSegments(indexed.rows, filters, convertor);
        }

        BucketFilter filter = (BucketFilter) filters.readFilter();
        if (filter.buckets.size() >= indexed.offsets.size()
                && filter.buckets.containsAll(indexed.offsets.keySet())) {
            return super.readFromSegments(
                    indexed.rows,
                    new Filters<>(filter.rowFilter, filters.readVFilter()),
                    convertor);
        }

        InternalRowSerializer serializer = formatSerializer.get();
        RandomAccessInputView view = createInputView(indexed.rows);
        BinaryRow row = new BinaryRow(serializer.getArity());
        List<R> result = new ArrayList<>();
        for (long offset : indexed.offsets(filter.buckets)) {
            view.setReadPosition(offset);
            serializer.mapFromPages(row, view);
            if (filter.rowFilter.test(row)) {
                IndexManifestEntry entry = projectedSerializer.fromRow(row);
                if (filters.readVFilter().test(entry)) {
                    result.add(convertor.apply(entry));
                }
            }
        }
        return result;
    }

    /** Only uncached and oversized manifests use {@link #test}. Cached reads use bucket offsets. */
    static final class BucketFilter implements Filter<InternalRow> {
        private final Set<Pair<BinaryRow, Integer>> buckets;
        private final Filter<InternalRow> rowFilter;
        @Nullable private final LazyField<Set<BinaryRow>> partitions;

        BucketFilter(
                Set<Pair<BinaryRow, Integer>> buckets,
                Filter<InternalRow> rowFilter,
                boolean prefetchPartitions) {
            this.buckets = buckets;
            this.rowFilter = rowFilter;
            this.partitions =
                    prefetchPartitions
                            ? new LazyField<>(
                                    () ->
                                            buckets.stream()
                                                    .map(Pair::getLeft)
                                                    .collect(Collectors.toSet()))
                            : null;
        }

        @Override
        public boolean test(InternalRow row) {
            if (!rowFilter.test(row)) {
                return false;
            }
            return partitions == null
                    ? buckets.contains(bucket(row))
                    : partitions
                            .get()
                            .contains(IndexManifestEntrySerializer.partitionGetter().apply(row));
        }
    }

    private static final class IndexedSegments implements Segments {
        private static final long[] NO_OFFSETS = new long[0];

        private final Segments rows;
        private final Map<Pair<BinaryRow, Integer>, long[]> offsets = new HashMap<>();
        private final long size;

        IndexedSegments(Segments rows, Map<Pair<BinaryRow, Integer>, LongArrayList> positions) {
            this.rows = rows;
            long bytes = rows.totalMemorySize();
            for (Map.Entry<Pair<BinaryRow, Integer>, LongArrayList> entry : positions.entrySet()) {
                long[] values = entry.getValue().toArray();
                offsets.put(entry.getKey(), values);
                // Include the map entry, key, partition and offset array in the cache weight.
                bytes +=
                        192L
                                + entry.getKey().getLeft().getSizeInBytes()
                                + (long) values.length * Long.BYTES;
            }
            this.size = bytes;
        }

        private long[] offsets(Set<Pair<BinaryRow, Integer>> buckets) {
            if (buckets.size() == 1) {
                return offsets.getOrDefault(buckets.iterator().next(), NO_OFFSETS);
            }
            // A bucket can occur in multiple non-contiguous runs. Preserve manifest order.
            return buckets.stream()
                    .map(offsets::get)
                    .filter(Objects::nonNull)
                    .flatMapToLong(Arrays::stream)
                    .sorted()
                    .toArray();
        }

        @Override
        public long totalMemorySize() {
            return size;
        }
    }
}
