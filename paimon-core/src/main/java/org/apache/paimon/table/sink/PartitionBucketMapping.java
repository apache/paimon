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

package org.apache.paimon.table.sink;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.ExceptionUtils;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;

import java.io.FileNotFoundException;
import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A mapping that resolves the number of buckets for each partition in a table.
 *
 * <p>Different partitions may have different bucket counts (e.g., after a rescale operation). This
 * class maintains a per-partition bucket count mapping and falls back to a default bucket count for
 * partitions that are not explicitly mapped.
 *
 * <p>This is used by components such as {@link FixedBucketRowKeyExtractor} and {@link
 * FixedBucketWriteSelector} to correctly determine the bucket assignment for rows in tables where
 * partitions may have been rescaled independently.
 *
 * @see #loadFromTable(FileStoreTable)
 * @see #resolveNumBuckets(BinaryRow)
 */
public class PartitionBucketMapping implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final Cache<CacheKey, PartitionBucketMapping> CACHE =
            Caffeine.newBuilder().maximumSize(128).executor(Runnable::run).build();

    /** The default number of buckets, used when a partition has no explicit mapping. */
    private final int defaultBucketCount;

    /** A map from partition to its specific bucket count. May be empty but never {@code null}. */
    private final Map<BinaryRow, Integer> partitionBucketMap;

    /**
     * Creates a mapping with only a default bucket count and no per-partition overrides.
     *
     * @param defaultBucketCount the default number of buckets for all partitions
     */
    public PartitionBucketMapping(int defaultBucketCount) {
        this(defaultBucketCount, Collections.emptyMap());
    }

    /**
     * Creates a mapping with a default bucket count and an explicit per-partition bucket map.
     *
     * @param defaultBucketCount the default number of buckets, used as a fallback
     * @param partitionBucketMap a map from partition (as {@link BinaryRow}) to its bucket count
     */
    public PartitionBucketMapping(
            int defaultBucketCount, Map<BinaryRow, Integer> partitionBucketMap) {
        this.defaultBucketCount = defaultBucketCount;
        this.partitionBucketMap = Collections.unmodifiableMap(new HashMap<>(partitionBucketMap));
    }

    /**
     * Loads a {@link PartitionBucketMapping} by scanning the manifest entries of the given table.
     *
     * <p>For non-partitioned tables, this returns a mapping with only the schema-defined default
     * bucket count and an empty partition map.
     *
     * <p>For partitioned tables, the method scans all manifest entries and records the {@code
     * totalBuckets} value for each partition. If a manifest disappears while scanning, a fallback
     * mapping with only the default bucket count is returned so that writers which do not need to
     * restore existing files can continue.
     *
     * @param table the {@link FileStoreTable} to load the mapping from
     * @return a {@link PartitionBucketMapping} reflecting the current bucket layout of the table
     */
    public static PartitionBucketMapping loadFromTable(FileStoreTable table) {
        try {
            if (!table.coreOptions().partitionBucketMappingCacheEnabled()) {
                return loadFromTableWithoutCache(table);
            }

            CacheKey key = CacheKey.from(table);
            return getOrLoad(
                    key,
                    table.coreOptions().partitionBucketMappingCacheMaxEntries(),
                    () -> loadFromTableWithoutCache(table));
        } catch (RuntimeException e) {
            if (ExceptionUtils.findThrowable(e, FileNotFoundException.class).isPresent()) {
                return new PartitionBucketMapping(table.schema().numBuckets());
            }
            throw e;
        }
    }

    static PartitionBucketMapping getOrLoad(
            CacheKey key, int maxEntries, Supplier<PartitionBucketMapping> mappingLoader) {
        ensureMaximumSize(maxEntries);
        return CACHE.get(
                key,
                ignored -> {
                    invalidateOlderSnapshots(key);
                    return mappingLoader.get();
                });
    }

    private static void ensureMaximumSize(int maxEntries) {
        CACHE.policy().eviction().ifPresent(eviction -> eviction.setMaximum(maxEntries));
    }

    private static void invalidateOlderSnapshots(CacheKey key) {
        CACHE.asMap().keySet().stream()
                .filter(
                        existingKey ->
                                existingKey.isSameTable(key)
                                        && existingKey.latestSnapshotId < key.latestSnapshotId)
                .forEach(CACHE::invalidate);
    }

    static PartitionBucketMapping loadFromTableWithoutCache(FileStoreTable table) {
        int defaultBuckets = table.schema().numBuckets();
        if (table.partitionKeys().isEmpty()) {
            return new PartitionBucketMapping(defaultBuckets, Collections.emptyMap());
        }

        List<SimpleFileEntry> entries = table.store().newScan().readSimpleEntries();
        return loadFromEntries(entries, table.schema());
    }

    static void clearCache() {
        CACHE.invalidateAll();
    }

    static PartitionBucketMapping getCachedMapping(FileStoreTable table) {
        return CACHE.getIfPresent(CacheKey.from(table));
    }

    static PartitionBucketMapping getCachedMapping(CacheKey key) {
        return CACHE.getIfPresent(key);
    }

    public static PartitionBucketMapping loadFromEntries(
            List<? extends FileEntry> entries, TableSchema tableSchema) {
        int defaultBuckets = tableSchema.numBuckets();
        if (tableSchema.partitionKeys().isEmpty()) {
            return new PartitionBucketMapping(defaultBuckets, Collections.emptyMap());
        }

        Map<BinaryRow, Integer> partitionBucketMap = new HashMap<>();
        for (FileEntry entry : entries) {
            int totalBuckets = entry.totalBuckets();
            // Only store partitions whose bucket count differs from the default.
            // This keeps the map empty for partitions that have never been rescaled,
            // avoiding per-partition BinaryRow copies and Integer allocations entirely.
            if (totalBuckets > 0 && totalBuckets != defaultBuckets) {
                BinaryRow partition = entry.partition();
                partitionBucketMap.putIfAbsent(partition.copy(), totalBuckets);
            }
        }
        return new PartitionBucketMapping(defaultBuckets, partitionBucketMap);
    }

    /**
     * Resolves the number of buckets for the given partition.
     *
     * <p>If the partition has an explicit entry in the partition-to-bucket map, that value is
     * returned. Otherwise, the default bucket count is returned.
     *
     * @param partition the partition key as a {@link BinaryRow}
     * @return the number of buckets for the given partition
     */
    public int resolveNumBuckets(BinaryRow partition) {
        if (partitionBucketMap != null) {
            Integer partitionBucketCount = partitionBucketMap.get(partition);
            if (partitionBucketCount != null) {
                return partitionBucketCount;
            }
        }
        return defaultBucketCount;
    }

    /** Returns whether any partition uses a bucket count different from the table default. */
    public boolean hasPartitionBucketOverrides() {
        return !partitionBucketMap.isEmpty();
    }

    static class CacheKey {
        private final String tablePath;
        private final String branch;
        private final long latestSnapshotId;
        private final long schemaId;
        private final int defaultBucketCount;

        CacheKey(
                String tablePath,
                String branch,
                long latestSnapshotId,
                long schemaId,
                int defaultBucketCount) {
            this.tablePath = tablePath;
            this.branch = branch;
            this.latestSnapshotId = latestSnapshotId;
            this.schemaId = schemaId;
            this.defaultBucketCount = defaultBucketCount;
        }

        private static CacheKey from(FileStoreTable table) {
            Long latestSnapshotId = table.snapshotManager().latestSnapshotId();
            return new CacheKey(
                    table.location().toString(),
                    table.snapshotManager().branch(),
                    latestSnapshotId == null ? -1L : latestSnapshotId,
                    table.schema().id(),
                    table.schema().numBuckets());
        }

        private boolean isSameTable(CacheKey other) {
            return schemaId == other.schemaId
                    && defaultBucketCount == other.defaultBucketCount
                    && Objects.equals(tablePath, other.tablePath)
                    && Objects.equals(branch, other.branch);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CacheKey)) {
                return false;
            }
            CacheKey cacheKey = (CacheKey) o;
            return latestSnapshotId == cacheKey.latestSnapshotId
                    && schemaId == cacheKey.schemaId
                    && defaultBucketCount == cacheKey.defaultBucketCount
                    && Objects.equals(tablePath, cacheKey.tablePath)
                    && Objects.equals(branch, cacheKey.branch);
        }

        @Override
        public int hashCode() {
            return Objects.hash(tablePath, branch, latestSnapshotId, schemaId, defaultBucketCount);
        }
    }
}
