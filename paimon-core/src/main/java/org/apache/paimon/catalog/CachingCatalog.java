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

package org.apache.paimon.catalog;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.utils.DVMetaCache;
import org.apache.paimon.utils.SegmentsCache;
import org.apache.paimon.utils.StringUtils;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Ticker;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Weigher;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;

import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;
import static org.apache.paimon.catalog.Identifier.SYSTEM_BRANCH_PREFIX;
import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.options.CatalogOptions.CACHE_DV_MAX_NUM;
import static org.apache.paimon.options.CatalogOptions.CACHE_ENABLED;
import static org.apache.paimon.options.CatalogOptions.CACHE_EXPIRE_AFTER_ACCESS;
import static org.apache.paimon.options.CatalogOptions.CACHE_EXPIRE_AFTER_WRITE;
import static org.apache.paimon.options.CatalogOptions.CACHE_FILE_FORMAT_METADATA_MAX_SIZE;
import static org.apache.paimon.options.CatalogOptions.CACHE_GLOBAL_INDEX_CONTENT_MAX_SIZE;
import static org.apache.paimon.options.CatalogOptions.CACHE_GLOBAL_INDEX_METADATA_MAX_SIZE;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_MAX_MEMORY;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SIDECAR_MAX_MEMORY;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SMALL_FILE_MEMORY;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SMALL_FILE_THRESHOLD;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SOFT_VALUES;
import static org.apache.paimon.options.CatalogOptions.CACHE_PARTITION_MAX_NUM;
import static org.apache.paimon.options.CatalogOptions.CACHE_SNAPSHOT_MAX_NUM_PER_TABLE;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** A {@link Catalog} to cache databases and tables and manifests. */
public class CachingCatalog extends DelegateCatalog {

    private final Options options;

    private final Duration expireAfterAccess;
    private final Duration expireAfterWrite;
    private final int snapshotMaxNumPerTable;
    private final long cachedPartitionMaxNum;

    private final Object partitionCacheLock = new Object();
    // In-flight loads keep their tokens alive; idle branch tokens can be collected.
    private final Cache<Identifier, Object> partitionLoadTokens =
            Caffeine.newBuilder().weakValues().executor(Runnable::run).build();

    protected Cache<String, Database> databaseCache;
    protected Cache<Identifier, Table> tableCache;
    @Nullable protected final SegmentsCache<Path> manifestCache;
    @Nullable protected final SegmentsCache<Path> manifestSidecarCache;
    // partition cache will affect data latency
    @Nullable protected Cache<Identifier, List<Partition>> partitionCache;
    @Nullable protected DVMetaCache dvMetaCache;
    protected final FileReadCache fileFormatMetadataCache;
    protected final GlobalIndexCache globalIndexCache;

    public CachingCatalog(Catalog wrapped, Options options) {
        super(wrapped);
        this.options = options;
        MemorySize manifestMaxMemory = options.get(CACHE_MANIFEST_SMALL_FILE_MEMORY);
        long manifestCacheThreshold = options.get(CACHE_MANIFEST_SMALL_FILE_THRESHOLD).getBytes();
        Optional<MemorySize> maxMemory = options.getOptional(CACHE_MANIFEST_MAX_MEMORY);
        if (maxMemory.isPresent() && maxMemory.get().compareTo(manifestMaxMemory) > 0) {
            // cache all manifest files
            manifestMaxMemory = maxMemory.get();
            manifestCacheThreshold = Long.MAX_VALUE;
        }

        this.expireAfterAccess = options.get(CACHE_EXPIRE_AFTER_ACCESS);
        if (expireAfterAccess.isZero() || expireAfterAccess.isNegative()) {
            throw new IllegalArgumentException(
                    "When 'cache.expire-after-access' is set to negative or 0, the catalog cache should be disabled.");
        }
        this.expireAfterWrite = options.get(CACHE_EXPIRE_AFTER_WRITE);
        if (expireAfterWrite.isZero() || expireAfterWrite.isNegative()) {
            throw new IllegalArgumentException(
                    "When 'cache.expire-after-write' is set to negative or 0, the catalog cache should be disabled.");
        }

        this.snapshotMaxNumPerTable = options.get(CACHE_SNAPSHOT_MAX_NUM_PER_TABLE);
        boolean manifestCacheSoftValues = options.get(CACHE_MANIFEST_SOFT_VALUES);
        this.manifestCache =
                SegmentsCache.create(
                        (int) CoreOptions.PAGE_SIZE.defaultValue().getBytes(),
                        manifestMaxMemory,
                        manifestCacheThreshold,
                        expireAfterAccess,
                        manifestCacheSoftValues);

        MemorySize sidecarMaxMemory = options.get(CACHE_MANIFEST_SIDECAR_MAX_MEMORY);
        this.manifestSidecarCache =
                sidecarMaxMemory.getBytes() == 0
                        ? manifestCache
                        : SegmentsCache.create(
                                (int) CoreOptions.PAGE_SIZE.defaultValue().getBytes(),
                                sidecarMaxMemory,
                                sidecarMaxMemory.getBytes(),
                                expireAfterAccess,
                                manifestCacheSoftValues);

        this.cachedPartitionMaxNum = options.get(CACHE_PARTITION_MAX_NUM);

        int cacheDvMaxNum = options.get(CACHE_DV_MAX_NUM);
        if (cacheDvMaxNum > 0) {
            this.dvMetaCache = new DVMetaCache(cacheDvMaxNum);
        }

        // Preserve explicit zero budgets so readers do not fall back to private caches.
        this.fileFormatMetadataCache =
                new FileReadCache(options.get(CACHE_FILE_FORMAT_METADATA_MAX_SIZE).getBytes());
        this.globalIndexCache =
                new GlobalIndexCache(
                        options.get(CACHE_GLOBAL_INDEX_METADATA_MAX_SIZE).getBytes(),
                        options.get(CACHE_GLOBAL_INDEX_CONTENT_MAX_SIZE).getBytes());
        init(Ticker.systemTicker());
    }

    @VisibleForTesting
    void init(Ticker ticker) {
        this.databaseCache =
                Caffeine.newBuilder()
                        .softValues()
                        .executor(Runnable::run)
                        .expireAfterAccess(expireAfterAccess)
                        .expireAfterWrite(expireAfterWrite)
                        .ticker(ticker)
                        .build();
        this.tableCache =
                Caffeine.newBuilder()
                        .softValues()
                        .executor(Runnable::run)
                        .expireAfterAccess(expireAfterAccess)
                        .expireAfterWrite(expireAfterWrite)
                        .ticker(ticker)
                        .build();
        this.partitionCache =
                cachedPartitionMaxNum == 0
                        ? null
                        : Caffeine.newBuilder()
                                .softValues()
                                .executor(Runnable::run)
                                .expireAfterAccess(expireAfterAccess)
                                .expireAfterWrite(expireAfterWrite)
                                .weigher(
                                        (Weigher<Identifier, List<Partition>>)
                                                (identifier, v) -> v.size())
                                .maximumWeight(cachedPartitionMaxNum)
                                .ticker(ticker)
                                .build();
    }

    @VisibleForTesting
    public Cache<Identifier, Table> tableCache() {
        return tableCache;
    }

    public static Catalog tryToCreate(Catalog catalog, Options options) {
        if (!options.get(CACHE_ENABLED)) {
            return catalog;
        }

        return new CachingCatalog(catalog, options);
    }

    @Override
    public CatalogLoader catalogLoader() {
        return new CachingCatalogLoader(wrapped.catalogLoader(), options);
    }

    @Override
    public Database getDatabase(String databaseName) throws DatabaseNotExistException {
        Database database = databaseCache.getIfPresent(databaseName);
        if (database != null) {
            return database;
        }

        database = super.getDatabase(databaseName);
        databaseCache.put(databaseName, database);
        return database;
    }

    @Override
    public void dropDatabase(String name, boolean ignoreIfNotExists, boolean cascade)
            throws DatabaseNotExistException, DatabaseNotEmptyException {
        super.dropDatabase(name, ignoreIfNotExists, cascade);
        databaseCache.invalidate(name);
        if (cascade) {
            tableCache.asMap().keySet().stream()
                    .filter(identifier -> identifier.getDatabaseName().equals(name))
                    .forEach(this::invalidateCache);
            if (partitionCache != null) {
                synchronized (partitionCacheLock) {
                    partitionCache.asMap().keySet().stream()
                            .filter(identifier -> identifier.getDatabaseName().equals(name))
                            .forEach(this::invalidateCache);
                    // Stop in-flight loads from repopulating the cache after the drop.
                    partitionLoadTokens.asMap().keySet().stream()
                            .filter(identifier -> identifier.getDatabaseName().equals(name))
                            .forEach(this::invalidateCache);
                }
            }
        }
    }

    @Override
    public void alterDatabase(String name, List<PropertyChange> changes, boolean ignoreIfNotExists)
            throws DatabaseNotExistException {
        super.alterDatabase(name, changes, ignoreIfNotExists);
        databaseCache.invalidate(name);
    }

    @Override
    public void dropTable(Identifier identifier, boolean ignoreIfNotExists)
            throws TableNotExistException {
        try {
            super.dropTable(identifier, ignoreIfNotExists);
        } finally {
            // a failed drop may already have removed the table
            invalidateBranchPartitions(identifier);
            invalidateTable(identifier);
        }

        // clear all branch tables of this table
        for (Identifier i : tableCache.asMap().keySet()) {
            if (identifier.getTableName().equals(i.getTableName())
                    && identifier.getDatabaseName().equals(i.getDatabaseName())) {
                tableCache.invalidate(i);
            }
        }
    }

    private void invalidateBranchPartitions(Identifier identifier) {
        if (partitionCache == null
                || identifier.getDatabaseName() == null
                || identifier.getObjectName() == null) {
            return;
        }

        String branchPrefix =
                identifier.getObjectName() + SYSTEM_TABLE_SPLITTER + SYSTEM_BRANCH_PREFIX;
        Predicate<Identifier> isBranch =
                key ->
                        identifier.getDatabaseName().equals(key.getDatabaseName())
                                && StringUtils.startsWith(key.getObjectName(), branchPrefix);
        // A branch can have a cached listing or a pending load without a cached table.
        synchronized (partitionCacheLock) {
            partitionCache.asMap().keySet().removeIf(isBranch);
            partitionLoadTokens.asMap().keySet().removeIf(isBranch);
        }
    }

    @Override
    public void createBranch(Identifier identifier, String branch, @Nullable String fromTag)
            throws TableNotExistException, BranchAlreadyExistException, TagNotExistException {
        try {
            super.createBranch(identifier, branch, fromTag);
        } finally {
            invalidateBranchCache(identifier, branch);
        }
    }

    @Override
    public void createBranch(
            Identifier identifier, String branch, @Nullable String fromTag, boolean ignoreIfExists)
            throws TableNotExistException, BranchAlreadyExistException, TagNotExistException {
        try {
            super.createBranch(identifier, branch, fromTag, ignoreIfExists);
        } finally {
            invalidateBranchCache(identifier, branch);
        }
    }

    @Override
    public void dropBranch(Identifier identifier, String branch) throws BranchNotExistException {
        try {
            super.dropBranch(identifier, branch);
        } finally {
            // The server may have dropped the branch even if the request failed.
            invalidateBranchCache(identifier, branch);
        }
    }

    private void invalidateBranchCache(Identifier identifier, String branch) {
        if (branch == null || DEFAULT_MAIN_BRANCH.equals(branch)) {
            return;
        }

        // Use the actual object name so a branch named MAIN has a separate key.
        invalidateCache(
                new Identifier(
                        identifier.getDatabaseName(),
                        identifier.getTableName()
                                + SYSTEM_TABLE_SPLITTER
                                + SYSTEM_BRANCH_PREFIX
                                + branch));
    }

    private void invalidateCache(Identifier identifier) {
        tableCache.invalidate(identifier);
        invalidatePartitionCache(identifier);
    }

    private void invalidatePartitionCache(Identifier identifier) {
        if (partitionCache != null) {
            synchronized (partitionCacheLock) {
                partitionLoadTokens.invalidate(identifier);
                partitionCache.invalidate(identifier);
            }
        }
    }

    @Override
    public void renameTable(Identifier fromTable, Identifier toTable, boolean ignoreIfNotExists)
            throws TableNotExistException, TableAlreadyExistException {
        super.renameTable(fromTable, toTable, ignoreIfNotExists);
        invalidateTable(fromTable);
    }

    @Override
    public void alterTable(
            Identifier identifier, List<SchemaChange> changes, boolean ignoreIfNotExists)
            throws TableNotExistException, ColumnAlreadyExistException, ColumnNotExistException {
        super.alterTable(identifier, changes, ignoreIfNotExists);
        invalidateTable(identifier);
    }

    @Override
    public void replaceTable(Identifier identifier, Schema newSchema, boolean ignoreIfNotExists)
            throws TableNotExistException {
        super.replaceTable(identifier, newSchema, ignoreIfNotExists);
        invalidateTable(identifier);
    }

    @Override
    public Table getTable(Identifier identifier) throws TableNotExistException {
        // For system table, do not cache it directly. Instead, cache the origin table and then wrap
        // it to generate the system table.
        if (identifier.isSystemTable()) {
            Identifier originIdentifier =
                    new Identifier(
                            identifier.getDatabaseName(),
                            identifier.getTableName(),
                            identifier.getBranchName(),
                            null);
            Table originTable = getTable(originIdentifier);
            Table table =
                    SystemTableLoader.load(
                            checkNotNull(identifier.getSystemTableName()),
                            (FileStoreTable) originTable);
            if (table == null) {
                throw new TableNotExistException(identifier);
            }
            return table;
        }

        try {
            return tableCache.get(identifier, this::loadTable);
        } catch (TableLoadingException e) {
            throw e.tableNotExistException();
        }
    }

    private Table loadTable(Identifier identifier) {
        Table table;
        try {
            table = wrapped.getTable(identifier);
        } catch (TableNotExistException e) {
            throw new TableLoadingException(e);
        }

        if (table instanceof FileStoreTable) {
            FileStoreTable storeTable = (FileStoreTable) table;
            storeTable.setSnapshotCache(
                    Caffeine.newBuilder()
                            .softValues()
                            .expireAfterAccess(expireAfterAccess)
                            .expireAfterWrite(expireAfterWrite)
                            .maximumSize(snapshotMaxNumPerTable)
                            .executor(Runnable::run)
                            .build());
            storeTable.setStatsCache(
                    Caffeine.newBuilder()
                            .softValues()
                            .expireAfterAccess(expireAfterAccess)
                            .expireAfterWrite(expireAfterWrite)
                            .maximumSize(5)
                            .executor(Runnable::run)
                            .build());
            if (manifestCache != null) {
                storeTable.setManifestCache(manifestCache);
            }
            if (manifestSidecarCache != null) {
                storeTable.setManifestSidecarCache(manifestSidecarCache);
            }
            if (dvMetaCache != null) {
                storeTable.setDVMetaCache(dvMetaCache);
            }
            storeTable.setFileFormatMetadataCache(fileFormatMetadataCache);
            storeTable.setGlobalIndexCache(globalIndexCache);
        }

        return table;
    }

    private static class TableLoadingException extends RuntimeException {

        private final TableNotExistException tableNotExistException;

        private TableLoadingException(TableNotExistException cause) {
            super(cause);
            this.tableNotExistException = cause;
        }

        private TableNotExistException tableNotExistException() {
            return tableNotExistException;
        }
    }

    @Override
    public List<Partition> listPartitions(Identifier identifier) throws TableNotExistException {
        if (partitionCache == null) {
            return wrapped.listPartitions(identifier);
        }

        List<Partition> result = partitionCache.getIfPresent(identifier);
        return result == null ? loadPartitions(identifier) : result;
    }

    private List<Partition> loadPartitions(Identifier identifier) throws TableNotExistException {
        Object token;
        synchronized (partitionCacheLock) {
            token = partitionLoadTokens.get(identifier, ignored -> new Object());
        }
        List<Partition> result = wrapped.listPartitions(identifier);
        synchronized (partitionCacheLock) {
            if (partitionLoadTokens.getIfPresent(identifier) == token) {
                partitionCache.put(identifier, result);
            }
        }
        return result;
    }

    @Override
    public void createPartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        wrapped.createPartitions(identifier, partitions);
        invalidatePartitionCache(identifier);
    }

    @Override
    public void createPartitions(
            Identifier identifier,
            List<Map<String, String>> partitions,
            boolean ignoreIfExists,
            @Nullable List<PartitionStatistics> statistics,
            boolean replaceStatistics,
            @Nullable List<Map<String, String>> partitionOptions)
            throws TableNotExistException {
        wrapped.createPartitions(
                identifier,
                partitions,
                ignoreIfExists,
                statistics,
                replaceStatistics,
                partitionOptions);
        invalidatePartitionCache(identifier);
    }

    @Override
    public void dropPartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        wrapped.dropPartitions(identifier, partitions);
        invalidatePartitionCache(identifier);
    }

    @Override
    public void alterPartitions(Identifier identifier, List<PartitionStatistics> partitions)
            throws TableNotExistException {
        wrapped.alterPartitions(identifier, partitions);
        invalidatePartitionCache(identifier);
    }

    @Override
    public void markDonePartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        wrapped.markDonePartitions(identifier, partitions);
        if (partitionCache != null) {
            synchronized (partitionCacheLock) {
                // also stops a pending load from caching the listing it read before the mark
                partitionLoadTokens.invalidate(identifier);
                partitionCache.invalidate(identifier);
            }
        }
    }

    @Override
    public void invalidateTable(Identifier identifier) {
        invalidateCache(identifier);
        // clear all branches of this table
        for (Identifier i : tableCache.asMap().keySet()) {
            if (identifier.getTableName().equals(i.getTableName())
                    && identifier.getDatabaseName().equals(i.getDatabaseName())) {
                tableCache.invalidate(i);
            }
        }
        super.invalidateTable(identifier);
    }

    // ================================== Cache Public API
    // ================================================

    /**
     * Partition cache will affect the latency of table, so refresh method is provided for compute
     * engine.
     */
    public void refreshPartitions(Identifier identifier) throws TableNotExistException {
        if (partitionCache != null) {
            loadPartitions(identifier);
        }
    }

    /**
     * Cache sizes for compute engine. This method can let the outside know the specific usage of
     * cache.
     */
    public CacheSizes estimatedCacheSizes() {
        long databaseCacheSize = databaseCache.estimatedSize();
        long tableCacheSize = tableCache.estimatedSize();
        long manifestCacheSize = 0L;
        long manifestCacheBytes = 0L;
        if (manifestCache != null) {
            manifestCacheSize = manifestCache.estimatedSize();
            manifestCacheBytes = manifestCache.totalCacheBytes();
        }
        // Keep reporting total manifest metadata usage even though sidecars have their own budget.
        if (manifestSidecarCache != null && manifestSidecarCache != manifestCache) {
            manifestCacheSize += manifestSidecarCache.estimatedSize();
            manifestCacheBytes += manifestSidecarCache.totalCacheBytes();
        }
        long partitionCacheSize = 0L;
        if (partitionCache != null) {
            for (Map.Entry<Identifier, List<Partition>> entry : partitionCache.asMap().entrySet()) {
                partitionCacheSize += entry.getValue().size();
            }
        }
        return new CacheSizes(
                databaseCacheSize,
                tableCacheSize,
                manifestCacheSize,
                manifestCacheBytes,
                partitionCacheSize);
    }

    /** Cache sizes of a caching catalog. */
    public static class CacheSizes {

        private final long databaseCacheSize;
        private final long tableCacheSize;
        private final long manifestCacheSize;
        private final long manifestCacheBytes;
        private final long partitionCacheSize;

        public CacheSizes(
                long databaseCacheSize,
                long tableCacheSize,
                long manifestCacheSize,
                long manifestCacheBytes,
                long partitionCacheSize) {
            this.databaseCacheSize = databaseCacheSize;
            this.tableCacheSize = tableCacheSize;
            this.manifestCacheSize = manifestCacheSize;
            this.manifestCacheBytes = manifestCacheBytes;
            this.partitionCacheSize = partitionCacheSize;
        }

        public long databaseCacheSize() {
            return databaseCacheSize;
        }

        public long tableCacheSize() {
            return tableCacheSize;
        }

        public long manifestCacheSize() {
            return manifestCacheSize;
        }

        public long manifestCacheBytes() {
            return manifestCacheBytes;
        }

        public long partitionCacheSize() {
            return partitionCacheSize;
        }
    }
}
