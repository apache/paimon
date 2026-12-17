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

package org.apache.paimon.options;

import org.apache.paimon.table.CatalogTableType;

import java.time.Duration;

import static org.apache.paimon.options.ConfigOptions.key;
import static org.apache.paimon.options.MemorySize.ofMebiBytes;

/** Options for catalog. */
public class CatalogOptions {

    public static final ConfigOption<String> WAREHOUSE =
            ConfigOptions.key("warehouse")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The warehouse root path of catalog.");

    public static final ConfigOption<String> METASTORE =
            ConfigOptions.key("metastore")
                    .stringType()
                    .defaultValue("filesystem")
                    .withDescription(
                            "Metastore of paimon catalog, supports filesystem, hive and jdbc.");

    public static final ConfigOption<String> URI =
            ConfigOptions.key("uri")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Uri of metastore server.");

    public static final ConfigOption<CatalogTableType> TABLE_TYPE =
            ConfigOptions.key("table.type")
                    .enumType(CatalogTableType.class)
                    .defaultValue(CatalogTableType.MANAGED)
                    .withDescription("Type of table.");

    public static final ConfigOption<Boolean> LOCK_ENABLED =
            ConfigOptions.key("lock.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Enable catalog locking. Defaults to enabled on object stores.");

    public static final ConfigOption<String> LOCK_TYPE =
            ConfigOptions.key("lock.type")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The catalog lock factory identifier. Defaults to the catalog's built-in lock factory.");

    public static final ConfigOption<Duration> LOCK_ACQUIRE_TIMEOUT =
            ConfigOptions.key("lock-acquire-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(8))
                    .withDescription("The maximum time to wait for acquiring the lock.");

    public static final ConfigOption<Integer> CLIENT_POOL_SIZE =
            key("client-pool-size")
                    .intType()
                    .defaultValue(2)
                    .withDescription("Configure the size of the connection pool.");

    public static final ConfigOption<Boolean> CACHE_ENABLED =
            key("cache-enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Controls whether the catalog will cache databases, tables, manifests and partitions.");

    public static final ConfigOption<Duration> CACHE_EXPIRE_AFTER_ACCESS =
            key("cache.expire-after-access")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withFallbackKeys("cache.expiration-interval")
                    .withDescription(
                            "Cache expiration policy: marks cache entries to expire after a specified duration has passed since their last access.");

    public static final ConfigOption<Duration> CACHE_EXPIRE_AFTER_WRITE =
            key("cache.expire-after-write")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(30))
                    .withDescription(
                            "Cache expiration policy: marks cache entries to expire after a specified duration has passed since their last refresh.");

    public static final ConfigOption<Long> CACHE_PARTITION_MAX_NUM =
            key("cache.partition.max-num")
                    .longType()
                    .defaultValue(0L)
                    .withDescription(
                            "Controls the max number for which partitions in the catalog are cached.");

    public static final ConfigOption<MemorySize> CACHE_MANIFEST_SMALL_FILE_MEMORY =
            key("cache.manifest.small-file-memory")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(128))
                    .withDescription("Controls the cache memory to cache small manifest files.");

    public static final ConfigOption<MemorySize> CACHE_MANIFEST_SMALL_FILE_THRESHOLD =
            key("cache.manifest.small-file-threshold")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(1))
                    .withDescription("Controls the threshold of small manifest file.");

    public static final ConfigOption<MemorySize> CACHE_MANIFEST_MAX_MEMORY =
            key("cache.manifest.max-memory")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription("Controls the maximum memory to cache manifest content.");

    public static final ConfigOption<MemorySize> CACHE_MANIFEST_SIDECAR_MAX_MEMORY =
            key("cache.manifest-sidecar.max-memory")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(64))
                    .withDescription(
                            "Controls the maximum memory for the separate manifest sidecar cache. "
                                    + "This budget is additional to the manifest content cache. "
                                    + "Set to 0 to reuse the manifest content cache. It uses "
                                    + "'cache.expire-after-access' and 'cache.manifest.soft-values'.");

    public static final ConfigOption<Boolean> CACHE_MANIFEST_SOFT_VALUES =
            key("cache.manifest.soft-values")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "If true (default), manifest cache entries are held with soft references "
                                    + "and may be reclaimed by the GC under memory pressure. This can "
                                    + "trigger a cache-thrash spiral where reclaimed entries are "
                                    + "refetched, spiking heap and forcing further reclamation. Set to "
                                    + "false to hold entries with strong references, breaking the spiral; "
                                    + "the cache then stays bounded by weight up to "
                                    + "'cache.manifest.max-memory' (size the total heap memory to at "
                                    + "least roughly twice that value).");

    public static final ConfigOption<Integer> CACHE_SNAPSHOT_MAX_NUM_PER_TABLE =
            key("cache.snapshot.max-num-per-table")
                    .intType()
                    .defaultValue(20)
                    .withDescription(
                            "Controls the max number for snapshots per table in the catalog are cached.");

    public static final ConfigOption<Integer> CACHE_DV_MAX_NUM =
            key("cache.deletion-vectors.max-num")
                    .intType()
                    .defaultValue(100_000)
                    .withDescription(
                            "Controls the maximum number of deletion vector meta that can be cached.");

    public static final ConfigOption<MemorySize> CACHE_FILE_FORMAT_METADATA_MAX_SIZE =
            key("cache.file-format-metadata.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(64))
                    .withDescription(
                            "Maximum memory per catalog for Parquet footers, ROW metadata and "
                                    + "decoded BLOB indexes. Set to 0 to disable.");

    public static final ConfigOption<MemorySize> CACHE_GLOBAL_INDEX_METADATA_MAX_SIZE =
            key("cache.global-index-metadata.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(32))
                    .withDescription(
                            "Maximum memory per catalog for global index footers and directories, "
                                    + "including FM partition metadata and R-tree branch pages. Set to 0 to disable.");

    public static final ConfigOption<MemorySize> CACHE_GLOBAL_INDEX_CONTENT_MAX_SIZE =
            key("cache.global-index-content.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(128))
                    .withDescription(
                            "Maximum memory per catalog for decoded BTree and FM blocks, bitmap "
                                    + "and multivalue dictionaries and Roaring bitmaps, and R-tree leaf pages "
                                    + "and row-ID bitmaps. Set to 0 "
                                    + "to disable. FM suffix location requires a content cache.");

    public static final ConfigOption<Boolean> CASE_SENSITIVE =
            ConfigOptions.key("case-sensitive")
                    .booleanType()
                    .noDefaultValue()
                    .withFallbackKeys("allow-upper-case")
                    .withDescription("Indicates whether this catalog is case-sensitive.");

    public static final ConfigOption<Boolean> SYNC_ALL_PROPERTIES =
            ConfigOptions.key("sync-all-properties")
                    .booleanType()
                    // We should set default value to true in case of metastore losing table
                    // properties.
                    .defaultValue(true)
                    .withDescription(
                            "Sync all table properties to the catalog metastore (e.g. Hive metastore, JDBC catalog store)");

    public static final ConfigOption<Boolean> FORMAT_TABLE_ENABLED =
            ConfigOptions.key("format-table.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to support format tables, format table corresponds to a regular csv, parquet or orc table, allowing read and write operations. "
                                    + "However, during these processes, it does not connect to the metastore; hence, newly added partitions will not be reflected in"
                                    + " the metastore and need to be manually added as separate partition operations.");

    public static final ConfigOption<Boolean> CATALOG_OPTIONS_TABLE_ENABLED =
            ConfigOptions.key("catalog-options-table.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to support the sys.catalog_options table.");

    public static final ConfigOption<Boolean> RESOLVING_FILE_IO_ENABLED =
            ConfigOptions.key("resolving-file-io.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to enable resolving fileio, when this option is enabled, in conjunction with the table's property data-file.external-paths, "
                                    + "Paimon can read and write to external storage paths, such as OSS or S3. "
                                    + "In order to access these external paths correctly, you also need to configure the corresponding access key and secret key.");

    public static final ConfigOption<String> USER_AGENT_MODULE =
            ConfigOptions.key("user-agent.module")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The module of Paimon's unified User-Agent, module(transport;features) extended, "
                                    + "sent on REST and object storage requests. Defaults to the Paimon client and its version. "
                                    + "For OSS, fs.oss.user.agent.module takes precedence; for REST, header.User-Agent replaces the whole value.");

    public static final ConfigOption<String> USER_AGENT_FEATURES =
            ConfigOptions.key("user-agent.features")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Space-separated features of Paimon's unified User-Agent, sent on REST and object storage requests. "
                                    + "For OSS, fs.oss.user.agent.features takes precedence; for REST, header.User-Agent replaces the whole value.");

    public static final ConfigOption<String> USER_AGENT_EXTENDED =
            ConfigOptions.key("user-agent.extended")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Free-form text appended to Paimon's unified User-Agent, sent on REST and object storage requests. "
                                    + "For OSS, fs.oss.user.agent.extended takes precedence; for REST, header.User-Agent replaces the whole value.");

    public static final ConfigOption<Boolean> FILE_IO_ALLOW_CACHE =
            ConfigOptions.key("file-io.allow-cache")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to allow static cache in file io implementation. If not allowed, this means that "
                                    + "there may be a large number of FileIO instances generated, enabling caching can "
                                    + "lead to resource leakage.");

    public static final ConfigOption<Boolean> LOCAL_CACHE_ENABLED =
            key("local-cache.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to enable local block cache for file reads. "
                                    + "If local-cache.dir is configured, disk cache is used; otherwise memory cache is used.");

    public static final ConfigOption<String> LOCAL_CACHE_DIR =
            key("local-cache.dir")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Directory for local block cache on disk. "
                                    + "If not configured, memory cache is used instead.");

    public static final ConfigOption<MemorySize> LOCAL_CACHE_MAX_SIZE =
            key("local-cache.max-size")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "Maximum total size of the local block cache. Unlimited by default.");

    public static final ConfigOption<MemorySize> LOCAL_CACHE_BLOCK_SIZE =
            key("local-cache.block-size")
                    .memoryType()
                    .defaultValue(ofMebiBytes(1))
                    .withDescription("Block size for local cache.");

    public static final ConfigOption<String> LOCAL_CACHE_WHITELIST =
            key("local-cache.whitelist")
                    .stringType()
                    .defaultValue("meta,global-index")
                    .withDescription(
                            "Comma-separated list of file types to cache. "
                                    + "Supported values: meta, global-index, bucket-index, data, file-index, "
                                    + "or * for all of them.");

    public static final ConfigOption<String> LAKE_STREAM_STORE =
            ConfigOptions.key("lakestream.store")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Specifies the Lakestream Store implementation used to provide "
                                    + "second-level data freshness for Paimon tables. Currently, "
                                    + "only 'fluss' is supported.");
}
