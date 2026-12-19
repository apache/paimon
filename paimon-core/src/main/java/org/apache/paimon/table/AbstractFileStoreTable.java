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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.iceberg.IcebergCommitCallback;
import org.apache.paimon.iceberg.IcebergOptions;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.mergetree.compact.aggregate.AggregateMergeFunction;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.FallbackKey;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.sink.AppendTableRowKeyExtractor;
import org.apache.paimon.table.sink.DynamicBucketRowKeyExtractor;
import org.apache.paimon.table.sink.FixedBucketRowKeyExtractor;
import org.apache.paimon.table.sink.FixedBucketWriteSelector;
import org.apache.paimon.table.sink.PostponeBucketRowKeyExtractor;
import org.apache.paimon.table.sink.RowKeyExtractor;
import org.apache.paimon.table.sink.RowKindGenerator;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.WriteSelector;
import org.apache.paimon.table.source.DataTableStreamScan;
import org.apache.paimon.table.source.SplitGenerator;
import org.apache.paimon.table.source.StreamDataTableScan;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.SnapshotReaderImpl;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.tag.TagAutoManager;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.BranchMergeHandler;
import org.apache.paimon.utils.CatalogBranchManager;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.DVMetaCache;
import org.apache.paimon.utils.FileSystemBranchManager;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.SegmentsCache;
import org.apache.paimon.utils.SimpleFileReader;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.SnapshotNotExistException;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.TagManager;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.function.BiConsumer;
import java.util.function.LongConsumer;

import static org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE;
import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.CoreOptions.QUERY_AUTH_ENABLED;

/** Abstract {@link FileStoreTable}. */
abstract class AbstractFileStoreTable implements FileStoreTable {

    private static final long serialVersionUID = 1L;

    private static final List<String> AGGREGATE_OPTIONS =
            Arrays.asList(
                    CoreOptions.AGG_FUNCTION,
                    CoreOptions.IGNORE_RETRACT,
                    CoreOptions.NESTED_KEY,
                    CoreOptions.NESTED_SEQUENCE_FIELD,
                    CoreOptions.NESTED_KEY_NULL_STRATEGY,
                    CoreOptions.COUNT_LIMIT,
                    CoreOptions.DISTINCT,
                    CoreOptions.LIST_AGG_DELIMITER,
                    CoreOptions.SUM_FAIL_ON_OVERFLOW,
                    CoreOptions.PRODUCT_FAIL_ON_OVERFLOW,
                    CoreOptions.MERGE_MAP_TS_FIELD,
                    CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS);

    protected final FileIO fileIO;
    protected final Path path;
    protected final TableSchema tableSchema;
    protected final CatalogEnvironment catalogEnvironment;

    // Track explicit copy() keys, including removals, separately from persisted schema options.
    @Nullable private Set<String> appliedDynamicOptionKeys;

    // An intermediate snapshot may itself have inherited the sequence from a previous copy.
    @Nullable private List<String> sequenceBeforeOverride;

    // Track changed columns across snapshot copies. A non-null value is the inherited
    // aggregate to use when the column is not part of the effective sequence.
    @Nullable private Map<String, String> restoredArrayFunctions;

    // Runtime option mutations, like the store, do not survive table serialization.
    @Nullable private transient volatile CoreOptions lazyOptions;
    private transient volatile FileStore<?> lazyStore;

    @Nullable protected transient SegmentsCache<Path> manifestCache;
    @Nullable protected transient SegmentsCache<Path> manifestSidecarCache;
    @Nullable protected transient Cache<Path, Snapshot> snapshotCache;
    @Nullable protected transient Cache<String, Statistics> statsCache;
    @Nullable protected transient DVMetaCache dvmetaCache;
    @Nullable protected transient FileReadCache fileFormatMetadataCache;
    @Nullable protected transient GlobalIndexCache globalIndexCache;

    protected AbstractFileStoreTable(
            FileIO fileIO,
            Path path,
            TableSchema tableSchema,
            CatalogEnvironment catalogEnvironment) {
        this.fileIO = fileIO;
        this.path = path;
        if (!tableSchema.options().containsKey(PATH.key())) {
            // make sure table is always available
            Map<String, String> newOptions = new HashMap<>(tableSchema.options());
            newOptions.put(PATH.key(), path.toString());
            tableSchema = tableSchema.copy(newOptions);
        }
        this.tableSchema = tableSchema;
        this.catalogEnvironment = catalogEnvironment;
    }

    public String currentBranch() {
        return CoreOptions.branch(options());
    }

    @Override
    public synchronized void setManifestCache(SegmentsCache<Path> manifestCache) {
        this.manifestCache = manifestCache;
        if (lazyStore != null) {
            lazyStore.setManifestCache(manifestCache);
        }
    }

    @Nullable
    @Override
    public SegmentsCache<Path> getManifestCache() {
        return manifestCache;
    }

    @Override
    public synchronized void setManifestSidecarCache(SegmentsCache<Path> manifestSidecarCache) {
        this.manifestSidecarCache = manifestSidecarCache;
        if (lazyStore != null) {
            lazyStore.setManifestSidecarCache(manifestSidecarCache);
        }
    }

    @Nullable
    @Override
    public SegmentsCache<Path> getManifestSidecarCache() {
        return manifestSidecarCache;
    }

    @Override
    public synchronized void setSnapshotCache(Cache<Path, Snapshot> cache) {
        this.snapshotCache = cache;
        if (lazyStore != null) {
            lazyStore.setSnapshotCache(cache);
        }
    }

    @Override
    public void setStatsCache(Cache<String, Statistics> cache) {
        this.statsCache = cache;
    }

    @Override
    public void setDVMetaCache(DVMetaCache cache) {
        this.dvmetaCache = cache;
    }

    @Override
    public synchronized void setFileFormatMetadataCache(FileReadCache cache) {
        this.fileFormatMetadataCache = cache;
        if (lazyStore != null) {
            lazyStore.setFileFormatMetadataCache(cache);
        }
    }

    @Nullable
    @Override
    public FileReadCache fileFormatMetadataCache() {
        return fileFormatMetadataCache;
    }

    @Override
    public void setGlobalIndexCache(GlobalIndexCache cache) {
        this.globalIndexCache = cache;
    }

    @Nullable
    @Override
    public GlobalIndexCache globalIndexCache() {
        return globalIndexCache;
    }

    @Override
    public Optional<Snapshot> latestSnapshot() {
        Snapshot snapshot = store().snapshotManager().latestSnapshot();
        return Optional.ofNullable(snapshot);
    }

    @Override
    public Snapshot snapshot(long snapshotId) {
        return store().snapshotManager().snapshot(snapshotId);
    }

    @Override
    public SimpleFileReader<ManifestFileMeta> manifestListReader() {
        return store().manifestListFactory().create();
    }

    @Override
    public SimpleFileReader<ManifestEntry> manifestFileReader() {
        return store().manifestFileFactory().create();
    }

    @Override
    public SimpleFileReader<IndexManifestEntry> indexManifestFileReader() {
        return store().indexManifestFileFactory().create();
    }

    @Override
    public String name() {
        return identifier().getObjectName();
    }

    @Override
    public String fullName() {
        return identifier().getFullName();
    }

    @Override
    public String uuid() {
        if (catalogEnvironment.uuid() != null) {
            return catalogEnvironment.uuid();
        }
        long earliestCreationTime = schemaManager().earliestCreationTime();
        return fullName() + "." + earliestCreationTime;
    }

    @Override
    public Optional<Statistics> statistics() {
        return statistics(TimeTravelUtil.tryTravelOrLatest(this));
    }

    @Override
    public Optional<Statistics> statistics(@Nullable Snapshot snapshot) {
        if (snapshot != null) {
            String file = snapshot.statistics();
            if (file == null) {
                return Optional.empty();
            }
            if (statsCache != null) {
                Statistics stats = statsCache.getIfPresent(file);
                if (stats != null) {
                    return Optional.of(stats);
                }
            }
            Statistics stats = store().newStatsFileHandler().readStats(file);
            if (statsCache != null) {
                statsCache.put(file, stats);
            }
            return Optional.of(stats);
        }
        return Optional.empty();
    }

    @Override
    public Optional<WriteSelector> newWriteSelector() {
        switch (bucketMode()) {
            case HASH_FIXED:
                return Optional.of(new FixedBucketWriteSelector(schema()));
            case BUCKET_UNAWARE:
            case POSTPONE_MODE:
                return Optional.empty();
            default:
                throw new UnsupportedOperationException(
                        "Currently, write selector does not support table mode: " + bucketMode());
        }
    }

    @Override
    public CatalogEnvironment catalogEnvironment() {
        return catalogEnvironment;
    }

    protected CatalogEnvironment newCatalogEnvironment(String branch) {
        Identifier identifier = identifier();
        return catalogEnvironment.copy(
                new Identifier(
                        identifier.getDatabaseName(),
                        identifier.getTableName(),
                        branch,
                        identifier.getSystemTableName()));
    }

    public RowKeyExtractor createRowKeyExtractor() {
        return createRowKeyExtractor(rowType());
    }

    /** Creates a {@link RowKeyExtractor} for records in the field order of {@code writeType}. */
    protected RowKeyExtractor createRowKeyExtractor(RowType writeType) {
        List<String> keys = new ArrayList<>(schema().partitionKeys());
        keys.addAll(schema().primaryKeys());
        keys.addAll(schema().bucketKeys());
        Preconditions.checkArgument(
                writeType.getFieldNames().containsAll(keys),
                "Write type %s must contain partition, primary and bucket keys %s.",
                writeType.getFieldNames(),
                keys);
        TableSchema schema = schema().copy(writeType.getFields());
        switch (bucketMode()) {
            case HASH_FIXED:
                return new FixedBucketRowKeyExtractor(schema);
            case HASH_DYNAMIC:
            case KEY_DYNAMIC:
                return new DynamicBucketRowKeyExtractor(schema);
            case BUCKET_UNAWARE:
                return new AppendTableRowKeyExtractor(schema);
            case POSTPONE_MODE:
                return new PostponeBucketRowKeyExtractor(schema);
            default:
                throw new UnsupportedOperationException("Unsupported mode: " + bucketMode());
        }
    }

    @Override
    public SnapshotReader newSnapshotReader() {
        return new SnapshotReaderImpl(
                store().newScan(),
                tableSchema,
                coreOptions(),
                snapshotManager(),
                changelogManager(),
                splitGenerator(),
                nonPartitionFilterConsumer(),
                store().pathFactory(),
                identifier(),
                store().newIndexFileHandler(),
                dvmetaCache);
    }

    @Override
    public StreamDataTableScan newStreamScan() {
        DataTableStreamScan scan =
                new DataTableStreamScan(
                        tableSchema,
                        schemaManager(),
                        coreOptions(),
                        newSnapshotReader(),
                        snapshotManager(),
                        changelogManager(),
                        supportStreamingReadOverwrite(),
                        catalogEnvironment.tableQueryAuth(coreOptions()),
                        !tableSchema.primaryKeys().isEmpty());
        Integer scanBucket = coreOptions().scanBucket();
        if (scanBucket != null) {
            scan.withBucket(scanBucket);
        }
        return scan;
    }

    protected abstract SplitGenerator splitGenerator();

    protected abstract BiConsumer<FileStoreScan, Predicate> nonPartitionFilterConsumer();

    /** Validate the captured schema and install caches before publishing the runtime store. */
    protected final FileStore<?> runtimeStore() {
        FileStore<?> store = lazyStore;
        if (store == null) {
            synchronized (this) {
                store = lazyStore;
                if (store == null) {
                    CoreOptions options = coreOptions();
                    Set<String> dynamicOptionKeys =
                            new HashSet<>(options.toConfiguration().dynamicOptions().keySet());
                    TableSchema runtimeSchema = runtimeSchema(options, dynamicOptionKeys);
                    if (appliedDynamicOptionKeys != null) {
                        dynamicOptionKeys.addAll(appliedDynamicOptionKeys);
                    }
                    SchemaValidation.validateTableSchema(
                            schemaForValidation(runtimeSchema, dynamicOptionKeys),
                            dynamicOptionKeys);
                    store = createStore(runtimeSchema);
                    if (manifestCache != null) {
                        store.setManifestCache(manifestCache);
                    }
                    if (manifestSidecarCache != null) {
                        store.setManifestSidecarCache(manifestSidecarCache);
                    }
                    if (snapshotCache != null) {
                        store.setSnapshotCache(snapshotCache);
                    }
                    if (fileFormatMetadataCache != null) {
                        store.setFileFormatMetadataCache(fileFormatMetadataCache);
                    }
                    lazyStore = store;
                }
            }
        }
        return store;
    }

    private TableSchema runtimeSchema(CoreOptions options, Set<String> runtimeKeys) {
        Map<String, String> values = options.toMap();
        if (restoredArrayFunctions != null) {
            String fallback = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
            boolean overrideDefault =
                    runtimeKeys.contains(fallback)
                            || !Objects.equals(
                                    values.get(fallback), tableSchema.options().get(fallback));
            String sequence = CoreOptions.SEQUENCE_FIELD.key();
            if (overrideDefault
                    || values.containsKey(sequence)
                    || tableSchema.options().containsKey(sequence)) {
                // Options.dynamicOptions() omits keys removed at runtime.
                for (String name : restoredArrayFunctions.keySet()) {
                    String key = aggregateFunctionKey(name);
                    if (tableSchema.options().containsKey(key) && !values.containsKey(key)) {
                        runtimeKeys.add(key);
                    }
                }
                values = new HashMap<>(values);
                applyInheritedFunctions(
                        values, restoredArrayFunctions, runtimeKeys, overrideDefault);
            }
        }
        return tableSchema.copy(values);
    }

    private static void applyInheritedFunctions(
            Map<String, String> options,
            Map<String, String> restored,
            Set<String> explicitKeys,
            boolean overrideDefault) {
        List<String> sequence = CoreOptions.fromMap(options).sequenceField();
        restored.forEach(
                (name, function) -> {
                    String key = aggregateFunctionKey(name);
                    if (function != null && !explicitKeys.contains(key)) {
                        // Sequence fields cannot have an aggregate. Keep the inherited function
                        // in the copy in case a later reader removes the sequence.
                        if (overrideDefault || sequence.contains(name)) {
                            options.remove(key);
                        } else {
                            options.put(key, function);
                        }
                    }
                });
    }

    protected abstract FileStore<?> createStore(TableSchema runtimeSchema);

    @Override
    public FileStoreTable copy(Map<String, String> dynamicOptions) {
        checkImmutability(dynamicOptions);
        return copyInternal(dynamicOptions, true);
    }

    @Override
    public FileStoreTable copyWithoutQueryAuth() {
        return copyInternal(new Options().set(QUERY_AUTH_ENABLED, false).toMap(), true);
    }

    @Override
    public FileStoreTable copyWithoutTimeTravel(Map<String, String> dynamicOptions) {
        checkImmutability(dynamicOptions);
        return copyInternal(dynamicOptions, false);
    }

    private void checkImmutability(Map<String, String> dynamicOptions) {
        Map<String, String> oldOptions = tableSchema.options();
        // check option is not immutable
        dynamicOptions.forEach(
                (k, newValue) -> {
                    if (QUERY_AUTH_ENABLED.key().equals(k)
                            && CoreOptions.fromMap(oldOptions).queryAuthEnabled()) {
                        Preconditions.checkArgument(
                                Boolean.parseBoolean(newValue),
                                "Option '%s' is not allowed to be disabled dynamically",
                                k);
                    }
                    String oldValue = oldOptions.get(k);
                    if (!Objects.equals(oldValue, newValue)
                            && !SchemaManager.isUnchangedNormalizedKey(
                                    k, oldValue, newValue, tableSchema)) {
                        // Every reader and writer must agree on it, otherwise -D records written
                        // by one job make the merge of the others fail.
                        if (PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key().equals(k)) {
                            if (Boolean.parseBoolean(oldValue) != Boolean.parseBoolean(newValue)) {
                                throw new UnsupportedOperationException(
                                        String.format(
                                                "Option '%s' cannot be changed by dynamic options, "
                                                        + "please use ALTER TABLE instead.",
                                                k));
                            }
                            return;
                        }
                        SchemaManager.checkAlterTableOption(oldOptions, k, oldValue, newValue);
                    }
                });
    }

    protected FileStoreTable copyInternal(
            Map<String, String> dynamicOptions, boolean tryTimeTravel) {
        Map<String, String> options = new HashMap<>(tableSchema.options());

        Map<String, String> restored = new HashMap<>();
        if (restoredArrayFunctions != null) {
            boolean overrideDefault =
                    dynamicOptions.containsKey(CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key());
            restoredArrayFunctions.forEach(
                    (name, inherited) -> {
                        String key = aggregateFunctionKey(name);
                        if (inherited != null && overrideDefault) {
                            options.remove(key);
                        }
                        restored.put(
                                name,
                                overrideDefault || dynamicOptions.containsKey(key)
                                        ? null
                                        : inherited);
                    });
        }

        // merge dynamic options into schema.options
        dynamicOptions.forEach(
                (k, v) -> {
                    if (v == null) {
                        options.remove(k);
                    } else if (!SchemaManager.isUnchangedNormalizedKey(
                            k, tableSchema.options().get(k), v, tableSchema)) {
                        options.put(k, v);
                    }
                });

        Options newOptions = Options.fromMap(options);

        // set path always
        newOptions.set(PATH, path.toString());

        // set dynamic options with default values
        CoreOptions.setDefaultValues(newOptions);

        // copy a new table schema to contain dynamic options
        TableSchema newTableSchema = tableSchema.copy(newOptions.toMap());

        Set<String> mergedDynamicOptionKeys = new HashSet<>(dynamicOptions.keySet());
        if (appliedDynamicOptionKeys != null) {
            mergedDynamicOptionKeys.addAll(appliedDynamicOptionKeys);
        }

        if (tryTimeTravel) {
            // see if merged options contain time travel option
            newTableSchema =
                    tryTimeTravel(newOptions, mergedDynamicOptionKeys, restored)
                            .orElse(newTableSchema);
        }

        if (new CoreOptions(tableSchema.options())
                        .toConfiguration()
                        .get(IcebergOptions.METADATA_ICEBERG_STORAGE)
                == IcebergOptions.StorageType.DISABLED) {
            // turning the mirror on here publishes the schemas already on disk, which no commit
            // has judged under these options
            SchemaValidation.validateHistoricalIcebergTypes(
                    () -> schemaManager().listAll(), new CoreOptions(newTableSchema.options()));
        }

        return copyWithOptions(newTableSchema, mergedDynamicOptionKeys, restored);
    }

    private FileStoreTable copyWithOptions(
            TableSchema newTableSchema,
            Set<String> dynamicOptionKeys,
            Map<String, String> restored) {
        if (!restored.isEmpty()) {
            applyInheritedFunctions(newTableSchema.options(), restored, dynamicOptionKeys, false);
        }
        FileStoreTable copied = copy(newTableSchema);
        if (copied instanceof AbstractFileStoreTable) {
            AbstractFileStoreTable result = (AbstractFileStoreTable) copied;
            result.appliedDynamicOptionKeys = dynamicOptionKeys;
            if (result.sequenceBeforeOverride == null
                    && dynamicOptionKeys.contains(CoreOptions.SEQUENCE_FIELD.key())) {
                result.sequenceBeforeOverride =
                        CoreOptions.fromMap(tableSchema.options()).sequenceField();
            }
            result.restoredArrayFunctions = restored.isEmpty() ? null : restored;
        }
        return copied;
    }

    @Override
    public FileStoreTable copyWithLatestSchema() {
        Optional<TableSchema> optionalLatestSchema = schemaManager().latest();
        if (optionalLatestSchema.isPresent()) {
            TableSchema latestSchema = optionalLatestSchema.get();
            Map<String, String> mergedOptions = new HashMap<>(latestSchema.options());
            mergedOptions.putAll(tableSchema.options());
            TableSchema newTableSchema = latestSchema.copy(mergedOptions);
            if (tableSchema.id() != latestSchema.id()) {
                Map<String, String> restored =
                        restoredArrayFunctions == null
                                ? new HashMap<>()
                                : new HashMap<>(restoredArrayFunctions);
                Set<String> dynamic =
                        appliedDynamicOptionKeys == null
                                ? new HashSet<>()
                                : appliedDynamicOptionKeys;
                restoreReusedArrayOptions(
                        latestSchema,
                        newTableSchema.options(),
                        dynamic,
                        tableSchema.options(),
                        restored);
                return copyWithOptions(newTableSchema, dynamic, restored);
            }
            return copy(newTableSchema);
        } else {
            return this;
        }
    }

    private TableSchema schemaForValidation(TableSchema schema, Set<String> dynamicOptionKeys) {
        Map<String, String> options = new HashMap<>(schema.options());
        // Tables the mirror cannot publish must still load. Every commit still checks them.
        options.remove(IcebergOptions.METADATA_ICEBERG_STORAGE.key());
        if (restoredArrayFunctions != null) {
            // A default materialized for a literal column name is not a user-supplied
            // field path or group. Keep it in the runtime schema for the aggregate.
            restoredArrayFunctions.forEach(
                    (name, inherited) -> {
                        String key = aggregateFunctionKey(name);
                        if (inherited != null
                                && !dynamicOptionKeys.contains(key)
                                && (name.contains(".")
                                        || name.contains(CoreOptions.FIELDS_SEPARATOR))) {
                            options.remove(key);
                        }
                    });
        }
        return schema.copy(options);
    }

    @Override
    public FileStoreTable copy(TableSchema newTableSchema) {
        AbstractFileStoreTable copied =
                newTableSchema.primaryKeys().isEmpty()
                        ? new AppendOnlyFileStoreTable(
                                fileIO, path, newTableSchema, catalogEnvironment)
                        : new PrimaryKeyFileStoreTable(
                                fileIO, path, newTableSchema, catalogEnvironment);
        copied.appliedDynamicOptionKeys = appliedDynamicOptionKeys;
        copied.sequenceBeforeOverride = sequenceBeforeOverride;
        if (restoredArrayFunctions != null && tableSchema.id() == newTableSchema.id()) {
            copied.restoredArrayFunctions = new HashMap<>(restoredArrayFunctions);
            copied.restoredArrayFunctions
                    .keySet()
                    .removeIf(
                            name ->
                                    !Objects.equals(
                                            tableSchema.options().get(aggregateFunctionKey(name)),
                                            newTableSchema
                                                    .options()
                                                    .get(aggregateFunctionKey(name))));
        }
        if (snapshotCache != null) {
            copied.setSnapshotCache(snapshotCache);
        }
        if (manifestCache != null) {
            copied.setManifestCache(manifestCache);
        }
        if (manifestSidecarCache != null) {
            copied.setManifestSidecarCache(manifestSidecarCache);
        }
        if (statsCache != null) {
            copied.setStatsCache(statsCache);
        }
        if (dvmetaCache != null) {
            copied.setDVMetaCache(dvmetaCache);
        }
        if (fileFormatMetadataCache != null) {
            copied.setFileFormatMetadataCache(fileFormatMetadataCache);
        }
        if (globalIndexCache != null) {
            copied.setGlobalIndexCache(globalIndexCache);
        }
        return copied;
    }

    @Override
    public SchemaManager schemaManager() {
        return new FileSystemSchemaManager(fileIO(), path, currentBranch());
    }

    @Override
    public CoreOptions coreOptions() {
        CoreOptions options = lazyOptions;
        if (options == null) {
            synchronized (this) {
                options = lazyOptions;
                if (options == null) {
                    options = new CoreOptions(tableSchema.options());
                    lazyOptions = options;
                }
            }
        }
        return options;
    }

    @Override
    public BucketMode bucketMode() {
        int bucket = coreOptions().bucket();
        if (tableSchema.primaryKeys().isEmpty()) {
            return bucket == -1 ? BucketMode.BUCKET_UNAWARE : BucketMode.HASH_FIXED;
        }
        switch (bucket) {
            case -2:
                return BucketMode.POSTPONE_MODE;
            case -1:
                return tableSchema.crossPartitionUpdate()
                        ? BucketMode.KEY_DYNAMIC
                        : BucketMode.HASH_DYNAMIC;
            default:
                return BucketMode.HASH_FIXED;
        }
    }

    @Override
    public FileIO fileIO() {
        return fileIO;
    }

    @Override
    public Path location() {
        return path;
    }

    @Override
    public TableSchema schema() {
        return tableSchema;
    }

    @Override
    public SnapshotManager snapshotManager() {
        CoreOptions options = coreOptions();
        return new SnapshotManager(
                fileIO,
                options.path(),
                options.branch(),
                catalogEnvironment.snapshotLoader(),
                snapshotCache);
    }

    @Override
    public ChangelogManager changelogManager() {
        CoreOptions options = coreOptions();
        return new ChangelogManager(fileIO, options.path(), options.branch());
    }

    @Override
    public ExpireSnapshots newExpireSnapshots() {
        return new ExpireSnapshotsImpl(
                snapshotManager(),
                changelogManager(),
                store().newSnapshotDeletion(),
                store().newTagManager(),
                store().options().scanManifestParallelism());
    }

    @Override
    public ExpireSnapshots newExpireChangelog() {
        return new ExpireChangelogImpl(
                snapshotManager(),
                changelogManager(),
                tagManager(),
                store().newChangelogDeletion());
    }

    @Override
    public TableCommitImpl newCommit(String commitUser) {
        CoreOptions options = coreOptions();
        return new TableCommitImpl(
                store().newCommit(commitUser, this),
                newExpireRunnable(),
                options.writeOnly() ? null : store().newPartitionExpire(commitUser, this),
                options.writeOnly() ? null : store().newTagAutoManager(this),
                options.writeOnly() ? null : CoreOptions.fromMap(options()).consumerExpireTime(),
                new ConsumerManager(fileIO, path, snapshotManager().branch()),
                options.snapshotExpireExecutionMode(),
                identifier(),
                options.forceCreatingSnapshot(),
                options.fileOperationThreadNum());
    }

    @Override
    public ConsumerManager consumerManager() {
        return new ConsumerManager(fileIO, path, snapshotManager().branch());
    }

    @Nullable
    protected Runnable newExpireRunnable() {
        CoreOptions options = coreOptions();
        Runnable snapshotExpire = null;

        if (!options.writeOnly()) {
            boolean changelogDecoupled = options.changelogLifecycleDecoupled();
            ExpireConfig expireConfig = options.expireConfig();
            ExpireSnapshots expireChangelog = newExpireChangelog().config(expireConfig);
            ExpireSnapshots expireSnapshots = newExpireSnapshots().config(expireConfig);
            snapshotExpire =
                    () -> {
                        expireSnapshots.expire();
                        if (changelogDecoupled) {
                            expireChangelog.expire();
                        }
                    };
        }

        return snapshotExpire;
    }

    // Field options use column names. A replacement column can therefore supply a valid
    // nested key for an unrelated array and silently collapse historical elements.
    private void restoreReusedArrayOptions(
            TableSchema schema,
            Map<String, String> options,
            Set<String> dynamicOptionKeys,
            Map<String, String> dynamicValues,
            Map<String, String> restored) {
        CoreOptions targetOptions = CoreOptions.fromMap(schema.options());
        if (targetOptions.mergeEngine() != CoreOptions.MergeEngine.AGGREGATE) {
            return;
        }
        RowType target = schema.logicalRowType();
        RowType current = tableSchema.logicalRowType();
        // Check both directions. A name may be absent in an intermediate snapshot or
        // the same array may have moved to a different name.
        trackChangedArrays(current, target, restored);
        trackChangedArrays(target, current, restored);
        if (restored.isEmpty()) {
            return;
        }

        // A reader can remove or replace the sequence, but its companion columns still
        // need their aggregates from the target schema.
        List<String> sourceSequence =
                sequenceBeforeOverride == null
                        ? CoreOptions.fromMap(tableSchema.options()).sequenceField()
                        : sequenceBeforeOverride;
        List<String> targetSequence = targetOptions.sequenceField();
        if (sourceSequence.stream().anyMatch(restored::containsKey)
                || targetSequence.stream().anyMatch(restored::containsKey)) {
            sourceSequence.forEach(name -> restored.put(name, null));
            targetSequence.forEach(name -> restored.put(name, null));
            for (String key :
                    Arrays.asList(
                            CoreOptions.SEQUENCE_FIELD.key(),
                            CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key())) {
                Map<String, String> source =
                        dynamicOptionKeys.contains(key) ? dynamicValues : schema.options();
                options.compute(key, (k, value) -> source.get(k));
            }
        }
        String fallback = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
        if (dynamicOptionKeys.contains(fallback)) {
            options.compute(fallback, (key, value) -> dynamicValues.get(key));
        }
        for (Map.Entry<String, String> entry : restored.entrySet()) {
            String name = entry.getKey();
            boolean present = target.containsField(name);
            String prefix = CoreOptions.FIELDS_PREFIX + "." + name + ".";
            for (String suffix : AGGREGATE_OPTIONS) {
                String key = prefix + suffix;
                if (dynamicOptionKeys.contains(key)) {
                    // A dynamic removal must also win over a value in the latest schema.
                    options.compute(key, (k, v) -> dynamicValues.get(k));
                } else {
                    options.compute(key, (k, v) -> present ? schema.options().get(k) : null);
                }
            }
            // The old column may have inherited a different table default.
            String function = aggregateFunctionKey(name);
            boolean inherited =
                    present
                            && !options.containsKey(function)
                            && !dynamicOptionKeys.contains(function)
                            && !dynamicOptionKeys.contains(fallback)
                            && !Objects.equals(
                                    options.get(fallback), schema.options().get(fallback));
            entry.setValue(
                    inherited
                            ? AggregateMergeFunction.getAggFuncName(
                                    name,
                                    targetOptions,
                                    schema.primaryKeys(),
                                    Collections.emptyList())
                            : null);
        }
    }

    private static void trackChangedArrays(
            RowType source, RowType target, Map<String, String> restored) {
        for (DataField field : source.getFields()) {
            DataType type = field.type();
            if (type instanceof ArrayType
                    && ((ArrayType) type).getElementType() instanceof RowType
                    && (!target.containsField(field.name())
                            || target.getField(field.name()).id() != field.id())) {
                restored.put(field.name(), null);
            }
        }
    }

    private static String aggregateFunctionKey(String name) {
        return CoreOptions.FIELDS_PREFIX + "." + name + "." + CoreOptions.AGG_FUNCTION;
    }

    private Optional<TableSchema> tryTimeTravel(
            Options options, Set<String> dynamicOptionKeys, Map<String, String> restored) {
        Snapshot snapshot;
        try {
            snapshot =
                    TimeTravelUtil.tryTravelToSnapshot(options, snapshotManager(), tagManager())
                            .orElse(null);
        } catch (Exception e) {
            return Optional.empty();
        }
        if (snapshot == null) {
            return Optional.empty();
        }
        TableSchema historicalSchema = schemaManager().schema(snapshot.schemaId());
        Map<String, String> resolved =
                excludeCurrentSchemaFieldOptions(historicalSchema, options, dynamicOptionKeys);
        if (tableSchema.id() != historicalSchema.id()) {
            restoreReusedArrayOptions(
                    historicalSchema, resolved, dynamicOptionKeys, resolved, restored);
        }
        return Optional.of(historicalSchema.copy(resolved));
    }

    /** Prevents current column declarations from overriding a historical schema's field options. */
    private static Map<String, String> excludeCurrentSchemaFieldOptions(
            TableSchema historicalSchema, Options options, Set<String> dynamicOptionKeys) {
        // Keep scan and runtime options. These column storage declarations
        // must follow the historical schema, since columns may have been added or dropped.
        Map<String, String> historicalOptions = new HashMap<>(options.toMap());
        for (ConfigOption<String> option :
                Arrays.asList(
                        CoreOptions.VECTOR_FIELD,
                        CoreOptions.BLOB_FIELD,
                        CoreOptions.BLOB_DESCRIPTOR_FIELD,
                        CoreOptions.BLOB_VIEW_FIELD,
                        CoreOptions.VIDEO_FRAME_FIELD)) {
            // Restore the canonical key and aliases together, or a stale alias may take effect
            // when the historical schema has no canonical value.
            List<String> keys = new ArrayList<>();
            keys.add(option.key());
            for (FallbackKey fallback : option.fallbackKeys()) {
                keys.add(fallback.getKey());
            }
            if (keys.stream().anyMatch(dynamicOptionKeys::contains)) {
                // Preserve explicit overrides; invalid values must still fail schema validation.
                continue;
            }
            for (String key : keys) {
                String value = historicalSchema.options().get(key);
                if (value == null) {
                    historicalOptions.remove(key);
                } else {
                    historicalOptions.put(key, value);
                }
            }
        }
        return historicalOptions;
    }

    @Override
    public void rollbackTo(long snapshotId) {
        IcebergCommitCallback.markRetirePendingForRollback(this);
        SnapshotManager snapshotManager = snapshotManager();
        try {
            snapshotManager.rollback(Instant.snapshot(snapshotId));
        } catch (UnsupportedOperationException e) {
            try {
                Snapshot snapshot = snapshotManager.tryGetSnapshot(snapshotId);
                rollbackHelper().cleanLargerThan(snapshot);
            } catch (FileNotFoundException ex) {
                // try to get snapshot from tag
                TagManager tagManager = tagManager();
                SortedMap<Snapshot, List<String>> tags = tagManager.tags();
                for (Map.Entry<Snapshot, List<String>> entry : tags.entrySet()) {
                    if (entry.getKey().id() == snapshotId) {
                        rollbackTo(entry.getValue().get(0));
                        return;
                    }
                }
                throw new IllegalArgumentException(
                        String.format("Rollback snapshot '%s' doesn't exist.", snapshotId), ex);
            }
        }
    }

    @Override
    public void rollbackTo(String tagName) {
        IcebergCommitCallback.markRetirePendingForRollback(this);
        SnapshotManager snapshotManager = snapshotManager();
        try {
            snapshotManager.rollback(Instant.tag(tagName));
        } catch (UnsupportedOperationException e) {
            Snapshot taggedSnapshot = tagManager().getOrThrow(tagName).trimToSnapshot();
            RollbackHelper rollbackHelper = rollbackHelper();
            rollbackHelper.cleanLargerThan(taggedSnapshot);
            rollbackHelper.createSnapshotFileIfNeeded(taggedSnapshot);
        }
    }

    @Override
    public void rollbackSchema(long schemaId) {
        LongConsumer schemaRollback = catalogEnvironment.catalogSchemaRollback();
        if (schemaRollback != null) {
            schemaRollback.accept(schemaId);
        } else {
            try {
                schemaManager()
                        .rollbackTo(schemaId, snapshotManager(), tagManager(), changelogManager());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    public Snapshot findSnapshot(long fromSnapshotId) throws SnapshotNotExistException {
        SnapshotManager snapshotManager = snapshotManager();
        Snapshot snapshot = null;
        if (snapshotManager.snapshotExists(fromSnapshotId)) {
            snapshot = snapshotManager.snapshot(fromSnapshotId);
        } else {
            SortedMap<Snapshot, List<String>> tags = tagManager().tags();
            for (Snapshot snap : tags.keySet()) {
                if (snap.id() == fromSnapshotId) {
                    snapshot = snap;
                    break;
                } else if (snap.id() > fromSnapshotId) {
                    break;
                }
            }
        }

        SnapshotNotExistException.checkNotNull(
                snapshot,
                String.format(
                        "Cannot create tag because given snapshot #%s doesn't exist.",
                        fromSnapshotId));

        return snapshot;
    }

    @Override
    public TagAutoManager newTagAutoManager() {
        return store().newTagAutoManager(this);
    }

    @Override
    public void createTag(String tagName, long fromSnapshotId) {
        createTag(tagName, findSnapshot(fromSnapshotId), coreOptions().tagDefaultTimeRetained());
    }

    @Override
    public void createTag(String tagName, long fromSnapshotId, Duration timeRetained) {
        createTag(tagName, findSnapshot(fromSnapshotId), timeRetained);
    }

    @Override
    public void createTag(String tagName) {
        Snapshot latestSnapshot = snapshotManager().latestSnapshot();
        SnapshotNotExistException.checkNotNull(
                latestSnapshot, "Cannot create tag because latest snapshot doesn't exist.");
        createTag(tagName, latestSnapshot, coreOptions().tagDefaultTimeRetained());
    }

    @Override
    public void createTag(String tagName, Duration timeRetained) {
        Snapshot latestSnapshot = snapshotManager().latestSnapshot();
        SnapshotNotExistException.checkNotNull(
                latestSnapshot, "Cannot create tag because latest snapshot doesn't exist.");
        createTag(tagName, latestSnapshot, timeRetained);
    }

    private void createTag(String tagName, Snapshot fromSnapshot, @Nullable Duration timeRetained) {
        tagManager()
                .createTag(
                        fromSnapshot,
                        tagName,
                        timeRetained,
                        store().createTagCallbacks(this),
                        false);
    }

    @Override
    public void renameTag(String tagName, String targetTagName) {
        tagManager().renameTag(tagName, targetTagName);
    }

    @Override
    public void replaceTag(
            String tagName, @Nullable Long fromSnapshotId, @Nullable Duration timeRetained) {
        if (fromSnapshotId == null) {
            Snapshot latestSnapshot = snapshotManager().latestSnapshot();
            SnapshotNotExistException.checkNotNull(
                    latestSnapshot, "Cannot replace tag because latest snapshot doesn't exist.");
            tagManager()
                    .replaceTag(
                            latestSnapshot,
                            tagName,
                            timeRetained,
                            store().createTagCallbacks(this));
        } else {
            tagManager()
                    .replaceTag(
                            findSnapshot(fromSnapshotId),
                            tagName,
                            timeRetained,
                            store().createTagCallbacks(this));
        }
    }

    @Override
    public void deleteTag(String tagName) {
        tagManager().deleteTag(tagName, store().createTagCallbacks(this));
    }

    @Override
    public void createBranch(String branchName) {
        branchManager().createBranch(branchName);
    }

    @Override
    public void createBranch(String branchName, String tagName) {
        branchManager().createBranch(branchName, tagName);
    }

    @Override
    public void createBranch(String branchName, boolean ignoreIfExists) {
        branchManager().createBranch(branchName, ignoreIfExists);
    }

    @Override
    public void createBranch(String branchName, String tagName, boolean ignoreIfExists) {
        branchManager().createBranch(branchName, tagName, ignoreIfExists);
    }

    @Override
    public void deleteBranch(String branchName) {
        String fallbackBranch =
                coreOptions().toConfiguration().get(CoreOptions.SCAN_FALLBACK_BRANCH);
        if (!StringUtils.isNullOrWhitespaceOnly(fallbackBranch)
                && branchName.equals(fallbackBranch)) {
            throw new IllegalArgumentException(
                    String.format(
                            "Cannot delete branch '%s' because it is configured as"
                                    + " 'scan.fallback-branch'. Unset 'scan.fallback-branch' first.",
                            branchName));
        }

        String primaryBranch = coreOptions().toConfiguration().get(CoreOptions.SCAN_PRIMARY_BRANCH);
        if (!StringUtils.isNullOrWhitespaceOnly(primaryBranch)
                && branchName.equals(primaryBranch)) {
            throw new IllegalArgumentException(
                    String.format(
                            "Cannot delete branch '%s' because it is configured as"
                                    + " 'scan.primary-branch'. Unset 'scan.primary-branch' first.",
                            branchName));
        }

        branchManager().dropBranch(branchName);
    }

    @Override
    public void renameBranch(String fromBranch, String toBranch) {
        branchManager().renameBranch(fromBranch, toBranch);
    }

    @Override
    public void fastForward(String branchName) {
        branchManager().fastForward(branchName);
    }

    @Override
    public void mergeBranch(String sourceBranch, String targetBranch) {
        branchManager().mergeBranch(sourceBranch, targetBranch);
    }

    @Override
    public TagManager tagManager() {
        return new TagManager(fileIO, path, currentBranch(), coreOptions());
    }

    @Override
    public BranchManager branchManager() {
        if (catalogEnvironment.catalogLoader() != null
                && catalogEnvironment.supportsVersionManagement()) {
            return new CatalogBranchManager(catalogEnvironment.catalogLoader(), identifier());
        }
        return new FileSystemBranchManager(
                fileIO,
                path,
                snapshotManager(),
                tagManager(),
                schemaManager(),
                new BranchMergeHandler(this::switchToBranch),
                () -> catalogEnvironment.snapshotCommit(snapshotManager(), coreOptions(), null));
    }

    @Override
    public FileStoreTable switchToBranch(String branchName) {
        String currentBranch = BranchManager.normalizeBranch(currentBranch());
        String targetBranch = BranchManager.normalizeBranch(branchName);
        if (currentBranch.equals(targetBranch)) {
            return this;
        }

        Optional<TableSchema> optionalSchema =
                new FileSystemSchemaManager(fileIO(), location(), targetBranch).latest();
        Preconditions.checkArgument(
                optionalSchema.isPresent(), "Branch " + targetBranch + " does not exist");

        TableSchema branchSchema = optionalSchema.get();
        Options branchOptions = new Options(branchSchema.options());
        branchOptions.set(CoreOptions.BRANCH, targetBranch);
        branchSchema = branchSchema.copy(branchOptions.toMap());
        return FileStoreTableFactory.create(
                fileIO(),
                location(),
                branchSchema,
                new Options(),
                newCatalogEnvironment(targetBranch));
    }

    private RollbackHelper rollbackHelper() {
        return new RollbackHelper(snapshotManager(), changelogManager(), tagManager(), fileIO);
    }

    protected RowKindGenerator rowKindGenerator() {
        return RowKindGenerator.create(schema(), store().options());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        AbstractFileStoreTable that = (AbstractFileStoreTable) o;
        return Objects.equals(path, that.path) && Objects.equals(tableSchema, that.tableSchema);
    }

    @Override
    public int hashCode() {
        return Objects.hash(path, tableSchema);
    }
}
