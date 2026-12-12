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

package org.apache.paimon.flink.lookup;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.JoinedRow;
import org.apache.paimon.flink.FlinkConnectorOptions.LookupCacheMode;
import org.apache.paimon.flink.FlinkRowData;
import org.apache.paimon.flink.FlinkRowDataWithBlob;
import org.apache.paimon.flink.FlinkRowWrapper;
import org.apache.paimon.flink.ProjectedRowData;
import org.apache.paimon.flink.lookup.partitioner.ShuffleStrategy;
import org.apache.paimon.flink.metrics.FlinkMetricRegistry;
import org.apache.paimon.flink.utils.RuntimeContextUtils;
import org.apache.paimon.flink.utils.TableScanUtils;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.metrics.PartialLookupMetrics;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.ChainGroupReadTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.OutOfRangeException;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileIOUtils;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Preconditions;

import org.apache.paimon.shade.guava30.com.google.common.primitives.Ints;

import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.TableFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.paimon.CoreOptions.CONTINUOUS_DISCOVERY_INTERVAL;
import static org.apache.paimon.CoreOptions.LOOKUP_CACHE_ROWS;
import static org.apache.paimon.CoreOptions.LOOKUP_CONTINUOUS_DISCOVERY_INTERVAL;
import static org.apache.paimon.CoreOptions.MergeEngine.SPARSE_UPDATE;
import static org.apache.paimon.flink.FlinkConnectorOptions.LOOKUP_CACHE_MODE;
import static org.apache.paimon.flink.FlinkConnectorOptions.LOOKUP_DYNAMIC_PARTITION_REFRESH_ASYNC;
import static org.apache.paimon.flink.FlinkConnectorOptions.LOOKUP_REFRESH_FULL_LOAD_THRESHOLD;
import static org.apache.paimon.flink.FlinkConnectorOptions.LOOKUP_REFRESH_TIME_PERIODS_BLACKLIST;
import static org.apache.paimon.flink.query.RemoteTableQuery.isRemoteServiceAvailable;
import static org.apache.paimon.predicate.PredicateBuilder.transformFieldMapping;

/** A lookup {@link TableFunction} for file store. */
public class FileStoreLookupFunction implements Serializable, Closeable {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(FileStoreLookupFunction.class);

    private final FileStoreTable table;
    @Nullable private final PartitionLoader partitionLoader;
    private final List<String> projectFields;
    /** Projects rows with internal lookup fields back to the fields requested by Flink. */
    @Nullable private final int[] outputProjection;

    private final List<String> joinKeys;
    @Nullable private final Predicate predicate;
    @Nullable private final RefreshBlacklist refreshBlacklist;
    @Nullable private final ShuffleStrategy strategy;
    private final Set<Integer> blobFields;
    private final boolean blobAsDescriptor;

    private final List<InternalRow.FieldGetter> projectFieldsGetters;

    private transient File path;
    private transient String tmpDirectory;
    private transient LookupTable lookupTable;
    @Nullable private transient MetricRegistry metricRegistry;
    @Nullable private transient PartialLookupMetrics partialLookupMetrics;

    // partition refresh
    @Nullable private transient PartitionRefresher partitionRefresher;

    // interval of refreshing lookup table
    private transient Duration refreshInterval;
    // timestamp when refreshing lookup table
    private transient long nextRefreshTime;
    // threshold for triggering full table reload when snapshots are pending
    private transient Integer refreshFullThreshold;

    protected FunctionContext functionContext;

    @Nullable private Filter<InternalRow> cacheRowFilter;

    public FileStoreLookupFunction(
            FileStoreTable table,
            int[] projection,
            int[] joinKeyIndex,
            @Nullable Predicate predicate,
            @Nullable ShuffleStrategy strategy) {
        if (!TableScanUtils.supportCompactDiffStreamingReading(table)) {
            TableScanUtils.streamingReadingValidate(table);
        }

        this.table = table;
        this.partitionLoader = PartitionLoader.of(table);

        // join keys are based on projection fields
        RowType rowType = table.rowType();
        this.joinKeys =
                Arrays.stream(joinKeyIndex)
                        .mapToObj(i -> rowType.getFieldNames().get(projection[i]))
                        .collect(Collectors.toList());

        List<String> outputFields =
                Arrays.stream(projection)
                        .mapToObj(i -> rowType.getFieldNames().get(i))
                        .collect(Collectors.toList());
        this.projectFields = new ArrayList<>(outputFields);

        // add primary keys
        for (String field : table.primaryKeys()) {
            if (!projectFields.contains(field)) {
                projectFields.add(field);
            }
        }

        if (partitionLoader != null) {
            partitionLoader.addPartitionKeysTo(joinKeys, projectFields);
        }
        this.outputProjection =
                outputFields.equals(projectFields)
                        ? null
                        : outputFields.stream().mapToInt(projectFields::indexOf).toArray();
        RowType projectedType = rowType.project(projectFields);
        this.projectFieldsGetters =
                IntStream.range(0, projectedType.getFieldCount())
                        .mapToObj(i -> InternalRow.createFieldGetter(projectedType.getTypeAt(i), i))
                        .collect(Collectors.toList());
        this.blobFields =
                IntStream.range(0, projectedType.getFieldCount())
                        .filter(i -> BlobType.isBlobFileField(projectedType.getTypeAt(i)))
                        .boxed()
                        .collect(Collectors.toSet());
        Options options = table.coreOptions().toConfiguration();
        this.blobAsDescriptor =
                options.get(CoreOptions.BLOB_AS_DESCRIPTOR)
                        || options.get(CoreOptions.LOOKUP_CACHE_BLOB_DESCRIPTOR);

        this.predicate = predicate;

        this.refreshBlacklist =
                RefreshBlacklist.create(
                        table.options().get(LOOKUP_REFRESH_TIME_PERIODS_BLACKLIST.key()));

        this.strategy = strategy;
    }

    public void open(FunctionContext context) throws Exception {
        this.functionContext = context;
        this.metricRegistry = new FlinkMetricRegistry(context.getMetricGroup());
        this.tmpDirectory = getTmpDirectory(context);
        open(tmpDirectory);
    }

    // we tag this method friendly for testing
    void open(String tmpDirectory) throws Exception {
        this.path = new File(tmpDirectory, "lookup-" + UUID.randomUUID());
        if (!path.mkdirs()) {
            throw new RuntimeException("Failed to create dir: " + path);
        }
        open();
    }

    private void open() throws Exception {
        this.nextRefreshTime = -1;

        Options options = Options.fromMap(table.options());
        this.refreshInterval =
                options.getOptional(LOOKUP_CONTINUOUS_DISCOVERY_INTERVAL)
                        .orElse(options.get(CONTINUOUS_DISCOVERY_INTERVAL));
        this.refreshFullThreshold = options.get(LOOKUP_REFRESH_FULL_LOAD_THRESHOLD);

        List<String> fieldNames = table.rowType().getFieldNames();
        int[] projection = projectFields.stream().mapToInt(fieldNames::indexOf).toArray();
        LOG.info(
                "lookup projection fields in lookup table:{}, join fields in lookup table:{}",
                projectFields,
                joinKeys);

        LOG.info("Creating lookup table for {}.", table.name());
        boolean isChainTable =
                table instanceof FallbackReadFileStoreTable
                        && ((FallbackReadFileStoreTable) table).other()
                                instanceof ChainGroupReadTable;
        if (!isChainTable
                && table.coreOptions().mergeEngine() != SPARSE_UPDATE
                && options.get(LOOKUP_CACHE_MODE) == LookupCacheMode.AUTO
                && new HashSet<>(table.primaryKeys()).equals(new HashSet<>(joinKeys))) {
            if (isRemoteServiceAvailable(table)) {
                this.lookupTable =
                        PrimaryKeyPartialLookupTable.createRemoteTable(table, projection, joinKeys);
                LOG.info(
                        "Remote service is available. Created PrimaryKeyPartialLookupTable with remote service.");
            } else {
                try {
                    this.lookupTable =
                            PrimaryKeyPartialLookupTable.createLocalTable(
                                    table,
                                    projection,
                                    path,
                                    joinKeys,
                                    getRequireCachedBucketIds(),
                                    this::partialLookupMetrics);
                    LOG.info(
                            "Remote service isn't available. Created PrimaryKeyPartialLookupTable with LocalQueryExecutor.");
                } catch (UnsupportedOperationException e) {
                    LOG.info(
                            "Remote service isn't available. Cannot create PrimaryKeyPartialLookupTable with LocalQueryExecutor "
                                    + "because {}. Will create FullCacheLookupTable.",
                            e.getMessage());
                }
            }
        }

        if (lookupTable == null) {
            FileStoreTable fullCacheTable = table;
            // Resolve fallback AUTO to FULL for scan mode selection, but preserve explicit MEMORY.
            if (options.get(LOOKUP_CACHE_MODE) == LookupCacheMode.AUTO) {
                fullCacheTable =
                        table.copy(
                                Collections.singletonMap(
                                        LOOKUP_CACHE_MODE.key(), LookupCacheMode.FULL.toString()));
            }
            FullCacheLookupTable.Context context =
                    new FullCacheLookupTable.Context(
                            fullCacheTable,
                            projection,
                            predicate,
                            createProjectedPredicate(projection),
                            path,
                            joinKeys,
                            getRequireCachedBucketIds());
            this.lookupTable = FullCacheLookupTable.create(context, options.get(LOOKUP_CACHE_ROWS));
            LOG.info("Created {}.", lookupTable.getClass().getSimpleName());
        }

        if (partitionLoader != null) {
            partitionLoader.open();
            partitionLoader.checkRefresh();
            List<BinaryRow> partitions = partitionLoader.partitions();
            if (!partitions.isEmpty()) {
                lookupTable.specifyPartitions(
                        partitions, partitionLoader.createSpecificPartFilter());
            }
            if (partitionLoader instanceof DynamicPartitionLoader) {
                // Initialize partition refresher
                this.partitionRefresher =
                        new PartitionRefresher(
                                options.get(LOOKUP_DYNAMIC_PARTITION_REFRESH_ASYNC)
                                        && lookupTable instanceof FullCacheLookupTable,
                                table.name(),
                                this.tmpDirectory,
                                partitionLoader.partitions());
            }
        }

        if (cacheRowFilter != null) {
            lookupTable.specifyCacheRowFilter(cacheRowFilter);
        }
        lookupTable.open();
    }

    @Nullable
    private PartialLookupMetrics partialLookupMetrics() {
        if (metricRegistry == null) {
            return null;
        }
        if (partialLookupMetrics == null) {
            partialLookupMetrics = new PartialLookupMetrics(metricRegistry, table.identifier());
        }
        return partialLookupMetrics;
    }

    @Nullable
    private Predicate createProjectedPredicate(int[] projection) {
        Predicate adjustedPredicate = null;
        if (predicate != null) {
            // adjust to projection index
            adjustedPredicate =
                    transformFieldMapping(
                                    this.predicate,
                                    IntStream.range(0, table.rowType().getFieldCount())
                                            .map(i -> Ints.indexOf(projection, i))
                                            .toArray())
                            .orElse(null);
        }
        return adjustedPredicate;
    }

    public Collection<RowData> lookup(RowData keyRow) {
        try {
            tryRefresh();

            if (LOG.isDebugEnabled()) {
                LOG.debug("lookup key:{}", keyRow.toString());
            }
            InternalRow key = new FlinkRowWrapper(keyRow);
            if (partitionLoader == null) {
                return lookupInternal(key);
            }
            List<BinaryRow> partitions =
                    partitionRefresher != null
                            ? partitionRefresher.currentPartitions()
                            : partitionLoader.partitions();
            if (partitions.isEmpty()) {
                return Collections.emptyList();
            }

            List<RowData> rows = new ArrayList<>();
            for (BinaryRow partition : partitions) {
                rows.addAll(lookupInternal(JoinedRow.join(key, partition)));
            }
            return rows;
        } catch (OutOfRangeException | ReopenException e) {
            reopen();
            return lookup(keyRow);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private List<RowData> lookupInternal(InternalRow key) throws IOException {
        List<RowData> rows = new ArrayList<>();
        List<InternalRow> lookupResults = lookupTable.get(key);
        for (InternalRow matchedRow : lookupResults) {
            RowData rowData =
                    blobFields.isEmpty()
                            ? new FlinkRowData(matchedRow)
                            : new FlinkRowDataWithBlob(matchedRow, blobFields, blobAsDescriptor);
            rows.add(
                    outputProjection == null
                            ? rowData
                            : ProjectedRowData.from(outputProjection).replaceRow(rowData));
        }

        if (LOG.isDebugEnabled()) {
            try {
                LOG.debug(
                        "matched rows in lookup table, size:{}, rows:{}",
                        lookupResults.size(),
                        lookupResults.stream()
                                .map(row -> logRow(projectFieldsGetters, row))
                                .collect(Collectors.toList()));
            } catch (Exception e) {
                LOG.debug("Failed to log matched rows in lookup table.", e);
            }
        }

        return rows;
    }

    private void reopen() {
        try {
            close();
            open();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @VisibleForTesting
    void tryRefresh() throws Exception {
        // 1. check if this time is in black list
        if (refreshBlacklist != null && !refreshBlacklist.canRefresh()) {
            return;
        }

        // 2. check if async partition refresh has completed, and switch if so
        if (partitionRefresher != null && partitionRefresher.isPartitionRefreshAsync()) {
            LookupTable newLookupTable = partitionRefresher.getNewLookupTable();
            if (newLookupTable != null) {
                // The refresher already serves the new partitions, so install their cache before
                // disposing of the previous one, whose close failure must not lose the new cache.
                LookupTable previous = lookupTable;
                lookupTable = newLookupTable;
                path = partitionRefresher.path();
                try {
                    previous.close();
                } catch (IOException e) {
                    LOG.warn(
                            "Failed to close previous lookup table for table {}.", table.name(), e);
                }
            }
        }

        // 3. refresh dynamic partition
        if (partitionLoader != null) {
            boolean partitionChanged = partitionLoader.checkRefresh();
            List<BinaryRow> partitions = partitionLoader.partitions();
            if (partitions.isEmpty()) {
                if (partitionChanged) {
                    // Stop serving the previous selection until a new non-empty one is loaded.
                    partitionRefresher.clearPartitions();
                }
                // no data to be load, fast exit
                return;
            }

            if (partitionChanged) {
                partitionRefresher.startRefresh(
                        partitions,
                        partitionLoader.createSpecificPartFilter(),
                        lookupTable,
                        cacheRowFilter);
                nextRefreshTime = System.currentTimeMillis() + refreshInterval.toMillis();
                return;
            }
        }

        // 4. refresh lookup table
        if (shouldRefreshLookupTable()) {
            // Check if we should do full load (close and reopen table) instead of incremental
            // refresh
            boolean doFullLoad = shouldDoFullLoad();

            if (doFullLoad) {
                LOG.info(
                        "Doing full load for table {} instead of incremental refresh",
                        table.name());
                lookupTable.close();
                lookupTable.open();
            } else {
                lookupTable.refresh();
            }

            nextRefreshTime = System.currentTimeMillis() + refreshInterval.toMillis();
        }
    }

    /**
     * Check if we should do full load instead of incremental refresh. This can improve performance
     * when there are many pending snapshots.
     */
    @VisibleForTesting
    public boolean shouldDoFullLoad() {
        if (refreshFullThreshold == null) {
            return false;
        }

        boolean isChainTable =
                table instanceof FallbackReadFileStoreTable
                        && ((FallbackReadFileStoreTable) table).other()
                                instanceof ChainGroupReadTable;
        // For chain tables, use the delta branch's snapshot manager:
        //   table.other() = ChainGroupReadTable, .other() = delta branch table.
        Long latestSnapshotId =
                isChainTable
                        ? ((FallbackReadFileStoreTable)
                                        ((FallbackReadFileStoreTable) table).other())
                                .other()
                                .snapshotManager()
                                .latestSnapshotId()
                        : table.snapshotManager().latestSnapshotId();

        Long nextSnapshotId = lookupTable.nextSnapshotId();
        if (latestSnapshotId == null || nextSnapshotId == null) {
            return false;
        }

        LOG.info(
                "Check if should do full load, latestSnapshotId: {}, nextSnapshotId: {}, refreshFullThreshold: {}",
                latestSnapshotId,
                nextSnapshotId,
                refreshFullThreshold);
        return latestSnapshotId - nextSnapshotId + 1 >= refreshFullThreshold;
    }

    private boolean shouldRefreshLookupTable() {
        if (nextRefreshTime > System.currentTimeMillis()) {
            return false;
        }

        if (nextRefreshTime > 0) {
            LOG.info(
                    "Lookup table {} has refreshed after {} second(s), refreshing",
                    table.name(),
                    refreshInterval.toMillis() / 1000);
        }
        return true;
    }

    @VisibleForTesting
    LookupTable lookupTable() {
        return lookupTable;
    }

    @VisibleForTesting
    long nextBlacklistCheckTime() {
        return refreshBlacklist == null ? -1 : refreshBlacklist.nextBlacklistCheckTime();
    }

    @Override
    public void close() throws IOException {
        if (partitionRefresher != null) {
            partitionRefresher.close();
        }

        if (lookupTable != null) {
            lookupTable.close();
            lookupTable = null;
        }

        if (path != null) {
            FileIOUtils.deleteDirectoryQuietly(path);
        }
    }

    private static String getTmpDirectory(FunctionContext context) {
        try {
            Field field = context.getClass().getDeclaredField("context");
            field.setAccessible(true);
            StreamingRuntimeContext runtimeContext =
                    extractStreamingRuntimeContext(field.get(context));
            String[] tmpDirectories =
                    runtimeContext.getTaskManagerRuntimeInfo().getTmpDirectories();
            return tmpDirectories[ThreadLocalRandom.current().nextInt(tmpDirectories.length)];
        } catch (NoSuchFieldException | IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }

    private static StreamingRuntimeContext extractStreamingRuntimeContext(Object runtimeContext)
            throws NoSuchFieldException, IllegalAccessException {
        if (runtimeContext instanceof StreamingRuntimeContext) {
            return (StreamingRuntimeContext) runtimeContext;
        }

        Field field = runtimeContext.getClass().getDeclaredField("runtimeContext");
        field.setAccessible(true);
        return extractStreamingRuntimeContext(field.get(runtimeContext));
    }

    /**
     * Get the set of bucket IDs that need to be cached by the current lookup join subtask.
     *
     * <p>The Flink Planner will distribute data to lookup join nodes based on buckets. This allows
     * paimon to cache only the necessary buckets for each subtask, improving efficiency.
     *
     * @return the set of bucket IDs to be cached
     */
    protected Set<Integer> getRequireCachedBucketIds() {
        if (strategy == null) {
            return null;
        }
        @Nullable
        Integer indexOfThisSubtask = RuntimeContextUtils.getIndexOfThisSubtask(functionContext);
        @Nullable
        Integer numberOfParallelSubtasks =
                RuntimeContextUtils.getNumberOfParallelSubtasks(functionContext);
        if (indexOfThisSubtask == null) {
            Preconditions.checkState(numberOfParallelSubtasks == null);
            return null;
        } else {
            Preconditions.checkState(numberOfParallelSubtasks != null);
        }
        return strategy.getRequiredCacheBucketIds(indexOfThisSubtask, numberOfParallelSubtasks);
    }

    protected void setCacheRowFilter(@Nullable Filter<InternalRow> cacheRowFilter) {
        this.cacheRowFilter = cacheRowFilter;
    }

    private String logRow(List<InternalRow.FieldGetter> fieldGetters, InternalRow row) {
        List<String> rowValues = new ArrayList<>(fieldGetters.size());

        for (InternalRow.FieldGetter fieldGetter : fieldGetters) {
            Object fieldValue = fieldGetter.getFieldOrNull(row);
            String value = fieldValue == null ? "null" : fieldValue.toString();
            rowValues.add(value);
        }
        return rowValues.toString();
    }
}
