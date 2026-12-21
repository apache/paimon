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

package org.apache.paimon.flink.action;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.OrderType;
import org.apache.paimon.Snapshot;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.sink.SortCompactSinkBuilder;
import org.apache.paimon.flink.sorter.TableSortInfo;
import org.apache.paimon.flink.sorter.TableSorter;
import org.apache.paimon.flink.source.FlinkSourceBuilder;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.FallbackKey;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.data.RowData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** Compact with sort action. */
public class SortCompactAction extends CompactAction {

    private static final Logger LOG = LoggerFactory.getLogger(SortCompactAction.class);

    /** Options selecting the snapshot to read, replaced by the resolved snapshot id. */
    private static final List<ConfigOption<?>> TIME_TRAVEL_OPTIONS =
            Arrays.asList(
                    CoreOptions.SCAN_MODE,
                    CoreOptions.SCAN_TAG_NAME,
                    CoreOptions.SCAN_WATERMARK,
                    CoreOptions.SCAN_TIMESTAMP,
                    CoreOptions.SCAN_TIMESTAMP_MILLIS,
                    CoreOptions.SCAN_VERSION);

    private String sortStrategy;
    private List<String> orderColumns;

    public SortCompactAction(
            String database,
            String tableName,
            Map<String, String> catalogConfig,
            Map<String, String> tableConf) {
        super(database, tableName, catalogConfig, tableConf);
        table = table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));
    }

    @Override
    public void run() throws Exception {
        build();
        execute("Sort Compact Job");
    }

    @Override
    public void build() throws Exception {
        if (bucketsSpecified()) {
            throw new IllegalArgumentException(
                    "Specifying buckets is not supported for sort compact.");
        }
        // only support batch sort yet
        if (env.getConfiguration().get(ExecutionOptions.RUNTIME_MODE)
                != RuntimeExecutionMode.BATCH) {
            LOG.warn(
                    "Sort Compact only support batch mode yet. Please add -Dexecution.runtime-mode=BATCH. The action this time will shift to batch mode forcely.");
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        }
        FileStoreTable fileStoreTable = (FileStoreTable) table;

        if (fileStoreTable.coreOptions().dataEvolutionEnabled()) {
            throw new UnsupportedOperationException("Data Evolution table cannot be sorted!");
        }

        if (fileStoreTable.bucketMode() != BucketMode.BUCKET_UNAWARE
                && fileStoreTable.bucketMode() != BucketMode.HASH_DYNAMIC) {
            throw new IllegalArgumentException("Sort Compact only supports bucket=-1 yet.");
        }
        // The sink overwrites every file of the touched partitions in the snapshot it commits on.
        // If someone appends to these partitions while the job is running, the appended files are
        // not in the sorted data and would be silently dropped. So pin the read to one snapshot
        // and use strict mode to fail the commit instead. An empty table counts as snapshot 0.
        // Strict mode is forced because the check is skipped when it is disabled.
        // copyWithoutTimeTravel keeps the current schema, which the sorter and sink use too.
        Snapshot readSnapshot = readSnapshot(fileStoreTable);
        Map<String, String> pinOptions = new HashMap<>();
        for (ConfigOption<?> option : TIME_TRAVEL_OPTIONS) {
            pinOptions.put(option.key(), null);
            // Legacy spellings such as log.scan would otherwise still select the scan mode.
            for (FallbackKey fallbackKey : option.fallbackKeys()) {
                pinOptions.put(fallbackKey.getKey(), null);
            }
        }
        if (readSnapshot != null) {
            pinOptions.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(readSnapshot.id()));
        }
        pinOptions.put(
                CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                String.valueOf(readSnapshot == null ? 0 : readSnapshot.id()));
        pinOptions.put(CoreOptions.COMMIT_STRICT_MODE_ENABLED.key(), "true");
        fileStoreTable = fileStoreTable.copyWithoutTimeTravel(pinOptions);

        Map<String, String> tableConfig = fileStoreTable.options();
        FlinkSourceBuilder sourceBuilder =
                new FlinkSourceBuilder(fileStoreTable)
                        .sourceName(
                                ObjectIdentifier.of(
                                                catalogName,
                                                identifier.getDatabaseName(),
                                                identifier.getObjectName())
                                        .asSummaryString());

        sourceBuilder.partitionPredicate(getPartitionPredicate());

        String scanParallelism = tableConfig.get(FlinkConnectorOptions.SCAN_PARALLELISM.key());
        if (scanParallelism != null) {
            sourceBuilder.sourceParallelism(Integer.parseInt(scanParallelism));
        }

        DataStream<RowData> source = sourceBuilder.env(env).sourceBounded(true).build();
        int localSampleMagnification =
                ((FileStoreTable) table).coreOptions().getLocalSampleMagnification();
        if (localSampleMagnification < 20) {
            throw new IllegalArgumentException(
                    String.format(
                            "the config '%s=%d' should not be set too small,greater than or equal to 20 is needed.",
                            CoreOptions.SORT_COMPACTION_SAMPLE_MAGNIFICATION.key(),
                            localSampleMagnification));
        }
        String sinkParallelismValue =
                table.options().get(FlinkConnectorOptions.SINK_PARALLELISM.key());
        final int sinkParallelism =
                sinkParallelismValue == null
                        ? source.getParallelism()
                        : Integer.parseInt(sinkParallelismValue);
        TableSortInfo sortInfo =
                new TableSortInfo.Builder()
                        .setSortColumns(orderColumns)
                        .setSortStrategy(OrderType.of(sortStrategy))
                        .setSinkParallelism(sinkParallelism)
                        .setLocalSampleSize(sinkParallelism * localSampleMagnification)
                        .setGlobalSampleSize(sinkParallelism * 1000)
                        .setRangeNumber(sinkParallelism * 10)
                        .build();

        TableSorter sorter =
                TableSorter.getSorter(
                        env,
                        source,
                        fileStoreTable.coreOptions(),
                        fileStoreTable.rowType(),
                        sortInfo);

        new SortCompactSinkBuilder(fileStoreTable)
                .forCompact(true)
                .forRowData(sorter.sort())
                .overwrite()
                .build();
    }

    /**
     * Returns the snapshot this sort compact reads, or null if the table has no snapshot. Throws if
     * the snapshot cannot be determined before the job runs, because the overwrite could then drop
     * data written after it.
     */
    @Nullable
    private static Snapshot readSnapshot(FileStoreTable table) {
        CoreOptions.StartupMode mode = table.coreOptions().startupMode();
        switch (mode) {
            case LATEST_FULL:
            case LATEST:
                return table.latestSnapshot().orElse(null);
            case FROM_SNAPSHOT:
            case FROM_SNAPSHOT_FULL:
            case FROM_TIMESTAMP:
                // TimeTravelUtil only reads the primary keys, so move legacy spellings such as
                // log.scan.timestamp-millis to them first.
                Options options = Options.fromMap(table.options());
                for (ConfigOption<?> option : TIME_TRAVEL_OPTIONS) {
                    for (FallbackKey fallbackKey : option.fallbackKeys()) {
                        String value = options.remove(fallbackKey.getKey());
                        if (value != null && !options.containsKey(option.key())) {
                            options.setString(option.key(), value);
                        }
                    }
                }
                Optional<Snapshot> snapshot =
                        TimeTravelUtil.tryTravelToSnapshot(
                                options, table.snapshotManager(), table.tagManager());
                if (snapshot.isPresent()) {
                    return snapshot.get();
                }
                break;
            default:
                break;
        }
        throw new UnsupportedOperationException(
                String.format(
                        "Sort compact cannot determine the snapshot it reads with scan mode '%s', "
                                + "so it cannot make sure that overwriting the sorted partitions "
                                + "keeps data written after that snapshot. Read the latest "
                                + "snapshot or time travel to a snapshot id, tag, watermark or "
                                + "timestamp instead.",
                        mode));
    }

    public SortCompactAction withOrderStrategy(String sortStrategy) {
        this.sortStrategy = sortStrategy;
        return this;
    }

    public SortCompactAction withOrderColumns(String... orderColumns) {
        return withOrderColumns(Arrays.asList(orderColumns));
    }

    public SortCompactAction withOrderColumns(List<String> orderColumns) {
        this.orderColumns = orderColumns.stream().map(String::trim).collect(Collectors.toList());
        return this;
    }
}
