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

package org.apache.paimon.flink.action.cdc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.action.Action;
import org.apache.paimon.flink.action.ActionBase;
import org.apache.paimon.flink.action.cdc.watermark.CdcTimestampExtractor;
import org.apache.paimon.flink.action.cdc.watermark.CdcWatermarkStrategy;
import org.apache.paimon.flink.sink.cdc.EventParser;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.TagCreationMode.WATERMARK;
import static org.apache.paimon.flink.FlinkConnectorOptions.SCAN_WATERMARK_ALIGNMENT_GROUP;
import static org.apache.paimon.flink.FlinkConnectorOptions.SCAN_WATERMARK_ALIGNMENT_MAX_DRIFT;
import static org.apache.paimon.flink.FlinkConnectorOptions.SCAN_WATERMARK_ALIGNMENT_UPDATE_INTERVAL;
import static org.apache.paimon.flink.FlinkConnectorOptions.SCAN_WATERMARK_IDLE_TIMEOUT;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Base {@link Action} for table/database synchronizing job. */
public abstract class SynchronizationActionBase extends ActionBase {

    private static final long DEFAULT_CHECKPOINT_INTERVAL = 3 * 60 * 1000;

    protected final String database;
    protected final Configuration cdcSourceConfig;
    protected final SyncJobHandler syncJobHandler;
    protected final boolean caseSensitive;

    protected Map<String, String> tableConfig = new HashMap<>();
    protected Map<String, Map<String, String>> tableConfigByTable = new HashMap<>();
    protected TypeMapping typeMapping = TypeMapping.defaultMapping();
    // this is to specify if we should use primary keys from source
    // in paimon schema if pkeys are not specified in action command
    protected boolean syncPKeysFromSourceSchema = true;
    protected CdcMetadataConverter[] metadataConverters = new CdcMetadataConverter[] {};
    protected String metadataColumnPrefix = "";

    public SynchronizationActionBase(
            String database,
            Map<String, String> catalogConfig,
            Map<String, String> cdcSourceConfig,
            SyncJobHandler syncJobHandler) {
        super(catalogConfig);
        this.database = database;
        this.cdcSourceConfig = Configuration.fromMap(cdcSourceConfig);
        this.syncJobHandler = syncJobHandler;
        this.caseSensitive = catalog.caseSensitive();

        this.syncJobHandler.registerJdbcDriver();
    }

    public SynchronizationActionBase withTableConfig(Map<String, String> tableConfig) {
        this.tableConfig = tableConfig;
        return this;
    }

    public SynchronizationActionBase withTableConfigByTable(
            Map<String, Map<String, String>> tableConfigByTable) {
        this.tableConfigByTable = tableConfigByTable;
        return this;
    }

    protected Map<String, String> tableConfig(String sourceTable) {
        Map<String, String> config = new HashMap<>(tableConfig);
        Map<String, String> override = tableConfigByTable.get(sourceTable);
        if (override != null) {
            config.putAll(override);
        }
        return config;
    }

    public SynchronizationActionBase withTypeMapping(TypeMapping typeMapping) {
        this.typeMapping = typeMapping;
        return this;
    }

    public SynchronizationActionBase withMetadataColumns(List<String> metadataColumns) {
        this.metadataConverters =
                metadataColumns.stream()
                        .map(this.syncJobHandler::provideMetadataConverter)
                        .map(
                                converter ->
                                        metadataColumnPrefix.isEmpty()
                                                ? converter
                                                : new PrefixedMetadataConverter(
                                                        converter, metadataColumnPrefix))
                        .toArray(CdcMetadataConverter[]::new);
        return this;
    }

    public SynchronizationActionBase withMetadataColumnPrefix(String prefix) {
        this.metadataColumnPrefix = prefix != null ? prefix : "";
        return this;
    }

    public SynchronizationActionBase syncPKeysFromSourceSchema(boolean flag) {
        this.syncPKeysFromSourceSchema = flag;
        return this;
    }

    @VisibleForTesting
    public Map<String, String> tableConfig() {
        return tableConfig;
    }

    @Override
    public void build() throws Exception {
        syncJobHandler.checkRequiredOption();

        catalog.createDatabase(database, true);

        beforeBuildingSourceSink();

        DataStream<RichCdcMultiplexRecord> input =
                buildDataStreamSource(buildSource()).flatMap(recordParse()).name("Parse");

        EventParser.Factory<RichCdcMultiplexRecord> parserFactory = buildEventParserFactory();

        buildSink(input, parserFactory);
    }

    protected void beforeBuildingSourceSink() throws Exception {}

    protected Source<CdcSourceRecord, ?, ?> buildSource() {
        return syncJobHandler.provideSource();
    }

    protected CdcTimestampExtractor createCdcTimestampExtractor() {
        throw new IllegalArgumentException(
                "Unsupported timestamp extractor for current cdc source.");
    }

    protected void validateRuntimeExecutionMode() {
        checkArgument(
                env.getConfiguration().get(ExecutionOptions.RUNTIME_MODE)
                        == RuntimeExecutionMode.STREAMING,
                "It's only support STREAMING mode for flink-cdc sync table action.");
    }

    private DataStreamSource<CdcSourceRecord> buildDataStreamSource(
            Source<CdcSourceRecord, ?, ?> source) {
        boolean isAutomaticWatermarkCreationEnabled =
                tableConfig.containsKey(CoreOptions.TAG_AUTOMATIC_CREATION.key())
                        && Objects.equals(
                                tableConfig.get(CoreOptions.TAG_AUTOMATIC_CREATION.key()),
                                WATERMARK.toString());

        Options options = Options.fromMap(tableConfig);
        Duration idleTimeout = options.get(SCAN_WATERMARK_IDLE_TIMEOUT);
        String watermarkAlignGroup = options.get(SCAN_WATERMARK_ALIGNMENT_GROUP);
        WatermarkStrategy<CdcSourceRecord> watermarkStrategy =
                isAutomaticWatermarkCreationEnabled
                        ? watermarkAlignGroup != null
                                ? new CdcWatermarkStrategy(createCdcTimestampExtractor())
                                        .withWatermarkAlignment(
                                                watermarkAlignGroup,
                                                options.get(SCAN_WATERMARK_ALIGNMENT_MAX_DRIFT),
                                                options.get(
                                                        SCAN_WATERMARK_ALIGNMENT_UPDATE_INTERVAL))
                                : new CdcWatermarkStrategy(createCdcTimestampExtractor())
                        : WatermarkStrategy.noWatermarks();
        if (idleTimeout != null) {
            watermarkStrategy = watermarkStrategy.withIdleness(idleTimeout);
        }
        return env.fromSource(source, watermarkStrategy, syncJobHandler.provideSourceName());
    }

    protected abstract FlatMapFunction<CdcSourceRecord, RichCdcMultiplexRecord> recordParse();

    protected abstract EventParser.Factory<RichCdcMultiplexRecord> buildEventParserFactory();

    protected abstract void buildSink(
            DataStream<RichCdcMultiplexRecord> input,
            EventParser.Factory<RichCdcMultiplexRecord> parserFactory);

    protected FileStoreTable alterTableOptions(Identifier identifier, FileStoreTable table) {
        return alterTableOptions(identifier, table, tableConfig);
    }

    /**
     * Returns the options which have to be applied to a table whose current options are {@code
     * currentOptions}. Bucket, immutable options and options which already have the wanted value
     * are left out.
     */
    public static Map<String, String> dynamicOptionsToAlter(
            Map<String, String> options, Map<String, String> currentOptions) {
        Map<String, String> dynamicOptions = new HashMap<>(options);
        // doesn't support altering bucket here
        dynamicOptions.remove(CoreOptions.BUCKET.key());

        // remove immutable options and options with equal values
        Set<String> immutableOptionKeys = CoreOptions.IMMUTABLE_OPTIONS;
        dynamicOptions
                .entrySet()
                .removeIf(
                        entry ->
                                immutableOptionKeys.contains(entry.getKey())
                                        || Objects.equals(
                                                currentOptions.get(entry.getKey()),
                                                entry.getValue()));
        return dynamicOptions;
    }

    protected FileStoreTable alterTableOptions(
            Identifier identifier, FileStoreTable table, Map<String, String> options) {
        Map<String, String> dynamicOptions = dynamicOptionsToAlter(options, table.options());

        if (dynamicOptions.isEmpty()) {
            return table;
        }

        // alter the table dynamic options
        List<SchemaChange> optionChanges =
                dynamicOptions.entrySet().stream()
                        .map(entry -> SchemaChange.setOption(entry.getKey(), entry.getValue()))
                        .collect(Collectors.toList());

        try {
            catalog.alterTable(identifier, optionChanges, false);
            // Reload rather than copy the old table with the altered options: such a copy checks
            // them as dynamic options against the old schema, which rejects options that can only
            // be changed by ALTER TABLE.
            return (FileStoreTable) catalog.getTable(identifier);
        } catch (Catalog.TableNotExistException
                | Catalog.ColumnAlreadyExistException
                | Catalog.ColumnNotExistException e) {
            throw new RuntimeException("This is unexpected.", e);
        }
    }

    @Override
    public void run() throws Exception {
        if (!env.getCheckpointConfig().isCheckpointingEnabled()) {
            env.enableCheckpointing(DEFAULT_CHECKPOINT_INTERVAL);
        }
        build();
        execute(syncJobHandler.provideDefaultJobName());
    }
}
