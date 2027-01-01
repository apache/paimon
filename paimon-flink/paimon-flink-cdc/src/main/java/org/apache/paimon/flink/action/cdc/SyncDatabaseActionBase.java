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

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.flink.action.Action;
import org.apache.paimon.flink.action.MultiTablesSinkMode;
import org.apache.paimon.flink.sink.TableFilter;
import org.apache.paimon.flink.sink.cdc.EventParser;
import org.apache.paimon.flink.sink.cdc.FlinkCdcSyncDatabaseSinkBuilder;
import org.apache.paimon.flink.sink.cdc.NewTableSchemaBuilder;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecordEventParser;
import org.apache.paimon.table.FileStoreTable;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.paimon.flink.action.MultiTablesSinkMode.COMBINED;
import static org.apache.paimon.flink.action.cdc.ComputedColumnUtils.buildComputedColumns;

/** Base {@link Action} for synchronizing into one Paimon database. */
public abstract class SyncDatabaseActionBase extends SynchronizationActionBase {

    protected boolean eagerInit = false;
    protected boolean mergeShards = true;
    protected MultiTablesSinkMode mode = COMBINED;
    protected String tablePrefix = "";
    protected String tableSuffix = "";
    protected Map<String, String> tableMapping = new HashMap<>();
    protected Map<String, String> dbPrefix = new HashMap<>();
    protected Map<String, String> dbSuffix = new HashMap<>();
    protected String includingTables = ".*";
    protected List<String> partitionKeys = new ArrayList<>();
    protected List<String> primaryKeys = new ArrayList<>();
    protected List<ComputedColumn> computedColumns = new ArrayList<>();
    protected List<String> computedColumnArgs = new ArrayList<>();
    @Nullable protected String excludingTables;
    protected String includingDbs = ".*";
    @Nullable protected String excludingDbs;
    protected List<FileStoreTable> tables = new ArrayList<>();
    protected Map<String, List<String>> partitionKeyMultiple = new HashMap<>();

    public SyncDatabaseActionBase(
            String database,
            Map<String, String> catalogConfig,
            Map<String, String> cdcSourceConfig,
            SyncJobHandler.SourceType sourceType) {
        super(
                database,
                catalogConfig,
                cdcSourceConfig,
                new SyncJobHandler(sourceType, cdcSourceConfig, database));
    }

    public SyncDatabaseActionBase mergeShards(boolean mergeShards) {
        this.mergeShards = mergeShards;
        return this;
    }

    public SyncDatabaseActionBase eagerInit(boolean eagerInit) {
        this.eagerInit = eagerInit;
        return this;
    }

    public SyncDatabaseActionBase withMode(MultiTablesSinkMode mode) {
        this.mode = mode;
        return this;
    }

    public SyncDatabaseActionBase withTablePrefix(@Nullable String tablePrefix) {
        if (tablePrefix != null) {
            this.tablePrefix = tablePrefix;
        }
        return this;
    }

    public SyncDatabaseActionBase withTableSuffix(@Nullable String tableSuffix) {
        if (tableSuffix != null) {
            this.tableSuffix = tableSuffix;
        }
        return this;
    }

    public SyncDatabaseActionBase withDbPrefix(Map<String, String> dbPrefix) {
        if (dbPrefix != null) {
            this.dbPrefix =
                    dbPrefix.entrySet().stream()
                            .collect(
                                    HashMap::new,
                                    (m, e) ->
                                            m.put(
                                                    e.getKey().toLowerCase(Locale.ROOT),
                                                    e.getValue()),
                                    HashMap::putAll);
        }
        return this;
    }

    public SyncDatabaseActionBase withDbSuffix(Map<String, String> dbSuffix) {
        if (dbSuffix != null) {
            this.dbSuffix =
                    dbSuffix.entrySet().stream()
                            .collect(
                                    HashMap::new,
                                    (m, e) ->
                                            m.put(
                                                    e.getKey().toLowerCase(Locale.ROOT),
                                                    e.getValue()),
                                    HashMap::putAll);
        }
        return this;
    }

    public SyncDatabaseActionBase withTableMapping(Map<String, String> tableMapping) {
        if (tableMapping != null) {
            this.tableMapping = tableMapping;
        }
        return this;
    }

    public SyncDatabaseActionBase includingTables(@Nullable String includingTables) {
        if (includingTables != null) {
            this.includingTables = includingTables;
        }
        return this;
    }

    public SyncDatabaseActionBase excludingTables(@Nullable String excludingTables) {
        this.excludingTables = excludingTables;
        return this;
    }

    public SyncDatabaseActionBase includingDbs(@Nullable String includingDbs) {
        if (includingDbs != null) {
            this.includingDbs = includingDbs;
        }
        return this;
    }

    public SyncDatabaseActionBase excludingDbs(@Nullable String excludingDbs) {
        this.excludingDbs = excludingDbs;
        return this;
    }

    public SyncDatabaseActionBase withPartitionKeys(String... partitionKeys) {
        this.partitionKeys.addAll(Arrays.asList(partitionKeys));
        return this;
    }

    public SyncDatabaseActionBase withPrimaryKeys(String... primaryKeys) {
        this.primaryKeys.addAll(Arrays.asList(primaryKeys));
        return this;
    }

    public SyncDatabaseActionBase withComputedColumnArgs(List<String> computedColumnArgs) {
        // Defer building the computed columns: when synchronizing a whole database the physical
        // fields are unknown at configuration time. They are built by resolveComputedColumns(),
        // where the metadata converters are available.
        this.computedColumnArgs = new ArrayList<>(computedColumnArgs);
        return this;
    }

    /**
     * Builds the computed columns from metadata columns and computed columns defined earlier. No
     * source table is known yet, so a physical field can only be referenced when the records of the
     * synchronized tables carry their fields, in which case the record parser resolves the
     * reference per table. Elsewhere such a reference is rejected here.
     */
    protected void resolveComputedColumns() {
        this.computedColumns =
                buildComputedColumns(
                        computedColumnArgs,
                        Collections.emptyList(),
                        metadataConverters,
                        caseSensitive,
                        supportsDeferredComputedColumns());
    }

    /**
     * Whether the record parsers of this action resolve computed columns that reference a source
     * field. Only record-driven sources whose records carry the fields of their table can do so;
     * sources with unreliable record schemas must keep rejecting such references while the action
     * is built.
     */
    protected boolean supportsDeferredComputedColumns() {
        return false;
    }

    @Nullable
    private ComputedColumnResolver computedColumnResolver() {
        return supportsDeferredComputedColumns()
                ? new ComputedColumnResolver(
                        computedColumnArgs,
                        metadataConverters,
                        caseSensitive,
                        // The tables discarded by the action must not be resolved, their records
                        // are dropped by the sink and their fields may not match.
                        new ComputedColumnResolver.SourceTableFilter(
                                includingDbs, excludingDbs, includingTables, excludingTables))
                : null;
    }

    @Override
    protected FlatMapFunction<CdcSourceRecord, RichCdcMultiplexRecord> recordParse() {
        // Resolve here again: callers may configure the action and ask for the parser directly.
        resolveComputedColumns();
        return syncJobHandler.provideRecordParser(
                this.computedColumns, typeMapping, metadataConverters, computedColumnResolver());
    }

    public SyncDatabaseActionBase withPartitionKeyMultiple(
            Map<String, List<String>> partitionKeyMultiple) {
        if (partitionKeyMultiple != null) {
            this.partitionKeyMultiple = partitionKeyMultiple;
        }
        return this;
    }

    @Override
    protected EventParser.Factory<RichCdcMultiplexRecord> buildEventParserFactory() {
        // The schema builder validates the computed columns of each discovered table.
        resolveComputedColumns();
        NewTableSchemaBuilder schemaBuilder =
                new NewTableSchemaBuilder(
                        tableConfig,
                        tableConfigByTable,
                        caseSensitive,
                        partitionKeys,
                        primaryKeys,
                        computedColumns,
                        requirePrimaryKeys(),
                        syncPKeysFromSourceSchema,
                        partitionKeyMultiple,
                        metadataConverters,
                        recordSchemaIsEnriched());
        Pattern tblIncludingPattern = Pattern.compile(includingTables);
        Pattern tblExcludingPattern =
                excludingTables == null ? null : Pattern.compile(excludingTables);
        Pattern dbIncludingPattern = Pattern.compile(includingDbs);
        Pattern dbExcludingPattern = excludingDbs == null ? null : Pattern.compile(excludingDbs);
        TableNameConverter tableNameConverter =
                new TableNameConverter(
                        caseSensitive,
                        mergeShards,
                        dbPrefix,
                        dbSuffix,
                        tablePrefix,
                        tableSuffix,
                        tableMapping);
        List<String> databases = catalog.listDatabases();
        if (!databases.contains(database)) {
            throw new RuntimeException(new Catalog.DatabaseNotExistException(database));
        }
        return () ->
                new RichCdcMultiplexRecordEventParser(
                        schemaBuilder,
                        tblIncludingPattern,
                        tblExcludingPattern,
                        dbIncludingPattern,
                        dbExcludingPattern,
                        tableNameConverter);
    }

    protected abstract boolean requirePrimaryKeys();

    /**
     * Whether the record parsers of this action emit schemas that already contain the configured
     * metadata columns and computed columns. MySQL history records contain the raw DDL schema and
     * its DML records carry no schema, so late table discovery must treat them as raw schemas.
     */
    protected boolean recordSchemaIsEnriched() {
        return true;
    }

    @Override
    protected void buildSink(
            DataStream<RichCdcMultiplexRecord> input,
            EventParser.Factory<RichCdcMultiplexRecord> parserFactory) {

        List<String> whiteList = new ArrayList<>(tableMapping.values());
        List<String> prefixList = new ArrayList<>(dbPrefix.values());
        prefixList.add(tablePrefix);
        List<String> suffixList = new ArrayList<>(dbSuffix.values());
        suffixList.add(tableSuffix);

        // The type of a computed column is decided by the destination table when the fields of the
        // source table are only known from its records.
        Set<String> computedColumnNames =
                supportsDeferredComputedColumns()
                        ? computedColumns.stream()
                                .map(ComputedColumn::columnName)
                                .collect(Collectors.toSet())
                        : Collections.emptySet();

        new FlinkCdcSyncDatabaseSinkBuilder<RichCdcMultiplexRecord>()
                .withInput(input)
                .withParserFactory(parserFactory)
                .withCatalogLoader(catalogLoader())
                .withTypeMapping(typeMapping)
                .withComputedColumns(computedColumnNames)
                .withDatabase(database)
                .withTables(tables)
                .withMode(mode)
                .withTableOptions(tableConfig)
                .withEagerInit(eagerInit)
                .withTableFilter(
                        new TableFilter(
                                database,
                                whiteList,
                                prefixList,
                                suffixList,
                                includingTables,
                                excludingTables))
                .build();
    }
}
