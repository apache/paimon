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

package org.apache.paimon.flink.action.cdc.mysql;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.action.Action;
import org.apache.paimon.flink.action.cdc.CdcActionCommonUtils;
import org.apache.paimon.flink.action.cdc.CdcSourceRecord;
import org.apache.paimon.flink.action.cdc.ComputedColumnUtils;
import org.apache.paimon.flink.action.cdc.SyncDatabaseActionBase;
import org.apache.paimon.flink.action.cdc.SyncJobHandler;
import org.apache.paimon.flink.action.cdc.TableNameConverter;
import org.apache.paimon.flink.action.cdc.schema.JdbcSchemasInfo;
import org.apache.paimon.flink.action.cdc.schema.JdbcTableInfo;
import org.apache.paimon.flink.action.cdc.watermark.CdcTimestampExtractor;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.Preconditions;

import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.paimon.flink.action.MultiTablesSinkMode.DIVIDED;
import static org.apache.paimon.flink.action.cdc.CdcActionCommonUtils.schemaCompatible;
import static org.apache.paimon.flink.action.cdc.CdcActionCommonUtils.tableList;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * An {@link Action} which synchronize the whole MySQL database into one Paimon database.
 *
 * <p>You should specify MySQL source database in {@code mySqlConfig}. See <a
 * href="https://nightlies.apache.org/flink/flink-cdc-docs-release-3.1/docs/connectors/flink-sources/mysql-cdc/#connector-options">document
 * of flink-cdc-connectors</a> for detailed keys and values.
 *
 * <p>For each MySQL table to be synchronized, if the corresponding Paimon table does not exist,
 * this action will automatically create the table. Its schema will be derived from all specified
 * MySQL tables. If the Paimon table already exists, its schema will be compared against the schema
 * of all specified MySQL tables.
 *
 * <p>This action supports a limited number of schema changes. Currently, the framework can not drop
 * columns, so the behaviors of `DROP` will be ignored, `RENAME` will add a new column. Currently
 * supported schema changes includes:
 *
 * <ul>
 *   <li>Adding columns.
 *   <li>Altering column types. More specifically,
 *       <ul>
 *         <li>altering from a string type (char, varchar, text) to another string type with longer
 *             length,
 *         <li>altering from a binary type (binary, varbinary, blob) to another binary type with
 *             longer length,
 *         <li>altering from an integer type (tinyint, smallint, int, bigint) to another integer
 *             type with wider range,
 *         <li>altering from a floating-point type (float, double) to another floating-point type
 *             with wider range,
 *       </ul>
 *       are supported.
 * </ul>
 *
 * <p>This action creates a Paimon table sink for each Paimon table to be written, so this action is
 * not very efficient in resource saving. We may optimize this action by merging all sinks into one
 * instance in the future.
 */
public class MySqlSyncDatabaseAction extends SyncDatabaseActionBase {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlSyncDatabaseAction.class);

    private boolean ignoreIncompatible = false;
    private boolean addMissingColumnsOnStartup;

    // for test purpose
    private final List<Identifier> monitoredTables = new ArrayList<>();
    private final List<Identifier> excludedTables = new ArrayList<>();

    public MySqlSyncDatabaseAction(
            String database, Map<String, String> catalogConfig, Map<String, String> mySqlConfig) {
        super(database, catalogConfig, mySqlConfig, SyncJobHandler.SourceType.MYSQL);
        this.mode = DIVIDED;
    }

    public MySqlSyncDatabaseAction ignoreIncompatible(boolean ignoreIncompatible) {
        this.ignoreIncompatible = ignoreIncompatible;
        return this;
    }

    public MySqlSyncDatabaseAction withAddMissingColumnsOnStartup(boolean enabled) {
        this.addMissingColumnsOnStartup = enabled;
        return this;
    }

    @Override
    protected void beforeBuildingSourceSink() throws Exception {
        if (addMissingColumnsOnStartup) {
            // Validate user-supplied source options before any table changes.
            validateRuntimeExecutionMode();
            recordParse();
            String sourcePattern =
                    String.format(
                            "(%s)\\.(%s)",
                            cdcSourceConfig.get(MySqlSourceOptions.DATABASE_NAME), includingTables);
            MySqlActionUtils.buildMySqlSource(cdcSourceConfig, sourcePattern, typeMapping)
                    .getConfigFactory()
                    .createConfig(Math.max(0, env.getParallelism() - 1));
        }

        Pattern includingPattern = Pattern.compile(includingTables);
        Pattern excludingPattern =
                excludingTables == null ? null : Pattern.compile(excludingTables);
        JdbcSchemasInfo mySqlSchemasInfo =
                MySqlActionUtils.getMySqlTableInfos(
                        cdcSourceConfig,
                        tableName ->
                                shouldMonitorTable(tableName, includingPattern, excludingPattern),
                        excludedTables,
                        typeMapping);

        logNonPkTables(mySqlSchemasInfo.nonPkTables());
        List<JdbcTableInfo> jdbcTableInfos = mySqlSchemasInfo.toMySqlTableInfos(mergeShards);

        // Merging shards with different primary keys drops the keys from the merged schema, so keep
        // the keys of every source table to know which columns must never be added.
        Map<Identifier, Schema> sourceSchemas =
                mySqlSchemasInfo.pkTables().stream()
                        .collect(
                                Collectors.toMap(
                                        JdbcSchemasInfo.JdbcSchemaInfo::identifier,
                                        JdbcSchemasInfo.JdbcSchemaInfo::schema));

        checkArgument(
                !jdbcTableInfos.isEmpty(),
                "No tables found in MySQL database "
                        + cdcSourceConfig.get(MySqlSourceOptions.DATABASE_NAME)
                        + ", or MySQL database does not exist.");

        // Startup schema evolution modifies existing tables, so it has to resolve the target like
        // the runtime parser does. Without the option the legacy converter and resolution are
        // kept, so that existing jobs are not affected.
        TableNameConverter tableNameConverter =
                addMissingColumnsOnStartup
                        ? new TableNameConverter(
                                caseSensitive,
                                mergeShards,
                                dbPrefix,
                                dbSuffix,
                                tablePrefix,
                                tableSuffix,
                                tableMapping)
                        : new TableNameConverter(
                                caseSensitive, mergeShards, tablePrefix, tableSuffix, tableMapping);

        // DML records of MySQL carry no schema, so computed columns must be part of the tables
        // created below. Resolve them first and reject unsupported ones before any table is
        // created.
        resolveComputedColumns();
        Set<Identifier> targets = new HashSet<>();
        for (JdbcTableInfo tableInfo : jdbcTableInfos) {
            Identifier identifier =
                    resolveTarget(
                            database, addMissingColumnsOnStartup, tableInfo, tableNameConverter);
            if (addMissingColumnsOnStartup) {
                // The repair validates the source tables of one target table, so two groups must
                // not share a target. Check this before any table is created or altered.
                MySqlStartupSchemaEvolution.checkUniqueTarget(targets, identifier);
            }
            Schema fromMySql = buildPaimonSchema(tableInfo, identifier);
            // An existing destination table keeps its own primary keys: createTable(..., true)
            // ignores fromMySql. Validate the computed columns against the actual sink keys.
            List<String> sinkPrimaryKeys = fromMySql.primaryKeys();
            try {
                Table existing = catalog.getTable(identifier);
                if (existing instanceof FileStoreTable) {
                    sinkPrimaryKeys = ((FileStoreTable) existing).schema().primaryKeys();
                }
            } catch (Catalog.TableNotExistException e) {
                // The table will be created from the source schema below.
            }
            ComputedColumnUtils.validateMetadataComputedColumns(
                    computedColumns,
                    sinkPrimaryKeys,
                    tableInfo.schema().fields(),
                    metadataConverters,
                    caseSensitive);
        }

        for (JdbcTableInfo tableInfo : jdbcTableInfos) {
            Identifier identifier =
                    resolveTarget(
                            database, addMissingColumnsOnStartup, tableInfo, tableNameConverter);
            FileStoreTable table;
            Map<String, String> targetOptions =
                    tableConfig(tableInfo.identifiers().get(0).getObjectName());
            Schema fromMySql = buildPaimonSchema(tableInfo, identifier);
            try {
                table = (FileStoreTable) catalog.getTable(identifier);
                Supplier<String> errMsg =
                        incompatibleMessage(table.schema(), tableInfo, identifier);
                if (addMissingColumnsOnStartup) {
                    try {
                        table =
                                MySqlStartupSchemaEvolution.addMissingColumns(
                                        catalog,
                                        identifier,
                                        table,
                                        fromMySql,
                                        tableInfo.schema(),
                                        tableInfo.identifiers().stream()
                                                .map(sourceSchemas::get)
                                                .filter(schema -> schema != null)
                                                .collect(Collectors.toList()),
                                        caseSensitive,
                                        targetOptions);
                    } catch (MySqlStartupSchemaEvolution.IncompatibleSchemaException e) {
                        if (!ignoreIncompatible) {
                            throw new IllegalArgumentException(errMsg.get() + e.getMessage(), e);
                        }
                        LOG.warn("{}{} This table will be ignored.", errMsg.get(), e.getMessage());
                        excludedTables.addAll(tableInfo.identifiers());
                        continue;
                    }
                } else {
                    if (!shouldMonitorTable(table.schema(), fromMySql, errMsg)) {
                        excludedTables.addAll(tableInfo.identifiers());
                        continue;
                    }
                    table = alterTableOptions(identifier, table, targetOptions);
                }
                tables.add(table);
                monitoredTables.addAll(tableInfo.identifiers());
            } catch (Catalog.TableNotExistException e) {
                catalog.createTable(identifier, fromMySql, false);
                table = (FileStoreTable) catalog.getTable(identifier);
                tables.add(table);
                monitoredTables.addAll(tableInfo.identifiers());
            }
        }

        Preconditions.checkState(
                !monitoredTables.isEmpty(),
                "No tables to be synchronized. Possible cause is the schemas of all tables in specified "
                        + "MySQL database are not compatible with those of existed Paimon tables. Please check the log.");
    }

    @Override
    protected CdcTimestampExtractor createCdcTimestampExtractor() {
        return MySqlActionUtils.createCdcTimestampExtractor();
    }

    @Override
    protected MySqlSource<CdcSourceRecord> buildSource() {
        validateRuntimeExecutionMode();
        return MySqlActionUtils.buildMySqlSource(
                cdcSourceConfig,
                tableList(
                        mode,
                        cdcSourceConfig.get(MySqlSourceOptions.DATABASE_NAME),
                        includingTables,
                        monitoredTables,
                        excludedTables),
                typeMapping);
    }

    private void logNonPkTables(List<Identifier> nonPkTables) {
        if (!nonPkTables.isEmpty()) {
            LOG.debug(
                    "Didn't find primary keys for tables '{}'. "
                            + "These tables won't be synchronized.",
                    nonPkTables.stream()
                            .map(Identifier::getFullName)
                            .collect(Collectors.joining(",")));
            excludedTables.addAll(nonPkTables);
        }
    }

    private boolean shouldMonitorTable(
            String mySqlTableName, Pattern includingPattern, @Nullable Pattern excludingPattern) {
        boolean shouldMonitor = includingPattern.matcher(mySqlTableName).matches();
        if (excludingPattern != null) {
            shouldMonitor = shouldMonitor && !excludingPattern.matcher(mySqlTableName).matches();
        }
        if (!shouldMonitor) {
            LOG.debug("Source table '{}' is excluded.", mySqlTableName);
        }
        return shouldMonitor;
    }

    private boolean shouldMonitorTable(
            TableSchema tableSchema, Schema mySqlSchema, Supplier<String> errMsg) {
        if (schemaCompatible(tableSchema, mySqlSchema.fields())) {
            return true;
        } else if (ignoreIncompatible) {
            LOG.warn(errMsg.get() + "This table will be ignored.");
            return false;
        } else {
            throw new IllegalArgumentException(
                    errMsg.get()
                            + "If you want to ignore the incompatible tables, please specify --ignore-incompatible to true.");
        }
    }

    private Supplier<String> incompatibleMessage(
            TableSchema paimonSchema, JdbcTableInfo jdbcTableInfo, Identifier identifier) {
        return () ->
                String.format(
                        "Incompatible schema found.\n"
                                + "Paimon table is: %s, fields are: %s.\n"
                                + "MySQL table is: %s, fields are: %s.\n",
                        identifier.getFullName(),
                        paimonSchema.fields(),
                        jdbcTableInfo.location(),
                        jdbcTableInfo.schema().fields());
    }

    @VisibleForTesting
    public List<Identifier> monitoredTables() {
        return monitoredTables;
    }

    @VisibleForTesting
    public List<Identifier> excludedTables() {
        return excludedTables;
    }

    @Override
    protected boolean requirePrimaryKeys() {
        return true;
    }

    @Override
    protected boolean recordSchemaIsEnriched() {
        // MySQL history records contain the raw DDL schema, and DML records carry no schema.
        return false;
    }

    /**
     * Resolves the Paimon table of a source group. Startup schema evolution modifies existing
     * tables, so it resolves the target from the real source identifiers like the runtime parser
     * does; without the option the legacy resolution is kept.
     */
    static Identifier resolveTarget(
            String database,
            boolean addMissingColumnsOnStartup,
            JdbcTableInfo tableInfo,
            TableNameConverter tableNameConverter) {
        if (!addMissingColumnsOnStartup) {
            return Identifier.create(
                    database, tableNameConverter.convert("", tableInfo.toPaimonTableName()));
        }
        return targetIdentifier(database, tableInfo.identifiers(), tableNameConverter);
    }

    /**
     * Resolves the Paimon table of a source group exactly like the runtime parser does, from the
     * real source identifiers, so that startup schema evolution never modifies another table than
     * the one which is synchronized. Shards which do not resolve to the same table are rejected.
     */
    static Identifier targetIdentifier(
            String database, List<Identifier> sources, TableNameConverter tableNameConverter) {
        String target = tableNameConverter.convert(sources.get(0));
        for (Identifier source : sources) {
            checkArgument(
                    target.equals(tableNameConverter.convert(source)),
                    "Source shards resolve to different target tables.");
        }
        return Identifier.create(database, target);
    }

    private Schema buildPaimonSchema(JdbcTableInfo tableInfo, Identifier identifier) {
        return CdcActionCommonUtils.buildPaimonSchema(
                identifier.getFullName(),
                partitionKeys,
                primaryKeys,
                computedColumns,
                tableConfig(tableInfo.identifiers().get(0).getObjectName()),
                tableInfo.schema(),
                metadataConverters,
                caseSensitive,
                false,
                true,
                this.syncPKeysFromSourceSchema);
    }
}
