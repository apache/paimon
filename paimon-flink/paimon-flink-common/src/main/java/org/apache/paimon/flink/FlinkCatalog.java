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

package org.apache.paimon.flink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.TableType;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Database;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.PropertyChange;
import org.apache.paimon.flink.function.BuiltInFunctions;
import org.apache.paimon.flink.function.CatalogAwareFunction;
import org.apache.paimon.flink.lakestream.LakeStreamTableFactory;
import org.apache.paimon.flink.lakestream.LakeStreamUtils;
import org.apache.paimon.flink.procedure.ProcedureUtil;
import org.apache.paimon.flink.utils.FlinkCatalogPropertiesUtil;
import org.apache.paimon.flink.utils.FlinkDescriptorProperties;
import org.apache.paimon.flink.utils.MaterializedTableUtils;
import org.apache.paimon.function.FunctionChange;
import org.apache.paimon.function.FunctionDefinition;
import org.apache.paimon.function.FunctionImpl;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.NestedSchemaUtils;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.source.DataTableScan;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewImpl;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogDatabase;
import org.apache.flink.table.catalog.CatalogDatabaseImpl;
import org.apache.flink.table.catalog.CatalogFunction;
import org.apache.flink.table.catalog.CatalogFunctionImpl;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogPartition;
import org.apache.flink.table.catalog.CatalogPartitionImpl;
import org.apache.flink.table.catalog.CatalogPartitionSpec;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.CatalogView;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.FunctionLanguage;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogBaseTable;
import org.apache.flink.table.catalog.ResolvedCatalogView;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.catalog.TableChange.AddColumn;
import org.apache.flink.table.catalog.TableChange.AddWatermark;
import org.apache.flink.table.catalog.TableChange.After;
import org.apache.flink.table.catalog.TableChange.ColumnPosition;
import org.apache.flink.table.catalog.TableChange.DropColumn;
import org.apache.flink.table.catalog.TableChange.DropWatermark;
import org.apache.flink.table.catalog.TableChange.First;
import org.apache.flink.table.catalog.TableChange.MaterializedTableChange;
import org.apache.flink.table.catalog.TableChange.ModifyColumnComment;
import org.apache.flink.table.catalog.TableChange.ModifyColumnName;
import org.apache.flink.table.catalog.TableChange.ModifyColumnPosition;
import org.apache.flink.table.catalog.TableChange.ModifyPhysicalColumnType;
import org.apache.flink.table.catalog.TableChange.ModifyRefreshHandler;
import org.apache.flink.table.catalog.TableChange.ModifyRefreshStatus;
import org.apache.flink.table.catalog.TableChange.ModifyWatermark;
import org.apache.flink.table.catalog.TableChange.ResetOption;
import org.apache.flink.table.catalog.TableChange.SetOption;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.catalog.WatermarkSpec;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotEmptyException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.FunctionAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.FunctionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionAlreadyExistsException;
import org.apache.flink.table.catalog.exceptions.PartitionNotExistException;
import org.apache.flink.table.catalog.exceptions.ProcedureNotExistException;
import org.apache.flink.table.catalog.exceptions.TableAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotPartitionedException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.expressions.Expression;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.FunctionDefinitionFactory;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.functions.UserDefinedFunctionHelper;
import org.apache.flink.table.procedures.Procedure;
import org.apache.flink.table.resource.ResourceType;
import org.apache.flink.table.resource.ResourceUri;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.table.factories.FactoryUtil.CONNECTOR;
import static org.apache.flink.table.types.utils.TypeConversions.fromLogicalToDataType;
import static org.apache.flink.table.utils.EncodingUtils.decodeBase64ToBytes;
import static org.apache.flink.table.utils.EncodingUtils.encodeBytesToBase64;
import static org.apache.paimon.CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY;
import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.catalog.Catalog.COMMENT_PROP;
import static org.apache.paimon.catalog.Catalog.LAST_UPDATE_TIME_PROP;
import static org.apache.paimon.catalog.Catalog.NUM_FILES_PROP;
import static org.apache.paimon.catalog.Catalog.NUM_ROWS_PROP;
import static org.apache.paimon.catalog.Catalog.SYSTEM_DATABASE_NAME;
import static org.apache.paimon.catalog.Catalog.TOTAL_SIZE_PROP;
import static org.apache.paimon.flink.FlinkCatalogOptions.DISABLE_CREATE_TABLE_IN_DEFAULT_DB;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_INTERVAL_FRESHNESS;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_ORIGINAL_QUERY;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_REFRESH_HANDLER_BYTES;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_REFRESH_HANDLER_DESCRIPTION;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_REFRESH_MODE;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_REFRESH_STATUS;
import static org.apache.paimon.flink.LogicalTypeConversion.toBlobType;
import static org.apache.paimon.flink.LogicalTypeConversion.toDataType;
import static org.apache.paimon.flink.LogicalTypeConversion.toLogicalType;
import static org.apache.paimon.flink.LogicalTypeConversion.toVectorType;
import static org.apache.paimon.flink.utils.FlinkCatalogPropertiesUtil.SCHEMA;
import static org.apache.paimon.flink.utils.FlinkCatalogPropertiesUtil.compoundKey;
import static org.apache.paimon.flink.utils.FlinkCatalogPropertiesUtil.deserializeNonPhysicalColumn;
import static org.apache.paimon.flink.utils.FlinkCatalogPropertiesUtil.deserializeWatermarkSpec;
import static org.apache.paimon.flink.utils.FlinkCatalogPropertiesUtil.serializeNewWatermarkSpec;
import static org.apache.paimon.flink.utils.FlinkDescriptorProperties.COMMENT;
import static org.apache.paimon.flink.utils.FlinkDescriptorProperties.NAME;
import static org.apache.paimon.flink.utils.FlinkDescriptorProperties.WATERMARK;
import static org.apache.paimon.flink.utils.FlinkDescriptorProperties.WATERMARK_ROWTIME;
import static org.apache.paimon.flink.utils.FlinkDescriptorProperties.WATERMARK_STRATEGY_DATA_TYPE;
import static org.apache.paimon.flink.utils.FlinkDescriptorProperties.WATERMARK_STRATEGY_EXPR;
import static org.apache.paimon.flink.utils.TableStatsUtil.createTableColumnStats;
import static org.apache.paimon.flink.utils.TableStatsUtil.createTableStats;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Catalog for paimon. */
public class FlinkCatalog extends AbstractCatalog {

    public static final String DIALECT = "flink";
    public static final String FUNCTION_DEFINITION_NAME = "flink";

    private static final Logger LOG = LoggerFactory.getLogger(FlinkCatalog.class);

    private final Catalog catalog;
    private final String name;
    private final Options options;

    private final boolean disableCreateTableInDefaultDatabase;

    /** The Flink configuration of the {@code CREATE CATALOG} statement. */
    private final ReadableConfig flinkConfiguration;

    /** The class loader Flink supplied for this catalog. */
    private final ClassLoader userClassLoader;

    /** The cached Lakestream Store catalog, {@code null} until first use. */
    @Nullable private volatile org.apache.flink.table.catalog.Catalog lakeStreamStoreCatalog;

    public FlinkCatalog(Catalog catalog, String name, String defaultDatabase, Options options) {
        this(
                catalog,
                name,
                defaultDatabase,
                options,
                new Configuration(),
                Thread.currentThread().getContextClassLoader());
    }

    public FlinkCatalog(
            Catalog catalog,
            String name,
            String defaultDatabase,
            Options options,
            ReadableConfig flinkConfiguration,
            ClassLoader userClassLoader) {
        super(name, defaultDatabase);
        LOG.info("Creating Flink catalog: metastore={}", options.get(CatalogOptions.METASTORE));
        this.catalog = catalog;
        this.name = name;
        this.options = new Options(options.toMap());
        this.disableCreateTableInDefaultDatabase = options.get(DISABLE_CREATE_TABLE_IN_DEFAULT_DB);
        this.flinkConfiguration = flinkConfiguration;
        this.userClassLoader = userClassLoader;
        if (!disableCreateTableInDefaultDatabase) {
            try {
                getDatabase(defaultDatabase);
            } catch (DatabaseNotExistException e) {
                try {
                    catalog.createDatabase(defaultDatabase, true);
                } catch (Catalog.DatabaseAlreadyExistException ignore) {
                }
            }
        }
    }

    public Catalog catalog() {
        return catalog;
    }

    @Override
    public Optional<Factory> getFactory() {
        if (lakeStreamStoreConfigured()) {
            return Optional.of(new FlinkTableFactory(this, new LakeStreamTableFactory(this)));
        }
        return Optional.of(new FlinkTableFactory(this));
    }

    @Override
    public Optional<FunctionDefinitionFactory> getFunctionDefinitionFactory() {
        return Optional.of(
                new CatalogAwareFunctionDefinitionFactory(name, getDefaultDatabase(), options));
    }

    private static class CatalogAwareFunctionDefinitionFactory
            implements FunctionDefinitionFactory {

        private final String catalogName;
        private final String defaultDatabase;
        private final Options catalogOptions;

        private CatalogAwareFunctionDefinitionFactory(
                String catalogName, String defaultDatabase, Options catalogOptions) {
            this.catalogName = catalogName;
            this.defaultDatabase = defaultDatabase;
            this.catalogOptions = new Options(catalogOptions.toMap());
        }

        @SuppressWarnings("deprecation")
        public org.apache.flink.table.functions.FunctionDefinition createFunctionDefinition(
                String functionName, CatalogFunction catalogFunction) {
            return createFunctionDefinition(functionName, catalogFunction, null);
        }

        @Override
        public org.apache.flink.table.functions.FunctionDefinition createFunctionDefinition(
                String functionName,
                CatalogFunction catalogFunction,
                FunctionDefinitionFactory.Context context) {
            ClassLoader classLoader =
                    context == null
                            ? Thread.currentThread().getContextClassLoader()
                            : context.getClassLoader();
            // the built-in functions are bundled in Paimon connector
            if (BuiltInFunctions.FUNCTIONS.containsKey(functionName)) {
                classLoader = FlinkCatalog.class.getClassLoader();
            }
            UserDefinedFunction function =
                    UserDefinedFunctionHelper.instantiateFunction(
                            classLoader, new Configuration(), functionName, catalogFunction);
            if (function instanceof CatalogAwareFunction) {
                ((CatalogAwareFunction) function)
                        .setCatalogContext(catalogName, defaultDatabase, catalogOptions);
            }
            return function;
        }
    }

    @Override
    public List<String> listDatabases() throws CatalogException {
        return catalog.listDatabases();
    }

    @Override
    public boolean databaseExists(String databaseName) throws CatalogException {
        try {
            catalog.getDatabase(databaseName);
            return true;
        } catch (Catalog.DatabaseNotExistException e) {
            return false;
        }
    }

    @Override
    public CatalogDatabase getDatabase(String databaseName)
            throws CatalogException, DatabaseNotExistException {
        if (databaseExists(databaseName)) {
            return new CatalogDatabaseImpl(Collections.emptyMap(), null);
        }
        throw new DatabaseNotExistException(getName(), databaseName);
    }

    @Override
    public void createDatabase(String name, CatalogDatabase database, boolean ignoreIfExists)
            throws DatabaseAlreadyExistException, CatalogException {
        Map<String, String> properties;
        if (database != null) {
            properties = new HashMap<>(database.getProperties());
            Optional<String> description = database.getDescription();
            if (description.isPresent() && !description.get().isEmpty()) {
                properties.put(COMMENT_PROP, description.get());
            }
        } else {
            properties = Collections.emptyMap();
        }

        try {
            catalog.createDatabase(name, ignoreIfExists, properties);
        } catch (Catalog.DatabaseAlreadyExistException e) {
            throw new DatabaseAlreadyExistException(getName(), e.database());
        }
    }

    @Override
    public void dropDatabase(String name, boolean ignoreIfNotExists, boolean cascade)
            throws DatabaseNotEmptyException, DatabaseNotExistException, CatalogException {
        try {
            catalog.dropDatabase(name, ignoreIfNotExists, cascade);
        } catch (Catalog.DatabaseNotEmptyException e) {
            throw new DatabaseNotEmptyException(getName(), e.database());
        } catch (Catalog.DatabaseNotExistException e) {
            throw new DatabaseNotExistException(getName(), e.database());
        }
    }

    @Override
    public List<String> listTables(String databaseName)
            throws DatabaseNotExistException, CatalogException {
        try {
            List<String> tablesAndViews = new ArrayList<>();
            tablesAndViews.addAll(catalog.listViews(databaseName));
            tablesAndViews.addAll(catalog.listTables(databaseName));
            return tablesAndViews;
        } catch (Catalog.DatabaseNotExistException e) {
            throw new DatabaseNotExistException(getName(), e.database());
        }
    }

    @Override
    public CatalogBaseTable getTable(ObjectPath tablePath)
            throws TableNotExistException, CatalogException {
        return getTable(tablePath, null);
    }

    /**
     * Do not annotate with <code>@override</code> here to maintain compatibility with Flink 1.17-.
     */
    public CatalogBaseTable getTable(ObjectPath tablePath, long timestamp)
            throws TableNotExistException, CatalogException {
        return getTable(tablePath, Long.valueOf(timestamp));
    }

    private CatalogBaseTable getTable(ObjectPath tablePath, @Nullable Long timestamp)
            throws TableNotExistException {
        if (LakeStreamUtils.isRealTimeTable(tablePath)) {
            Optional<CatalogBaseTable> view = getView(tablePath, timestamp);
            return view.isPresent() ? view.get() : getLakeStreamRealTimeTable(tablePath, timestamp);
        }
        Table table;
        try {
            table = loadTable(tablePath);
        } catch (Catalog.TableNotExistException e) {
            Optional<CatalogBaseTable> view = getView(tablePath, timestamp);
            if (view.isPresent()) {
                return view.get();
            }

            throw new TableNotExistException(getName(), tablePath);
        }

        if (table instanceof FormatTable) {
            if (timestamp != null) {
                throw new UnsupportedOperationException(
                        String.format(
                                "Format table %s cannot support as of timestamp.", tablePath));
            }
            return new FormatCatalogTable((FormatTable) table);
        }

        if (timestamp != null) {
            Options options = new Options();
            options.set(CoreOptions.SCAN_TIMESTAMP_MILLIS, timestamp);
            table = table.copy(options.toMap());
        }

        if (table instanceof FileStoreTable) {
            return toCatalogTable(table);
        } else {
            return new SystemCatalogTable(table);
        }
    }

    /**
     * Flink decides from the stored refresh status and refresh handler what it does with the
     * refresh job, and another catalog object can have changed them. So on Flink 2.3 and later a
     * materialized table is not taken from the cache of the catalog.
     */
    private Table loadTable(ObjectPath tablePath) throws Catalog.TableNotExistException {
        Identifier identifier = toIdentifier(tablePath);
        Table table = catalog.getTable(identifier);
        if (MaterializedTableUtils.supportsCreateOrAlter() && isMaterializedTable(table)) {
            catalog.invalidateTable(identifier);
            table = catalog.getTable(identifier);
        }
        return table;
    }

    private static boolean isMaterializedTable(Table table) {
        return TableType.MATERIALIZED_TABLE
                .toString()
                .equals(table.options().get(CoreOptions.TYPE.key()));
    }

    private Optional<CatalogBaseTable> getView(ObjectPath tablePath, @Nullable Long timestamp) {
        View view;
        try {
            view = catalog.getView(toIdentifier(tablePath));
        } catch (Catalog.ViewNotExistException e) {
            return Optional.empty();
        }

        if (timestamp != null) {
            throw new UnsupportedOperationException(
                    String.format("View %s does not support time travel.", tablePath));
        }

        org.apache.flink.table.api.Schema schema =
                org.apache.flink.table.api.Schema.newBuilder()
                        .fromRowDataType(fromLogicalToDataType(toLogicalType(view.rowType())))
                        .build();
        String query = view.query(DIALECT);
        return Optional.of(
                CatalogView.of(schema, view.comment().orElse(null), query, query, view.options()));
    }

    @Override
    public boolean tableExists(ObjectPath tablePath) throws CatalogException {
        Identifier identifier = toIdentifier(tablePath);
        try {
            catalog.getTable(identifier);
            return true;
        } catch (Catalog.TableNotExistException e) {
            try {
                catalog.getView(identifier);
                return true;
            } catch (Catalog.ViewNotExistException ex) {
                return false;
            }
        }
    }

    @Override
    public void dropTable(ObjectPath tablePath, boolean ignoreIfNotExists)
            throws TableNotExistException, CatalogException {
        Identifier identifier = toIdentifier(tablePath);
        try {
            catalog.getView(identifier);
            try {
                catalog.dropView(identifier, ignoreIfNotExists);
                return;
            } catch (Catalog.ViewNotExistException e) {
                throw new RuntimeException("Unexpected exception.", e);
            }
        } catch (Catalog.ViewNotExistException ignored) {
        }

        try {
            catalog.dropTable(toIdentifier(tablePath), ignoreIfNotExists);
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException(getName(), tablePath);
        }
    }

    @Override
    public void createTable(ObjectPath tablePath, CatalogBaseTable table, boolean ignoreIfExists)
            throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
        if (Objects.equals(getDefaultDatabase(), tablePath.getDatabaseName())
                && disableCreateTableInDefaultDatabase) {
            throw new UnsupportedOperationException(
                    "Creating table in default database is disabled, please specify a database name.");
        }

        if (table instanceof CatalogView) {
            createView(tablePath, (ResolvedCatalogView) table, ignoreIfExists);
            return;
        }

        // the returned value of "table.getOptions" may be unmodifiable (for example from
        // TableDescriptor)
        Map<String, String> options = new HashMap<>(table.getOptions());
        if (table instanceof CatalogMaterializedTable) {
            fillOptionsForMaterializedTable((CatalogMaterializedTable) table, options);
        }
        Schema paimonSchema = buildPaimonSchema(table, options);

        try {
            catalog.createTable(toIdentifier(tablePath), paimonSchema, ignoreIfExists);
        } catch (Catalog.TableAlreadyExistException e) {
            throw new TableAlreadyExistException(getName(), tablePath);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new DatabaseNotExistException(getName(), e.database());
        }
    }

    private void createView(ObjectPath tablePath, ResolvedCatalogView table, boolean ignoreIfExists)
            throws TableAlreadyExistException, DatabaseNotExistException {
        Identifier identifier = toIdentifier(tablePath);
        org.apache.paimon.types.RowType.Builder builder = org.apache.paimon.types.RowType.builder();
        table.getResolvedSchema()
                .getColumns()
                .forEach(
                        column ->
                                builder.field(
                                        column.getName(),
                                        toDataType(column.getDataType().getLogicalType()),
                                        column.getComment().orElse(null)));
        String query = table.getOriginalQuery();
        View view =
                new ViewImpl(
                        identifier,
                        builder.build().getFields(),
                        query,
                        Collections.singletonMap(DIALECT, query),
                        table.getComment(),
                        table.getOptions());
        try {
            catalog.createView(identifier, view, ignoreIfExists);
        } catch (Catalog.ViewAlreadyExistException e) {
            throw new TableAlreadyExistException(getName(), tablePath);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new DatabaseNotExistException(getName(), tablePath.getDatabaseName());
        }
    }

    private static void fillOptionsForMaterializedTable(
            CatalogMaterializedTable mt, Map<String, String> options) {
        Options mtOptions = new Options();
        mtOptions.set(CoreOptions.TYPE, TableType.MATERIALIZED_TABLE);
        mtOptions.set(MATERIALIZED_TABLE_DEFINITION_QUERY, mt.getDefinitionQuery());
        String originalQuery = MaterializedTableUtils.originalQuery(mt);
        if (originalQuery != null) {
            mtOptions.set(MATERIALIZED_TABLE_ORIGINAL_QUERY, originalQuery);
        }
        mtOptions.set(
                MATERIALIZED_TABLE_INTERVAL_FRESHNESS, mt.getDefinitionFreshness().getInterval());
        mtOptions.set(
                MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT,
                FlinkMaterializedTableOptions.TimeUnit.valueOf(
                        MaterializedTableUtils.freshnessTimeUnit(mt.getDefinitionFreshness())));
        mtOptions.set(MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE, mt.getLogicalRefreshMode());
        mtOptions.set(MATERIALIZED_TABLE_REFRESH_MODE, mt.getRefreshMode());
        mtOptions.set(MATERIALIZED_TABLE_REFRESH_STATUS, mt.getRefreshStatus());
        mt.getRefreshHandlerDescription()
                .ifPresent(
                        desc ->
                                mtOptions.set(
                                        MATERIALIZED_TABLE_REFRESH_HANDLER_DESCRIPTION, desc));
        byte[] serializedRefreshHandler = mt.getSerializedRefreshHandler();
        if (serializedRefreshHandler != null) {
            mtOptions.set(
                    MATERIALIZED_TABLE_REFRESH_HANDLER_BYTES,
                    encodeBytesToBase64(serializedRefreshHandler));
        }
        options.putAll(mtOptions.toMap());
    }

    protected Schema buildPaimonSchema(CatalogBaseTable catalogTable, Map<String, String> options) {
        String connector = options.get(CONNECTOR.key());
        options.remove(CONNECTOR.key());
        if (!StringUtils.isNullOrWhitespaceOnly(connector)
                && !FlinkCatalogFactory.IDENTIFIER.equals(connector)) {
            throw new CatalogException(
                    "Paimon Catalog only supports paimon tables,"
                            + " but you specify  'connector'= '"
                            + connector
                            + "' when using Paimon Catalog\n"
                            + " You can create TEMPORARY table instead if you want to create the table of other connector.");
        }

        if (catalogTable instanceof CatalogTable) {
            return fromCatalogTable(((CatalogTable) catalogTable).copy(options));
        }
        return fromCatalogTable(((CatalogMaterializedTable) catalogTable).copy(options));
    }

    private List<SchemaChange> toSchemaChange(
            TableChange change,
            Map<String, Integer> oldTableNonPhysicalColumnIndex,
            @Nullable String primaryKeyConstraintName,
            boolean queryStatement,
            Table table,
            CatalogBaseTable newTable) {
        List<SchemaChange> schemaChanges = new ArrayList<>();
        if (queryStatement) {
            // CREATE OR ALTER MATERIALIZED TABLE or ALTER MATERIALIZED TABLE ... AS. The table
            // takes the query of the statement. Every other change of the statement has to leave
            // the table as it is, otherwise the statement is refused and nothing is stored.
            if (handleDefinitionQueryChange(change, schemaChanges)
                    || (change instanceof MaterializedTableChange
                            && handleMaterializedTableChange(change, schemaChanges))
                    || changesNothing(change, table, newTable)) {
                return schemaChanges;
            }
            throw new UnsupportedOperationException(
                    "Change is not supported: " + change.getClass());
        }
        if (change instanceof AddColumn) {
            if (((AddColumn) change).getColumn().isPhysical()) {
                AddColumn add = (AddColumn) change;
                String comment = add.getColumn().getComment().orElse(null);
                SchemaChange.Move move = getMove(add.getPosition(), add.getColumn().getName());
                schemaChanges.add(
                        SchemaChange.addColumn(
                                add.getColumn().getName(),
                                LogicalTypeConversion.toDataType(
                                        add.getColumn().getDataType().getLogicalType()),
                                comment,
                                move));
            }
            return schemaChanges;
        } else if (change instanceof AddWatermark) {
            AddWatermark add = (AddWatermark) change;
            setWatermarkOptions(add.getWatermark(), schemaChanges);
            return schemaChanges;
        } else if (change instanceof DropColumn) {
            if (!oldTableNonPhysicalColumnIndex.containsKey(
                    ((DropColumn) change).getColumnName())) {
                DropColumn drop = (DropColumn) change;
                schemaChanges.add(SchemaChange.dropColumn(drop.getColumnName()));
            }
            return schemaChanges;
        } else if (change instanceof DropWatermark) {
            String watermarkPrefix = compoundKey(SCHEMA, WATERMARK, 0);
            schemaChanges.add(
                    SchemaChange.removeOption(compoundKey(watermarkPrefix, WATERMARK_ROWTIME)));
            schemaChanges.add(
                    SchemaChange.removeOption(
                            compoundKey(watermarkPrefix, WATERMARK_STRATEGY_EXPR)));
            schemaChanges.add(
                    SchemaChange.removeOption(
                            compoundKey(watermarkPrefix, WATERMARK_STRATEGY_DATA_TYPE)));
            return schemaChanges;
        } else if (change instanceof ModifyColumnName) {
            if (!oldTableNonPhysicalColumnIndex.containsKey(
                    ((ModifyColumnName) change).getOldColumnName())) {
                ModifyColumnName modify = (ModifyColumnName) change;
                schemaChanges.add(
                        SchemaChange.renameColumn(
                                modify.getOldColumnName(), modify.getNewColumnName()));
            }
            return schemaChanges;
        } else if (change instanceof ModifyPhysicalColumnType) {
            if (!oldTableNonPhysicalColumnIndex.containsKey(
                    ((ModifyPhysicalColumnType) change).getOldColumn().getName())) {
                ModifyPhysicalColumnType modify = (ModifyPhysicalColumnType) change;
                generateNestedColumnUpdates(
                        Collections.singletonList(modify.getOldColumn().getName()),
                        LogicalTypeConversion.toDataType(
                                modify.getOldColumn().getDataType().getLogicalType()),
                        LogicalTypeConversion.toDataType(modify.getNewType().getLogicalType()),
                        schemaChanges);
            }
            return schemaChanges;
        } else if (change instanceof ModifyColumnPosition) {
            if (!oldTableNonPhysicalColumnIndex.containsKey(
                    ((ModifyColumnPosition) change).getOldColumn().getName())) {
                ModifyColumnPosition modify = (ModifyColumnPosition) change;
                SchemaChange.Move move =
                        getMove(modify.getNewPosition(), modify.getNewColumn().getName());
                schemaChanges.add(SchemaChange.updateColumnPosition(move));
            }
            return schemaChanges;
        } else if (change instanceof TableChange.ModifyColumnComment) {
            if (!oldTableNonPhysicalColumnIndex.containsKey(
                    ((ModifyColumnComment) change).getOldColumn().getName())) {
                ModifyColumnComment modify = (ModifyColumnComment) change;
                schemaChanges.add(
                        SchemaChange.updateColumnComment(
                                modify.getNewColumn().getName(), modify.getNewComment()));
            }
            return schemaChanges;
        } else if (change instanceof ModifyWatermark) {
            ModifyWatermark modify = (ModifyWatermark) change;
            setWatermarkOptions(modify.getNewWatermark(), schemaChanges);
            return schemaChanges;
        } else if (change instanceof SetOption) {
            SetOption setOption = (SetOption) change;
            String key = setOption.getKey();
            String value = setOption.getValue();

            SchemaManager.checkAlterTablePath(key);

            if (COMMENT_PROP.equals(key)) {
                schemaChanges.add(SchemaChange.updateComment(value));
            } else {
                schemaChanges.add(SchemaChange.setOption(key, value));
            }
            return schemaChanges;
        } else if (change instanceof ResetOption) {
            ResetOption resetOption = (ResetOption) change;
            String key = resetOption.getKey();
            if (COMMENT_PROP.equals(key)) {
                schemaChanges.add(SchemaChange.updateComment(null));
            } else {
                schemaChanges.add(SchemaChange.removeOption(resetOption.getKey()));
            }
            return schemaChanges;
        } else if (change instanceof TableChange.ModifyColumn) {
            // let non-physical column handle by option
            if (oldTableNonPhysicalColumnIndex.containsKey(
                            ((TableChange.ModifyColumn) change).getOldColumn().getName())
                    && !(((TableChange.ModifyColumn) change).getNewColumn()
                            instanceof Column.PhysicalColumn)) {
                return schemaChanges;
            } else {
                throw new UnsupportedOperationException(
                        "Change is not supported: " + change.getClass());
            }
        } else if (change instanceof MaterializedTableChange
                && handleMaterializedTableChange(change, schemaChanges)) {
            return schemaChanges;
        } else if (change instanceof TableChange.DropConstraint) {
            TableChange.DropConstraint dropConstraint = (TableChange.DropConstraint) change;
            if (primaryKeyConstraintName == null
                    || !primaryKeyConstraintName.equals(dropConstraint.getConstraintName())) {
                throw new UnsupportedOperationException(
                        "Only dropping primary key constraint is supported.");
            }
            schemaChanges.add(SchemaChange.dropPrimaryKey());
            return schemaChanges;
        }
        throw new UnsupportedOperationException("Change is not supported: " + change.getClass());
    }

    private void generateNestedColumnUpdates(
            List<String> fieldNames,
            org.apache.paimon.types.DataType oldType,
            org.apache.paimon.types.DataType newType,
            List<SchemaChange> schemaChanges) {
        NestedSchemaUtils.generateNestedColumnUpdates(fieldNames, oldType, newType, schemaChanges);
    }

    /**
     * Try handle change related to materialized table.
     *
     * @return true, if change can be identified as {@link MaterializedTableChange} and is handled
     *     properly. Otherwise, false.
     */
    protected boolean handleMaterializedTableChange(
            TableChange change, List<SchemaChange> schemaChanges) {
        if (change instanceof ModifyRefreshStatus) {
            ModifyRefreshStatus modifyRefreshStatus = (ModifyRefreshStatus) change;
            CatalogMaterializedTable.RefreshStatus newRefreshStatus =
                    modifyRefreshStatus.getRefreshStatus();
            schemaChanges.add(
                    SchemaChange.setOption(
                            MATERIALIZED_TABLE_REFRESH_STATUS.key(), newRefreshStatus.name()));
            return true;
        } else if (change instanceof ModifyRefreshHandler) {
            ModifyRefreshHandler modifyRefreshHandler = (ModifyRefreshHandler) change;
            String newHandlerDesc = modifyRefreshHandler.getRefreshHandlerDesc();
            byte[] newHandlerBytes = modifyRefreshHandler.getRefreshHandlerBytes();
            schemaChanges.add(
                    SchemaChange.setOption(
                            MATERIALIZED_TABLE_REFRESH_HANDLER_DESCRIPTION.key(), newHandlerDesc));
            schemaChanges.add(
                    SchemaChange.setOption(
                            MATERIALIZED_TABLE_REFRESH_HANDLER_BYTES.key(),
                            encodeBytesToBase64(newHandlerBytes)));
            return true;
        }
        return false;
    }

    /**
     * Since Flink 2.3 a query change carries the original query next to the definition query.
     * CREATE OR ALTER MATERIALIZED TABLE sends one whenever a query of the statement differs in
     * text from the stored one, and ALTER MATERIALIZED TABLE ... AS sends one always. The text that
     * Flink derives from a query depends on the Flink version, on the kind of statement and on the
     * name of the catalog, so the texts are not compared here. The table takes both queries of the
     * change.
     *
     * @return true, if the change is handled. Otherwise, false.
     */
    private boolean handleDefinitionQueryChange(
            TableChange change, List<SchemaChange> schemaChanges) {
        String newDefinitionQuery = MaterializedTableUtils.definitionQuery(change);
        String newOriginalQuery = MaterializedTableUtils.originalQuery(change);
        if (newDefinitionQuery == null || newOriginalQuery == null) {
            return false;
        }
        schemaChanges.add(
                SchemaChange.setOption(
                        MATERIALIZED_TABLE_DEFINITION_QUERY.key(), newDefinitionQuery));
        schemaChanges.add(
                SchemaChange.setOption(MATERIALIZED_TABLE_ORIGINAL_QUERY.key(), newOriginalQuery));
        return true;
    }

    /**
     * Whether a change of a CREATE OR ALTER MATERIALIZED TABLE statement leaves the stored table as
     * it is. Flink 2.3 sends such changes also when the statement is the one that created the
     * table, because it does not get everything from the catalog that Paimon stores.
     */
    private static boolean changesNothing(
            TableChange change, Table table, CatalogBaseTable newTable) {
        if (change instanceof ResetOption) {
            // Flink resets every option that the statement does not declare. Paimon also returns
            // options that no statement declared, such as path, type and the table defaults of the
            // catalog. So a reset is ignored, and an option removed from the statement stays.
            return true;
        } else if (change instanceof SetOption) {
            String key = ((SetOption) change).getKey();
            String value = ((SetOption) change).getValue();
            if (CoreOptions.PRIMARY_KEY.key().equals(key)
                    || CoreOptions.PARTITION.key().equals(key)) {
                // Paimon stores these two as the keys of the table and not as options
                return SchemaManager.isUnchangedNormalizedKey(
                        key, null, value, table.primaryKeys(), table.partitionKeys());
            } else if (CONNECTOR.key().equals(key)) {
                // Paimon does not store the connector
                return FlinkCatalogFactory.IDENTIFIER.equals(value);
            }
            return Objects.equals(value, table.options().get(key));
        } else if (change instanceof TableChange.ModifyColumnComment) {
            // Paimon does not get the column comments of a materialized table from Flink when the
            // table is created, and returns none. So Flink sends the comments of the statement
            // every time, and they are not stored here either.
            return true;
        } else if (change instanceof TableChange.ModifyUniqueConstraint) {
            // Paimon does not store the name of the primary key constraint
            return ((TableChange.ModifyUniqueConstraint) change)
                    .getNewConstraint()
                    .getColumns()
                    .equals(table.primaryKeys());
        } else if (change instanceof TableChange.DropConstraint) {
            // The statement declares its key as the option primary-key and not as a constraint.
            // The option is checked above, it names the stored key.
            return newTable.getOptions().containsKey(CoreOptions.PRIMARY_KEY.key());
        }
        // Paimon does not store a distribution
        return change instanceof TableChange.AddDistribution;
    }

    /**
     * When the refresh job of a changed query fails to start, Flink 2.3 calls the catalog with the
     * suspended table as it was and without changes, and starts the old job again. A query change
     * stores nothing but the two queries, so these two are put back. A table of an older Flink
     * version has no original query and Flink gets its definition query as one, so that table has
     * none again. A table of Flink 2.3 whose two queries have the same text loses its stored
     * original query here as well: the stored table already has the new queries, so the two cases
     * cannot be told apart. Flink still gets the same text.
     */
    private static void restoreQueries(
            CatalogMaterializedTable storedTable,
            CatalogMaterializedTable suspendedTable,
            List<SchemaChange> schemaChanges) {
        String definitionQuery = suspendedTable.getDefinitionQuery();
        String originalQuery = MaterializedTableUtils.originalQuery(suspendedTable);
        boolean suspended =
                storedTable.getRefreshMode() == CatalogMaterializedTable.RefreshMode.CONTINUOUS
                        && storedTable.getRefreshStatus()
                                == CatalogMaterializedTable.RefreshStatus.SUSPENDED;
        boolean sameQueries =
                definitionQuery.equals(storedTable.getDefinitionQuery())
                        && Objects.equals(
                                originalQuery, MaterializedTableUtils.originalQuery(storedTable));
        if (!suspended || sameQueries) {
            return;
        }
        schemaChanges.add(
                SchemaChange.setOption(MATERIALIZED_TABLE_DEFINITION_QUERY.key(), definitionQuery));
        schemaChanges.add(
                definitionQuery.equals(originalQuery)
                        ? SchemaChange.removeOption(MATERIALIZED_TABLE_ORIGINAL_QUERY.key())
                        : SchemaChange.setOption(
                                MATERIALIZED_TABLE_ORIGINAL_QUERY.key(), originalQuery));
    }

    @Override
    public void alterTable(
            ObjectPath tablePath, CatalogBaseTable newTable, boolean ignoreIfNotExists)
            throws TableNotExistException, CatalogException {
        if (ignoreIfNotExists && !tableExists(tablePath)) {
            return;
        }

        CatalogBaseTable table = getTable(tablePath);

        // Currently, Flink SQL only support altering table properties.
        validateAlterTable(table, newTable);

        List<SchemaChange> changes = new ArrayList<>();
        Map<String, String> oldProperties = table.getOptions();
        for (Map.Entry<String, String> entry : newTable.getOptions().entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();

            if (Objects.equals(value, oldProperties.get(key))) {
                continue;
            }

            if (PATH.key().equalsIgnoreCase(key)) {
                throw new IllegalArgumentException("Illegal table path in table options: " + value);
            }

            changes.add(SchemaChange.setOption(key, value));
        }

        oldProperties
                .keySet()
                .forEach(
                        k -> {
                            if (!newTable.getOptions().containsKey(k)) {
                                changes.add(SchemaChange.removeOption(k));
                            }
                        });

        try {
            catalog.alterTable(toIdentifier(tablePath), changes, ignoreIfNotExists);
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException(getName(), tablePath);
        } catch (Catalog.ColumnAlreadyExistException | Catalog.ColumnNotExistException e) {
            throw new CatalogException(e);
        }
    }

    @Override
    public void alterTable(
            ObjectPath tablePath,
            CatalogBaseTable newTable,
            List<TableChange> tableChanges,
            boolean ignoreIfNotExists)
            throws TableNotExistException, CatalogException {
        if (ignoreIfNotExists && !tableExists(tablePath)) {
            return;
        }

        Table table;
        try {
            table = loadTable(tablePath);
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException(getName(), tablePath);
        }

        checkArgument(
                table instanceof FileStoreTable,
                "Only support alter data table, but is: " + table.getClass());
        CatalogBaseTable oldCatalogTable = toCatalogTable(table);
        validateAlterTable(oldCatalogTable, newTable);
        // CREATE OR ALTER MATERIALIZED TABLE exists since Flink 2.3. What this method does for it
        // applies to a materialized table on these Flink versions only.
        boolean createOrAlter =
                MaterializedTableUtils.supportsCreateOrAlter()
                        && oldCatalogTable instanceof CatalogMaterializedTable;
        Map<String, Integer> oldTableNonPhysicalColumnIndex =
                FlinkCatalogPropertiesUtil.nonPhysicalColumns(
                        table.options(), table.rowType().getFieldNames());
        String primaryKeyConstraintName =
                oldCatalogTable
                        .getUnresolvedSchema()
                        .getPrimaryKey()
                        .map(pk -> pk.getConstraintName())
                        .orElse(null);

        List<SchemaChange> changes = new ArrayList<>();

        Map<String, String> schemaOptions =
                FlinkCatalogPropertiesUtil.serializeNonPhysicalNewColumns(
                        ((ResolvedCatalogBaseTable<?>) newTable).getResolvedSchema());
        table.options()
                .forEach(
                        (k, v) -> {
                            if (FlinkCatalogPropertiesUtil.isNonPhysicalColumnKey(k)) {
                                // drop non-physical column
                                if (!schemaOptions.containsKey(k)) {
                                    changes.add(SchemaChange.removeOption(k));
                                }
                            }
                        });
        schemaOptions.forEach(
                (k, v) -> {
                    // add/modify non-physical column
                    if (!table.options().containsKey(k) || !table.options().get(k).equals(v)) {
                        changes.add(SchemaChange.setOption(k, v));
                    }
                });
        if (null != tableChanges) {
            // For a materialized table only CREATE OR ALTER MATERIALIZED TABLE and ALTER
            // MATERIALIZED TABLE ... AS send a query or an option.
            boolean queryStatement =
                    createOrAlter
                            && tableChanges.stream()
                                    .anyMatch(
                                            change ->
                                                    change instanceof SetOption
                                                            || change instanceof ResetOption
                                                            || MaterializedTableUtils
                                                                            .definitionQuery(change)
                                                                    != null);
            List<SchemaChange> schemaChanges =
                    tableChanges.stream()
                            .flatMap(
                                    tableChange ->
                                            toSchemaChange(
                                                    tableChange,
                                                    oldTableNonPhysicalColumnIndex,
                                                    primaryKeyConstraintName,
                                                    queryStatement,
                                                    table,
                                                    newTable)
                                                    .stream())
                            .collect(Collectors.toList());
            changes.addAll(schemaChanges);
            if (createOrAlter && tableChanges.isEmpty()) {
                restoreQueries(
                        (CatalogMaterializedTable) oldCatalogTable,
                        (CatalogMaterializedTable) newTable,
                        changes);
            }
        }

        if (createOrAlter && changes.isEmpty()) {
            // a statement that changes nothing writes no new schema
            return;
        }

        try {
            catalog.alterTable(toIdentifier(tablePath), changes, ignoreIfNotExists);
        } catch (Catalog.TableNotExistException
                | Catalog.ColumnAlreadyExistException
                | Catalog.ColumnNotExistException e) {
            throw new CatalogException(e);
        }
    }

    private SchemaChange.Move getMove(ColumnPosition columnPosition, String fieldName) {
        SchemaChange.Move move = null;
        if (columnPosition instanceof First) {
            move = SchemaChange.Move.first(fieldName);
        } else if (columnPosition instanceof After) {
            move = SchemaChange.Move.after(fieldName, ((After) columnPosition).column());
        }
        return move;
    }

    private String getWatermarkKeyPrefix() {
        return compoundKey(SCHEMA, WATERMARK, 0);
    }

    private String getWatermarkRowTimeKey(String watermarkPrefix) {
        return compoundKey(watermarkPrefix, WATERMARK_ROWTIME);
    }

    private String getWatermarkExprKey(String watermarkPrefix) {
        return compoundKey(watermarkPrefix, WATERMARK_STRATEGY_EXPR);
    }

    private String getWatermarkExprDataTypeKey(String watermarkPrefix) {
        return compoundKey(watermarkPrefix, WATERMARK_STRATEGY_DATA_TYPE);
    }

    private void setWatermarkOptions(
            org.apache.flink.table.catalog.WatermarkSpec wms, List<SchemaChange> schemaChanges) {
        String watermarkPrefix = getWatermarkKeyPrefix();
        schemaChanges.add(
                SchemaChange.setOption(
                        getWatermarkRowTimeKey(watermarkPrefix), wms.getRowtimeAttribute()));
        schemaChanges.add(
                SchemaChange.setOption(
                        getWatermarkExprKey(watermarkPrefix),
                        wms.getWatermarkExpression().asSerializableString()));
        schemaChanges.add(
                SchemaChange.setOption(
                        getWatermarkExprDataTypeKey(watermarkPrefix),
                        wms.getWatermarkExpression()
                                .getOutputDataType()
                                .getLogicalType()
                                .asSerializableString()));
    }

    private static void validateAlterTable(CatalogBaseTable ct1, CatalogBaseTable ct2) {
        if (ct1 instanceof SystemCatalogTable) {
            throw new UnsupportedOperationException("Can't alter system table.");
        }
        boolean table1IsMaterialized = ct1 instanceof CatalogMaterializedTable;
        boolean table2IsMaterialized = ct2 instanceof CatalogMaterializedTable;
        if ((table1IsMaterialized || table2IsMaterialized)
                && !(table1IsMaterialized && table2IsMaterialized)) {
            throw new UnsupportedOperationException(
                    "Convert a non-materialized table to materialized table or vice versa is not allowed.");
        }
        // materialized table is not resolved at this time.
        if (!table1IsMaterialized) {
            org.apache.flink.table.api.Schema ts1 = ct1.getUnresolvedSchema();
            org.apache.flink.table.api.Schema ts2 = ct2.getUnresolvedSchema();
            boolean allowAlterPk = false;

            if (ts1.getPrimaryKey().isPresent() && ts2.getPrimaryKey().isPresent()) {
                allowAlterPk =
                        Objects.equals(
                                        ts1.getPrimaryKey().get().getConstraintName(),
                                        ts2.getPrimaryKey().get().getConstraintName())
                                && Objects.equals(
                                        ts1.getPrimaryKey().get().getColumnNames(),
                                        ts2.getPrimaryKey().get().getColumnNames());
            } else if (!ts1.getPrimaryKey().isPresent() && !ts2.getPrimaryKey().isPresent()) {
                allowAlterPk = true;
            } else if (ts1.getPrimaryKey().isPresent() && !ts2.getPrimaryKey().isPresent()) {
                // dropping primary key is allowed on empty tables,
                // SchemaManager will validate this
                allowAlterPk = true;
            }

            if (!allowAlterPk) {
                throw new UnsupportedOperationException(
                        "Altering primary key is not supported yet.");
            }
        }

        if (!getPartitionKeys(ct1).equals(getPartitionKeys(ct2))) {
            throw new UnsupportedOperationException(
                    "Altering partition keys is not supported yet.");
        }
    }

    private static List<String> getPartitionKeys(CatalogBaseTable table) {
        if (table instanceof CatalogTable) {
            return ((CatalogTable) table).getPartitionKeys();
        } else if (table instanceof CatalogMaterializedTable) {
            return ((CatalogMaterializedTable) table).getPartitionKeys();
        } else {
            throw new UnsupportedOperationException(
                    "Only support CatalogTable and CatalogMaterializedTable, but is: "
                            + table.getClass());
        }
    }

    @Override
    public final void open() throws CatalogException {}

    @Override
    public final void close() throws CatalogException {
        Throwable failure = null;
        try {
            catalog.close();
        } catch (Exception e) {
            failure = new CatalogException("Failed to close catalog " + catalog.toString(), e);
        }
        try {
            closeLakeStreamStoreCatalog();
        } catch (Throwable t) {
            failure = ExceptionUtils.firstOrSuppressed(t, failure);
        }
        if (failure != null) {
            ExceptionUtils.rethrow(failure);
        }
    }

    // ------------------------------------------------------------------------
    //  Lake-stream mode (PIP-39)
    // ------------------------------------------------------------------------

    /** Whether this catalog names a Lakestream Store. */
    public boolean lakeStreamStoreConfigured() {
        return lakeStreamStore() != null;
    }

    /** The configured store identifier, or {@code <unset>} when there is none. */
    public String lakeStreamStoreIdentifier() {
        String store = lakeStreamStore();
        return store == null ? "<unset>" : store;
    }

    /** The trimmed {@code lakestream.store} value, or {@code null} when it is absent or blank. */
    @Nullable
    private String lakeStreamStore() {
        String store = options.get(CatalogOptions.LAKE_STREAM_STORE);
        return StringUtils.isNullOrWhitespaceOnly(store) ? null : store.trim();
    }

    /**
     * Lazily discovers, creates, opens and caches the Lakestream Store catalog. Lazy so that an
     * unreachable or absent store does not stop this catalog from resolving table metadata.
     */
    public synchronized org.apache.flink.table.catalog.Catalog getOrCreateLakeStreamStoreCatalog() {
        org.apache.flink.table.catalog.Catalog cached = lakeStreamStoreCatalog;
        if (cached != null) {
            return cached;
        }

        String identifier = lakeStreamStore();
        if (identifier == null) {
            throw new CatalogException(
                    String.format(
                            "Lake-stream mode requires the catalog option '%s' to name the "
                                    + "Lakestream Store implementation (e.g. '%s' = 'fluss'), but "
                                    + "catalog '%s' does not set it to a store identifier.",
                            CatalogOptions.LAKE_STREAM_STORE.key(),
                            CatalogOptions.LAKE_STREAM_STORE.key(),
                            name));
        }

        CatalogFactory catalogFactory;
        try {
            catalogFactory =
                    FactoryUtil.discoverFactory(userClassLoader, CatalogFactory.class, identifier);
        } catch (ValidationException e) {
            throw new CatalogException(
                    String.format(
                            "Could not discover a Flink CatalogFactory for the Lakestream Store "
                                    + "'%s' configured via '%s'. Please make sure the store "
                                    + "connector jar is on the classpath.",
                            identifier, CatalogOptions.LAKE_STREAM_STORE.key()),
                    e);
        }

        // 'fluss.bootstrap.servers' -> 'bootstrap.servers'
        Map<String, String> storeOptions =
                LakeStreamUtils.extractPrefixedOptions(options.toMap(), identifier + ".");
        CatalogFactory.Context storeContext =
                new FactoryUtil.DefaultCatalogContext(
                        name, storeOptions, flinkConfiguration, userClassLoader);

        org.apache.flink.table.catalog.Catalog created = catalogFactory.createCatalog(storeContext);
        try {
            created.open();
        } catch (Throwable t) {
            try {
                created.close();
            } catch (Throwable suppressed) {
                t.addSuppressed(suppressed);
            }
            ExceptionUtils.rethrow(t);
        }
        lakeStreamStoreCatalog = created;
        return created;
    }

    private synchronized void closeLakeStreamStoreCatalog() {
        org.apache.flink.table.catalog.Catalog cached = lakeStreamStoreCatalog;
        lakeStreamStoreCatalog = null;
        if (cached != null) {
            cached.close();
        }
    }

    /** Resolves a {@code $rt} read to the store's view of the base table. */
    private CatalogBaseTable getLakeStreamRealTimeTable(
            ObjectPath tablePath, @Nullable Long timestamp) throws TableNotExistException {
        ObjectPath basePath = LakeStreamUtils.stripRealTimeSuffix(tablePath);
        if (timestamp != null) {
            throw new CatalogException(
                    String.format(
                            "Lake-stream real-time table '%s' does not support time travel reads. "
                                    + "The '$%s' suffix already provides the freshest data by "
                                    + "combining Paimon and Lakestream Store data; use time travel "
                                    + "on the original table '%s' instead.",
                            tablePath.getFullName(),
                            LakeStreamUtils.REAL_TIME_TABLE_SUFFIX,
                            basePath.getFullName()));
        }
        Table baseTable;
        try {
            baseTable = catalog.getTable(toIdentifier(basePath));
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException(getName(), tablePath);
        }
        if (!Options.fromMap(baseTable.options()).get(CoreOptions.LAKE_STREAM_ENABLED)) {
            throw new TableNotExistException(getName(), tablePath);
        }
        return requireLakeStreamStoreTable(basePath);
    }

    /** The store's view of a lake-stream table, which the store's own enablement flow creates. */
    public CatalogBaseTable requireLakeStreamStoreTable(ObjectPath tablePath) {
        org.apache.flink.table.catalog.Catalog store = getOrCreateLakeStreamStoreCatalog();
        try {
            return store.getTable(tablePath);
        } catch (TableNotExistException e) {
            throw new ValidationException(
                    String.format(
                            "Table '%s' does not exist in the Lakestream Store '%s'. Lake-stream "
                                    + "mode requires the corresponding store-side table to exist "
                                    + "for Paimon table '%s'.",
                            tablePath.getFullName(),
                            lakeStreamStoreIdentifier(),
                            tablePath.getFullName()),
                    e);
        }
    }

    private CatalogBaseTable toCatalogTable(Table table) {
        Map<String, String> newOptions = new HashMap<>(table.options());

        org.apache.flink.table.api.Schema.Builder builder =
                org.apache.flink.table.api.Schema.newBuilder();
        Map<String, String> nonPhysicalColumnComments = new HashMap<>();

        // add columns
        List<RowType.RowField> physicalRowFields = toLogicalType(table.rowType()).getFields();
        List<Integer> nonPhysicalPositions =
                FlinkCatalogPropertiesUtil.nonPhysicalColumnPositions(
                        newOptions, table.rowType().getFieldNames());
        int physicalColumnIndex = 0;
        int nonPhysicalColumnIndex = 0;
        for (int i = 0; i < physicalRowFields.size() + nonPhysicalPositions.size(); i++) {
            // A native DROP can leave a gap before a surviving Flink column's stored position.
            if (physicalColumnIndex < physicalRowFields.size()
                    && (nonPhysicalColumnIndex == nonPhysicalPositions.size()
                            || i < nonPhysicalPositions.get(nonPhysicalColumnIndex))) {
                RowType.RowField field = physicalRowFields.get(physicalColumnIndex++);
                builder.column(field.getName(), fromLogicalToDataType(field.getType()));
            } else {
                int storedPosition = nonPhysicalPositions.get(nonPhysicalColumnIndex++);
                deserializeNonPhysicalColumn(newOptions, storedPosition, builder);
                String comment = newOptions.get(compoundKey(SCHEMA, storedPosition, COMMENT));
                if (comment != null) {
                    nonPhysicalColumnComments.put(
                            newOptions.get(compoundKey(SCHEMA, storedPosition, NAME)), comment);
                }
            }
        }

        // extract watermark information
        if (newOptions.keySet().stream()
                .anyMatch(key -> key.startsWith(compoundKey(SCHEMA, WATERMARK)))) {
            deserializeWatermarkSpec(newOptions, builder);
        }

        // Flink primary-key constraints imply NOT NULL. For a nullable Paimon primary key, expose
        // the key through the Paimon table option instead so Flink preserves the physical column
        // nullability while the underlying table remains a primary-key table.
        boolean nullablePrimaryKey = CoreOptions.primaryKeyNullable(newOptions);
        if (!table.primaryKeys().isEmpty() && !nullablePrimaryKey) {
            builder.primaryKey(table.primaryKeys());
        } else if (!table.primaryKeys().isEmpty()) {
            newOptions.put(CoreOptions.PRIMARY_KEY.key(), String.join(",", table.primaryKeys()));
        }

        org.apache.flink.table.api.Schema schema = builder.build();

        // remove schema from options
        FlinkDescriptorProperties.removeSchemaKeys(SCHEMA, schema, newOptions);
        newOptions.keySet().removeIf(FlinkCatalogPropertiesUtil::isNonPhysicalColumnKey);

        Options options = Options.fromMap(newOptions);
        if (TableType.MATERIALIZED_TABLE == options.get(CoreOptions.TYPE)) {
            return buildMaterializedTable(table, newOptions, schema, options);
        }
        return new DataCatalogTable(
                table,
                schema,
                table.partitionKeys(),
                newOptions,
                table.comment().orElse(""),
                nonPhysicalColumnComments);
    }

    private CatalogMaterializedTable buildMaterializedTable(
            Table table,
            Map<String, String> newOptions,
            org.apache.flink.table.api.Schema schema,
            Options options) {
        String definitionQuery = options.get(MATERIALIZED_TABLE_DEFINITION_QUERY);
        // null if no original query is stored, e.g. in a table of Flink 2.2 or older
        String originalQuery = options.get(MATERIALIZED_TABLE_ORIGINAL_QUERY);
        IntervalFreshness freshness =
                MaterializedTableUtils.intervalFreshness(
                        options.get(MATERIALIZED_TABLE_INTERVAL_FRESHNESS),
                        options.get(MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT).name());
        CatalogMaterializedTable.LogicalRefreshMode logicalRefreshMode =
                options.get(MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE);
        CatalogMaterializedTable.RefreshMode refreshMode =
                options.get(MATERIALIZED_TABLE_REFRESH_MODE);
        CatalogMaterializedTable.RefreshStatus refreshStatus =
                options.get(MATERIALIZED_TABLE_REFRESH_STATUS);
        String refreshHandlerDescription =
                options.get(MATERIALIZED_TABLE_REFRESH_HANDLER_DESCRIPTION);
        byte[] serializedRefreshHandler =
                decodeRefreshHandlerBytes(options.get(MATERIALIZED_TABLE_REFRESH_HANDLER_BYTES));
        // remove materialized table related options
        allMaterializedTableAttributes().forEach(newOptions::remove);
        return MaterializedTableUtils.definitionQuery(
                        CatalogMaterializedTable.newBuilder(), definitionQuery, originalQuery)
                .schema(schema)
                .comment(table.comment().orElse(""))
                .partitionKeys(table.partitionKeys())
                .options(newOptions)
                .freshness(freshness)
                .logicalRefreshMode(logicalRefreshMode)
                .refreshMode(refreshMode)
                .refreshStatus(refreshStatus)
                .refreshHandlerDescription(refreshHandlerDescription)
                .serializedRefreshHandler(serializedRefreshHandler)
                .build();
    }

    private byte[] decodeRefreshHandlerBytes(String refreshHandlerBytes) {
        return org.apache.flink.util.StringUtils.isNullOrWhitespaceOnly(refreshHandlerBytes)
                ? null
                : decodeBase64ToBytes(refreshHandlerBytes);
    }

    public static Schema fromCatalogTable(CatalogBaseTable catalogTable) {
        @SuppressWarnings("unchecked")
        ResolvedCatalogBaseTable<CatalogBaseTable> resolvedTable =
                (ResolvedCatalogBaseTable<CatalogBaseTable>) catalogTable;
        ResolvedSchema schema = resolvedTable.getResolvedSchema();
        Map<String, String> generationExpressions =
                resolvedTable.getOrigin() instanceof DataCatalogTable
                        ? ((DataCatalogTable) resolvedTable.getOrigin())
                                .table().rowType().getFields().stream()
                                        .filter(f -> f.generationExpression() != null)
                                        .collect(
                                                Collectors.toMap(
                                                        f -> f.name(),
                                                        f -> f.generationExpression()))
                        : Collections.emptyMap();
        RowType rowType = (RowType) schema.toPhysicalRowDataType().getLogicalType();

        Map<String, String> options = new HashMap<>(catalogTable.getOptions());
        List<String> blobFields = CoreOptions.blobField(options);
        Set<String> blobFileFields = new HashSet<>(CoreOptions.blobField(options));
        Set<String> blobInlineFields = blobInlineFields(options);
        if (!blobFields.isEmpty() && !schema.getPrimaryKey().isPresent()) {
            checkArgument(
                    options.containsKey(CoreOptions.DATA_EVOLUTION_ENABLED.key()),
                    "When setting '"
                            + CoreOptions.BLOB_FIELD.key()
                            + "', you must also set '"
                            + CoreOptions.DATA_EVOLUTION_ENABLED.key()
                            + "'");
        }
        // Serialize virtual columns and watermark to the options
        // This is what Flink SQL needs, the storage itself does not need them
        options.putAll(columnOptions(schema));

        Schema.Builder schemaBuilder =
                Schema.newBuilder()
                        .comment(catalogTable.getComment())
                        .options(options)
                        .primaryKey(
                                schema.getPrimaryKey()
                                        .map(UniqueConstraint::getColumns)
                                        .orElse(Collections.emptyList()))
                        .partitionKeys(getPartitionKeys(catalogTable));
        Map<String, String> columnComments = getColumnComments(catalogTable);
        Set<String> vectorFields = CoreOptions.vectorField(options, rowType.getFieldNames());
        rowType.getFields()
                .forEach(
                        field ->
                                schemaBuilder.column(
                                        field.getName(),
                                        resolveDataType(
                                                field.getName(),
                                                field.getType(),
                                                options,
                                                blobFileFields,
                                                blobInlineFields,
                                                vectorFields),
                                        columnComments.get(field.getName()),
                                        null,
                                        generationExpressions.get(field.getName())));

        return schemaBuilder.build();
    }

    private static Set<String> blobInlineFields(Map<String, String> options) {
        Set<String> blobInlineFields =
                new HashSet<>(new CoreOptions(options).blobDescriptorField());
        blobInlineFields.addAll(CoreOptions.blobViewField(options));
        return blobInlineFields;
    }

    private static org.apache.paimon.types.DataType resolveDataType(
            String fieldName,
            org.apache.flink.table.types.logical.LogicalType logicalType,
            Map<String, String> options,
            Set<String> blobFileFields,
            Set<String> blobInlineFields,
            Set<String> vectorFields) {
        if (blobInlineFields.contains(fieldName)) {
            return toBlobType(logicalType, false);
        }
        if (blobFileFields.contains(fieldName)) {
            return toBlobType(logicalType, true);
        }
        if (vectorFields.contains(fieldName)) {
            return toVectorType(fieldName, logicalType, options);
        }
        return toDataType(logicalType);
    }

    private static Map<String, String> getColumnComments(CatalogBaseTable catalogTable) {
        return catalogTable.getUnresolvedSchema().getColumns().stream()
                .filter(c -> c.getComment().isPresent())
                .collect(
                        Collectors.toMap(
                                org.apache.flink.table.api.Schema.UnresolvedColumn::getName,
                                c -> c.getComment().get()));
    }

    /** Only reserve necessary options. */
    private static Map<String, String> columnOptions(ResolvedSchema schema) {
        Map<String, String> columnOptions =
                new HashMap<>(FlinkCatalogPropertiesUtil.serializeNonPhysicalNewColumns(schema));
        List<WatermarkSpec> watermarkSpecs = schema.getWatermarkSpecs();
        if (!watermarkSpecs.isEmpty()) {
            checkArgument(watermarkSpecs.size() == 1);
            columnOptions.putAll(serializeNewWatermarkSpec(watermarkSpecs.get(0)));
        }
        return columnOptions;
    }

    public static Identifier toIdentifier(ObjectPath path) {
        return new Identifier(path.getDatabaseName(), path.getObjectName());
    }

    @Override
    public final void alterDatabase(
            String name, CatalogDatabase newDatabase, boolean ignoreIfNotExists)
            throws CatalogException, DatabaseNotExistException {
        try {
            Database oldDatabase = catalog.getDatabase(name);
            List<PropertyChange> changes =
                    getPropertyChanges(oldDatabase.options(), newDatabase.getProperties());
            getPropertyChangeFromComment(oldDatabase.comment(), newDatabase.getDescription())
                    .ifPresent(changes::add);
            catalog.alterDatabase(name, changes, ignoreIfNotExists);
        } catch (Catalog.DatabaseNotExistException e) {
            if (!ignoreIfNotExists) {
                throw new DatabaseNotExistException(getName(), e.database());
            }
        }
    }

    @Override
    public final void renameTable(
            ObjectPath tablePath, String newTableName, boolean ignoreIfNotExists)
            throws CatalogException, TableNotExistException, TableAlreadyExistException {
        ObjectPath toTable = new ObjectPath(tablePath.getDatabaseName(), newTableName);
        try {
            catalog.renameTable(toIdentifier(tablePath), toIdentifier(toTable), ignoreIfNotExists);
        } catch (Catalog.TableNotExistException e) {
            try {
                catalog.renameView(
                        toIdentifier(tablePath), toIdentifier(toTable), ignoreIfNotExists);
            } catch (Catalog.ViewNotExistException ex) {
                throw new TableNotExistException(getName(), tablePath);
            } catch (Catalog.ViewAlreadyExistException ex) {
                throw new TableAlreadyExistException(getName(), toTable);
            }
        } catch (Catalog.TableAlreadyExistException e) {
            throw new TableAlreadyExistException(getName(), toTable);
        }
    }

    @Override
    public final List<String> listViews(String databaseName)
            throws DatabaseNotExistException, CatalogException {
        try {
            return catalog.listViews(databaseName);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new DatabaseNotExistException(getName(), databaseName);
        }
    }

    @Override
    public final List<CatalogPartitionSpec> listPartitions(ObjectPath tablePath)
            throws TableNotExistException, TableNotPartitionedException, CatalogException {
        // The method is skipped if it is being called as part of FlinkRecomputeStatisticsProgram,
        // since this program scans the entire table and all its partitions, which is a
        // time-consuming operation. By returning an empty result, we can prompt the FlinkPlanner to
        // use the FlinkTableSource#reportStatistics method to gather the necessary statistics.
        if (isCalledFromFlinkRecomputeStatisticsProgram()) {
            LOG.info(
                    "Skipping listPartitions method due to detection of FlinkRecomputeStatisticsProgram call.");
            return Collections.emptyList();
        }
        return getPartitionSpecs(tablePath, null);
    }

    @VisibleForTesting
    static List<PropertyChange> getPropertyChanges(
            Map<String, String> oldOptions, Map<String, String> newOptions) {
        List<PropertyChange> changes = new ArrayList<>();
        newOptions.forEach(
                (k, v) -> {
                    if (!oldOptions.containsKey(k) || !oldOptions.get(k).equals(v)) {
                        changes.add(PropertyChange.setProperty(k, v));
                    }
                });
        oldOptions
                .keySet()
                .forEach(
                        (k) -> {
                            if (!newOptions.containsKey(k)) {
                                changes.add(PropertyChange.removeProperty(k));
                            }
                        });
        return changes;
    }

    @VisibleForTesting
    static Optional<PropertyChange> getPropertyChangeFromComment(
            Optional<String> oldComment, Optional<String> newComment) {
        if (newComment.isPresent() && !oldComment.equals(newComment)) {
            return Optional.of(PropertyChange.setProperty(COMMENT_PROP, newComment.get()));
        }
        return Optional.empty();
    }

    private Table getPaimonTable(ObjectPath tablePath) throws TableNotExistException {
        try {
            Identifier identifier = toIdentifier(tablePath);
            return catalog.getTable(identifier);
        } catch (Catalog.TableNotExistException e) {
            throw new TableNotExistException(getName(), tablePath);
        }
    }

    private List<PartitionEntry> getPartitionEntries(
            Table table, ObjectPath tablePath, @Nullable CatalogPartitionSpec partitionSpec)
            throws TableNotPartitionedException {
        if (table.partitionKeys() == null || table.partitionKeys().isEmpty()) {
            throw new TableNotPartitionedException(getName(), tablePath);
        }

        ReadBuilder readBuilder = table.newReadBuilder();
        if (partitionSpec != null && partitionSpec.getPartitionSpec() != null) {
            readBuilder.withPartitionFilter(partitionSpec.getPartitionSpec());
        }
        DataTableScan tableScan = (DataTableScan) readBuilder.newScan();
        return tableScan.withLevelFilter(Filter.alwaysTrue()).listPartitionEntries();
    }

    private List<CatalogPartitionSpec> getPartitionSpecs(
            ObjectPath tablePath, @Nullable CatalogPartitionSpec partitionSpec)
            throws CatalogException, TableNotPartitionedException, TableNotExistException {
        FileStoreTable table = (FileStoreTable) getPaimonTable(tablePath);
        List<PartitionEntry> partitionEntries =
                getPartitionEntries(table, tablePath, partitionSpec);
        org.apache.paimon.types.RowType partitionRowType = table.schema().logicalPartitionType();

        CoreOptions options = new CoreOptions(table.options());
        InternalRowPartitionComputer partitionComputer =
                FileStorePathFactory.getPartitionComputer(
                        partitionRowType,
                        options.partitionDefaultName(),
                        options.legacyPartitionName());

        return partitionEntries.stream()
                .map(
                        e -> {
                            LinkedHashMap<String, String> partValues =
                                    partitionComputer.generatePartValues(
                                            Preconditions.checkNotNull(
                                                    e.partition(),
                                                    "Partition row data is null. This is unexpected."));
                            return new CatalogPartitionSpec(partValues);
                        })
                .collect(Collectors.toList());
    }

    @Override
    public final List<CatalogPartitionSpec> listPartitions(
            ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
            throws TableNotExistException, TableNotPartitionedException, CatalogException {
        return getPartitionSpecs(tablePath, partitionSpec);
    }

    @Override
    public final List<CatalogPartitionSpec> listPartitionsByFilter(
            ObjectPath tablePath, List<Expression> filters) throws CatalogException {
        return Collections.emptyList();
    }

    @Override
    public CatalogPartition getPartition(ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
            throws PartitionNotExistException, CatalogException {
        checkNotNull(partitionSpec, "partition spec shouldn't be null");
        try {
            List<PartitionEntry> partitionEntries =
                    getPartitionEntries(getPaimonTable(tablePath), tablePath, partitionSpec);
            if (partitionEntries.isEmpty()) {
                throw new PartitionNotExistException(getName(), tablePath, partitionSpec);
            }
            // This was already filtered by the expected partition.
            PartitionEntry partitionEntry = partitionEntries.get(0);
            Map<String, String> properties = new HashMap<>();
            properties.put(NUM_ROWS_PROP, String.valueOf(partitionEntry.recordCount()));
            properties.put(
                    LAST_UPDATE_TIME_PROP, String.valueOf(partitionEntry.lastFileCreationTime()));
            properties.put(NUM_FILES_PROP, String.valueOf(partitionEntry.fileCount()));
            properties.put(TOTAL_SIZE_PROP, String.valueOf(partitionEntry.fileSizeInBytes()));
            return new CatalogPartitionImpl(properties, "");
        } catch (TableNotPartitionedException | TableNotExistException e) {
            throw new PartitionNotExistException(getName(), tablePath, partitionSpec);
        }
    }

    @Override
    public final boolean partitionExists(ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
            throws CatalogException {
        try {
            List<CatalogPartitionSpec> partitionSpecs = getPartitionSpecs(tablePath, partitionSpec);
            return !partitionSpecs.isEmpty();
        } catch (TableNotPartitionedException | TableNotExistException e) {
            throw new CatalogException(e);
        }
    }

    @Override
    public final void createPartition(
            ObjectPath tablePath,
            CatalogPartitionSpec partitionSpec,
            CatalogPartition partition,
            boolean ignoreIfExists)
            throws CatalogException, PartitionAlreadyExistsException {
        if (partitionExists(tablePath, partitionSpec)) {
            if (!ignoreIfExists) {
                throw new PartitionAlreadyExistsException(getName(), tablePath, partitionSpec);
            }
        }

        try {
            Identifier identifier = toIdentifier(tablePath);
            catalog.createPartitions(
                    identifier, Collections.singletonList(partitionSpec.getPartitionSpec()));
        } catch (Catalog.TableNotExistException e) {
            throw new CatalogException(e);
        }
    }

    @Override
    public final void dropPartition(
            ObjectPath tablePath, CatalogPartitionSpec partitionSpec, boolean ignoreIfNotExists)
            throws PartitionNotExistException, CatalogException {

        if (!partitionExists(tablePath, partitionSpec)) {
            if (!ignoreIfNotExists) {
                throw new PartitionNotExistException(getName(), tablePath, partitionSpec);
            }
        }

        try {
            Identifier identifier = toIdentifier(tablePath);
            List<Map<String, String>> partitions =
                    Collections.singletonList(partitionSpec.getPartitionSpec());
            catalog.dropPartitions(identifier, partitions);
        } catch (Catalog.TableNotExistException e) {
            throw new CatalogException(e);
        }
    }

    @Override
    public final void alterPartition(
            ObjectPath tablePath,
            CatalogPartitionSpec partitionSpec,
            CatalogPartition newPartition,
            boolean ignoreIfNotExists)
            throws CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public final List<String> listFunctions(String dbName) throws CatalogException {
        List<String> functions = new ArrayList<>();
        if (isSystemNamespace(dbName)) {
            functions.addAll(BuiltInFunctions.FUNCTIONS.keySet());
        }
        try {
            functions.addAll(catalog.listFunctions(dbName));
        } catch (Catalog.DatabaseNotExistException e) {
            throw new CatalogException(e.getMessage(), e);
        }
        return functions;
    }

    @Override
    public final CatalogFunction getFunction(ObjectPath functionPath)
            throws FunctionNotExistException, CatalogException {
        if (isSystemNamespace(functionPath.getDatabaseName())) {
            if (BuiltInFunctions.FUNCTIONS.containsKey(functionPath.getObjectName())) {
                String builtInFunction =
                        BuiltInFunctions.FUNCTIONS.get(functionPath.getObjectName());
                return new CatalogFunctionImpl(builtInFunction, FunctionLanguage.JAVA);
            }
        }

        try {
            org.apache.paimon.function.Function function =
                    catalog.getFunction(toIdentifier(functionPath));
            FunctionDefinition functionDefinition = function.definition(FUNCTION_DEFINITION_NAME);
            // as current only support file function, so check type
            if (functionDefinition instanceof FunctionDefinition.FileFunctionDefinition) {
                FunctionDefinition.FileFunctionDefinition fileFunctionDefinition =
                        (FunctionDefinition.FileFunctionDefinition) functionDefinition;
                List<ResourceUri> resourceUris =
                        fileFunctionDefinition.fileResources().stream()
                                .map(
                                        resource ->
                                                new ResourceUri(
                                                        ResourceType.valueOf(
                                                                resource.resourceType()),
                                                        resource.uri()))
                                .collect(Collectors.toList());
                return new CatalogFunctionImpl(
                        fileFunctionDefinition.className(),
                        FunctionLanguage.valueOf(fileFunctionDefinition.language()),
                        resourceUris);
            }
            throw new FunctionNotExistException(getName(), functionPath);
        } catch (Catalog.FunctionNotExistException e) {
            throw new FunctionNotExistException(getName(), functionPath);
        }
    }

    @Override
    public final boolean functionExists(ObjectPath functionPath) throws CatalogException {
        try {
            return catalog.listFunctions(functionPath.getDatabaseName())
                    .contains(functionPath.getObjectName());
        } catch (Catalog.DatabaseNotExistException e) {
            throw new CatalogException(e.getMessage(), e);
        }
    }

    @Override
    public final void createFunction(
            ObjectPath functionPath, CatalogFunction function, boolean ignoreIfExists)
            throws FunctionAlreadyExistException, CatalogException {
        List<FunctionDefinition.FunctionFileResource> fileResources =
                function.getFunctionResources().stream()
                        .map(
                                r ->
                                        new FunctionDefinition.FunctionFileResource(
                                                r.getResourceType().name(), r.getUri()))
                        .collect(Collectors.toList());
        FunctionDefinition functionDefinition =
                FunctionDefinition.file(
                        fileResources,
                        function.getFunctionLanguage().name(),
                        function.getClassName(),
                        functionPath.getObjectName());
        Map<String, FunctionDefinition> definitions = new HashMap<>();
        definitions.put(FUNCTION_DEFINITION_NAME, functionDefinition);
        org.apache.paimon.function.Function paimonFunction =
                new FunctionImpl(toIdentifier(functionPath), definitions);
        try {
            catalog.createFunction(toIdentifier(functionPath), paimonFunction, ignoreIfExists);
        } catch (Catalog.FunctionAlreadyExistException | Catalog.DatabaseNotExistException e) {
            throw new FunctionAlreadyExistException(getName(), functionPath);
        }
    }

    @Override
    public final void alterFunction(
            ObjectPath functionPath, CatalogFunction newFunction, boolean ignoreIfNotExists)
            throws FunctionNotExistException, CatalogException {
        try {
            org.apache.paimon.function.Function function =
                    catalog.getFunction(toIdentifier(functionPath));
            FunctionDefinition.FileFunctionDefinition functionDefinition =
                    (FunctionDefinition.FileFunctionDefinition)
                            function.definition(FUNCTION_DEFINITION_NAME);
            if (functionDefinition != null) {
                FunctionDefinition newFunctionDefinition =
                        FunctionDefinition.file(
                                functionDefinition.fileResources(),
                                newFunction.getFunctionLanguage().name(),
                                newFunction.getClassName(),
                                functionPath.getObjectName());
                FunctionChange functionChange =
                        FunctionChange.updateDefinition(
                                FUNCTION_DEFINITION_NAME, newFunctionDefinition);
                catalog.alterFunction(
                        toIdentifier(functionPath),
                        ImmutableList.of(functionChange),
                        ignoreIfNotExists);
            }
        } catch (Catalog.FunctionNotExistException e) {
            throw new FunctionNotExistException(getName(), functionPath);
        } catch (Catalog.DefinitionAlreadyExistException | Catalog.DefinitionNotExistException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public final void dropFunction(ObjectPath functionPath, boolean ignoreIfNotExists)
            throws FunctionNotExistException, CatalogException {
        try {
            catalog.dropFunction(toIdentifier(functionPath), ignoreIfNotExists);
        } catch (Catalog.FunctionNotExistException e) {
            throw new FunctionNotExistException(getName(), functionPath);
        }
    }

    @Override
    public final CatalogTableStatistics getTableStatistics(ObjectPath tablePath)
            throws CatalogException {
        return CatalogTableStatistics.UNKNOWN;
    }

    @Override
    public final CatalogColumnStatistics getTableColumnStatistics(ObjectPath tablePath)
            throws CatalogException {
        return CatalogColumnStatistics.UNKNOWN;
    }

    @Override
    public final CatalogTableStatistics getPartitionStatistics(
            ObjectPath tablePath, CatalogPartitionSpec partitionSpec) throws CatalogException {
        return CatalogTableStatistics.UNKNOWN;
    }

    @Override
    public final CatalogColumnStatistics getPartitionColumnStatistics(
            ObjectPath tablePath, CatalogPartitionSpec partitionSpec) throws CatalogException {
        return CatalogColumnStatistics.UNKNOWN;
    }

    @Override
    public final void alterTableStatistics(
            ObjectPath tablePath, CatalogTableStatistics tableStatistics, boolean ignoreIfNotExists)
            throws CatalogException, TableNotExistException {
        alterTableStatisticsInternal(
                tablePath, t -> createTableStats(t, tableStatistics), ignoreIfNotExists);
    }

    @Override
    public final void alterTableColumnStatistics(
            ObjectPath tablePath,
            CatalogColumnStatistics columnStatistics,
            boolean ignoreIfNotExists)
            throws CatalogException, TableNotExistException {
        alterTableStatisticsInternal(
                tablePath, t -> createTableColumnStats(t, columnStatistics), ignoreIfNotExists);
    }

    private void alterTableStatisticsInternal(
            ObjectPath tablePath,
            Function<FileStoreTable, Statistics> statistics,
            boolean ignoreIfNotExists)
            throws TableNotExistException {
        try {
            Table table = catalog.getTable(toIdentifier(tablePath));
            checkArgument(
                    table instanceof FileStoreTable, "Now only support analyze FileStoreTable.");
            if (!table.latestSnapshot().isPresent()) {
                LOG.info("Skipping analyze table because the snapshot is null.");
                return;
            }

            Statistics tableStats = statistics.apply((FileStoreTable) table);
            if (tableStats != null) {
                try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
                    commit.updateStatistics(tableStats);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        } catch (Catalog.TableNotExistException e) {
            if (!ignoreIfNotExists) {
                throw new TableNotExistException(getName(), tablePath);
            }
        }
    }

    @Override
    public final void alterPartitionStatistics(
            ObjectPath tablePath,
            CatalogPartitionSpec partitionSpec,
            CatalogTableStatistics partitionStatistics,
            boolean ignoreIfNotExists)
            throws CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public final void alterPartitionColumnStatistics(
            ObjectPath tablePath,
            CatalogPartitionSpec partitionSpec,
            CatalogColumnStatistics columnStatistics,
            boolean ignoreIfNotExists)
            throws CatalogException {
        throw new UnsupportedOperationException();
    }

    /**
     * Do not annotate with <code>@override</code> here to maintain compatibility with Flink 1.17-.
     */
    public List<String> listProcedures(String dbName)
            throws DatabaseNotExistException, CatalogException {
        if (!databaseExists(dbName)) {
            throw new DatabaseNotExistException(name, dbName);
        }

        return ProcedureUtil.listProcedures();
    }

    /**
     * Do not annotate with <code>@override</code> here to maintain compatibility with Flink 1.17-.
     */
    public Procedure getProcedure(ObjectPath procedurePath)
            throws ProcedureNotExistException, CatalogException {
        return ProcedureUtil.getProcedure(catalog, procedurePath)
                .orElseThrow(() -> new ProcedureNotExistException(name, procedurePath));
    }

    private static boolean isSystemNamespace(String namespace) {
        return namespace.equalsIgnoreCase(SYSTEM_DATABASE_NAME);
    }

    private boolean isCalledFromFlinkRecomputeStatisticsProgram() {
        StackTraceElement[] stackTrace = Thread.currentThread().getStackTrace();
        for (StackTraceElement stackTraceElement : stackTrace) {
            if (stackTraceElement.getClassName().contains("FlinkRecomputeStatisticsProgram")) {
                return true;
            }
        }
        return false;
    }

    private List<String> allMaterializedTableAttributes() {
        return Arrays.asList(
                MATERIALIZED_TABLE_DEFINITION_QUERY.key(),
                MATERIALIZED_TABLE_ORIGINAL_QUERY.key(),
                MATERIALIZED_TABLE_INTERVAL_FRESHNESS.key(),
                MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT.key(),
                MATERIALIZED_TABLE_REFRESH_MODE.key(),
                MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE.key(),
                MATERIALIZED_TABLE_REFRESH_STATUS.key(),
                MATERIALIZED_TABLE_REFRESH_HANDLER_DESCRIPTION.key(),
                MATERIALIZED_TABLE_REFRESH_HANDLER_BYTES.key());
    }
}
