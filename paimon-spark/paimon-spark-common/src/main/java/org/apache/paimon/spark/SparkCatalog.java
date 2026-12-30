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

package org.apache.paimon.spark;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.PropertyChange;
import org.apache.paimon.function.Function;
import org.apache.paimon.function.FunctionDefinition;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTCatalog;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.spark.catalog.FormatTableCatalog;
import org.apache.paimon.spark.catalog.SparkBaseCatalog;
import org.apache.paimon.spark.catalog.SupportV1Function;
import org.apache.paimon.spark.catalog.SupportView;
import org.apache.paimon.spark.catalog.functions.FunctionIdentifierConverter;
import org.apache.paimon.spark.catalog.functions.PaimonFunctions;
import org.apache.paimon.spark.catalyst.analysis.PaimonGeneratedColumn;
import org.apache.paimon.spark.util.DefaultValueConverter;
import org.apache.paimon.spark.utils.CatalogUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.iceberg.IcebergTable;
import org.apache.paimon.table.lance.LanceTable;
import org.apache.paimon.table.object.ObjectTable;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.GeneratedColumn;
import org.apache.paimon.utils.StringUtils;

import org.apache.spark.sql.PaimonSparkSession$;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.FunctionIdentifier;
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.catalyst.catalog.PaimonV1FunctionRegistry;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.parser.ParseException;
import org.apache.spark.sql.catalyst.parser.extensions.UnResolvedPaimonV1Function;
import org.apache.spark.sql.connector.catalog.CatalogV2Util;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.FunctionCatalog;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableCatalogCapability;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.IdentityTransform;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.execution.datasources.DataSource;
import org.apache.spark.sql.execution.datasources.FileFormat;
import org.apache.spark.sql.execution.datasources.v2.FileDataSourceV2;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.FILE_FORMAT;
import static org.apache.paimon.CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY;
import static org.apache.paimon.CoreOptions.TYPE;
import static org.apache.paimon.TableType.FORMAT_TABLE;
import static org.apache.paimon.TableType.MATERIALIZED_TABLE;
import static org.apache.paimon.spark.SparkCatalogOptions.DEFAULT_DATABASE;
import static org.apache.paimon.spark.SparkCatalogOptions.DISABLE_CREATE_TABLE_IN_DEFAULT_DB;
import static org.apache.paimon.spark.SparkCatalogOptions.V1FUNCTION_ENABLED;
import static org.apache.paimon.spark.SparkTypeUtils.CURRENT_DEFAULT_COLUMN_METADATA_KEY;
import static org.apache.paimon.spark.SparkTypeUtils.GENERATION_EXPRESSION_METADATA_KEY;
import static org.apache.paimon.spark.SparkTypeUtils.toPaimonType;
import static org.apache.paimon.spark.util.OptionUtils.checkRequiredConfigurations;
import static org.apache.paimon.spark.util.OptionUtils.getMergedOptions;
import static org.apache.paimon.spark.util.OptionUtils.usePaimonFormatTableImplementation;
import static org.apache.paimon.spark.util.OptionUtils.withBranch;
import static org.apache.paimon.spark.utils.CatalogUtils.checkNamespace;
import static org.apache.paimon.spark.utils.CatalogUtils.checkNoDefaultValue;
import static org.apache.paimon.spark.utils.CatalogUtils.isUpdateColumnDefaultValue;
import static org.apache.paimon.spark.utils.CatalogUtils.removeCatalogName;
import static org.apache.paimon.spark.utils.CatalogUtils.toIdentifier;
import static org.apache.paimon.spark.utils.CatalogUtils.toUpdateColumnDefaultValue;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Spark {@link TableCatalog} for paimon. */
public class SparkCatalog extends SparkBaseCatalog
        implements SupportView,
                SupportV1Function,
                FunctionCatalog,
                SupportsNamespaces,
                FormatTableCatalog {

    private static final Logger LOG = LoggerFactory.getLogger(SparkCatalog.class);

    public static final String FUNCTION_DEFINITION_NAME = "spark";

    @Override
    public Set<TableCatalogCapability> capabilities() {
        return EnumSet.of(
                TableCatalogCapability.SUPPORT_COLUMN_DEFAULT_VALUE,
                TableCatalogCapability.SUPPORTS_CREATE_TABLE_WITH_GENERATED_COLUMNS);
    }

    private static final String PRIMARY_KEY_IDENTIFIER = "primary-key";

    /**
     * Set by the RTAS strategies when the query reads the table being replaced. Dropping that table
     * first would delete the files the query still has to read, so it must be replaced in place.
     */
    public static final String REPLACE_READS_TABLE = "__paimon_replace_reads_table";

    private Catalog catalog;
    private String defaultDatabase;
    private boolean disableCreateTableInDefaultDatabase;
    private boolean v1FunctionEnabled;
    @Nullable private PaimonV1FunctionRegistry v1FunctionRegistry;

    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {
        SparkSession sparkSession = PaimonSparkSession$.MODULE$.active();
        checkRequiredConfigurations(sparkSession);
        this.catalogName = name;
        CatalogContext catalogContext =
                CatalogContext.create(
                        Options.fromMap(options.asCaseSensitiveMap()),
                        sparkSession.sessionState().newHadoopConf());
        this.catalog = CatalogFactory.createCatalog(catalogContext);
        this.defaultDatabase =
                options.getOrDefault(DEFAULT_DATABASE.key(), DEFAULT_DATABASE.defaultValue());
        this.disableCreateTableInDefaultDatabase =
                options.getBoolean(
                        DISABLE_CREATE_TABLE_IN_DEFAULT_DB.key(),
                        DISABLE_CREATE_TABLE_IN_DEFAULT_DB.defaultValue());
        boolean v1FunctionRequested =
                options.getBoolean(V1FUNCTION_ENABLED.key(), V1FUNCTION_ENABLED.defaultValue())
                        && DelegateCatalog.rootCatalog(catalog) instanceof RESTCatalog;
        // The v1 function parser rewrite and registry rely on Spark 3.4+ APIs, so disable
        // the feature on older Spark instead of failing catalog initialization.
        this.v1FunctionEnabled =
                v1FunctionRequested && sparkSession.version().compareTo("3.4") >= 0;
        if (v1FunctionRequested && !v1FunctionEnabled) {
            LOG.info(
                    "Disable v1 function on Spark {}: it requires Spark 3.4+",
                    sparkSession.version());
        }
        if (v1FunctionEnabled) {
            this.v1FunctionRegistry = new PaimonV1FunctionRegistry(sparkSession);
        }
        if (!disableCreateTableInDefaultDatabase) {
            try {
                catalog.getDatabase(defaultDatabase);
            } catch (Catalog.DatabaseNotExistException e) {
                LOG.info(
                        "Default database '{}' does not exist, caused by: {}, start to create it",
                        defaultDatabase,
                        ExceptionUtils.stringifyException(e));
                try {
                    createNamespace(defaultNamespace(), new HashMap<>());
                } catch (NamespaceAlreadyExistsException ignored) {
                }
            }
        }
    }

    @Override
    public Catalog paimonCatalog() {
        return catalog;
    }

    @Override
    public String paimonCatalogName() {
        return catalogName;
    }

    // ======================= database methods ===============================

    @Override
    public String[] defaultNamespace() {
        return new String[] {defaultDatabase};
    }

    @Override
    public void createNamespace(String[] namespace, Map<String, String> metadata)
            throws NamespaceAlreadyExistsException {
        checkNamespace(namespace, catalogName);
        try {
            String databaseName = getDatabaseNameFromNamespace(namespace);
            catalog.createDatabase(databaseName, false, metadata);
        } catch (Catalog.DatabaseAlreadyExistException e) {
            throw new NamespaceAlreadyExistsException(namespace);
        }
    }

    @Override
    public String[][] listNamespaces() {
        List<String> databases = catalog.listDatabases();
        String[][] namespaces = new String[databases.size()][];
        for (int i = 0; i < databases.size(); i++) {
            namespaces[i] = new String[] {databases.get(i)};
        }
        return namespaces;
    }

    @Override
    public String[][] listNamespaces(String[] namespace) throws NoSuchNamespaceException {
        if (namespace.length == 0) {
            return listNamespaces();
        }
        checkNamespace(namespace, catalogName);
        try {
            String databaseName = getDatabaseNameFromNamespace(namespace);
            catalog.getDatabase(databaseName);
            return new String[0][];
        } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchNamespaceException(namespace);
        }
    }

    @Override
    public Map<String, String> loadNamespaceMetadata(String[] namespace)
            throws NoSuchNamespaceException {
        checkNamespace(namespace, catalogName);
        try {
            String databaseName = getDatabaseNameFromNamespace(namespace);
            return catalog.getDatabase(databaseName).options();
        } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchNamespaceException(namespace);
        }
    }

    /**
     * Drop a namespace from the catalog, recursively dropping all objects within the namespace.
     * This interface implementation only supports the Spark 3.0, 3.1 and 3.2.
     *
     * <p>If the catalog implementation does not support this operation, it may throw {@link
     * UnsupportedOperationException}.
     *
     * @param namespace a multi-part namespace
     * @return true if the namespace was dropped
     * @throws UnsupportedOperationException If drop is not a supported operation
     */
    public boolean dropNamespace(String[] namespace) throws NoSuchNamespaceException {
        return dropNamespace(namespace, false);
    }

    /**
     * Drop a namespace from the catalog with cascade mode, recursively dropping all objects within
     * the namespace if cascade is true. This interface implementation supports the Spark 3.3+.
     *
     * <p>If the catalog implementation does not support this operation, it may throw {@link
     * UnsupportedOperationException}.
     *
     * @param namespace a multi-part namespace
     * @param cascade When true, deletes all objects under the namespace
     * @return true if the namespace was dropped
     * @throws UnsupportedOperationException If drop is not a supported operation
     */
    public boolean dropNamespace(String[] namespace, boolean cascade)
            throws NoSuchNamespaceException {
        checkNamespace(namespace, catalogName);
        try {
            String databaseName = getDatabaseNameFromNamespace(namespace);
            catalog.dropDatabase(databaseName, false, cascade);
            return true;
        } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchNamespaceException(namespace);
        } catch (Catalog.DatabaseNotEmptyException e) {
            throw new UnsupportedOperationException(
                    String.format("Namespace %s is not empty", Arrays.toString(namespace)));
        }
    }

    @Override
    public void alterNamespace(String[] namespace, NamespaceChange... changes)
            throws NoSuchNamespaceException {
        checkNamespace(namespace, catalogName);
        try {
            String databaseName = getDatabaseNameFromNamespace(namespace);
            List<PropertyChange> propertyChanges =
                    Arrays.stream(changes).map(this::toPropertyChange).collect(Collectors.toList());
            catalog.alterDatabase(databaseName, propertyChanges, false);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchNamespaceException(namespace);
        }
    }

    // ======================= table methods ===============================

    @Override
    public Identifier[] listTables(String[] namespace) throws NoSuchNamespaceException {
        checkNamespace(namespace, catalogName);
        try {
            String databaseName = getDatabaseNameFromNamespace(namespace);
            return catalog.listTables(databaseName).stream()
                    .map(table -> Identifier.of(namespace, table))
                    .toArray(Identifier[]::new);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchNamespaceException(namespace);
        }
    }

    @Override
    public void invalidateTable(Identifier ident) {
        catalog.invalidateTable(toIdentifier(ident, catalogName));
    }

    @Override
    public org.apache.spark.sql.connector.catalog.Table loadTable(Identifier ident)
            throws NoSuchTableException {
        return loadSparkTable(ident, Collections.emptyMap());
    }

    /**
     * Do not annotate with <code>@override</code> here to maintain compatibility with Spark 3.2-.
     */
    public SparkTable loadTable(Identifier ident, String version) throws NoSuchTableException {
        LOG.info("Time travel to version '{}'.", version);
        org.apache.spark.sql.connector.catalog.Table table =
                loadSparkTable(
                        ident, Collections.singletonMap(CoreOptions.SCAN_VERSION.key(), version));
        if (table instanceof SparkTable) {
            return (SparkTable) table;
        } else {
            throw new NoSuchTableException(ident);
        }
    }

    /**
     * Do not annotate with <code>@override</code> here to maintain compatibility with Spark 3.2-.
     *
     * <p>NOTE: Time unit of timestamp here is microsecond (see {@link
     * TableCatalog#loadTable(Identifier, long)}). But in SQL you should use seconds.
     */
    public SparkTable loadTable(Identifier ident, long timestamp) throws NoSuchTableException {
        // Paimon's timestamp use millisecond
        timestamp = timestamp / 1000;
        LOG.info("Time travel target timestamp is {} milliseconds.", timestamp);
        org.apache.spark.sql.connector.catalog.Table table =
                loadSparkTable(
                        ident,
                        Collections.singletonMap(
                                CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
                                String.valueOf(timestamp)));
        if (table instanceof SparkTable) {
            return (SparkTable) table;
        } else {
            throw new NoSuchTableException(ident);
        }
    }

    @Override
    public org.apache.spark.sql.connector.catalog.Table alterTable(
            Identifier ident, TableChange... changes) throws NoSuchTableException {
        List<SchemaChange> schemaChanges =
                Arrays.stream(changes)
                        .map(change -> toSchemaChange(ident, change))
                        .collect(Collectors.toList());
        try {
            catalog.alterTable(toIdentifier(ident, catalogName), schemaChanges, false);
            return loadTable(ident);
        } catch (Catalog.TableNotExistException e) {
            throw new NoSuchTableException(ident);
        } catch (Catalog.ColumnAlreadyExistException | Catalog.ColumnNotExistException e) {
            throw new RuntimeException(e);
        }
    }

    /** Spark separates generation expressions from StructField metadata in its V2 columns. */
    @Override
    public org.apache.spark.sql.connector.catalog.Table createTable(
            Identifier ident,
            Column[] columns,
            Transform[] partitions,
            Map<String, String> properties)
            throws TableAlreadyExistsException, NoSuchNamespaceException {
        return createTable(ident, generatedColumnSchema(columns), partitions, properties);
    }

    private static StructType generatedColumnSchema(Column[] columns) {
        StructField[] fields = CatalogV2Util.v2ColumnsToStructType(columns).fields();
        for (int i = 0; i < columns.length; i++) {
            if (columns[i].generationExpression() != null) {
                fields[i] =
                        new StructField(
                                fields[i].name(),
                                fields[i].dataType(),
                                fields[i].nullable(),
                                new MetadataBuilder()
                                        .withMetadata(fields[i].metadata())
                                        .putString(
                                                GENERATION_EXPRESSION_METADATA_KEY,
                                                columns[i].generationExpression())
                                        .build());
            }
        }
        return new StructType(fields);
    }

    @Override
    public org.apache.spark.sql.connector.catalog.Table createTable(
            Identifier ident,
            StructType schema,
            Transform[] partitions,
            Map<String, String> properties)
            throws TableAlreadyExistsException, NoSuchNamespaceException {
        if (disableCreateTableInDefaultDatabase
                && ident.namespace().length == 1
                && ident.namespace()[0].equals(defaultDatabase)) {
            throw new UnsupportedOperationException(
                    "Creating table in default database is disabled, please specify a database name.");
        }
        try {
            catalog.createTable(
                    toIdentifier(ident, catalogName),
                    toInitialSchema(schema, partitions, properties),
                    false);
            return loadTable(ident);
        } catch (Catalog.TableAlreadyExistException e) {
            throw new TableAlreadyExistsException(ident);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchNamespaceException(ident.namespace());
        } catch (NoSuchTableException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public boolean dropTable(Identifier ident) {
        try {
            catalog.dropTable(toIdentifier(ident, catalogName), false);
            return true;
        } catch (Catalog.TableNotExistException e) {
            return false;
        }
    }

    public void checkPartitionedFormatTableCtas(
            Identifier ident,
            @Nullable String provider,
            boolean partitioned,
            Map<String, String> properties) {
        if (partitioned
                && isFormatTable(provider)
                && !usePaimonFormatTableImplementation(
                        catalogName,
                        toIdentifier(ident, catalogName),
                        catalog.options(),
                        properties)) {
            throw new UnsupportedOperationException(
                    "Using CTAS or RTAS with a partitioned engine format table is not supported. "
                            + "Set 'format-table.implementation' to 'paimon'.");
        }
    }

    @Override
    public StagedTable stageCreate(
            Identifier ident,
            Column[] columns,
            Transform[] partitions,
            Map<String, String> properties)
            throws TableAlreadyExistsException, NoSuchNamespaceException {
        return stageCreate(ident, generatedColumnSchema(columns), partitions, properties);
    }

    @Override
    public StagedTable stageReplace(
            Identifier ident,
            Column[] columns,
            Transform[] partitions,
            Map<String, String> properties)
            throws NoSuchNamespaceException, NoSuchTableException {
        return stageReplace(ident, generatedColumnSchema(columns), partitions, properties);
    }

    @Override
    public StagedTable stageCreateOrReplace(
            Identifier ident,
            Column[] columns,
            Transform[] partitions,
            Map<String, String> properties)
            throws NoSuchNamespaceException {
        return stageCreateOrReplace(ident, generatedColumnSchema(columns), partitions, properties);
    }

    @Override
    public StagedTable stageCreate(
            Identifier ident,
            StructType schema,
            Transform[] partitions,
            Map<String, String> properties)
            throws TableAlreadyExistsException, NoSuchNamespaceException {
        return stageCreateDirectly(ident, schema, partitions, properties);
    }

    @Override
    public StagedTable stageReplace(
            Identifier ident,
            StructType schema,
            Transform[] partitions,
            Map<String, String> properties)
            throws NoSuchNamespaceException, NoSuchTableException {
        return stageReplaceInternal(ident, schema, partitions, properties);
    }

    @Override
    public StagedTable stageCreateOrReplace(
            Identifier ident,
            StructType schema,
            Transform[] partitions,
            Map<String, String> properties)
            throws NoSuchNamespaceException {
        try {
            return stageReplaceInternal(ident, schema, partitions, properties);
        } catch (NoSuchTableException e) {
            try {
                return stageCreate(ident, schema, partitions, properties);
            } catch (TableAlreadyExistsException ex) {
                throw new RuntimeException(ex);
            }
        }
    }

    private StagedTable stageReplaceInternal(
            Identifier ident,
            StructType schema,
            Transform[] partitions,
            Map<String, String> properties)
            throws NoSuchNamespaceException, NoSuchTableException {
        // Spark merges OPTIONS after TBLPROPERTIES, so do not let a value turn the guard off.
        boolean queryReadsTable = properties.containsKey(REPLACE_READS_TABLE);
        org.apache.paimon.catalog.Identifier tableIdent = toIdentifier(ident, catalogName);
        Map<String, String> loadOptions =
                getMergedOptions(catalogName, tableIdent, Collections.emptyMap());
        org.apache.paimon.catalog.CatalogUtils.checkNotBranch(
                withBranch(tableIdent, loadOptions.get(CoreOptions.BRANCH.key())), "replaceTable");
        org.apache.paimon.catalog.CatalogUtils.checkNotBranch(
                withBranch(tableIdent, properties.get(CoreOptions.BRANCH.key())), "replaceTable");
        Schema targetSchema = toInitialSchema(schema, partitions, properties);
        if (queryReadsTable) {
            checkReplacesDataTable(ident, tableIdent, targetSchema);
        }

        try {
            catalog.replaceTable(tableIdent, targetSchema, false);
            return new RollbackStagedTable(loadTable(ident), () -> {});
        } catch (Catalog.TableNotExistException e) {
            throw new NoSuchTableException(ident);
        } catch (UnsupportedOperationException e) {
            if (queryReadsTable) {
                throw cannotReplaceTableReadByQuery(ident, e);
            }
            // Catalog cannot replace in-place; fall back to drop+create, losing snapshot history.
            LOG.warn(
                    "Catalog {} does not support replaceTable, falling back to drop+create for {}.",
                    catalog.getClass().getName(),
                    tableIdent.getFullName(),
                    e);
            return stageReplaceByDropAndCreate(ident, tableIdent, targetSchema);
        }
    }

    private StagedTable stageReplaceByDropAndCreate(
            Identifier ident, org.apache.paimon.catalog.Identifier tableIdent, Schema targetSchema)
            throws NoSuchTableException, NoSuchNamespaceException {
        try {
            catalog.dropTable(tableIdent, false);
        } catch (Catalog.TableNotExistException e) {
            throw new NoSuchTableException(ident);
        }
        try {
            catalog.createTable(tableIdent, targetSchema, false);
        } catch (Catalog.TableAlreadyExistException e) {
            throw new RuntimeException(e);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchNamespaceException(ident.namespace());
        }
        return new RollbackStagedTable(loadTable(ident), () -> {});
    }

    /**
     * Rejects up front what {@link org.apache.paimon.catalog.CatalogUtils#replaceDropsTable}
     * reports the catalog would drop and re-create.
     */
    private void checkReplacesDataTable(
            Identifier ident, org.apache.paimon.catalog.Identifier tableIdent, Schema targetSchema)
            throws NoSuchTableException {
        // The catalog rejects these targets itself, before touching the table.
        if (org.apache.paimon.catalog.CatalogUtils.isTableInSystemDatabase(tableIdent)
                || tableIdent.getBranchName() != null) {
            return;
        }
        // The replacement acts on the catalog identifier, but loading the staged writer applies
        // session branch options. Refuse a self-read if those operations would use different
        // branches.
        String branch =
                getMergedOptions(catalogName, tableIdent, Collections.emptyMap())
                        .get(CoreOptions.BRANCH.key());
        if (!BranchManager.isMainBranch(BranchManager.normalizeBranch(branch))) {
            throw cannotReplaceTableReadByQuery(
                    ident,
                    new UnsupportedOperationException(
                            "The session branch option selects '" + branch + "' for the target."));
        }
        org.apache.paimon.table.Table existing;
        try {
            existing = catalog.getTable(tableIdent);
        } catch (Catalog.TableNotExistException e) {
            throw new NoSuchTableException(ident);
        }
        if (existing instanceof FileStoreTable) {
            String existingBranch = ((FileStoreTable) existing).snapshotManager().branch();
            if (!BranchManager.isMainBranch(existingBranch)) {
                throw cannotReplaceTableReadByQuery(
                        ident,
                        new UnsupportedOperationException(
                                "The existing table options select branch '"
                                        + existingBranch
                                        + "'."));
            }
        }
        // The catalog decides after adding its table defaults.
        Map<String, String> targetOptions =
                new HashMap<>(
                        org.apache.paimon.catalog.CatalogUtils.tableDefaultOptions(
                                catalog.options()));
        targetOptions.putAll(targetSchema.options());
        // A persisted branch also changes the staged writer's branch after the truncate.
        String targetBranch = BranchManager.normalizeBranch(CoreOptions.branch(targetOptions));
        if (!BranchManager.isMainBranch(targetBranch)) {
            throw cannotReplaceTableReadByQuery(
                    ident,
                    new UnsupportedOperationException(
                            "The replacement table options select branch '" + targetBranch + "'."));
        }
        if (org.apache.paimon.catalog.CatalogUtils.replaceDropsTable(existing, targetOptions)) {
            // Keep the catalog's own error for a table it refuses to replace at all.
            org.apache.paimon.catalog.CatalogUtils.checkNotLakeStreamTable(
                    existing, tableIdent, "replaceTable");
            String reason =
                    existing instanceof FileStoreTable
                            ? "Replacing it with a table of type '"
                                    + Options.fromMap(targetOptions).get(TYPE)
                                    + "' drops and re-creates it."
                            : "A table that is not a Paimon data table is replaced by dropping"
                                    + " and re-creating it.";
            throw cannotReplaceTableReadByQuery(ident, new UnsupportedOperationException(reason));
        }
    }

    private static UnsupportedOperationException cannotReplaceTableReadByQuery(
            Identifier ident, UnsupportedOperationException cause) {
        String reason = cause.getMessage() == null ? cause.toString() : cause.getMessage();
        return new UnsupportedOperationException(
                String.format(
                        "Cannot replace table %s because the replacement query reads from the "
                                + "same table and the catalog cannot replace it in place. "
                                + "Write the query result to a temporary table first. Cause: %s",
                        ident, reason),
                cause);
    }

    private SchemaChange toSchemaChange(Identifier ident, TableChange change) {
        if (change instanceof TableChange.SetProperty) {
            TableChange.SetProperty set = (TableChange.SetProperty) change;
            validateAlterProperty(set.property());
            if (set.property().equals(TableCatalog.PROP_COMMENT)) {
                return SchemaChange.updateComment(set.value());
            } else if (set.property().equals(CoreOptions.BUCKET_KEY.key())) {
                // Same reasoning as in `toInitialSchema`; `primary-key` cannot reach here because
                // `validateAlterProperty` rejects altering it.
                return SchemaChange.setOption(
                        set.property(), resolveColumnNameList(set.value(), fieldNames(ident)));
            } else {
                return SchemaChange.setOption(set.property(), set.value());
            }
        } else if (change instanceof TableChange.RemoveProperty) {
            TableChange.RemoveProperty remove = (TableChange.RemoveProperty) change;
            validateAlterProperty(remove.property());
            if (remove.property().equals(TableCatalog.PROP_COMMENT)) {
                return SchemaChange.updateComment(null);
            } else {
                return SchemaChange.removeOption(remove.property());
            }
        } else if (change instanceof TableChange.AddColumn) {
            TableChange.AddColumn add = (TableChange.AddColumn) change;
            SchemaChange.Move move = getMove(add.position(), add.fieldNames());
            checkNoDefaultValue(add);
            return SchemaChange.addColumn(
                    add.fieldNames(),
                    toPaimonType(add.dataType()).copy(add.isNullable()),
                    add.comment(),
                    move);
        } else if (change instanceof TableChange.RenameColumn) {
            TableChange.RenameColumn rename = (TableChange.RenameColumn) change;
            return SchemaChange.renameColumn(rename.fieldNames(), rename.newName());
        } else if (change instanceof TableChange.DeleteColumn) {
            TableChange.DeleteColumn delete = (TableChange.DeleteColumn) change;
            return SchemaChange.dropColumn(delete.fieldNames());
        } else if (change instanceof TableChange.UpdateColumnType) {
            TableChange.UpdateColumnType update = (TableChange.UpdateColumnType) change;
            return SchemaChange.updateColumnType(
                    update.fieldNames(), toPaimonType(update.newDataType()), true);
        } else if (change instanceof TableChange.UpdateColumnNullability) {
            TableChange.UpdateColumnNullability update =
                    (TableChange.UpdateColumnNullability) change;
            return SchemaChange.updateColumnNullability(update.fieldNames(), update.nullable());
        } else if (change instanceof TableChange.UpdateColumnComment) {
            TableChange.UpdateColumnComment update = (TableChange.UpdateColumnComment) change;
            return SchemaChange.updateColumnComment(update.fieldNames(), update.newComment());
        } else if (change instanceof TableChange.UpdateColumnPosition) {
            TableChange.UpdateColumnPosition update = (TableChange.UpdateColumnPosition) change;
            SchemaChange.Move move = getMove(update.position(), update.fieldNames());
            return SchemaChange.updateColumnPosition(move);
        } else if (isUpdateColumnDefaultValue(change)) {
            return toUpdateColumnDefaultValue(change);
        } else {
            throw new UnsupportedOperationException(
                    "Change is not supported: " + change.getClass());
        }
    }

    private static SchemaChange.Move getMove(
            TableChange.ColumnPosition columnPosition, String[] fieldNames) {
        SchemaChange.Move move = null;
        if (columnPosition instanceof TableChange.First) {
            move = SchemaChange.Move.first(fieldNames[0]);
        } else if (columnPosition instanceof TableChange.After) {
            move =
                    SchemaChange.Move.after(
                            fieldNames[0], ((TableChange.After) columnPosition).column());
        }
        return move;
    }

    private StagedTable stageCreateDirectly(
            Identifier ident,
            StructType schema,
            Transform[] partitions,
            Map<String, String> properties)
            throws TableAlreadyExistsException, NoSuchNamespaceException {
        org.apache.spark.sql.connector.catalog.Table table =
                createTable(ident, schema, partitions, properties);
        if (table == null) {
            try {
                table = loadTable(ident);
            } catch (NoSuchTableException e) {
                throw new RuntimeException(e);
            }
        }
        return new RollbackStagedTable(table, () -> dropTable(ident));
    }

    private Schema toInitialSchema(
            StructType schema, Transform[] partitions, Map<String, String> properties) {
        Map<String, String> normalizedProperties = new HashMap<>(properties);
        List<String> blobFields = CoreOptions.blobField(properties);
        Set<String> blobDescriptorFields = new CoreOptions(properties).blobDescriptorField();
        List<String> blobViewFields = CoreOptions.blobViewField(properties);
        String provider = properties.get(TableCatalog.PROP_PROVIDER);
        if (!usePaimon(provider)) {
            if (isFormatTable(provider)) {
                normalizedProperties.put(TYPE.key(), FORMAT_TABLE.toString());
                normalizedProperties.put(FILE_FORMAT.key(), provider.toLowerCase(Locale.ROOT));
            } else {
                throw new UnsupportedOperationException(
                        String.format(
                                "Provider '%s' is not supported by catalog '%s' (implementation: %s). Supported providers: [paimon, %s]",
                                provider,
                                catalogName,
                                getClass().getSimpleName(),
                                SparkSource.FORMAT_NAMES().mkString(", ")));
            }
        }
        normalizedProperties.remove(TableCatalog.PROP_PROVIDER);
        normalizedProperties.remove(REPLACE_READS_TABLE);
        // Spark also copies OPTIONS with this prefix.
        normalizedProperties.remove(TableCatalog.OPTION_PREFIX + REPLACE_READS_TABLE);
        normalizedProperties.remove(PRIMARY_KEY_IDENTIFIER);
        normalizedProperties.remove(TableCatalog.PROP_COMMENT);
        if (normalizedProperties.containsKey(TableCatalog.PROP_LOCATION)) {
            String path = normalizedProperties.remove(TableCatalog.PROP_LOCATION);
            normalizedProperties.put(CoreOptions.PATH.key(), path);
        }
        String pkAsString = properties.get(PRIMARY_KEY_IDENTIFIER);
        List<String> primaryKeys =
                pkAsString == null
                        ? Collections.emptyList()
                        : Arrays.stream(pkAsString.split(","))
                                .map(String::trim)
                                .collect(Collectors.toList());

        // `primary-key` and `bucket-key` are plain strings in TBLPROPERTIES, so unlike the
        // partition columns -- which Spark's analyzer has already resolved -- they reach Paimon
        // exactly as the user typed them and are then matched against the schema exactly. Resolve
        // them here so that they follow the session's `spark.sql.caseSensitive` semantics, the same
        // way every other identifier in the statement does.
        List<String> fieldNames =
                Arrays.stream(schema.fields()).map(StructField::name).collect(Collectors.toList());
        primaryKeys = resolveColumnNames(primaryKeys, fieldNames);
        String bucketKey = normalizedProperties.get(CoreOptions.BUCKET_KEY.key());
        if (bucketKey != null) {
            normalizedProperties.put(
                    CoreOptions.BUCKET_KEY.key(), resolveColumnNameList(bucketKey, fieldNames));
        }
        Set<String> vectorFields = CoreOptions.vectorField(properties, fieldNames);

        Schema.Builder schemaBuilder =
                Schema.newBuilder()
                        .options(normalizedProperties)
                        .primaryKey(primaryKeys)
                        .partitionKeys(convertPartitionTransforms(partitions))
                        .comment(properties.getOrDefault(TableCatalog.PROP_COMMENT, null));

        for (StructField field : schema.fields()) {
            String name = field.name();
            DataType type;
            if (blobDescriptorFields.contains(name) || blobViewFields.contains(name)) {
                type = toBlobType(field, false);
            } else if (blobFields.contains(name)) {
                type = toBlobType(field, true);
            } else if (vectorFields.contains(name)) {
                type = toVectorType(field, properties);
            } else {
                type = toPaimonType(field.dataType()).copy(field.nullable());
            }
            String comment = field.getComment().getOrElse(() -> null);
            String generationExpression =
                    field.metadata().contains(GENERATION_EXPRESSION_METADATA_KEY)
                            ? field.metadata().getString(GENERATION_EXPRESSION_METADATA_KEY)
                            : null;
            if (generationExpression != null) {
                try {
                    generationExpression =
                            PaimonGeneratedColumn.expressionSql(
                                    SparkSession.active()
                                            .sessionState()
                                            .sqlParser()
                                            .parseExpression(generationExpression));
                } catch (ParseException e) {
                    throw new IllegalArgumentException(
                            "Invalid generation expression: " + generationExpression, e);
                }
                generationExpression =
                        GeneratedColumn.normalizeExpression(
                                generationExpression,
                                SparkTypeUtils.toPaimonRowType(schema),
                                source ->
                                        resolveColumnNames(
                                                        Collections.singletonList(source),
                                                        fieldNames)
                                                .get(0));
            }
            schemaBuilder.column(
                    name,
                    type,
                    comment,
                    field.metadata().contains(CURRENT_DEFAULT_COLUMN_METADATA_KEY)
                            ? DefaultValueConverter.toPaimonDefaultValue(
                                    field.metadata().getString(CURRENT_DEFAULT_COLUMN_METADATA_KEY))
                            : null,
                    generationExpression);
        }
        return schemaBuilder.build();
    }

    private static DataType toVectorType(StructField field, Map<String, String> properties) {
        checkArgument(
                field.dataType() instanceof ArrayType,
                "The type of vector field '%s' must be array, but is %s.",
                field.name(),
                field.dataType().catalogString());
        ArrayType arrayType = (ArrayType) field.dataType();

        String dimKey = String.format("field.%s.vector-dim", field.name());
        checkArgument(
                properties.containsKey(dimKey),
                "When setting '%s', you must also set '%s'.",
                CoreOptions.VECTOR_FIELD.key(),
                dimKey);
        String vectorDim = properties.get(dimKey);
        checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(vectorDim),
                "Expected an integer for '%s', but got empty value.",
                dimKey);

        int dim;
        try {
            dim = Integer.parseInt(vectorDim.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Expected an integer for '%s', but got: %s.", dimKey, vectorDim));
        }
        return new VectorType(field.nullable(), dim, toPaimonType(arrayType.elementType()));
    }

    private static DataType toBlobType(StructField field, boolean allowNested) {
        org.apache.spark.sql.types.DataType sparkType = field.dataType();
        if (sparkType instanceof BinaryType) {
            return new BlobType(field.nullable());
        }
        if (sparkType instanceof ArrayType) {
            checkArgument(
                    allowNested,
                    "ARRAY<BLOB> is only supported by '" + CoreOptions.BLOB_FIELD.key() + "'.");
            ArrayType arrayType = (ArrayType) sparkType;
            checkArgument(
                    arrayType.elementType() instanceof BinaryType,
                    "The element type of array blob field must be binary");
            return new org.apache.paimon.types.ArrayType(
                    field.nullable(), new BlobType(arrayType.containsNull()));
        }
        if (sparkType instanceof org.apache.spark.sql.types.MapType) {
            checkArgument(
                    allowNested,
                    "MAP<X, BLOB> is only supported by '" + CoreOptions.BLOB_FIELD.key() + "'.");
            org.apache.spark.sql.types.MapType mapType =
                    (org.apache.spark.sql.types.MapType) sparkType;
            checkArgument(
                    mapType.valueType() instanceof BinaryType,
                    "The value type of a MAP<X, BLOB> field must be binary");
            return new org.apache.paimon.types.MapType(
                    field.nullable(),
                    toPaimonType(mapType.keyType()).copy(false),
                    new BlobType(mapType.valueContainsNull()));
        }
        throw new IllegalArgumentException(
                "The type of blob field must be binary, array of binary, or map with binary values");
    }

    /** Column names of the table as it exists now, or empty if it cannot be loaded. */
    private List<String> fieldNames(Identifier ident) {
        if (SQLConf.get().caseSensitiveAnalysis()) {
            // The names are used verbatim in that case, so skip loading the table.
            return Collections.emptyList();
        }
        try {
            return catalog.getTable(toIdentifier(ident, catalogName)).rowType().getFieldNames();
        } catch (Catalog.TableNotExistException e) {
            return Collections.emptyList();
        }
    }

    /**
     * Rewrites {@code names} to the way the columns are actually spelled in the schema, following
     * the session's case-sensitivity setting. A name that matches no column is passed through
     * untouched so that Paimon's own validation reports it.
     */
    private static List<String> resolveColumnNames(List<String> names, List<String> fieldNames) {
        if (names.isEmpty() || SQLConf.get().caseSensitiveAnalysis()) {
            return names;
        }
        Map<String, String> lowerToActual = new HashMap<>();
        for (String fieldName : fieldNames) {
            // A schema with two columns differing only in case cannot exist under
            // case-insensitive analysis, so the first match is the only match.
            lowerToActual.putIfAbsent(fieldName.toLowerCase(Locale.ROOT), fieldName);
        }
        return names.stream()
                .map(name -> lowerToActual.getOrDefault(name.toLowerCase(Locale.ROOT), name))
                .collect(Collectors.toList());
    }

    /** {@link #resolveColumnNames} for a comma separated option value such as `bucket-key`. */
    private static String resolveColumnNameList(String value, List<String> fieldNames) {
        List<String> names =
                Arrays.stream(value.split(",")).map(String::trim).collect(Collectors.toList());
        return String.join(",", resolveColumnNames(names, fieldNames));
    }

    private void validateAlterProperty(String alterKey) {
        if (PRIMARY_KEY_IDENTIFIER.equals(alterKey)) {
            throw new UnsupportedOperationException("Alter primary key is not supported");
        }
        if (MATERIALIZED_TABLE_DEFINITION_QUERY.key().equals(alterKey)) {
            throw new UnsupportedOperationException(
                    "Recreate the materialized view to change its query definition.");
        }
    }

    @Override
    public void renameTable(Identifier oldIdent, Identifier newIdent)
            throws NoSuchTableException, TableAlreadyExistsException {
        try {
            catalog.renameTable(
                    toIdentifier(oldIdent, catalogName),
                    toIdentifier(removeCatalogName(newIdent, catalogName), catalogName),
                    false);
        } catch (Catalog.TableNotExistException e) {
            throw new NoSuchTableException(oldIdent);
        } catch (Catalog.TableAlreadyExistException e) {
            throw new TableAlreadyExistsException(newIdent);
        }
    }

    // ======================= Function methods ===============================

    @Override
    public Identifier[] listFunctions(String[] namespace) throws NoSuchNamespaceException {
        if (isSystemFunctionNamespace(namespace)) {
            List<Identifier> result = new ArrayList<>();
            PaimonFunctions.names().forEach(name -> result.add(Identifier.of(namespace, name)));
            return result.toArray(new Identifier[0]);
        } else if (isDatabaseFunctionNamespace(namespace)) {
            List<Identifier> result = new ArrayList<>();
            String databaseName = getDatabaseNameFromNamespace(namespace);
            try {
                catalog.listFunctions(databaseName)
                        .forEach(name -> result.add(Identifier.of(namespace, name)));
            } catch (Catalog.DatabaseNotExistException e) {
                throw new NoSuchNamespaceException(namespace);
            }
            return result.toArray(new Identifier[0]);
        }
        throw new NoSuchNamespaceException(namespace);
    }

    @Override
    public UnboundFunction loadFunction(Identifier ident) throws NoSuchFunctionException {
        String[] namespace = ident.namespace();
        if (isSystemFunctionNamespace(namespace)) {
            UnboundFunction func = PaimonFunctions.load(ident.name(), catalogName);
            if (func != null) {
                return func;
            }
        } else if (isDatabaseFunctionNamespace(namespace)) {
            try {
                Function paimonFunction = catalog.getFunction(toIdentifier(ident, catalogName));
                FunctionDefinition functionDefinition =
                        paimonFunction.definition(FUNCTION_DEFINITION_NAME);
                if (functionDefinition instanceof FunctionDefinition.LambdaFunctionDefinition) {
                    FunctionDefinition.LambdaFunctionDefinition lambdaFunctionDefinition =
                            (FunctionDefinition.LambdaFunctionDefinition) functionDefinition;
                    if (paimonFunction.returnParams().isPresent()) {
                        List<DataField> dataFields = paimonFunction.returnParams().get();
                        if (dataFields.size() == 1) {
                            DataField dataField = dataFields.get(0);
                            return new LambdaScalarFunction(
                                    ident.name(),
                                    CatalogUtils.paimonType2SparkType(dataField.type()),
                                    CatalogUtils.paimonType2JavaType(dataField.type()),
                                    lambdaFunctionDefinition.definition());
                        } else {
                            throw new UnsupportedOperationException(
                                    "outParams size > 1 is not supported");
                        }
                    }
                }
            } catch (Catalog.FunctionNotExistException e) {
                throw new NoSuchFunctionException(ident);
            }
        }

        throw new NoSuchFunctionException(ident);
    }

    private boolean isSystemFunctionNamespace(String[] namespace) {
        // Allow for empty namespace, as Spark's bucket join will use `bucket` function with empty
        // namespace to generate transforms for partitioning.
        return namespace.length == 0 || isSystemNamespace(namespace);
    }

    private boolean isDatabaseFunctionNamespace(String[] namespace) {
        return namespace.length == 1 && namespaceExists(namespace);
    }

    private PaimonV1FunctionRegistry v1FunctionRegistry() {
        assert v1FunctionRegistry != null;
        return v1FunctionRegistry;
    }

    @Override
    public boolean v1FunctionEnabled() {
        return v1FunctionEnabled;
    }

    @Override
    public Function getFunction(FunctionIdentifier funcIdent) throws Exception {
        return paimonCatalog()
                .getFunction(FunctionIdentifierConverter.toPaimonIdentifier(funcIdent));
    }

    @Override
    public void createV1Function(Function function, boolean ignoreIfExists) throws Exception {
        paimonCatalog().createFunction(function.identifier(), function, ignoreIfExists);
    }

    @Override
    public boolean v1FunctionRegistered(FunctionIdentifier funcIdent) {
        return v1FunctionRegistry().isRegistered(funcIdent);
    }

    @Override
    public Expression registerAndResolveV1Function(
            UnResolvedPaimonV1Function unresolvedV1Function) {
        return v1FunctionRegistry().registerAndResolveFunction(unresolvedV1Function);
    }

    @Override
    public void dropV1Function(FunctionIdentifier funcIdent, boolean ifExists) throws Exception {
        v1FunctionRegistry().unregisterFunction(funcIdent);
        paimonCatalog()
                .dropFunction(FunctionIdentifierConverter.toPaimonIdentifier(funcIdent), ifExists);
    }

    // ======================= Tools methods ===============================

    protected org.apache.spark.sql.connector.catalog.Table loadSparkTable(
            Identifier ident, Map<String, String> extraOptions) throws NoSuchTableException {
        try {
            org.apache.paimon.catalog.Identifier tblIdent = toIdentifier(ident, catalogName);
            Map<String, String> options = getMergedOptions(catalogName, tblIdent, extraOptions);
            // Resolve the branch before loading the table so its schema and data agree.
            tblIdent = withBranch(tblIdent, options.remove(CoreOptions.BRANCH.key()));
            org.apache.paimon.table.Table table = catalog.getTable(tblIdent);
            String definitionKey = MATERIALIZED_TABLE_DEFINITION_QUERY.key();
            String definition = table.options().get(definitionKey);
            if (table instanceof FileStoreTable
                    && ((FileStoreTable) table).coreOptions().type() == MATERIALIZED_TABLE
                    && !StringUtils.isNullOrWhitespaceOnly(definition)) {
                // The stored query takes precedence over session and scan options.
                options.put(definitionKey, definition);
                return new SparkMaterializedViewTable(((FileStoreTable) table).copy(options));
            }
            if (!options.isEmpty()) {
                table = table.copy(options);
            }
            if (table instanceof FormatTable) {
                return toSparkFormatTable(ident, (FormatTable) table);
            } else if (table instanceof IcebergTable) {
                return new SparkIcebergTable(table);
            } else if (table instanceof LanceTable) {
                return new SparkLanceTable(table);
            } else if (table instanceof ObjectTable) {
                return new SparkObjectTable((ObjectTable) table);
            } else {
                // Access the Scala companion object explicitly: Scala's static forwarder for
                // `SparkTable.of` is not reliably emitted on all toolchains (observed missing in
                // the shaded `paimon-spark-3.3_2.12` jar, producing NoSuchMethodError at spark-sql
                // startup). Going through MODULE$ always resolves to the companion's method.
                return SparkTable$.MODULE$.of(table);
            }
        } catch (Catalog.TableNotExistException e) {
            throw new NoSuchTableException(ident);
        } catch (Exception e) {
            // For SQL-on-file queries (e.g. SELECT * FROM parquet.`path`),
            // swallow the exception to let Spark's ResolveSQLOnFile handle it.
            if (isFileFormatNamespace(ident)) {
                throw new NoSuchTableException(ident);
            }
            throw e;
        }
    }

    /** Check if the identifier's namespace refers to a Spark FileFormat data source. */
    private static boolean isFileFormatNamespace(Identifier ident) {
        if (ident.namespace().length != 1) {
            return false;
        }
        try {
            SparkSession spark = SparkSession.active();
            Class<?> cls =
                    DataSource.lookupDataSource(ident.namespace()[0], spark.sessionState().conf());
            return FileFormat.class.isAssignableFrom(cls)
                    || cls.newInstance() instanceof FileDataSourceV2;
        } catch (Exception e) {
            return false;
        }
    }

    protected List<String> convertPartitionTransforms(Transform[] transforms) {
        List<String> partitionColNames = new ArrayList<>(transforms.length);
        for (Transform transform : transforms) {
            if (!(transform instanceof IdentityTransform)) {
                throw new UnsupportedOperationException(
                        "Unsupported partition transform: " + transform);
            }
            NamedReference ref = ((IdentityTransform) transform).ref();
            if (!(ref instanceof FieldReference || ref.fieldNames().length != 1)) {
                throw new UnsupportedOperationException(
                        "Unsupported partition transform: " + transform);
            }
            partitionColNames.add(ref.fieldNames()[0]);
        }
        return partitionColNames;
    }

    private PropertyChange toPropertyChange(NamespaceChange change) {
        if (change instanceof NamespaceChange.SetProperty) {
            NamespaceChange.SetProperty set = (NamespaceChange.SetProperty) change;
            return PropertyChange.setProperty(set.property(), set.value());
        } else if (change instanceof NamespaceChange.RemoveProperty) {
            NamespaceChange.RemoveProperty remove = (NamespaceChange.RemoveProperty) change;
            return PropertyChange.removeProperty(remove.property());

        } else {
            throw new UnsupportedOperationException(
                    "Change is not supported: " + change.getClass());
        }
    }

    private String getDatabaseNameFromNamespace(String[] namespace) {
        return namespace[0];
    }
}
