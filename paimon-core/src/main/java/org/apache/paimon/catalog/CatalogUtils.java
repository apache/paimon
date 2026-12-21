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
import org.apache.paimon.TableType;
import org.apache.paimon.format.csv.CsvOptions;
import org.apache.paimon.format.json.JsonOptions;
import org.apache.paimon.format.text.TextOptions;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.rest.RESTCatalog;
import org.apache.paimon.rest.exceptions.NotImplementedException;
import org.apache.paimon.schema.ColumnDirectiveUtils;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableSnapshot;
import org.apache.paimon.table.format.FormatTablePartitionManager;
import org.apache.paimon.table.iceberg.IcebergTable;
import org.apache.paimon.table.lance.LanceTable;
import org.apache.paimon.table.object.ObjectTable;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.system.AllPartitionsTable;
import org.apache.paimon.table.system.AllTableOptionsTable;
import org.apache.paimon.table.system.AllTablesTable;
import org.apache.paimon.table.system.CatalogOptionsTable;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static org.apache.paimon.CoreOptions.AUTO_CREATE;
import static org.apache.paimon.CoreOptions.FORMAT_TABLE_IMPLEMENTATION;
import static org.apache.paimon.CoreOptions.PARTITION_DEFAULT_NAME;
import static org.apache.paimon.CoreOptions.PARTITION_GENERATE_LEGACY_NAME;
import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.CoreOptions.PRIMARY_KEY;
import static org.apache.paimon.catalog.Catalog.SYSTEM_DATABASE_NAME;
import static org.apache.paimon.catalog.Catalog.TABLE_DEFAULT_OPTION_PREFIX;
import static org.apache.paimon.options.OptionsUtils.convertToPropertiesPrefixKey;
import static org.apache.paimon.table.system.AllPartitionsTable.ALL_PARTITIONS;
import static org.apache.paimon.table.system.AllTableOptionsTable.ALL_TABLE_OPTIONS;
import static org.apache.paimon.table.system.AllTablesTable.ALL_TABLES;
import static org.apache.paimon.table.system.CatalogOptionsTable.CATALOG_OPTIONS;
import static org.apache.paimon.utils.DefaultValueUtils.validateDefaultValue;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Utils for {@link Catalog}. */
public class CatalogUtils {

    public static Path path(String warehouse, String database, String table) {
        return new Path(String.format("%s/%s.db/%s", warehouse, database, table));
    }

    public static String stringifyPath(String warehouse, String database, String table) {
        return String.format("%s/%s.db/%s", warehouse, database, table);
    }

    public static String warehouse(String path) {
        return new Path(path).getParent().getParent().toString();
    }

    public static String database(Path path) {
        return SchemaManager.identifierFromPath(path.toString(), false).getDatabaseName();
    }

    public static String database(String path) {
        return SchemaManager.identifierFromPath(path, false).getDatabaseName();
    }

    public static String table(Path path) {
        return SchemaManager.identifierFromPath(path.toString(), false).getObjectName();
    }

    public static String table(String path) {
        return SchemaManager.identifierFromPath(path, false).getObjectName();
    }

    public static Map<String, String> tableDefaultOptions(Map<String, String> options) {
        return convertToPropertiesPrefixKey(options, TABLE_DEFAULT_OPTION_PREFIX);
    }

    public static boolean isSystemDatabase(String database) {
        return SYSTEM_DATABASE_NAME.equals(database);
    }

    /** Validate database cannot be a system database. */
    public static void checkNotSystemDatabase(String database) {
        if (isSystemDatabase(database)) {
            throw new Catalog.ProcessSystemDatabaseException();
        }
    }

    public static boolean isTableInSystemDatabase(Identifier identifier) {
        return isSystemDatabase(identifier.getDatabaseName()) || identifier.isSystemTable();
    }

    public static void checkNotSystemTable(Identifier identifier, String method) {
        if (isTableInSystemDatabase(identifier)) {
            throw new IllegalArgumentException(
                    String.format(
                            "Cannot '%s' for system table '%s', please use data table.",
                            method, identifier));
        }
    }

    public static void checkNotBranch(Identifier identifier, String method) {
        if (identifier.getBranchName() != null) {
            throw new IllegalArgumentException(
                    String.format(
                            "Cannot '%s' for branch table '%s', "
                                    + "please modify the table with the default branch.",
                            method, identifier));
        }
    }

    /**
     * Rejects the operation on a lake-stream table: its identifier is what resolves the
     * corresponding table in the Lakestream Store, and the store may still hold data that has not
     * been tiered into Paimon.
     */
    public static void checkNotLakeStreamTable(Table table, Identifier identifier, String method) {
        if (Options.fromMap(table.options()).get(CoreOptions.LAKE_STREAM_ENABLED)) {
            throw new IllegalArgumentException(
                    String.format(
                            "Cannot '%s' for lake-stream table '%s', the table identifier is used "
                                    + "to resolve the corresponding table in the Lakestream Store. "
                                    + "Please set '%s' to false first.",
                            method, identifier, CoreOptions.LAKE_STREAM_ENABLED.key()));
        }
    }

    public static void validateCreateTable(Schema schema, boolean dataTokenEnabled) {
        Options options = Options.fromMap(schema.options());
        checkArgument(
                !options.get(AUTO_CREATE),
                "The value of %s property should be %s.",
                AUTO_CREATE.key(),
                Boolean.FALSE);
        checkArgument(
                options.get(CoreOptions.TARGET_FILE_ROW_NUM) > 0,
                "%s should be at least 1.",
                CoreOptions.TARGET_FILE_ROW_NUM.key());

        TableType tableType = options.get(CoreOptions.TYPE);
        if (tableType.equals(TableType.FORMAT_TABLE)) {
            validateFormatTableOptions(options, dataTokenEnabled);
        }
        SchemaValidation.validateQueryAuthTableType(
                tableType, options.get(CoreOptions.QUERY_AUTH_ENABLED));
        for (DataField field : schema.fields()) {
            checkArgument(
                    field.generationExpression() == null || tableType == TableType.TABLE,
                    "Generated columns are only supported for native Paimon tables.");
            validateDefaultValue(field.type(), field.defaultValue());
        }
    }

    /**
     * Validate a target {@link Schema} before creating a new table (including drop-and-create
     * replacement) against the given {@link Catalog}.
     */
    public static void validateCreateTableTarget(
            Catalog catalog, Identifier identifier, Schema schema) {
        Catalog rootCatalog = DelegateCatalog.rootCatalog(catalog);
        if (rootCatalog instanceof AbstractCatalog) {
            ((AbstractCatalog) rootCatalog).validateCreateTableTarget(identifier, schema);
            return;
        }
        if (rootCatalog instanceof RESTCatalog) {
            ((RESTCatalog) rootCatalog).validateCreateTableTarget(identifier, schema);
            return;
        }
        checkNotBranch(identifier, "createTable");
        checkNotSystemTable(identifier, "createTable");
        Schema candidate =
                new Schema(
                        schema.fields(),
                        schema.partitionKeys(),
                        schema.primaryKeys(),
                        new HashMap<>(schema.options()),
                        schema.comment());
        validateCreateTable(candidate, false);
        TableType targetType = Options.fromMap(candidate.options()).get(CoreOptions.TYPE);
        if (targetType == TableType.TABLE || targetType == TableType.MATERIALIZED_TABLE) {
            validateCreateFileStoreSchema(
                    null,
                    syntheticTablePath(identifier),
                    TableSchema.create(0, ColumnDirectiveUtils.applyDirectives(candidate)));
        }
    }

    /**
     * Validate a standalone {@link TableSchema} for a freshly created FileStore table (including
     * drop-and-create replacement), covering schema rules and runtime store construction.
     */
    public static void validateCreateFileStoreSchema(
            @Nullable FileIO fileIO, Path tablePath, TableSchema tableSchema) {
        SchemaValidation.validateCreateTableSchema(tableSchema);
        validateFileStoreRuntimeSchema(fileIO, tablePath, tableSchema);
    }

    /** Validate runtime {@link org.apache.paimon.FileStore} construction without disk I/O. */
    public static void validateFileStoreRuntimeSchema(
            @Nullable FileIO fileIO, Path tablePath, TableSchema tableSchema) {
        FileStoreTableFactory.createWithoutFallbackBranch(
                        fileIO, tablePath, tableSchema, new Options(), CatalogEnvironment.empty())
                .store();
    }

    public static Path syntheticTablePath(Identifier identifier) {
        return new Path(
                String.format(
                        "/%s%s/%s",
                        identifier.getDatabaseName(),
                        Catalog.DB_SUFFIX,
                        identifier.getTableName()));
    }

    private static void validateFormatTableOptions(Options options, boolean dataTokenEnabled) {
        checkArgument(
                options.get(PRIMARY_KEY) == null,
                "Cannot define %s for format table.",
                PRIMARY_KEY.key());
        if (dataTokenEnabled && options.get(PATH) == null) {
            checkArgument(
                    options.get(FORMAT_TABLE_IMPLEMENTATION)
                            != CoreOptions.FormatTableImplementation.ENGINE,
                    "Cannot define %s is engine for format table when data token is enabled and not define %s.",
                    FORMAT_TABLE_IMPLEMENTATION.key(),
                    PATH.key());
        }

        String format = options.get(CoreOptions.FILE_FORMAT);
        if ("csv".equalsIgnoreCase(format)) {
            checkArgument(
                    !options.get(CsvOptions.FIELD_DELIMITER).isEmpty(),
                    "%s must not be empty.",
                    CsvOptions.FIELD_DELIMITER.key());
            checkArgument(
                    !options.get(CsvOptions.LINE_DELIMITER).isEmpty(),
                    "%s must not be empty.",
                    CsvOptions.LINE_DELIMITER.key());
            checkArgument(
                    !options.get(CsvOptions.QUOTE_CHARACTER).isEmpty(),
                    "%s must not be empty.",
                    CsvOptions.QUOTE_CHARACTER.key());
            checkArgument(
                    !options.get(CsvOptions.ESCAPE_CHARACTER).isEmpty(),
                    "%s must not be empty.",
                    CsvOptions.ESCAPE_CHARACTER.key());
        } else if ("json".equalsIgnoreCase(format)) {
            checkArgument(
                    !options.get(JsonOptions.LINE_DELIMITER).isEmpty(),
                    "%s must not be empty.",
                    JsonOptions.LINE_DELIMITER.key());
        } else if ("text".equalsIgnoreCase(format)) {
            checkArgument(
                    !options.get(TextOptions.LINE_DELIMITER).isEmpty(),
                    "%s must not be empty.",
                    TextOptions.LINE_DELIMITER.key());
        }
    }

    /** Validate options which are specific to a Format Table with catalog-managed partitions. */
    public static void validateCatalogManagedPartitionOptions(Map<String, String> tableOptions) {
        validateCatalogManagedPartitionOptions(Options.fromMap(tableOptions));
    }

    private static void validateCatalogManagedPartitionOptions(Options options) {
        // The caller has already established that this is a format table with catalog-managed
        // partitions; only the engine implementation is incompatible with them.
        checkArgument(
                options.get(FORMAT_TABLE_IMPLEMENTATION)
                        != CoreOptions.FormatTableImplementation.ENGINE,
                "Cannot combine catalog-managed partitions (%s=true) with %s=engine: the engine "
                        + "implementation reads the table directory itself.",
                CoreOptions.METASTORE_PARTITIONED_TABLE.key(),
                FORMAT_TABLE_IMPLEMENTATION.key());
    }

    /**
     * Validate a create or replace request that asks for catalog-managed partitions on a Format
     * Table: the option combination must be valid and the table must be internal. Only the REST
     * catalog calls this; other catalogs keep treating the option as inert.
     */
    public static void validateCatalogManagedFormatTablePartitions(
            Identifier identifier, Map<String, String> tableOptions, boolean isExternal) {
        CoreOptions options = CoreOptions.fromMap(tableOptions);
        if (options.type() != TableType.FORMAT_TABLE || !options.partitionedTableInMetastore()) {
            return;
        }
        validateCatalogManagedPartitionOptions(Options.fromMap(tableOptions));
        checkArgument(
                !isExternal,
                "Catalog-managed partitions are only supported for internal tables, but format table %s is external.",
                identifier.getFullName());
    }

    public static void validateNamePattern(Catalog catalog, String namePattern) {
        if (Objects.nonNull(namePattern) && !catalog.supportsListByPattern()) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Current catalog %s does not support name pattern filter.",
                            catalog.getClass().getSimpleName()));
        }
    }

    public static void validateTableType(Catalog catalog, String tableType) {
        if (Objects.nonNull(tableType) && !catalog.supportsListTableByType()) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Current catalog %s does not support table type filter.",
                            catalog.getClass().getSimpleName()));
        }
    }

    public static List<Partition> listPartitionsFromFileSystem(Table table) {
        return listPartitionsFromFileSystem(table, null);
    }

    public static List<Partition> listPartitionsFromFileSystem(
            Table table, @Nullable List<Map<String, String>> partitionSpecs) {
        Options options = Options.fromMap(table.options());
        InternalRowPartitionComputer computer =
                new InternalRowPartitionComputer(
                        options.get(PARTITION_DEFAULT_NAME),
                        table.rowType().project(table.partitionKeys()),
                        table.partitionKeys().toArray(new String[0]),
                        options.get(PARTITION_GENERATE_LEGACY_NAME));

        TableScan scan = table.newReadBuilder().newScan();

        // partitions should be seen even all files are level-0 when enable dv, see
        // https://github.com/apache/paimon/pull/6531 for details
        if (scan instanceof InnerTableScan) {
            ((InnerTableScan) scan).withLevelFilter(level -> true);
            if (partitionSpecs != null) {
                ((InnerTableScan) scan).withPartitionsFilter(partitionSpecs);
            }
        }

        List<PartitionEntry> partitionEntries = scan.listPartitionEntries();

        List<Partition> partitions = new ArrayList<>(partitionEntries.size());
        Set<Map<String, String>> filterSet =
                partitionSpecs == null ? null : new HashSet<>(partitionSpecs);
        for (PartitionEntry entry : partitionEntries) {
            Partition partition = entry.toPartition(computer);
            if (filterSet != null && !filterSet.contains(partition.spec())) {
                continue;
            }
            partitions.add(partition);
        }
        return partitions;
    }

    /**
     * Load table from {@link Catalog}, this table can be:
     *
     * <ul>
     *   <li>1. Global System table: contains the statistical information of all the tables exists.
     *   <li>2. Format table: refers to a directory that contains multiple files of the same format.
     *   <li>3. Data table: Normal {@link FileStoreTable}, primary key table or append table.
     *   <li>4. Object table: provides metadata indexes for unstructured data in the location.
     *   <li>5. System table: wraps Data table or Object table, such as the snapshots created.
     * </ul>
     */
    public static Table loadTable(
            Catalog catalog,
            Identifier identifier,
            Function<Path, FileIO> internalFileIO,
            Function<Path, FileIO> externalFileIO,
            TableMetadata.Loader metadataLoader,
            @Nullable CatalogLockFactory lockFactory,
            @Nullable CatalogLockContext lockContext,
            @Nullable CatalogContext catalogContext,
            boolean isRestCatalog)
            throws Catalog.TableNotExistException {
        if (SYSTEM_DATABASE_NAME.equals(identifier.getDatabaseName())) {
            return CatalogUtils.createGlobalSystemTable(identifier.getTableName(), catalog);
        }

        TableMetadata metadata = metadataLoader.load(identifier);
        TableSchema schema = metadata.schema();
        CoreOptions options = CoreOptions.fromMap(schema.options());

        Function<Path, FileIO> dataFileIO = metadata.isExternal() ? externalFileIO : internalFileIO;

        if (options.type() == TableType.FORMAT_TABLE) {
            FormatTablePartitionManager partitionManager = null;
            if (options.partitionedTableInMetastore()) {
                checkArgument(
                        isRestCatalog,
                        "Format table %s asks for catalog-managed partitions with %s=true, which "
                                + "is only available in a REST catalog.",
                        identifier.getFullName(),
                        CoreOptions.METASTORE_PARTITIONED_TABLE.key());
                validateCatalogManagedFormatTablePartitions(
                        identifier, schema.options(), metadata.isExternal());
                partitionManager =
                        FormatTablePartitionManager.create(
                                identifier, schema.partitionKeys(), catalog.catalogLoader());
            }
            return toFormatTable(identifier, schema, dataFileIO, catalogContext, partitionManager);
        }

        if (options.type() == TableType.OBJECT_TABLE) {
            return toObjectTable(identifier, schema, dataFileIO);
        }

        if (options.type() == TableType.LANCE_TABLE) {
            return toLanceTable(identifier, schema, dataFileIO);
        }

        if (options.type() == TableType.ICEBERG_TABLE) {
            return toIcebergTable(identifier, schema, dataFileIO, metadata.uuid());
        }

        Identifier tableIdentifier = identifier;
        if (identifier.isSystemTable()) {
            tableIdentifier =
                    new Identifier(
                            identifier.getDatabaseName(),
                            identifier.getTableName(),
                            identifier.getBranchName());
        }

        CatalogEnvironment catalogEnv =
                new CatalogEnvironment(
                        tableIdentifier,
                        metadata.uuid(),
                        isRestCatalog && metadata.isExternal() ? null : catalog.catalogLoader(),
                        isRestCatalog ? null : lockFactory,
                        isRestCatalog ? null : lockContext,
                        catalogContext,
                        catalog.supportsVersionManagement(),
                        catalog.supportsPartitionModification());
        Path path = new Path(schema.options().get(PATH.key()));
        FileStoreTable table =
                FileStoreTableFactory.create(dataFileIO.apply(path), path, schema, catalogEnv);

        if (identifier.isSystemTable()) {
            return CatalogUtils.createSystemTable(identifier, table);
        }

        return table;
    }

    private static Table createGlobalSystemTable(String tableName, Catalog catalog)
            throws Catalog.TableNotExistException {
        switch (tableName.toLowerCase(Locale.ROOT)) {
            case ALL_TABLE_OPTIONS:
                List<Table> tables = listAllTables(catalog);
                Map<Identifier, Map<String, String>> allOptions = new HashMap<>();
                for (Table table : tables) {
                    allOptions.put(Identifier.fromString(table.fullName()), table.options());
                }
                return new AllTableOptionsTable(allOptions);
            case ALL_TABLES:
                return AllTablesTable.fromTables(
                        toTableAndSnapshots(catalog, listAllTables(catalog)));
            case ALL_PARTITIONS:
                return AllPartitionsTable.fromPartitions(
                        toAllPartitions(catalog, listAllTables(catalog)));
            case CATALOG_OPTIONS:
                Options catalogOptions = Options.fromMap(catalog.options());
                if (!catalogOptions.get(CatalogOptions.CATALOG_OPTIONS_TABLE_ENABLED)) {
                    throw new Catalog.TableNotExistException(
                            Identifier.create(SYSTEM_DATABASE_NAME, tableName));
                }
                return new CatalogOptionsTable(catalogOptions);
            default:
                throw new Catalog.TableNotExistException(
                        Identifier.create(SYSTEM_DATABASE_NAME, tableName));
        }
    }

    private static List<Table> listAllTables(Catalog catalog) {
        List<Table> tables = new ArrayList<>();
        for (String database : catalog.listDatabases()) {
            try {
                for (String name : catalog.listTables(database)) {
                    try {
                        tables.add(catalog.getTable(Identifier.create(database, name)));
                    } catch (Catalog.TableNotExistException ignored) {
                        // The table may have been renamed or dropped since it was listed.
                    }
                }
            } catch (Catalog.DatabaseNotExistException ignored) {
            }
        }
        return tables;
    }

    private static List<Pair<Table, TableSnapshot>> toTableAndSnapshots(
            Catalog catalog, List<Table> tables) {
        List<Pair<Table, TableSnapshot>> tableAndSnapshots = new ArrayList<>();
        for (Table table : tables) {
            TableSnapshot snapshot = null;
            if (catalog.supportsVersionManagement()) {
                try {
                    Optional<TableSnapshot> optional =
                            catalog.loadSnapshot(Identifier.fromString(table.fullName()));
                    if (optional.isPresent()) {
                        snapshot = optional.get();
                    }
                } catch (Catalog.TableNotExistException ignored) {
                } catch (NotImplementedException ignored) {
                    // does not support supportsVersionManagement for external paimon table
                }
            }
            tableAndSnapshots.add(Pair.of(table, snapshot));
        }
        return tableAndSnapshots;
    }

    private static Map<Identifier, List<Partition>> toAllPartitions(
            Catalog catalog, List<Table> tables) {
        Map<Identifier, List<Partition>> allPartitions = new HashMap<>();
        for (Table table : tables) {
            if (table.partitionKeys().isEmpty()) {
                continue;
            }

            Identifier identifier = Identifier.fromString(table.fullName());
            try {
                List<Partition> partitions = catalog.listPartitions(identifier);
                allPartitions.put(identifier, partitions);
            } catch (Catalog.TableNotExistException ignored) {
            }
        }
        return allPartitions;
    }

    private static Table createSystemTable(Identifier identifier, Table originTable)
            throws Catalog.TableNotExistException {
        if (!(originTable instanceof FileStoreTable)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Only data table support system tables, but this table %s is %s.",
                            identifier, originTable.getClass()));
        }
        Table table =
                SystemTableLoader.load(
                        Preconditions.checkNotNull(identifier.getSystemTableName()),
                        (FileStoreTable) originTable);
        if (table == null) {
            throw new Catalog.TableNotExistException(identifier);
        }
        return table;
    }

    private static FormatTable toFormatTable(
            Identifier identifier,
            TableSchema schema,
            Function<Path, FileIO> fileIO,
            CatalogContext catalogContext,
            @Nullable FormatTablePartitionManager partitionManager) {
        Map<String, String> options = schema.options();
        FormatTable.Format format =
                FormatTable.parseFormat(
                        options.getOrDefault(
                                CoreOptions.FILE_FORMAT.key(),
                                CoreOptions.FILE_FORMAT.defaultValue()));
        String location = options.get(CoreOptions.PATH.key());
        return FormatTable.builder()
                .fileIO(fileIO.apply(new Path(location)))
                .identifier(identifier)
                .rowType(schema.logicalRowType())
                .partitionKeys(schema.partitionKeys())
                .location(location)
                .format(format)
                .options(options)
                .comment(schema.comment())
                .catalogContext(catalogContext)
                .partitionManager(partitionManager)
                .build();
    }

    private static ObjectTable toObjectTable(
            Identifier identifier, TableSchema schema, Function<Path, FileIO> fileIO) {
        Map<String, String> options = schema.options();
        String location = options.get(CoreOptions.PATH.key());
        return ObjectTable.builder()
                .fileIO(fileIO.apply(new Path(location)))
                .identifier(identifier)
                .location(location)
                .options(options)
                .comment(schema.comment())
                .build();
    }

    private static LanceTable toLanceTable(
            Identifier identifier, TableSchema schema, Function<Path, FileIO> fileIO) {
        Map<String, String> options = schema.options();
        String location = options.get(CoreOptions.PATH.key());
        return LanceTable.builder()
                .fileIO(fileIO.apply(new Path(location)))
                .identifier(identifier)
                .location(location)
                .rowType(schema.logicalRowType())
                .options(options)
                .comment(schema.comment())
                .build();
    }

    private static IcebergTable toIcebergTable(
            Identifier identifier,
            TableSchema schema,
            Function<Path, FileIO> fileIO,
            @Nullable String uuid) {
        Map<String, String> options = schema.options();
        String location = options.get(CoreOptions.PATH.key());
        return IcebergTable.builder()
                .fileIO(fileIO.apply(new Path(location)))
                .identifier(identifier)
                .location(location)
                .rowType(schema.logicalRowType())
                .partitionKeys(schema.partitionKeys())
                .options(options)
                .comment(schema.comment())
                .uuid(uuid)
                .build();
    }
}
