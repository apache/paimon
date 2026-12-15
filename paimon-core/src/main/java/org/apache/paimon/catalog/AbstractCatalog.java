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
import org.apache.paimon.CoreOptions.ExternalPathStrategy;
import org.apache.paimon.PagedList;
import org.apache.paimon.Snapshot;
import org.apache.paimon.TableType;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.fs.cache.LocalCacheManager;
import org.apache.paimon.function.Function;
import org.apache.paimon.function.FunctionChange;
import org.apache.paimon.iceberg.IcebergCommitCallback;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.rest.responses.GetTagResponse;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Instant;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableSnapshot;
import org.apache.paimon.table.object.ObjectTable;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileSystemBranchManager;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.SnapshotNotExistException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY;
import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.CoreOptions.TYPE;
import static org.apache.paimon.catalog.CatalogUtils.checkNotBranch;
import static org.apache.paimon.catalog.CatalogUtils.checkNotLakeStreamTable;
import static org.apache.paimon.catalog.CatalogUtils.checkNotSystemDatabase;
import static org.apache.paimon.catalog.CatalogUtils.checkNotSystemTable;
import static org.apache.paimon.catalog.CatalogUtils.isSystemDatabase;
import static org.apache.paimon.catalog.CatalogUtils.listPartitionsFromFileSystem;
import static org.apache.paimon.catalog.CatalogUtils.validateCreateTable;
import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;

/** Common implementation of {@link Catalog}. */
public abstract class AbstractCatalog implements Catalog {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractCatalog.class);

    protected final FileIO fileIO;
    protected final Map<String, String> tableDefaultOptions;
    protected final CatalogContext context;
    protected final @Nullable LocalCacheManager cacheManager;

    protected AbstractCatalog(FileIO fileIO) {
        this.fileIO = fileIO;
        this.tableDefaultOptions = new HashMap<>();
        this.context = CatalogContext.create(new Options());
        this.cacheManager = null;
    }

    protected AbstractCatalog(FileIO fileIO, CatalogContext context) {
        this.cacheManager = CachingFileIO.createCacheManager(context);
        this.fileIO = CachingFileIO.wrapWithCachingIfNeeded(fileIO, context, cacheManager);
        this.tableDefaultOptions = CatalogUtils.tableDefaultOptions(context.options().toMap());
        this.context = context;
    }

    @Override
    public Map<String, String> options() {
        return context.options().toMap();
    }

    public abstract String warehouse();

    public FileIO fileIO() {
        return fileIO;
    }

    protected FileIO fileIO(Path path) {
        return fileIO;
    }

    @Override
    public Lock createLock(
            Identifier identifier,
            @Nullable String tableUuid,
            @Nullable String commitUser,
            Options tableOptions) {
        return lockFactory()
                .map(
                        factory ->
                                factory.createLock(
                                        lockContext().orElse(null),
                                        identifier,
                                        tableUuid,
                                        commitUser,
                                        tableOptions))
                .map(Lock::reentrant)
                .orElseGet(Lock::empty);
    }

    /** Lock factory selected by the catalog's own locking policy. */
    public Optional<CatalogLockFactory> lockFactory() {
        return Optional.empty();
    }

    public Optional<CatalogLockFactory> defaultLockFactory() {
        return Optional.empty();
    }

    public Optional<CatalogLockContext> lockContext() {
        return Optional.of(CatalogLockContext.fromOptions(context.options()));
    }

    protected boolean lockEnabled() {
        return false;
    }

    protected boolean allowCustomTablePath() {
        return false;
    }

    @Override
    public PagedList<String> listDatabasesPaged(
            Integer maxResults, String pageToken, String databaseNamePattern) {
        CatalogUtils.validateNamePattern(this, databaseNamePattern);
        return new PagedList<>(listDatabases(), null);
    }

    @Override
    public void createDatabase(String name, boolean ignoreIfExists, Map<String, String> properties)
            throws DatabaseAlreadyExistException {
        checkNotSystemDatabase(name);
        try {
            getDatabase(name);
            if (ignoreIfExists) {
                return;
            }
            throw new DatabaseAlreadyExistException(name);
        } catch (DatabaseNotExistException ignored) {
        }
        createDatabaseImpl(name, properties);
    }

    @Override
    public Database getDatabase(String name) throws DatabaseNotExistException {
        if (isSystemDatabase(name)) {
            return Database.of(name);
        }
        return getDatabaseImpl(name);
    }

    protected abstract Database getDatabaseImpl(String name) throws DatabaseNotExistException;

    @Override
    public void markDonePartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {}

    @Override
    public List<Partition> listPartitions(Identifier identifier) throws TableNotExistException {
        return listPartitionsFromFileSystem(getTable(identifier));
    }

    @Override
    public PagedList<Partition> listPartitionsPaged(
            Identifier identifier,
            Integer maxResults,
            String pageToken,
            String partitionNamePattern)
            throws TableNotExistException {
        CatalogUtils.validateNamePattern(this, partitionNamePattern);
        return new PagedList<>(listPartitions(identifier), null);
    }

    @Override
    public List<Partition> listPartitionsByNames(
            Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        return CatalogUtils.listPartitionsFromFileSystem(getTable(identifier), partitions);
    }

    protected abstract void createDatabaseImpl(String name, Map<String, String> properties);

    @Override
    public void dropDatabase(String name, boolean ignoreIfNotExists, boolean cascade)
            throws DatabaseNotExistException, DatabaseNotEmptyException {
        checkNotSystemDatabase(name);
        try {
            getDatabase(name);
        } catch (DatabaseNotExistException e) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new DatabaseNotExistException(name);
        }

        if (!cascade && !listTables(name).isEmpty()) {
            throw new DatabaseNotEmptyException(name);
        }

        dropDatabaseImpl(name);
    }

    protected abstract void dropDatabaseImpl(String name);

    @Override
    public void alterDatabase(String name, List<PropertyChange> changes, boolean ignoreIfNotExists)
            throws DatabaseNotExistException {
        checkNotSystemDatabase(name);
        try {
            if (changes == null || changes.isEmpty()) {
                return;
            }
            this.alterDatabaseImpl(name, changes);
        } catch (DatabaseNotExistException e) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new DatabaseNotExistException(name);
        }
    }

    protected abstract void alterDatabaseImpl(String name, List<PropertyChange> changes)
            throws DatabaseNotExistException;

    @Override
    public List<String> listTables(String databaseName) throws DatabaseNotExistException {
        if (isSystemDatabase(databaseName)) {
            return SystemTableLoader.loadGlobalTableNames(context.options());
        }

        // check db exists
        getDatabase(databaseName);

        return listTablesImpl(databaseName).stream().sorted().collect(Collectors.toList());
    }

    @Override
    public PagedList<String> listTablesPaged(
            String databaseName,
            Integer maxResults,
            String pageToken,
            String tableNamePattern,
            String tableType)
            throws DatabaseNotExistException {
        CatalogUtils.validateNamePattern(this, tableNamePattern);
        CatalogUtils.validateTableType(this, tableType);
        return new PagedList<>(listTables(databaseName), null);
    }

    @Override
    public PagedList<Table> listTableDetailsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String tableNamePattern,
            @Nullable String tableType)
            throws DatabaseNotExistException {
        CatalogUtils.validateNamePattern(this, tableNamePattern);
        CatalogUtils.validateTableType(this, tableType);
        if (isSystemDatabase(databaseName)) {
            List<Table> systemTables =
                    SystemTableLoader.loadGlobalTableNames(context.options()).stream()
                            .map(
                                    tableName -> {
                                        try {
                                            return getTable(
                                                    Identifier.create(databaseName, tableName));
                                        } catch (TableNotExistException ignored) {
                                            LOG.warn(
                                                    "system table {}.{} does not exist",
                                                    databaseName,
                                                    tableName);
                                            return null;
                                        }
                                    })
                            .filter(Objects::nonNull)
                            .collect(Collectors.toList());
            return new PagedList<>(systemTables, null);
        }

        // check db exists
        getDatabase(databaseName);

        return listTableDetailsPagedImpl(
                databaseName, maxResults, pageToken, tableNamePattern, tableType);
    }

    protected abstract List<String> listTablesImpl(String databaseName);

    protected PagedList<Table> listTableDetailsPagedImpl(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String tableNamePattern,
            @Nullable String tableType)
            throws DatabaseNotExistException {
        PagedList<String> pagedTableNames =
                listTablesPaged(databaseName, maxResults, pageToken, tableNamePattern, tableType);
        return new PagedList<>(
                pagedTableNames.getElements().stream()
                        .map(
                                tableName -> {
                                    try {
                                        return getTable(Identifier.create(databaseName, tableName));
                                    } catch (TableNotExistException ignored) {
                                        LOG.warn(
                                                "table {}.{} does not exist",
                                                databaseName,
                                                tableName);
                                        return null;
                                    }
                                })
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()),
                pagedTableNames.getNextPageToken());
    }

    @Override
    public List<Table> listTableDetails(String databaseName) throws DatabaseNotExistException {
        List<Table> result = new ArrayList<>();
        for (String tableName : listTables(databaseName)) {
            try {
                result.add(getTable(Identifier.create(databaseName, tableName)));
            } catch (TableNotExistException e) {
                // ignore
            }
        }
        return result;
    }

    @Override
    public void dropTable(Identifier identifier, boolean ignoreIfNotExists)
            throws TableNotExistException {
        checkNotBranch(identifier, "dropTable");
        checkNotSystemTable(identifier, "dropTable");

        if (!tableExists(identifier)) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new TableNotExistException(identifier);
        }

        Set<Path> externalPaths = new HashSet<>();
        Path tablePath = getTableLocation(identifier);
        if (tableExistsInFileSystem(tablePath, DEFAULT_MAIN_BRANCH)) {
            TableType tableType = CoreOptions.fromMap(loadTableSchema(identifier).options()).type();
            if (tableType == TableType.TABLE || tableType == TableType.MATERIALIZED_TABLE) {
                // Cleanup only needs persisted metadata, even if runtime options are invalid.
                FileIO tableFileIO = fileIO(tablePath);
                SchemaManager schemaManager = new FileSystemSchemaManager(tableFileIO, tablePath);
                externalPaths.addAll(getSchemaExternalPaths(schemaManager.listAll()));
                for (String branch : FileSystemBranchManager.branches(tableFileIO, tablePath)) {
                    externalPaths.addAll(
                            getSchemaExternalPaths(schemaManager.copyWithBranch(branch).listAll()));
                }
            }
        }

        dropTableImpl(identifier, new ArrayList<>(externalPaths));
    }

    protected boolean tableExists(Identifier identifier) {
        return tableExistsInFileSystem(getTableLocation(identifier), DEFAULT_MAIN_BRANCH);
    }

    private List<Path> getSchemaExternalPaths(List<TableSchema> schemas) {
        if (schemas == null) {
            return Collections.emptyList();
        }
        return schemas.stream()
                .flatMap(
                        schema -> {
                            CoreOptions options = new CoreOptions(schema.options());
                            List<Path> paths = new ArrayList<>(options.globalIndexExternalPaths());
                            String strategy =
                                    schema.options().get(DATA_FILE_EXTERNAL_PATHS_STRATEGY.key());
                            boolean template =
                                    ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE
                                            .toString()
                                            .equalsIgnoreCase(strategy);
                            if (!template) {
                                paths.addAll(options.dataFileExternalPathList());
                            }
                            return paths.stream();
                        })
                .distinct()
                .collect(Collectors.toList());
    }

    protected abstract void dropTableImpl(Identifier identifier, List<Path> externalPaths);

    @Override
    public void createTable(Identifier identifier, Schema schema, boolean ignoreIfExists)
            throws TableAlreadyExistException, DatabaseNotExistException {
        checkNotBranch(identifier, "createTable");
        checkNotSystemTable(identifier, "createTable");
        validateCreateTable(schema, false);
        validateCustomTablePath(schema.options());

        // check db exists
        getDatabase(identifier.getDatabaseName());

        try {
            getTable(identifier);
            if (ignoreIfExists) {
                return;
            }
            throw new TableAlreadyExistException(identifier);
        } catch (TableNotExistException ignored) {
        }

        copyTableDefaultOptions(schema.options());
        validateCreateTable(schema, false);

        switch (Options.fromMap(schema.options()).get(TYPE)) {
            case TABLE:
            case MATERIALIZED_TABLE:
                createTableImpl(identifier, schema);
                break;
            case FORMAT_TABLE:
                createFormatTable(identifier, schema);
                break;
            case OBJECT_TABLE:
                createObjectTable(identifier, schema);
                break;
        }
    }

    protected abstract void createTableImpl(Identifier identifier, Schema schema);

    @Override
    public void renameTable(Identifier fromTable, Identifier toTable, boolean ignoreIfNotExists)
            throws TableNotExistException, TableAlreadyExistException {
        checkNotBranch(fromTable, "renameTable");
        checkNotBranch(toTable, "renameTable");
        checkNotSystemTable(fromTable, "renameTable");
        checkNotSystemTable(toTable, "renameTable");

        Table table;
        try {
            table = getTable(fromTable);
        } catch (TableNotExistException e) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new TableNotExistException(fromTable);
        }
        checkNotLakeStreamTable(table, fromTable, "renameTable");

        try {
            getTable(toTable);
            throw new TableAlreadyExistException(toTable);
        } catch (TableNotExistException ignored) {
        }

        renameTableImpl(fromTable, toTable);
    }

    protected abstract void renameTableImpl(Identifier fromTable, Identifier toTable);

    @Override
    public void alterTable(
            Identifier identifier, List<SchemaChange> changes, boolean ignoreIfNotExists)
            throws TableNotExistException, ColumnAlreadyExistException, ColumnNotExistException {
        checkNotSystemTable(identifier, "alterTable");

        try {
            // Validate the resulting schema, rather than the old runtime options.
            loadTableSchema(identifier);
        } catch (TableNotExistException e) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new TableNotExistException(identifier);
        }

        alterTableImpl(identifier, changes);
    }

    protected abstract void alterTableImpl(Identifier identifier, List<SchemaChange> changes)
            throws TableNotExistException, ColumnAlreadyExistException, ColumnNotExistException;

    @Override
    public void replaceTable(Identifier identifier, Schema newSchema, boolean ignoreIfNotExists)
            throws TableNotExistException {
        checkNotBranch(identifier, "replaceTable");
        checkNotSystemTable(identifier, "replaceTable");
        validateCreateTable(newSchema, false);
        validateCustomTablePath(newSchema.options());
        copyTableDefaultOptions(newSchema.options());
        validateCreateTable(newSchema, false);

        Table existing;
        try {
            existing = getTable(identifier);
        } catch (TableNotExistException e) {
            if (ignoreIfNotExists) {
                return;
            }
            throw e;
        }
        checkNotLakeStreamTable(existing, identifier, "replaceTable");

        TableType targetTableType = Options.fromMap(newSchema.options()).get(TYPE);
        if (!(existing instanceof FileStoreTable) || !targetTableType.equals(TableType.TABLE)) {
            dropAndCreateTable(identifier, newSchema);
            return;
        }

        // todo: support this
        List<String> oldPartitionKeys = ((FileStoreTable) existing).schema().partitionKeys();
        List<String> newPartitionKeys = newSchema.partitionKeys();
        if (!Objects.equals(oldPartitionKeys, newPartitionKeys)) {
            throw new UnsupportedOperationException(
                    "replaceTable does not support changing partition keys (old="
                            + oldPartitionKeys
                            + ", new="
                            + newPartitionKeys
                            + "). Drop and re-create the table instead.");
        }

        String strategy = DATA_FILE_EXTERNAL_PATHS_STRATEGY.key();
        SchemaValidation.validateExternalPathStrategyChange(
                existing.options().get(strategy), newSchema.options().get(strategy));
        replaceTableImpl(identifier, (FileStoreTable) existing, newSchema);
    }

    @Override
    public boolean supportsStagedReplace() {
        return true;
    }

    @Override
    public boolean supportsCustomTablePath() {
        return allowCustomTablePath();
    }

    @Override
    public Optional<StagedTableReplace> prepareStagedReplace(
            Identifier identifier, Schema newSchema) throws TableNotExistException {
        checkNotBranch(identifier, "replaceTable");
        checkNotSystemTable(identifier, "replaceTable");
        Schema normalizedSchema = copySchema(newSchema);
        validateCreateTable(normalizedSchema, false);
        validateCustomTablePath(normalizedSchema.options());
        copyTableDefaultOptions(normalizedSchema.options());
        validateCreateTable(normalizedSchema, false);

        Table existing = getTable(identifier);
        checkNotLakeStreamTable(existing, identifier, "replaceTable");

        TableType targetTableType = Options.fromMap(normalizedSchema.options()).get(TYPE);
        if (!(existing instanceof FileStoreTable) || !targetTableType.equals(TableType.TABLE)) {
            return Optional.empty();
        }

        FileStoreTable existingTable = (FileStoreTable) existing;
        String customPath = normalizedSchema.options().get(PATH.key());
        if (customPath != null) {
            if (!StagedTableReplace.isSameLocation(
                    new Path(customPath), existingTable.location())) {
                return Optional.empty();
            }
            if (!existingTable.schema().options().containsKey(PATH.key())) {
                normalizedSchema.options().remove(PATH.key());
            }
        }

        List<String> oldPartitionKeys = existingTable.schema().partitionKeys();
        List<String> newPartitionKeys = normalizedSchema.partitionKeys();
        if (!Objects.equals(oldPartitionKeys, newPartitionKeys)) {
            throw new UnsupportedOperationException(
                    "replaceTable does not support changing partition keys (old="
                            + oldPartitionKeys
                            + ", new="
                            + newPartitionKeys
                            + "). Drop and re-create the table instead.");
        }

        if (!canStageReplaceInPlace(identifier, existingTable, normalizedSchema)) {
            return Optional.empty();
        }

        String strategy = DATA_FILE_EXTERNAL_PATHS_STRATEGY.key();
        SchemaValidation.validateExternalPathStrategyChange(
                existing.options().get(strategy), normalizedSchema.options().get(strategy));
        TableSchema candidate = buildAndValidateReplacementSchema(existingTable, normalizedSchema);
        return Optional.of(
                new StagedTableReplace(
                        existingTable,
                        existingTable.uuid(),
                        existingTable.location(),
                        candidate.id() - 1,
                        existingTable.snapshotManager().latestSnapshotId(),
                        normalizedSchema,
                        candidate));
    }

    /** Action executed while holding a catalog table lock. */
    @FunctionalInterface
    protected interface LockScopedCallable<T> {
        T call(Lock heldLock) throws Exception;
    }

    protected <T> T runWithTableLock(
            Identifier identifier,
            @Nullable String tableUuid,
            @Nullable String commitUser,
            Options tableOptions,
            LockScopedCallable<T> callable)
            throws Exception {
        try (Lock lock = createLock(identifier, tableUuid, commitUser, tableOptions)) {
            return lock.runWithLock(() -> callable.call(lock));
        }
    }

    @Nullable
    protected Object beforeReplaceUnderLock(Identifier identifier, FileStoreTable currentTable)
            throws TableNotExistException {
        return null;
    }

    protected void syncReplacedCatalogMetadataUnderLock(
            Identifier identifier,
            FileStoreTable currentTable,
            long newSchemaId,
            @Nullable Object preReplaceCatalogState)
            throws Exception {}

    protected void rollbackReplacedCatalogMetadataUnderLock(
            Identifier identifier,
            FileStoreTable currentTable,
            TableSchema preReplaceSchema,
            @Nullable Object preReplaceCatalogState,
            Throwable primaryError) {}

    @Override
    public void commitStagedReplace(Identifier identifier, StagedTableReplace staged)
            throws TableNotExistException {
        commitStagedReplace(identifier, staged, null);
    }

    @Override
    public void commitStagedReplace(
            Identifier identifier,
            StagedTableReplace staged,
            @Nullable StagedDataPublisher dataPublisher)
            throws TableNotExistException {
        checkNotBranch(identifier, "replaceTable");
        checkNotSystemTable(identifier, "replaceTable");
        Options lockOptions = staged.existingTable().coreOptions().toConfiguration();
        String lockCommitUser =
                dataPublisher != null && dataPublisher.commitUser() != null
                        ? dataPublisher.commitUser()
                        : "replace-table-" + java.util.UUID.randomUUID();
        try {
            runWithTableLock(
                    identifier,
                    staged.expectedUuid(),
                    lockCommitUser,
                    lockOptions,
                    heldLock -> {
                        Table existing = getTable(identifier);
                        checkNotLakeStreamTable(existing, identifier, "replaceTable");
                        if (!(existing instanceof FileStoreTable)) {
                            throw new ConcurrentModificationException(
                                    "Table "
                                            + identifier.getFullName()
                                            + " changed type during staged replace.");
                        }
                        FileStoreTable lockedTable =
                                ((FileStoreTable) existing).copyWithHeldLock(heldLock);
                        verifyStagedReplacePreconditions(identifier, lockedTable, staged);
                        Object preReplaceCatalogState =
                                beforeReplaceUnderLock(identifier, lockedTable);
                        lockedTable.schemaManager().validateSchema(staged.candidateTableSchema());
                        executeStagedReplaceUnderLock(
                                identifier,
                                lockedTable,
                                staged,
                                heldLock,
                                preReplaceCatalogState,
                                dataPublisher);
                        return null;
                    });
        } catch (TableNotExistException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    protected boolean canStageReplaceInPlace(
            Identifier identifier, FileStoreTable existingTable, Schema newSchema)
            throws TableNotExistException {
        return true;
    }

    protected static Schema copySchema(Schema schema) {
        return new Schema(
                schema.fields(),
                schema.partitionKeys(),
                schema.primaryKeys(),
                new HashMap<>(schema.options()),
                schema.comment());
    }

    protected TableSchema buildAndValidateReplacementSchema(
            FileStoreTable existingTable, Schema newSchema) {
        SchemaManager sm = existingTable.schemaManager();
        TableSchema latest = sm.latestOrThrow("Cannot replace: schema chain is empty.");
        TableSchema candidate = TableSchema.create(latest.id() + 1, newSchema);
        sm.validateSchema(candidate);
        return candidate;
    }

    protected void verifyStagedReplacePreconditions(
            Identifier identifier, FileStoreTable currentTable, StagedTableReplace staged) {
        if (!Objects.equals(currentTable.uuid(), staged.expectedUuid())
                || !Objects.equals(currentTable.location(), staged.expectedLocation())) {
            throw new ConcurrentModificationException(
                    "Table "
                            + identifier.getFullName()
                            + " was dropped or recreated concurrently during staged replace.");
        }
        TableSchema latest =
                currentTable
                        .schemaManager()
                        .latestOrThrow("Cannot replace: schema chain is empty.");
        if (latest.id() != staged.expectedSchemaId()) {
            throw new ConcurrentModificationException(
                    String.format(
                            "Table %s schema changed concurrently during staged replace (expected=%d, actual=%d).",
                            identifier.getFullName(), staged.expectedSchemaId(), latest.id()));
        }
        Long actualSnapshotId = currentTable.snapshotManager().latestSnapshotId();
        if (!Objects.equals(actualSnapshotId, staged.expectedSnapshotId())) {
            throw new ConcurrentModificationException(
                    String.format(
                            "Table %s data changed concurrently during staged replace (expectedSnapshot=%s, actualSnapshot=%s).",
                            identifier.getFullName(),
                            staged.expectedSnapshotId(),
                            actualSnapshotId));
        }
    }

    private void dropAndCreateTable(Identifier identifier, Schema newSchema)
            throws TableNotExistException {
        dropTable(identifier, false);
        try {
            createTable(identifier, newSchema, false);
        } catch (TableAlreadyExistException | DatabaseNotExistException e) {
            throw new RuntimeException(e);
        }
    }

    /** Validate candidate schema first, truncate visible data, then append the new schema. */
    protected void replaceTableImpl(
            Identifier identifier, FileStoreTable existingTable, Schema newSchema)
            throws TableNotExistException {
        String lockCommitUser = "replace-table-" + java.util.UUID.randomUUID();
        try {
            runWithTableLock(
                    identifier,
                    existingTable.uuid(),
                    lockCommitUser,
                    existingTable.coreOptions().toConfiguration(),
                    heldLock -> {
                        Table current = getTable(identifier);
                        checkNotLakeStreamTable(current, identifier, "replaceTable");
                        if (!(current instanceof FileStoreTable)) {
                            throw new UnsupportedOperationException(
                                    "Only FileStoreTable supports in-place replaceTable.");
                        }
                        FileStoreTable lockedTable =
                                ((FileStoreTable) current).copyWithHeldLock(heldLock);
                        Object preReplaceCatalogState =
                                beforeReplaceUnderLock(identifier, lockedTable);
                        TableSchema preReplaceSchema = lockedTable.schema();
                        buildAndValidateReplacementSchema(lockedTable, newSchema);
                        Snapshot preTruncateSnapshot =
                                lockedTable.snapshotManager().latestSnapshot();
                        String truncateCommitUser = "replace-table-" + java.util.UUID.randomUUID();
                        Long expectedPostTruncateSnapshotId =
                                preTruncateSnapshot == null ? null : preTruncateSnapshot.id() + 1;
                        Long newSchemaId = null;
                        boolean catalogSyncAttempted = false;
                        try {
                            if (preTruncateSnapshot != null) {
                                truncateTableWithUser(
                                        lockedTable, preTruncateSnapshot.id(), truncateCommitUser);
                            }
                            verifyPostTruncateHead(
                                    identifier,
                                    lockedTable,
                                    preTruncateSnapshot,
                                    truncateCommitUser);
                            newSchemaId = appendNewSchema(lockedTable, newSchema);
                            verifyPostTruncateHead(
                                    identifier,
                                    lockedTable,
                                    preTruncateSnapshot,
                                    truncateCommitUser);
                            catalogSyncAttempted = true;
                            syncReplacedCatalogMetadataUnderLock(
                                    identifier, lockedTable, newSchemaId, preReplaceCatalogState);
                        } catch (Throwable t) {
                            RuntimeException primary =
                                    t instanceof RuntimeException
                                            ? (RuntimeException) t
                                            : new RuntimeException(
                                                    "Failed to replace table "
                                                            + identifier.getFullName(),
                                                    t);
                            if (catalogSyncAttempted) {
                                rollbackReplacedCatalogMetadataUnderLock(
                                        identifier,
                                        lockedTable,
                                        preReplaceSchema,
                                        preReplaceCatalogState,
                                        primary);
                            }
                            if (newSchemaId != null) {
                                rollbackSchemaUnderLockQuietly(
                                        lockedTable, preReplaceSchema.id(), primary);
                            }
                            rollbackTruncateUnderLockQuietly(
                                    lockedTable, preTruncateSnapshot, truncateCommitUser, primary);
                            if (t instanceof Error) {
                                throw (Error) t;
                            }
                            throw primary;
                        }
                        return null;
                    });
        } catch (TableNotExistException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    protected void executeStagedReplaceUnderLock(
            Identifier identifier,
            FileStoreTable lockedTable,
            StagedTableReplace staged,
            Lock heldLock,
            @Nullable Object preReplaceCatalogState,
            @Nullable StagedDataPublisher dataPublisher)
            throws Exception {
        TableSchema preReplaceSchema = lockedTable.schema();
        Snapshot preTruncateSnapshot =
                staged.expectedSnapshotId() == null
                        ? null
                        : lockedTable.snapshotManager().latestSnapshot();
        String truncateCommitUser = "replace-table-" + java.util.UUID.randomUUID();
        Long expectedPostTruncateSnapshotId =
                staged.expectedSnapshotId() == null ? null : staged.expectedSnapshotId() + 1;
        Long committedSchemaId = null;
        boolean catalogSyncAttempted = false;
        boolean dataPublishStarted = false;
        try {
            truncateTableAtExpectedSnapshot(identifier, lockedTable, staged, truncateCommitUser);
            verifyPostTruncateHead(
                    identifier, lockedTable, preTruncateSnapshot, truncateCommitUser);
            committedSchemaId = commitExpectedSchema(identifier, lockedTable, staged);
            verifyPostTruncateHead(
                    identifier, lockedTable, preTruncateSnapshot, truncateCommitUser);
            catalogSyncAttempted = true;
            syncReplacedCatalogMetadataUnderLock(
                    identifier, lockedTable, committedSchemaId, preReplaceCatalogState);

            if (dataPublisher != null) {
                Table reloaded = getTable(identifier);
                if (!(reloaded instanceof FileStoreTable)) {
                    throw new IllegalStateException(
                            "Expected FileStoreTable after replacing "
                                    + identifier.getFullName()
                                    + ", but got "
                                    + reloaded.getClass().getName());
                }
                FileStoreTable replacedTable =
                        ((FileStoreTable) reloaded).copyWithHeldLock(heldLock);
                if (!Objects.equals(replacedTable.uuid(), staged.expectedUuid())) {
                    throw new ConcurrentModificationException(
                            "Table "
                                    + identifier.getFullName()
                                    + " was dropped or recreated concurrently during staged replace.");
                }
                if (replacedTable.schema().id() != committedSchemaId) {
                    throw new ConcurrentModificationException(
                            String.format(
                                    "Table %s schema changed concurrently after staged replace (expected schemaId=%d, actual=%d).",
                                    identifier.getFullName(),
                                    committedSchemaId,
                                    replacedTable.schema().id()));
                }
                verifyPostTruncateHead(
                        identifier, replacedTable, preTruncateSnapshot, truncateCommitUser);
                dataPublishStarted = true;
                dataPublisher.publish(replacedTable, expectedPostTruncateSnapshotId);
            }
        } catch (Throwable t) {
            boolean dataSnapshotPublished =
                    dataPublishStarted
                            && dataPublisher != null
                            && hasPublishedDataSnapshotSafely(
                                    lockedTable,
                                    expectedPostTruncateSnapshotId,
                                    dataPublisher.commitUser());
            if (!dataSnapshotPublished) {
                if (catalogSyncAttempted) {
                    rollbackReplacedCatalogMetadataUnderLock(
                            identifier, lockedTable, preReplaceSchema, preReplaceCatalogState, t);
                }
                if (committedSchemaId != null
                        || lockedTable
                                .schemaManager()
                                .schemaExists(staged.candidateTableSchema().id())) {
                    rollbackSchemaUnderLockQuietly(lockedTable, preReplaceSchema.id(), t);
                }
                rollbackTruncateUnderLockQuietly(
                        lockedTable, preTruncateSnapshot, truncateCommitUser, t);
            }
            if (t instanceof Error) {
                throw (Error) t;
            }
            if (t instanceof Exception) {
                throw (Exception) t;
            }
            throw new RuntimeException(t);
        }
    }

    protected long commitExpectedSchema(
            Identifier identifier, FileStoreTable currentTable, StagedTableReplace staged)
            throws Exception {
        SchemaManager sm = currentTable.schemaManager();
        TableSchema latest = sm.latestOrThrow("Cannot replace: schema chain is empty.");
        if (latest.id() != staged.expectedSchemaId()) {
            throw new ConcurrentModificationException(
                    String.format(
                            "Table %s schema changed concurrently during staged replace (expected=%d, actual=%d).",
                            identifier.getFullName(), staged.expectedSchemaId(), latest.id()));
        }
        Long expectedPostTruncateId =
                staged.expectedSnapshotId() == null ? null : staged.expectedSnapshotId() + 1;
        Long actualSnapshotId = currentTable.snapshotManager().latestSnapshotId();
        if (!Objects.equals(actualSnapshotId, expectedPostTruncateId)) {
            throw new ConcurrentModificationException(
                    String.format(
                            "Table %s data changed concurrently during staged replace (expectedSnapshot=%s, actualSnapshot=%s).",
                            identifier.getFullName(), expectedPostTruncateId, actualSnapshotId));
        }
        TableSchema candidate = staged.candidateTableSchema();
        if (!sm.commit(candidate)) {
            throw new ConcurrentModificationException(
                    "Failed to publish staged replacement schema for table "
                            + identifier.getFullName()
                            + " due to concurrent schema modification.");
        }
        return candidate.id();
    }

    @Nullable
    protected Snapshot truncateTableAtExpectedSnapshot(
            Identifier identifier,
            FileStoreTable currentTable,
            StagedTableReplace staged,
            String truncateCommitUser) {
        Long expectedSnapshotId = staged.expectedSnapshotId();
        currentTable.snapshotManager().invalidateCache();
        if (expectedSnapshotId == null) {
            Long actualSnapshotId = currentTable.snapshotManager().latestSnapshotId();
            if (actualSnapshotId != null) {
                throw new ConcurrentModificationException(
                        String.format(
                                "Table %s data changed concurrently during staged replace (expectedSnapshot=null, actualSnapshot=%s).",
                                identifier.getFullName(), actualSnapshotId));
            }
            return null;
        }
        Snapshot preTruncateSnapshot = currentTable.snapshotManager().latestSnapshot();
        if (preTruncateSnapshot == null || preTruncateSnapshot.id() != expectedSnapshotId) {
            throw new ConcurrentModificationException(
                    String.format(
                            "Table %s data changed concurrently during staged replace (expectedSnapshot=%s, actualSnapshot=%s).",
                            identifier.getFullName(),
                            expectedSnapshotId,
                            preTruncateSnapshot == null ? null : preTruncateSnapshot.id()));
        }
        truncateTableWithUser(currentTable, expectedSnapshotId, truncateCommitUser);
        return preTruncateSnapshot;
    }

    private void truncateTableWithUser(
            FileStoreTable table, long expectedSnapshotId, String truncateCommitUser) {
        try (TableCommitImpl commit = table.newCommit(truncateCommitUser)) {
            commit.withExpectedLatestSnapshot(expectedSnapshotId);
            commit.truncateTable();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    protected void verifyPostTruncateHead(
            Identifier identifier,
            FileStoreTable table,
            @Nullable Snapshot preTruncateSnapshot,
            String truncateCommitUser) {
        SnapshotManager sm = table.snapshotManager();
        sm.invalidateCache();
        if (preTruncateSnapshot == null) {
            Long actualSnapshotId = sm.latestSnapshotId();
            if (actualSnapshotId != null) {
                throw new ConcurrentModificationException(
                        String.format(
                                "Table %s data changed concurrently during replaceTable (expectedSnapshot=null, actualSnapshot=%s).",
                                identifier.getFullName(), actualSnapshotId));
            }
            return;
        }
        long expectedTruncateId = preTruncateSnapshot.id() + 1;
        Snapshot actual = sm.latestSnapshot();
        if (actual == null
                || actual.id() != expectedTruncateId
                || actual.operation() != Snapshot.Operation.TRUNCATE
                || !Objects.equals(actual.commitUser(), truncateCommitUser)
                || sm.snapshotExists(expectedTruncateId + 1)) {
            throw new ConcurrentModificationException(
                    String.format(
                            "Table %s data changed concurrently during replaceTable (expected TRUNCATE snapshot %d, actual=%s).",
                            identifier.getFullName(),
                            expectedTruncateId,
                            actual == null ? "null" : actual.id() + ":" + actual.operation()));
        }
    }

    public static boolean hasPublishedDataSnapshotSafely(
            FileStoreTable table, @Nullable Long preDataSnapshotId, @Nullable String commitUser) {
        try {
            SnapshotManager snapshotManager = table.snapshotManager();
            snapshotManager.invalidateCache();
            Long latestId = snapshotManager.latestSnapshotId();
            if (latestId == null) {
                return false;
            }
            long minDataSnapshotId =
                    preDataSnapshotId == null ? Snapshot.FIRST_SNAPSHOT_ID : preDataSnapshotId + 1;
            if (latestId < minDataSnapshotId) {
                return false;
            }
            if (commitUser == null) {
                return true;
            }
            boolean sawMissingSnapshot = false;
            Long earliestId = snapshotManager.earliestSnapshotId();
            if (earliestId != null && earliestId > minDataSnapshotId) {
                sawMissingSnapshot = true;
            }
            long lowerBound =
                    earliestId != null
                            ? Math.max(minDataSnapshotId, earliestId)
                            : minDataSnapshotId;
            for (long id = latestId; id >= lowerBound; id--) {
                Snapshot snapshot;
                try {
                    snapshot = snapshotManager.tryGetSnapshot(id);
                } catch (FileNotFoundException missing) {
                    sawMissingSnapshot = true;
                    continue;
                }
                if (commitUser.equals(snapshot.commitUser())) {
                    return true;
                }
            }
            if (sawMissingSnapshot) {
                LOG.warn(
                        "Snapshots between {} and {} were concurrently expired while checking staged data publication for {}; assuming published to avoid deleting live files.",
                        minDataSnapshotId,
                        latestId,
                        table.fullName());
                return true;
            }
            return false;
        } catch (Exception checkError) {
            LOG.warn(
                    "Failed to inspect latest snapshot after staged data publish failure for {}; assuming published to avoid rolling back committed data.",
                    table.fullName(),
                    checkError);
            return true;
        }
    }

    protected void rollbackTruncateUnderLockQuietly(
            FileStoreTable table,
            @Nullable Snapshot preTruncateSnapshot,
            String truncateCommitUser,
            Throwable primaryError) {
        if (preTruncateSnapshot == null) {
            return;
        }
        try {
            SnapshotManager snapshotManager = table.snapshotManager();
            snapshotManager.invalidateCache();
            long truncatedId = preTruncateSnapshot.id() + 1;
            Long latestId = snapshotManager.latestSnapshotId();
            if (latestId == null
                    || latestId != truncatedId
                    || snapshotManager.snapshotExists(truncatedId + 1)) {
                return;
            }
            Snapshot latest = snapshotManager.latestSnapshot();
            if (latest == null
                    || latest.id() != truncatedId
                    || latest.operation() != Snapshot.Operation.TRUNCATE
                    || !Objects.equals(latest.commitUser(), truncateCommitUser)) {
                return;
            }
            if (!snapshotManager.snapshotExists(preTruncateSnapshot.id())) {
                LOG.warn(
                        "Skipping truncate rollback for {} because pre-truncate snapshot {} no longer exists.",
                        table.fullName(),
                        preTruncateSnapshot.id());
                return;
            }
            IcebergCommitCallback.markRetirePendingForRollback(table);
            snapshotManager.commitLatestHint(preTruncateSnapshot.id());
            snapshotManager.deleteSnapshot(truncatedId);
            snapshotManager.invalidateCache();
            IcebergCommitCallback.rollbackMetadataForTruncate(
                    table.copyWithLatestSchema(), preTruncateSnapshot.id(), truncatedId);
        } catch (Throwable rollbackError) {
            primaryError.addSuppressed(rollbackError);
        }
    }

    protected void rollbackSchemaUnderLockQuietly(
            FileStoreTable table, long targetSchemaId, Throwable primaryError) {
        try {
            SnapshotManager snapshotManager = table.snapshotManager();
            snapshotManager.invalidateCache();
            table.schemaManager()
                    .rollbackTo(
                            targetSchemaId,
                            snapshotManager,
                            table.tagManager(),
                            table.changelogManager());
        } catch (Throwable rollbackError) {
            primaryError.addSuppressed(rollbackError);
        }
    }

    /** Append a new schema (id = latest + 1) via atomic CAS. Returns the new schema id. */
    protected long appendNewSchema(FileStoreTable existingTable, Schema newSchema)
            throws Exception {
        SchemaManager sm = existingTable.schemaManager();
        while (true) {
            TableSchema latest = sm.latestOrThrow("Cannot replace: schema chain is empty.");
            TableSchema staged = TableSchema.create(latest.id() + 1, newSchema);
            if (sm.commit(staged)) {
                return staged.id();
            }
        }
    }

    protected void truncateTable(FileStoreTable existingTable) {
        try (TableCommitImpl commit =
                existingTable.newCommit("replace-table-" + java.util.UUID.randomUUID())) {
            commit.truncateTable();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Table getTable(Identifier identifier) throws TableNotExistException {
        return CatalogUtils.loadTable(
                this,
                identifier,
                p -> fileIO(),
                this::fileIO,
                this::loadTableMetadata,
                lockFactory().orElse(null),
                lockContext().orElse(null),
                context,
                false);
    }

    @Override
    public Table getTableById(String tableId) throws TableIdNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void createBranch(Identifier identifier, String branch, @Nullable String fromTag)
            throws TableNotExistException, BranchAlreadyExistException, TagNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void dropBranch(Identifier identifier, String branch) throws BranchNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void renameBranch(Identifier identifier, String fromBranch, String toBranch)
            throws BranchNotExistException, BranchAlreadyExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void fastForward(Identifier identifier, String branch) throws BranchNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<String> listBranches(Identifier identifier) throws TableNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public GetTagResponse getTag(Identifier identifier, String tagName)
            throws TableNotExistException, TagNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void createTag(
            Identifier identifier,
            String tagName,
            @Nullable Long snapshotId,
            @Nullable String timeRetained,
            boolean ignoreIfExists)
            throws TableNotExistException, SnapshotNotExistException, TagAlreadyExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public PagedList<String> listTagsPaged(
            Identifier identifier,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String tagNamePrefix)
            throws TableNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void deleteTag(Identifier identifier, String tagName)
            throws TableNotExistException, TagNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean commitSnapshot(
            Identifier identifier,
            @Nullable String tableUuid,
            @Nullable String baseSnapshotUuid,
            Snapshot snapshot,
            List<PartitionStatistics> statistics) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Optional<TableSnapshot> loadSnapshot(Identifier identifier) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Optional<Snapshot> loadSnapshot(Identifier identifier, String version) {
        throw new UnsupportedOperationException();
    }

    @Override
    public PagedList<Snapshot> listSnapshotsPaged(
            Identifier identifier, @Nullable Integer maxResults, @Nullable String pageToken) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void rollbackTo(
            Identifier identifier,
            @Nullable String tableUuid,
            Instant instant,
            @Nullable Long fromSnapshot)
            throws Catalog.TableNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean supportsListObjectsPaged() {
        return false;
    }

    @Override
    public boolean supportsVersionManagement() {
        return false;
    }

    @Override
    public boolean supportsPartitionModification() {
        return false;
    }

    @Override
    public TableQueryAuthResult authTableQuery(Identifier identifier, List<String> select) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<String> listFunctions(String databaseName) {
        return Collections.emptyList();
    }

    @Override
    public Function getFunction(Identifier identifier) throws FunctionNotExistException {
        throw new FunctionNotExistException(identifier);
    }

    @Override
    public void createFunction(Identifier identifier, Function function, boolean ignoreIfExists)
            throws FunctionAlreadyExistException, DatabaseNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void dropFunction(Identifier identifier, boolean ignoreIfNotExists)
            throws FunctionNotExistException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void alterFunction(
            Identifier identifier, List<FunctionChange> changes, boolean ignoreIfNotExists)
            throws FunctionNotExistException, DefinitionAlreadyExistException,
                    DefinitionNotExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Create a {@link FormatTable} identified by the given {@link Identifier}.
     *
     * @param identifier Path of the table
     * @param schema Schema of the table
     */
    public void createFormatTable(Identifier identifier, Schema schema) {
        throw new UnsupportedOperationException(
                this.getClass().getName() + " currently does not support format table");
    }

    /**
     * Create an {@link ObjectTable} identified by the given {@link Identifier}.
     *
     * @param identifier Path of the table
     * @param schema Schema of the table
     */
    public void createObjectTable(Identifier identifier, Schema schema) {
        throw new UnsupportedOperationException(
                this.getClass().getName() + " currently does not support object table");
    }

    /**
     * Build a {@link Schema} with the fixed fields of {@link ObjectTable} and the options from the
     * given schema. Object Table has a fixed schema and does not support custom fields, so the
     * user-provided fields are ignored.
     *
     * @param schema the user-provided schema containing options (type=object-table, path, etc.)
     * @return a new schema with ObjectTable's fixed fields and the user-provided options
     */
    protected static Schema buildObjectTableSchema(Schema schema) {
        RowType schemaRowType = ObjectTable.SCHEMA;
        Schema.Builder builder = Schema.newBuilder();
        for (DataField field : schemaRowType.getFields()) {
            builder.column(field.name(), field.type(), field.description());
        }
        builder.options(schema.options());
        if (schema.comment() != null) {
            builder.comment(schema.comment());
        }
        return builder.build();
    }

    /**
     * Get warehouse path for specified database. If a catalog would like to provide individual path
     * for each database, this method can be `Override` in that catalog.
     *
     * @param database The given database name
     * @return The warehouse path for the database
     */
    public Path newDatabasePath(String database) {
        return newDatabasePath(warehouse(), database);
    }

    protected TableMetadata loadTableMetadata(Identifier identifier) throws TableNotExistException {
        return new TableMetadata(loadTableSchema(identifier), false, null);
    }

    protected abstract TableSchema loadTableSchema(Identifier identifier)
            throws TableNotExistException;

    public Path getTableLocation(Identifier identifier) {
        return new Path(newDatabasePath(identifier.getDatabaseName()), identifier.getTableName());
    }

    protected void assertMainBranch(Identifier identifier) {
        if (identifier.getBranchName() != null
                && !DEFAULT_MAIN_BRANCH.equals(identifier.getBranchName())) {
            throw new UnsupportedOperationException(
                    this.getClass().getName() + " currently does not support table branches");
        }
    }

    public static Path newTableLocation(String warehouse, Identifier identifier) {
        checkNotBranch(identifier, "newTableLocation");
        checkNotSystemTable(identifier, "newTableLocation");
        return new Path(
                newDatabasePath(warehouse, identifier.getDatabaseName()),
                identifier.getTableName());
    }

    public static Path newDatabasePath(String warehouse, String database) {
        return new Path(warehouse, database + DB_SUFFIX);
    }

    private void copyTableDefaultOptions(Map<String, String> options) {
        tableDefaultOptions.forEach(options::putIfAbsent);
    }

    private void validateCustomTablePath(Map<String, String> options) {
        TableType tableType = Options.fromMap(options).get(TYPE);
        boolean isObjectTable = tableType == TableType.OBJECT_TABLE;
        if (!isObjectTable
                && !allowCustomTablePath()
                && options.containsKey(CoreOptions.PATH.key())) {
            throw new UnsupportedOperationException(
                    String.format(
                            "The current catalog %s does not support specifying the table path when creating a table.",
                            this.getClass().getSimpleName()));
        }
    }

    // =============================== Meta in File System =====================================

    protected List<String> listDatabasesInFileSystem(Path warehouse) throws IOException {
        List<String> databases = new ArrayList<>();
        for (FileStatus status : fileIO(warehouse).listDirectories(warehouse)) {
            Path path = status.getPath();
            if (status.isDir() && path.getName().endsWith(DB_SUFFIX)) {
                String fileName = path.getName();
                databases.add(fileName.substring(0, fileName.length() - DB_SUFFIX.length()));
            }
        }
        return databases;
    }

    protected List<String> listTablesInFileSystem(Path databasePath) throws IOException {
        List<String> tables = new ArrayList<>();
        for (FileStatus status : fileIO(databasePath).listDirectories(databasePath)) {
            if (status.isDir() && tableExistsInFileSystem(status.getPath(), DEFAULT_MAIN_BRANCH)) {
                tables.add(status.getPath().getName());
            }
        }
        return tables;
    }

    protected boolean tableExistsInFileSystem(Path tablePath, String branchName) {
        SchemaManager schemaManager =
                new FileSystemSchemaManager(fileIO(tablePath), tablePath, branchName);

        // in order to improve the performance, check the schema-0 firstly.
        boolean schemaZeroExists = schemaManager.schemaExists(0);
        if (schemaZeroExists) {
            return true;
        } else {
            // if schema-0 not exists, fallback to check other schemas
            return !schemaManager.listAllIds().isEmpty();
        }
    }

    public Optional<TableSchema> tableSchemaInFileSystem(Path tablePath, String branchName) {
        Optional<TableSchema> schema =
                new FileSystemSchemaManager(fileIO(tablePath), tablePath, branchName).latest();
        if (!DEFAULT_MAIN_BRANCH.equals(branchName)) {
            schema =
                    schema.map(
                            s -> {
                                Options branchOptions = new Options(s.options());
                                branchOptions.set(CoreOptions.BRANCH, branchName);
                                return s.copy(branchOptions.toMap());
                            });
        }
        schema.ifPresent(s -> putPathOption(s, tablePath));
        return schema;
    }

    /** Set the PATH option on the loaded schema. */
    protected void putPathOption(TableSchema schema, Path tablePath) {
        schema.options().put(PATH.key(), tablePath.toString());
    }
}
