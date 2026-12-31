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

package org.apache.paimon.jdbc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.PagedList;
import org.apache.paimon.TableType;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.AbstractCatalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.CatalogLockContext;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Database;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.PropertyChange;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.jdbc.JdbcUtils.JdbcViewConflictException;
import org.apache.paimon.jdbc.JdbcUtils.JdbcViewConflictKind;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;
import org.apache.paimon.view.ViewImpl;
import org.apache.paimon.view.ViewSchema;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMap;
import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;
import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;
import org.apache.paimon.shade.guava30.com.google.common.collect.Sets;
import org.apache.paimon.shade.guava30.com.google.common.util.concurrent.Striped;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.CoreOptions.TYPE;
import static org.apache.paimon.catalog.CatalogUtils.checkNotBranch;
import static org.apache.paimon.catalog.CatalogUtils.checkNotLakeStreamTable;
import static org.apache.paimon.catalog.CatalogUtils.checkNotSystemDatabase;
import static org.apache.paimon.catalog.CatalogUtils.checkNotSystemTable;
import static org.apache.paimon.catalog.CatalogUtils.validateCreateTable;
import static org.apache.paimon.jdbc.JdbcCatalogOptions.LOCK_ENABLED;
import static org.apache.paimon.jdbc.JdbcCatalogOptions.LOCK_TYPE;
import static org.apache.paimon.jdbc.JdbcUtils.deleteProperties;
import static org.apache.paimon.jdbc.JdbcUtils.execute;
import static org.apache.paimon.jdbc.JdbcUtils.insertProperties;
import static org.apache.paimon.jdbc.JdbcUtils.updateProperties;
import static org.apache.paimon.jdbc.JdbcUtils.updateTable;

/* This file is based on source code from the Iceberg Project (http://iceberg.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/** Support jdbc catalog. */
public class JdbcCatalog extends AbstractCatalog {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcCatalog.class);

    public static final String PROPERTY_PREFIX = "jdbc.";
    private static final String DATABASE_EXISTS_PROPERTY = "exists";
    private static final int LOCAL_LOCK_STRIPES = 64;

    private final JdbcClientPool connections;
    private final String catalogKey;
    private final Options options;
    private final String warehouse;

    /**
     * Per-JVM stripe locks keyed by (catalogKey, database, objectName). They guarantee that the new
     * table / view name validation and metadata write happen atomically within the same process
     * even when the catalog-level distributed lock is disabled (e.g. {@code lock.enabled = false}).
     */
    private static final Striped<java.util.concurrent.locks.Lock> LOCAL_LOCKS =
            Striped.lazyWeakLock(LOCAL_LOCK_STRIPES);

    protected JdbcCatalog(
            FileIO fileIO, String catalogKey, CatalogContext context, String warehouse) {
        super(fileIO, context);
        this.catalogKey = catalogKey;
        this.options = context.options();
        this.warehouse = warehouse;
        Preconditions.checkNotNull(options, "Invalid catalog properties: null");
        this.connections = new CachedJdbcClientPool(options, options.toMap()).get();
        try {
            initializeCatalogTablesIfNeed();
        } catch (SQLException e) {
            throw new RuntimeException("Cannot initialize JDBC catalog", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to initialize", e);
        }
    }

    @VisibleForTesting
    public JdbcClientPool getConnections() {
        return connections;
    }

    public String getCatalogKey() {
        return catalogKey;
    }

    /** Initialize catalog tables. */
    private void initializeCatalogTablesIfNeed() throws SQLException, InterruptedException {
        String uri = options.get(CatalogOptions.URI.key());
        Preconditions.checkNotNull(uri, "JDBC connection URI is required");
        // Check and create catalog table.
        connections.run(
                conn -> {
                    DatabaseMetaData dbMeta = conn.getMetaData();
                    try (ResultSet tableExists =
                            dbMeta.getTables(null, null, JdbcUtils.CATALOG_TABLE_NAME, null)) {
                        if (tableExists.next()) {
                            return true;
                        }
                    }
                    try (PreparedStatement statement =
                            conn.prepareStatement(JdbcUtils.CREATE_CATALOG_TABLE)) {
                        return statement.execute();
                    }
                });

        // Check and create database properties table.
        connections.run(
                conn -> {
                    DatabaseMetaData dbMeta = conn.getMetaData();
                    try (ResultSet tableExists =
                            dbMeta.getTables(
                                    null, null, JdbcUtils.DATABASE_PROPERTIES_TABLE_NAME, null)) {
                        if (tableExists.next()) {
                            return true;
                        }
                    }
                    try (PreparedStatement statement =
                            conn.prepareStatement(JdbcUtils.CREATE_DATABASE_PROPERTIES_TABLE)) {
                        return statement.execute();
                    }
                });

        // Check and create table properties table. It is only used to sync table properties.
        if (syncTableProperties()) {
            createTablePropertiesTableIfNeed();
        }

        // Check and create view table.
        connections.run(
                conn -> {
                    DatabaseMetaData dbMeta = conn.getMetaData();
                    try (ResultSet tableExists =
                            dbMeta.getTables(null, null, JdbcUtils.VIEW_TABLE_NAME, null)) {
                        if (tableExists.next()) {
                            return true;
                        }
                    }
                    try (PreparedStatement statement =
                            conn.prepareStatement(JdbcUtils.CREATE_VIEW_TABLE)) {
                        return statement.execute();
                    }
                });

        // if lock enabled, Check and create distributed lock table.
        if (lockEnabled()) {
            JdbcUtils.createDistributedLockTable(connections, options);
        }
    }

    private void createTablePropertiesTableIfNeed() throws SQLException, InterruptedException {
        try {
            connections.run(
                    conn -> {
                        DatabaseMetaData dbMeta = conn.getMetaData();
                        try (ResultSet tableExists =
                                dbMeta.getTables(
                                        null, null, JdbcUtils.TABLE_PROPERTIES_TABLE_NAME, null)) {
                            if (tableExists.next()) {
                                return true;
                            }
                        }
                        try (PreparedStatement statement =
                                conn.prepareStatement(JdbcUtils.CREATE_TABLE_PROPERTIES_TABLE)) {
                            return statement.execute();
                        }
                    });
        } catch (SQLException e) {
            throw new SQLException(
                    String.format(
                            "Failed to create table '%s', which is used to sync table properties. "
                                    + "Set '%s' to false if the sync is not needed, or create the "
                                    + "table before the catalog starts (for example with shorter "
                                    + "key columns on MySQL with utf8mb4).",
                            JdbcUtils.TABLE_PROPERTIES_TABLE_NAME,
                            CatalogOptions.SYNC_ALL_PROPERTIES.key()),
                    e);
        }
    }

    @Override
    public String warehouse() {
        return warehouse;
    }

    @Override
    public CatalogLoader catalogLoader() {
        return new JdbcCatalogLoader(fileIO, catalogKey, context, warehouse);
    }

    @Override
    public List<String> listDatabases() {
        List<String> databases = Lists.newArrayList();
        databases.addAll(
                fetch(
                        row -> row.getString(JdbcUtils.TABLE_DATABASE),
                        JdbcUtils.LIST_ALL_TABLE_DATABASES_SQL,
                        catalogKey));

        databases.addAll(
                fetch(
                        row -> row.getString(JdbcUtils.DATABASE_NAME),
                        JdbcUtils.LIST_ALL_PROPERTY_DATABASES_SQL,
                        catalogKey));
        databases.addAll(
                fetch(
                        row -> row.getString(JdbcUtils.VIEW_DATABASE),
                        JdbcUtils.LIST_ALL_VIEW_DATABASES_SQL,
                        catalogKey));
        return databases.stream().distinct().collect(Collectors.toList());
    }

    @Override
    protected Database getDatabaseImpl(String databaseName) throws DatabaseNotExistException {
        if (!JdbcUtils.databaseExists(connections, catalogKey, databaseName)) {
            throw new DatabaseNotExistException(databaseName);
        }
        Map<String, String> options = Maps.newHashMap();
        options.putAll(fetchProperties(databaseName));
        if (!options.containsKey(DB_LOCATION_PROP)) {
            options.put(DB_LOCATION_PROP, newDatabasePath(databaseName).getName());
        }
        options.remove(DATABASE_EXISTS_PROPERTY);
        return Database.of(databaseName, options, null);
    }

    @Override
    protected void createDatabaseImpl(String name, Map<String, String> properties) {
        Map<String, String> createProps = new HashMap<>();
        createProps.put(DATABASE_EXISTS_PROPERTY, "true");
        if (properties != null && !properties.isEmpty()) {
            createProps.putAll(properties);
        }

        if (!createProps.containsKey(DB_LOCATION_PROP)) {
            Path databasePath = newDatabasePath(name);
            createProps.put(DB_LOCATION_PROP, databasePath.toString());
        }
        insertProperties(connections, catalogKey, name, createProps);
    }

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

        if (!cascade && (!listTables(name).isEmpty() || !listViews(name).isEmpty())) {
            throw new DatabaseNotEmptyException(name);
        }

        dropDatabaseImpl(name);
    }

    @Override
    protected void dropDatabaseImpl(String name) {
        // Delete table from paimon_tables
        execute(connections, JdbcUtils.DELETE_TABLES_SQL, catalogKey, name);
        // Delete properties from paimon_database_properties
        execute(connections, JdbcUtils.DELETE_ALL_DATABASE_PROPERTIES_SQL, catalogKey, name);
        // Delete table properties from paimon_table_properties
        if (syncTableProperties()) {
            execute(
                    connections,
                    JdbcUtils.DELETE_ALL_TABLE_PROPERTIES_FOR_DB_SQL,
                    catalogKey,
                    name);
        }
        // Delete views from paimon_views.
        execute(connections, JdbcUtils.DELETE_VIEWS_SQL, catalogKey, name);
    }

    @Override
    protected void alterDatabaseImpl(String name, List<PropertyChange> changes) {
        Pair<Map<String, String>, Set<String>> setPropertiesToRemoveKeys =
                PropertyChange.getSetPropertiesToRemoveKeys(changes);
        Map<String, String> setProperties = setPropertiesToRemoveKeys.getLeft();
        Set<String> removeKeys = setPropertiesToRemoveKeys.getRight();
        Map<String, String> startingProperties = fetchProperties(name);
        Map<String, String> inserts = Maps.newHashMap();
        Map<String, String> updates = Maps.newHashMap();
        Set<String> removes = Sets.newHashSet();
        if (!setProperties.isEmpty()) {
            setProperties.forEach(
                    (k, v) -> {
                        if (!startingProperties.containsKey(k)) {
                            inserts.put(k, v);
                        } else {
                            updates.put(k, v);
                        }
                    });
        }
        if (!removeKeys.isEmpty()) {
            removeKeys.forEach(
                    k -> {
                        if (startingProperties.containsKey(k)) {
                            removes.add(k);
                        }
                    });
        }
        if (!inserts.isEmpty()) {
            insertProperties(connections, catalogKey, name, inserts);
        }
        if (!updates.isEmpty()) {
            updateProperties(connections, catalogKey, name, updates);
        }
        if (!removes.isEmpty()) {
            deleteProperties(connections, catalogKey, name, removes);
        }
    }

    @Override
    protected List<String> listTablesImpl(String databaseName) {
        return fetch(
                row -> row.getString(JdbcUtils.TABLE_NAME),
                JdbcUtils.LIST_TABLES_SQL,
                catalogKey,
                databaseName);
    }

    @Override
    public void createTable(Identifier identifier, Schema schema, boolean ignoreIfExists)
            throws TableAlreadyExistException, DatabaseNotExistException {
        checkNotBranch(identifier, "createTable");
        checkNotSystemTable(identifier, "createTable");
        validateCreateTable(schema, false);
        validateCustomTablePath(schema.options());

        getDatabase(identifier.getDatabaseName());

        copyTableDefaultOptions(schema.options());
        validateCreateTable(schema, false);

        TableType tableType = Options.fromMap(schema.options()).get(TYPE);
        switch (tableType) {
            case TABLE:
            case MATERIALIZED_TABLE:
                try {
                    runWithLock(
                            identifier,
                            () -> {
                                if (!validateTableNotExists(identifier, ignoreIfExists)) {
                                    return null;
                                }
                                createTableImplWithLock(identifier, schema);
                                return null;
                            });
                } catch (TableAlreadyExistException e) {
                    throw e;
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to create table " + identifier.getFullName(), e);
                }
                break;
            case FORMAT_TABLE:
                try {
                    runWithLock(
                            identifier,
                            () -> {
                                if (!validateTableNotExists(identifier, ignoreIfExists)) {
                                    return null;
                                }
                                createFormatTable(identifier, schema);
                                return null;
                            });
                } catch (TableAlreadyExistException e) {
                    throw e;
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to create table " + identifier.getFullName(), e);
                }
                break;
            case OBJECT_TABLE:
                try {
                    runWithLock(
                            identifier,
                            () -> {
                                if (!validateTableNotExists(identifier, ignoreIfExists)) {
                                    return null;
                                }
                                createObjectTable(identifier, schema);
                                return null;
                            });
                } catch (TableAlreadyExistException e) {
                    throw e;
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to create table " + identifier.getFullName(), e);
                }
                break;
        }
    }

    @Override
    public void createObjectTable(Identifier identifier, Schema schema) {
        try {
            Path tablePath = getTableLocation(identifier);
            schema.options().putIfAbsent(PATH.key(), tablePath.toString());
            Schema objectSchema = buildObjectTableSchema(schema);
            fileIO.mkdirs(tablePath);

            // Write schema file via SchemaManager.commit()
            SchemaManager schemaManager = getSchemaManager(identifier);
            TableSchema tableSchema = TableSchema.create(0, objectSchema);
            if (!schemaManager.commit(tableSchema)) {
                throw new RuntimeException(
                        "Failed to commit schema for object table " + identifier);
            }

            // Register table in JDBC catalog
            if (!JdbcUtils.insertTable(
                    connections,
                    catalogKey,
                    identifier.getDatabaseName(),
                    identifier.getTableName())) {
                fileIO.deleteDirectoryQuietly(tablePath);
                throw new RuntimeException(
                        String.format(
                                "Failed to create table %s in catalog %s",
                                identifier.getFullName(), catalogKey));
            }
            if (syncTableProperties()) {
                JdbcUtils.insertTableProperties(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getTableName(),
                        collectTableProperties(tableSchema));
            }
            LOG.debug("Successfully created object table: {}", identifier);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create table " + identifier.getFullName(), e);
        }
    }

    @Override
    public void dropTable(Identifier identifier, boolean ignoreIfNotExists)
            throws TableNotExistException {
        // Serialize drops with renames, which hold the same identifier locks from the directory
        // move through the metadata update. Holding the lock across the whole drop keeps the
        // existence check, external path collection and directory deletion consistent with that
        // move.
        try {
            runWithLock(
                    identifier,
                    () -> {
                        super.dropTable(identifier, ignoreIfNotExists);
                        return null;
                    });
        } catch (TableNotExistException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted while dropping table " + identifier.getFullName(), e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to drop table " + identifier.getFullName(), e);
        }
    }

    @Override
    protected void dropTableImpl(Identifier identifier, List<Path> externalPaths) {
        try {
            int deletedRecords =
                    execute(
                            connections,
                            JdbcUtils.DROP_TABLE_SQL,
                            catalogKey,
                            identifier.getDatabaseName(),
                            identifier.getTableName());

            if (deletedRecords == 0) {
                LOG.info("Skipping drop, table does not exist: {}", identifier);
                return;
            }
            if (syncTableProperties()) {
                execute(
                        connections,
                        JdbcUtils.DELETE_ALL_TABLE_PROPERTIES_SQL,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getTableName());
            }
            Path path = getTableLocation(identifier);
            try {
                if (fileIO.exists(path)) {
                    fileIO.deleteDirectoryQuietly(path);
                }
                for (Path externalPath : externalPaths) {
                    if (fileIO.exists(externalPath)) {
                        fileIO.deleteDirectoryQuietly(externalPath);
                    }
                }
            } catch (Exception ex) {
                LOG.error("Delete directory[{}] fail for table {}", path, identifier, ex);
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to drop table " + identifier.getFullName(), e);
        }
    }

    @Override
    protected void createTableImpl(Identifier identifier, Schema schema) {
        // Callers (currently only the overridden createTable above) are expected to invoke this
        // method while already holding the catalog lock for `identifier`. Acquiring another
        // distributed lock here would cause non-reentrant nested lock acquisition.
        createTableImplWithLock(identifier, schema);
    }

    private void createTableImplWithLock(Identifier identifier, Schema schema) {
        try {
            // create table file
            SchemaManager schemaManager = getSchemaManager(identifier);
            TableSchema tableSchema = schemaManager.createTable(schema);
            // Update schema metadata
            Path path = getTableLocation(identifier);
            if (JdbcUtils.insertTable(
                    connections,
                    catalogKey,
                    identifier.getDatabaseName(),
                    identifier.getTableName())) {
                LOG.debug("Successfully committed to new table: {}", identifier);
            } else {
                try {
                    fileIO.deleteDirectoryQuietly(path);
                } catch (Exception ee) {
                    LOG.error("Delete directory[{}] fail for table {}", path, identifier, ee);
                }
                throw new RuntimeException(
                        String.format(
                                "Failed to create table %s in catalog %s",
                                identifier.getFullName(), catalogKey));
            }
            if (syncTableProperties()) {
                JdbcUtils.insertTableProperties(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getTableName(),
                        collectTableProperties(tableSchema));
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to create table " + identifier.getFullName(), e);
        }
    }

    private boolean validateTableNotExists(Identifier identifier, boolean ignoreIfExists)
            throws TableAlreadyExistException {
        if (JdbcUtils.tableExists(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getObjectName())
                || JdbcUtils.viewExists(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getObjectName())) {
            if (ignoreIfExists) {
                return false;
            }
            throw new TableAlreadyExistException(identifier);
        }
        return true;
    }

    @Override
    public void renameTable(Identifier fromTable, Identifier toTable, boolean ignoreIfNotExists)
            throws TableNotExistException, TableAlreadyExistException {
        checkNotBranch(fromTable, "renameTable");
        checkNotBranch(toTable, "renameTable");
        checkNotSystemTable(fromTable, "renameTable");
        checkNotSystemTable(toTable, "renameTable");

        try {
            runWithLocks(
                    fromTable,
                    toTable,
                    () -> {
                        // Re-check existence inside the lock so that the validation is atomic
                        // with the metadata update below. This prevents races against
                        // concurrent createView / renameView / createTable targeting the same
                        // identifier (tables and views are stored in separate JDBC tables
                        // without a shared uniqueness constraint).
                        Table table;
                        try {
                            table = getTable(fromTable);
                        } catch (TableNotExistException e) {
                            if (ignoreIfNotExists) {
                                return null;
                            }
                            throw new TableNotExistException(fromTable);
                        }
                        checkNotLakeStreamTable(table, fromTable, "renameTable");

                        requireDatabaseExistsForWrite(toTable);

                        if (JdbcUtils.tableExists(
                                        connections,
                                        catalogKey,
                                        toTable.getDatabaseName(),
                                        toTable.getObjectName())
                                || JdbcUtils.viewExists(
                                        connections,
                                        catalogKey,
                                        toTable.getDatabaseName(),
                                        toTable.getObjectName())) {
                            throw new TableAlreadyExistException(toTable);
                        }

                        renameTableImpl(fromTable, toTable);
                        return null;
                    });
        } catch (TableNotExistException | TableAlreadyExistException e) {
            throw e;
        } catch (IllegalArgumentException e) {
            // Propagate "target database does not exist" verbatim to mirror renameView's
            // behaviour and to match RESTCatalog's BadRequest semantics.
            throw e;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new RuntimeException(
                    "Failed to rename table from "
                            + fromTable.getFullName()
                            + " to "
                            + toTable.getFullName(),
                    e);
        }
    }

    @Override
    protected void renameTableImpl(Identifier fromTable, Identifier toTable) {
        Path fromPath = getTableLocation(fromTable);
        Path toPath = getTableLocation(toTable);
        List<Long> sourceSchemaIds = Collections.emptyList();
        boolean renamedPath = false;
        AtomicBoolean commitAttempted = new AtomicBoolean(false);
        AtomicBoolean committed = new AtomicBoolean(false);
        try {
            // Invariant: rename metadata only while we still own the source directory. An empty
            // schema list means the source disappeared (for example a concurrent rename) or the
            // directory is corrupt; updating the catalog alone would point at nothing.
            sourceSchemaIds = new FileSystemSchemaManager(fileIO, fromPath).listAllIds();
            if (sourceSchemaIds.isEmpty()) {
                throw new RuntimeException(
                        "Failed to rename table "
                                + fromTable.getFullName()
                                + ": source directory "
                                + fromPath
                                + " does not exist or contains no schema files.");
            }

            // FileIO.rename merges the source into an existing destination directory, so reject
            // an unregistered destination before moving anything.
            if (fileIO.exists(toPath)) {
                throw new RuntimeException(
                        "Failed to rename changes of table "
                                + toTable.getFullName()
                                + " to underlying files: destination already exists.");
            }
            // Rename the file system's table directory before updating catalog metadata, so a
            // failed move leaves the catalog unchanged. Only a successful rename establishes
            // ownership of the moved directory; a false return or an exception is treated as
            // "not moved by us" and must not trigger any recovery that could undo another
            // client's rename.
            try {
                if (!fileIO.rename(fromPath, toPath)) {
                    throw new RuntimeException(
                            "Failed to rename changes of table "
                                    + toTable.getFullName()
                                    + " to underlying files.");
                }
            } catch (IOException e) {
                throw new RuntimeException(
                        "Failed to rename changes of table "
                                + toTable.getFullName()
                                + " to underlying files.",
                        e);
            }
            try {
                verifyMovedDirectory(fromPath, toPath, sourceSchemaIds, toTable);
            } catch (IOException e) {
                RuntimeException failure =
                        new RuntimeException(
                                "Failed to rename changes of table "
                                        + toTable.getFullName()
                                        + " to underlying files: post-move verification failed.",
                                e);
                recoverMovedDirectory(
                        fromPath, toPath, sourceSchemaIds, fromTable, toTable, failure);
                throw failure;
            } catch (RuntimeException e) {
                recoverMovedDirectory(fromPath, toPath, sourceSchemaIds, fromTable, toTable, e);
                throw e;
            }
            renamedPath = true;

            // Update paimon_tables and paimon_table_properties on one connection so that both
            // changes commit or roll back together.
            try {
                connections.run(
                        conn -> {
                            boolean autoCommit = conn.getAutoCommit();
                            boolean autoCommitSet = false;
                            boolean connectionClosed = false;
                            try {
                                conn.setAutoCommit(false);
                                autoCommitSet = true;
                                updateTable(conn, catalogKey, fromTable, toTable);
                                if (syncTableProperties()) {
                                    execute(
                                            conn,
                                            JdbcUtils.RENAME_TABLE_PROPERTIES_SQL,
                                            toTable.getDatabaseName(),
                                            toTable.getObjectName(),
                                            catalogKey,
                                            fromTable.getDatabaseName(),
                                            fromTable.getObjectName());
                                }
                                commitAttempted.set(true);
                                conn.commit();
                                committed.set(true);
                            } catch (SQLException e) {
                                boolean rollbackOk = rollback(conn, e);
                                if (!rollbackOk
                                        || !autoCommitSet
                                        || (commitAttempted.get() && !committed.get())) {
                                    closeConnection(conn, e);
                                    connectionClosed = true;
                                }
                                throw e;
                            } catch (RuntimeException e) {
                                boolean rollbackOk = rollback(conn, e);
                                if (!rollbackOk
                                        || !autoCommitSet
                                        || (commitAttempted.get() && !committed.get())) {
                                    closeConnection(conn, e);
                                    connectionClosed = true;
                                }
                                throw e;
                            } finally {
                                if (!connectionClosed) {
                                    // A committed rename is durable; a failure to restore
                                    // auto-commit must not trigger directory compensation.
                                    try {
                                        conn.setAutoCommit(autoCommit);
                                    } catch (SQLException restoreError) {
                                        closeConnection(conn, restoreError);
                                        LOG.warn(
                                                "Failed to restore auto-commit after renaming table {}",
                                                toTable.getFullName(),
                                                restoreError);
                                    }
                                }
                            }
                            return null;
                        });
            } catch (SQLException e) {
                throw new RuntimeException(
                        "Failed to update table metadata for " + toTable.getFullName(), e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted in table rename", e);
            }
        } catch (Exception e) {
            if (renamedPath) {
                JdbcUtils.RenameCommitState state;
                if (committed.get()) {
                    state = JdbcUtils.RenameCommitState.COMMITTED;
                } else {
                    // Resolve the committed catalog state on a fresh connection. Rollback success
                    // proves nothing after a commit attempt, and a missing source row may mean
                    // another client dropped the table while its directory was being moved.
                    try {
                        state =
                                JdbcUtils.queryRenameState(
                                        connections, catalogKey, fromTable, toTable);
                    } catch (Exception reconcileError) {
                        e.addSuppressed(reconcileError);
                        state = JdbcUtils.RenameCommitState.UNKNOWN;
                    }
                }

                if (state == JdbcUtils.RenameCommitState.COMMITTED) {
                    // The metadata change is durable (possibly despite a lost acknowledgement).
                    // Keep the directory at its new location.
                    LOG.warn(
                            "Rename of table {} committed despite an error; skipping directory compensation.",
                            fromTable.getFullName(),
                            e);
                    return;
                }

                if (shouldCompensateDirectory(renamedPath, committed.get(), state)) {
                    compensateDirectory(e, fromPath, toPath);
                } else if (state == JdbcUtils.RenameCommitState.NEITHER) {
                    cleanupMovedDirectoryAfterDrop(e, toPath, sourceSchemaIds);
                }
            }
            throw new RuntimeException("Failed to rename table " + fromTable.getFullName(), e);
        }
    }

    /**
     * Best-effort recovery after a rename attempt failed or could not be verified. Re-checks the
     * actual filesystem state from scratch and restores the moved directory to {@code fromPath}
     * only when its ownership is clear. Recovery errors are attached to {@code cause} so the
     * original failure is never masked.
     */
    private void recoverMovedDirectory(
            Path fromPath,
            Path toPath,
            List<Long> sourceSchemaIds,
            Identifier fromTable,
            Identifier toTable,
            Exception cause) {
        JdbcUtils.RenameCommitState commitState;
        try {
            commitState = JdbcUtils.queryRenameState(connections, catalogKey, fromTable, toTable);
        } catch (Exception stateError) {
            cause.addSuppressed(stateError);
            return;
        }
        if (commitState != JdbcUtils.RenameCommitState.NOT_COMMITTED) {
            cause.addSuppressed(
                    new IOException(
                            "Not restoring table directory from "
                                    + toPath
                                    + " to "
                                    + fromPath
                                    + ": committed catalog state is "
                                    + commitState
                                    + "."));
            return;
        }

        Path nested = new Path(toPath, fromPath.getName());
        try {
            if (fileIO.exists(fromPath)) {
                if (new FileSystemSchemaManager(fileIO, fromPath)
                        .listAllIds()
                        .containsAll(sourceSchemaIds)) {
                    return;
                }
                cause.addSuppressed(
                        new IOException(
                                "Not restoring table directory to "
                                        + fromPath
                                        + ": source path exists without the expected schema"
                                        + " files."));
                return;
            }

            Path ownedDirectory = null;
            if (fileIO.exists(nested)
                    && new FileSystemSchemaManager(fileIO, nested)
                            .listAllIds()
                            .containsAll(sourceSchemaIds)) {
                ownedDirectory = nested;
            } else if (new FileSystemSchemaManager(fileIO, toPath)
                    .listAllIds()
                    .containsAll(sourceSchemaIds)) {
                ownedDirectory = toPath;
            }

            if (ownedDirectory == null) {
                cause.addSuppressed(
                        new IOException(
                                "Not restoring table directory from "
                                        + toPath
                                        + " to "
                                        + fromPath
                                        + ": ownership could not be verified."));
                return;
            }

            if (fileIO.exists(fromPath)) {
                cause.addSuppressed(
                        new IOException(
                                "Not restoring table directory from "
                                        + ownedDirectory
                                        + " to "
                                        + fromPath
                                        + ": source path was recreated."));
                return;
            }

            if (!fileIO.rename(ownedDirectory, fromPath)) {
                cause.addSuppressed(
                        new IOException(
                                "Failed to restore table directory from "
                                        + ownedDirectory
                                        + " to "
                                        + fromPath));
            }
        } catch (Exception recoveryError) {
            cause.addSuppressed(recoveryError);
        }
    }

    /**
     * Verify that {@code fileIO.rename(fromPath, toPath)} put the source table directly at {@code
     * toPath}. If the destination appeared concurrently, FileIO may have nested the source under
     * {@code toPath/<sourceName>}; in that case restore only the nested source directory and never
     * move the pre-existing destination contents.
     */
    private void verifyMovedDirectory(
            Path fromPath, Path toPath, List<Long> sourceSchemaIds, Identifier toTable)
            throws IOException {
        if (fileIO.exists(fromPath)) {
            throw new RuntimeException(
                    "Failed to rename changes of table "
                            + toTable.getFullName()
                            + " to underlying files: source directory still exists after move.");
        }

        FileSystemSchemaManager targetManager = new FileSystemSchemaManager(fileIO, toPath);
        Path nested = new Path(toPath, fromPath.getName());
        boolean rootOwnsSource = targetManager.listAllIds().containsAll(sourceSchemaIds);
        boolean nestedOwnsSource =
                fileIO.exists(nested)
                        && new FileSystemSchemaManager(fileIO, nested)
                                .listAllIds()
                                .containsAll(sourceSchemaIds);

        if (rootOwnsSource && !nestedOwnsSource) {
            return;
        }

        if (nestedOwnsSource) {
            // A concurrent destination directory appeared between the pre-check and the move.
            // Move back only the nested source directory, leaving the destination untouched.
            try {
                if (!fileIO.rename(nested, fromPath)) {
                    throw new RuntimeException(
                            "Failed to rename changes of table "
                                    + toTable.getFullName()
                                    + " to underlying files: destination already exists and the"
                                    + " nested source could not be restored.");
                }
            } catch (IOException e) {
                throw new RuntimeException(
                        "Failed to rename changes of table "
                                + toTable.getFullName()
                                + " to underlying files: destination already exists and the"
                                + " nested source could not be restored.",
                        e);
            }
            throw new RuntimeException(
                    "Failed to rename changes of table "
                            + toTable.getFullName()
                            + " to underlying files: destination already exists.");
        }

        throw new RuntimeException(
                "Failed to rename changes of table "
                        + toTable.getFullName()
                        + " to underlying files: moved directory does not contain the source"
                        + " schema files.");
    }

    private void compensateDirectory(Exception cause, Path fromPath, Path toPath) {
        try {
            if (fileIO.exists(fromPath)) {
                // Another actor recreated the source path; moving toPath back would nest it.
                cause.addSuppressed(
                        new IOException(
                                "Not restoring table directory from "
                                        + toPath
                                        + " to "
                                        + fromPath
                                        + ": source path already exists."));
                return;
            }
        } catch (IOException checkError) {
            cause.addSuppressed(checkError);
            return;
        }
        try {
            if (!fileIO.rename(toPath, fromPath)) {
                cause.addSuppressed(
                        new IOException(
                                "Failed to restore table directory from "
                                        + toPath
                                        + " to "
                                        + fromPath));
            }
        } catch (IOException renameBack) {
            cause.addSuppressed(renameBack);
        }
    }

    /**
     * Best-effort cleanup of the moved directory after the source table was dropped while it was
     * being renamed. Only the directory that passed move verification is deleted, and only while it
     * still contains the source schema files.
     */
    private void cleanupMovedDirectoryAfterDrop(
            Exception cause, Path toPath, List<Long> sourceSchemaIds) {
        try {
            if (!sourceSchemaIds.isEmpty()
                    && fileIO.exists(toPath)
                    && new FileSystemSchemaManager(fileIO, toPath)
                            .listAllIds()
                            .containsAll(sourceSchemaIds)) {
                fileIO.deleteDirectoryQuietly(toPath);
            } else {
                cause.addSuppressed(
                        new IOException(
                                "Not removing moved table directory at "
                                        + toPath
                                        + ": directory does not contain the moved source schema"
                                        + " files."));
            }
        } catch (Exception cleanupError) {
            cause.addSuppressed(cleanupError);
        }
    }

    /**
     * Decide whether a failed rename should move the directory back. Compensation is only safe when
     * the committed catalog state was resolved as not renamed. A dropped source ({@code NEITHER})
     * or an unknown state must not be compensated.
     */
    @VisibleForTesting
    static boolean shouldCompensateDirectory(
            boolean renamedPath, boolean committed, JdbcUtils.RenameCommitState state) {
        return renamedPath && !committed && state == JdbcUtils.RenameCommitState.NOT_COMMITTED;
    }

    private static boolean rollback(Connection conn, Exception cause) {
        try {
            conn.rollback();
            return true;
        } catch (SQLException rollbackError) {
            cause.addSuppressed(rollbackError);
            return false;
        }
    }

    private static void closeConnection(Connection conn, Exception cause) {
        try {
            conn.close();
        } catch (SQLException closeError) {
            cause.addSuppressed(closeError);
        }
    }

    protected void alterTableImpl(Identifier identifier, List<SchemaChange> changes)
            throws ColumnAlreadyExistException, TableNotExistException, ColumnNotExistException {
        assertMainBranch(identifier);
        SchemaManager schemaManager = getSchemaManager(identifier);
        try {
            runWithLock(identifier, () -> schemaManager.commitChanges(changes));
            if (syncTableProperties()) {
                TableSchema updatedSchema = schemaManager.latest().get();
                execute(
                        connections,
                        JdbcUtils.DELETE_ALL_TABLE_PROPERTIES_SQL,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getTableName());
                JdbcUtils.insertTableProperties(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getTableName(),
                        collectTableProperties(updatedSchema));
            }
        } catch (TableNotExistException
                | ColumnAlreadyExistException
                | ColumnNotExistException
                | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to alter table " + identifier.getFullName(), e);
        }
    }

    /**
     * Use {@code putIfAbsent} because a JDBC catalog stores the schema file at the warehouse
     * default path while an object table's PATH option may point to a different user-specified data
     * directory. Overwriting would wrongly redirect the object table to the schema directory.
     */
    @Override
    protected void putPathOption(TableSchema schema, Path tablePath) {
        schema.options().putIfAbsent(PATH.key(), tablePath.toString());
    }

    @Override
    protected TableSchema loadTableSchema(Identifier identifier) throws TableNotExistException {
        assertMainBranch(identifier);
        if (!JdbcUtils.tableExists(
                connections, catalogKey, identifier.getDatabaseName(), identifier.getTableName())) {
            throw new TableNotExistException(identifier);
        }
        Path tableLocation = getTableLocation(identifier);
        return tableSchemaInFileSystem(tableLocation, identifier.getBranchNameOrDefault())
                .orElseThrow(
                        () -> new RuntimeException("There is no paimon table in " + tableLocation));
    }

    @Override
    protected boolean tableExists(Identifier identifier) {
        return JdbcUtils.tableExists(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getTableName())
                || super.tableExists(identifier);
    }

    @Override
    public boolean caseSensitive() {
        return false;
    }

    @Override
    public Optional<CatalogLockFactory> lockFactory() {
        if (!lockEnabled()) {
            return Optional.empty();
        }
        String type = options.get(LOCK_TYPE);
        return type == null ? defaultLockFactory() : Optional.of(CatalogLockFactory.discover(type));
    }

    @Override
    protected boolean lockEnabled() {
        return options.getOptional(LOCK_ENABLED).orElse(fileIO.isObjectStore());
    }

    @Override
    public Optional<CatalogLockFactory> defaultLockFactory() {
        return Optional.of(new JdbcCatalogLockFactory());
    }

    @Override
    public Optional<CatalogLockContext> lockContext() {
        return Optional.of(new JdbcCatalogLockContext(catalogKey, options));
    }

    public <T> T runWithLock(Identifier identifier, Callable<T> callable) throws Exception {
        // Always serialize same-identifier mutations within a single JVM via stripe locks. This
        // keeps the table/view name uniqueness invariant intact even when the JDBC distributed
        // lock is disabled, so that view operations never silently degrade to a non-atomic
        // check-then-act.
        java.util.concurrent.locks.Lock localLock = LOCAL_LOCKS.get(lockKey(identifier));
        localLock.lock();
        try (Lock lock = createLock(identifier, null, null, new Options())) {
            return lock.runWithLock(callable);
        } finally {
            localLock.unlock();
        }
    }

    private <T> T runWithLocks(
            Identifier firstIdentifier, Identifier secondIdentifier, Callable<T> callable)
            throws Exception {
        if (firstIdentifier.equals(secondIdentifier)) {
            return runWithLock(firstIdentifier, callable);
        }

        // Logical key order does not order stripes when different identifiers hash to the same
        // locks. Acquire the local stripes first, retaining key order for distributed locks.
        List<java.util.concurrent.locks.Lock> localLocks =
                Lists.newArrayList(
                        LOCAL_LOCKS.bulkGet(
                                Lists.newArrayList(
                                        lockKey(firstIdentifier), lockKey(secondIdentifier))));
        for (java.util.concurrent.locks.Lock localLock : localLocks) {
            localLock.lock();
        }
        try {
            Identifier firstLock = firstIdentifier;
            Identifier secondLock = secondIdentifier;
            if (lockKey(firstIdentifier).compareTo(lockKey(secondIdentifier)) > 0) {
                firstLock = secondIdentifier;
                secondLock = firstIdentifier;
            }

            Identifier nestedLock = secondLock;
            return runWithLock(firstLock, () -> runWithLock(nestedLock, callable));
        } finally {
            for (int i = localLocks.size() - 1; i >= 0; i--) {
                localLocks.get(i).unlock();
            }
        }
    }

    private String lockKey(Identifier identifier) {
        return catalogKey + "\0" + identifier.getDatabaseName() + "\0" + identifier.getObjectName();
    }

    /**
     * Validate that the target database of a write operation exists.
     *
     * <p>The check uses {@link JdbcUtils#databaseExists}, which considers both the catalog table
     * properties and the view metadata table, so that this single helper can be shared by {@code
     * createTable}, {@code createView}, {@code renameTable} and {@code renameView}.
     *
     * <p>An {@link IllegalArgumentException} is thrown for missing databases, mirroring the
     * behavior of {@code RESTCatalog.renameView} for {@code BadRequest} errors.
     */
    private void requireDatabaseExistsForWrite(Identifier identifier) {
        if (!JdbcUtils.databaseExists(connections, catalogKey, identifier.getDatabaseName())) {
            throw new IllegalArgumentException(
                    String.format("Database %s does not exist.", identifier.getDatabaseName()));
        }
    }

    private RuntimeException viewOperationException(
            String operation, Identifier identifier, Exception e) {
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        return new RuntimeException(
                "Failed to " + operation + " view " + identifier.getFullName(), e);
    }

    @Override
    public void repairCatalog() {
        List<String> databases;
        try {
            databases = listDatabasesInFileSystem(new Path(warehouse));
        } catch (IOException e) {
            throw new RuntimeException("Failed to list databases in file system", e);
        }
        for (String database : databases) {
            repairDatabase(database);
        }
    }

    @Override
    public void repairDatabase(String databaseName) {
        checkNotSystemDatabase(databaseName);

        // First check if database exists in file system
        Path databasePath = newDatabasePath(databaseName);
        List<String> tables;
        try {
            if (!fileIO.exists(databasePath)) {
                throw new RuntimeException("Database directory does not exist: " + databasePath);
            }
            tables = listTablesInFileSystem(databasePath);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        if (!JdbcUtils.databaseExists(connections, catalogKey, databaseName)) {
            createDatabaseImpl(databaseName, Collections.emptyMap());
        }

        // Repair tables
        for (String table : tables) {
            try {
                repairTable(Identifier.create(databaseName, table));
            } catch (TableNotExistException ignore) {
                // Table might not exist due to concurrent operations
            }
        }
    }

    @Override
    public void repairTable(Identifier identifier) throws TableNotExistException {
        checkNotBranch(identifier, "repairTable");
        checkNotSystemTable(identifier, "repairTable");

        // First check if table exists in file system
        Path tableLocation = getTableLocation(identifier);
        TableSchema tableSchema =
                tableSchemaInFileSystem(tableLocation, identifier.getBranchNameOrDefault())
                        .orElseThrow(() -> new TableNotExistException(identifier));

        if (!JdbcUtils.databaseExists(connections, catalogKey, identifier.getDatabaseName())) {
            createDatabaseImpl(identifier.getDatabaseName(), Collections.emptyMap());
        }
        // Table exists in file system, now check if it exists in JDBC catalog
        if (!JdbcUtils.tableExists(
                connections, catalogKey, identifier.getDatabaseName(), identifier.getTableName())) {
            // Table missing from JDBC catalog, repair it
            if (JdbcUtils.insertTable(
                    connections,
                    catalogKey,
                    identifier.getDatabaseName(),
                    identifier.getTableName())) {
                LOG.debug("Successfully repaired table: {}", identifier);
            } else {
                LOG.error("Failed to repair table: {}", identifier);
            }
        }
        if (syncTableProperties()) {
            // Delete existing properties and reinsert from filesystem schema
            execute(
                    connections,
                    JdbcUtils.DELETE_ALL_TABLE_PROPERTIES_SQL,
                    catalogKey,
                    identifier.getDatabaseName(),
                    identifier.getTableName());
            JdbcUtils.insertTableProperties(
                    connections,
                    catalogKey,
                    identifier.getDatabaseName(),
                    identifier.getTableName(),
                    collectTableProperties(tableSchema));
        }
    }

    @Override
    public void close() throws Exception {
        // Do not close the connection pool here — it is shared across catalog instances
        // via CachedJdbcClientPool and will be evicted/closed by the cache when idle.
    }

    private boolean syncTableProperties() {
        return options.get(CatalogOptions.SYNC_ALL_PROPERTIES);
    }

    private void copyTableDefaultOptions(Map<String, String> tableOptions) {
        tableDefaultOptions.forEach(tableOptions::putIfAbsent);
    }

    private void validateCustomTablePath(Map<String, String> tableOptions) {
        TableType tableType = Options.fromMap(tableOptions).get(TYPE);
        boolean isObjectTable = tableType == TableType.OBJECT_TABLE;
        if (!isObjectTable && !allowCustomTablePath() && tableOptions.containsKey(PATH.key())) {
            throw new UnsupportedOperationException(
                    String.format(
                            "The current catalog %s does not support specifying the table path when creating a table.",
                            this.getClass().getSimpleName()));
        }
    }

    private Map<String, String> convertToPropertiesTableKey(TableSchema tableSchema) {
        Map<String, String> properties = new HashMap<>();
        if (!tableSchema.primaryKeys().isEmpty()) {
            properties.put(
                    CoreOptions.PRIMARY_KEY.key(), String.join(",", tableSchema.primaryKeys()));
        }
        if (!tableSchema.partitionKeys().isEmpty()) {
            properties.put(
                    CoreOptions.PARTITION.key(), String.join(",", tableSchema.partitionKeys()));
        }
        if (!tableSchema.bucketKeys().isEmpty()) {
            properties.put(
                    CoreOptions.BUCKET_KEY.key(), String.join(",", tableSchema.bucketKeys()));
        }
        return properties;
    }

    private Map<String, String> collectTableProperties(TableSchema tableSchema) {
        Map<String, String> properties = new HashMap<>(tableSchema.options());
        properties.putAll(convertToPropertiesTableKey(tableSchema));
        return properties;
    }

    private SchemaManager getSchemaManager(Identifier identifier) {
        return new FileSystemSchemaManager(fileIO, getTableLocation(identifier));
    }

    private Map<String, String> fetchProperties(String databaseName) {
        List<Map.Entry<String, String>> entries =
                fetch(
                        row ->
                                new AbstractMap.SimpleImmutableEntry<>(
                                        row.getString(JdbcUtils.DATABASE_PROPERTY_KEY),
                                        row.getString(JdbcUtils.DATABASE_PROPERTY_VALUE)),
                        JdbcUtils.GET_ALL_DATABASE_PROPERTIES_SQL,
                        catalogKey,
                        databaseName);
        return ImmutableMap.<String, String>builder().putAll(entries).build();
    }

    @FunctionalInterface
    interface RowProducer<R> {
        R apply(ResultSet result) throws SQLException;
    }

    @SuppressWarnings("checkstyle:NestedTryDepth")
    private <R> List<R> fetch(RowProducer<R> toRow, String sql, String... args) {
        try {
            return connections.run(
                    conn -> {
                        List<R> result = Lists.newArrayList();
                        try (PreparedStatement preparedStatement = conn.prepareStatement(sql)) {
                            for (int pos = 0; pos < args.length; pos += 1) {
                                preparedStatement.setString(pos + 1, args[pos]);
                            }
                            try (ResultSet rs = preparedStatement.executeQuery()) {
                                while (rs.next()) {
                                    result.add(toRow.apply(rs));
                                }
                            }
                        }
                        return result;
                    });
        } catch (SQLException e) {
            throw new RuntimeException(String.format("Failed to execute query: %s", sql), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in SQL query", e);
        }
    }

    // ======================= view methods ===============================

    @Override
    public View getView(Identifier identifier) throws ViewNotExistException {
        try {
            String viewSchemaJson =
                    JdbcUtils.getViewSchema(
                            connections,
                            catalogKey,
                            identifier.getDatabaseName(),
                            identifier.getObjectName());
            if (viewSchemaJson == null) {
                throw new ViewNotExistException(identifier);
            }

            ViewSchema viewSchema = JsonSerdeUtil.fromJson(viewSchemaJson, ViewSchema.class);
            return new ViewImpl(
                    identifier,
                    viewSchema.fields(),
                    viewSchema.query(),
                    viewSchema.dialects(),
                    viewSchema.comment(),
                    viewSchema.options());
        } catch (SQLException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new RuntimeException("Failed to get view " + identifier.getFullName(), e);
        }
    }

    @Override
    public void createView(Identifier identifier, View view, boolean ignoreIfExists)
            throws ViewAlreadyExistException, DatabaseNotExistException {
        // Check if database exists
        getDatabase(identifier.getDatabaseName());

        // Serialize view schema to JSON
        ViewSchema viewSchema =
                new ViewSchema(
                        view.rowType().getFields(),
                        view.query(),
                        view.dialects(),
                        view.comment().orElse(null),
                        view.options());
        String viewSchemaJson = JsonSerdeUtil.toJson(viewSchema);

        // Insert view
        try {
            runWithLock(
                    identifier,
                    () -> {
                        if (!validateViewNotExists(identifier, ignoreIfExists)) {
                            return null;
                        }
                        JdbcUtils.insertView(
                                connections,
                                catalogKey,
                                identifier.getDatabaseName(),
                                identifier.getObjectName(),
                                viewSchemaJson);
                        return null;
                    });
        } catch (ViewAlreadyExistException e) {
            throw e;
        } catch (JdbcViewConflictException e) {
            if (e.kind() == JdbcViewConflictKind.ALREADY_EXISTS) {
                throw new ViewAlreadyExistException(identifier, e);
            }
            throw viewOperationException("create", identifier, e);
        } catch (Exception e) {
            throw viewOperationException("create", identifier, e);
        }
    }

    private boolean validateViewNotExists(Identifier identifier, boolean ignoreIfExists)
            throws ViewAlreadyExistException {
        if (JdbcUtils.tableExists(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getObjectName())
                || JdbcUtils.viewExists(
                        connections,
                        catalogKey,
                        identifier.getDatabaseName(),
                        identifier.getObjectName())) {
            if (ignoreIfExists) {
                return false;
            }
            throw new ViewAlreadyExistException(identifier);
        }
        return true;
    }

    @Override
    public void dropView(Identifier identifier, boolean ignoreIfNotExists)
            throws ViewNotExistException {
        try {
            runWithLock(
                    identifier,
                    () -> {
                        if (!JdbcUtils.viewExists(
                                connections,
                                catalogKey,
                                identifier.getDatabaseName(),
                                identifier.getObjectName())) {
                            if (ignoreIfNotExists) {
                                return null;
                            }
                            throw new ViewNotExistException(identifier);
                        }
                        int deletedRecords =
                                execute(
                                        connections,
                                        JdbcUtils.DROP_VIEW_SQL,
                                        catalogKey,
                                        identifier.getDatabaseName(),
                                        identifier.getObjectName());
                        if (deletedRecords != 1) {
                            throw new RuntimeException(
                                    String.format(
                                            "Failed to drop view %s: affected %d rows",
                                            identifier.getFullName(), deletedRecords));
                        }
                        return null;
                    });
        } catch (ViewNotExistException e) {
            throw e;
        } catch (Exception e) {
            throw viewOperationException("drop", identifier, e);
        }
    }

    @Override
    public List<String> listViews(String databaseName) throws DatabaseNotExistException {
        if (CatalogUtils.isSystemDatabase(databaseName)) {
            return Collections.emptyList();
        }

        // Check if database exists
        if (!JdbcUtils.databaseExists(connections, catalogKey, databaseName)) {
            throw new DatabaseNotExistException(databaseName);
        }

        return fetch(
                row -> row.getString(JdbcUtils.VIEW_NAME),
                JdbcUtils.LIST_VIEWS_SQL,
                catalogKey,
                databaseName);
    }

    @Override
    public PagedList<String> listViewsPaged(
            String databaseName, Integer maxResults, String pageToken, String viewNamePattern)
            throws DatabaseNotExistException {
        if (CatalogUtils.isSystemDatabase(databaseName)) {
            return new PagedList<>(Collections.emptyList(), null);
        }

        // Check if database exists
        if (!JdbcUtils.databaseExists(connections, catalogKey, databaseName)) {
            throw new DatabaseNotExistException(databaseName);
        }

        // CatalogUtils.validateNamePattern is intentionally NOT called here: this method supports
        // pattern filtering directly via SQL LIKE. The catalog-wide supportsListByPattern flag
        // remains false until other list methods (tables/databases) also gain pattern support, so
        // that callers of those methods still get an explicit UnsupportedOperationException rather
        // than silently unfiltered results. Unlike the default implementation, this override honors
        // the pattern even though supportsListByPattern() is false.

        // Per the Catalog contract, a null OR empty pattern means "no pattern": return all views.
        boolean hasPattern = viewNamePattern != null && !viewNamePattern.isEmpty();
        // pageToken is the last view name returned by the previous page (opaque to callers). The
        // empty lower bound returns every view ordered by name.
        String cursor = pageToken == null ? "" : pageToken;

        String sql;
        String[] args;
        if (hasPattern) {
            sql = JdbcUtils.LIST_VIEWS_PAGED_WITH_PATTERN_SQL;
            args = new String[] {catalogKey, databaseName, viewNamePattern, cursor};
        } else {
            sql = JdbcUtils.LIST_VIEWS_PAGED_SQL;
            args = new String[] {catalogKey, databaseName, cursor};
        }

        // Per the Catalog contract, maxResults == null OR 0 means "no paging": return all matching
        // views, ordered, with no next page.
        if (maxResults == null || maxResults == 0) {
            List<String> views = fetch(row -> row.getString(JdbcUtils.VIEW_NAME), sql, args);
            return new PagedList<>(views, null);
        }

        Preconditions.checkArgument(maxResults > 0, "maxResults must be positive when provided");
        // Fetch one extra row to detect whether another page follows, without relying on a count.
        List<String> views =
                fetch(
                        row -> row.getString(JdbcUtils.VIEW_NAME),
                        sql + " LIMIT " + (maxResults + 1),
                        args);
        String nextPageToken = null;
        if (views.size() > maxResults) {
            // More pages remain. Drop the lookahead row and use the last returned name as the
            // cursor for the next page.
            views = new ArrayList<>(views.subList(0, maxResults));
            nextPageToken = views.get(maxResults - 1);
        }
        return new PagedList<>(views, nextPageToken);
    }

    @Override
    public PagedList<View> listViewDetailsPaged(
            String databaseName, Integer maxResults, String pageToken, String viewNamePattern)
            throws DatabaseNotExistException {
        PagedList<String> pagedViews =
                listViewsPaged(databaseName, maxResults, pageToken, viewNamePattern);
        return new PagedList<>(
                pagedViews.getElements().stream()
                        .map(
                                viewName -> {
                                    try {
                                        return getView(Identifier.create(databaseName, viewName));
                                    } catch (ViewNotExistException ignored) {
                                        LOG.warn(
                                                "view {}.{} does not exist",
                                                databaseName,
                                                viewName);
                                        return null;
                                    }
                                })
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()),
                pagedViews.getNextPageToken());
    }

    @Override
    public void renameView(Identifier fromView, Identifier toView, boolean ignoreIfNotExists)
            throws ViewNotExistException, ViewAlreadyExistException {
        try {
            runWithLocks(
                    fromView,
                    toView,
                    () -> {
                        if (!JdbcUtils.viewExists(
                                connections,
                                catalogKey,
                                fromView.getDatabaseName(),
                                fromView.getObjectName())) {
                            if (ignoreIfNotExists) {
                                return null;
                            }
                            throw new ViewNotExistException(fromView);
                        }

                        requireDatabaseExistsForWrite(toView);

                        if (JdbcUtils.viewExists(
                                        connections,
                                        catalogKey,
                                        toView.getDatabaseName(),
                                        toView.getObjectName())
                                || JdbcUtils.tableExists(
                                        connections,
                                        catalogKey,
                                        toView.getDatabaseName(),
                                        toView.getObjectName())) {
                            throw new ViewAlreadyExistException(toView);
                        }

                        JdbcUtils.renameView(connections, catalogKey, fromView, toView);
                        return null;
                    });
        } catch (ViewAlreadyExistException | ViewNotExistException e) {
            throw e;
        } catch (JdbcViewConflictException e) {
            if (e.kind() == JdbcViewConflictKind.ALREADY_EXISTS) {
                throw new ViewAlreadyExistException(toView, e);
            } else if (e.kind() == JdbcViewConflictKind.NOT_EXISTS) {
                throw new ViewNotExistException(fromView, e);
            }
            throw new RuntimeException(
                    "Failed to rename view from "
                            + fromView.getFullName()
                            + " to "
                            + toView.getFullName(),
                    e);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new RuntimeException(
                    "Failed to rename view from "
                            + fromView.getFullName()
                            + " to "
                            + toView.getFullName(),
                    e);
        }
    }

    @Override
    public void alterView(
            Identifier identifier, List<ViewChange> changes, boolean ignoreIfNotExists)
            throws ViewNotExistException, DialectAlreadyExistException, DialectNotExistException {
        try {
            runWithLock(
                    identifier,
                    () -> {
                        View existingView;
                        try {
                            existingView = getView(identifier);
                        } catch (ViewNotExistException e) {
                            if (ignoreIfNotExists) {
                                return null;
                            }
                            throw e;
                        }

                        Map<String, String> newOptions = new HashMap<>(existingView.options());
                        String newComment = existingView.comment().orElse(null);
                        Map<String, String> newDialects = new HashMap<>(existingView.dialects());
                        for (ViewChange change : changes) {
                            if (change instanceof ViewChange.SetViewOption) {
                                ViewChange.SetViewOption setOption =
                                        (ViewChange.SetViewOption) change;
                                newOptions.put(setOption.key(), setOption.value());
                            } else if (change instanceof ViewChange.RemoveViewOption) {
                                ViewChange.RemoveViewOption removeOption =
                                        (ViewChange.RemoveViewOption) change;
                                newOptions.remove(removeOption.key());
                            } else if (change instanceof ViewChange.UpdateViewComment) {
                                ViewChange.UpdateViewComment updateComment =
                                        (ViewChange.UpdateViewComment) change;
                                newComment = updateComment.comment();
                            } else if (change instanceof ViewChange.AddDialect) {
                                ViewChange.AddDialect addDialect = (ViewChange.AddDialect) change;
                                if (newDialects.containsKey(addDialect.dialect())) {
                                    throw new DialectAlreadyExistException(
                                            identifier, addDialect.dialect());
                                }
                                newDialects.put(addDialect.dialect(), addDialect.query());
                            } else if (change instanceof ViewChange.UpdateDialect) {
                                ViewChange.UpdateDialect updateDialect =
                                        (ViewChange.UpdateDialect) change;
                                if (!newDialects.containsKey(updateDialect.dialect())) {
                                    throw new DialectNotExistException(
                                            identifier, updateDialect.dialect());
                                }
                                newDialects.put(updateDialect.dialect(), updateDialect.query());
                            } else if (change instanceof ViewChange.DropDialect) {
                                ViewChange.DropDialect dropDialect =
                                        (ViewChange.DropDialect) change;
                                if (!newDialects.containsKey(dropDialect.dialect())) {
                                    throw new DialectNotExistException(
                                            identifier, dropDialect.dialect());
                                }
                                newDialects.remove(dropDialect.dialect());
                            }
                        }

                        ViewSchema updatedSchema =
                                new ViewSchema(
                                        existingView.rowType().getFields(),
                                        existingView.query(),
                                        newDialects,
                                        newComment,
                                        newOptions);
                        String viewSchemaJson = JsonSerdeUtil.toJson(updatedSchema);
                        JdbcUtils.updateView(
                                connections,
                                catalogKey,
                                identifier.getDatabaseName(),
                                identifier.getObjectName(),
                                viewSchemaJson);
                        return null;
                    });
        } catch (ViewNotExistException
                | DialectAlreadyExistException
                | DialectNotExistException e) {
            throw e;
        } catch (JdbcViewConflictException e) {
            if (e.kind() == JdbcViewConflictKind.NOT_EXISTS) {
                throw new ViewNotExistException(identifier, e);
            }
            throw viewOperationException("alter", identifier, e);
        } catch (Exception e) {
            throw viewOperationException("alter", identifier, e);
        }
    }
}
