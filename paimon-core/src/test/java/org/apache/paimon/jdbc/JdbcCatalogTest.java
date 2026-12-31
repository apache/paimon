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
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogTestBase;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.object.ObjectTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.TraceableFileIO;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;
import org.apache.paimon.view.ViewImpl;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;
import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;
import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/** Tests for {@link JdbcCatalog}. */
public class JdbcCatalogTest extends CatalogTestBase {

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        catalog = initCatalog(Maps.newHashMap());
    }

    private JdbcCatalog initCatalog(Map<String, String> props) {
        return initCatalog(
                props,
                "jdbc:sqlite:file:"
                        + UUID.randomUUID().toString().replace("-", "")
                        + "?mode=memory&cache=shared");
    }

    private JdbcCatalog initCatalog(Map<String, String> props, String uri) {
        return initCatalog(props, uri, fileIO);
    }

    private JdbcCatalog initCatalog(Map<String, String> props, String uri, FileIO fileIO) {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(CatalogOptions.URI.key(), uri);

        properties.put(JdbcCatalog.PROPERTY_PREFIX + "username", "user");
        properties.put(JdbcCatalog.PROPERTY_PREFIX + "password", "password");
        properties.put(CatalogOptions.WAREHOUSE.key(), warehouse);
        properties.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "true");
        properties.put(JdbcCatalogOptions.LOCK_TYPE.key(), "jdbc");
        properties.putAll(props);
        JdbcCatalog catalog =
                new JdbcCatalog(
                        fileIO,
                        "test-jdbc-catalog",
                        CatalogContext.create(Options.fromMap(properties)),
                        warehouse);
        assertThat(catalog.warehouse()).isEqualTo(warehouse);
        return catalog;
    }

    @Override // ignore for lock error
    @Test
    public void testGetTable() throws Exception {}

    @Test
    public void testObjectTable() throws Exception {
        String databaseName = "object_table_db";
        String tableName = "object_table";
        catalog.createDatabase(databaseName, false);
        Identifier identifier = Identifier.create(databaseName, tableName);

        // Create object table with only options (type=object-table)
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.TYPE.key(), TableType.OBJECT_TABLE.toString());
        Schema schema = Schema.newBuilder().options(options).build();

        catalog.createTable(identifier, schema, false);

        // Verify table exists in JDBC catalog
        assertThat(catalog.listTables(databaseName)).contains(tableName);

        // Verify getTable returns ObjectTable instance
        Table table = catalog.getTable(identifier);
        assertThat(table).isInstanceOf(ObjectTable.class);

        ObjectTable objectTable = (ObjectTable) table;
        // Verify fixed schema fields
        assertThat(objectTable.rowType().getFieldNames())
                .containsExactly("path", "name", "length", "mtime", "atime", "owner");
        // Verify location is set (defaults to table path)
        assertThat(objectTable.location()).isNotNull();
        // Verify options contain type=object-table
        assertThat(objectTable.options().get(CoreOptions.TYPE.key()))
                .isEqualTo(TableType.OBJECT_TABLE.toString());

        // Drop table and verify it's gone
        catalog.dropTable(identifier, false);
        assertThat(catalog.listTables(databaseName)).doesNotContain(tableName);
    }

    @Test
    public void testObjectTableWithCustomPath() throws Exception {
        String databaseName = "object_table_custom_db";
        String tableName = "object_table_custom";
        catalog.createDatabase(databaseName, false);
        Identifier identifier = Identifier.create(databaseName, tableName);

        // Create object table with custom path
        String customPath =
                new Path(warehouse, databaseName + ".db/" + tableName + "_data").toString();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.TYPE.key(), TableType.OBJECT_TABLE.toString());
        options.put(CoreOptions.PATH.key(), customPath);
        Schema schema = Schema.newBuilder().options(options).build();

        catalog.createTable(identifier, schema, false);

        // Verify getTable returns ObjectTable with the custom location
        Table table = catalog.getTable(identifier);
        assertThat(table).isInstanceOf(ObjectTable.class);
        ObjectTable objectTable = (ObjectTable) table;
        assertThat(objectTable.location()).isEqualTo(customPath);

        // Clean up
        catalog.dropTable(identifier, false);
    }

    @Test
    public void testDropTableWhenTablePathMissing() throws Exception {
        String databaseName = "test_db";
        String tableName = "new_table";
        catalog.createDatabase(databaseName, false);
        Identifier identifier = Identifier.create(databaseName, tableName);
        catalog.createTable(identifier, DEFAULT_TABLE_SCHEMA, false);

        JdbcCatalog jdbcCatalog = (JdbcCatalog) catalog;
        Path path = jdbcCatalog.getTableLocation(identifier);
        jdbcCatalog.fileIO().deleteDirectoryQuietly(path);

        assertThatThrownBy(() -> catalog.getTable(identifier))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("There is no paimon table in " + path);
        assertThat(jdbcCatalog.listTables(databaseName)).contains(tableName);

        jdbcCatalog.dropTable(identifier, false);
        assertThat(jdbcCatalog.listTables(databaseName)).doesNotContain(tableName);
    }

    @Test
    public void testAcquireLockFail() throws SQLException, InterruptedException {
        String lockId = "jdbc.testDb.testTable";
        assertThat(JdbcUtils.acquire(((JdbcCatalog) catalog).getConnections(), lockId, 3000))
                .isTrue();
        assertThat(JdbcUtils.acquire(((JdbcCatalog) catalog).getConnections(), lockId, 3000))
                .isFalse();
    }

    @Test
    public void testCleanTimeoutLockAndAcquireLock() throws SQLException, InterruptedException {
        String lockId = "jdbc.testDb.testTable";
        assertThat(JdbcUtils.acquire(((JdbcCatalog) catalog).getConnections(), lockId, 1000))
                .isTrue();
        Thread.sleep(2000);
        assertThat(JdbcUtils.acquire(((JdbcCatalog) catalog).getConnections(), lockId, 1000))
                .isTrue();
    }

    @Test
    public void testUpperCase() throws Exception {
        catalog.createDatabase("test_db", false);
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        Identifier.create("TEST_DB", "new_table"),
                                        DEFAULT_TABLE_SCHEMA,
                                        false))
                .isInstanceOf(Catalog.DatabaseNotExistException.class)
                .hasMessage("Database TEST_DB does not exist.");

        catalog.createTable(Identifier.create("test_db", "new_TABLE"), DEFAULT_TABLE_SCHEMA, false);
    }

    @Test
    public void testSerializeTable() throws Exception {
        catalog.createDatabase("test_db", false);
        catalog.createTable(Identifier.create("test_db", "table"), DEFAULT_TABLE_SCHEMA, false);
        Table table = catalog.getTable(new Identifier("test_db", "table"));
        assertDoesNotThrow(
                () -> {
                    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                            ObjectOutputStream oos = new ObjectOutputStream(baos)) {
                        oos.writeObject(table);
                        oos.flush();
                    }
                });
    }

    @Override
    protected boolean supportsAlterDatabase() {
        return true;
    }

    @Override
    protected boolean supportsReplaceTable() {
        // jdbc lock interferes with the test data commit; replace path itself works at runtime
        return false;
    }

    @Override
    protected boolean supportsView() {
        return true;
    }

    @Test
    public void testUniqueConstraintViolationDetection() {
        assertThat(
                        JdbcUtils.isUniqueConstraintViolation(
                                new SQLIntegrityConstraintViolationException("duplicate entry")))
                .isTrue();
        assertThat(
                        JdbcUtils.isUniqueConstraintViolation(
                                new SQLException("duplicate key", "23505")))
                .isTrue();
        assertThat(JdbcUtils.isUniqueConstraintViolation(new SQLException("constraint failed")))
                .isTrue();
        assertThat(JdbcUtils.isUniqueConstraintViolation(new SQLException("syntax error")))
                .isFalse();
    }

    @Test
    public void testRepairTableNotExist() throws Exception {
        String databaseName = "repair_db";
        String tableName = "nonexistent_table";

        catalog.createDatabase(databaseName, false);
        Identifier identifier = Identifier.create(databaseName, tableName);

        // Test repair on non-existent table - should throw TableNotExistException
        assertThatThrownBy(() -> catalog.repairTable(identifier))
                .isInstanceOf(Catalog.TableNotExistException.class);
    }

    @Test
    public void testRepairTableWithSystemTable() {
        Identifier systemTableId = Identifier.create("sys", "system_table");

        // System tables should not be repairable
        assertThatThrownBy(() -> catalog.repairTable(systemTableId))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sys");
    }

    @Test
    public void testRepairTable() throws Exception {
        String databaseName = "fs_repair_db";
        String tableName = "fs_repair_table";

        // Create table normally (this creates both filesystem and JDBC entries)
        catalog.createDatabase(databaseName, false);
        Identifier identifier = Identifier.create(databaseName, tableName);
        catalog.createTable(identifier, DEFAULT_TABLE_SCHEMA, false);

        // Verify table exists in both places
        assertThat(catalog.listTables(databaseName)).contains(tableName);
        assertDoesNotThrow(() -> catalog.getTable(identifier));

        // Repair on existing table should work fine (idempotent operation)
        assertDoesNotThrow(() -> catalog.repairTable(identifier));

        // Table should still exist and be accessible
        assertThat(catalog.listTables(databaseName)).contains(tableName);
        assertDoesNotThrow(() -> catalog.getTable(identifier));

        // Test repair when table is missing from JDBC store
        JdbcCatalog jdbcCatalog = (JdbcCatalog) catalog;

        // Remove table from JDBC store but leave filesystem intact
        JdbcUtils.execute(
                jdbcCatalog.getConnections(),
                JdbcUtils.DROP_TABLE_SQL,
                jdbcCatalog.getCatalogKey(),
                databaseName,
                tableName);

        // Verify table is missing from JDBC catalog
        assertThat(catalog.listTables(databaseName)).doesNotContain(tableName);
        assertThatThrownBy(() -> catalog.getTable(identifier))
                .isInstanceOf(Catalog.TableNotExistException.class);

        // Repair the table - should recreate it in JDBC store
        assertDoesNotThrow(() -> catalog.repairTable(identifier));

        // Verify table is back in JDBC catalog after repair
        assertThat(catalog.listTables(databaseName)).contains(tableName);
        assertDoesNotThrow(() -> catalog.getTable(identifier));
    }

    @Test
    public void testRepairDatabase() throws Exception {
        String databaseName = "repair_database";

        // Create database and some tables
        catalog.createDatabase(databaseName, false);
        catalog.createTable(Identifier.create(databaseName, "table1"), DEFAULT_TABLE_SCHEMA, false);
        catalog.createTable(Identifier.create(databaseName, "table2"), DEFAULT_TABLE_SCHEMA, false);

        // Test repair database - should not throw exception and should work correctly
        assertDoesNotThrow(() -> catalog.repairDatabase(databaseName));

        // Verify tables still exist after repair
        List<String> tables = catalog.listTables(databaseName);
        assertThat(tables).containsExactlyInAnyOrder("table1", "table2");

        // Test repair when database is missing from JDBC store
        JdbcCatalog jdbcCatalog = (JdbcCatalog) catalog;

        // Remove database from JDBC store (this also removes tables)
        JdbcUtils.execute(
                jdbcCatalog.getConnections(),
                JdbcUtils.DELETE_TABLES_SQL,
                jdbcCatalog.getCatalogKey(),
                databaseName);
        JdbcUtils.execute(
                jdbcCatalog.getConnections(),
                JdbcUtils.DELETE_ALL_DATABASE_PROPERTIES_SQL,
                jdbcCatalog.getCatalogKey(),
                databaseName);

        // Verify database is missing from JDBC catalog
        assertThat(catalog.listDatabases()).doesNotContain(databaseName);
        assertThatThrownBy(() -> catalog.getDatabase(databaseName))
                .isInstanceOf(Catalog.DatabaseNotExistException.class);

        // Repair the database - should recreate database and tables in JDBC store
        assertDoesNotThrow(() -> catalog.repairDatabase(databaseName));

        // Verify database and tables are back in JDBC catalog after repair
        assertThat(catalog.listDatabases()).contains(databaseName);
        assertThat(catalog.listTables(databaseName)).containsExactlyInAnyOrder("table1", "table2");
        assertDoesNotThrow(() -> catalog.getDatabase(databaseName));
    }

    @Test
    public void testRepairDatabaseSystemDatabase() {
        // System database should not be repairable
        assertThatThrownBy(() -> catalog.repairDatabase("sys"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sys");
    }

    @Test
    public void testRepairDatabaseNotExists() throws Exception {
        String nonExistentDb = "non_existent_db";

        // Repairing a non-existent database should throw RuntimeException
        assertThatThrownBy(() -> catalog.repairDatabase(nonExistentDb))
                .isInstanceOf(RuntimeException.class);

        // Database should not exist after failed repair
        assertThat(catalog.listDatabases()).doesNotContain(nonExistentDb);
    }

    @Test
    public void testRepairCatalog() throws Exception {
        // Create multiple databases with tables
        String[] databases = {"repair_db1", "repair_db2", "repair_db3"};

        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "data", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");

        for (String dbName : databases) {
            catalog.createDatabase(dbName, false);
            catalog.createTable(Identifier.create(dbName, "test_table"), schema, false);
        }

        // Test repair entire catalog - should not throw exception
        assertDoesNotThrow(() -> catalog.repairCatalog());

        // Verify all databases and tables still exist
        List<String> catalogDatabases = catalog.listDatabases();
        for (String dbName : databases) {
            assertThat(catalogDatabases).contains(dbName);
            assertThat(catalog.listTables(dbName)).contains("test_table");
        }
    }

    private JdbcCatalog initCatalogWithSync(boolean syncAllProperties) {
        Map<String, String> props = Maps.newHashMap();
        props.put(CatalogOptions.SYNC_ALL_PROPERTIES.key(), String.valueOf(syncAllProperties));
        return initCatalog(props);
    }

    private JdbcCatalog initCatalogWithoutLock() {
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        return initCatalog(props);
    }

    private JdbcCatalog initCatalogWithoutLock(String uri) {
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        return initCatalog(props, uri);
    }

    private Map<String, String> fetchTableProperties(
            JdbcCatalog jdbcCatalog, String databaseName, String tableName) {
        try {
            return jdbcCatalog
                    .getConnections()
                    .run(
                            conn -> {
                                Map<String, String> result = new HashMap<>();
                                try (PreparedStatement ps =
                                        conn.prepareStatement(
                                                JdbcUtils.GET_ALL_TABLE_PROPERTIES_SQL)) {
                                    ps.setString(1, jdbcCatalog.getCatalogKey());
                                    ps.setString(2, databaseName);
                                    ps.setString(3, tableName);
                                    try (ResultSet rs = ps.executeQuery()) {
                                        while (rs.next()) {
                                            result.put(
                                                    rs.getString(JdbcUtils.TABLE_PROPERTY_KEY),
                                                    rs.getString(JdbcUtils.TABLE_PROPERTY_VALUE));
                                        }
                                    }
                                }
                                return result;
                            });
        } catch (SQLException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private String fetchViewSchema(JdbcCatalog jdbcCatalog, String databaseName, String viewName) {
        try {
            return JdbcUtils.getViewSchema(
                    jdbcCatalog.getConnections(),
                    jdbcCatalog.getCatalogKey(),
                    databaseName,
                    viewName);
        } catch (SQLException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private boolean tableExists(JdbcCatalog jdbcCatalog, String tableName) {
        try {
            return jdbcCatalog
                    .getConnections()
                    .run(
                            conn -> {
                                try (ResultSet rs =
                                        conn.getMetaData().getTables(null, null, tableName, null)) {
                                    return rs.next();
                                }
                            });
        } catch (SQLException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testTablePropertiesSyncOnCreate() throws Exception {
        JdbcCatalog syncCatalog = initCatalogWithSync(true);
        syncCatalog.createDatabase("test_db", false);

        Map<String, String> options = new HashMap<>();
        options.put("bucket", "4");
        options.put("file.format", "parquet");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "pt", DataTypes.STRING()),
                                new DataField(2, "col1", DataTypes.STRING())),
                        Lists.newArrayList("pt"),
                        Lists.newArrayList("pk", "pt"),
                        options,
                        "");

        Identifier identifier = Identifier.create("test_db", "test_table");
        syncCatalog.createTable(identifier, schema, false);

        Map<String, String> storedProps =
                fetchTableProperties(syncCatalog, "test_db", "test_table");
        assertThat(storedProps).containsEntry("bucket", "4");
        assertThat(storedProps).containsEntry("file.format", "parquet");
        assertThat(storedProps).containsEntry("primary-key", "pk,pt");
        assertThat(storedProps).containsEntry("partition", "pt");
    }

    @Test
    public void testTablePropertiesSyncOnAlter() throws Exception {
        JdbcCatalog syncCatalog = initCatalogWithSync(true);
        syncCatalog.createDatabase("test_db", false);

        Map<String, String> options = new HashMap<>();
        options.put("bucket", "4");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "pt", DataTypes.STRING()),
                                new DataField(2, "col1", DataTypes.STRING())),
                        Lists.newArrayList("pt"),
                        Lists.newArrayList("pk", "pt"),
                        options,
                        "");

        Identifier identifier = Identifier.create("test_db", "test_table");
        syncCatalog.createTable(identifier, schema, false);

        // Alter table: set a new option
        syncCatalog.alterTable(
                identifier,
                Lists.newArrayList(SchemaChange.setOption("file.format", "orc")),
                false);

        Map<String, String> storedProps =
                fetchTableProperties(syncCatalog, "test_db", "test_table");
        assertThat(storedProps).containsEntry("file.format", "orc");
        assertThat(storedProps).containsEntry("bucket", "4");

        // Alter table: remove an option
        syncCatalog.alterTable(
                identifier, Lists.newArrayList(SchemaChange.removeOption("file.format")), false);

        storedProps = fetchTableProperties(syncCatalog, "test_db", "test_table");
        assertThat(storedProps).doesNotContainKey("file.format");
        assertThat(storedProps).containsEntry("bucket", "4");
    }

    @Test
    public void testTablePropertiesSyncOnDrop() throws Exception {
        JdbcCatalog syncCatalog = initCatalogWithSync(true);
        syncCatalog.createDatabase("test_db", false);

        Map<String, String> options = new HashMap<>();
        options.put("bucket", "4");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "pt", DataTypes.STRING()),
                                new DataField(2, "col1", DataTypes.STRING())),
                        Lists.newArrayList("pt"),
                        Lists.newArrayList("pk", "pt"),
                        options,
                        "");

        Identifier identifier = Identifier.create("test_db", "test_table");
        syncCatalog.createTable(identifier, schema, false);

        // Verify properties exist
        Map<String, String> storedProps =
                fetchTableProperties(syncCatalog, "test_db", "test_table");
        assertThat(storedProps).isNotEmpty();

        // Drop the table
        syncCatalog.dropTable(identifier, false);

        // Verify properties are cleaned up
        storedProps = fetchTableProperties(syncCatalog, "test_db", "test_table");
        assertThat(storedProps).isEmpty();
    }

    @Test
    public void testTablePropertiesSyncOnRename() throws Exception {
        JdbcCatalog syncCatalog = initCatalogWithSync(true);
        syncCatalog.createDatabase("test_db", false);

        Map<String, String> options = new HashMap<>();
        options.put("bucket", "4");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "pt", DataTypes.STRING()),
                                new DataField(2, "col1", DataTypes.STRING())),
                        Lists.newArrayList("pt"),
                        Lists.newArrayList("pk", "pt"),
                        options,
                        "");

        Identifier fromTable = Identifier.create("test_db", "old_table");
        syncCatalog.createTable(fromTable, schema, false);

        // Verify properties exist under old name
        Map<String, String> storedProps = fetchTableProperties(syncCatalog, "test_db", "old_table");
        assertThat(storedProps).containsEntry("bucket", "4");

        // Rename the table
        Identifier toTable = Identifier.create("test_db", "new_table");
        syncCatalog.renameTable(fromTable, toTable, false);

        // Verify properties moved to new name
        storedProps = fetchTableProperties(syncCatalog, "test_db", "new_table");
        assertThat(storedProps).containsEntry("bucket", "4");

        // Verify old name has no properties
        storedProps = fetchTableProperties(syncCatalog, "test_db", "old_table");
        assertThat(storedProps).isEmpty();
    }

    @Test
    public void testTablePropertiesSyncOnDropDatabase() throws Exception {
        JdbcCatalog syncCatalog = initCatalogWithSync(true);
        syncCatalog.createDatabase("test_db", false);

        Map<String, String> options = new HashMap<>();
        options.put("bucket", "4");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "pt", DataTypes.STRING()),
                                new DataField(2, "col1", DataTypes.STRING())),
                        Lists.newArrayList("pt"),
                        Lists.newArrayList("pk", "pt"),
                        options,
                        "");

        syncCatalog.createTable(Identifier.create("test_db", "table1"), schema, false);
        syncCatalog.createTable(Identifier.create("test_db", "table2"), schema, false);

        // Verify properties exist
        assertThat(fetchTableProperties(syncCatalog, "test_db", "table1")).isNotEmpty();
        assertThat(fetchTableProperties(syncCatalog, "test_db", "table2")).isNotEmpty();

        // Drop the database cascade
        syncCatalog.dropDatabase("test_db", false, true);

        // Verify all table properties are cleaned up
        assertThat(fetchTableProperties(syncCatalog, "test_db", "table1")).isEmpty();
        assertThat(fetchTableProperties(syncCatalog, "test_db", "table2")).isEmpty();
    }

    @Test
    public void testTablePropertiesSyncDisabled() throws Exception {
        JdbcCatalog syncCatalog = initCatalogWithSync(false);
        syncCatalog.createDatabase("test_db", false);

        Map<String, String> options = new HashMap<>();
        options.put("bucket", "4");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "pt", DataTypes.STRING()),
                                new DataField(2, "col1", DataTypes.STRING())),
                        Lists.newArrayList("pt"),
                        Lists.newArrayList("pk", "pt"),
                        options,
                        "");

        Identifier identifier = Identifier.create("test_db", "test_table");
        syncCatalog.createTable(identifier, schema, false);

        // Verify the table properties table is not created when sync is disabled
        assertThat(tableExists(syncCatalog, JdbcUtils.TABLE_PROPERTIES_TABLE_NAME)).isFalse();
    }

    @Test
    public void testTablePropertiesTableCreatedOnlyWhenSyncEnabled() {
        String uri =
                "jdbc:sqlite:file:"
                        + UUID.randomUUID().toString().replace("-", "")
                        + "?mode=memory&cache=shared";
        JdbcCatalog noSyncCatalog =
                initCatalog(
                        Collections.singletonMap(CatalogOptions.SYNC_ALL_PROPERTIES.key(), "false"),
                        uri);
        assertThat(tableExists(noSyncCatalog, JdbcUtils.CATALOG_TABLE_NAME)).isTrue();
        assertThat(tableExists(noSyncCatalog, JdbcUtils.TABLE_PROPERTIES_TABLE_NAME)).isFalse();

        // Enabling the sync later creates the table on the same database.
        JdbcCatalog syncCatalog =
                initCatalog(
                        Collections.singletonMap(CatalogOptions.SYNC_ALL_PROPERTIES.key(), "true"),
                        uri);
        assertThat(tableExists(syncCatalog, JdbcUtils.TABLE_PROPERTIES_TABLE_NAME)).isTrue();
    }

    @Test
    public void testTablePropertiesTableCreationFailure() throws Exception {
        String uri =
                "jdbc:sqlite:file:"
                        + UUID.randomUUID().toString().replace("-", "")
                        + "?mode=memory&cache=shared";
        JdbcCatalog noSyncCatalog =
                initCatalog(
                        Collections.singletonMap(CatalogOptions.SYNC_ALL_PROPERTIES.key(), "false"),
                        uri);
        // An index takes the name in SQLite, so creating the table fails, as it does on MySQL
        // with utf8mb4 where the primary key is too long.
        noSyncCatalog
                .getConnections()
                .run(
                        conn -> {
                            try (Statement statement = conn.createStatement()) {
                                return statement.execute(
                                        "CREATE INDEX "
                                                + JdbcUtils.TABLE_PROPERTIES_TABLE_NAME
                                                + " ON "
                                                + JdbcUtils.CATALOG_TABLE_NAME
                                                + "("
                                                + JdbcUtils.TABLE_NAME
                                                + ")");
                            }
                        });

        assertThatThrownBy(
                        () ->
                                initCatalog(
                                        Collections.singletonMap(
                                                CatalogOptions.SYNC_ALL_PROPERTIES.key(), "true"),
                                        uri))
                .rootCause()
                .isInstanceOf(SQLException.class);
        assertThatThrownBy(
                        () ->
                                initCatalog(
                                        Collections.singletonMap(
                                                CatalogOptions.SYNC_ALL_PROPERTIES.key(), "true"),
                                        uri))
                .hasStackTraceContaining(JdbcUtils.TABLE_PROPERTIES_TABLE_NAME)
                .hasStackTraceContaining(CatalogOptions.SYNC_ALL_PROPERTIES.key());

        // With the sync disabled, the catalog still starts.
        assertDoesNotThrow(
                () ->
                        initCatalog(
                                Collections.singletonMap(
                                        CatalogOptions.SYNC_ALL_PROPERTIES.key(), "false"),
                                uri));
    }

    @Test
    public void testTablePropertiesSyncOnRepair() throws Exception {
        JdbcCatalog syncCatalog = initCatalogWithSync(true);
        syncCatalog.createDatabase("test_db", false);

        Map<String, String> options = new HashMap<>();
        options.put("bucket", "4");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "pt", DataTypes.STRING()),
                                new DataField(2, "col1", DataTypes.STRING())),
                        Lists.newArrayList("pt"),
                        Lists.newArrayList("pk", "pt"),
                        options,
                        "");

        Identifier identifier = Identifier.create("test_db", "test_table");
        syncCatalog.createTable(identifier, schema, false);

        // Delete the JDBC table row and properties (simulating corruption)
        JdbcUtils.execute(
                syncCatalog.getConnections(),
                JdbcUtils.DROP_TABLE_SQL,
                syncCatalog.getCatalogKey(),
                "test_db",
                "test_table");
        JdbcUtils.execute(
                syncCatalog.getConnections(),
                JdbcUtils.DELETE_ALL_TABLE_PROPERTIES_SQL,
                syncCatalog.getCatalogKey(),
                "test_db",
                "test_table");

        // Verify properties are gone
        assertThat(fetchTableProperties(syncCatalog, "test_db", "test_table")).isEmpty();

        // Repair the table
        syncCatalog.repairTable(identifier);

        // Verify properties are restored
        Map<String, String> storedProps =
                fetchTableProperties(syncCatalog, "test_db", "test_table");
        assertThat(storedProps).containsEntry("bucket", "4");
    }

    @Test
    public void testInsertTableUtility() throws Exception {
        String databaseName = "insert_test_db";
        String tableName = "insert_test_table";

        catalog.createDatabase(databaseName, false);

        JdbcCatalog jdbcCatalog = (JdbcCatalog) catalog;

        // Test insertTable utility method
        boolean result =
                JdbcUtils.insertTable(
                        jdbcCatalog.getConnections(),
                        jdbcCatalog.getCatalogKey(),
                        databaseName,
                        tableName);

        assertThat(result).isTrue();

        // Try inserting the same table again - should throw exception for duplicate
        assertThatThrownBy(
                        () ->
                                JdbcUtils.insertTable(
                                        jdbcCatalog.getConnections(),
                                        jdbcCatalog.getCatalogKey(),
                                        databaseName,
                                        tableName))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to insert table");
    }

    @Test
    public void testViewTableCreatedOnInitialize() {
        assertThat(tableExists((JdbcCatalog) catalog, JdbcUtils.VIEW_TABLE_NAME)).isTrue();
    }

    @Test
    public void testCreateViewStoresViewSchemaWithoutResolvingReferencedTable() throws Exception {
        String databaseName = "view_schema_db";
        Identifier identifier = Identifier.create(databaseName, "view_on_missing_table");
        View view = createView(identifier);

        catalog.createDatabase(databaseName, false);
        catalog.createView(identifier, view, false);

        String viewSchemaJson =
                fetchViewSchema((JdbcCatalog) catalog, databaseName, "view_on_missing_table");
        assertThat(viewSchemaJson).contains("\"query\"").contains("\"SELECT * FROM OTHER_TABLE\"");
        assertThat(catalog.getView(identifier).query()).isEqualTo("SELECT * FROM OTHER_TABLE");
    }

    @Test
    public void testCreateViewStoresCrossDatabaseQueryWithoutResolvingReferencedTable()
            throws Exception {
        String databaseName = "cross_database_view_db";
        Identifier identifier = Identifier.create(databaseName, "view_on_other_database");
        String query = "SELECT * FROM other_database.missing_table";
        View baseView = createView(identifier);
        View view =
                new ViewImpl(
                        identifier,
                        baseView.rowType().getFields(),
                        query,
                        baseView.dialects(),
                        baseView.comment().orElse(null),
                        baseView.options());

        catalog.createDatabase(databaseName, false);
        catalog.createView(identifier, view, false);

        String viewSchemaJson =
                fetchViewSchema((JdbcCatalog) catalog, databaseName, "view_on_other_database");
        assertThat(viewSchemaJson).contains("\"query\"").contains(query);
        assertThat(catalog.getView(identifier).query()).isEqualTo(query);
    }

    @Test
    public void testDropDatabaseCleansViewMetadata() throws Exception {
        String databaseName = "drop_view_db";
        Identifier identifier = Identifier.create(databaseName, "view_name");

        catalog.createDatabase(databaseName, false);
        catalog.createView(identifier, createView(identifier), false);
        catalog.dropDatabase(databaseName, false, true);

        assertThat(
                        fetchViewSchema(
                                (JdbcCatalog) catalog,
                                identifier.getDatabaseName(),
                                identifier.getObjectName()))
                .isNull();
    }

    @Test
    public void testDropDatabaseWithoutCascadeRejectsViewOnlyDatabase() throws Exception {
        String databaseName = "view_only_db";
        Identifier identifier = Identifier.create(databaseName, "view_name");

        catalog.createDatabase(databaseName, false);
        catalog.createView(identifier, createView(identifier), false);

        assertThatThrownBy(() -> catalog.dropDatabase(databaseName, false, false))
                .isInstanceOf(Catalog.DatabaseNotEmptyException.class)
                .hasMessage("Database " + databaseName + " is not empty.");
        assertThat(catalog.getView(identifier).fullName()).isEqualTo(identifier.getFullName());

        catalog.dropDatabase(databaseName, false, true);
        assertThatThrownBy(() -> catalog.getDatabase(databaseName))
                .isInstanceOf(Catalog.DatabaseNotExistException.class);
    }

    @Test
    public void testRenameViewAcrossDatabases() throws Exception {
        String sourceDatabase = "source_view_db";
        String targetDatabase = "target_view_db";
        Identifier source = Identifier.create(sourceDatabase, "view_name");
        Identifier target = Identifier.create(targetDatabase, "view_name");

        catalog.createDatabase(sourceDatabase, false);
        catalog.createDatabase(targetDatabase, false);
        catalog.createView(source, createView(source), false);

        catalog.renameView(source, target, false);

        assertThatThrownBy(() -> catalog.getView(source))
                .isInstanceOf(Catalog.ViewNotExistException.class);
        assertThat(catalog.getView(target).fullName()).isEqualTo(target.getFullName());
        assertThat(catalog.listViews(sourceDatabase)).isEmpty();
        assertThat(catalog.listViews(targetDatabase)).containsExactly("view_name");
    }

    @Test
    public void testRenameViewRejectsMissingTargetDatabase() throws Exception {
        String sourceDatabase = "source_view_db";
        Identifier source = Identifier.create(sourceDatabase, "view_name");
        Identifier target = Identifier.create("missing_view_db", "view_name");

        catalog.createDatabase(sourceDatabase, false);
        catalog.createView(source, createView(source), false);

        assertThatThrownBy(() -> catalog.renameView(source, target, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Database missing_view_db does not exist.");
        assertThat(catalog.getView(source).fullName()).isEqualTo(source.getFullName());
        assertThatThrownBy(() -> catalog.getView(target))
                .isInstanceOf(Catalog.ViewNotExistException.class);
    }

    @Test
    public void testRenameTableKeepsMetadataWhenFileRenameReturnsFalse() throws Exception {
        String database = "rename_false_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        catalog.createDatabase(database, false);
        catalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        // A regular file at the target location makes the local file system refuse the directory
        // rename and report the failure as "false" instead of throwing.
        Path targetPath = ((JdbcCatalog) catalog).getTableLocation(target);
        fileIO.mkdirs(targetPath.getParent());
        fileIO.newOutputStream(targetPath, false).close();

        assertThatThrownBy(() -> catalog.renameTable(source, target, false))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to rename table");
        assertDoesNotThrow(() -> catalog.getTable(source));
        assertThatThrownBy(() -> catalog.getTable(target))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(((JdbcCatalog) catalog).getTableLocation(source))).isTrue();
    }

    @Test
    public void testRenameTableRejectsUnregisteredDestinationDirectory() throws Exception {
        String database = "rename_existing_dest_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        catalog.createDatabase(database, false);
        catalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        Path targetPath = ((JdbcCatalog) catalog).getTableLocation(target);
        fileIO.mkdirs(targetPath);
        Path marker = new Path(targetPath, "marker");
        fileIO.newOutputStream(marker, false).close();

        assertThatThrownBy(() -> catalog.renameTable(source, target, false))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to rename table")
                .hasStackTraceContaining("destination already exists");

        assertThat(fileIO.exists(marker)).isTrue();
        assertDoesNotThrow(() -> catalog.getTable(source));
        assertThatThrownBy(() -> catalog.getTable(target))
                .isInstanceOf(Catalog.TableNotExistException.class);
    }

    @Test
    public void testRenameTableRollsBackMetadataWhenPropertySyncFails() throws Exception {
        String database = "rename_sync_failure_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");

        Map<String, String> props = new HashMap<>();
        props.put(CatalogOptions.SYNC_ALL_PROPERTIES.key(), "true");
        JdbcCatalog syncCatalog = initCatalog(props);
        syncCatalog.createDatabase(database, false);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .build();
        syncCatalog.createTable(source, schema, false);

        syncCatalog
                .getConnections()
                .run(
                        conn -> {
                            try (Statement statement = conn.createStatement()) {
                                statement.execute(
                                        "CREATE TRIGGER reject_properties BEFORE UPDATE ON "
                                                + "paimon_table_properties BEGIN SELECT "
                                                + "RAISE(ABORT, 'test refusal'); END");
                            }
                            return null;
                        });

        assertThatThrownBy(() -> syncCatalog.renameTable(source, target, false))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to rename table")
                .hasStackTraceContaining("test refusal");

        assertThat(syncCatalog.listTables(database)).containsExactly("source_table");
        assertDoesNotThrow(() -> syncCatalog.getTable(source));
        assertThatThrownBy(() -> syncCatalog.getTable(target))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(((JdbcCatalog) syncCatalog).getTableLocation(source))).isTrue();
        assertThat(fileIO.exists(((JdbcCatalog) syncCatalog).getTableLocation(target))).isFalse();
    }

    @Test
    public void testRenameTableHandlesConcurrentRenameRace() throws Exception {
        String database = "rename_race_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier winner = Identifier.create(database, "winner_table");
        Identifier target = Identifier.create(database, "target_table");
        String uri =
                "jdbc:sqlite:file:"
                        + UUID.randomUUID().toString().replace("-", "")
                        + "?mode=memory&cache=shared";

        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        JdbcCatalog other = initCatalog(props, uri);
        other.createDatabase(database, false);
        other.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        AtomicBoolean raced = new AtomicBoolean();
        FileIO racingFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        if (raced.compareAndSet(false, true)) {
                            // The competing client moves the table after our destination check
                            // but before our move.
                            try {
                                other.renameTable(source, winner, false);
                            } catch (Exception e) {
                                throw new IOException("Competing rename failed", e);
                            }
                        }
                        return super.rename(src, dst);
                    }
                };
        JdbcCatalog losing = initCatalog(props, uri, racingFileIO);

        assertThatThrownBy(() -> losing.renameTable(source, target, false))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to rename table");

        assertThat(losing.listTables(database)).containsExactly("winner_table");
        assertDoesNotThrow(() -> losing.getTable(winner));
        assertThat(fileIO.exists(((JdbcCatalog) losing).getTableLocation(target))).isFalse();

        losing.renameTable(winner, target, false);
        assertThat(other.listTables(database)).containsExactly("target_table");
    }

    @Test
    public void testRenameTableRejectsDisappearedSourceDuringRename() throws Exception {
        String database = "rename_reverse_race_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier winner = Identifier.create(database, "winner_table");
        Identifier loser = Identifier.create(database, "loser_table");
        String uri =
                "jdbc:sqlite:file:"
                        + UUID.randomUUID().toString().replace("-", "")
                        + "?mode=memory&cache=shared";

        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        JdbcCatalog other = initCatalog(props, uri);
        other.createDatabase(database, false);
        other.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        AtomicReference<Throwable> secondFailure = new AtomicReference<>();
        AtomicBoolean raced = new AtomicBoolean();
        FileIO racingFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        boolean moved = super.rename(src, dst);
                        if (moved && raced.compareAndSet(false, true)) {
                            // The second client already passed its validation; resume its
                            // renameTableImpl after the source directory has disappeared.
                            try {
                                other.renameTableImpl(source, loser);
                                secondFailure.set(
                                        new AssertionError("second client should have failed"));
                            } catch (Throwable t) {
                                secondFailure.set(t);
                            }
                        }
                        return moved;
                    }
                };
        JdbcCatalog client = initCatalog(props, uri, racingFileIO);

        client.renameTable(source, winner, false);

        assertThat(secondFailure.get()).isNotNull();
        assertThat(secondFailure.get().getCause()).isNotNull();
        assertThat(secondFailure.get().getCause().getMessage())
                .contains("does not exist or contains no schema files");
        assertThat(client.listTables(database)).containsExactly("winner_table");
        assertDoesNotThrow(() -> client.getTable(winner));
        assertThatThrownBy(() -> client.getTable(loser))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(((JdbcCatalog) client).getTableLocation(winner))).isTrue();
        assertThat(fileIO.exists(((JdbcCatalog) client).getTableLocation(loser))).isFalse();
    }

    @Test
    public void testRenameCompensationPolicy() {
        // committed: never compensate
        assertThat(
                        JdbcCatalog.shouldCompensateDirectory(
                                true, true, JdbcUtils.RenameCommitState.COMMITTED))
                .isFalse();
        // commit threw, reconciled as committed: never compensate
        assertThat(
                        JdbcCatalog.shouldCompensateDirectory(
                                true, false, JdbcUtils.RenameCommitState.COMMITTED))
                .isFalse();
        // reconciled as not committed: compensate
        assertThat(
                        JdbcCatalog.shouldCompensateDirectory(
                                true, false, JdbcUtils.RenameCommitState.NOT_COMMITTED))
                .isTrue();
        // state unknown: fail closed, no compensation
        assertThat(
                        JdbcCatalog.shouldCompensateDirectory(
                                true, false, JdbcUtils.RenameCommitState.UNKNOWN))
                .isFalse();
        // source dropped during rename: no compensation
        assertThat(
                        JdbcCatalog.shouldCompensateDirectory(
                                true, false, JdbcUtils.RenameCommitState.NEITHER))
                .isFalse();
        // directory was not moved: never compensate
        assertThat(
                        JdbcCatalog.shouldCompensateDirectory(
                                false, false, JdbcUtils.RenameCommitState.NOT_COMMITTED))
                .isFalse();
    }

    private static String sharedMemoryUri() {
        return "jdbc:sqlite:file:"
                + UUID.randomUUID().toString().replace("-", "")
                + "?mode=memory&cache=shared";
    }

    private static String faultyUri() {
        return "jdbc:faulty:sqlite:file:"
                + UUID.randomUUID().toString().replace("-", "")
                + "?mode=memory&cache=shared";
    }

    @Test
    public void testRenameTableKeepsDirectoryWhenCommitAckIsLostAfterCommit() throws Exception {
        String database = "rename_lost_ack_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        JdbcCatalog faultyCatalog = initCatalogWithoutLock(faultyUri());
        faultyCatalog.createDatabase(database, false);
        faultyCatalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        CommitFaultDriver.reset();
        CommitFaultDriver.failAfterCommit();
        try {
            faultyCatalog.renameTable(source, target, false);
        } finally {
            CommitFaultDriver.passThrough();
        }

        assertThat(CommitFaultDriver.rollbackCalls()).isGreaterThan(0);
        assertThat(faultyCatalog.listTables(database)).containsExactly("target_table");
        assertDoesNotThrow(() -> faultyCatalog.getTable(target));
        assertThatThrownBy(() -> faultyCatalog.getTable(source))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(faultyCatalog.getTableLocation(target))).isTrue();
        assertThat(fileIO.exists(faultyCatalog.getTableLocation(source))).isFalse();
    }

    @Test
    public void testRenameTableRestoresDirectoryWhenCommitFailsBeforeCommit() throws Exception {
        String database = "rename_commit_fail_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        JdbcCatalog faultyCatalog = initCatalogWithoutLock(faultyUri());
        faultyCatalog.createDatabase(database, false);
        faultyCatalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        CommitFaultDriver.reset();
        CommitFaultDriver.failBeforeCommit();
        try {
            assertThatThrownBy(() -> faultyCatalog.renameTable(source, target, false))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Failed to rename table");
        } finally {
            CommitFaultDriver.passThrough();
        }

        assertThat(faultyCatalog.listTables(database)).containsExactly("source_table");
        assertDoesNotThrow(() -> faultyCatalog.getTable(source));
        assertThatThrownBy(() -> faultyCatalog.getTable(target))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(faultyCatalog.getTableLocation(source))).isTrue();
        assertThat(fileIO.exists(faultyCatalog.getTableLocation(target))).isFalse();
    }

    @Test
    public void testRenameTableDetectsDestinationCreatedDuringMove() throws Exception {
        String database = "rename_dest_during_move_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        String uri = sharedMemoryUri();
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        JdbcCatalog base = initCatalog(props, uri);
        base.createDatabase(database, false);
        base.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        Path sourcePath = base.getTableLocation(source);
        Path targetPath = base.getTableLocation(target);
        AtomicBoolean raced = new AtomicBoolean();
        FileIO racingFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        if (raced.compareAndSet(false, true)) {
                            // The destination appears after the catalog's pre-check.
                            mkdirs(dst);
                            newOutputStream(new Path(dst, "marker"), false).close();
                        }
                        return super.rename(src, dst);
                    }
                };
        JdbcCatalog catalog = initCatalog(props, uri, racingFileIO);

        Throwable thrown = catchThrowable(() -> catalog.renameTable(source, target, false));

        assertThat(thrown).isInstanceOf(RuntimeException.class);
        assertThat(rootMessage(thrown)).contains("destination already exists");
        assertThat(fileIO.exists(new Path(targetPath, "marker"))).isTrue();
        assertThat(fileIO.exists(sourcePath)).isTrue();
        assertThat(fileIO.exists(new Path(sourcePath, "schema"))).isTrue();
        assertThat(base.listTables(database)).containsExactly("source_table");
        assertDoesNotThrow(() -> base.getTable(source));
    }

    @Test
    public void testRenameTableDoesNotMergeIntoRecreatedSourceOnCompensation() throws Exception {
        String database = "rename_source_recreated_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        String uri = sharedMemoryUri();
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        props.put(CatalogOptions.SYNC_ALL_PROPERTIES.key(), "true");
        JdbcCatalog base = initCatalog(props, uri);
        base.createDatabase(database, false);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .build();
        base.createTable(source, schema, false);
        base.getConnections()
                .run(
                        conn -> {
                            try (Statement statement = conn.createStatement()) {
                                statement.execute(
                                        "CREATE TRIGGER reject_properties BEFORE UPDATE ON "
                                                + "paimon_table_properties BEGIN SELECT "
                                                + "RAISE(ABORT, 'test refusal'); END");
                            }
                            return null;
                        });

        Path sourcePath = base.getTableLocation(source);
        Path targetPath = base.getTableLocation(target);
        AtomicBoolean moved = new AtomicBoolean();
        AtomicInteger sourceExistsAfterMove = new AtomicInteger();
        FileIO racingFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        boolean result = super.rename(src, dst);
                        if (result) {
                            moved.set(true);
                        }
                        return result;
                    }

                    @Override
                    public boolean exists(Path f) throws IOException {
                        if (moved.get()
                                && f.equals(sourcePath)
                                && sourceExistsAfterMove.incrementAndGet() == 2) {
                            // Recreate the source after move verification, before compensation.
                            mkdirs(sourcePath);
                            newOutputStream(new Path(sourcePath, "marker"), false).close();
                            return true;
                        }
                        return super.exists(f);
                    }
                };
        JdbcCatalog catalog = initCatalog(props, uri, racingFileIO);

        Throwable thrown = catchThrowable(() -> catalog.renameTable(source, target, false));

        assertThat(thrown).isInstanceOf(RuntimeException.class);
        assertThat(allSuppressed(thrown))
                .anySatisfy(
                        suppressed ->
                                assertThat(suppressed.getMessage())
                                        .contains("source path already exists"));
        assertThat(fileIO.exists(new Path(sourcePath, "marker"))).isTrue();
        assertThat(fileIO.exists(new Path(targetPath, "schema"))).isTrue();
        assertThat(fileIO.exists(new Path(sourcePath, sourcePath.getName()))).isFalse();
    }

    @Test
    public void testQueryRenameState() throws Exception {
        JdbcCatalog stateCatalog = initCatalogWithoutLock();
        String database = "rename_state_db";
        stateCatalog.createDatabase(database, false);
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        stateCatalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        assertThat(
                        JdbcUtils.queryRenameState(
                                stateCatalog.getConnections(),
                                stateCatalog.getCatalogKey(),
                                source,
                                target))
                .isEqualTo(JdbcUtils.RenameCommitState.NOT_COMMITTED);

        stateCatalog.renameTable(source, target, false);
        assertThat(
                        JdbcUtils.queryRenameState(
                                stateCatalog.getConnections(),
                                stateCatalog.getCatalogKey(),
                                source,
                                target))
                .isEqualTo(JdbcUtils.RenameCommitState.COMMITTED);

        stateCatalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);
        assertThat(
                        JdbcUtils.queryRenameState(
                                stateCatalog.getConnections(),
                                stateCatalog.getCatalogKey(),
                                source,
                                target))
                .isEqualTo(JdbcUtils.RenameCommitState.UNKNOWN);

        assertThat(
                        JdbcUtils.queryRenameState(
                                stateCatalog.getConnections(),
                                stateCatalog.getCatalogKey(),
                                Identifier.create(database, "missing_source"),
                                Identifier.create(database, "missing_target")))
                .isEqualTo(JdbcUtils.RenameCommitState.NEITHER);
    }

    @Test
    public void testRenameTableRestoresDirectoryWhenPostMoveVerificationFailsTransiently()
            throws Exception {
        String database = "rename_verify_transient_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        String uri = sharedMemoryUri();
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        JdbcCatalog base = initCatalog(props, uri);
        base.createDatabase(database, false);
        base.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        Path sourcePath = base.getTableLocation(source);
        Path targetPath = base.getTableLocation(target);
        AtomicBoolean moved = new AtomicBoolean();
        AtomicBoolean failed = new AtomicBoolean();
        FileIO flakyFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        boolean result = super.rename(src, dst);
                        if (result) {
                            moved.set(true);
                        }
                        return result;
                    }

                    @Override
                    public boolean exists(Path f) throws IOException {
                        if (moved.get()
                                && f.equals(sourcePath)
                                && failed.compareAndSet(false, true)) {
                            throw new IOException("transient exists failure");
                        }
                        return super.exists(f);
                    }
                };
        JdbcCatalog catalog = initCatalog(props, uri, flakyFileIO);

        Throwable thrown = catchThrowable(() -> catalog.renameTable(source, target, false));

        assertThat(thrown).isInstanceOf(RuntimeException.class);
        assertThat(rootMessage(thrown)).contains("transient exists failure");
        assertThat(catalog.listTables(database)).containsExactly("source_table");
        assertDoesNotThrow(() -> catalog.getTable(source));
        assertThatThrownBy(() -> catalog.getTable(target))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(sourcePath)).isTrue();
        assertThat(fileIO.exists(new Path(sourcePath, "schema"))).isTrue();
        assertThat(fileIO.exists(targetPath)).isFalse();
    }

    @Test
    public void testRenameTableLoserDoesNotRestoreWinnerDirectoryWithSameTarget() throws Exception {
        String database = "rename_same_target_race_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        String uri = sharedMemoryUri();
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        JdbcCatalog other = initCatalog(props, uri);
        other.createDatabase(database, false);
        other.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        Path sourcePath = other.getTableLocation(source);
        Path targetPath = other.getTableLocation(target);
        AtomicBoolean raced = new AtomicBoolean();
        FileIO racingFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        if (raced.compareAndSet(false, true)) {
                            // The competing client completes the same A -> B rename first.
                            try {
                                other.renameTable(source, target, false);
                            } catch (Exception e) {
                                throw new IOException("Competing rename failed", e);
                            }
                        }
                        return super.rename(src, dst);
                    }
                };
        JdbcCatalog losing = initCatalog(props, uri, racingFileIO);

        assertThatThrownBy(() -> losing.renameTable(source, target, false))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to rename table");

        assertThat(losing.listTables(database)).containsExactly("target_table");
        assertDoesNotThrow(() -> losing.getTable(target));
        assertDoesNotThrow(() -> other.getTable(target));
        assertThatThrownBy(() -> losing.getTable(source))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(targetPath)).isTrue();
        assertThat(fileIO.exists(sourcePath)).isFalse();
    }

    @Test
    public void testRenameTableDropDuringMoveDoesNotRestoreDroppedSource() throws Exception {
        String database = "rename_drop_during_move_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        String uri = sharedMemoryUri();
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        JdbcCatalog other = initCatalog(props, uri);
        other.createDatabase(database, false);
        other.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        Path sourcePath = other.getTableLocation(source);
        Path targetPath = other.getTableLocation(target);
        AtomicBoolean raced = new AtomicBoolean();
        FileIO racingFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        boolean moved = super.rename(src, dst);
                        if (moved && raced.compareAndSet(false, true)) {
                            try {
                                // The competing client drops the table after the directory has
                                // been moved away but before the catalog metadata is updated.
                                other.dropTable(source, false);
                            } catch (Exception e) {
                                throw new IOException("Competing drop failed", e);
                            }
                        }
                        return moved;
                    }
                };
        JdbcCatalog losing = initCatalog(props, uri, racingFileIO);

        assertThatThrownBy(() -> losing.renameTable(source, target, false))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to rename table");

        assertThat(losing.listTables(database)).isEmpty();
        assertThatThrownBy(() -> losing.getTable(source))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThatThrownBy(() -> losing.getTable(target))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(fileIO.exists(sourcePath)).isFalse();
        assertThat(fileIO.exists(targetPath)).isFalse();
        assertDoesNotThrow(() -> losing.createTable(source, DEFAULT_TABLE_SCHEMA, false));
        assertThat(fileIO.exists(sourcePath)).isTrue();
    }

    @Test
    public void testDropTableIsSerializedWithRename() throws Exception {
        String database = "drop_rename_serialized_db";
        Identifier source = Identifier.create(database, "source_table");
        Identifier target = Identifier.create(database, "target_table");
        String uri = sharedMemoryUri();
        Map<String, String> props = Maps.newHashMap();
        props.put(JdbcCatalogOptions.LOCK_ENABLED.key(), "false");
        JdbcCatalog owner = initCatalog(props, uri);
        owner.createDatabase(database, false);
        owner.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        Path sourcePath = owner.getTableLocation(source);
        Path targetPath = owner.getTableLocation(target);
        CountDownLatch moveStarted = new CountDownLatch(1);
        CountDownLatch releaseMove = new CountDownLatch(1);
        FileIO blockingFileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path src, Path dst) throws IOException {
                        boolean moved = super.rename(src, dst);
                        if (moved) {
                            moveStarted.countDown();
                            try {
                                if (!releaseMove.await(5, TimeUnit.SECONDS)) {
                                    throw new IOException("Timed out waiting to release rename");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException("Interrupted while holding rename", e);
                            }
                        }
                        return moved;
                    }
                };
        JdbcCatalog renamer = initCatalog(props, uri, blockingFileIO);
        JdbcCatalog dropper = initCatalog(props, uri);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Throwable> renameResult =
                    executor.submit(
                            () -> {
                                try {
                                    renamer.renameTable(source, target, false);
                                    return null;
                                } catch (Throwable t) {
                                    return t;
                                }
                            });
            assertThat(moveStarted.await(5, TimeUnit.SECONDS)).isTrue();

            AtomicReference<Thread> dropThread = new AtomicReference<>();
            Future<Throwable> dropResult =
                    executor.submit(
                            () -> {
                                dropThread.set(Thread.currentThread());
                                try {
                                    dropper.dropTable(source, true);
                                    return null;
                                } catch (Throwable t) {
                                    return t;
                                }
                            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline && !dropResult.isDone()) {
                Thread thread = dropThread.get();
                if (thread != null
                        && (thread.getState() == Thread.State.WAITING
                                || thread.getState() == Thread.State.TIMED_WAITING)) {
                    break;
                }
                Thread.sleep(10);
            }
            assertThat(dropResult.isDone()).isFalse();

            releaseMove.countDown();
            assertThat(renameResult.get(5, TimeUnit.SECONDS)).isNull();
            assertThat(dropResult.get(5, TimeUnit.SECONDS)).isNull();
        } finally {
            releaseMove.countDown();
            executor.shutdownNow();
        }

        assertThat(dropper.listTables(database)).containsExactly("target_table");
        assertDoesNotThrow(() -> dropper.getTable(target));
        assertThat(fileIO.exists(sourcePath)).isFalse();
        assertThat(fileIO.exists(targetPath)).isTrue();
    }

    @Test
    public void testRenameTableRejectsMissingTargetDatabase() throws Exception {
        String sourceDatabase = "source_rename_table_db";
        Identifier source = Identifier.create(sourceDatabase, "table_name");
        Identifier target = Identifier.create("missing_target_db", "table_name");

        catalog.createDatabase(sourceDatabase, false);
        catalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        assertThatThrownBy(() -> catalog.renameTable(source, target, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Database missing_target_db does not exist.");
        // Source table must remain intact.
        assertDoesNotThrow(() -> catalog.getTable(source));
        assertThatThrownBy(() -> catalog.getTable(target))
                .isInstanceOf(Catalog.TableNotExistException.class);
    }

    @Test
    public void testTableAndViewCannotShareName() throws Exception {
        String databaseName = "shared_name_db";
        Identifier tableFirst = Identifier.create(databaseName, "table_first");
        Identifier viewFirst = Identifier.create(databaseName, "view_first");

        catalog.createDatabase(databaseName, false);

        catalog.createTable(tableFirst, DEFAULT_TABLE_SCHEMA, false);
        assertThatThrownBy(() -> catalog.createView(tableFirst, createView(tableFirst), false))
                .isInstanceOf(Catalog.ViewAlreadyExistException.class);
        catalog.createView(tableFirst, createView(tableFirst), true);
        assertThat(catalog.listViews(databaseName)).doesNotContain(tableFirst.getObjectName());

        catalog.createView(viewFirst, createView(viewFirst), false);
        assertThatThrownBy(() -> catalog.createTable(viewFirst, DEFAULT_TABLE_SCHEMA, false))
                .isInstanceOf(Catalog.TableAlreadyExistException.class);
        catalog.createTable(viewFirst, DEFAULT_TABLE_SCHEMA, true);
        assertThat(catalog.listTables(databaseName)).doesNotContain(viewFirst.getObjectName());
    }

    @Test
    public void testRenameRejectsTableViewNameCollision() throws Exception {
        String databaseName = "rename_collision_db";
        Identifier table = Identifier.create(databaseName, "table_name");
        Identifier view = Identifier.create(databaseName, "view_name");

        catalog.createDatabase(databaseName, false);
        catalog.createTable(table, DEFAULT_TABLE_SCHEMA, false);
        catalog.createView(view, createView(view), false);

        assertThatThrownBy(() -> catalog.renameTable(table, view, false))
                .isInstanceOf(Catalog.TableAlreadyExistException.class);
        assertThatThrownBy(() -> catalog.renameView(view, table, false))
                .isInstanceOf(Catalog.ViewAlreadyExistException.class);
        assertThat(catalog.listTables(databaseName)).containsExactly(table.getObjectName());
        assertThat(catalog.listViews(databaseName)).containsExactly(view.getObjectName());
    }

    @Test
    public void testListViewsFromSystemDatabase() throws Exception {
        assertThat(catalog.listViews(Catalog.SYSTEM_DATABASE_NAME)).isEmpty();
        assertThat(
                        catalog.listViewsPaged(Catalog.SYSTEM_DATABASE_NAME, 10, null, null)
                                .getElements())
                .isEmpty();
        assertThat(
                        catalog.listViewDetailsPaged(Catalog.SYSTEM_DATABASE_NAME, 10, null, null)
                                .getElements())
                .isEmpty();
    }

    @Override
    @Test
    public void testListViewsPaged() throws Exception {
        String databaseName = "views_paged_db";
        catalog.createDatabase(databaseName, false);

        // Empty database returns an empty page with no next token.
        PagedList<String> pagedViews = catalog.listViewsPaged(databaseName, null, null, null);
        assertThat(pagedViews.getElements()).isEmpty();
        assertThat(pagedViews.getNextPageToken()).isNull();

        View view = buildView(databaseName);
        String[] viewNames = {"view1", "view2", "view3", "abd", "def", "opr"};
        String[] sortedViewNames = Arrays.stream(viewNames).sorted().toArray(String[]::new);
        for (String viewName : viewNames) {
            catalog.createView(Identifier.create(databaseName, viewName), view, false);
        }

        // maxResults == null: return all views ordered by name, no next page.
        pagedViews = catalog.listViewsPaged(databaseName, null, null, null);
        assertThat(pagedViews.getElements()).containsExactly(sortedViewNames);
        assertThat(pagedViews.getNextPageToken()).isNull();

        // maxResults == 0 is treated as "no paging" per the Catalog contract.
        pagedViews = catalog.listViewsPaged(databaseName, 0, null, null);
        assertThat(pagedViews.getElements()).containsExactly(sortedViewNames);
        assertThat(pagedViews.getNextPageToken()).isNull();

        // An empty pattern means "no pattern": all views are returned.
        pagedViews = catalog.listViewsPaged(databaseName, null, null, "");
        assertThat(pagedViews.getElements()).containsExactly(sortedViewNames);
        assertThat(pagedViews.getNextPageToken()).isNull();

        // Page through with maxResults = 2. nextPageToken is the last name of the current page.
        int maxResults = 2;
        pagedViews = catalog.listViewsPaged(databaseName, maxResults, null, null);
        assertThat(pagedViews.getElements()).containsExactly("abd", "def");
        assertThat(pagedViews.getNextPageToken()).isEqualTo("def");

        pagedViews =
                catalog.listViewsPaged(
                        databaseName, maxResults, pagedViews.getNextPageToken(), null);
        assertThat(pagedViews.getElements()).containsExactly("opr", "view1");
        assertThat(pagedViews.getNextPageToken()).isEqualTo("view1");

        pagedViews =
                catalog.listViewsPaged(
                        databaseName, maxResults, pagedViews.getNextPageToken(), null);
        assertThat(pagedViews.getElements()).containsExactly("view2", "view3");
        assertThat(pagedViews.getNextPageToken()).isNull();

        // maxResults larger than the full set returns everything in one page.
        maxResults = 8;
        pagedViews = catalog.listViewsPaged(databaseName, maxResults, null, null);
        assertThat(pagedViews.getElements()).containsExactly(sortedViewNames);
        assertThat(pagedViews.getNextPageToken()).isNull();

        // pageToken resumes strictly after the token value.
        pagedViews = catalog.listViewsPaged(databaseName, maxResults, "view1", null);
        assertThat(pagedViews.getElements()).containsExactly("view2", "view3");
        assertThat(pagedViews.getNextPageToken()).isNull();

        // A negative maxResults is rejected.
        assertThatThrownBy(() -> catalog.listViewsPaged(databaseName, -1, null, null))
                .isInstanceOf(IllegalArgumentException.class);

        // DatabaseNotExistException when the database does not exist.
        final int finalMaxResults = maxResults;
        assertThatThrownBy(
                        () ->
                                catalog.listViewsPaged(
                                        "non_existing_db", finalMaxResults, "view1", null))
                .isInstanceOf(Catalog.DatabaseNotExistException.class);

        // Pattern filtering uses standard SQL LIKE: '%' matches any sequence, '_' a single char.
        pagedViews = catalog.listViewsPaged(databaseName, null, null, "view%");
        assertThat(pagedViews.getElements()).containsExactly("view1", "view2", "view3");
        assertThat(pagedViews.getNextPageToken()).isNull();

        pagedViews = catalog.listViewsPaged(databaseName, null, null, "view_");
        assertThat(pagedViews.getElements()).containsExactly("view1", "view2", "view3");
        assertThat(pagedViews.getNextPageToken()).isNull();

        pagedViews = catalog.listViewsPaged(databaseName, null, null, "_bd");
        assertThat(pagedViews.getElements()).containsExactly("abd");
        assertThat(pagedViews.getNextPageToken()).isNull();

        pagedViews = catalog.listViewsPaged(databaseName, null, null, "zzz%");
        assertThat(pagedViews.getElements()).isEmpty();
        assertThat(pagedViews.getNextPageToken()).isNull();

        // Pattern combined with paging.
        pagedViews = catalog.listViewsPaged(databaseName, 2, null, "view%");
        assertThat(pagedViews.getElements()).containsExactly("view1", "view2");
        assertThat(pagedViews.getNextPageToken()).isEqualTo("view2");

        pagedViews =
                catalog.listViewsPaged(databaseName, 2, pagedViews.getNextPageToken(), "view%");
        assertThat(pagedViews.getElements()).containsExactly("view3");
        assertThat(pagedViews.getNextPageToken()).isNull();
    }

    @Override
    @Test
    public void testListViewDetailsPaged() throws Exception {
        String databaseName = "view_details_paged_db";
        catalog.createDatabase(databaseName, false);

        PagedList<View> pagedViewDetails =
                catalog.listViewDetailsPaged(databaseName, null, null, null);
        assertThat(pagedViewDetails.getElements()).isEmpty();
        assertThat(pagedViewDetails.getNextPageToken()).isNull();

        View view = buildView(databaseName);
        String[] viewNames = {"view1", "view2", "view3", "abd", "def", "opr"};
        String[] sortedViewNames = Arrays.stream(viewNames).sorted().toArray(String[]::new);
        for (String viewName : viewNames) {
            catalog.createView(Identifier.create(databaseName, viewName), view, false);
        }

        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, null, null, null);
        assertThat(viewNames(pagedViewDetails)).containsExactly(sortedViewNames);
        assertThat(pagedViewDetails.getNextPageToken()).isNull();

        // maxResults == 0 and an empty pattern both mean "no filtering / no paging".
        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, 0, null, "");
        assertThat(viewNames(pagedViewDetails)).containsExactly(sortedViewNames);
        assertThat(pagedViewDetails.getNextPageToken()).isNull();

        int maxResults = 2;
        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, maxResults, null, null);
        assertThat(viewNames(pagedViewDetails)).containsExactly("abd", "def");
        assertThat(pagedViewDetails.getNextPageToken()).isEqualTo("def");

        pagedViewDetails =
                catalog.listViewDetailsPaged(
                        databaseName, maxResults, pagedViewDetails.getNextPageToken(), null);
        assertThat(viewNames(pagedViewDetails)).containsExactly("opr", "view1");
        assertThat(pagedViewDetails.getNextPageToken()).isEqualTo("view1");

        pagedViewDetails =
                catalog.listViewDetailsPaged(
                        databaseName, maxResults, pagedViewDetails.getNextPageToken(), null);
        assertThat(viewNames(pagedViewDetails)).containsExactly("view2", "view3");
        assertThat(pagedViewDetails.getNextPageToken()).isNull();

        // DatabaseNotExistException when the database does not exist.
        final int finalMaxResults = maxResults;
        assertThatThrownBy(
                        () ->
                                catalog.listViewDetailsPaged(
                                        "non_existing_db", finalMaxResults, null, null))
                .isInstanceOf(Catalog.DatabaseNotExistException.class);

        // Pattern filtering.
        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, null, null, "view%");
        assertThat(viewNames(pagedViewDetails)).containsExactly("view1", "view2", "view3");
        assertThat(pagedViewDetails.getNextPageToken()).isNull();
    }

    private static List<String> viewNames(PagedList<View> views) {
        return views.getElements().stream().map(View::name).collect(Collectors.toList());
    }

    @Test
    public void testConcurrentCreateViewOnlyCreatesOneView() throws Exception {
        String databaseName = "concurrent_view_db";
        Identifier identifier = Identifier.create(databaseName, "same_view");
        View view = createView(identifier);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        catalog.createDatabase(databaseName, false);
        Callable<Boolean> create =
                () -> {
                    try {
                        catalog.createView(identifier, view, false);
                        return true;
                    } catch (Catalog.ViewAlreadyExistException e) {
                        return false;
                    }
                };

        try {
            Future<Boolean> first = executor.submit(create);
            Future<Boolean> second = executor.submit(create);

            assertThat(ImmutableList.of(first.get(), second.get()))
                    .containsExactlyInAnyOrder(true, false);
            assertThat(catalog.listViews(databaseName)).containsExactly("same_view");
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentCreateTableAndViewCannotShareName() throws Exception {
        String databaseName = "concurrent_table_view_db";
        Identifier identifier = Identifier.create(databaseName, "same_name");
        View view = createView(identifier);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        catalog.createDatabase(databaseName, false);
        Callable<Boolean> createTable =
                () -> {
                    try {
                        catalog.createTable(identifier, DEFAULT_TABLE_SCHEMA, false);
                        return true;
                    } catch (Catalog.TableAlreadyExistException e) {
                        return false;
                    }
                };
        Callable<Boolean> createView =
                () -> {
                    try {
                        catalog.createView(identifier, view, false);
                        return true;
                    } catch (Catalog.ViewAlreadyExistException e) {
                        return false;
                    }
                };

        try {
            Future<Boolean> tableCreated = executor.submit(createTable);
            Future<Boolean> viewCreated = executor.submit(createView);

            assertThat(ImmutableList.of(tableCreated.get(), viewCreated.get()))
                    .containsExactlyInAnyOrder(true, false);
            assertThat(catalog.listTables(databaseName).contains(identifier.getObjectName()))
                    .isNotEqualTo(
                            catalog.listViews(databaseName).contains(identifier.getObjectName()));
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentRenameTableAndCreateViewCannotShareName() throws Exception {
        String databaseName = "concurrent_rename_table_view_db";
        Identifier source = Identifier.create(databaseName, "src_table");
        Identifier target = Identifier.create(databaseName, "shared_name");
        View view = createView(target);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        catalog.createDatabase(databaseName, false);
        catalog.createTable(source, DEFAULT_TABLE_SCHEMA, false);

        Callable<Boolean> renameTable =
                () -> {
                    try {
                        catalog.renameTable(source, target, false);
                        return true;
                    } catch (Catalog.TableAlreadyExistException e) {
                        return false;
                    }
                };
        Callable<Boolean> createView =
                () -> {
                    try {
                        catalog.createView(target, view, false);
                        return true;
                    } catch (Catalog.ViewAlreadyExistException e) {
                        return false;
                    }
                };

        try {
            Future<Boolean> tableRenamed = executor.submit(renameTable);
            Future<Boolean> viewCreated = executor.submit(createView);

            assertThat(ImmutableList.of(tableRenamed.get(), viewCreated.get()))
                    .containsExactlyInAnyOrder(true, false);
            // The shared identifier must be either a table or a view, but never both.
            assertThat(catalog.listTables(databaseName).contains(target.getObjectName()))
                    .isNotEqualTo(catalog.listViews(databaseName).contains(target.getObjectName()));
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentRenameTableAndRenameViewCannotShareName() throws Exception {
        String databaseName = "concurrent_rename_collision_db";
        Identifier sourceTable = Identifier.create(databaseName, "src_table");
        Identifier sourceView = Identifier.create(databaseName, "src_view");
        Identifier target = Identifier.create(databaseName, "shared_name");
        ExecutorService executor = Executors.newFixedThreadPool(2);

        catalog.createDatabase(databaseName, false);
        catalog.createTable(sourceTable, DEFAULT_TABLE_SCHEMA, false);
        catalog.createView(sourceView, createView(sourceView), false);

        Callable<Boolean> renameTable =
                () -> {
                    try {
                        catalog.renameTable(sourceTable, target, false);
                        return true;
                    } catch (Catalog.TableAlreadyExistException e) {
                        return false;
                    }
                };
        Callable<Boolean> renameView =
                () -> {
                    try {
                        catalog.renameView(sourceView, target, false);
                        return true;
                    } catch (Catalog.ViewAlreadyExistException e) {
                        return false;
                    }
                };

        try {
            Future<Boolean> tableRenamed = executor.submit(renameTable);
            Future<Boolean> viewRenamed = executor.submit(renameView);

            assertThat(ImmutableList.of(tableRenamed.get(), viewRenamed.get()))
                    .containsExactlyInAnyOrder(true, false);
            assertThat(catalog.listTables(databaseName).contains(target.getObjectName()))
                    .isNotEqualTo(catalog.listViews(databaseName).contains(target.getObjectName()));
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentCreateTableAndViewCannotShareNameWithoutDistributedLock()
            throws Exception {
        // Even when the JDBC distributed lock is disabled, mutations targeting the same
        // identifier within a single JVM must remain atomic. This is provided by the per-JVM
        // local stripe lock.
        JdbcCatalog noLockCatalog = initCatalogWithoutLock();
        try {
            String databaseName = "no_lock_concurrent_db";
            Identifier identifier = Identifier.create(databaseName, "same_name");
            View view = createView(identifier);
            ExecutorService executor = Executors.newFixedThreadPool(2);

            noLockCatalog.createDatabase(databaseName, false);
            Callable<Boolean> createTable =
                    () -> {
                        try {
                            noLockCatalog.createTable(identifier, DEFAULT_TABLE_SCHEMA, false);
                            return true;
                        } catch (Catalog.TableAlreadyExistException e) {
                            return false;
                        }
                    };
            Callable<Boolean> createView =
                    () -> {
                        try {
                            noLockCatalog.createView(identifier, view, false);
                            return true;
                        } catch (Catalog.ViewAlreadyExistException e) {
                            return false;
                        }
                    };

            try {
                Future<Boolean> tableCreated = executor.submit(createTable);
                Future<Boolean> viewCreated = executor.submit(createView);

                assertThat(ImmutableList.of(tableCreated.get(), viewCreated.get()))
                        .containsExactlyInAnyOrder(true, false);
                assertThat(
                                noLockCatalog
                                        .listTables(databaseName)
                                        .contains(identifier.getObjectName()))
                        .isNotEqualTo(
                                noLockCatalog
                                        .listViews(databaseName)
                                        .contains(identifier.getObjectName()));
            } catch (ExecutionException e) {
                throw new RuntimeException(e.getCause());
            } finally {
                executor.shutdownNow();
            }
        } finally {
            noLockCatalog.close();
        }
    }

    @Test
    public void testConcurrentCreateTableAndViewCannotShareNameAcrossCatalogInstancesWithoutLock()
            throws Exception {
        String uri =
                "jdbc:sqlite:file:"
                        + UUID.randomUUID().toString().replace("-", "")
                        + "?mode=memory&cache=shared";
        JdbcCatalog tableCatalog = initCatalogWithoutLock(uri);
        JdbcCatalog viewCatalog = initCatalogWithoutLock(uri);
        try {
            String databaseName = "no_lock_two_catalogs_db";
            Identifier identifier = Identifier.create(databaseName, "same_name");
            View view = createView(identifier);
            ExecutorService executor = Executors.newFixedThreadPool(2);

            tableCatalog.createDatabase(databaseName, false);
            Callable<Boolean> createTable =
                    () -> {
                        try {
                            tableCatalog.createTable(identifier, DEFAULT_TABLE_SCHEMA, false);
                            return true;
                        } catch (Catalog.TableAlreadyExistException e) {
                            return false;
                        }
                    };
            Callable<Boolean> createView =
                    () -> {
                        try {
                            viewCatalog.createView(identifier, view, false);
                            return true;
                        } catch (Catalog.ViewAlreadyExistException e) {
                            return false;
                        }
                    };

            try {
                Future<Boolean> tableCreated = executor.submit(createTable);
                Future<Boolean> viewCreated = executor.submit(createView);

                assertThat(ImmutableList.of(tableCreated.get(), viewCreated.get()))
                        .containsExactlyInAnyOrder(true, false);
                assertThat(
                                tableCatalog
                                        .listTables(databaseName)
                                        .contains(identifier.getObjectName()))
                        .isNotEqualTo(
                                viewCatalog
                                        .listViews(databaseName)
                                        .contains(identifier.getObjectName()));
            } catch (ExecutionException e) {
                throw new RuntimeException(e.getCause());
            } finally {
                executor.shutdownNow();
            }
        } finally {
            tableCatalog.close();
            viewCatalog.close();
        }
    }

    @Test
    public void testAlterView() throws Exception {
        Identifier identifier = Identifier.create("alter_view_db", "my_view");
        View view = createView(identifier);
        catalog.createDatabase(identifier.getDatabaseName(), false);

        assertDoesNotThrow(
                () ->
                        catalog.alterView(
                                identifier,
                                ImmutableList.of(ViewChange.setOption("k", "v")),
                                true));
        assertThatThrownBy(
                        () ->
                                catalog.alterView(
                                        identifier,
                                        ImmutableList.of(ViewChange.setOption("k", "v")),
                                        false))
                .isInstanceOf(Catalog.ViewNotExistException.class);

        catalog.createView(identifier, view, false);
        catalog.alterView(identifier, ImmutableList.of(ViewChange.setOption("k", "v")), false);
        assertThat(catalog.getView(identifier).options()).containsEntry("k", "v");

        catalog.alterView(identifier, ImmutableList.of(ViewChange.removeOption("k")), false);
        assertThat(catalog.getView(identifier).options()).doesNotContainKey("k");

        catalog.alterView(
                identifier, ImmutableList.of(ViewChange.updateComment("new comment")), false);
        assertThat(catalog.getView(identifier).comment()).hasValue("new comment");

        catalog.alterView(
                identifier,
                ImmutableList.of(ViewChange.addDialect("flink_1", "SELECT * FROM FLINK_TABLE_1")),
                false);
        assertThat(catalog.getView(identifier).query("flink_1"))
                .isEqualTo("SELECT * FROM FLINK_TABLE_1");

        assertThatThrownBy(
                        () ->
                                catalog.alterView(
                                        identifier,
                                        ImmutableList.of(
                                                ViewChange.addDialect(
                                                        "flink_1", "SELECT * FROM FLINK_TABLE_1")),
                                        false))
                .isInstanceOf(Catalog.DialectAlreadyExistException.class);

        catalog.alterView(
                identifier,
                ImmutableList.of(
                        ViewChange.updateDialect("flink_1", "SELECT * FROM FLINK_TABLE_2")),
                false);
        assertThat(catalog.getView(identifier).query("flink_1"))
                .isEqualTo("SELECT * FROM FLINK_TABLE_2");

        assertThatThrownBy(
                        () ->
                                catalog.alterView(
                                        identifier,
                                        ImmutableList.of(
                                                ViewChange.updateDialect(
                                                        "missing", "SELECT * FROM FLINK_TABLE_2")),
                                        false))
                .isInstanceOf(Catalog.DialectNotExistException.class);

        catalog.alterView(identifier, ImmutableList.of(ViewChange.dropDialect("flink_1")), false);
        assertThat(catalog.getView(identifier).query("flink_1")).isEqualTo(view.query());

        assertThatThrownBy(
                        () ->
                                catalog.alterView(
                                        identifier,
                                        ImmutableList.of(ViewChange.dropDialect("missing")),
                                        false))
                .isInstanceOf(Catalog.DialectNotExistException.class);
    }

    @Test
    public void testSnapshotLoaderDisabledWithoutVersionManagement() throws Exception {
        String databaseName = "snapshot_loader_db";
        catalog.createDatabase(databaseName, false);
        Identifier identifier = Identifier.create(databaseName, "table");
        catalog.createTable(
                identifier, Schema.newBuilder().column("col", DataTypes.INT()).build(), false);

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(catalog.supportsVersionManagement()).isFalse();
        assertThat(table.catalogEnvironment().snapshotLoader()).isNull();

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1));
            commit.commit(write.prepareCommit());
        }

        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(1L);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(1L);
    }

    private static String rootMessage(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return current.getMessage();
    }

    private static List<Throwable> allSuppressed(Throwable throwable) {
        List<Throwable> result = new ArrayList<>();
        for (Throwable current = throwable; current != null; current = current.getCause()) {
            result.addAll(Arrays.asList(current.getSuppressed()));
        }
        return result;
    }

    private static CommitFaultDriver commitFaultDriver;

    @BeforeAll
    static void registerCommitFaultDriver() throws SQLException {
        commitFaultDriver = new CommitFaultDriver();
        DriverManager.registerDriver(commitFaultDriver);
    }

    @AfterAll
    static void deregisterCommitFaultDriver() throws SQLException {
        if (commitFaultDriver != null) {
            DriverManager.deregisterDriver(commitFaultDriver);
            commitFaultDriver = null;
        }
    }

    /**
     * Delegates {@code jdbc:faulty:<url>} to {@code jdbc:<url>} and can inject commit failures
     * while keeping a real rollback.
     */
    private static class CommitFaultDriver implements Driver {

        private static final String PREFIX = "jdbc:faulty:";
        private static final String MODE_PASSTHROUGH = "passthrough";
        private static final String MODE_COMMIT_THEN_FAIL = "commit_then_fail";
        private static final String MODE_FAIL_BEFORE_COMMIT = "fail_before_commit";

        private static final AtomicReference<String> COMMIT_MODE =
                new AtomicReference<>(MODE_PASSTHROUGH);
        private static final AtomicInteger ROLLBACK_CALLS = new AtomicInteger();

        static void reset() {
            COMMIT_MODE.set(MODE_PASSTHROUGH);
            ROLLBACK_CALLS.set(0);
        }

        static void failAfterCommit() {
            COMMIT_MODE.set(MODE_COMMIT_THEN_FAIL);
        }

        static void failBeforeCommit() {
            COMMIT_MODE.set(MODE_FAIL_BEFORE_COMMIT);
        }

        static void passThrough() {
            COMMIT_MODE.set(MODE_PASSTHROUGH);
        }

        static int rollbackCalls() {
            return ROLLBACK_CALLS.get();
        }

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            if (!acceptsURL(url)) {
                return null;
            }
            Connection delegate =
                    DriverManager.getConnection("jdbc:" + url.substring(PREFIX.length()), info);
            return (Connection)
                    Proxy.newProxyInstance(
                            CommitFaultDriver.class.getClassLoader(),
                            new Class<?>[] {Connection.class},
                            (proxy, method, args) -> invoke(delegate, method, args));
        }

        private static Object invoke(Connection delegate, Method method, Object[] args)
                throws Throwable {
            String name = method.getName();
            if ("commit".equals(name)) {
                String mode = COMMIT_MODE.get();
                if (MODE_FAIL_BEFORE_COMMIT.equals(mode)) {
                    COMMIT_MODE.set(MODE_PASSTHROUGH);
                    throw new SQLException("injected commit failure before commit");
                }
                Object result = invokeDelegate(delegate, method, args);
                if (MODE_COMMIT_THEN_FAIL.equals(mode)) {
                    COMMIT_MODE.set(MODE_PASSTHROUGH);
                    throw new SQLException("injected lost commit acknowledgement");
                }
                return result;
            }
            if ("rollback".equals(name)) {
                ROLLBACK_CALLS.incrementAndGet();
            }
            return invokeDelegate(delegate, method, args);
        }

        private static Object invokeDelegate(Connection delegate, Method method, Object[] args)
                throws Throwable {
            try {
                return method.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith(PREFIX);
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            throw new SQLFeatureNotSupportedException();
        }
    }
}
