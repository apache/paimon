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

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;

import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

/** Util for jdbc catalog. */
public class JdbcUtils {
    private static final Logger LOG = LoggerFactory.getLogger(JdbcUtils.class);
    private static final String UNIQUE_CONSTRAINT_VIOLATION_STATE = "23505";

    enum JdbcViewConflictKind {
        ALREADY_EXISTS,
        NOT_EXISTS
    }

    /** Internal exception for JDBC view conflict (unique constraint violation or not-found). */
    static class JdbcViewConflictException extends RuntimeException {
        private final JdbcViewConflictKind kind;

        JdbcViewConflictException(JdbcViewConflictKind kind, String message) {
            super(message);
            this.kind = kind;
        }

        JdbcViewConflictKind kind() {
            return kind;
        }
    }

    public static final String CATALOG_TABLE_NAME = "paimon_tables";
    public static final String CATALOG_KEY = "catalog_key";
    public static final String TABLE_DATABASE = "database_name";
    public static final String TABLE_NAME = "table_name";

    static final String CREATE_CATALOG_TABLE =
            "CREATE TABLE "
                    + CATALOG_TABLE_NAME
                    + "("
                    + CATALOG_KEY
                    + " VARCHAR(255) NOT NULL,"
                    + TABLE_DATABASE
                    + " VARCHAR(255) NOT NULL,"
                    + TABLE_NAME
                    + " VARCHAR(255) NOT NULL,"
                    + " PRIMARY KEY ("
                    + CATALOG_KEY
                    + ", "
                    + TABLE_DATABASE
                    + ", "
                    + TABLE_NAME
                    + ")"
                    + ")";
    static final String GET_TABLE_SQL =
            "SELECT * FROM "
                    + CATALOG_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ? ";
    static final String LIST_TABLES_SQL =
            "SELECT * FROM "
                    + CATALOG_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ?";

    static final String DELETE_TABLES_SQL =
            "DELETE FROM  "
                    + CATALOG_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ?";
    static final String RENAME_TABLE_SQL =
            "UPDATE "
                    + CATALOG_TABLE_NAME
                    + " SET "
                    + TABLE_DATABASE
                    + " = ? , "
                    + TABLE_NAME
                    + " = ? "
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ? ";
    static final String RENAME_STATE_SQL =
            "SELECT "
                    + TABLE_DATABASE
                    + ", "
                    + TABLE_NAME
                    + " FROM "
                    + CATALOG_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND (("
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ?) OR ("
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ?))";
    static final String DROP_TABLE_SQL =
            "DELETE FROM "
                    + CATALOG_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ? ";
    static final String GET_DATABASE_SQL =
            "SELECT "
                    + TABLE_DATABASE
                    + " FROM "
                    + CATALOG_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ? LIMIT 1";

    static final String LIST_ALL_TABLE_DATABASES_SQL =
            "SELECT DISTINCT "
                    + TABLE_DATABASE
                    + " FROM "
                    + CATALOG_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ?";
    static final String DO_COMMIT_CREATE_TABLE_SQL =
            "INSERT INTO "
                    + CATALOG_TABLE_NAME
                    + " ("
                    + CATALOG_KEY
                    + ", "
                    + TABLE_DATABASE
                    + ", "
                    + TABLE_NAME
                    + ") "
                    + " VALUES (?,?,?)";

    // Catalog database Properties
    static final String DATABASE_PROPERTIES_TABLE_NAME = "paimon_database_properties";
    static final String DATABASE_NAME = "database_name";
    static final String DATABASE_PROPERTY_KEY = "property_key";
    static final String DATABASE_PROPERTY_VALUE = "property_value";

    static final String CREATE_DATABASE_PROPERTIES_TABLE =
            "CREATE TABLE "
                    + DATABASE_PROPERTIES_TABLE_NAME
                    + "("
                    + CATALOG_KEY
                    + " VARCHAR(255) NOT NULL,"
                    + DATABASE_NAME
                    + " VARCHAR(255) NOT NULL,"
                    + DATABASE_PROPERTY_KEY
                    + " VARCHAR(255),"
                    + DATABASE_PROPERTY_VALUE
                    + " VARCHAR(1000),"
                    + "PRIMARY KEY ("
                    + CATALOG_KEY
                    + ", "
                    + DATABASE_NAME
                    + ", "
                    + DATABASE_PROPERTY_KEY
                    + ")"
                    + ")";
    static final String GET_DATABASE_PROPERTIES_SQL =
            "SELECT "
                    + DATABASE_NAME
                    + " FROM "
                    + DATABASE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + DATABASE_NAME
                    + " = ? ";
    static final String INSERT_DATABASE_PROPERTIES_SQL =
            "INSERT INTO "
                    + DATABASE_PROPERTIES_TABLE_NAME
                    + " ("
                    + CATALOG_KEY
                    + ", "
                    + DATABASE_NAME
                    + ", "
                    + DATABASE_PROPERTY_KEY
                    + ", "
                    + DATABASE_PROPERTY_VALUE
                    + ") VALUES ";
    static final String INSERT_PROPERTIES_VALUES_BASE = "(?,?,?,?)";
    static final String GET_ALL_DATABASE_PROPERTIES_SQL =
            "SELECT * "
                    + " FROM "
                    + DATABASE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + DATABASE_NAME
                    + " = ? ";
    static final String DELETE_DATABASE_PROPERTIES_SQL =
            "DELETE FROM "
                    + DATABASE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + DATABASE_NAME
                    + " = ? AND "
                    + DATABASE_PROPERTY_KEY
                    + " IN ";
    static final String DELETE_ALL_DATABASE_PROPERTIES_SQL =
            "DELETE FROM "
                    + DATABASE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + DATABASE_NAME
                    + " = ?";
    static final String LIST_ALL_PROPERTY_DATABASES_SQL =
            "SELECT DISTINCT "
                    + DATABASE_NAME
                    + " FROM "
                    + DATABASE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ?";

    // Table Properties
    static final String TABLE_PROPERTIES_TABLE_NAME = "paimon_table_properties";
    static final String TABLE_PROPERTY_KEY = "property_key";
    static final String TABLE_PROPERTY_VALUE = "property_value";

    static final String CREATE_TABLE_PROPERTIES_TABLE =
            "CREATE TABLE "
                    + TABLE_PROPERTIES_TABLE_NAME
                    + "("
                    + CATALOG_KEY
                    + " VARCHAR(255) NOT NULL,"
                    + TABLE_DATABASE
                    + " VARCHAR(255) NOT NULL,"
                    + TABLE_NAME
                    + " VARCHAR(255) NOT NULL,"
                    + TABLE_PROPERTY_KEY
                    + " VARCHAR(255) NOT NULL,"
                    + TABLE_PROPERTY_VALUE
                    + " VARCHAR(1000),"
                    + "PRIMARY KEY ("
                    + CATALOG_KEY
                    + ", "
                    + TABLE_DATABASE
                    + ", "
                    + TABLE_NAME
                    + ", "
                    + TABLE_PROPERTY_KEY
                    + ")"
                    + ")";

    static final String INSERT_TABLE_PROPERTIES_SQL =
            "INSERT INTO "
                    + TABLE_PROPERTIES_TABLE_NAME
                    + " ("
                    + CATALOG_KEY
                    + ", "
                    + TABLE_DATABASE
                    + ", "
                    + TABLE_NAME
                    + ", "
                    + TABLE_PROPERTY_KEY
                    + ", "
                    + TABLE_PROPERTY_VALUE
                    + ") VALUES ";
    static final String INSERT_TABLE_PROPERTIES_VALUES_BASE = "(?,?,?,?,?)";

    static final String DELETE_ALL_TABLE_PROPERTIES_SQL =
            "DELETE FROM "
                    + TABLE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ?";

    static final String DELETE_ALL_TABLE_PROPERTIES_FOR_DB_SQL =
            "DELETE FROM "
                    + TABLE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ?";

    static final String RENAME_TABLE_PROPERTIES_SQL =
            "UPDATE "
                    + TABLE_PROPERTIES_TABLE_NAME
                    + " SET "
                    + TABLE_DATABASE
                    + " = ? , "
                    + TABLE_NAME
                    + " = ? "
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ? ";

    static final String GET_ALL_TABLE_PROPERTIES_SQL =
            "SELECT * "
                    + " FROM "
                    + TABLE_PROPERTIES_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + TABLE_DATABASE
                    + " = ? AND "
                    + TABLE_NAME
                    + " = ? ";

    // Distributed locks table
    static final String DISTRIBUTED_LOCKS_TABLE_NAME = "paimon_distributed_locks";
    static final String LOCK_ID = "lock_id";
    static final String ACQUIRED_AT = "acquired_at";
    static final String EXPIRE_TIME = "expire_time_seconds";

    // View table
    public static final String VIEW_TABLE_NAME = "paimon_views";
    public static final String VIEW_DATABASE = "database_name";
    public static final String VIEW_NAME = "view_name";
    public static final String VIEW_SCHEMA = "view_schema";

    static final String CREATE_VIEW_TABLE =
            "CREATE TABLE "
                    + VIEW_TABLE_NAME
                    + "("
                    + CATALOG_KEY
                    + " VARCHAR(255) NOT NULL,"
                    + VIEW_DATABASE
                    + " VARCHAR(255) NOT NULL,"
                    + VIEW_NAME
                    + " VARCHAR(255) NOT NULL,"
                    + VIEW_SCHEMA
                    + " TEXT NOT NULL,"
                    + " PRIMARY KEY ("
                    + CATALOG_KEY
                    + ", "
                    + VIEW_DATABASE
                    + ", "
                    + VIEW_NAME
                    + ")"
                    + ")";

    static final String GET_VIEW_SQL =
            "SELECT * FROM "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ? AND "
                    + VIEW_NAME
                    + " = ? ";

    static final String GET_VIEW_DATABASE_SQL =
            "SELECT "
                    + VIEW_DATABASE
                    + " FROM "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ? LIMIT 1";

    static final String LIST_VIEWS_SQL =
            "SELECT * FROM "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ?";

    // Ordered view listing with an exclusive cursor (view_name > ?). A {@code LIMIT n} clause is
    // appended by the caller when paging is requested.
    static final String LIST_VIEWS_PAGED_SQL =
            "SELECT "
                    + VIEW_NAME
                    + " FROM "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ? AND "
                    + VIEW_NAME
                    + " > ? ORDER BY "
                    + VIEW_NAME;

    static final String LIST_VIEWS_PAGED_WITH_PATTERN_SQL =
            "SELECT "
                    + VIEW_NAME
                    + " FROM "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ? AND "
                    + VIEW_NAME
                    + " LIKE ? AND "
                    + VIEW_NAME
                    + " > ? ORDER BY "
                    + VIEW_NAME;

    static final String INSERT_VIEW_SQL =
            "INSERT INTO "
                    + VIEW_TABLE_NAME
                    + " ("
                    + CATALOG_KEY
                    + ", "
                    + VIEW_DATABASE
                    + ", "
                    + VIEW_NAME
                    + ", "
                    + VIEW_SCHEMA
                    + ") "
                    + " VALUES (?,?,?,?)";

    static final String DROP_VIEW_SQL =
            "DELETE FROM "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ? AND "
                    + VIEW_NAME
                    + " = ? ";

    static final String DELETE_VIEWS_SQL =
            "DELETE FROM  "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ?";

    static final String RENAME_VIEW_SQL =
            "UPDATE "
                    + VIEW_TABLE_NAME
                    + " SET "
                    + VIEW_DATABASE
                    + " = ? , "
                    + VIEW_NAME
                    + " = ? "
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ? AND "
                    + VIEW_NAME
                    + " = ? ";

    static final String UPDATE_VIEW_SQL =
            "UPDATE "
                    + VIEW_TABLE_NAME
                    + " SET "
                    + VIEW_SCHEMA
                    + " = ? "
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ? AND "
                    + VIEW_DATABASE
                    + " = ? AND "
                    + VIEW_NAME
                    + " = ? ";

    static final String LIST_ALL_VIEW_DATABASES_SQL =
            "SELECT DISTINCT "
                    + VIEW_DATABASE
                    + " FROM "
                    + VIEW_TABLE_NAME
                    + " WHERE "
                    + CATALOG_KEY
                    + " = ?";

    public static Properties extractJdbcConfiguration(
            Map<String, String> properties, String prefix) {
        Properties result = new Properties();
        properties.forEach(
                (key, value) -> {
                    if (key.startsWith(prefix)) {
                        result.put(key.substring(prefix.length()), value);
                    }
                });
        return result;
    }

    /** Get paimon table metadata. */
    public static Map<String, String> getTable(
            JdbcClientPool connections, String storeKey, String databaseName, String tableName)
            throws SQLException, InterruptedException {
        return connections.run(
                conn -> {
                    Map<String, String> table = Maps.newHashMap();

                    try (PreparedStatement sql = conn.prepareStatement(JdbcUtils.GET_TABLE_SQL)) {
                        sql.setString(1, storeKey);
                        sql.setString(2, databaseName);
                        sql.setString(3, tableName);
                        ResultSet rs = sql.executeQuery();
                        if (rs.next()) {
                            table.put(CATALOG_KEY, rs.getString(CATALOG_KEY));
                            table.put(TABLE_DATABASE, rs.getString(TABLE_DATABASE));
                            table.put(TABLE_NAME, rs.getString(TABLE_NAME));
                        }
                        rs.close();
                    }
                    return table;
                });
    }

    public static void updateTable(
            JdbcClientPool connections, String storeKey, Identifier fromTable, Identifier toTable) {
        try {
            connections.run(
                    conn -> {
                        updateTable(conn, storeKey, fromTable, toTable);
                        return null;
                    });
        } catch (SQLException e) {
            throw new RuntimeException(String.format("Failed to execute: %s", RENAME_TABLE_SQL), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in SQL command", e);
        }
    }

    public static void updateTable(
            Connection connection, String storeKey, Identifier fromTable, Identifier toTable)
            throws SQLException {
        int updatedRecords;
        try {
            updatedRecords =
                    execute(
                            connection,
                            RENAME_TABLE_SQL,
                            toTable.getDatabaseName(),
                            toTable.getObjectName(),
                            storeKey,
                            fromTable.getDatabaseName(),
                            fromTable.getObjectName());
        } catch (SQLException e) {
            if (isUniqueConstraintViolation(e)) {
                throw new RuntimeException(String.format("Table already exists: %s", toTable));
            }
            throw e;
        }

        if (updatedRecords == 1) {
            LOG.info("Renamed table from {}, to {}", fromTable, toTable);
        } else if (updatedRecords == 0) {
            throw new RuntimeException(String.format("Table does not exist: %s", fromTable));
        } else {
            throw new RuntimeException(
                    String.format(
                            "Rename of table %s affected %d rows instead of exactly one",
                            fromTable, updatedRecords));
        }
    }

    public static boolean databaseExists(
            JdbcClientPool connections, String storeKey, String databaseName) {

        if (exists(connections, JdbcUtils.GET_DATABASE_SQL, storeKey, databaseName)) {
            return true;
        }

        if (exists(connections, JdbcUtils.GET_DATABASE_PROPERTIES_SQL, storeKey, databaseName)) {
            return true;
        }
        if (exists(connections, JdbcUtils.GET_VIEW_DATABASE_SQL, storeKey, databaseName)) {
            return true;
        }
        return false;
    }

    /** Outcome of resolving a rename against the committed catalog state. */
    public enum RenameCommitState {
        /** Only the target table exists: the rename transaction is committed. */
        COMMITTED,
        /** Only the source table exists: the rename transaction is not committed. */
        NOT_COMMITTED,
        /** Neither table exists: the source table was dropped. */
        NEITHER,
        /** Both tables exist, or the state could not be determined. */
        UNKNOWN
    }

    /**
     * Resolve whether a rename from {@code fromTable} to {@code toTable} is visible in the
     * committed catalog state. Both names are read in one query so a concurrent rename cannot
     * produce a torn read between two lookups.
     */
    public static RenameCommitState queryRenameState(
            JdbcClientPool connections, String storeKey, Identifier fromTable, Identifier toTable) {
        try {
            return connections.run(
                    conn -> {
                        boolean sourceExists = false;
                        boolean targetExists = false;
                        try (PreparedStatement statement =
                                conn.prepareStatement(RENAME_STATE_SQL)) {
                            statement.setString(1, storeKey);
                            statement.setString(2, fromTable.getDatabaseName());
                            statement.setString(3, fromTable.getObjectName());
                            statement.setString(4, toTable.getDatabaseName());
                            statement.setString(5, toTable.getObjectName());
                            try (ResultSet rs = statement.executeQuery()) {
                                while (rs.next()) {
                                    String db = rs.getString(1);
                                    String table = rs.getString(2);
                                    if (db.equals(fromTable.getDatabaseName())
                                            && table.equals(fromTable.getObjectName())) {
                                        sourceExists = true;
                                    }
                                    if (db.equals(toTable.getDatabaseName())
                                            && table.equals(toTable.getObjectName())) {
                                        targetExists = true;
                                    }
                                }
                            }
                        }
                        if (targetExists && !sourceExists) {
                            return RenameCommitState.COMMITTED;
                        }
                        if (sourceExists && !targetExists) {
                            return RenameCommitState.NOT_COMMITTED;
                        }
                        if (!sourceExists && !targetExists) {
                            return RenameCommitState.NEITHER;
                        }
                        return RenameCommitState.UNKNOWN;
                    });
        } catch (SQLException e) {
            throw new RuntimeException(
                    String.format("Failed to query rename state: %s", RENAME_STATE_SQL), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in rename state query", e);
        }
    }

    public static boolean tableExists(
            JdbcClientPool connections, String storeKey, String databaseName, String tableName) {
        if (exists(connections, JdbcUtils.GET_TABLE_SQL, storeKey, databaseName, tableName)) {
            return true;
        }
        return false;
    }

    @SuppressWarnings("checkstyle:NestedTryDepth")
    private static boolean exists(JdbcClientPool connections, String sql, String... args) {
        try {
            return connections.run(
                    conn -> {
                        try (PreparedStatement preparedStatement = conn.prepareStatement(sql)) {
                            for (int index = 0; index < args.length; index++) {
                                preparedStatement.setString(index + 1, args[index]);
                            }
                            try (ResultSet rs = preparedStatement.executeQuery()) {
                                if (rs.next()) {
                                    return true;
                                }
                            }
                        }
                        return false;
                    });
        } catch (SQLException e) {
            throw new RuntimeException(String.format("Failed to execute exists query: %s", sql), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in SQL query", e);
        }
    }

    public static int execute(JdbcClientPool connections, String sql, String... args) {
        return execute(err -> {}, connections, sql, args);
    }

    public static int execute(
            Consumer<SQLException> sqlErrorHandler,
            JdbcClientPool connections,
            String sql,
            String... args) {
        try {
            return connections.run(
                    conn -> {
                        try (PreparedStatement preparedStatement = conn.prepareStatement(sql)) {
                            for (int pos = 0; pos < args.length; pos++) {
                                preparedStatement.setString(pos + 1, args[pos]);
                            }
                            return preparedStatement.executeUpdate();
                        }
                    });
        } catch (SQLException e) {
            sqlErrorHandler.accept(e);
            throw new RuntimeException(String.format("Failed to execute: %s", sql), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in SQL command", e);
        }
    }

    public static int execute(Connection connection, String sql, String... args)
            throws SQLException {
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            for (int pos = 0; pos < args.length; pos++) {
                preparedStatement.setString(pos + 1, args[pos]);
            }
            return preparedStatement.executeUpdate();
        }
    }

    public static boolean insertTable(
            JdbcClientPool connections, String catalogKey, String databaseName, String tableName) {
        try {
            int insertRecord =
                    connections.run(
                            conn -> {
                                try (PreparedStatement sql =
                                        conn.prepareStatement(
                                                JdbcUtils.DO_COMMIT_CREATE_TABLE_SQL)) {
                                    sql.setString(1, catalogKey);
                                    sql.setString(2, databaseName);
                                    sql.setString(3, tableName);
                                    return sql.executeUpdate();
                                }
                            });
            return insertRecord == 1;
        } catch (SQLException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new RuntimeException("Failed to insert table: " + tableName, e);
        }
    }

    public static boolean insertProperties(
            JdbcClientPool connections,
            String storeKey,
            String databaseName,
            Map<String, String> properties) {
        String[] args =
                properties.entrySet().stream()
                        .flatMap(
                                entry ->
                                        Stream.of(
                                                storeKey,
                                                databaseName,
                                                entry.getKey(),
                                                entry.getValue()))
                        .toArray(String[]::new);

        int insertedRecords =
                execute(connections, JdbcUtils.insertPropertiesStatement(properties.size()), args);
        if (insertedRecords == properties.size()) {
            return true;
        }
        throw new IllegalStateException(
                String.format(
                        "Failed to insert: %d of %d succeeded",
                        insertedRecords, properties.size()));
    }

    public static boolean insertTableProperties(
            JdbcClientPool connections,
            String storeKey,
            String databaseName,
            String tableName,
            Map<String, String> properties) {
        if (properties.isEmpty()) {
            return true;
        }
        String[] args =
                properties.entrySet().stream()
                        .flatMap(
                                entry ->
                                        Stream.of(
                                                storeKey,
                                                databaseName,
                                                tableName,
                                                entry.getKey(),
                                                entry.getValue()))
                        .toArray(String[]::new);

        int insertedRecords =
                execute(
                        connections,
                        JdbcUtils.insertTablePropertiesStatement(properties.size()),
                        args);
        if (insertedRecords == properties.size()) {
            return true;
        }
        throw new IllegalStateException(
                String.format(
                        "Failed to insert: %d of %d succeeded",
                        insertedRecords, properties.size()));
    }

    private static String insertTablePropertiesStatement(int size) {
        StringBuilder sqlStatement = new StringBuilder(JdbcUtils.INSERT_TABLE_PROPERTIES_SQL);
        for (int i = 0; i < size; i++) {
            if (i != 0) {
                sqlStatement.append(", ");
            }
            sqlStatement.append(JdbcUtils.INSERT_TABLE_PROPERTIES_VALUES_BASE);
        }
        return sqlStatement.toString();
    }

    private static String insertPropertiesStatement(int size) {
        StringBuilder sqlStatement = new StringBuilder(JdbcUtils.INSERT_DATABASE_PROPERTIES_SQL);
        for (int i = 0; i < size; i++) {
            if (i != 0) {
                sqlStatement.append(", ");
            }
            sqlStatement.append(JdbcUtils.INSERT_PROPERTIES_VALUES_BASE);
        }
        return sqlStatement.toString();
    }

    public static boolean updateProperties(
            JdbcClientPool connections,
            String storeKey,
            String databaseName,
            Map<String, String> properties) {
        Stream<String> caseArgs =
                properties.entrySet().stream()
                        .flatMap(entry -> Stream.of(entry.getKey(), entry.getValue()));
        Stream<String> whereArgs =
                Stream.concat(Stream.of(storeKey, databaseName), properties.keySet().stream());

        String[] args = Stream.concat(caseArgs, whereArgs).toArray(String[]::new);

        int updatedRecords =
                execute(connections, JdbcUtils.updatePropertiesStatement(properties.size()), args);
        if (updatedRecords == properties.size()) {
            return true;
        }
        throw new IllegalStateException(
                String.format(
                        "Failed to update: %d of %d succeeded", updatedRecords, properties.size()));
    }

    private static String updatePropertiesStatement(int size) {
        StringBuilder sqlStatement =
                new StringBuilder(
                        "UPDATE "
                                + DATABASE_PROPERTIES_TABLE_NAME
                                + " SET "
                                + DATABASE_PROPERTY_VALUE
                                + " = CASE");
        for (int i = 0; i < size; i += 1) {
            sqlStatement.append(" WHEN " + DATABASE_PROPERTY_KEY + " = ? THEN ?");
        }

        sqlStatement.append(
                " END WHERE "
                        + CATALOG_KEY
                        + " = ? AND "
                        + DATABASE_NAME
                        + " = ? AND "
                        + DATABASE_PROPERTY_KEY
                        + " IN ");

        String values = String.join(",", Collections.nCopies(size, String.valueOf('?')));
        sqlStatement.append("(").append(values).append(")");

        return sqlStatement.toString();
    }

    public static boolean deleteProperties(
            JdbcClientPool connections,
            String storeKey,
            String databaseName,
            Set<String> removeKeys) {
        String[] args =
                Stream.concat(Stream.of(storeKey, databaseName), removeKeys.stream())
                        .toArray(String[]::new);

        int deleteRecords =
                execute(connections, JdbcUtils.deletePropertiesStatement(removeKeys), args);
        if (deleteRecords > 0) {
            return true;
        }
        throw new IllegalStateException(
                String.format(
                        "Failed to delete: %d of %d succeeded", deleteRecords, removeKeys.size()));
    }

    public static void createDistributedLockTable(JdbcClientPool connections, Options options)
            throws SQLException, InterruptedException {
        DistributedLockDialectFactory.create(connections.getProtocol())
                .createTable(connections, options);
    }

    public static boolean acquire(
            JdbcClientPool connections, String lockId, long timeoutMillSeconds)
            throws SQLException, InterruptedException {
        JdbcDistributedLockDialect distributedLockDialect =
                DistributedLockDialectFactory.create(connections.getProtocol());
        // Check and clear expire lock.
        int affectedRows = distributedLockDialect.tryReleaseTimedOutLock(connections, lockId);
        if (affectedRows > 0) {
            LOG.debug("Successfully cleared " + affectedRows + " lock records");
        }
        return distributedLockDialect.lockAcquire(connections, lockId, timeoutMillSeconds);
    }

    public static void release(JdbcClientPool connections, String lockId)
            throws SQLException, InterruptedException {
        DistributedLockDialectFactory.create(connections.getProtocol())
                .releaseLock(connections, lockId);
    }

    private static String deletePropertiesStatement(Set<String> properties) {
        StringBuilder sqlStatement = new StringBuilder(JdbcUtils.DELETE_DATABASE_PROPERTIES_SQL);
        String values =
                String.join(",", Collections.nCopies(properties.size(), String.valueOf('?')));
        sqlStatement.append("(").append(values).append(")");

        return sqlStatement.toString();
    }

    /** Check if view exists. */
    public static boolean viewExists(
            JdbcClientPool connections, String storeKey, String databaseName, String viewName) {
        return exists(connections, JdbcUtils.GET_VIEW_SQL, storeKey, databaseName, viewName);
    }

    /** Get view schema JSON. */
    public static String getViewSchema(
            JdbcClientPool connections, String storeKey, String databaseName, String viewName)
            throws SQLException, InterruptedException {
        return connections.run(
                conn -> {
                    try (PreparedStatement sql = conn.prepareStatement(JdbcUtils.GET_VIEW_SQL)) {
                        sql.setString(1, storeKey);
                        sql.setString(2, databaseName);
                        sql.setString(3, viewName);
                        try (ResultSet rs = sql.executeQuery()) {
                            if (rs.next()) {
                                return rs.getString(VIEW_SCHEMA);
                            }
                        }
                        return null;
                    }
                });
    }

    /** Insert view. */
    public static void insertView(
            JdbcClientPool connections,
            String storeKey,
            String databaseName,
            String viewName,
            String viewSchemaJson) {
        int insertedRecords =
                execute(
                        err -> {
                            if (isUniqueConstraintViolation(err)) {
                                throw new JdbcViewConflictException(
                                        JdbcViewConflictKind.ALREADY_EXISTS,
                                        String.format(
                                                "View already exists: %s.%s",
                                                databaseName, viewName));
                            }
                        },
                        connections,
                        JdbcUtils.INSERT_VIEW_SQL,
                        storeKey,
                        databaseName,
                        viewName,
                        viewSchemaJson);

        if (insertedRecords != 1) {
            throw new RuntimeException(
                    String.format(
                            "Failed to insert view %s.%s: affected %d rows",
                            databaseName, viewName, insertedRecords));
        }
    }

    /** Update view. */
    public static void updateView(
            JdbcClientPool connections,
            String storeKey,
            String databaseName,
            String viewName,
            String viewSchemaJson) {
        int updatedRecords =
                execute(
                        connections,
                        JdbcUtils.UPDATE_VIEW_SQL,
                        viewSchemaJson,
                        storeKey,
                        databaseName,
                        viewName);

        if (updatedRecords == 0) {
            throw new JdbcViewConflictException(
                    JdbcViewConflictKind.NOT_EXISTS,
                    String.format("View does not exist: %s.%s", databaseName, viewName));
        } else if (updatedRecords != 1) {
            LOG.warn(
                    "Update operation affected {} rows: the view table's primary key assumption has been violated",
                    updatedRecords);
        }
    }

    /** Rename view. */
    public static void renameView(
            JdbcClientPool connections, String storeKey, Identifier fromView, Identifier toView) {
        int updatedRecords =
                execute(
                        err -> {
                            if (isUniqueConstraintViolation(err)) {
                                throw new JdbcViewConflictException(
                                        JdbcViewConflictKind.ALREADY_EXISTS,
                                        String.format("View already exists: %s", toView));
                            }
                        },
                        connections,
                        JdbcUtils.RENAME_VIEW_SQL,
                        toView.getDatabaseName(),
                        toView.getObjectName(),
                        storeKey,
                        fromView.getDatabaseName(),
                        fromView.getObjectName());

        if (updatedRecords == 1) {
            LOG.info("Renamed view from {}, to {}", fromView, toView);
        } else if (updatedRecords == 0) {
            throw new JdbcViewConflictException(
                    JdbcViewConflictKind.NOT_EXISTS,
                    String.format("View does not exist: %s", fromView));
        } else {
            LOG.warn(
                    "Rename operation affected {} rows: the view table's primary key assumption has been violated",
                    updatedRecords);
        }
    }

    @VisibleForTesting
    static boolean isUniqueConstraintViolation(SQLException err) {
        String message = err.getMessage();
        return err instanceof SQLIntegrityConstraintViolationException
                || UNIQUE_CONSTRAINT_VIOLATION_STATE.equals(err.getSQLState())
                || (message != null && message.contains("constraint failed"));
    }
}
