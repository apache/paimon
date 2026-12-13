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

import org.apache.paimon.PagedList;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.Public;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.consumer.ConsumerInfo;
import org.apache.paimon.function.Function;
import org.apache.paimon.function.FunctionChange;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceChange;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.resource.ResourceVersion;
import org.apache.paimon.rest.responses.GetTagResponse;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.Instant;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableSnapshot;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.utils.SnapshotNotExistException;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * This interface is responsible for reading and writing metadata such as database/table from a
 * paimon catalog.
 *
 * @see CatalogFactory
 * @since 0.4.0
 */
@Public
public interface Catalog extends AutoCloseable {

    // ======================= database methods ===============================

    /**
     * Get the names of all databases in this catalog.
     *
     * @return a list of the names of all databases
     */
    List<String> listDatabases();

    /**
     * Get paged list names of all databases in this catalog.
     *
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param databaseNamePattern A sql LIKE pattern (%) for database names. All databases will be
     *     returned * if not set or empty. Currently, only prefix matching is supported.
     * @return a list of the names of databases with provided page size in this catalog and next
     *     page token, or a list of the names of all databases if the catalog does not {@link
     *     #supportsListObjectsPaged()}.
     * @throws UnsupportedOperationException if and does not {@link #supportsListByPattern()} when
     *     databaseNamePattern is not null
     */
    PagedList<String> listDatabasesPaged(
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String databaseNamePattern);

    /**
     * Create a database, see {@link Catalog#createDatabase(String name, boolean ignoreIfExists, Map
     * properties)}.
     */
    default void createDatabase(String name, boolean ignoreIfExists)
            throws DatabaseAlreadyExistException {
        createDatabase(name, ignoreIfExists, Collections.emptyMap());
    }

    /**
     * Create a database with properties.
     *
     * @param name Name of the database to be created
     * @param ignoreIfExists Flag to specify behavior when a database with the given name already
     *     exists: if set to false, throw a DatabaseAlreadyExistException, if set to true, do
     *     nothing.
     * @param properties properties to be associated with the database
     * @throws DatabaseAlreadyExistException if the given database already exists and ignoreIfExists
     *     is false
     */
    void createDatabase(String name, boolean ignoreIfExists, Map<String, String> properties)
            throws DatabaseAlreadyExistException;

    /**
     * Return a {@link Database} identified by the given name.
     *
     * @param name Database name
     * @return The requested {@link Database}
     * @throws DatabaseNotExistException if the requested database does not exist
     */
    Database getDatabase(String name) throws DatabaseNotExistException;

    /**
     * Drop a database.
     *
     * @param name Name of the database to be dropped.
     * @param ignoreIfNotExists Flag to specify behavior when the database does not exist: if set to
     *     false, throw an exception, if set to true, do nothing.
     * @param cascade Flag to specify behavior when the database contains table or function: if set
     *     to true, delete all tables and functions in the database and then delete the database, if
     *     set to false, throw an exception.
     * @throws DatabaseNotEmptyException if the given database is not empty and isRestrict is true
     */
    void dropDatabase(String name, boolean ignoreIfNotExists, boolean cascade)
            throws DatabaseNotExistException, DatabaseNotEmptyException;

    /**
     * Alter a database.
     *
     * @param name Name of the database to alter.
     * @param changes the property changes
     * @param ignoreIfNotExists Flag to specify behavior when the database does not exist: if set to
     *     false, throw an exception, if set to true, do nothing.
     * @throws DatabaseNotExistException if the given database is not exist and ignoreIfNotExists is
     *     false
     */
    void alterDatabase(String name, List<PropertyChange> changes, boolean ignoreIfNotExists)
            throws DatabaseNotExistException;

    // ======================= table methods ===============================

    /**
     * Return a {@link Table} identified by the given {@link Identifier}.
     *
     * <p>System tables can be got by '$' splitter.
     *
     * <p>File-store tables load their definition without initializing the runtime store. Runtime
     * option validation happens when a read, scan, write, commit, or explicit store access first
     * initializes that store. Loading a table is not a runtime configuration check.
     *
     * @param identifier Path of the table
     * @return The requested table
     * @throws TableNotExistException if the target does not exist
     */
    Table getTable(Identifier identifier) throws TableNotExistException;

    /**
     * Return a {@link Table} identified by the given tableId.
     *
     * @param tableId Id of the table
     * @return The requested table
     * @throws TableIdNotExistException if the target does not exist
     */
    Table getTableById(String tableId) throws TableIdNotExistException;

    /**
     * Get names of all tables under this database. An empty list is returned if none exists.
     *
     * <p>NOTE: System tables will not be listed.
     *
     * @return a list of the names of all tables in this database
     * @throws DatabaseNotExistException if the database does not exist
     */
    List<String> listTables(String databaseName) throws DatabaseNotExistException;

    /**
     * Get paged list names of tables under this database. An empty list is returned if none exists.
     *
     * <p>NOTE: System tables will not be listed.
     *
     * @param databaseName Name of the database to list tables.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param tableNamePattern A sql LIKE pattern (%) for table names. All tables will be returned
     *     if not set or empty. Currently, only prefix matching is supported.
     * @return a list of the names of tables with provided page size in this database and next page
     *     token, or a list of the names of all tables in this database if the catalog does not
     *     {@link #supportsListObjectsPaged()}.
     * @throws DatabaseNotExistException if the database does not exist.
     * @throws UnsupportedOperationException if does not {@link #supportsListByPattern()}
     */
    PagedList<String> listTablesPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String tableNamePattern,
            @Nullable String tableType)
            throws DatabaseNotExistException;

    /**
     * Get paged list of table details under this database. An empty list is returned if none
     * exists.
     *
     * <p>NOTE: System tables will not be listed.
     *
     * @param databaseName Name of the database to list table details.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param tableNamePattern A sql LIKE pattern (%) for table names. All table details will be
     *     returned if not set or empty. Currently, only prefix matching is supported.
     * @param tableType Optional parameter to filter tables by table type. All table types will be
     *     returned if not set or empty.
     * @return a list of the table details with provided page size in this database and next page
     *     token, or a list of the details of all tables in this database if the catalog does not
     *     {@link #supportsListObjectsPaged()}.
     * @throws DatabaseNotExistException if the database does not exist
     * @throws UnsupportedOperationException if does not {@link #supportsListByPattern()}
     */
    PagedList<Table> listTableDetailsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String tableNamePattern,
            @Nullable String tableType)
            throws DatabaseNotExistException;

    /**
     * Get list of table details under this database. An empty list is returned if none exists.
     *
     * <p>NOTE: System tables will not be listed.
     *
     * @param databaseName Name of the database to list table details.
     * @return a list of the details of all tables in this database.
     * @throws DatabaseNotExistException if the database does not exist
     */
    List<Table> listTableDetails(String databaseName) throws DatabaseNotExistException;

    /**
     * Gets an array of tables for a catalog.
     *
     * <p>NOTE: System tables will not be listed.
     *
     * @param databaseNamePattern A sql LIKE pattern (%) for database names. All databases will be
     *     returned if not set or empty. Currently, only prefix matching is supported.
     * @param tableNamePattern A sql LIKE pattern (%) for table names. All tables will be returned
     *     if not set or empty. Currently, only prefix matching is supported.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @return a list of the tables with provided page size under this databaseNamePattern &
     *     tableNamePattern and next page token
     * @throws UnsupportedOperationException if does not {@link #supportsListObjectsPaged()} or does
     *     not {@link #supportsListByPattern()}.
     */
    default PagedList<Identifier> listTablesPagedGlobally(
            @Nullable String databaseNamePattern,
            @Nullable String tableNamePattern,
            @Nullable Integer maxResults,
            @Nullable String pageToken) {
        throw new UnsupportedOperationException(
                "Current Catalog does not support listTablesPagedGlobally");
    }

    /**
     * Drop a table.
     *
     * <p>NOTE: System tables can not be dropped.
     *
     * @param identifier Path of the table to be dropped
     * @param ignoreIfNotExists Flag to specify behavior when the table does not exist: if set to
     *     false, throw an exception, if set to true, do nothing.
     * @throws TableNotExistException if the table does not exist
     */
    void dropTable(Identifier identifier, boolean ignoreIfNotExists) throws TableNotExistException;

    /**
     * Create a new table.
     *
     * <p>NOTE: System tables can not be created.
     *
     * @param identifier path of the table to be created
     * @param schema the table definition
     * @param ignoreIfExists flag to specify behavior when a table already exists at the given path:
     *     if set to false, it throws a TableAlreadyExistException, if set to true, do nothing.
     * @throws TableAlreadyExistException if table already exists and ignoreIfExists is false
     * @throws DatabaseNotExistException if the database in identifier doesn't exist
     */
    void createTable(Identifier identifier, Schema schema, boolean ignoreIfExists)
            throws TableAlreadyExistException, DatabaseNotExistException;

    /**
     * Rename a table.
     *
     * <p>NOTE: If you use object storage, such as S3 or OSS, please use this syntax carefully,
     * because the renaming of object storage is not atomic, and only partial files may be moved in
     * case of failure.
     *
     * <p>NOTE: System tables can not be renamed.
     *
     * @param fromTable the name of the table which need to rename
     * @param toTable the new table
     * @param ignoreIfNotExists Flag to specify behavior when the table does not exist: if set to
     *     false, throw an exception, if set to true, do nothing.
     * @throws TableNotExistException if the fromTable does not exist
     * @throws TableAlreadyExistException if the toTable already exists
     */
    void renameTable(Identifier fromTable, Identifier toTable, boolean ignoreIfNotExists)
            throws TableNotExistException, TableAlreadyExistException;

    /**
     * Modify an existing table from {@link SchemaChange}s.
     *
     * <p>NOTE: System tables can not be altered.
     *
     * @param identifier path of the table to be modified
     * @param changes the schema changes
     * @param ignoreIfNotExists flag to specify behavior when the table does not exist: if set to
     *     false, throw an exception, if set to true, do nothing.
     * @throws TableNotExistException if the table does not exist
     */
    void alterTable(Identifier identifier, List<SchemaChange> changes, boolean ignoreIfNotExists)
            throws TableNotExistException, ColumnAlreadyExistException, ColumnNotExistException;

    /**
     * Invalidate cached table metadata for an {@link Identifier identifier}.
     *
     * <p>If the table is already loaded or cached, drop cached data. If the table does not exist or
     * is not cached, do nothing. Calling this method should not query remote services.
     *
     * @param identifier a table identifier
     */
    default void invalidateTable(Identifier identifier) {}

    /**
     * Modify an existing table from a {@link SchemaChange}.
     *
     * <p>NOTE: System tables can not be altered.
     *
     * @param identifier path of the table to be modified
     * @param change the schema change
     * @param ignoreIfNotExists flag to specify behavior when the table does not exist: if set to
     *     false, throw an exception, if set to true, do nothing.
     * @throws TableNotExistException if the table does not exist
     */
    default void alterTable(Identifier identifier, SchemaChange change, boolean ignoreIfNotExists)
            throws TableNotExistException, ColumnAlreadyExistException, ColumnNotExistException {
        alterTable(identifier, Collections.singletonList(change), ignoreIfNotExists);
    }

    /**
     * Replace an existing table with a new {@link Schema}.
     *
     * <p>For compatible FileStore tables, it truncates visible data and appends a new schema to the
     * schema chain, preserving old schemas and snapshots for time travel. Other table kinds may
     * fall back to drop-and-create behavior.
     *
     * @param identifier path of the table to be replaced
     * @param newSchema the new {@link Schema}
     * @param ignoreIfNotExists if true, do nothing when the table does not exist
     * @throws TableNotExistException if the table does not exist and {@code ignoreIfNotExists} is
     *     false
     */
    default void replaceTable(Identifier identifier, Schema newSchema, boolean ignoreIfNotExists)
            throws TableNotExistException {
        throw new UnsupportedOperationException(
                "Catalog " + getClass().getName() + " does not support replaceTable.");
    }

    // ======================= partition methods ===============================

    /**
     * Mark partitions done of the specify table. For non-existent partitions, partitions will be
     * created directly.
     *
     * @param identifier path of the table to mark done partitions
     * @param partitions partitions to be marked done
     * @throws TableNotExistException if the table does not exist
     */
    void markDonePartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException;

    /**
     * Get Partition of all partitions of the table.
     *
     * @param identifier path of the table to list partitions
     * @throws TableNotExistException if the table does not exist
     */
    List<Partition> listPartitions(Identifier identifier) throws TableNotExistException;

    /**
     * Get paged partition list of the table, the partition list will be returned in descending
     * order.
     *
     * @param identifier path of the table to list partitions
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param partitionNamePattern A sql LIKE pattern (%) for partition names. All partitions will
     *     be returned if not set or empty. Currently, only prefix matching is supported.
     * @return a list of the partitions with provided page size(@param maxResults) in this table and
     *     next page token, or a list of all partitions of the table if the catalog does not {@link
     *     #supportsListObjectsPaged()}.
     * @throws TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if does not {@link #supportsListByPattern()}
     */
    PagedList<Partition> listPartitionsPaged(
            Identifier identifier,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String partitionNamePattern)
            throws TableNotExistException;

    /**
     * Get a page of partitions using {@code predicate} as a best-effort filter.
     *
     * <p>The result may be a superset — an implementation must never exclude a partition it cannot
     * prove non-matching — so callers must evaluate {@code predicate} again. Continue pagination
     * while {@link PagedList#getNextPageToken()} is non-empty, even if a page has no elements.
     *
     * @param identifier path of the table
     * @param predicate partition predicate
     * @param maxResults maximum page size, or {@code null}/0 to use the catalog default
     * @param pageToken token returned by the previous page, or {@code null} for the first page
     * @param partitionNamePattern optional SQL LIKE prefix pattern (%) for partition names,
     *     conjunctive with {@code predicate}
     * @return a page of candidate partitions
     * @throws TableNotExistException if the table does not exist
     */
    default PagedList<Partition> listPartitionsByFilterPaged(
            Identifier identifier,
            Predicate predicate,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String partitionNamePattern)
            throws TableNotExistException {
        return listPartitionsPaged(identifier, maxResults, pageToken, partitionNamePattern);
    }

    /**
     * Get Partition list by partition names of the table.
     *
     * @param identifier path of the table to list partitions
     * @param partitions partition names to be queried
     * @return a list of the partitions matching the given partition names
     * @throws IllegalArgumentException if the number of partition specs exceeds 1000
     * @throws TableNotExistException if the table does not exist
     */
    List<Partition> listPartitionsByNames(
            Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException;

    // ======================= view methods ===============================

    /**
     * Return a {@link View} identified by the given {@link Identifier}.
     *
     * @param identifier Path of the view
     * @return The requested view
     * @throws ViewNotExistException if the target does not exist
     */
    default View getView(Identifier identifier) throws ViewNotExistException {
        throw new ViewNotExistException(identifier);
    }

    /**
     * Drop a view.
     *
     * @param identifier Path of the view to be dropped
     * @param ignoreIfNotExists Flag to specify behavior when the view does not exist: if set to
     *     false, throw an exception, if set to true, do nothing.
     * @throws ViewNotExistException if the view does not exist
     */
    default void dropView(Identifier identifier, boolean ignoreIfNotExists)
            throws ViewNotExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Create a new view.
     *
     * @param identifier path of the view to be created
     * @param view the view definition
     * @param ignoreIfExists flag to specify behavior when a view already exists at the given path:
     *     if set to false, it throws a ViewAlreadyExistException, if set to true, do nothing.
     * @throws ViewAlreadyExistException if view already exists and ignoreIfExists is false
     * @throws DatabaseNotExistException if the database in identifier doesn't exist
     */
    default void createView(Identifier identifier, View view, boolean ignoreIfExists)
            throws ViewAlreadyExistException, DatabaseNotExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Get names of all views under this database. An empty list is returned if none exists.
     *
     * @return a list of the names of all views in this database
     * @throws DatabaseNotExistException if the database does not exist
     */
    default List<String> listViews(String databaseName) throws DatabaseNotExistException {
        return Collections.emptyList();
    }

    /**
     * Get paged list names of views under this database. An empty list is returned if none view
     * exists.
     *
     * @param databaseName Name of the database to list views.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param viewNamePattern A sql LIKE pattern (%) for view names. All views will be returned if
     *     not set or empty. Whether full LIKE semantics or only prefix matching is supported is
     *     catalog-specific; the default implementation ignores the pattern.
     * @return a list of the names of views with provided page size in this database and next page
     *     token, or a list of the names of all views in this database if the catalog does not
     *     {@link #supportsListObjectsPaged()}.
     * @throws DatabaseNotExistException if the database does not exist
     * @throws UnsupportedOperationException if it does not {@link #supportsListByPattern()}
     */
    default PagedList<String> listViewsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String viewNamePattern)
            throws DatabaseNotExistException {
        return new PagedList<>(listViews(databaseName), null);
    }

    /**
     * Get paged list view details under this database. An empty list is returned if none view
     * exists.
     *
     * @param databaseName Name of the database to list views.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param viewNamePattern A sql LIKE pattern (%) for view names. All view details will be
     *     returned if not set or empty. Whether full LIKE semantics or only prefix matching is
     *     supported is catalog-specific; the default implementation ignores the pattern.
     * @return a list of the view details with provided page size (@param maxResults) in this
     *     database and next page token, or a list of the details of all views in this database if
     *     the catalog does not {@link #supportsListObjectsPaged()}.
     * @throws DatabaseNotExistException if the database does not exist
     * @throws UnsupportedOperationException if it does not {@link #supportsListByPattern()}
     */
    default PagedList<View> listViewDetailsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String viewNamePattern)
            throws DatabaseNotExistException {
        return new PagedList<>(Collections.emptyList(), null);
    }

    /**
     * Gets an array of views for a catalog.
     *
     * @param databaseNamePattern A sql LIKE pattern (%) for database names. All databases will be
     *     returned if not set or empty. Currently, only prefix matching is supported.
     * @param viewNamePattern A sql LIKE pattern (%) for view names. All views will be returned if
     *     not set or empty. Currently, only prefix matching is supported.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @return a list of the views with provided page size under this databaseNamePattern &
     *     viewNamePattern and next page token
     * @throws UnsupportedOperationException if it does not {@link #supportsListObjectsPaged()} or
     *     does not {@link #supportsListByPattern()}}.
     */
    default PagedList<Identifier> listViewsPagedGlobally(
            @Nullable String databaseNamePattern,
            @Nullable String viewNamePattern,
            @Nullable Integer maxResults,
            @Nullable String pageToken) {
        throw new UnsupportedOperationException(
                "Current Catalog does not support listViewsPagedGlobally");
    }

    /**
     * Rename a view.
     *
     * @param fromView identifier of the view to rename
     * @param toView new view identifier
     * @throws ViewNotExistException if the fromView does not exist
     * @throws ViewAlreadyExistException if the toView already exists
     */
    default void renameView(Identifier fromView, Identifier toView, boolean ignoreIfNotExists)
            throws ViewNotExistException, ViewAlreadyExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Alter a view.
     *
     * @param view identifier of the view to alter
     * @param viewChanges - changes of view
     * @param ignoreIfNotExists Flag to specify behavior when the view does not exist
     * @throws ViewNotExistException if the view does not exist
     * @throws DialectAlreadyExistException if the dialect already exists
     * @throws DialectNotExistException if the dialect not exists
     */
    default void alterView(Identifier view, List<ViewChange> viewChanges, boolean ignoreIfNotExists)
            throws ViewNotExistException, DialectAlreadyExistException, DialectNotExistException {
        throw new UnsupportedOperationException();
    }

    // ======================= repair methods ===============================

    /**
     * Repair the entire Catalog, repair the metadata in the metastore consistent with the metadata
     * in the filesystem, register missing tables in the metastore.
     */
    default void repairCatalog() {
        throw new UnsupportedOperationException();
    }

    /**
     * Repair the entire database, repair the metadata in the metastore consistent with the metadata
     * in the filesystem, register missing tables in the metastore.
     */
    default void repairDatabase(String databaseName) {
        throw new UnsupportedOperationException();
    }

    /**
     * Repair the table, repair the metadata in the metastore consistent with the metadata in the
     * filesystem.
     */
    default void repairTable(Identifier identifier) throws TableNotExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Register a paimon table to the catalog if it does not exist. It is an asynchronous operation
     *
     * @param identifier a table identifier
     * @param path the path of the table
     * @throws TableAlreadyExistException if the table already exists in the catalog.
     */
    default void registerTable(Identifier identifier, String path)
            throws TableAlreadyExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Whether this catalog supports list objects paged. If not, corresponding methods will fall
     * back to listing all objects. For example, {@link #listTablesPaged(String, Integer, String,
     * String, String)} would fall back to {@link #listTables(String)}.
     *
     * <ul>
     *   <li>{@link #listDatabasesPaged(Integer, String, String)}.
     *   <li>{@link #listTablesPaged(String, Integer, String, String, String)}.
     *   <li>{@link #listTableDetailsPaged(String, Integer, String, String, String)}.
     *   <li>{@link #listViewsPaged(String, Integer, String, String)}.
     *   <li>{@link #listViewDetailsPaged(String, Integer, String, String)}.
     *   <li>{@link #listPartitionsPaged(Identifier, Integer, String, String)}.
     * </ul>
     */
    boolean supportsListObjectsPaged();

    /**
     * Whether this catalog supports name pattern filter when list objects paged. If not,
     * corresponding methods will throw exception if name pattern provided. This flag is a
     * catalog-wide default consulted by the base implementations; a specific list method may still
     * honor a pattern by overriding the method directly (in which case it need not rely on this
     * flag).
     *
     * <ul>
     *   <li>{@link #listDatabasesPaged(Integer, String, String)}.
     *   <li>{@link #listTablesPaged(String, Integer, String, String, String)}.
     *   <li>{@link #listTableDetailsPaged(String, Integer, String, String, String)}.
     *   <li>{@link #listViewsPaged(String, Integer, String, String)}.
     *   <li>{@link #listViewDetailsPaged(String, Integer, String, String)}.
     *   <li>{@link #listPartitionsPaged(Identifier, Integer, String, String)}.
     * </ul>
     */
    default boolean supportsListByPattern() {
        return false;
    }

    default boolean supportsListTableByType() {
        return false;
    }

    // ==================== Version management methods ==========================

    /**
     * Whether this catalog supports version management for tables. If not, corresponding methods
     * will throw an {@link UnsupportedOperationException}, affect the following methods:
     *
     * <ul>
     *   <li>{@link #commitSnapshot(Identifier, String, String, Snapshot, List)}.
     *   <li>{@link #loadSnapshot(Identifier)}.
     *   <li>{@link #rollbackTo(Identifier, String, Instant, Long)}.
     *   <li>{@link #createBranch(Identifier, String, String)}.
     *   <li>{@link #dropBranch(Identifier, String)}.
     *   <li>{@link #renameBranch(Identifier, String, String)}.
     *   <li>{@link #listBranches(Identifier)}.
     *   <li>{@link #getTag(Identifier, String)}.
     *   <li>{@link #createTag(Identifier, String, Long, String, boolean)}.
     *   <li>{@link #listTagsPaged(Identifier, Integer, String, String)}.
     *   <li>{@link #deleteTag(Identifier, String)}.
     * </ul>
     */
    boolean supportsVersionManagement();

    /**
     * Commit the {@link Snapshot} for table identified by the given {@link Identifier}.
     *
     * @param identifier Path of the table
     * @param tableUuid Uuid of the table to avoid wrong commit
     * @param baseSnapshotUuid Uuid of the snapshot on which the commit is based
     * @param snapshot Snapshot to be committed
     * @param statistics statistics information of this change
     * @return Success or not
     * @throws Catalog.TableNotExistException if the target does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    boolean commitSnapshot(
            Identifier identifier,
            @Nullable String tableUuid,
            @Nullable String baseSnapshotUuid,
            Snapshot snapshot,
            List<PartitionStatistics> statistics)
            throws Catalog.TableNotExistException;

    /**
     * Return the snapshot of table identified by the given {@link Identifier}.
     *
     * @param identifier Path of the table
     * @return The requested snapshot of the table
     * @throws Catalog.TableNotExistException if the target does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    Optional<TableSnapshot> loadSnapshot(Identifier identifier)
            throws Catalog.TableNotExistException;

    /**
     * Return the snapshot of table for given version. Version parsing order is:
     *
     * <ul>
     *   <li>1. If it is 'EARLIEST', get the earliest snapshot.
     *   <li>2. If it is 'LATEST', get the latest snapshot.
     *   <li>3. If it is a number, get snapshot by snapshot id.
     *   <li>4. Else try to get snapshot from Tag name.
     * </ul>
     *
     * @param identifier Path of the table
     * @param version version to snapshot
     * @return The requested snapshot
     * @throws Catalog.TableNotExistException if the target does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    Optional<Snapshot> loadSnapshot(Identifier identifier, String version)
            throws Catalog.TableNotExistException;

    /**
     * Get paged snapshot list of the table, the snapshot list will be returned in descending order.
     *
     * @param identifier path of the table to list partitions
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @return a list of the snapshots with provided page size(@param maxResults) in this table and
     *     next page token, or a list of all snapshots of the table if the catalog does not {@link
     *     #supportsListObjectsPaged()}.
     * @throws TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    PagedList<Snapshot> listSnapshotsPaged(
            Identifier identifier, @Nullable Integer maxResults, @Nullable String pageToken)
            throws TableNotExistException;

    /**
     * Get paged consumers list of the table.
     *
     * @param identifier path of the table to list consumers
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @return a list of the consumers with provided page size(@param maxResults) in this table and
     *     next page token. Each consumer is represented as a Map.Entry where the key is the
     *     consumer id and the value is the next snapshot id.
     * @throws TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    default PagedList<ConsumerInfo> listConsumersPaged(
            Identifier identifier, @Nullable Integer maxResults, @Nullable String pageToken)
            throws TableNotExistException {
        throw new UnsupportedOperationException("This catalog does not support list consumers");
    }

    /**
     * Reset consumer for table.
     *
     * @param identifier path of the table
     * @param consumerId consumer id
     * @param nextSnapshotId next snapshot id. If null, the consumer will be deleted.
     * @throws TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    default void resetConsumer(
            Identifier identifier, String consumerId, @Nullable Long nextSnapshotId)
            throws TableNotExistException {
        throw new UnsupportedOperationException("This catalog does not support reset consumer");
    }

    /**
     * Rollback table by the given {@link Identifier} and instant.
     *
     * @param identifier path of the table
     * @param tableUuid expected table incarnation, or null when its UUID is unavailable
     * @param instant like snapshotId or tagName
     * @param fromSnapshot snapshot from, success only occurs when the latest snapshot is this
     *     snapshot
     * @throws Catalog.TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    void rollbackTo(
            Identifier identifier,
            @Nullable String tableUuid,
            Instant instant,
            @Nullable Long fromSnapshot)
            throws Catalog.TableNotExistException;

    /**
     * Rollback table schema to a specific schema version. All schema versions greater than the
     * target will be deleted. This operation will fail if any snapshot, tag, or changelog
     * references a schema version greater than the target.
     *
     * @param identifier path of the table
     * @param schemaId the target schema version to rollback to
     * @throws Catalog.TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    default void rollbackSchema(Identifier identifier, long schemaId)
            throws Catalog.TableNotExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Return the schema of a table for the given version. The version can be {@code EARLIEST},
     * {@code LATEST}, or a schema ID.
     *
     * @param identifier path of the table
     * @param version version of the schema
     * @return the requested schema
     * @throws TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not support loading schemas
     */
    default Optional<TableSchema> loadSchema(Identifier identifier, String version)
            throws TableNotExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Get a paged schema list of a table in descending schema ID order.
     *
     * @param identifier path of the table
     * @param maxResults maximum number of results, or {@code null} for the server default
     * @param pageToken token from the previous response, or {@code null} for the first page
     * @return schemas and the token for the next page
     * @throws TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not support listing schemas
     */
    default PagedList<TableSchema> listSchemasPaged(
            Identifier identifier, @Nullable Integer maxResults, @Nullable String pageToken)
            throws TableNotExistException {
        throw new UnsupportedOperationException();
    }

    /**
     * Create a new branch for this table. By default, an empty branch will be created using the
     * latest schema. If you provide {@code #fromTag}, a branch will be created from the tag and the
     * data files will be inherited from it.
     *
     * @param identifier path of the table, cannot be system or branch name.
     * @param branch the branch name
     * @param fromTag from the tag
     * @throws TableNotExistException if the table in identifier doesn't exist
     * @throws BranchAlreadyExistException if the branch already exists
     * @throws TagNotExistException if the tag doesn't exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    void createBranch(Identifier identifier, String branch, @Nullable String fromTag)
            throws TableNotExistException, BranchAlreadyExistException, TagNotExistException;

    /**
     * Create a branch for this table with option to ignore if the branch already exists.
     *
     * @param identifier path of the table, cannot be system or branch name.
     * @param branch the branch name
     * @param fromTag from the tag
     * @param ignoreIfExists if true, do nothing when branch already exists
     * @throws TableNotExistException if the table in identifier doesn't exist
     * @throws BranchAlreadyExistException if the branch already exists and ignoreIfExists is false
     * @throws TagNotExistException if the tag doesn't exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    default void createBranch(
            Identifier identifier, String branch, @Nullable String fromTag, boolean ignoreIfExists)
            throws TableNotExistException, BranchAlreadyExistException, TagNotExistException {
        if (ignoreIfExists && listBranches(identifier).contains(branch)) {
            return;
        }
        createBranch(identifier, branch, fromTag);
    }

    /**
     * Drop the branch for this table.
     *
     * @param identifier path of the table, cannot be system or branch name.
     * @param branch the branch name
     * @throws BranchNotExistException if the branch doesn't exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    void dropBranch(Identifier identifier, String branch) throws BranchNotExistException;

    /**
     * Rename a branch for this table.
     *
     * @param identifier path of the table, cannot be system or branch name.
     * @param fromBranch the source branch name
     * @param toBranch the target branch name
     * @throws BranchNotExistException if the source branch doesn't exist
     * @throws BranchAlreadyExistException if the target branch already exists
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    void renameBranch(Identifier identifier, String fromBranch, String toBranch)
            throws BranchNotExistException, BranchAlreadyExistException;

    /**
     * Fast-forward a branch to main branch.
     *
     * @param identifier path of the table, cannot be system or branch name.
     * @param branch the branch name
     * @throws BranchNotExistException if the branch doesn't exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    void fastForward(Identifier identifier, String branch) throws BranchNotExistException;

    /**
     * List all branches of the table.
     *
     * @param identifier path of the table, cannot be system or branch name.
     * @throws TableNotExistException if the table in identifier doesn't exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    List<String> listBranches(Identifier identifier) throws TableNotExistException;

    /**
     * Get tag for table.
     *
     * @param identifier path of the table, cannot be system name.
     * @param tagName tag name
     * @return {@link GetTagResponse} containing tag information
     * @throws TableNotExistException if the table does not exist
     * @throws TagNotExistException if the tag does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    GetTagResponse getTag(Identifier identifier, String tagName)
            throws TableNotExistException, TagNotExistException;

    /**
     * Create tag for table.
     *
     * @param identifier path of the table, cannot be system name.
     * @param tagName tag name
     * @param snapshotId optional snapshot id, if not provided uses latest snapshot
     * @param timeRetained optional time retained as string (e.g., "1d", "12h", "30m")
     * @param ignoreIfExists if true, ignore if tag already exists
     * @throws TableNotExistException if the table does not exist
     * @throws SnapshotNotExistException if the snapshot does not exist
     * @throws TagAlreadyExistException if the tag already exists and ignoreIfExists is false
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    void createTag(
            Identifier identifier,
            String tagName,
            @Nullable Long snapshotId,
            @Nullable String timeRetained,
            boolean ignoreIfExists)
            throws TableNotExistException, SnapshotNotExistException, TagAlreadyExistException;

    /**
     * Get paged list names of tags under this table. An empty list is returned if none tag exists.
     *
     * @param identifier path of the table, cannot be system name.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param tagNamePrefix A prefix for tag names. All tags will be returned if not set or empty.
     * @return a list of the names of tags with provided page size in this table and next page
     *     token, or a list of the names of all tags in this table if the catalog does not {@link
     *     #supportsListObjectsPaged()}.
     * @throws TableNotExistException if the table does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()} or it does not {@link #supportsListByPattern()}
     */
    PagedList<String> listTagsPaged(
            Identifier identifier,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String tagNamePrefix)
            throws TableNotExistException;

    /**
     * Delete tag for table.
     *
     * @param identifier path of the table, cannot be system name.
     * @param tagName tag name
     * @throws TableNotExistException if the table does not exist
     * @throws TagNotExistException if the tag does not exist
     * @throws UnsupportedOperationException if the catalog does not {@link
     *     #supportsVersionManagement()}
     */
    void deleteTag(Identifier identifier, String tagName)
            throws TableNotExistException, TagNotExistException;

    // ==================== Partition Modifications ==========================

    /**
     * Whether committing a table through this catalog maintains that table's partitions in the
     * catalog.
     *
     * <p>What this gates is the handler a table is given: {@link
     * CatalogEnvironment#partitionModification()} is null for a catalog that says false, so the
     * commits of a table loaded from it register, alter and drop nothing. It does not disable the
     * methods themselves, which is how a Format Table with catalog-managed partitions registers
     * what a commit wrote even though its catalog reports false here:
     *
     * <ul>
     *   <li>{@link #createPartitions(Identifier, List)}.
     *   <li>{@link #alterPartitions(Identifier, List)}.
     *   <li>{@link #dropPartitions(Identifier, List)}.
     * </ul>
     *
     * <p>A catalog that keeps no partitions of its own inherits defaults that match: creating and
     * altering do nothing, and dropping is exactly {@link BatchTableCommit#truncatePartitions}.
     */
    boolean supportsPartitionModification();

    /**
     * Create partitions of the specify table. Ignore existing partitions.
     *
     * @param identifier path of the table to create partitions
     * @param partitions partitions to be created
     * @throws TableNotExistException if the table does not exist
     */
    default void createPartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {}

    /**
     * Create partitions atomically unless existing entries are ignored, with optional statistics
     * and position-aligned options.
     *
     * <p>For an existing partition, omitting {@code path} keeps its location, and naming the
     * partition's own default directory returns it there without deleting data, which needs
     * replacement statistics for that partition. Additive statistics are rejected for a Format
     * Table partition that already has a custom location. Each call is atomic on its own.
     */
    default void createPartitions(
            Identifier identifier,
            List<Map<String, String>> partitions,
            boolean ignoreIfExists,
            @Nullable List<PartitionStatistics> statistics,
            boolean replaceStatistics,
            @Nullable List<Map<String, String>> partitionOptions)
            throws TableNotExistException {
        if (partitionOptions != null) {
            if (partitionOptions.size() != partitions.size() || partitionOptions.contains(null)) {
                throw new IllegalArgumentException(
                        "Partition options must contain one non-null map per partition.");
            }
            if (partitionOptions.stream().anyMatch(options -> !options.isEmpty())) {
                throw new UnsupportedOperationException(
                        String.format(
                                "Catalog %s does not support partition options.",
                                getClass().getName()));
            }
        }
        if (!ignoreIfExists) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Catalog %s does not support createPartitions without ignoreIfExists.",
                            getClass().getName()));
        }
        createPartitions(identifier, partitions);
    }

    /**
     * Drop partitions of the specify table. Ignore non-existent partitions.
     *
     * @param identifier path of the table to drop partitions
     * @param partitions partitions to be deleted
     * @throws TableNotExistException if the table does not exist
     */
    default void dropPartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        Table table = getTable(identifier);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.truncatePartitions(partitions);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Alter partitions of the specify table. For non-existent partitions, partitions will be
     * created directly.
     *
     * @param identifier path of the table to alter partitions
     * @param partitions partitions to be altered
     * @throws TableNotExistException if the table does not exist
     */
    default void alterPartitions(Identifier identifier, List<PartitionStatistics> partitions)
            throws TableNotExistException {}

    // ======================= Model methods ===============================

    /** List model metadata in a database. */
    default List<Model> listModels(String databaseName) throws DatabaseNotExistException {
        throw new UnsupportedOperationException("Current Catalog does not support models");
    }

    /** Get model metadata by identifier. */
    default Model getModel(Identifier identifier)
            throws ModelNotExistException, DatabaseNotExistException {
        throw new UnsupportedOperationException("Current Catalog does not support models");
    }

    /**
     * Create model metadata.
     *
     * @param identifier path of the model to create
     * @param model model metadata
     * @param ignoreIfExists whether to return existing metadata when the model already exists
     */
    default Model createModel(Identifier identifier, Model model, boolean ignoreIfExists)
            throws ModelAlreadyExistException, DatabaseNotExistException, ModelNotExistException {
        throw new UnsupportedOperationException("Current Catalog does not support models");
    }

    /** Drop model metadata. */
    default void dropModel(Identifier identifier, boolean ignoreIfNotExists)
            throws ModelNotExistException, DatabaseNotExistException {
        throw new UnsupportedOperationException("Current Catalog does not support models");
    }

    // ======================= Function methods ===============================

    /**
     * Get the names of all functions in this catalog.
     *
     * @return a list of the names of all functions
     * @throws DatabaseNotExistException if the database does not exist
     */
    List<String> listFunctions(String databaseName) throws DatabaseNotExistException;

    /**
     * Get paged list names of function under this database. An empty list is returned if none
     * function exists.
     *
     * @param databaseName Name of the database to list function.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param functionNamePattern A sql LIKE pattern (%) for function names. All function will be
     *     returned if not set or empty. Currently, only prefix matching is supported.
     * @return a list of the names of function with provided page size in this database and next
     *     page token, or a list of the names of all function in this database if the catalog does
     *     not {@link #supportsListObjectsPaged()}.
     * @throws DatabaseNotExistException if the database does not exist
     * @throws UnsupportedOperationException if it does not {@link #supportsListByPattern()}
     */
    default PagedList<String> listFunctionsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String functionNamePattern)
            throws DatabaseNotExistException {
        return new PagedList<>(listFunctions(databaseName), null);
    }

    /**
     * Gets an array of function for a catalog.
     *
     * @param databaseNamePattern A sql LIKE pattern (%) for database names. All databases will be
     *     returned if not set or empty. Currently, only prefix matching is supported.
     * @param functionNamePattern A sql LIKE pattern (%) for function names. All functions will be
     *     returned if not set or empty. Currently, only prefix matching is supported.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @return a list of the function identifier with provided page size under this
     *     databaseNamePattern & functionNamePattern and next page token
     * @throws UnsupportedOperationException if it does not {@link #supportsListObjectsPaged()} or
     *     does not {@link #supportsListByPattern()}}.
     */
    default PagedList<Identifier> listFunctionsPagedGlobally(
            @Nullable String databaseNamePattern,
            @Nullable String functionNamePattern,
            @Nullable Integer maxResults,
            @Nullable String pageToken) {
        throw new UnsupportedOperationException(
                "Current Catalog does not support listFunctionsPagedGlobally");
    }

    /**
     * Get paged list function details under this database. An empty list is returned if none
     * function exists.
     *
     * @param databaseName Name of the database to list function detail.
     * @param maxResults Optional parameter indicating the maximum number of results to include in
     *     the result. If maxResults is not specified or set to 0, will return the default number of
     *     max results.
     * @param pageToken Optional parameter indicating the next page token allows list to be start
     *     from a specific point.
     * @param functionNamePattern A sql LIKE pattern (%) for function names. All function details
     *     will be returned if not set or empty. Currently, only prefix matching is supported.
     * @return a list of the function detail with provided page size (@param maxResults) in this
     *     database and next page token, or a list of the details of all functions in this database
     *     if the catalog does not {@link #supportsListObjectsPaged()}.
     * @throws DatabaseNotExistException if the database does not exist
     * @throws UnsupportedOperationException if it does not {@link #supportsListByPattern()}
     */
    default PagedList<Function> listFunctionDetailsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String functionNamePattern)
            throws DatabaseNotExistException {
        return new PagedList<>(Collections.emptyList(), null);
    }

    /**
     * Get function by name.
     *
     * @param identifier Path of the function to get
     * @return The requested function
     * @throws FunctionNotExistException if the function does not exist
     */
    Function getFunction(Identifier identifier) throws FunctionNotExistException;

    /**
     * Create a new function.
     *
     * <p>NOTE: System functions can not be created.
     *
     * @param identifier path of the function to be created
     * @param function the function definition
     * @param ignoreIfExists flag to specify behavior when a function already exists at the given
     *     path: if set to false, it throws a FunctionAlreadyExistException, if set to true, do
     *     nothing.
     * @throws FunctionAlreadyExistException if function already exists and ignoreIfExists is false
     * @throws DatabaseNotExistException if the database in identifier doesn't exist
     */
    void createFunction(Identifier identifier, Function function, boolean ignoreIfExists)
            throws FunctionAlreadyExistException, DatabaseNotExistException;

    /**
     * Drop function.
     *
     * @param identifier path of the function to be created
     * @param ignoreIfNotExists Flag to specify behavior when the function does not exist
     * @throws FunctionNotExistException if the function doesn't exist
     */
    void dropFunction(Identifier identifier, boolean ignoreIfNotExists)
            throws FunctionNotExistException;

    /**
     * Alter function.
     *
     * @param identifier path of the function to be created
     * @param changes the function changes
     * @param ignoreIfNotExists Flag to specify behavior when the function does not exist
     * @throws FunctionNotExistException if the function doesn't exist
     */
    void alterFunction(
            Identifier identifier, List<FunctionChange> changes, boolean ignoreIfNotExists)
            throws FunctionNotExistException, DefinitionAlreadyExistException,
                    DefinitionNotExistException;

    // ==================== Resources ==========================

    /**
     * Get the names of all resources in a database.
     *
     * @param databaseName the database name
     * @return a list of the names of all resources
     * @throws DatabaseNotExistException if the database does not exist
     */
    default List<String> listResources(String databaseName) throws DatabaseNotExistException {
        throw new UnsupportedOperationException(
                "Resource management is not supported by this catalog");
    }

    /**
     * Get paged list names of resources under this database.
     *
     * @param databaseName Name of the database to list resources.
     * @param maxResults Optional parameter indicating the maximum number of results.
     * @param pageToken Optional parameter indicating the next page token.
     * @param resourceNamePattern A sql LIKE pattern (%) for resource names.
     * @return a list of the names of resources with provided page size and next page token.
     * @throws DatabaseNotExistException if the database does not exist
     */
    default PagedList<String> listResourcesPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String resourceNamePattern)
            throws DatabaseNotExistException {
        return new PagedList<>(listResources(databaseName), null);
    }

    /**
     * Gets an array of resource identifiers for a catalog.
     *
     * @param databaseNamePattern A sql LIKE pattern (%) for database names.
     * @param resourceNamePattern A sql LIKE pattern (%) for resource names.
     * @param maxResults Optional parameter indicating the maximum number of results.
     * @param pageToken Optional parameter indicating the next page token.
     * @return a list of the resource identifiers with provided page size and next page token.
     */
    default PagedList<Identifier> listResourcesPagedGlobally(
            @Nullable String databaseNamePattern,
            @Nullable String resourceNamePattern,
            @Nullable Integer maxResults,
            @Nullable String pageToken) {
        throw new UnsupportedOperationException(
                "Current Catalog does not support listResourcesPagedGlobally");
    }

    /**
     * Get paged list resource details under this database.
     *
     * <p>For compatibility, the default implementation returns an empty page even for catalogs
     * without Resource support. This exception for details enumeration does not imply support for
     * other Resource operations.
     *
     * @param databaseName Name of the database to list resource details.
     * @param maxResults Optional parameter indicating the maximum number of results.
     * @param pageToken Optional parameter indicating the next page token.
     * @param resourceNamePattern A sql LIKE pattern (%) for resource names.
     * @return a list of the resource details with provided page size and next page token.
     * @throws DatabaseNotExistException if the database does not exist
     */
    default PagedList<Resource> listResourceDetailsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String resourceNamePattern)
            throws DatabaseNotExistException {
        return new PagedList<>(Collections.emptyList(), null);
    }

    /**
     * Get resource by identifier.
     *
     * @param identifier path of the resource to get
     * @return the requested resource
     * @throws ResourceNotExistException if the resource does not exist
     */
    default Resource getResource(Identifier identifier) throws ResourceNotExistException {
        throw new UnsupportedOperationException(
                "Resource management is not supported by this catalog");
    }

    /**
     * Creates a logical resource without a file or version. Register its first file, and subsequent
     * versions, using {@link #createResourceVersion(Identifier, ResourceFileSpec, String)}.
     *
     * @param identifier path of the resource to be created
     * @param resourceType the logical resource type
     * @param comment optional logical resource comment
     * @param ignoreIfExists whether to skip an existing logical resource without changing its
     *     versions, including when it has no versions
     * @throws ResourceAlreadyExistException if resource already exists and ignoreIfExists is false
     * @throws DatabaseNotExistException if the database in identifier doesn't exist
     */
    default void createResource(
            Identifier identifier,
            ResourceType resourceType,
            @Nullable String comment,
            boolean ignoreIfExists)
            throws ResourceAlreadyExistException, DatabaseNotExistException {
        throw new UnsupportedOperationException(
                "Resource management is not supported by this catalog");
    }

    /**
     * Drop resource.
     *
     * @param identifier path of the resource to be dropped
     * @param ignoreIfNotExists Flag to specify behavior when the resource does not exist
     * @throws ResourceNotExistException if the resource doesn't exist
     */
    default void dropResource(Identifier identifier, boolean ignoreIfNotExists)
            throws ResourceNotExistException {
        throw new UnsupportedOperationException(
                "Resource management is not supported by this catalog");
    }

    /**
     * Alter a resource.
     *
     * @param identifier path of the resource to be altered
     * @param changes the changes to apply to the resource
     * @param ignoreIfNotExists flag to specify behavior when the resource does not exist
     * @throws ResourceNotExistException if the resource doesn't exist and ignoreIfNotExists is
     *     false
     */
    default void alterResource(
            Identifier identifier, List<ResourceChange> changes, boolean ignoreIfNotExists)
            throws ResourceNotExistException {
        throw new UnsupportedOperationException(
                "Resource management is not supported by this catalog");
    }

    /** Registers an uploaded file as a new version; the server allocates the number. */
    default void createResourceVersion(
            Identifier identifier, ResourceFileSpec fileSpec, @Nullable String alias)
            throws ResourceNotExistException, ResourceVersionAlreadyExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    /** Gets one version; its Resource methods read the version's current file. */
    default ResourceVersion getResourceVersion(Identifier identifier, int version)
            throws ResourceNotExistException, ResourceVersionNotExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    default ResourceVersion getResourceVersionByAlias(Identifier identifier, String alias)
            throws ResourceNotExistException, ResourceVersionNotExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    default List<ResourceVersion> listResourceVersions(Identifier identifier)
            throws ResourceNotExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    default PagedList<ResourceVersion> listResourceVersionsPaged(
            Identifier identifier, @Nullable Integer maxResults, @Nullable String pageToken)
            throws ResourceNotExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    /** Replaces an existing version's file metadata. The caller performs all file operations. */
    default ResourceVersion updateResourceVersion(
            Identifier identifier, int version, ResourceFileSpec spec)
            throws ResourceNotExistException, ResourceVersionNotExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    /** Sets or replaces the alias of an existing version. */
    default void setResourceVersionAlias(Identifier identifier, int version, String alias)
            throws ResourceNotExistException, ResourceVersionNotExistException,
                    ResourceVersionAlreadyExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    /** Removes the alias without deleting the version or its file. */
    default void deleteResourceVersionAlias(Identifier identifier, String alias)
            throws ResourceNotExistException, ResourceVersionNotExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    /** Deletes version metadata only; file deletion belongs to the caller's storage integration. */
    default void deleteResourceVersion(Identifier identifier, int version)
            throws ResourceNotExistException, ResourceVersionNotExistException {
        throw new UnsupportedOperationException(
                "Current Catalog does not support resource versions");
    }

    // ==================== Table Auth ==========================

    /**
     * Auth table query select and get the filter for row level access control and column masking
     * rules.
     *
     * @param identifier path of the table to alter partitions
     * @param select selected fields, null if select all
     * @return additional filter for row level access control and column masking rules
     * @throws TableNotExistException if the table does not exist
     */
    TableQueryAuthResult authTableQuery(Identifier identifier, @Nullable List<String> select)
            throws TableNotExistException;

    // ========================== Locking ==============================

    /**
     * Create a lock bound to the table incarnation and exact writer identity.
     *
     * <p>The caller owns the returned lock and must close it. A lease may end when its snapshot is
     * published; each additional snapshot must use a new {@link Lock#runWithLock} scope. Catalogs
     * without configured locking return a no-op lock.
     *
     * @param identifier table and branch to lock
     * @param tableUuid table incarnation, required by catalogs that fence table recreation
     * @param commitUser exact logical writer identity for commits; null for catalog operations
     * @param tableOptions runtime table options controlling lock support
     */
    default Lock createLock(
            Identifier identifier,
            @Nullable String tableUuid,
            @Nullable String commitUser,
            Options tableOptions) {
        return Lock.empty();
    }

    // ==================== Catalog Information ==========================

    /** Catalog options for re-creating this catalog. */
    Map<String, String> options();

    /** Serializable loader to create catalog. */
    CatalogLoader catalogLoader();

    /** Return a boolean that indicates whether this catalog is case-sensitive. */
    boolean caseSensitive();

    // ======================= Constants ===============================

    // constants for sys database
    String SYSTEM_DATABASE_NAME = "sys";

    // constants for table and database
    String COMMENT_PROP = "comment";
    String OWNER_PROP = "owner";

    // constants for database
    String DEFAULT_DATABASE = "default";
    String DB_SUFFIX = ".db";
    String DB_LOCATION_PROP = "location";

    // constants for table
    String TABLE_DEFAULT_OPTION_PREFIX = "table-default.";
    String NUM_ROWS_PROP = "numRows";
    String NUM_FILES_PROP = "numFiles";
    String TOTAL_SIZE_PROP = "totalSize";
    String LAST_UPDATE_TIME_PROP = "lastUpdateTime";
    String TOTAL_BUCKETS = "totalBuckets";

    // ======================= Exceptions ===============================

    /** Exception for trying to drop on a database that is not empty. */
    class DatabaseNotEmptyException extends Exception {
        private static final String MSG = "Database %s is not empty.";

        private final String database;

        public DatabaseNotEmptyException(String database, Throwable cause) {
            super(String.format(MSG, database), cause);
            this.database = database;
        }

        public DatabaseNotEmptyException(String database) {
            this(database, null);
        }

        public String database() {
            return database;
        }
    }

    /** Exception for trying to create a database that already exists. */
    class DatabaseAlreadyExistException extends Exception {
        private static final String MSG = "Database %s already exists.";

        private final String database;

        public DatabaseAlreadyExistException(String database, Throwable cause) {
            super(String.format(MSG, database), cause);
            this.database = database;
        }

        public DatabaseAlreadyExistException(String database) {
            this(database, null);
        }

        public String database() {
            return database;
        }
    }

    /** Exception for trying to operate on a database that doesn't exist. */
    class DatabaseNotExistException extends Exception {
        private static final String MSG = "Database %s does not exist.";

        private final String database;

        public DatabaseNotExistException(String database, Throwable cause) {
            super(String.format(MSG, database), cause);
            this.database = database;
        }

        public DatabaseNotExistException(String database) {
            this(database, null);
        }

        public String database() {
            return database;
        }
    }

    /** Exception for trying to operate on a system database. */
    class ProcessSystemDatabaseException extends IllegalArgumentException {
        private static final String MSG = "Can't do operation on system database.";

        public ProcessSystemDatabaseException() {
            super(MSG);
        }
    }

    /** Exception for trying to operate on the database that doesn't have permission. */
    class DatabaseNoPermissionException extends RuntimeException {
        private static final String MSG = "Database %s has no permission. Cause by %s.";

        private final String database;

        public DatabaseNoPermissionException(String database, Throwable cause) {
            super(
                    String.format(
                            MSG,
                            database,
                            cause != null && cause.getMessage() != null ? cause.getMessage() : ""),
                    cause);
            this.database = database;
        }

        @VisibleForTesting
        public DatabaseNoPermissionException(String database) {
            this(database, null);
        }

        public String database() {
            return database;
        }
    }

    /** Exception for trying to create a table that already exists. */
    class TableAlreadyExistException extends Exception {

        private static final String MSG = "Table %s already exists.";

        private final Identifier identifier;

        public TableAlreadyExistException(Identifier identifier) {
            this(identifier, null);
        }

        public TableAlreadyExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier.getFullName()), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to operate on a table that doesn't exist. */
    class TableNotExistException extends Exception {

        private static final String MSG = "Table %s does not exist.";

        private final Identifier identifier;

        public TableNotExistException(Identifier identifier) {
            this(identifier, null);
        }

        public TableNotExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier.getFullName()), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to operate on a table by ID that doesn't exist. */
    class TableIdNotExistException extends Exception {

        private static final String MSG = "Table id %s does not exist.";

        private final String tableId;

        public TableIdNotExistException(String tableId, Throwable cause) {
            super(String.format(MSG, tableId), cause);
            this.tableId = tableId;
        }

        public String getTableId() {
            return tableId;
        }
    }

    /** Exception for trying to operate on the table that doesn't have permission. */
    class TableNoPermissionException extends RuntimeException {

        private static final String MSG = "Table %s has no permission. Cause by %s.";

        private final Identifier identifier;

        public TableNoPermissionException(Identifier identifier, Throwable cause) {
            super(
                    String.format(
                            MSG,
                            identifier.getFullName(),
                            cause != null && cause.getMessage() != null ? cause.getMessage() : ""),
                    cause);
            this.identifier = identifier;
        }

        @VisibleForTesting
        public TableNoPermissionException(Identifier identifier) {
            this(identifier, null);
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to operate on a table by ID that doesn't have permission. */
    class TableIdNoPermissionException extends RuntimeException {

        private static final String MSG = "Table id %s has no permission. Cause by %s.";

        private final String tableId;

        public TableIdNoPermissionException(String tableId, Throwable cause) {
            super(
                    String.format(
                            MSG,
                            tableId,
                            cause != null && cause.getMessage() != null ? cause.getMessage() : ""),
                    cause);
            this.tableId = tableId;
        }

        public String getTableId() {
            return tableId;
        }
    }

    /** Exception for trying to operate on the view that doesn't have permission. */
    class ViewNoPermissionException extends RuntimeException {

        private static final String MSG = "View %s has no permission. Caused by %s.";

        private final Identifier identifier;

        public ViewNoPermissionException(Identifier identifier, Throwable cause) {
            super(
                    String.format(
                            MSG,
                            identifier.getFullName(),
                            cause != null && cause.getMessage() != null ? cause.getMessage() : ""),
                    cause);
            this.identifier = identifier;
        }

        @VisibleForTesting
        public ViewNoPermissionException(Identifier identifier) {
            this(identifier, null);
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to alter a column that already exists. */
    class ColumnAlreadyExistException extends Exception {

        private static final String MSG = "Column %s already exists in the %s table.";

        private final Identifier identifier;
        private final String column;

        public ColumnAlreadyExistException(Identifier identifier, String column) {
            this(identifier, column, null);
        }

        public ColumnAlreadyExistException(Identifier identifier, String column, Throwable cause) {
            super(String.format(MSG, column, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.column = column;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String column() {
            return column;
        }
    }

    /** Exception for trying to operate on a column that doesn't exist. */
    class ColumnNotExistException extends Exception {

        private static final String MSG = "Column %s does not exist in the %s table.";

        private final Identifier identifier;
        private final String column;

        public ColumnNotExistException(Identifier identifier, String column) {
            this(identifier, column, null);
        }

        public ColumnNotExistException(Identifier identifier, String column, Throwable cause) {
            super(String.format(MSG, column, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.column = column;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String column() {
            return column;
        }
    }

    /** Exception for trying to create a view that already exists. */
    class ViewAlreadyExistException extends Exception {

        private static final String MSG = "View %s already exists.";

        private final Identifier identifier;

        public ViewAlreadyExistException(Identifier identifier) {
            this(identifier, null);
        }

        public ViewAlreadyExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier.getFullName()), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to operate on a view that doesn't exist. */
    class ViewNotExistException extends Exception {

        private static final String MSG = "View %s does not exist.";

        private final Identifier identifier;

        public ViewNotExistException(Identifier identifier) {
            this(identifier, null);
        }

        public ViewNotExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier.getFullName()), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to add a dialect that already exists. */
    class DialectAlreadyExistException extends Exception {

        private static final String MSG = "Dialect %s in view %s already exists.";

        private final Identifier identifier;
        private final String dialect;

        public DialectAlreadyExistException(Identifier identifier, String dialect) {
            this(identifier, dialect, null);
        }

        public DialectAlreadyExistException(
                Identifier identifier, String dialect, Throwable cause) {
            super(String.format(MSG, dialect, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.dialect = dialect;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String dialect() {
            return dialect;
        }
    }

    /** Exception for trying to create a branch that already exists. */
    class BranchAlreadyExistException extends Exception {

        private static final String MSG = "Branch %s in table %s already exists.";

        private final Identifier identifier;
        private final String branch;

        public BranchAlreadyExistException(Identifier identifier, String branch) {
            this(identifier, branch, null);
        }

        public BranchAlreadyExistException(Identifier identifier, String branch, Throwable cause) {
            super(String.format(MSG, branch, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.branch = branch;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String branch() {
            return branch;
        }
    }

    /** Exception for trying to operate on a branch that doesn't exist. */
    class BranchNotExistException extends Exception {

        private static final String MSG = "Branch %s in table %s doesn't exist.";

        private final Identifier identifier;
        private final String branch;

        public BranchNotExistException(Identifier identifier, String branch) {
            this(identifier, branch, null);
        }

        public BranchNotExistException(Identifier identifier, String branch, Throwable cause) {
            super(String.format(MSG, branch, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.branch = branch;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String branch() {
            return branch;
        }
    }

    /** Exception for trying to operate on a tag that doesn't exist. */
    class TagNotExistException extends Exception {

        private static final String MSG = "Tag %s in table %s doesn't exist.";

        private final Identifier identifier;
        private final String tag;

        public TagNotExistException(Identifier identifier, String tag) {
            this(identifier, tag, null);
        }

        public TagNotExistException(Identifier identifier, String tag, Throwable cause) {
            super(String.format(MSG, tag, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.tag = tag;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String tag() {
            return tag;
        }
    }

    /** Exception for trying to create a tag that already exists. */
    class TagAlreadyExistException extends Exception {

        private static final String MSG = "Tag %s in table %s already exists.";

        private final Identifier identifier;
        private final String tag;

        public TagAlreadyExistException(Identifier identifier, String tag) {
            this(identifier, tag, null);
        }

        public TagAlreadyExistException(Identifier identifier, String tag, Throwable cause) {
            super(String.format(MSG, tag, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.tag = tag;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String tag() {
            return tag;
        }
    }

    /** Exception for trying to update dialect that doesn't exist. */
    class DialectNotExistException extends Exception {

        private static final String MSG = "Dialect %s in view %s doesn't exist.";

        private final Identifier identifier;
        private final String dialect;

        public DialectNotExistException(Identifier identifier, String dialect) {
            this(identifier, dialect, null);
        }

        public DialectNotExistException(Identifier identifier, String dialect, Throwable cause) {
            super(String.format(MSG, dialect, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.dialect = dialect;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String dialect() {
            return dialect;
        }
    }

    /** Exception for trying to create a model that already exists. */
    class ModelAlreadyExistException extends Exception {

        private static final String MSG = "Model %s already exists.";

        private final Identifier identifier;

        public ModelAlreadyExistException(Identifier identifier) {
            this(identifier, null);
        }

        public ModelAlreadyExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier.getFullName()), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to get a model that doesn't exist. */
    class ModelNotExistException extends Exception {

        private static final String MSG = "Model %s doesn't exist.";

        private final Identifier identifier;

        public ModelNotExistException(Identifier identifier) {
            this(identifier, null);
        }

        public ModelNotExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier.getFullName()), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to create a function that already exists. */
    class FunctionAlreadyExistException extends Exception {

        private static final String MSG = "Function %s already exists.";

        private final Identifier identifier;

        public FunctionAlreadyExistException(Identifier identifier) {
            this(identifier, null);
        }

        public FunctionAlreadyExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier.getFullName()), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to get a function that doesn't exist. */
    class FunctionNotExistException extends Exception {

        private static final String MSG = "Function %s doesn't exist.";

        private final Identifier identifier;

        public FunctionNotExistException(Identifier identifier) {
            this(identifier, null);
        }

        public FunctionNotExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to add a definition that already exists. */
    class DefinitionAlreadyExistException extends Exception {

        private static final String MSG = "Definition %s in function %s already exists.";

        private final Identifier identifier;
        private final String name;

        public DefinitionAlreadyExistException(Identifier identifier, String name) {
            this(identifier, name, null);
        }

        public DefinitionAlreadyExistException(
                Identifier identifier, String name, Throwable cause) {
            super(String.format(MSG, name, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.name = name;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String name() {
            return name;
        }
    }

    /** Exception for trying to update definition that doesn't exist. */
    class DefinitionNotExistException extends Exception {

        private static final String MSG = "Definition %s in function %s doesn't exist.";

        private final Identifier identifier;
        private final String name;

        public DefinitionNotExistException(Identifier identifier, String name) {
            this(identifier, name, null);
        }

        public DefinitionNotExistException(Identifier identifier, String name, Throwable cause) {
            super(String.format(MSG, name, identifier.getFullName()), cause);
            this.identifier = identifier;
            this.name = name;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String name() {
            return name;
        }
    }

    /** Exception for trying to create a resource that already exists. */
    class ResourceAlreadyExistException extends Exception {

        private static final String MSG = "Resource %s already exists.";

        private final Identifier identifier;

        public ResourceAlreadyExistException(Identifier identifier) {
            this(identifier, null);
        }

        public ResourceAlreadyExistException(Identifier identifier, Throwable cause) {
            this(identifier, String.format(MSG, identifier.getFullName()), cause);
        }

        public ResourceAlreadyExistException(
                Identifier identifier, String message, Throwable cause) {
            super(message, cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for trying to get a resource that doesn't exist. */
    class ResourceNotExistException extends Exception {

        private static final String MSG = "Resource %s doesn't exist.";

        private final Identifier identifier;

        public ResourceNotExistException(Identifier identifier) {
            this(identifier, null);
        }

        public ResourceNotExistException(Identifier identifier, Throwable cause) {
            super(String.format(MSG, identifier), cause);
            this.identifier = identifier;
        }

        public Identifier identifier() {
            return identifier;
        }
    }

    /** Exception for a resource version that does not exist. */
    class ResourceVersionNotExistException extends Exception {
        private static final long serialVersionUID = 1L;
        private final Identifier identifier;
        private final String versionOrAlias;

        public ResourceVersionNotExistException(Identifier identifier, String versionOrAlias) {
            this(identifier, versionOrAlias, null);
        }

        public ResourceVersionNotExistException(
                Identifier identifier, String versionOrAlias, Throwable cause) {
            super(
                    "Resource version "
                            + identifier.getFullName()
                            + ":"
                            + versionOrAlias
                            + " does not exist.",
                    cause);
            this.identifier = identifier;
            this.versionOrAlias = versionOrAlias;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String versionOrAlias() {
            return versionOrAlias;
        }
    }

    /** Exception for a resource version that already exists. */
    class ResourceVersionAlreadyExistException extends Exception {
        private static final long serialVersionUID = 1L;
        private final Identifier identifier;
        private final String alias;

        public ResourceVersionAlreadyExistException(Identifier identifier, String alias) {
            this(identifier, alias, null);
        }

        public ResourceVersionAlreadyExistException(
                Identifier identifier, String alias, Throwable cause) {
            super(
                    "Resource version "
                            + identifier.getFullName()
                            + (alias == null ? "" : ":" + alias)
                            + " already exists.",
                    cause);
            this.identifier = identifier;
            this.alias = alias;
        }

        public Identifier identifier() {
            return identifier;
        }

        public String alias() {
            return alias;
        }
    }
}
