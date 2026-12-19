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

package org.apache.paimon.rest;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.PagedList;
import org.apache.paimon.Snapshot;
import org.apache.paimon.TableType;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogTestBase;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.PropertyChange;
import org.apache.paimon.consumer.ConsumerInfo;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobViewStruct;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.serializer.InternalSerializers;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.function.Function;
import org.apache.paimon.function.FunctionChange;
import org.apache.paimon.function.FunctionDefinition;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.operation.FileStoreWrite;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.CastTransform;
import org.apache.paimon.predicate.ConcatTransform;
import org.apache.paimon.predicate.ConcatWsTransform;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FieldTransform;
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.GreaterThan;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.predicate.Transform;
import org.apache.paimon.predicate.UpperTransform;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceChange;
import org.apache.paimon.resource.ResourceFileNotAvailableException;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.resource.ResourceVersion;
import org.apache.paimon.rest.auth.DLFToken;
import org.apache.paimon.rest.exceptions.AlreadyExistsException;
import org.apache.paimon.rest.exceptions.BadRequestException;
import org.apache.paimon.rest.exceptions.ForbiddenException;
import org.apache.paimon.rest.exceptions.NoSuchResourceException;
import org.apache.paimon.rest.requests.CreateResourceVersionRequest;
import org.apache.paimon.rest.responses.ConfigResponse;
import org.apache.paimon.rest.responses.CreatePartitionsResponse;
import org.apache.paimon.rest.responses.DropPartitionsResponse;
import org.apache.paimon.rest.responses.GetTagResponse;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Instant;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableSnapshot;
import org.apache.paimon.table.object.ObjectTable;
import org.apache.paimon.table.query.LocalTableQuery;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.SnapshotNotExistPlan;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.SnapshotNotExistException;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;
import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMap;
import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;
import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.paimon.CoreOptions.COMMIT_USER_PREFIX;
import static org.apache.paimon.CoreOptions.END_INPUT_CHECK_PARTITION_EXPIRE;
import static org.apache.paimon.CoreOptions.METASTORE_PARTITIONED_TABLE;
import static org.apache.paimon.CoreOptions.METASTORE_TAG_TO_PARTITION;
import static org.apache.paimon.CoreOptions.PARTITION_EXPIRATION_STRATEGY;
import static org.apache.paimon.CoreOptions.PARTITION_EXPIRATION_TIME;
import static org.apache.paimon.CoreOptions.QUERY_AUTH_ENABLED;
import static org.apache.paimon.CoreOptions.TYPE;
import static org.apache.paimon.TableType.OBJECT_TABLE;
import static org.apache.paimon.catalog.Catalog.SYSTEM_DATABASE_NAME;
import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.apache.paimon.rest.RESTApi.PAGE_TOKEN;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_OSS_ENDPOINT;
import static org.apache.paimon.rest.RESTCatalogOptions.IO_CACHE_ENABLED;
import static org.apache.paimon.rest.auth.DLFToken.TOKEN_DATE_FORMATTER;
import static org.apache.paimon.utils.SnapshotManagerTest.createSnapshotWithMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Base test class for {@link RESTCatalog}. */
public abstract class RESTCatalogTest extends CatalogTestBase {

    @TempDir java.nio.file.Path resourceFileDirectory;

    protected ConfigResponse config;
    protected Options options = new Options();
    protected RESTCatalog restCatalog;

    @Test
    public void testListDatabases() throws Exception {
        super.testListDatabases();

        String[] dbNames = {"db4", "db5", "db1", "db2", "db3"};
        String[] sortedDbNames = Arrays.stream(dbNames).sorted().toArray(String[]::new);

        // List databases returns a list with the sorted names of all databases in the rest catalog
        for (String dbName : dbNames) {
            catalog.createDatabase(dbName, true);
        }
        List<String> databases = catalog.listDatabases();
        assertThat(databases).containsExactly(sortedDbNames);
    }

    @Test
    void testListDatabasesPaged() throws Catalog.DatabaseAlreadyExistException {
        // List databases paged returns an empty list when there are no databases in the catalog
        PagedList<String> pagedDatabases = catalog.listDatabasesPaged(null, null, null);
        assertThat(pagedDatabases.getElements()).isEmpty();
        assertNull(pagedDatabases.getNextPageToken());

        String[] dbNames = {"ghj", "db1", "db2", "db3", "ert", "db_name"};
        for (String dbName : dbNames) {
            catalog.createDatabase(dbName, true);
        }

        // when maxResults is null or 0, the page length is set to a server configured value
        String[] sortedDbNames = Arrays.stream(dbNames).sorted().toArray(String[]::new);
        pagedDatabases = catalog.listDatabasesPaged(null, null, null);
        List<String> dbs = pagedDatabases.getElements();
        assertThat(dbs).containsExactly(sortedDbNames);
        assertNull(pagedDatabases.getNextPageToken());

        // when maxResults is greater than 0, the page length is the minimum of this value and a
        // server configured value
        // when pageToken is null, will list tables from the beginning
        int maxResults = 2;
        pagedDatabases = catalog.listDatabasesPaged(maxResults, null, null);
        dbs = pagedDatabases.getElements();
        assertEquals(maxResults, dbs.size());
        assertThat(dbs).containsExactly("db1", "db2");
        assertEquals("db2", pagedDatabases.getNextPageToken());

        // when pageToken is not null, will list tables from the pageToken (exclusive)
        pagedDatabases =
                catalog.listDatabasesPaged(maxResults, pagedDatabases.getNextPageToken(), null);
        dbs = pagedDatabases.getElements();
        assertEquals(maxResults, dbs.size());
        assertThat(dbs).containsExactly("db3", "db_name");

        pagedDatabases =
                catalog.listDatabasesPaged(maxResults, pagedDatabases.getNextPageToken(), null);
        dbs = pagedDatabases.getElements();
        assertEquals(2, dbs.size());
        assertThat(dbs).containsExactly("ert", "ghj");

        pagedDatabases =
                catalog.listDatabasesPaged(maxResults, pagedDatabases.getNextPageToken(), null);
        dbs = pagedDatabases.getElements();
        assertTrue(dbs.isEmpty());
        assertNull(pagedDatabases.getNextPageToken());

        maxResults = 8;
        pagedDatabases = catalog.listDatabasesPaged(maxResults, null, null);
        dbs = pagedDatabases.getElements();
        String[] expectedTableNames = Arrays.stream(dbNames).sorted().toArray(String[]::new);
        assertThat(dbs).containsExactly(expectedTableNames);
        assertNull(pagedDatabases.getNextPageToken());

        pagedDatabases = catalog.listDatabasesPaged(maxResults, "ddd", null);
        dbs = pagedDatabases.getElements();
        assertEquals(2, dbs.size());
        assertThat(dbs).containsExactly("ert", "ghj");
        assertNull(pagedDatabases.getNextPageToken());

        pagedDatabases = catalog.listDatabasesPaged(maxResults, null, "db%");
        dbs = pagedDatabases.getElements();
        assertEquals(4, dbs.size());
        assertThat(dbs).containsExactly("db1", "db2", "db3", "db_name");
        assertNull(pagedDatabases.getNextPageToken());

        pagedDatabases = catalog.listDatabasesPaged(maxResults, null, "db");
        dbs = pagedDatabases.getElements();
        assertTrue(dbs.isEmpty());
        assertNull(pagedDatabases.getNextPageToken());

        pagedDatabases = catalog.listDatabasesPaged(maxResults, null, "db_");
        dbs = pagedDatabases.getElements();
        assertTrue(dbs.isEmpty());
        assertNull(pagedDatabases.getNextPageToken());

        pagedDatabases = catalog.listDatabasesPaged(maxResults, null, "db_%");
        dbs = pagedDatabases.getElements();
        assertEquals(1, dbs.size());
        assertThat(dbs).containsExactly("db_name");
        assertNull(pagedDatabases.getNextPageToken());
    }

    @Test
    void testDatabaseApiWhenNoPermission() {
        String database = "test_no_permission_db";
        revokeDatabasePermission(database);
        assertThrows(
                Catalog.DatabaseNoPermissionException.class,
                () -> catalog.createDatabase(database, false, Maps.newHashMap()));
        assertThrows(
                Catalog.DatabaseNoPermissionException.class, () -> catalog.getDatabase(database));
        assertThrows(
                Catalog.DatabaseNoPermissionException.class,
                () -> catalog.dropDatabase(database, false, false));
        assertThrows(
                Catalog.DatabaseNoPermissionException.class,
                () ->
                        catalog.alterDatabase(
                                database,
                                Lists.newArrayList(PropertyChange.setProperty("key1", "value1")),
                                false));
    }

    @Test
    void testApiWhenViewNoPermission() throws Exception {
        Identifier identifier = Identifier.create("test_view_db", "no_permission_view");
        catalog.createDatabase(identifier.getDatabaseName(), false);
        View view = createView(identifier);
        catalog.createView(identifier, view, false);
        revokeViewPermission(identifier);
        assertThrows(Catalog.ViewNoPermissionException.class, () -> catalog.getView(identifier));
        assertThrows(
                Catalog.ViewNoPermissionException.class, () -> catalog.dropView(identifier, false));
        assertThrows(
                Catalog.ViewNoPermissionException.class,
                () ->
                        catalog.renameView(
                                identifier,
                                Identifier.create("test_view_db", "no_permission_view2"),
                                false));
        assertThrows(
                Catalog.ViewNoPermissionException.class,
                () ->
                        catalog.alterView(
                                identifier,
                                ImmutableList.of(
                                        ViewChange.addDialect(
                                                "flink_1", "SELECT * FROM FLINK_TABLE_1")),
                                false));
    }

    @Test
    void testApiWhenDatabaseNoExistAndNotIgnore() {
        String database = "test_no_exist_db";
        assertThrows(
                Catalog.DatabaseNotExistException.class,
                () -> catalog.dropDatabase(database, false, false));
        assertThrows(
                Catalog.DatabaseNotExistException.class,
                () ->
                        catalog.alterDatabase(
                                database,
                                Lists.newArrayList(PropertyChange.setProperty("key1", "value1")),
                                false));
        assertThrows(
                Catalog.DatabaseNotExistException.class,
                () -> catalog.listTablesPaged(database, 100, null, null, null));
        assertThrows(
                Catalog.DatabaseNotExistException.class,
                () -> catalog.listTableDetailsPaged(database, 100, null, null, null));
    }

    @Test
    void testGetSystemDatabase() throws Catalog.DatabaseNotExistException {
        assertThat(catalog.getDatabase(SYSTEM_DATABASE_NAME).name())
                .isEqualTo(SYSTEM_DATABASE_NAME);
    }

    @Test
    void testApiWhenTableNoPermission() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "no_permission_table");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        revokeTablePermission(identifier);
        assertThrows(Catalog.TableNoPermissionException.class, () -> catalog.getTable(identifier));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () ->
                        catalog.alterTable(
                                identifier,
                                Lists.newArrayList(
                                        SchemaChange.addColumn("col2", DataTypes.DATE())),
                                false));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () -> catalog.dropTable(identifier, false));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () ->
                        catalog.renameTable(
                                identifier,
                                Identifier.create("test_table_db", "no_permission_table2"),
                                false));
        assertThrows(
                Catalog.TableNoPermissionException.class, () -> catalog.listPartitions(identifier));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () -> catalog.listPartitionsPaged(identifier, 100, null, null));
        Predicate partitionFilter =
                new PredicateBuilder(
                                RowType.of(
                                        new org.apache.paimon.types.DataType[] {DataTypes.INT()},
                                        new String[] {"col1"}))
                        .equal(0, 1);
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () ->
                        catalog.listPartitionsByFilterPaged(
                                identifier, partitionFilter, 100, null, null));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () -> restCatalog.createBranch(identifier, "test_branch", null));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () -> restCatalog.listBranches(identifier));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () -> restCatalog.dropBranch(identifier, "test_branch"));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () -> restCatalog.fastForward(identifier, "test_branch"));
        assertThrows(ForbiddenException.class, () -> restCatalog.api().loadTableToken(identifier));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () -> restCatalog.loadSnapshot(identifier));
        assertThrows(
                Catalog.TableNoPermissionException.class,
                () ->
                        restCatalog.commitSnapshot(
                                identifier,
                                "",
                                null,
                                createSnapshotWithMillis(1L, System.currentTimeMillis()),
                                new ArrayList<PartitionStatistics>()));
    }

    @Test
    void testGetTableById() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "get_table_by_id");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        Table table = restCatalog.getTable(identifier);
        Table tableById = restCatalog.getTableById(table.uuid());
        assertThat(tableById.uuid()).isEqualTo(table.uuid());
        assertThat(tableById.name()).isEqualTo(identifier.getObjectName());
        FileStoreTable fileStoreTable = (FileStoreTable) tableById;
        assertThat(
                        Objects.requireNonNull(fileStoreTable.catalogEnvironment().identifier())
                                .getDatabaseName())
                .isEqualTo("test_table_db");
        assertThrows(
                Catalog.TableIdNotExistException.class,
                () -> restCatalog.getTableById("missing_table_id"));
    }

    @Test
    void renameWhenTargetTableExist() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "rename_table");
        Identifier targetIdentifier = Identifier.create("test_table_db", "target_table");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        createTable(targetIdentifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        assertThrows(
                Catalog.TableAlreadyExistException.class,
                () -> catalog.renameTable(identifier, targetIdentifier, false));
    }

    @Test
    public void testListTables() throws Exception {
        super.testListTables();

        String databaseName = "tables_db";
        String[] tableNames = {"table4", "table5", "table1", "table2", "table3"};
        String[] sortedTableNames = Arrays.stream(tableNames).sorted().toArray(String[]::new);
        Options options = new Options(this.catalog.options());
        restCatalog.createDatabase(databaseName, false);
        List<String> restTables = restCatalog.listTables(databaseName);
        assertThat(restTables).isEmpty();

        // List tables returns a list with the names of all tables in the database

        for (String tableName : tableNames) {
            restCatalog.createTable(
                    Identifier.create(databaseName, tableName), DEFAULT_TABLE_SCHEMA, false);
        }
        restTables = restCatalog.listTables(databaseName);
        assertThat(restTables).containsExactly(sortedTableNames);

        // List tables throws DatabaseNotExistException when the database does not exist
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(() -> restCatalog.listTables("non_existing_db"));
    }

    @Test
    public void testListTablesPaged() throws Exception {
        // List tables paged returns an empty list when there are no tables in the database
        String databaseName = "tables_paged_db";
        catalog.createDatabase(databaseName, false);
        PagedList<String> pagedTables =
                catalog.listTablesPaged(databaseName, null, null, null, null);
        assertThat(pagedTables.getElements()).isEmpty();
        assertNull(pagedTables.getNextPageToken());

        String[] tableNames = {"table1", "table2", "table3", "abd", "def", "opr", "table_name"};
        for (String tableName : tableNames) {
            catalog.createTable(
                    Identifier.create(databaseName, tableName), DEFAULT_TABLE_SCHEMA, false);
        }

        // when maxResults is null or 0, the page length is set to a server configured value
        String[] sortedTableNames = Arrays.stream(tableNames).sorted().toArray(String[]::new);
        pagedTables = catalog.listTablesPaged(databaseName, null, null, null, null);
        List<String> tables = pagedTables.getElements();
        assertThat(tables).containsExactly(sortedTableNames);
        assertNull(pagedTables.getNextPageToken());

        // when maxResults is greater than 0, the page length is the minimum of this value and a
        // server configured value
        // when pageToken is null, will list tables from the beginning
        int maxResults = 2;
        pagedTables = catalog.listTablesPaged(databaseName, maxResults, null, null, null);
        tables = pagedTables.getElements();
        assertEquals(maxResults, tables.size());
        assertThat(tables).containsExactly("abd", "def");
        assertEquals("def", pagedTables.getNextPageToken());

        // when pageToken is not null, will list tables from the pageToken (exclusive)
        pagedTables =
                catalog.listTablesPaged(
                        databaseName, maxResults, pagedTables.getNextPageToken(), null, null);
        tables = pagedTables.getElements();
        assertEquals(maxResults, tables.size());
        assertThat(tables).containsExactly("opr", "table1");
        assertEquals("table1", pagedTables.getNextPageToken());

        pagedTables =
                catalog.listTablesPaged(
                        databaseName, maxResults, pagedTables.getNextPageToken(), null, null);
        tables = pagedTables.getElements();
        assertEquals(maxResults, tables.size());
        assertThat(tables).containsExactly("table2", "table3");
        assertEquals("table3", pagedTables.getNextPageToken());

        pagedTables =
                catalog.listTablesPaged(
                        databaseName, maxResults, pagedTables.getNextPageToken(), null, null);
        tables = pagedTables.getElements();
        assertEquals(1, tables.size());
        assertNull(pagedTables.getNextPageToken());

        maxResults = 8;
        pagedTables = catalog.listTablesPaged(databaseName, maxResults, null, null, null);
        tables = pagedTables.getElements();
        assertThat(tables).containsExactly(sortedTableNames);
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPaged(databaseName, maxResults, "table1", null, null);
        tables = pagedTables.getElements();
        assertEquals(3, tables.size());
        assertThat(tables).containsExactly("table2", "table3", "table_name");
        assertNull(pagedTables.getNextPageToken());

        // List tables throws DatabaseNotExistException when the database does not exist
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(() -> catalog.listTables("non_existing_db"));

        pagedTables = catalog.listTablesPaged(databaseName, null, null, "table%", null);
        tables = pagedTables.getElements();
        assertEquals(4, tables.size());
        assertThat(tables).containsExactly("table1", "table2", "table3", "table_name");
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPaged(databaseName, null, null, "table_", null);
        tables = pagedTables.getElements();
        assertTrue(tables.isEmpty());
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPaged(databaseName, null, null, "table_%", null);
        tables = pagedTables.getElements();
        assertEquals(1, tables.size());
        assertThat(tables).containsExactly("table_name");
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPaged(databaseName, null, null, "table_name", null);
        tables = pagedTables.getElements();
        assertEquals(1, tables.size());
        assertThat(tables).containsExactly("table_name");
        assertNull(pagedTables.getNextPageToken());

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listTablesPaged(databaseName, null, null, "%table", null));

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listTablesPaged(databaseName, null, null, "ta%le", null));
    }

    @Test
    public void testListTableDetailsPaged() throws Exception {
        // List table details returns an empty list when there are no tables in the database
        String databaseName = "table_details_paged_db";
        catalog.createDatabase(databaseName, false);
        PagedList<Table> pagedTableDetails =
                catalog.listTableDetailsPaged(databaseName, null, null, null, null);
        assertThat(pagedTableDetails.getElements()).isEmpty();
        assertNull(pagedTableDetails.getNextPageToken());

        String[] tableNames = {"table1", "table2", "table3", "abd", "def", "opr", "table_name"};
        String[] expectedTableNames = Arrays.stream(tableNames).sorted().toArray(String[]::new);
        for (String tableName : tableNames) {
            catalog.createTable(
                    Identifier.create(databaseName, tableName), DEFAULT_TABLE_SCHEMA, false);
        }

        pagedTableDetails = catalog.listTableDetailsPaged(databaseName, null, null, null, null);
        assertPagedTableDetails(pagedTableDetails, tableNames.length, expectedTableNames);
        assertNull(pagedTableDetails.getNextPageToken());

        int maxResults = 2;
        pagedTableDetails =
                catalog.listTableDetailsPaged(databaseName, maxResults, null, null, null);
        assertPagedTableDetails(pagedTableDetails, maxResults, "abd", "def");
        assertEquals("def", pagedTableDetails.getNextPageToken());

        pagedTableDetails =
                catalog.listTableDetailsPaged(
                        databaseName, maxResults, pagedTableDetails.getNextPageToken(), null, null);
        assertPagedTableDetails(pagedTableDetails, maxResults, "opr", "table1");
        assertEquals("table1", pagedTableDetails.getNextPageToken());

        pagedTableDetails =
                catalog.listTableDetailsPaged(
                        databaseName, maxResults, pagedTableDetails.getNextPageToken(), null, null);
        assertPagedTableDetails(pagedTableDetails, maxResults, "table2", "table3");
        assertEquals("table3", pagedTableDetails.getNextPageToken());

        pagedTableDetails =
                catalog.listTableDetailsPaged(
                        databaseName, maxResults, pagedTableDetails.getNextPageToken(), null, null);
        assertEquals(1, pagedTableDetails.getElements().size());
        assertNull(pagedTableDetails.getNextPageToken());

        maxResults = 8;
        pagedTableDetails =
                catalog.listTableDetailsPaged(databaseName, maxResults, null, null, null);
        assertPagedTableDetails(
                pagedTableDetails, Math.min(maxResults, tableNames.length), expectedTableNames);
        assertNull(pagedTableDetails.getNextPageToken());

        String pageToken = "table1";
        pagedTableDetails =
                catalog.listTableDetailsPaged(databaseName, maxResults, pageToken, null, null);
        assertPagedTableDetails(pagedTableDetails, 3, "table2", "table3", "table_name");
        assertNull(pagedTableDetails.getNextPageToken());

        // List table details throws DatabaseNotExistException when the database does not exist
        final int finalMaxResults = maxResults;
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(
                        () ->
                                catalog.listTableDetailsPaged(
                                        "non_existing_db", finalMaxResults, pageToken, null, null));

        // List tables throws DatabaseNotExistException when the database does not exist
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(() -> catalog.listTables("non_existing_db"));

        pagedTableDetails = catalog.listTableDetailsPaged(databaseName, null, null, "table%", null);
        assertPagedTableDetails(pagedTableDetails, 4, "table1", "table2", "table3", "table_name");
        assertNull(pagedTableDetails.getNextPageToken());

        pagedTableDetails = catalog.listTableDetailsPaged(databaseName, null, null, "table_", null);
        Assertions.assertTrue(pagedTableDetails.getElements().isEmpty());
        assertNull(pagedTableDetails.getNextPageToken());

        pagedTableDetails =
                catalog.listTableDetailsPaged(databaseName, null, null, "table_%", null);
        assertPagedTableDetails(pagedTableDetails, 1, "table_name");
        assertNull(pagedTableDetails.getNextPageToken());

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listTableDetailsPaged(databaseName, null, null, "ta%le", null));

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listTableDetailsPaged(databaseName, null, null, "%tale", null));
    }

    @Test
    public void testListSystemTablesPaged() throws Exception {
        String[] systemTableNames =
                SystemTableLoader.loadGlobalTableNames(options).stream()
                        .sorted()
                        .toArray(String[]::new);
        List<String> allTablePrefixedNames =
                Arrays.stream(systemTableNames)
                        .filter(tableName -> tableName.startsWith("all_table"))
                        .collect(Collectors.toList());

        PagedList<String> pagedTables =
                catalog.listTablesPaged(SYSTEM_DATABASE_NAME, null, null, null, null);
        assertThat(pagedTables.getElements()).containsExactly(systemTableNames);
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPaged(SYSTEM_DATABASE_NAME, 1, null, null, null);
        assertThat(pagedTables.getElements()).containsExactly(systemTableNames[0]);
        assertEquals(systemTableNames[0], pagedTables.getNextPageToken());

        pagedTables =
                catalog.listTablesPaged(
                        SYSTEM_DATABASE_NAME, 1, pagedTables.getNextPageToken(), null, null);
        assertThat(pagedTables.getElements()).containsExactly(systemTableNames[1]);
        assertEquals(systemTableNames[1], pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPaged(SYSTEM_DATABASE_NAME, null, null, "all_table%", null);
        assertThat(pagedTables.getElements()).containsExactlyElementsOf(allTablePrefixedNames);
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPaged(SYSTEM_DATABASE_NAME, null, null, "catalog_%", null);
        assertThat(pagedTables.getElements()).isEmpty();
        assertNull(pagedTables.getNextPageToken());

        pagedTables =
                catalog.listTablesPaged(
                        SYSTEM_DATABASE_NAME, null, null, null, TableType.TABLE.toString());
        assertThat(pagedTables.getElements()).containsExactly(systemTableNames);
        assertNull(pagedTables.getNextPageToken());

        pagedTables =
                catalog.listTablesPaged(
                        SYSTEM_DATABASE_NAME, null, null, null, TableType.OBJECT_TABLE.toString());
        assertThat(pagedTables.getElements()).isEmpty();
        assertNull(pagedTables.getNextPageToken());

        PagedList<Table> pagedTableDetails =
                catalog.listTableDetailsPaged(SYSTEM_DATABASE_NAME, 1, null, null, null);
        assertPagedTableDetails(pagedTableDetails, 1, systemTableNames[0]);
        assertEquals(systemTableNames[0], pagedTableDetails.getNextPageToken());

        pagedTableDetails =
                catalog.listTableDetailsPaged(
                        SYSTEM_DATABASE_NAME, null, null, "all_table%", TableType.TABLE.toString());
        assertPagedTableDetails(
                pagedTableDetails,
                allTablePrefixedNames.size(),
                allTablePrefixedNames.toArray(new String[0]));
        assertNull(pagedTableDetails.getNextPageToken());

        pagedTableDetails =
                catalog.listTableDetailsPaged(
                        SYSTEM_DATABASE_NAME, null, null, null, TableType.OBJECT_TABLE.toString());
        assertThat(pagedTableDetails.getElements()).isEmpty();
        assertNull(pagedTableDetails.getNextPageToken());

        Assertions.assertThrows(
                BadRequestException.class,
                () ->
                        catalog.listTablesPaged(
                                SYSTEM_DATABASE_NAME, null, null, "all%tables", null));

        Assertions.assertThrows(
                BadRequestException.class,
                () ->
                        catalog.listTableDetailsPaged(
                                SYSTEM_DATABASE_NAME, null, null, "all%tables", null));
    }

    @Test
    public void testListTableDetailsPagedWithTableType() throws Exception {
        String databaseName = "table_type_filter_db";
        catalog.createDatabase(databaseName, false);

        // Create tables with different types
        Schema normalTableSchema = DEFAULT_TABLE_SCHEMA;
        catalog.createTable(
                Identifier.create(databaseName, "normal_table"), normalTableSchema, false);

        Schema formatTableSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .option("type", TableType.FORMAT_TABLE.toString())
                        .build();
        catalog.createTable(
                Identifier.create(databaseName, "format_table"), formatTableSchema, false);

        Schema objectTableSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .option("type", TableType.OBJECT_TABLE.toString())
                        .build();
        catalog.createTable(
                Identifier.create(databaseName, "object_table"), objectTableSchema, false);

        // Test filtering by table type
        PagedList<Table> allTables =
                catalog.listTableDetailsPaged(databaseName, null, null, null, null);
        assertThat(allTables.getElements()).hasSize(3);

        PagedList<Table> normalTables =
                catalog.listTableDetailsPaged(
                        databaseName, null, null, null, TableType.TABLE.toString());
        assertThat(normalTables.getElements()).hasSize(1);
        assertThat(normalTables.getElements().get(0).name()).isEqualTo("normal_table");

        PagedList<Table> formatTables =
                catalog.listTableDetailsPaged(
                        databaseName, null, null, null, TableType.FORMAT_TABLE.toString());
        assertThat(formatTables.getElements()).hasSize(1);
        assertThat(formatTables.getElements().get(0).name()).isEqualTo("format_table");

        PagedList<Table> objectTables =
                catalog.listTableDetailsPaged(
                        databaseName, null, null, null, TableType.OBJECT_TABLE.toString());
        assertThat(objectTables.getElements()).hasSize(1);
        assertThat(objectTables.getElements().get(0).name()).isEqualTo("object_table");

        // Test with non-existent table type
        PagedList<Table> nonExistentType =
                catalog.listTableDetailsPaged(databaseName, null, null, null, "non-existent-type");
        assertThat(nonExistentType.getElements()).isEmpty();

        // Test with table name pattern and table type filter combined
        PagedList<Table> filteredTables =
                catalog.listTableDetailsPaged(
                        databaseName, null, null, "format_%", TableType.FORMAT_TABLE.toString());
        assertThat(filteredTables.getElements()).hasSize(1);
        assertThat(filteredTables.getElements().get(0).name()).isEqualTo("format_table");

        // Test with table name pattern and non-existent table type filter combined
        PagedList<Table> filteredNonExistentType =
                catalog.listTableDetailsPaged(
                        databaseName, null, null, "format_%", "non-existent-type");
        assertThat(filteredNonExistentType.getElements()).isEmpty();

        // Test maxResults parameter variations with table type filtering
        // Test maxResults=1 with different table types
        PagedList<Table> singleNormalTable =
                catalog.listTableDetailsPaged(
                        databaseName, 1, null, null, TableType.TABLE.toString());
        assertThat(singleNormalTable.getElements()).hasSize(1);
        assertEquals("normal_table", singleNormalTable.getElements().get(0).name());
        assertEquals("normal_table", singleNormalTable.getNextPageToken());

        PagedList<Table> singleFormatTable =
                catalog.listTableDetailsPaged(
                        databaseName, 1, null, null, TableType.FORMAT_TABLE.toString());
        assertThat(singleFormatTable.getElements()).hasSize(1);
        assertEquals("format_table", singleFormatTable.getElements().get(0).name());
        assertEquals("format_table", singleFormatTable.getNextPageToken());

        PagedList<Table> singleObjectTable =
                catalog.listTableDetailsPaged(
                        databaseName, 1, null, null, TableType.OBJECT_TABLE.toString());
        assertThat(singleObjectTable.getElements()).hasSize(1);
        assertEquals("object_table", singleObjectTable.getElements().get(0).name());
        assertEquals("object_table", singleObjectTable.getNextPageToken());

        // Test maxResults=2 with all table types
        PagedList<Table> allTablesWithMaxResults =
                catalog.listTableDetailsPaged(databaseName, 2, null, null, null);
        assertThat(allTablesWithMaxResults.getElements()).hasSize(2);
        assertThat(allTablesWithMaxResults.getNextPageToken()).isNotNull();

        // Test maxResults=2 with table name pattern and table type filter combined
        PagedList<Table> filteredTablesWithMaxResults =
                catalog.listTableDetailsPaged(
                        databaseName, 2, null, "format_%", TableType.FORMAT_TABLE.toString());
        assertThat(filteredTablesWithMaxResults.getElements()).hasSize(1);
        assertEquals("format_table", filteredTablesWithMaxResults.getElements().get(0).name());
        assertThat(filteredTablesWithMaxResults.getNextPageToken()).isNull();

        // Test maxResults=0 (should return all tables)
        PagedList<Table> allTablesWithZeroMaxResults =
                catalog.listTableDetailsPaged(databaseName, 0, null, null, null);
        assertThat(allTablesWithZeroMaxResults.getElements()).hasSize(3);
        assertThat(allTablesWithZeroMaxResults.getNextPageToken()).isNull();

        // Test maxResults larger than total tables with table type filter
        PagedList<Table> largeMaxResultsWithType =
                catalog.listTableDetailsPaged(
                        databaseName, 10, null, null, TableType.TABLE.toString());
        assertThat(largeMaxResultsWithType.getElements()).hasSize(1);
        assertEquals("normal_table", largeMaxResultsWithType.getElements().get(0).name());
        assertThat(largeMaxResultsWithType.getNextPageToken()).isNull();

        // Test maxResults with non-existent table type
        PagedList<Table> nonExistentTypeWithMaxResults =
                catalog.listTableDetailsPaged(databaseName, 5, null, null, "non-existent-type");
        assertThat(nonExistentTypeWithMaxResults.getElements()).isEmpty();
        assertThat(nonExistentTypeWithMaxResults.getNextPageToken()).isNull();
    }

    @Test
    public void testListTableDetails() throws Exception {
        // List table details returns an empty list when there are no tables in the database
        String databaseName = "table_details_db";
        catalog.createDatabase(databaseName, false);
        List<Table> tableDetails = catalog.listTableDetails(databaseName);
        assertThat(tableDetails).isEmpty();

        String[] tableNames = {"table1", "table2", "table3", "abd", "def", "opr", "table_name"};
        String[] expectedTableNames = Arrays.stream(tableNames).sorted().toArray(String[]::new);
        for (String tableName : tableNames) {
            catalog.createTable(
                    Identifier.create(databaseName, tableName), DEFAULT_TABLE_SCHEMA, false);
        }

        tableDetails = catalog.listTableDetails(databaseName);
        assertThat(tableDetails).hasSize(tableNames.length);
        List<String> actualTableNames =
                tableDetails.stream().map(Table::name).sorted().collect(Collectors.toList());
        assertThat(actualTableNames).containsExactly(expectedTableNames);

        // List table details throws DatabaseNotExistException when the database does not exist
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(() -> catalog.listTableDetails("non_existing_db"));
    }

    @Test
    public void testListTablesPagedWithTableType() throws Exception {
        String databaseName = "tables_paged_table_type_db";
        catalog.createDatabase(databaseName, false);

        // Create tables with different types
        Schema normalTableSchema = DEFAULT_TABLE_SCHEMA;
        catalog.createTable(
                Identifier.create(databaseName, "normal_table"), normalTableSchema, false);

        Schema formatTableSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .option("type", TableType.FORMAT_TABLE.toString())
                        .build();
        catalog.createTable(
                Identifier.create(databaseName, "format_table"), formatTableSchema, false);

        Schema objectTableSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .option("type", TableType.OBJECT_TABLE.toString())
                        .build();
        catalog.createTable(
                Identifier.create(databaseName, "object_table"), objectTableSchema, false);

        // Test filtering by table type
        PagedList<String> allTables = catalog.listTablesPaged(databaseName, null, null, null, null);
        assertThat(allTables.getElements()).hasSize(3);

        PagedList<String> normalTables =
                catalog.listTablesPaged(databaseName, null, null, null, TableType.TABLE.toString());
        assertThat(normalTables.getElements()).hasSize(1);
        assertThat(normalTables.getElements().get(0)).isEqualTo("normal_table");

        PagedList<String> formatTables =
                catalog.listTablesPaged(
                        databaseName, null, null, null, TableType.FORMAT_TABLE.toString());
        assertThat(formatTables.getElements()).hasSize(1);
        assertThat(formatTables.getElements().get(0)).isEqualTo("format_table");

        PagedList<String> objectTables =
                catalog.listTablesPaged(
                        databaseName, null, null, null, TableType.OBJECT_TABLE.toString());
        assertThat(objectTables.getElements()).hasSize(1);
        assertThat(objectTables.getElements().get(0)).isEqualTo("object_table");

        // Test with non-existent table type
        PagedList<String> nonExistentType =
                catalog.listTablesPaged(databaseName, null, null, null, "non-existent-type");
        assertThat(nonExistentType.getElements()).isEmpty();

        // Test with table name pattern and table type filter combined
        PagedList<String> filteredTables =
                catalog.listTablesPaged(
                        databaseName, null, null, "format_%", TableType.FORMAT_TABLE.toString());
        assertThat(filteredTables.getElements()).hasSize(1);
        assertThat(filteredTables.getElements().get(0)).isEqualTo("format_table");

        // Test with table name pattern and non-existent table type filter combined
        PagedList<String> filteredNonExistentType =
                catalog.listTablesPaged(databaseName, null, null, "format_%", "non-existent-type");
        assertThat(filteredNonExistentType.getElements()).isEmpty();

        // Test paging with table type filter
        int maxResults = 10;
        PagedList<String> pagedNormalTables =
                catalog.listTablesPaged(
                        databaseName, maxResults, null, null, TableType.TABLE.toString());
        assertThat(pagedNormalTables.getElements()).hasSize(1);
        assertThat(pagedNormalTables.getElements().get(0)).isEqualTo("normal_table");
        assertNull(pagedNormalTables.getNextPageToken());

        // Test maxResults parameter variations with table type filtering
        // Test maxResults=0 (should return all tables)
        PagedList<String> allTablesWithZeroMaxResults =
                catalog.listTablesPaged(databaseName, 0, null, null, null);
        assertThat(allTablesWithZeroMaxResults.getElements()).hasSize(3);
        assertNull(allTablesWithZeroMaxResults.getNextPageToken());

        // Test maxResults=1 with different table types
        PagedList<String> singleNormalTable =
                catalog.listTablesPaged(databaseName, 1, null, null, TableType.TABLE.toString());
        assertThat(singleNormalTable.getElements()).hasSize(1);
        assertEquals("normal_table", singleNormalTable.getElements().get(0));
        assertEquals("normal_table", singleNormalTable.getNextPageToken());

        PagedList<String> singleFormatTable =
                catalog.listTablesPaged(
                        databaseName, 1, null, null, TableType.FORMAT_TABLE.toString());
        assertThat(singleFormatTable.getElements()).hasSize(1);
        assertEquals("format_table", singleFormatTable.getElements().get(0));
        assertEquals("format_table", singleFormatTable.getNextPageToken());

        PagedList<String> singleObjectTable =
                catalog.listTablesPaged(
                        databaseName, 1, null, null, TableType.OBJECT_TABLE.toString());
        assertThat(singleObjectTable.getElements()).hasSize(1);
        assertEquals("object_table", singleObjectTable.getElements().get(0));
        assertEquals("object_table", singleObjectTable.getNextPageToken());

        // Test maxResults=2 with all table types
        PagedList<String> allTablesWithMaxResults =
                catalog.listTablesPaged(databaseName, 2, null, null, null);
        assertThat(allTablesWithMaxResults.getElements()).hasSize(2);
        assertThat(allTablesWithMaxResults.getNextPageToken()).isNotNull();

        // Test maxResults=2 with table name pattern and table type filter combined
        PagedList<String> filteredTablesWithMaxResults =
                catalog.listTablesPaged(
                        databaseName, 2, null, "format_%", TableType.FORMAT_TABLE.toString());
        assertThat(filteredTablesWithMaxResults.getElements()).hasSize(1);
        assertThat(filteredTablesWithMaxResults.getElements().get(0)).isEqualTo("format_table");
        assertNull(filteredTablesWithMaxResults.getNextPageToken());
        assertEquals("format_table", filteredTablesWithMaxResults.getElements().get(0));
        assertNull(filteredTablesWithMaxResults.getNextPageToken());

        // Test maxResults larger than total tables with table type filter
        PagedList<String> largeMaxResultsWithType =
                catalog.listTablesPaged(databaseName, 10, null, null, TableType.TABLE.toString());
        assertThat(largeMaxResultsWithType.getElements()).hasSize(1);
        assertEquals("normal_table", largeMaxResultsWithType.getElements().get(0));
        assertNull(largeMaxResultsWithType.getNextPageToken());

        // Test maxResults with non-existent table type
        PagedList<String> nonExistentTypeWithMaxResults =
                catalog.listTablesPaged(databaseName, 5, null, null, "non-existent-type");
        assertThat(nonExistentTypeWithMaxResults.getElements()).isEmpty();
        assertNull(nonExistentTypeWithMaxResults.getNextPageToken());
    }

    @Test
    public void testListTablesPagedGlobally() throws Exception {
        // List table paged globally returns an empty list when there are no tables in the catalog

        PagedList<Identifier> pagedTables = catalog.listTablesPagedGlobally(null, null, null, null);
        assertThat(pagedTables.getElements()).isEmpty();
        assertNull(pagedTables.getNextPageToken());

        String databaseName = "list_tables_paged_globally db";
        String databaseName2 = "sample";
        String databaseNamePattern = "list_tables_paged_globally%";
        String[] tableNames = {
            "table1", "table2", "table3", "abd", "def", "opr", "format_table", "table_name"
        };
        prepareDataForListTablesPagedGlobally(databaseName, databaseName2, tableNames);

        Identifier[] expectedTableNames =
                Arrays.stream(tableNames)
                        .map(tableName -> Identifier.create(databaseName, tableName))
                        .toArray(Identifier[]::new);
        Identifier[] fullTableNames = Arrays.copyOf(expectedTableNames, tableNames.length + 1);
        fullTableNames[tableNames.length] = Identifier.create(databaseName2, "table1");

        pagedTables = catalog.listTablesPagedGlobally(databaseNamePattern, null, null, null);
        assertThat(pagedTables.getElements()).containsExactlyInAnyOrder(expectedTableNames);
        assertNull(pagedTables.getNextPageToken());

        assertListTablesPagedGloballyWithLoop(databaseNamePattern, expectedTableNames);
        assertListTablesPagedGloballyWithLoop(null, fullTableNames);

        assertListTablesPagedGloballyWithTablePattern(
                databaseName, databaseNamePattern, expectedTableNames);
    }

    @Test
    public void testCreateFormatTableWithNonExistingPath(@TempDir java.nio.file.Path path)
            throws Exception {
        Path nonExistingPath = new Path(path.toString(), "non_existing_path");

        Map<String, String> options = new HashMap<>();
        options.put("type", TableType.FORMAT_TABLE.toString());
        options.put("path", nonExistingPath.toString());
        Schema formatTableSchema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "col1", DataTypes.STRING()),
                                new DataField(2, "col2", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");
        restCatalog.createDatabase("test_format_table_db", true);
        Identifier identifier = Identifier.create("test_format_table_db", "test_format_table");
        catalog.createTable(identifier, formatTableSchema, false);

        FileIO fileIO = catalog.getTable(identifier).fileIO();
        assertTrue(fileIO.exists(nonExistingPath));
    }

    protected void prepareDataForListTablesPagedGlobally(
            String databaseName, String databaseName2, String[] tableNames)
            throws Catalog.DatabaseAlreadyExistException, Catalog.TableAlreadyExistException,
                    Catalog.DatabaseNotExistException {
        catalog.createDatabase(databaseName, false);
        catalog.createDatabase(databaseName2, false);

        Map<String, String> options = new HashMap<>();
        options.put("type", TableType.FORMAT_TABLE.toString());

        Schema formatTableSchema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "col1", DataTypes.STRING()),
                                new DataField(2, "col2", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");

        for (String tableName : tableNames) {
            if (StringUtils.equals(tableName, "format_table")) {
                catalog.createTable(
                        Identifier.create(databaseName, tableName), formatTableSchema, false);
            } else {
                catalog.createTable(
                        Identifier.create(databaseName, tableName), DEFAULT_TABLE_SCHEMA, false);
            }
        }

        catalog.createTable(
                Identifier.create(databaseName2, "table1"), DEFAULT_TABLE_SCHEMA, false);
    }

    protected void assertListTablesPagedGloballyWithLoop(
            String databaseNamePattern, Identifier[] expectedTableNames) {
        int maxResults = 2;
        PagedList<Identifier> pagedTables;
        List<Identifier> tables = new ArrayList<>();
        String pageToken = null;
        do {
            pagedTables =
                    catalog.listTablesPagedGlobally(
                            databaseNamePattern, null, maxResults, pageToken);
            pageToken = pagedTables.getNextPageToken();
            if (pagedTables.getElements() != null) {
                tables.addAll(pagedTables.getElements());
            }
            if (pageToken == null
                    || pagedTables.getElements() == null
                    || pagedTables.getElements().isEmpty()) {
                break;
            }
        } while (StringUtils.isNotEmpty(pageToken));
        assertEquals(expectedTableNames.length, tables.size());
        assertThat(tables).containsExactlyInAnyOrder(expectedTableNames);
        assertNull(pagedTables.getNextPageToken());
    }

    protected void assertListTablesPagedGloballyWithTablePattern(
            String databaseName, String databaseNamePattern, Identifier[] expectedTableNames) {
        int maxResults = 9;
        PagedList<Identifier> pagedTables =
                catalog.listTablesPagedGlobally(databaseNamePattern, null, maxResults, null);
        assertEquals(
                Math.min(maxResults, expectedTableNames.length), pagedTables.getElements().size());
        assertThat(pagedTables.getElements()).containsExactlyInAnyOrder(expectedTableNames);
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPagedGlobally(databaseNamePattern, "table%", null, null);
        assertEquals(4, pagedTables.getElements().size());
        assertThat(pagedTables.getElements())
                .containsExactlyInAnyOrder(
                        Identifier.create(databaseName, "table1"),
                        Identifier.create(databaseName, "table2"),
                        Identifier.create(databaseName, "table3"),
                        Identifier.create(databaseName, "table_name"));
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPagedGlobally(databaseNamePattern, "table_", null, null);
        assertTrue(pagedTables.getElements().isEmpty());
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPagedGlobally(databaseNamePattern, "table_%", null, null);
        assertEquals(1, pagedTables.getElements().size());
        assertThat(pagedTables.getElements())
                .containsExactlyInAnyOrder(Identifier.create(databaseName, "table_name"));
        assertNull(pagedTables.getNextPageToken());

        pagedTables = catalog.listTablesPagedGlobally(databaseNamePattern, "tabl_", null, null);
        assertTrue(pagedTables.getElements().isEmpty());
        assertNull(pagedTables.getNextPageToken());

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listTablesPagedGlobally(databaseNamePattern, "ta%le", null, null));

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listTablesPagedGlobally(databaseNamePattern, "%tale", null, null));
    }

    private String buildFullName(String database, String tableName) {
        return String.format("%s.%s", database, tableName);
    }

    @Test
    void testListViews() throws Exception {
        String databaseName = "views_paged_db";
        List<String> views;
        String[] viewNames = new String[] {"view1", "view2", "view3", "abd", "def", "opr", "xyz"};
        String[] sortedViewNames = Arrays.stream(viewNames).sorted().toArray(String[]::new);
        // List tables returns an empty list when there are no tables in the database
        restCatalog.createDatabase(databaseName, false);
        views = restCatalog.listViews(databaseName);
        assertThat(views).isEmpty();

        View view = buildView(databaseName);

        for (String viewName : viewNames) {
            restCatalog.createView(Identifier.create(databaseName, viewName), view, false);
        }

        // when maxResults is null or 0, the page length is set to a server configured value
        assertThat(restCatalog.listViews(databaseName)).containsExactly(sortedViewNames);
    }

    @Test
    public void testListViewsPaged() throws Exception {
        if (!supportsView()) {
            return;
        }

        // List views returns an empty list when there are no views in the database
        String databaseName = "views_paged_db";
        catalog.createDatabase(databaseName, false);
        PagedList<String> pagedViews = catalog.listViewsPaged(databaseName, null, null, null);
        assertThat(pagedViews.getElements()).isEmpty();
        assertNull(pagedViews.getNextPageToken());

        // List views paged returns a list with the names of all views in the database in all
        // catalogs except RestCatalog
        // even if the maxResults or pageToken is not null
        View view = buildView(databaseName);
        String[] viewNames = {"view1", "view2", "view3", "abd", "def", "opr", "view_name"};
        String[] sortedViewNames = Arrays.stream(viewNames).sorted().toArray(String[]::new);
        for (String viewName : viewNames) {
            catalog.createView(Identifier.create(databaseName, viewName), view, false);
        }

        pagedViews = catalog.listViewsPaged(databaseName, null, null, null);
        assertThat(pagedViews.getElements()).containsExactly(sortedViewNames);
        assertNull(pagedViews.getNextPageToken());

        int maxResults = 2;
        pagedViews = catalog.listViewsPaged(databaseName, maxResults, null, null);
        assertPagedViews(pagedViews, "abd", "def");
        assertEquals("def", pagedViews.getNextPageToken());

        pagedViews =
                catalog.listViewsPaged(
                        databaseName, maxResults, pagedViews.getNextPageToken(), null);
        assertPagedViews(pagedViews, "opr", "view1");
        assertEquals("view1", pagedViews.getNextPageToken());

        pagedViews =
                catalog.listViewsPaged(
                        databaseName, maxResults, pagedViews.getNextPageToken(), null);
        assertPagedViews(pagedViews, "view2", "view3");
        assertEquals("view3", pagedViews.getNextPageToken());

        maxResults = 8;
        String[] expectedViewNames = Arrays.stream(viewNames).sorted().toArray(String[]::new);
        pagedViews = catalog.listViewsPaged(databaseName, maxResults, null, null);
        assertPagedViews(pagedViews, expectedViewNames);
        assertNull(pagedViews.getNextPageToken());

        String pageToken = "view1";
        pagedViews = catalog.listViewsPaged(databaseName, maxResults, pageToken, null);
        assertPagedViews(pagedViews, "view2", "view3", "view_name");
        assertNull(pagedViews.getNextPageToken());

        // List views throws DatabaseNotExistException when the database does not exist
        final int finalMaxResults = 9;
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(
                        () ->
                                catalog.listViewsPaged(
                                        "non_existing_db", finalMaxResults, pageToken, null));

        pagedViews = catalog.listViewsPaged(databaseName, null, null, "view%");
        assertPagedViews(pagedViews, "view1", "view2", "view3", "view_name");
        assertNull(pagedViews.getNextPageToken());

        pagedViews = catalog.listViewsPaged(databaseName, null, null, "view_%");
        assertPagedViews(pagedViews, "view_name");
        assertNull(pagedViews.getNextPageToken());

        pagedViews = catalog.listViewsPaged(databaseName, null, null, "view_");
        assertTrue(pagedViews.getElements().isEmpty());
        assertNull(pagedViews.getNextPageToken());

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listViewsPaged(databaseName, null, null, "vi%ew"));

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listViewsPaged(databaseName, null, null, "%view"));
    }

    @Test
    public void testListViewDetailsPaged() throws Exception {
        // List view details returns an empty list when there are no views in the database
        String databaseName = "view_details_paged_db";
        catalog.createDatabase(databaseName, false);
        PagedList<View> pagedViewDetails =
                catalog.listViewDetailsPaged(databaseName, null, null, null);
        assertThat(pagedViewDetails.getElements()).isEmpty();
        assertNull(pagedViewDetails.getNextPageToken());

        String[] viewNames = {"view1", "view2", "view3", "abd", "def", "opr", "view_name"};
        View view = buildView(databaseName);
        for (String viewName : viewNames) {
            catalog.createView(Identifier.create(databaseName, viewName), view, false);
        }

        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, null, null, null);
        assertPagedViewDetails(pagedViewDetails, view, viewNames.length, viewNames);
        assertNull(pagedViewDetails.getNextPageToken());

        int maxResults = 2;
        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, maxResults, null, null);
        assertPagedViewDetails(pagedViewDetails, view, maxResults, "abd", "def");
        assertEquals("def", pagedViewDetails.getNextPageToken());

        pagedViewDetails =
                catalog.listViewDetailsPaged(
                        databaseName, maxResults, pagedViewDetails.getNextPageToken(), null);
        assertPagedViewDetails(pagedViewDetails, view, maxResults, "opr", "view1");
        assertEquals("view1", pagedViewDetails.getNextPageToken());

        pagedViewDetails =
                catalog.listViewDetailsPaged(
                        databaseName, maxResults, pagedViewDetails.getNextPageToken(), null);
        assertPagedViewDetails(pagedViewDetails, view, maxResults, "view2", "view3");
        assertEquals("view3", pagedViewDetails.getNextPageToken());

        pagedViewDetails =
                catalog.listViewDetailsPaged(
                        databaseName, maxResults, pagedViewDetails.getNextPageToken(), null);
        assertEquals(1, pagedViewDetails.getElements().size());
        assertNull(pagedViewDetails.getNextPageToken());

        maxResults = 8;
        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, maxResults, null, null);
        String[] expectedViewNames = Arrays.stream(viewNames).sorted().toArray(String[]::new);
        assertPagedViewDetails(
                pagedViewDetails,
                view,
                Math.min(maxResults, expectedViewNames.length),
                expectedViewNames);
        assertNull(pagedViewDetails.getNextPageToken());

        String pageToken = "view1";
        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, maxResults, pageToken, null);
        assertPagedViewDetails(pagedViewDetails, view, 3, "view2", "view3", "view_name");
        assertNull(pagedViewDetails.getNextPageToken());

        // List view details throws DatabaseNotExistException when the database does not exist
        final int finalMaxResults = maxResults;
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(
                        () ->
                                catalog.listViewDetailsPaged(
                                        "non_existing_db", finalMaxResults, pageToken, null));

        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, null, null, "view%");
        assertPagedViewDetails(pagedViewDetails, view, 4, "view1", "view2", "view3", "view_name");
        assertNull(pagedViewDetails.getNextPageToken());

        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, null, null, "view_");
        Assertions.assertTrue(pagedViewDetails.getElements().isEmpty());
        assertNull(pagedViewDetails.getNextPageToken());

        pagedViewDetails = catalog.listViewDetailsPaged(databaseName, null, null, "view_%");
        assertPagedViewDetails(pagedViewDetails, view, 1, "view_name");
        assertNull(pagedViewDetails.getNextPageToken());

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listViewDetailsPaged(databaseName, null, null, "vi%ew"));

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listViewDetailsPaged(databaseName, null, null, "%view"));
    }

    @Test
    public void testListViewsPagedGlobally() throws Exception {
        // list views paged globally returns an empty list when there are no views in the catalog

        PagedList<Identifier> pagedViews = catalog.listViewsPagedGlobally(null, null, null, null);
        assertThat(pagedViews.getElements()).isEmpty();
        assertNull(pagedViews.getNextPageToken());

        String databaseName = "list_views_paged_globally_db";
        String databaseName2 = "sample";
        String databaseNamePattern = "list_views_paged_globally%";
        String[] viewNames = {"view1", "view2", "view3", "abd", "def", "opr", "view_name"};
        prepareDataForListViewsPagedGlobally(databaseName, databaseName2, viewNames);

        Identifier[] expectedViewNames =
                Arrays.stream(viewNames)
                        .map(viewName -> Identifier.create(databaseName, viewName))
                        .toArray(Identifier[]::new);
        Identifier[] fullTableNames = Arrays.copyOf(expectedViewNames, viewNames.length + 1);
        fullTableNames[viewNames.length] = Identifier.create(databaseName2, "view1");

        pagedViews = catalog.listViewsPagedGlobally(databaseNamePattern, null, null, null);
        assertEquals(expectedViewNames.length, pagedViews.getElements().size());
        assertThat(pagedViews.getElements()).containsExactlyInAnyOrder(expectedViewNames);
        assertNull(pagedViews.getNextPageToken());

        assertListViewsPagedGloballyWithLoop(databaseNamePattern, expectedViewNames);
        assertListViewsPagedGloballyWithLoop(null, fullTableNames);

        assertListViewsPagedGloballyWithViewPattern(
                databaseName, databaseNamePattern, expectedViewNames);
    }

    protected void prepareDataForListViewsPagedGlobally(
            String databaseName, String databaseName2, String[] viewNames)
            throws Catalog.DatabaseAlreadyExistException, Catalog.DatabaseNotExistException,
                    Catalog.ViewAlreadyExistException {
        catalog.createDatabase(databaseName, false);
        catalog.createDatabase(databaseName2, false);

        View view = buildView(databaseName);
        for (String viewName : viewNames) {
            catalog.createView(Identifier.create(databaseName, viewName), view, false);
        }

        catalog.createView(Identifier.create(databaseName2, "view1"), view, false);
    }

    protected void assertListViewsPagedGloballyWithLoop(
            String databaseNamePattern, Identifier[] expectedViewNames) {
        int maxResults = 2;
        PagedList<Identifier> pagedViews;
        List<Identifier> views = new ArrayList<>();
        String pageToken = null;
        do {
            pagedViews =
                    catalog.listViewsPagedGlobally(
                            databaseNamePattern, null, maxResults, pageToken);
            pageToken = pagedViews.getNextPageToken();
            if (pagedViews.getElements() != null) {
                views.addAll(pagedViews.getElements());
            }
            if (pageToken == null
                    || pagedViews.getElements() == null
                    || pagedViews.getElements().isEmpty()) {
                break;
            }
        } while (StringUtils.isNotEmpty(pageToken));
        assertEquals(expectedViewNames.length, views.size());
        assertThat(views).containsExactlyInAnyOrder(expectedViewNames);
        assertNull(pagedViews.getNextPageToken());
    }

    protected void assertListViewsPagedGloballyWithViewPattern(
            String databaseName, String databaseNamePattern, Identifier[] expectedViewNames) {
        int maxResults = 8;
        PagedList<Identifier> pagedViews =
                catalog.listViewsPagedGlobally(databaseNamePattern, null, maxResults, null);
        assertEquals(
                Math.min(maxResults, expectedViewNames.length), pagedViews.getElements().size());
        assertThat(pagedViews.getElements()).containsExactlyInAnyOrder(expectedViewNames);
        assertNull(pagedViews.getNextPageToken());

        pagedViews = catalog.listViewsPagedGlobally(databaseNamePattern, "view%", null, null);
        assertEquals(4, pagedViews.getElements().size());
        assertThat(pagedViews.getElements())
                .containsExactlyInAnyOrder(
                        Identifier.create(databaseName, "view1"),
                        Identifier.create(databaseName, "view2"),
                        Identifier.create(databaseName, "view3"),
                        Identifier.create(databaseName, "view_name"));
        assertNull(pagedViews.getNextPageToken());

        pagedViews = catalog.listViewsPagedGlobally(databaseNamePattern, "view_", null, null);
        assertTrue(pagedViews.getElements().isEmpty());
        assertNull(pagedViews.getNextPageToken());

        pagedViews = catalog.listViewsPagedGlobally(databaseNamePattern, "view_%", null, null);
        assertEquals(1, pagedViews.getElements().size());
        assertThat(pagedViews.getElements())
                .containsExactlyInAnyOrder(Identifier.create(databaseName, "view_name"));
        assertNull(pagedViews.getNextPageToken());

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listViewsPagedGlobally(databaseNamePattern, "vi%ew", null, null));

        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listViewsPagedGlobally(databaseNamePattern, "%view", null, null));
    }

    @Test
    void testListPartitionsWhenMetastorePartitionedIsTrue() throws Exception {
        if (!supportPartitions()) {
            return;
        }

        String branchName = "test_branch";
        Identifier identifier = Identifier.create("test_db", "test_table");
        Identifier branchIdentifier = new Identifier("test_db", "test_table", branchName);
        assertThrows(
                Catalog.TableNotExistException.class, () -> restCatalog.listPartitions(identifier));
        restCatalog.createDatabase(identifier.getDatabaseName(), true);
        restCatalog.createTable(
                identifier,
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "col1", DataTypes.INT()),
                                new DataField(1, "dt", DataTypes.STRING())),
                        Arrays.asList("dt"),
                        Collections.emptyList(),
                        ImmutableMap.of(METASTORE_PARTITIONED_TABLE.key(), "" + true),
                        ""),
                true);
        List<Partition> result = catalog.listPartitions(identifier);
        assertEquals(0, result.size());
        List<Map<String, String>> partitionSpecs =
                Arrays.asList(singletonMap("dt", "20250101"), singletonMap("dt", "20250102"));
        restCatalog.createBranch(identifier, branchName, null);

        BatchWriteBuilder writeBuilder = catalog.getTable(branchIdentifier).newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (Map<String, String> partitionSpec : partitionSpecs) {
                write.write(GenericRow.of(0, BinaryString.fromString(partitionSpec.get("dt"))));
            }
            commit.commit(write.prepareCommit());
        }
        assertThat(catalog.listPartitions(branchIdentifier).stream().map(Partition::spec))
                .containsExactlyInAnyOrder(partitionSpecs.get(0), partitionSpecs.get(1));
    }

    @Test
    void testListPartitionsFromFile() throws Exception {
        Identifier identifier = Identifier.create("test_db", "test_table");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        List<Partition> result = catalog.listPartitions(identifier);
        assertEquals(0, result.size());
    }

    @Test
    void testCreatePartitionsForCatalogManagedFormatTablePartitions() throws Exception {
        Identifier identifier = Identifier.create("format_partition_db", "catalog_partition_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .option(METASTORE_PARTITIONED_TABLE.key(), "true")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .build(),
                false);

        List<Map<String, String>> partitionSpecs =
                Arrays.asList(singletonMap("dt", "20260714"), singletonMap("dt", "20260715"));
        CreatePartitionsResponse response =
                restCatalog
                        .api()
                        .createPartitions(identifier, partitionSpecs, true, null, false, null);

        assertThat(response.getCreated()).containsExactlyInAnyOrderElementsOf(partitionSpecs);
        assertThat(response.getExisted()).isEmpty();

        catalog.createPartitions(identifier, partitionSpecs);
        catalog.createPartitions(identifier, partitionSpecs);

        List<Map<String, String>> conflictingSpecs =
                Arrays.asList(partitionSpecs.get(0), singletonMap("dt", "20260716"));
        assertThatThrownBy(
                        () ->
                                restCatalog
                                        .api()
                                        .createPartitions(
                                                identifier,
                                                conflictingSpecs,
                                                false,
                                                null,
                                                false,
                                                null))
                .isInstanceOf(AlreadyExistsException.class)
                .hasMessageContaining("dt=20260714");

        assertThat(catalog.listPartitions(identifier).stream().map(Partition::spec))
                .containsExactlyInAnyOrderElementsOf(partitionSpecs);
    }

    @Test
    void testDropPartitionsForCatalogManagedFormatTablePartitions() throws Exception {
        Identifier identifier =
                Identifier.create("format_partition_db", "catalog_partition_drop_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .option(METASTORE_PARTITIONED_TABLE.key(), "true")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .build(),
                false);

        List<Map<String, String>> partitionSpecs =
                Arrays.asList(singletonMap("dt", "20260714"), singletonMap("dt", "20260715"));
        catalog.createPartitions(identifier, partitionSpecs);

        DropPartitionsResponse response =
                restCatalog
                        .api()
                        .dropPartitions(
                                identifier,
                                Arrays.asList(
                                        singletonMap("dt", "20260714"),
                                        singletonMap("dt", "20260799")),
                                true);
        assertThat(response.getDropped()).containsExactly(singletonMap("dt", "20260714"));
        assertThat(response.getMissing()).containsExactly(singletonMap("dt", "20260799"));
        assertThat(catalog.listPartitions(identifier).stream().map(Partition::spec))
                .containsExactly(singletonMap("dt", "20260715"));

        // Catalog contract: dropPartitions ignores non-existent partitions and unregisters
        // metadata only (no data deletion on the server).
        catalog.dropPartitions(
                identifier,
                Arrays.asList(singletonMap("dt", "20260715"), singletonMap("dt", "20260799")));
        assertThat(catalog.listPartitions(identifier)).isEmpty();

        assertThatThrownBy(
                        () ->
                                restCatalog
                                        .api()
                                        .dropPartitions(
                                                identifier,
                                                singletonList(singletonMap("dt", "20260799")),
                                                false))
                .isInstanceOf(NoSuchResourceException.class)
                .hasMessageContaining("dt=20260799");
    }

    @Test
    void testDropPartitionsLoadsNonManagedTableOnce() throws Exception {
        Identifier identifier = Identifier.create("test_db", "drop_partition_table");
        createTable(identifier, emptyMap(), singletonList("col1"));
        RESTCatalog catalogSpy = Mockito.spy(restCatalog);

        catalogSpy.dropPartitions(identifier, singletonList(singletonMap("col1", "20260717")));

        Mockito.verify(catalogSpy, Mockito.times(1)).getTable(identifier);
    }

    @Test
    void testCatalogManagedPartitionCommitAndScanMatchesFileSystemMode() throws Exception {
        Identifier identifier =
                Identifier.create("format_partition_db", "catalog_partition_scan_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .option(METASTORE_PARTITIONED_TABLE.key(), "true")
                        .option(CoreOptions.FILE_FORMAT.key(), "csv")
                        .column("id", DataTypes.INT())
                        .column("year", DataTypes.INT())
                        .column("month", DataTypes.INT())
                        .partitionKeys("year", "month")
                        .build(),
                false);

        FormatTable managedTable = (FormatTable) catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = managedTable.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, 2024, 10));
            write.write(GenericRow.of(2, 2025, 10));
            write.write(GenericRow.of(3, 2025, 11));
            commit.commit(write.prepareCommit());
        }

        List<Map<String, String>> registeredPartitions =
                Arrays.asList(
                        ImmutableMap.of("year", "2024", "month", "10"),
                        ImmutableMap.of("year", "2025", "month", "10"),
                        ImmutableMap.of("year", "2025", "month", "11"));
        assertThat(catalog.listPartitions(identifier).stream().map(Partition::spec))
                .containsExactlyInAnyOrderElementsOf(registeredPartitions);
        // The table carries the catalog partition metadata its scan reads from.
        assertThat(managedTable.partitionManager()).isNotNull();

        Map<String, String> fileSystemOptions = new HashMap<>(managedTable.options());
        fileSystemOptions.put(METASTORE_PARTITIONED_TABLE.key(), "false");
        FormatTable fileSystemTable =
                FormatTable.builder()
                        .fileIO(managedTable.fileIO())
                        .identifier(Identifier.create("format_partition_db", "filesystem_scan"))
                        .rowType(managedTable.rowType())
                        .partitionKeys(managedTable.partitionKeys())
                        .location(managedTable.location())
                        .format(managedTable.format())
                        .options(fileSystemOptions)
                        .catalogContext(managedTable.catalogContext())
                        .build();

        Map<String, String> partitionFilter = singletonMap("year", "2025");
        List<InternalRow> readFromCatalog = read(managedTable, null, null, partitionFilter, null);
        // Assert the rows themselves first: comparing the two reads alone would also pass if
        // both stopped returning anything.
        assertThat(readFromCatalog)
                .extracting(row -> row.getInt(0) + "," + row.getInt(1) + "," + row.getInt(2))
                .containsExactlyInAnyOrder("2,2025,10", "3,2025,11");
        assertThat(readFromCatalog)
                .containsExactlyInAnyOrderElementsOf(
                        read(fileSystemTable, null, null, partitionFilter, null));
    }

    @Test
    void testListPartitions() throws Exception {
        innerTestListPartitions(true);
    }

    @Test
    void testListPartitionsNonMetastore() throws Exception {
        innerTestListPartitions(false);
    }

    private void innerTestListPartitions(boolean metastore) throws Exception {
        if (!supportPartitions()) {
            return;
        }
        List<Map<String, String>> partitionSpecs =
                Arrays.asList(
                        singletonMap("dt", "20250101"),
                        singletonMap("dt", "20250102"),
                        singletonMap("dt", "20240102"),
                        singletonMap("dt", "20260101"),
                        singletonMap("dt", "20250104"),
                        singletonMap("dt", "20250103"));
        Map[] sortedSpecs =
                partitionSpecs.stream()
                        .sorted((o1, o2) -> o2.get("dt").compareTo(o1.get("dt")))
                        .toArray(Map[]::new);

        String databaseName = "partitions_db" + metastore;
        Identifier identifier = Identifier.create(databaseName, "table");
        Schema schema =
                Schema.newBuilder()
                        .option(METASTORE_PARTITIONED_TABLE.key(), Boolean.toString(metastore))
                        .option(METASTORE_TAG_TO_PARTITION.key(), "dt")
                        .column("col", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .build();

        restCatalog.createDatabase(databaseName, true);
        restCatalog.createTable(identifier, schema, true);

        BatchWriteBuilder writeBuilder = catalog.getTable(identifier).newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (Map<String, String> partitionSpec : partitionSpecs) {
                write.write(GenericRow.of(0, BinaryString.fromString(partitionSpec.get("dt"))));
            }
            commit.commit(write.prepareCommit());
        }

        List<Partition> restPartitions = restCatalog.listPartitions(identifier);
        if (metastore) {
            assertThat(restPartitions.stream().map(Partition::spec)).containsExactly(sortedSpecs);
        } else {
            assertThat(restPartitions.stream().map(Partition::spec))
                    .containsExactlyInAnyOrder(sortedSpecs);
        }
    }

    @Test
    public void testListPartitionsPaged() throws Exception {
        if (!supportPartitions()) {
            return;
        }

        String databaseName = "partitions_paged_db";
        List<Map<String, String>> partitionSpecs =
                Arrays.asList(
                        singletonMap("dt", "20250101"),
                        singletonMap("dt", "20250102"),
                        singletonMap("dt", "20240102"),
                        singletonMap("dt", "20260101"),
                        singletonMap("dt", "20250104"),
                        singletonMap("dt", "20250103"),
                        singletonMap("dt", "2025010_test"));
        catalog.dropDatabase(databaseName, true, true);
        catalog.createDatabase(databaseName, true);
        Identifier identifier = Identifier.create(databaseName, "table");

        assertThrows(
                Catalog.TableNotExistException.class,
                () -> catalog.listPartitionsPaged(identifier, 10, "dt=20250101", null));

        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .option(METASTORE_PARTITIONED_TABLE.key(), "true")
                        .option(METASTORE_TAG_TO_PARTITION.key(), "dt")
                        .column("col", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .build(),
                true);

        BatchWriteBuilder writeBuilder = catalog.getTable(identifier).newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (Map<String, String> partitionSpec : partitionSpecs) {
                write.write(GenericRow.of(0, BinaryString.fromString(partitionSpec.get("dt"))));
            }
            commit.commit(write.prepareCommit());
        }
        PagedList<Partition> pagedPartitions =
                catalog.listPartitionsPaged(identifier, null, null, null);
        Map[] sortedSpecs =
                partitionSpecs.stream()
                        .sorted((o1, o2) -> o2.get("dt").compareTo(o1.get("dt")))
                        .toArray(Map[]::new);
        assertPagedPartitions(pagedPartitions, partitionSpecs.size(), sortedSpecs);

        int maxResults = 2;
        pagedPartitions = catalog.listPartitionsPaged(identifier, maxResults, null, null);
        assertPagedPartitions(pagedPartitions, maxResults, sortedSpecs[0], sortedSpecs[1]);
        assertEquals(sortedSpecs[1].toString(), "{" + pagedPartitions.getNextPageToken() + "}");

        pagedPartitions =
                catalog.listPartitionsPaged(
                        identifier, maxResults, pagedPartitions.getNextPageToken(), null);
        assertPagedPartitions(pagedPartitions, maxResults, sortedSpecs[2], sortedSpecs[3]);
        assertEquals(sortedSpecs[3].toString(), "{" + pagedPartitions.getNextPageToken() + "}");

        pagedPartitions =
                catalog.listPartitionsPaged(
                        identifier, maxResults, pagedPartitions.getNextPageToken(), null);
        assertPagedPartitions(pagedPartitions, maxResults, sortedSpecs[4], sortedSpecs[5]);
        assertEquals(sortedSpecs[5].toString(), "{" + pagedPartitions.getNextPageToken() + "}");

        pagedPartitions =
                catalog.listPartitionsPaged(
                        identifier, maxResults, pagedPartitions.getNextPageToken(), null);
        assertPagedPartitions(pagedPartitions, 1, sortedSpecs[6]);
        assertNull(pagedPartitions.getNextPageToken());

        maxResults = 8;
        pagedPartitions = catalog.listPartitionsPaged(identifier, maxResults, null, null);

        assertPagedPartitions(
                pagedPartitions, Math.min(maxResults, partitionSpecs.size()), sortedSpecs);
        assertNull(pagedPartitions.getNextPageToken());

        pagedPartitions = catalog.listPartitionsPaged(identifier, maxResults, null, "dt=2025");
        assertTrue(pagedPartitions.getElements().isEmpty());
        assertNull(pagedPartitions.getNextPageToken());

        pagedPartitions = catalog.listPartitionsPaged(identifier, maxResults, null, "dt=2025%");
        assertPagedPartitions(
                pagedPartitions,
                5,
                partitionSpecs.get(6),
                partitionSpecs.get(4),
                partitionSpecs.get(5),
                partitionSpecs.get(1),
                partitionSpecs.get(0));
        assertNull(pagedPartitions.getNextPageToken());

        pagedPartitions = catalog.listPartitionsPaged(identifier, maxResults, null, "dt=2025010_%");
        assertPagedPartitions(pagedPartitions, 1, partitionSpecs.get(6));
        assertNull(pagedPartitions.getNextPageToken());

        pagedPartitions = catalog.listPartitionsPaged(identifier, maxResults, null, "dt=2025010_");
        assertTrue(pagedPartitions.getElements().isEmpty());
        assertNull(pagedPartitions.getNextPageToken());

        assertThrows(
                BadRequestException.class,
                () -> catalog.listPartitionsPaged(identifier, null, null, "dt=%0101"));

        assertThrows(
                BadRequestException.class,
                () -> catalog.listPartitionsPaged(identifier, null, null, "dt=01%01"));
    }

    @Test
    public void testListPartitionsByFilterPaged() throws Exception {
        if (!supportPartitions()) {
            return;
        }

        String databaseName = "partitions_filter_db";
        List<Map<String, String>> partitionSpecs =
                Arrays.asList(
                        singletonMap("dt", "20250101"),
                        singletonMap("dt", "20250102"),
                        singletonMap("dt", "20250103"),
                        singletonMap("dt", "20260101"));
        Schema schema =
                Schema.newBuilder()
                        .option(METASTORE_PARTITIONED_TABLE.key(), "true")
                        .option(METASTORE_TAG_TO_PARTITION.key(), "dt")
                        .column("col", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .build();
        PredicateBuilder builder =
                new PredicateBuilder(
                        RowType.of(
                                new org.apache.paimon.types.DataType[] {DataTypes.STRING()},
                                new String[] {"dt"}));
        Predicate range =
                PredicateBuilder.and(
                        builder.greaterOrEqual(0, BinaryString.fromString("20250101")),
                        builder.lessThan(0, BinaryString.fromString("20260101")));
        catalog.dropDatabase(databaseName, true, true);
        catalog.createDatabase(databaseName, true);
        Identifier identifier = Identifier.create(databaseName, "table");
        assertThrows(
                Catalog.TableNotExistException.class,
                () -> catalog.listPartitionsByFilterPaged(identifier, range, 2, null, "dt=2025%"));
        catalog.createTable(identifier, schema, true);
        BatchWriteBuilder writeBuilder = catalog.getTable(identifier).newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (Map<String, String> partitionSpec : partitionSpecs) {
                write.write(GenericRow.of(0, BinaryString.fromString(partitionSpec.get("dt"))));
            }
            commit.commit(write.prepareCommit());
        }

        String distractorDatabase = databaseName + "_other";
        catalog.dropDatabase(distractorDatabase, true, true);
        catalog.createDatabase(distractorDatabase, true);
        Identifier distractor = Identifier.create(distractorDatabase, identifier.getObjectName());
        catalog.createTable(distractor, schema, true);
        catalog.createPartitions(distractor, singletonList(singletonMap("dt", "20250104")));

        // The predicate goes on the wire as its own JSON serialization; the server evaluates
        // the very same tree the scan would evaluate locally.
        PagedList<Partition> firstPage =
                catalog.listPartitionsByFilterPaged(identifier, range, 2, null, "dt=2025%");
        assertThat(firstPage.getElements())
                .extracting(partition -> partition.spec().get("dt"))
                .containsExactly("20250103", "20250102");
        assertThat(firstPage.getNextPageToken()).isEqualTo("dt=20250102");

        PagedList<Partition> secondPage =
                catalog.listPartitionsByFilterPaged(
                        identifier, range, 2, firstPage.getNextPageToken(), "dt=2025%");
        assertThat(secondPage.getElements())
                .extracting(partition -> partition.spec().get("dt"))
                .containsExactly("20250101");
        assertThat(secondPage.getNextPageToken()).isNull();

        // A predicate the server cannot re-anchor (unknown column) counts as always-true: the
        // response is a superset of the matching partitions and the client keeps filtering
        // locally.
        PredicateBuilder unknownColumn =
                new PredicateBuilder(
                        RowType.of(
                                new org.apache.paimon.types.DataType[] {DataTypes.STRING()},
                                new String[] {"nope"}));
        assertThat(
                        catalog.listPartitionsByFilterPaged(
                                        identifier,
                                        unknownColumn.equal(0, BinaryString.fromString("x")),
                                        null,
                                        null,
                                        null)
                                .getElements())
                .extracting(Partition::spec)
                .containsExactlyInAnyOrderElementsOf(partitionSpecs);
    }

    @Test
    public void testListPartitionsPagedWithMultiLevel() throws Exception {
        if (!supportPartitions()) {
            return;
        }

        String databaseName = "partitions_paged_db";
        Map<String, String> partitionSpec =
                new HashMap<String, String>() {
                    {
                        put("dt", "20250101");
                        put("col", "0");
                    }
                };

        Map<String, String> partitionSpec2 =
                new HashMap<String, String>() {
                    {
                        put("dt", "20250102");
                        put("col", "0");
                    }
                };
        List<Map<String, String>> partitionSpecs = Arrays.asList(partitionSpec, partitionSpec2);
        catalog.dropDatabase(databaseName, true, true);
        catalog.createDatabase(databaseName, true);
        Identifier identifier = Identifier.create(databaseName, "table");

        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .option(METASTORE_PARTITIONED_TABLE.key(), "true")
                        .option(METASTORE_TAG_TO_PARTITION.key(), "dt")
                        .column("col", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt", "col")
                        .build(),
                true);

        BatchWriteBuilder writeBuilder = catalog.getTable(identifier).newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (Map<String, String> partition : partitionSpecs) {
                write.write(GenericRow.of(0, BinaryString.fromString(partition.get("dt"))));
            }
            commit.commit(write.prepareCommit());
        }
        PagedList<Partition> pagedPartitions =
                catalog.listPartitionsPaged(identifier, null, null, "dt=20250101/col=0");
        assertPagedPartitions(pagedPartitions, 1, partitionSpecs.get(0));

        pagedPartitions = catalog.listPartitionsPaged(identifier, null, null, "dt=20250102%");
        assertPagedPartitions(pagedPartitions, 1, partitionSpecs.get(1));
    }

    @Test
    public void testListPartitionsByNamesExceedsLimit() throws Exception {
        if (!supportPartitions()) {
            return;
        }

        String databaseName = "partitions_by_names_limit_db";
        catalog.dropDatabase(databaseName, true, true);
        catalog.createDatabase(databaseName, true);
        Identifier identifier = Identifier.create(databaseName, "table");

        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .option(METASTORE_PARTITIONED_TABLE.key(), "true")
                        .option(METASTORE_TAG_TO_PARTITION.key(), "dt")
                        .column("col", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .build(),
                true);

        // Create a list with more than 1000 partition specs
        List<Map<String, String>> tooManySpecs = new ArrayList<>();
        for (int i = 0; i < 1001; i++) {
            tooManySpecs.add(singletonMap("dt", String.format("202501%04d", i)));
        }

        // Should throw IllegalArgumentException
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.listPartitionsByNames(identifier, tooManySpecs));
    }

    @Test
    void testPartitionExpire() throws Exception {
        // create table
        Identifier identifier = Identifier.create("test_db", "test_partition_expire");
        Map<String, String> options = new HashMap<>();
        options.put(PARTITION_EXPIRATION_STRATEGY.key(), "update-time");
        options.put(PARTITION_EXPIRATION_TIME.key(), "1 ms");
        options.put(END_INPUT_CHECK_PARTITION_EXPIRE.key(), "TRUE");
        options.put(METASTORE_PARTITIONED_TABLE.key(), "TRUE");
        createTable(identifier, options, Lists.newArrayList("col1"));

        // write and expire table
        Table table =
                catalog.getTable(identifier)
                        .copy(singletonMap(COMMIT_USER_PREFIX.key(), "my_user"));
        batchWrite(table, Arrays.asList(1, 2, 3));
        Thread.sleep(1000);
        batchWrite(table, Arrays.asList(4, 5, 6));
        Snapshot snapshot = table.latestSnapshot().get();
        assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertThat(snapshot.commitUser()).startsWith("my_user");
    }

    @Test
    void testRefreshFileIO() throws Exception {
        this.catalog = newRestCatalogWithDataToken();
        List<Identifier> identifiers =
                Lists.newArrayList(
                        Identifier.create("test_db_a", "test_table_a"),
                        Identifier.create("test_db_b", "test_table_b"),
                        Identifier.create("test_db_c", "test_table_c"));
        for (Identifier identifier : identifiers) {
            createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
            FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(identifier);
            assertEquals(true, fileStoreTable.fileIO().exists(fileStoreTable.location()));

            RESTTokenFileIO fileIO = (RESTTokenFileIO) fileStoreTable.fileIO();
            RESTToken fileDataToken = fileIO.validToken();
            RESTToken serverDataToken = getDataTokenFromRestServer(identifier);
            assertEquals(serverDataToken, fileDataToken);

            // Test system table FileIO refresh
            Identifier systemTableIdentifier =
                    Identifier.create(
                            identifier.getDatabaseName(), identifier.getTableName() + "$snapshots");
            Table systemTable = catalog.getTable(systemTableIdentifier);

            // Verify system table uses the same FileIO as origin table
            assertThat(systemTable.fileIO()).isInstanceOf(RESTTokenFileIO.class);
            RESTTokenFileIO systemTableFileIO = (RESTTokenFileIO) systemTable.fileIO();
            RESTToken systemTableToken = systemTableFileIO.validToken();
            assertEquals(serverDataToken, systemTableToken);
        }
    }

    @Test
    void testValidToken() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(DLF_OSS_ENDPOINT.key(), "test-endpoint");
        this.catalog = newRestCatalogWithDataToken(options);
        Identifier identifier =
                Identifier.create("test_data_token", "table_for_testing_valid_token");
        RESTToken expiredDataToken =
                new RESTToken(
                        ImmutableMap.of("akId", "akId", "akSecret", UUID.randomUUID().toString()),
                        System.currentTimeMillis() + 3600_000L);
        setDataTokenToRestServerForMock(identifier, expiredDataToken);
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(identifier);
        RESTTokenFileIO fileIO = (RESTTokenFileIO) fileStoreTable.fileIO();
        RESTToken fileDataToken = fileIO.validToken();
        assertEquals("test-endpoint", fileDataToken.token().get("fs.oss.endpoint"));
    }

    @Test
    void testValidTokenWithIOCacheEnabled() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(IO_CACHE_ENABLED.key(), "true");
        this.catalog = newRestCatalogWithDataToken(options);
        Identifier identifier =
                Identifier.create("test_data_token", "table_for_testing_io_cache_enabled");
        RESTToken expiredDataToken =
                new RESTToken(
                        ImmutableMap.of("akId", "akId", "akSecret", UUID.randomUUID().toString()),
                        System.currentTimeMillis() + 3600_000L);
        setDataTokenToRestServerForMock(identifier, expiredDataToken);
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(identifier);
        RESTTokenFileIO fileIO = (RESTTokenFileIO) fileStoreTable.fileIO();
        RESTToken fileDataToken = fileIO.validToken();

        // Verify IO_CACHE_ENABLED is merged into token
        assertEquals("true", fileDataToken.token().get(IO_CACHE_ENABLED.key()));
    }

    @Test
    void testRefreshFileIOWhenExpired() throws Exception {
        this.catalog = newRestCatalogWithDataToken();
        Identifier identifier =
                Identifier.create("test_data_token", "table_for_testing_date_token");
        RESTToken expiredDataToken =
                new RESTToken(
                        ImmutableMap.of("akId", "akId", "akSecret", UUID.randomUUID().toString()),
                        System.currentTimeMillis() + 3600_000L);
        setDataTokenToRestServerForMock(identifier, expiredDataToken);
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(identifier);
        RESTTokenFileIO fileIO = (RESTTokenFileIO) fileStoreTable.fileIO();
        RESTToken fileDataToken = fileIO.validToken();
        assertEquals(expiredDataToken, fileDataToken);
        RESTToken newDataToken =
                new RESTToken(
                        ImmutableMap.of("akId", "akId", "akSecret", UUID.randomUUID().toString()),
                        System.currentTimeMillis() + 4000_000L);
        setDataTokenToRestServerForMock(identifier, newDataToken);
        RESTToken nextFileDataToken = fileIO.validToken();
        assertEquals(newDataToken, nextFileDataToken);
        assertEquals(true, nextFileDataToken.expireAtMillis() - fileDataToken.expireAtMillis() > 0);

        // Test system table FileIO refresh when expired
        Identifier systemTableIdentifier =
                Identifier.create(
                        identifier.getDatabaseName(), identifier.getTableName() + "$snapshots");
        Table systemTable = catalog.getTable(systemTableIdentifier);

        // Verify system table FileIO can refresh token properly
        assertThat(systemTable.fileIO()).isInstanceOf(RESTTokenFileIO.class);
        RESTTokenFileIO systemTableFileIO = (RESTTokenFileIO) systemTable.fileIO();

        // Set an even newer token to test refresh
        RESTToken newerDataToken =
                new RESTToken(
                        ImmutableMap.of("akId", "akId", "akSecret", UUID.randomUUID().toString()),
                        System.currentTimeMillis() + 5000_000L);
        setDataTokenToRestServerForMock(identifier, newerDataToken);

        // Verify system table can get the newest token
        RESTToken systemTableRefreshedToken = systemTableFileIO.validToken();
        assertEquals(newerDataToken, systemTableRefreshedToken);
        assertEquals(
                true,
                systemTableRefreshedToken.expireAtMillis() - nextFileDataToken.expireAtMillis()
                        > 0);

        // Test with different system table types
        Identifier manifestsTableIdentifier =
                Identifier.create(
                        identifier.getDatabaseName(), identifier.getTableName() + "$manifests");
        Table manifestsTable = catalog.getTable(manifestsTableIdentifier);
        assertThat(manifestsTable.fileIO()).isInstanceOf(RESTTokenFileIO.class);
        RESTTokenFileIO manifestsTableFileIO = (RESTTokenFileIO) manifestsTable.fileIO();
        RESTToken manifestsTableToken = manifestsTableFileIO.validToken();
        assertEquals(newerDataToken, manifestsTableToken);
    }

    @Test
    void testSnapshotFromREST() throws Exception {
        RESTCatalog catalog = (RESTCatalog) this.catalog;
        Identifier hasSnapshotTableIdentifier = Identifier.create("test_db_a", "my_snapshot_table");

        assertThrows(
                Catalog.TableNotExistException.class,
                () -> restCatalog.loadSnapshot(hasSnapshotTableIdentifier));

        assertThrows(
                Catalog.TableNotExistException.class,
                () ->
                        restCatalog.commitSnapshot(
                                hasSnapshotTableIdentifier,
                                "",
                                null,
                                createSnapshotWithMillis(1L, System.currentTimeMillis()),
                                new ArrayList<>()));

        createTable(hasSnapshotTableIdentifier, Maps.newHashMap(), Lists.newArrayList("col1"));

        assertThrows(
                Catalog.TableNotExistException.class,
                () ->
                        restCatalog.commitSnapshot(
                                hasSnapshotTableIdentifier,
                                "unknown_id",
                                null,
                                createSnapshotWithMillis(1L, System.currentTimeMillis()),
                                new ArrayList<>()));

        long id = 10086;
        long millis = System.currentTimeMillis();
        updateSnapshotOnRestServer(
                hasSnapshotTableIdentifier, createSnapshotWithMillis(id, millis), 1, 2, 3, 4);
        Optional<TableSnapshot> snapshot = catalog.loadSnapshot(hasSnapshotTableIdentifier);
        assertThat(snapshot).isPresent();
        assertThat(snapshot.get().snapshot().id()).isEqualTo(id);
        assertThat(snapshot.get().snapshot().timeMillis()).isEqualTo(millis);
        assertThat(snapshot.get().recordCount()).isEqualTo(1);
        assertThat(snapshot.get().fileSizeInBytes()).isEqualTo(2);
        assertThat(snapshot.get().fileCount()).isEqualTo(3);
        assertThat(snapshot.get().lastFileCreationTime()).isEqualTo(4);

        // drop table then create table
        catalog.dropTable(hasSnapshotTableIdentifier, true);
        createTable(hasSnapshotTableIdentifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        snapshot = catalog.loadSnapshot(hasSnapshotTableIdentifier);
        assertThat(snapshot).isEmpty();
        updateSnapshotOnRestServer(
                hasSnapshotTableIdentifier, createSnapshotWithMillis(id, millis), 5, 6, 7, 8);
        snapshot = catalog.loadSnapshot(hasSnapshotTableIdentifier);
        assertThat(snapshot.get().recordCount()).isEqualTo(5);

        // test no snapshot
        catalog.loadSnapshot(hasSnapshotTableIdentifier);
        createTable(hasSnapshotTableIdentifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        Identifier noSnapshotTableIdentifier = Identifier.create("test_db_a_1", "unknown");
        createTable(noSnapshotTableIdentifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        snapshot = catalog.loadSnapshot(noSnapshotTableIdentifier);
        assertThat(snapshot).isEmpty();
    }

    @Test
    void testCommitSnapshotChecksBaseUuid() throws Exception {
        RESTCatalogServer.commitSuccessThrowException = false;
        Identifier identifier = Identifier.create("test_db_a", "snapshot_uuid_commit");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        Table table = catalog.getTable(identifier);

        Snapshot first = createSnapshotWithMillis(1L, System.currentTimeMillis());
        assertThat(
                        restCatalog.commitSnapshot(
                                identifier, table.uuid(), null, first, Collections.emptyList()))
                .isTrue();

        Snapshot second = createSnapshotWithMillis(2L, System.currentTimeMillis());
        assertThat(
                        restCatalog.commitSnapshot(
                                identifier,
                                table.uuid(),
                                "wrong-base-snapshot-uuid",
                                second,
                                Collections.emptyList()))
                .isFalse();
        assertThat(
                        restCatalog.commitSnapshot(
                                identifier,
                                table.uuid(),
                                first.uuid(),
                                second,
                                Collections.emptyList()))
                .isTrue();
        assertThat(restCatalog.loadSnapshot(identifier).get().snapshot()).isEqualTo(second);
    }

    @Test
    public void testTableRollback() throws Exception {
        Identifier identifier = Identifier.create("test_rollback", "table_for_rollback");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        StreamTableWrite write = table.newWrite("commitUser");
        StreamTableCommit commit = table.newCommit("commitUser");
        for (int i = 0; i < 10; i++) {
            GenericRow record = GenericRow.of(i);
            write.write(record);
            commit.commit(i, write.prepareCommit(false, i));
            table.createTag("tag-" + (i + 1));
        }
        write.close();
        commit.close();

        // rollback to snapshot 4
        long rollbackToSnapshotId = 4;
        table.rollbackTo(rollbackToSnapshotId);
        assertThat(table.snapshotManager().snapshot(rollbackToSnapshotId))
                .isEqualTo(restCatalog.loadSnapshot(identifier).get().snapshot());
        assertThat(table.tagManager().tagExists("tag-" + (rollbackToSnapshotId + 2))).isFalse();
        assertThat(table.snapshotManager().snapshotExists(rollbackToSnapshotId + 1)).isFalse();
        assertThrows(
                IllegalArgumentException.class, () -> table.rollbackTo(rollbackToSnapshotId + 1));

        // rollback to snapshot 3
        String rollbackToTagName = "tag-" + (rollbackToSnapshotId - 1);
        table.rollbackTo(rollbackToTagName);
        Snapshot tagSnapshot = table.tagManager().getOrThrow(rollbackToTagName).trimToSnapshot();
        assertThat(tagSnapshot).isEqualTo(restCatalog.loadSnapshot(identifier).get().snapshot());

        // rollback to snapshot 2 from snapshot
        assertThatThrownBy(() -> catalog.rollbackTo(identifier, null, Instant.snapshot(2L), 4L))
                .hasMessageContaining("Latest snapshot 3 is not 4");
        catalog.rollbackTo(identifier, null, Instant.snapshot(2L), 3L);
        assertThat(table.latestSnapshot().get().id()).isEqualTo(2);
    }

    @Test
    public void testRollbackSchema() throws Exception {
        Identifier identifier = Identifier.create("test_rollback_schema", "table_for_schema");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));

        // get initial schema id
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        SchemaManager schemaManager = new FileSystemSchemaManager(table.fileIO(), table.location());
        long firstSchemaId = schemaManager.latest().get().id();

        // evolve schema
        catalog.alterTable(identifier, SchemaChange.setOption("aa", "bb"), false);
        long secondSchemaId = schemaManager.latest().get().id();
        assertThat(secondSchemaId).isEqualTo(firstSchemaId + 1);

        // rollback schema to first version
        catalog.rollbackSchema(identifier, firstSchemaId);
        assertThat(schemaManager.latest().get().id()).isEqualTo(firstSchemaId);
        assertThat(schemaManager.schemaExists(secondSchemaId)).isFalse();

        // rollback to non-existent schema should fail
        assertThatThrownBy(() -> catalog.rollbackSchema(identifier, 999))
                .isInstanceOf(Exception.class);
    }

    @Test
    public void testRollbackSchemaFromTable() throws Exception {
        Identifier identifier =
                Identifier.create("test_rollback_schema", "table_for_schema_from_table");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));

        // get initial schema id
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        SchemaManager schemaManager = new FileSystemSchemaManager(table.fileIO(), table.location());
        long firstSchemaId = schemaManager.latest().get().id();

        // evolve schema
        catalog.alterTable(identifier, SchemaChange.setOption("aa", "bb"), false);
        long secondSchemaId = schemaManager.latest().get().id();
        assertThat(secondSchemaId).isEqualTo(firstSchemaId + 1);

        // rollback schema to first version
        table.rollbackSchema(firstSchemaId);
        assertThat(schemaManager.latest().get().id()).isEqualTo(firstSchemaId);
        assertThat(schemaManager.schemaExists(secondSchemaId)).isFalse();

        // get schema from new table
        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.schema().id()).isEqualTo(1);
    }

    @Test
    public void testRollbackSchemaFailedWithSnapshotReference() throws Exception {
        Identifier identifier =
                Identifier.create("test_rollback_schema_fail", "table_for_schema_fail");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        SchemaManager schemaManager = new FileSystemSchemaManager(table.fileIO(), table.location());
        long firstSchemaId = schemaManager.latest().get().id();

        // write data to create a snapshot referencing firstSchemaId
        StreamTableWrite write = table.newWrite("commitUser");
        StreamTableCommit commit = table.newCommit("commitUser");
        write.write(GenericRow.of(1));
        commit.commit(0, write.prepareCommit(false, 0));
        write.close();
        commit.close();

        // evolve schema
        catalog.alterTable(identifier, SchemaChange.setOption("aa", "bb"), false);
        long secondSchemaId = schemaManager.latest().get().id();

        // write data to create a snapshot referencing secondSchemaId
        table = (FileStoreTable) catalog.getTable(identifier);
        write = table.newWrite("commitUser");
        commit = table.newCommit("commitUser");
        write.write(GenericRow.of(2));
        commit.commit(1, write.prepareCommit(false, 1));
        write.close();
        commit.close();

        // rollback should fail because snapshot references secondSchemaId
        assertThatThrownBy(() -> catalog.rollbackSchema(identifier, firstSchemaId))
                .hasMessageContaining("Cannot rollback to schema " + firstSchemaId)
                .hasMessageContaining(
                        "schema "
                                + secondSchemaId
                                + " is still referenced by snapshots/tags/changelogs");
    }

    @Test
    public void testLoadSchema() throws Exception {
        Identifier identifier = Identifier.create("test_list_schemas", "table_load");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        SchemaManager local = new FileSystemSchemaManager(table.fileIO(), table.location());
        TableSchema first = local.latest().get();

        catalog.alterTable(identifier, SchemaChange.setOption("aa", "bb"), false);
        TableSchema latest = local.latest().get();

        assertThat(catalog.loadSchema(identifier, "EARLIEST")).contains(first);
        assertThat(catalog.loadSchema(identifier, "LATEST")).contains(latest);
        assertThat(catalog.loadSchema(identifier, Long.toString(first.id()))).contains(first);
        assertThat(catalog.loadSchema(identifier, "9999")).isEmpty();
        assertThat(catalog.loadSchema(identifier, "invalid-version")).isEmpty();
    }

    @Test
    public void testListSchemasPaged() throws Exception {
        Identifier identifier = Identifier.create("test_list_schemas", "table_paged");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        SchemaManager local = new FileSystemSchemaManager(table.fileIO(), table.location());
        catalog.alterTable(identifier, SchemaChange.setOption("aa", "bb"), false);
        catalog.alterTable(identifier, SchemaChange.setOption("cc", "dd"), false);
        catalog.alterTable(identifier, SchemaChange.setOption("ee", "ff"), false);

        List<TableSchema> expected = local.listAll();
        expected.sort(java.util.Comparator.comparingLong(TableSchema::id).reversed());
        PagedList<TableSchema> firstPage = catalog.listSchemasPaged(identifier, 2, null);
        assertThat(firstPage.getElements()).containsExactlyElementsOf(expected.subList(0, 2));
        assertThat(firstPage.getNextPageToken()).isNotNull();

        PagedList<TableSchema> secondPage =
                catalog.listSchemasPaged(identifier, 2, firstPage.getNextPageToken());
        assertThat(secondPage.getElements()).containsExactlyElementsOf(expected.subList(2, 4));
        assertThat(secondPage.getNextPageToken()).isNull();
    }

    @Test
    public void testSchemaMethodsTableNotExist() {
        Identifier missing = Identifier.create("test_list_schemas", "missing_table");
        assertThatThrownBy(() -> catalog.loadSchema(missing, "LATEST"))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThatThrownBy(() -> catalog.listSchemasPaged(missing, null, null))
                .isInstanceOf(Catalog.TableNotExistException.class);
    }

    @Test
    public void testDataTokenExpired() throws Exception {
        this.catalog = newRestCatalogWithDataToken();
        Identifier identifier =
                Identifier.create("test_data_token", "table_for_expired_date_token");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        RESTToken expiredDataToken =
                new RESTToken(
                        ImmutableMap.of(
                                "akId", "akId-expire", "akSecret", UUID.randomUUID().toString()),
                        System.currentTimeMillis() - 100_000);
        setDataTokenToRestServerForMock(identifier, expiredDataToken);
        FileStoreTable tableTestWrite = (FileStoreTable) catalog.getTable(identifier);
        List<Integer> data = Lists.newArrayList(12);
        Exception exception =
                assertThrows(RuntimeException.class, () -> batchWrite(tableTestWrite, data));
        assertEquals(RESTTestFileIO.TOKEN_EXPIRED_MSG, exception.getCause().getMessage());
        RESTToken dataToken =
                new RESTToken(
                        ImmutableMap.of("akId", "akId", "akSecret", UUID.randomUUID().toString()),
                        System.currentTimeMillis() + 100_000);
        setDataTokenToRestServerForMock(identifier, dataToken);
        batchWrite(tableTestWrite, data);
        List<String> actual = batchRead(tableTestWrite);
        assertThat(actual).containsExactlyInAnyOrder("+I[12]");
    }

    @Test
    public void testDataTokenUnExistInServer() throws Exception {
        this.catalog = newRestCatalogWithDataToken();
        Identifier identifier =
                Identifier.create("test_data_token", "table_for_un_exist_date_token");
        createTable(identifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        FileStoreTable tableTestWrite = (FileStoreTable) catalog.getTable(identifier);
        RESTTokenFileIO restTokenFileIO = (RESTTokenFileIO) tableTestWrite.fileIO();
        List<Integer> data = Lists.newArrayList(12);
        // as RESTTokenFileIO is lazy so we need to call isObjectStore() to init fileIO
        restTokenFileIO.isObjectStore();
        resetDataTokenOnRestServer(identifier);
        Exception exception =
                assertThrows(RuntimeException.class, () -> batchWrite(tableTestWrite, data));
        assertEquals(RESTTestFileIO.TOKEN_UN_EXIST_MSG, exception.getCause().getMessage());
    }

    @Test
    public void testBatchRecordsWrite() throws Exception {
        Identifier tableIdentifier = Identifier.create("my_db", "my_table");
        createTable(tableIdentifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        FileStoreTable tableTestWrite = (FileStoreTable) catalog.getTable(tableIdentifier);
        // write
        batchWrite(tableTestWrite, Lists.newArrayList(12, 5, 18));

        // read
        List<String> result = batchRead(tableTestWrite);
        assertThat(result).containsExactlyInAnyOrder("+I[5]", "+I[12]", "+I[18]");
    }

    @Test
    public void testBranchBatchRecordsWrite() throws Exception {
        Identifier tableIdentifier = Identifier.create("my_db", "my_table");

        Identifier tableBranchIdentifier =
                new Identifier(
                        tableIdentifier.getDatabaseName(),
                        tableIdentifier.getTableName(),
                        "branch1");
        createTable(tableIdentifier, Maps.newHashMap(), Lists.newArrayList("col1"));
        FileStoreTable tableTestWrite = (FileStoreTable) catalog.getTable(tableIdentifier);
        // write
        batchWrite(tableTestWrite, Lists.newArrayList(12, 5, 18));
        restCatalog.createBranch(tableIdentifier, tableBranchIdentifier.getBranchName(), null);
        FileStoreTable branchTableTestWrite =
                (FileStoreTable) catalog.getTable(tableBranchIdentifier);
        batchWrite(branchTableTestWrite, Lists.newArrayList(1, 9, 2));
        // read
        List<String> result = batchRead(tableTestWrite);
        List<String> branchResult = batchRead(branchTableTestWrite);
        assertThat(result).containsExactlyInAnyOrder("+I[5]", "+I[12]", "+I[18]");
        assertThat(branchResult)
                .containsExactlyInAnyOrder("+I[5]", "+I[12]", "+I[18]", "+I[2]", "+I[1]", "+I[9]");
    }

    @Test
    void testBranches() throws Exception {
        String databaseName = "testBranchTable";
        catalog.dropDatabase(databaseName, true, true);
        catalog.createDatabase(databaseName, true);
        Identifier identifier = Identifier.create(databaseName, "table");

        assertThrows(
                Catalog.TableNotExistException.class,
                () -> restCatalog.createBranch(identifier, "my_branch", null));

        assertThrows(
                Catalog.TableNotExistException.class, () -> restCatalog.listBranches(identifier));

        catalog.createTable(
                identifier, Schema.newBuilder().column("col", DataTypes.INT()).build(), true);
        assertThrows(
                Catalog.TagNotExistException.class,
                () -> restCatalog.createBranch(identifier, "my_branch", "tag"));
        restCatalog.createBranch(identifier, "my_branch", null);
        Identifier branchIdentifier = new Identifier(databaseName, "table", "my_branch");
        assertThat(restCatalog.getTable(branchIdentifier)).isNotNull();
        assertThrows(
                Catalog.BranchAlreadyExistException.class,
                () -> restCatalog.createBranch(identifier, "my_branch", null));
        assertThat(restCatalog.listBranches(identifier)).containsOnly("my_branch");

        restCatalog.dropBranch(identifier, "my_branch");

        assertThrows(
                Catalog.BranchNotExistException.class,
                () -> restCatalog.dropBranch(identifier, "no_exist_branch"));
        assertThrows(
                Catalog.BranchNotExistException.class,
                () -> restCatalog.fastForward(identifier, "no_exist_branch"));
        assertThat(restCatalog.listBranches(identifier)).isEmpty();
    }

    @Test
    void testTags() throws Exception {
        String databaseName = "testTagTable";
        catalog.dropDatabase(databaseName, true, true);
        catalog.createDatabase(databaseName, true);
        Identifier identifier = Identifier.create(databaseName, "table");

        // Test table not exist
        assertThrows(
                Catalog.TableNotExistException.class,
                () -> restCatalog.createTag(identifier, "my_tag", null, null, false));
        assertThrows(
                Catalog.TableNotExistException.class,
                () -> restCatalog.getTag(identifier, "my_tag"));

        // Create table
        catalog.createTable(
                identifier, Schema.newBuilder().column("col", DataTypes.INT()).build(), true);

        // Test tag not exist
        assertThrows(
                Catalog.TagNotExistException.class,
                () -> restCatalog.getTag(identifier, "non_exist_tag"));

        // Create snapshot by writing data
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        batchWrite(table, Lists.newArrayList(1, 2, 3));

        // Get latest snapshot
        SnapshotManager snapshotManager = table.snapshotManager();
        Snapshot latestSnapshot = snapshotManager.latestSnapshot();
        assertThat(latestSnapshot).isNotNull();

        // Create tag from latest snapshot
        restCatalog.createTag(identifier, "my_tag", null, null, false);

        // Get tag and verify
        GetTagResponse tagResponse = restCatalog.getTag(identifier, "my_tag");
        assertThat(tagResponse.tagName()).isEqualTo("my_tag");
        assertThat(tagResponse.snapshot().id()).isEqualTo(latestSnapshot.id());
        assertThat(tagResponse.snapshot()).isEqualTo(latestSnapshot);

        // Create another snapshot
        batchWrite(table, Lists.newArrayList(4, 5, 6));
        Snapshot newSnapshot = snapshotManager.latestSnapshot();
        // Create tag from specific snapshot
        restCatalog.createTag(identifier, "my_tag_v2", newSnapshot.id(), null, false);

        // Get tag and verify
        GetTagResponse tagResponse2 = restCatalog.getTag(identifier, "my_tag_v2");
        assertThat(tagResponse2.tagName()).isEqualTo("my_tag_v2");
        assertThat(tagResponse2.snapshot().id()).isEqualTo(newSnapshot.id());
        assertThat(tagResponse2.snapshot()).isEqualTo(newSnapshot);

        // Test tag already exists
        assertThrows(
                Catalog.TagAlreadyExistException.class,
                () -> restCatalog.createTag(identifier, "my_tag", null, null, false));

        // Test create tag with ignoreIfExists = true
        assertDoesNotThrow(() -> restCatalog.createTag(identifier, "my_tag", null, null, true));

        // Test snapshot not exist
        assertThrows(
                SnapshotNotExistException.class,
                () -> restCatalog.createTag(identifier, "my_tag_v3", 99999L, null, false));

        // Test listTags for pageToken
        PagedList<String> tags = restCatalog.listTagsPaged(identifier, 1, null, null);
        tags = restCatalog.listTagsPaged(identifier, 1, tags.getNextPageToken(), null);
        assertThat(tags.getElements()).containsExactlyInAnyOrder("my_tag_v2");
        tags = restCatalog.listTagsPaged(identifier, null, null, null);
        assertThat(tags.getElements()).containsExactlyInAnyOrder("my_tag", "my_tag_v2");

        // Test listTags for tagNamePrefix
        tags = restCatalog.listTagsPaged(identifier, 1, null, "my_tag_v2");
        assertThat(tags.getElements()).containsExactlyInAnyOrder("my_tag_v2");

        // Test deleteTag
        restCatalog.deleteTag(identifier, "my_tag");
        tags = restCatalog.listTagsPaged(identifier, null, null, null);
        assertThat(tags.getElements()).containsExactlyInAnyOrder("my_tag_v2");

        // Test deleteTag with non-existent tag
        assertThrows(
                Catalog.TagNotExistException.class,
                () -> restCatalog.deleteTag(identifier, "non_exist_tag"));

        // Verify tag is deleted
        assertThrows(
                Catalog.TagNotExistException.class, () -> restCatalog.getTag(identifier, "my_tag"));

        // Delete remaining tag
        restCatalog.deleteTag(identifier, "my_tag_v2");
        tags = restCatalog.listTagsPaged(identifier, null, null, null);
        assertThat(tags.getElements()).isEmpty();
    }

    @Test
    void testListDataFromPageApiWhenLastPageTokenIsNull() {
        List<Integer> testData = ImmutableList.of(1, 2, 3, 4, 5, 6, 7);
        int maxResults = 2;
        AtomicInteger fetchTimes = new AtomicInteger(0);
        List<Integer> fetchData =
                restCatalog
                        .api()
                        .listDataFromPageApi(
                                queryParams ->
                                        generateTestPagedResponse(
                                                queryParams,
                                                testData,
                                                maxResults,
                                                fetchTimes,
                                                true));
        assertEquals(fetchTimes.get(), 4);
        assertThat(fetchData).containsSequence(testData);
    }

    @Test
    void testListDataFromPageApiWhenLastPageTokenIsNotNullAndDataIsNull() {
        List<Integer> testData = ImmutableList.of(1, 2, 3, 4, 5, 6);
        int maxResults = 2;
        AtomicInteger fetchTimes = new AtomicInteger(0);
        List<Integer> fetchData =
                restCatalog
                        .api()
                        .listDataFromPageApi(
                                queryParams -> {
                                    return generateTestPagedResponse(
                                            queryParams, testData, maxResults, fetchTimes, false);
                                });

        assertEquals(fetchTimes.get(), testData.size() / maxResults + 1);
        assertThat(fetchData).containsSequence(testData);
    }

    @Test
    void testAlterView() throws Exception {
        Identifier identifier = new Identifier("rest_catalog_db", "my_view");
        View view = createView(identifier);
        catalog.createDatabase(identifier.getDatabaseName(), false);
        ViewChange.AddDialect addDialect =
                (ViewChange.AddDialect)
                        ViewChange.addDialect("flink_1", "SELECT * FROM FLINK_TABLE_1");
        assertDoesNotThrow(() -> catalog.alterView(identifier, ImmutableList.of(addDialect), true));
        assertThrows(
                Catalog.ViewNotExistException.class,
                () -> catalog.alterView(identifier, ImmutableList.of(addDialect), false));
        catalog.createView(identifier, view, false);
        // set options
        String key = UUID.randomUUID().toString();
        String value = UUID.randomUUID().toString();
        ViewChange setOption = ViewChange.setOption(key, value);
        catalog.alterView(identifier, ImmutableList.of(setOption), false);
        View catalogView = catalog.getView(identifier);
        assertThat(catalogView.options().get(key)).isEqualTo(value);

        // remove options
        catalog.alterView(identifier, ImmutableList.of(ViewChange.removeOption(key)), false);
        catalogView = catalog.getView(identifier);
        assertThat(catalogView.options().containsKey(key)).isEqualTo(false);

        // update comment
        String newComment = "new comment";
        catalog.alterView(
                identifier, ImmutableList.of(ViewChange.updateComment(newComment)), false);
        catalogView = catalog.getView(identifier);
        assertThat(catalogView.comment().get()).isEqualTo(newComment);
        // add dialect
        catalog.alterView(identifier, ImmutableList.of(addDialect), false);
        catalogView = catalog.getView(identifier);
        assertThat(catalogView.query(addDialect.dialect())).isEqualTo(addDialect.query());
        assertThrows(
                Catalog.DialectAlreadyExistException.class,
                () -> catalog.alterView(identifier, ImmutableList.of(addDialect), false));

        // update dialect
        ViewChange.UpdateDialect updateDialect =
                (ViewChange.UpdateDialect)
                        ViewChange.updateDialect("flink_1", "SELECT * FROM FLINK_TABLE_2");
        catalog.alterView(identifier, ImmutableList.of(updateDialect), false);
        catalogView = catalog.getView(identifier);
        assertThat(catalogView.query(updateDialect.dialect())).isEqualTo(updateDialect.query());
        assertThrows(
                Catalog.DialectNotExistException.class,
                () ->
                        catalog.alterView(
                                identifier,
                                ImmutableList.of(
                                        ViewChange.updateDialect(
                                                "no_exist", "SELECT * FROM FLINK_TABLE_2")),
                                false));

        // drop dialect
        ViewChange.DropDialect dropDialect =
                (ViewChange.DropDialect) ViewChange.dropDialect(updateDialect.dialect());
        catalog.alterView(identifier, ImmutableList.of(dropDialect), false);
        catalogView = catalog.getView(identifier);
        assertThat(catalogView.query(dropDialect.dialect())).isEqualTo(catalogView.query());
        assertThrows(
                Catalog.DialectNotExistException.class,
                () ->
                        catalog.alterView(
                                identifier,
                                ImmutableList.of(ViewChange.dropDialect("no_exist")),
                                false));
    }

    @Test
    void testFunction() throws Exception {
        Identifier identifierWithSlash = new Identifier("rest_catalog_db", "function/");
        catalog.createDatabase(identifierWithSlash.getDatabaseName(), false);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        catalog.createFunction(
                                identifierWithSlash,
                                MockRESTMessage.function(identifierWithSlash),
                                false));
        assertThrows(
                Catalog.FunctionNotExistException.class,
                () -> catalog.getFunction(identifierWithSlash));
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.dropFunction(identifierWithSlash, true));

        Identifier identifierWithoutAlphabet = new Identifier("rest_catalog_db", "-");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        catalog.createFunction(
                                identifierWithoutAlphabet,
                                MockRESTMessage.function(identifierWithoutAlphabet),
                                false));
        assertThrows(
                Catalog.FunctionNotExistException.class,
                () -> catalog.getFunction(identifierWithoutAlphabet));
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.dropFunction(identifierWithoutAlphabet, true));

        Identifier identifier = Identifier.fromString("rest_catalog_db.function.na_me-01");
        Function function = MockRESTMessage.function(identifier);

        catalog.createFunction(identifier, function, true);
        assertThrows(
                Catalog.FunctionAlreadyExistException.class,
                () -> catalog.createFunction(identifier, function, false));

        assertThat(catalog.listFunctions(identifier.getDatabaseName()).contains(function.name()))
                .isTrue();

        Function getFunction = catalog.getFunction(identifier);
        assertThat(getFunction.name()).isEqualTo(function.name());
        for (String dialect : function.definitions().keySet()) {
            assertThat(getFunction.definition(dialect)).isEqualTo(function.definition(dialect));
        }
        catalog.dropFunction(identifier, true);

        assertThat(catalog.listFunctions(identifier.getDatabaseName()).contains(function.name()))
                .isFalse();
        assertThrows(
                Catalog.FunctionNotExistException.class,
                () -> catalog.dropFunction(identifier, false));
        assertThrows(
                Catalog.FunctionNotExistException.class, () -> catalog.getFunction(identifier));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListFunctions(boolean caching) throws Exception {
        Catalog catalog = caching ? new CachingCatalog(this.catalog, new Options()) : this.catalog;
        String db1 = "db_rest_catalog_db";
        String db2 = "db2_rest_catalog";
        Identifier identifier = new Identifier(db1, "list_function");
        Identifier identifier1 = new Identifier(db1, "function");
        Identifier identifier2 = new Identifier(db2, "list_function");
        Identifier identifier3 = new Identifier(db2, "function");
        catalog.createDatabase(db1, false);
        catalog.createDatabase(db2, false);
        catalog.createFunction(identifier, MockRESTMessage.function(identifier), true);
        catalog.createFunction(identifier1, MockRESTMessage.function(identifier1), true);
        catalog.createFunction(identifier2, MockRESTMessage.function(identifier2), true);
        catalog.createFunction(identifier3, MockRESTMessage.function(identifier3), true);
        assertThat(catalog.listFunctionsPaged(db1, null, null, null).getElements())
                .containsExactlyInAnyOrder(identifier.getObjectName(), identifier1.getObjectName());
        assertThat(catalog.listFunctionsPaged(db1, 1, null, null).getElements())
                .containsAnyOf(identifier.getObjectName(), identifier1.getObjectName());
        assertThat(
                        catalog.listFunctionsPaged(db1, 1, identifier1.getObjectName(), null)
                                .getElements())
                .containsExactlyInAnyOrder(identifier.getObjectName());
        assertThat(catalog.listFunctionsPaged(db1, null, null, "func%").getElements())
                .containsExactlyInAnyOrder(identifier1.getObjectName());
        assertThat(
                        catalog.listFunctionsPagedGlobally("db2_rest%", "func%", null, null)
                                .getElements())
                .containsExactlyInAnyOrder(identifier3);
        assertThat(catalog.listFunctionsPagedGlobally("db2_rest%", null, 1, null).getElements())
                .containsAnyOf(identifier2, identifier3);
        assertThat(
                        catalog.listFunctionsPagedGlobally(
                                        "db2_rest%", null, 1, identifier3.getFullName())
                                .getElements())
                .containsExactlyInAnyOrder(identifier2);

        assertThat(
                        catalog.listFunctionDetailsPaged(db1, 1, null, null).getElements().stream()
                                .map(f -> f.fullName())
                                .collect(Collectors.toList()))
                .containsAnyOf(identifier.getFullName(), identifier1.getFullName());

        assertThat(
                        catalog.listFunctionDetailsPaged(db2, 4, null, "func%").getElements()
                                .stream()
                                .map(f -> f.fullName())
                                .collect(Collectors.toList()))
                .containsExactly(identifier3.getFullName());

        assertThat(
                        catalog.listFunctionDetailsPaged(db2, 1, identifier3.getObjectName(), null)
                                .getElements().stream()
                                .map(f -> f.fullName())
                                .collect(Collectors.toList()))
                .contains(identifier2.getFullName());
    }

    @Test
    void testAlterFunction() throws Exception {
        Identifier identifier = new Identifier("rest_catalog_db", "alter_function_name");
        catalog.createDatabase(identifier.getDatabaseName(), false);
        Function function = MockRESTMessage.function(identifier);
        FunctionDefinition definition = FunctionDefinition.sql("x * y + 1");
        FunctionChange.AddDefinition addDefinition =
                (FunctionChange.AddDefinition) FunctionChange.addDefinition("flink_1", definition);
        assertDoesNotThrow(
                () -> catalog.alterFunction(identifier, ImmutableList.of(addDefinition), true));
        assertThrows(
                Catalog.FunctionNotExistException.class,
                () -> catalog.alterFunction(identifier, ImmutableList.of(addDefinition), false));
        catalog.createFunction(identifier, function, true);
        // set options
        String key = UUID.randomUUID().toString();
        String value = UUID.randomUUID().toString();
        FunctionChange setOption = FunctionChange.setOption(key, value);
        catalog.alterFunction(identifier, ImmutableList.of(setOption), false);
        Function catalogFunction = catalog.getFunction(identifier);
        assertThat(catalogFunction.options().get(key)).isEqualTo(value);

        // remove options
        catalog.alterFunction(
                identifier, ImmutableList.of(FunctionChange.removeOption(key)), false);
        catalogFunction = catalog.getFunction(identifier);
        assertThat(catalogFunction.options().containsKey(key)).isEqualTo(false);

        // update comment
        String newComment = "new comment";
        catalog.alterFunction(
                identifier, ImmutableList.of(FunctionChange.updateComment(newComment)), false);
        catalogFunction = catalog.getFunction(identifier);
        assertThat(catalogFunction.comment()).isEqualTo(newComment);
        // add definition
        catalog.alterFunction(identifier, ImmutableList.of(addDefinition), false);
        catalogFunction = catalog.getFunction(identifier);
        assertThat(catalogFunction.definition(addDefinition.name()))
                .isEqualTo(addDefinition.definition());
        assertThrows(
                Catalog.DefinitionAlreadyExistException.class,
                () -> catalog.alterFunction(identifier, ImmutableList.of(addDefinition), false));

        // update definition
        FunctionChange.UpdateDefinition updateDefinition =
                (FunctionChange.UpdateDefinition)
                        FunctionChange.updateDefinition("flink_1", definition);
        catalog.alterFunction(identifier, ImmutableList.of(updateDefinition), false);
        catalogFunction = catalog.getFunction(identifier);
        assertThat(catalogFunction.definition(updateDefinition.name()))
                .isEqualTo(updateDefinition.definition());
        assertThrows(
                Catalog.DefinitionNotExistException.class,
                () ->
                        catalog.alterFunction(
                                identifier,
                                ImmutableList.of(
                                        FunctionChange.updateDefinition("no_exist", definition)),
                                false));

        // drop dialect
        FunctionChange.DropDefinition dropDefinition =
                (FunctionChange.DropDefinition)
                        FunctionChange.dropDefinition(updateDefinition.name());
        catalog.alterFunction(identifier, ImmutableList.of(dropDefinition), false);
        catalogFunction = catalog.getFunction(identifier);
        assertThat(catalogFunction.definition(updateDefinition.name())).isNull();

        assertThrows(
                Catalog.DefinitionNotExistException.class,
                () -> catalog.alterFunction(identifier, ImmutableList.of(dropDefinition), false));
    }

    @Test
    public void testValidateFunctionName() throws Exception {
        assertDoesNotThrow(() -> RESTFunctionValidator.checkFunctionName("a"));
        assertDoesNotThrow(() -> RESTFunctionValidator.checkFunctionName("a1_"));
        assertDoesNotThrow(() -> RESTFunctionValidator.checkFunctionName("a-b_c"));
        assertDoesNotThrow(() -> RESTFunctionValidator.checkFunctionName("a-b_c.1"));

        assertThrows(
                IllegalArgumentException.class,
                () -> RESTFunctionValidator.checkFunctionName("a\\/b"));
        assertThrows(
                IllegalArgumentException.class,
                () -> RESTFunctionValidator.checkFunctionName("a$?b"));
        assertThrows(
                IllegalArgumentException.class,
                () -> RESTFunctionValidator.checkFunctionName("a@b"));
        assertThrows(
                IllegalArgumentException.class,
                () -> RESTFunctionValidator.checkFunctionName("a*b"));
        assertThrows(
                IllegalArgumentException.class,
                () -> RESTFunctionValidator.checkFunctionName("123"));
        assertThrows(
                IllegalArgumentException.class,
                () -> RESTFunctionValidator.checkFunctionName("_-"));
        assertThrows(
                IllegalArgumentException.class, () -> RESTFunctionValidator.checkFunctionName(""));
        assertThrows(
                IllegalArgumentException.class,
                () -> RESTFunctionValidator.checkFunctionName(null));
    }

    @Test
    void testResource() throws Exception {
        Identifier identifierWithSlash = new Identifier("rest_catalog_db", "resource/");
        catalog.createDatabase(identifierWithSlash.getDatabaseName(), false);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        catalog.createResource(
                                identifierWithSlash, ResourceType.FILE, "comment", false));
        assertThrows(
                IllegalArgumentException.class, () -> catalog.getResource(identifierWithSlash));
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.dropResource(identifierWithSlash, true));

        Identifier identifierWithoutAlphabet = new Identifier("rest_catalog_db", "-");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        catalog.createResource(
                                identifierWithoutAlphabet, ResourceType.FILE, "comment", false));
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.getResource(identifierWithoutAlphabet));
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.dropResource(identifierWithoutAlphabet, true));

        Identifier identifier = Identifier.fromString("rest_catalog_db.resource.na_me-01");
        Resource resource = MockRESTMessage.resource(identifier);

        catalog.createResource(
                identifier, resource.resourceType(), resource.comment().orElse(null), true);
        catalog.createResourceVersion(
                identifier,
                new ResourceFileSpec(resource.uri(), resource.size(), resource.lastModifiedTime()),
                null);
        assertThrows(
                Catalog.ResourceAlreadyExistException.class,
                () ->
                        catalog.createResource(
                                identifier,
                                resource.resourceType(),
                                resource.comment().orElse(null),
                                false));

        assertThat(catalog.listResources(identifier.getDatabaseName()).contains(resource.name()))
                .isTrue();

        Resource getResource = catalog.getResource(identifier);
        assertThat(getResource.name()).isEqualTo(resource.name());
        assertThat(getResource.uri()).isEqualTo(resource.uri());
        assertThat(getResource.resourceType()).isEqualTo(resource.resourceType());
        assertThat(getResource.comment()).isEqualTo(resource.comment());

        catalog.dropResource(identifier, true);

        assertThat(catalog.listResources(identifier.getDatabaseName()).contains(resource.name()))
                .isFalse();
        assertThrows(
                Catalog.ResourceNotExistException.class,
                () -> catalog.dropResource(identifier, false));
        assertThrows(
                Catalog.ResourceNotExistException.class, () -> catalog.getResource(identifier));
    }

    @Test
    void testListResourcesPaged() throws Exception {
        String databaseName = "resources_paged_db";
        catalog.createDatabase(databaseName, false);

        // empty database returns empty list
        PagedList<String> pagedResources =
                catalog.listResourcesPaged(databaseName, null, null, null);
        assertThat(pagedResources.getElements()).isEmpty();
        assertNull(pagedResources.getNextPageToken());

        String[] resourceNames = {"res1", "res2", "res3", "abd", "def", "resource_name"};
        for (String name : resourceNames) {
            Identifier id = Identifier.create(databaseName, name);
            catalog.createResource(id, ResourceType.FILE, "comment", false);
            catalog.createResourceVersion(id, MockRESTMessage.resourceFileSpec(id), null);
        }

        // null maxResults returns all resources
        String[] sortedNames = Arrays.stream(resourceNames).sorted().toArray(String[]::new);
        pagedResources = catalog.listResourcesPaged(databaseName, null, null, null);
        assertThat(pagedResources.getElements()).containsExactly(sortedNames);
        assertNull(pagedResources.getNextPageToken());

        // paged traversal
        int maxResults = 2;
        pagedResources = catalog.listResourcesPaged(databaseName, maxResults, null, null);
        assertThat(pagedResources.getElements()).containsExactly("abd", "def");
        assertEquals("def", pagedResources.getNextPageToken());

        pagedResources =
                catalog.listResourcesPaged(
                        databaseName, maxResults, pagedResources.getNextPageToken(), null);
        assertThat(pagedResources.getElements()).containsExactly("res1", "res2");
        assertEquals("res2", pagedResources.getNextPageToken());

        pagedResources =
                catalog.listResourcesPaged(
                        databaseName, maxResults, pagedResources.getNextPageToken(), null);
        assertThat(pagedResources.getElements()).containsExactly("res3", "resource_name");
        assertEquals("resource_name", pagedResources.getNextPageToken());

        pagedResources =
                catalog.listResourcesPaged(
                        databaseName, maxResults, pagedResources.getNextPageToken(), null);
        assertThat(pagedResources.getElements()).isEmpty();
        assertNull(pagedResources.getNextPageToken());

        // pattern matching
        pagedResources = catalog.listResourcesPaged(databaseName, null, null, "res%");
        assertThat(pagedResources.getElements())
                .containsExactly("res1", "res2", "res3", "resource_name");
        assertNull(pagedResources.getNextPageToken());

        pagedResources = catalog.listResourcesPaged(databaseName, null, null, "resource_%");
        assertThat(pagedResources.getElements()).containsExactly("resource_name");
        assertNull(pagedResources.getNextPageToken());

        // non-existing database
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(() -> catalog.listResourcesPaged("non_existing_db", null, null, null));

        // invalid patterns
        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listResourcesPaged(databaseName, null, null, "%res"));
        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listResourcesPaged(databaseName, null, null, "re%s"));
    }

    @Test
    void testListResourceDetailsPaged() throws Exception {
        String databaseName = "resource_details_paged_db";
        catalog.createDatabase(databaseName, false);

        // empty database returns empty list
        PagedList<Resource> pagedDetails =
                catalog.listResourceDetailsPaged(databaseName, null, null, null);
        assertThat(pagedDetails.getElements()).isEmpty();
        assertNull(pagedDetails.getNextPageToken());

        String[] resourceNames = {"res1", "res2", "res3", "abd", "def", "resource_name"};
        for (String name : resourceNames) {
            Identifier id = Identifier.create(databaseName, name);
            catalog.createResource(id, ResourceType.FILE, "comment", false);
            catalog.createResourceVersion(id, MockRESTMessage.resourceFileSpec(id), null);
        }

        // null maxResults returns all
        pagedDetails = catalog.listResourceDetailsPaged(databaseName, null, null, null);
        List<String> fullNames =
                pagedDetails.getElements().stream()
                        .map(Resource::fullName)
                        .collect(Collectors.toList());
        String[] sortedNames = Arrays.stream(resourceNames).sorted().toArray(String[]::new);
        assertThat(fullNames)
                .containsExactly(
                        Arrays.stream(sortedNames)
                                .map(n -> Identifier.create(databaseName, n).getFullName())
                                .toArray(String[]::new));
        assertNull(pagedDetails.getNextPageToken());

        // paged traversal
        int maxResults = 2;
        pagedDetails = catalog.listResourceDetailsPaged(databaseName, maxResults, null, null);
        assertEquals(maxResults, pagedDetails.getElements().size());
        assertThat(
                        pagedDetails.getElements().stream()
                                .map(Resource::fullName)
                                .collect(Collectors.toList()))
                .containsExactly(
                        Identifier.create(databaseName, "abd").getFullName(),
                        Identifier.create(databaseName, "def").getFullName());
        assertEquals("def", pagedDetails.getNextPageToken());

        pagedDetails =
                catalog.listResourceDetailsPaged(
                        databaseName, maxResults, pagedDetails.getNextPageToken(), null);
        assertEquals(maxResults, pagedDetails.getElements().size());
        assertThat(
                        pagedDetails.getElements().stream()
                                .map(Resource::fullName)
                                .collect(Collectors.toList()))
                .containsExactly(
                        Identifier.create(databaseName, "res1").getFullName(),
                        Identifier.create(databaseName, "res2").getFullName());
        assertEquals("res2", pagedDetails.getNextPageToken());

        pagedDetails =
                catalog.listResourceDetailsPaged(
                        databaseName, maxResults, pagedDetails.getNextPageToken(), null);
        assertEquals(maxResults, pagedDetails.getElements().size());
        assertThat(
                        pagedDetails.getElements().stream()
                                .map(Resource::fullName)
                                .collect(Collectors.toList()))
                .containsExactly(
                        Identifier.create(databaseName, "res3").getFullName(),
                        Identifier.create(databaseName, "resource_name").getFullName());
        assertEquals("resource_name", pagedDetails.getNextPageToken());

        pagedDetails =
                catalog.listResourceDetailsPaged(
                        databaseName, maxResults, pagedDetails.getNextPageToken(), null);
        assertThat(pagedDetails.getElements()).isEmpty();
        assertNull(pagedDetails.getNextPageToken());

        // pattern matching
        pagedDetails = catalog.listResourceDetailsPaged(databaseName, null, null, "res%");
        assertThat(
                        pagedDetails.getElements().stream()
                                .map(Resource::fullName)
                                .collect(Collectors.toList()))
                .containsExactly(
                        Identifier.create(databaseName, "res1").getFullName(),
                        Identifier.create(databaseName, "res2").getFullName(),
                        Identifier.create(databaseName, "res3").getFullName(),
                        Identifier.create(databaseName, "resource_name").getFullName());

        // non-existing database
        assertThatExceptionOfType(Catalog.DatabaseNotExistException.class)
                .isThrownBy(
                        () ->
                                catalog.listResourceDetailsPaged(
                                        "non_existing_db", null, null, null));

        // invalid patterns
        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listResourceDetailsPaged(databaseName, null, null, "%res"));
        Assertions.assertThrows(
                BadRequestException.class,
                () -> catalog.listResourceDetailsPaged(databaseName, null, null, "re%s"));
    }

    @Test
    void testListResourcesPagedGlobally() throws Exception {
        String databaseName = "list_resources_paged_globally_db";
        String databaseName2 = "sample_resource_db";
        String databaseNamePattern = "list_resources_paged_globally%";

        catalog.createDatabase(databaseName, false);
        catalog.createDatabase(databaseName2, false);

        String[] resourceNames = {"res1", "res2", "abd"};
        for (String name : resourceNames) {
            Identifier id = Identifier.create(databaseName, name);
            catalog.createResource(id, ResourceType.FILE, "comment", false);
            catalog.createResourceVersion(id, MockRESTMessage.resourceFileSpec(id), null);
        }
        Identifier crossDbResource = Identifier.create(databaseName2, "res1");
        catalog.createResource(crossDbResource, ResourceType.FILE, "comment", false);
        catalog.createResourceVersion(
                crossDbResource, MockRESTMessage.resourceFileSpec(crossDbResource), null);

        // list all under databaseNamePattern
        Identifier[] expectedIdentifiers =
                Arrays.stream(resourceNames)
                        .map(n -> Identifier.create(databaseName, n))
                        .toArray(Identifier[]::new);
        PagedList<Identifier> pagedResources =
                catalog.listResourcesPagedGlobally(databaseNamePattern, null, null, null);
        assertThat(pagedResources.getElements()).containsExactlyInAnyOrder(expectedIdentifiers);
        assertNull(pagedResources.getNextPageToken());

        // paged traversal with loop
        List<Identifier> allCollected = new ArrayList<>();
        String pageToken = null;
        do {
            pagedResources =
                    catalog.listResourcesPagedGlobally(databaseNamePattern, null, 1, pageToken);
            allCollected.addAll(pagedResources.getElements());
            pageToken = pagedResources.getNextPageToken();
        } while (pageToken != null);
        assertThat(allCollected).containsExactlyInAnyOrder(expectedIdentifiers);

        // pattern matching on resource name
        pagedResources =
                catalog.listResourcesPagedGlobally(databaseNamePattern, "res%", null, null);
        assertThat(pagedResources.getElements())
                .containsExactlyInAnyOrder(
                        Identifier.create(databaseName, "res1"),
                        Identifier.create(databaseName, "res2"));

        // null databaseNamePattern returns resources from all databases
        pagedResources = catalog.listResourcesPagedGlobally(null, "res1", null, null);
        assertThat(pagedResources.getElements())
                .containsExactlyInAnyOrder(
                        Identifier.create(databaseName, "res1"), crossDbResource);
    }

    @Test
    void testSixArgumentResourceRegistrationAndRead() throws Exception {
        Identifier id = Identifier.create("six_argument_db", "weights.bin");
        catalog.createDatabase(id.getDatabaseName(), false);
        java.nio.file.Path path = resourceFileDirectory.resolve("metadata-weights.bin");
        byte[] data = "weights".getBytes(StandardCharsets.UTF_8);
        Files.write(path, data);
        Resource metadata =
                Resource.toResource(
                        ResourceType.FILE,
                        id,
                        "weights",
                        path.toUri().toString(),
                        data.length,
                        10L);
        catalog.createResource(id, metadata.resourceType(), metadata.comment().orElse(null), false);
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(metadata.uri(), metadata.size(), metadata.lastModifiedTime()),
                "release-a");
        assertThat(catalog.listResourceVersions(id)).hasSize(1);
        assertThat(catalog.getResource(id).toBytes()).isEqualTo(data);
        assertThat(catalog.getResourceVersionByAlias(id, "release-a").toBytes()).isEqualTo(data);
    }

    @Test
    void testResourceVersions() throws Exception {
        Identifier id = Identifier.create("version_db", "weights.bin");
        catalog.createDatabase(id.getDatabaseName(), true);
        java.nio.file.Path firstFile = resourceFileDirectory.resolve("weights-release-a.bin");
        byte[] firstData = "first".getBytes(StandardCharsets.UTF_8);
        Files.write(firstFile, firstData);
        Resource first =
                Resource.toResource(
                        ResourceType.FILE,
                        id,
                        "weights",
                        firstFile.toUri().toString(),
                        firstData.length,
                        10L,
                        LocalFileIO.create());
        catalog.createResource(id, first.resourceType(), first.comment().orElse(null), false);
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(first.uri(), first.size(), first.lastModifiedTime()),
                "release-a");
        ResourceVersion firstVersion = catalog.getResourceVersionByAlias(id, "release-a");
        assertThat(firstVersion.version()).isZero();
        assertThat(firstVersion.toBytes()).isEqualTo(firstData);

        java.nio.file.Path secondFile = resourceFileDirectory.resolve("weights-release-b.bin");
        byte[] secondData = "second".getBytes(StandardCharsets.UTF_8);
        Files.write(secondFile, secondData);
        Resource second =
                Resource.toResource(
                        ResourceType.FILE,
                        id,
                        null,
                        secondFile.toUri().toString(),
                        secondData.length,
                        20L,
                        LocalFileIO.create());
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(second.uri(), second.size(), second.lastModifiedTime()),
                "release-b");
        ResourceVersion secondVersion = catalog.getResourceVersionByAlias(id, "release-b");
        assertThat(secondVersion.version()).isGreaterThan(firstVersion.version());
        assertThat(secondVersion.resourceType()).isEqualTo(second.resourceType());
        assertThat(secondVersion.toBytes()).isEqualTo(secondData);
        assertThat(secondVersion.size()).isEqualTo(secondData.length);
        assertThat(secondVersion.lastModifiedTime()).isEqualTo(20L);
        assertThat(catalog.getResource(id).toBytes()).isEqualTo(secondData);
        assertThat(catalog.getResourceVersion(id, firstVersion.version()).toBytes())
                .isEqualTo(firstData);

        byte[] replacement = "replacement-a".getBytes(StandardCharsets.UTF_8);
        Files.write(firstFile, replacement);
        ResourceVersion replaced =
                catalog.updateResourceVersion(
                        id,
                        firstVersion.version(),
                        new ResourceFileSpec(first.uri(), replacement.length, 30L));
        assertThat(replaced.version()).isEqualTo(firstVersion.version());
        assertThat(replaced.alias()).contains("release-a");
        assertThat(replaced.uri()).isEqualTo(first.uri());
        assertThat(replaced.toBytes()).isEqualTo(replacement);
        assertThat(replaced.size()).isEqualTo(replacement.length);
        assertThat(replaced.lastModifiedTime()).isEqualTo(30L);
        assertThat(catalog.getResource(id).toBytes()).isEqualTo(secondData);

        catalog.deleteResourceVersion(id, secondVersion.version());
        assertThat(catalog.getResource(id).toBytes()).isEqualTo(replacement);
        assertThat(Files.exists(secondFile)).isTrue();
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(second.uri(), second.size(), second.lastModifiedTime()),
                "release-c");
        ResourceVersion thirdVersion = catalog.getResourceVersionByAlias(id, "release-c");
        assertThat(thirdVersion.version()).isGreaterThan(0);
        catalog.deleteResourceVersion(id, firstVersion.version());
        catalog.deleteResourceVersion(id, thirdVersion.version());
        assertThrows(ResourceFileNotAvailableException.class, () -> catalog.getResource(id));
        assertThat(catalog.listResources(id.getDatabaseName())).contains(id.getObjectName());
        catalog.dropResource(id, false);
        assertThrows(
                Catalog.ResourceNotExistException.class, () -> catalog.listResourceVersions(id));
    }

    @Test
    void testResourceVersionAliases() throws Exception {
        Identifier id = Identifier.create("alias_versions", "weights.bin");
        catalog.createDatabase(id.getDatabaseName(), true);
        java.nio.file.Path path = resourceFileDirectory.resolve("weights.bin");
        byte[] data = "weights".getBytes(StandardCharsets.UTF_8);
        Files.write(path, data);
        Resource file =
                Resource.toResource(
                        ResourceType.FILE,
                        id,
                        "comment",
                        path.toUri().toString(),
                        data.length,
                        10L,
                        LocalFileIO.create());
        catalog.createResource(id, file.resourceType(), file.comment().orElse(null), false);
        catalog.createResourceVersion(
                id, new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()), null);
        ResourceVersion first = catalog.listResourceVersions(id).get(0);
        assertThat(first.alias()).isEmpty();
        catalog.createResourceVersion(
                id, new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()), null);
        catalog.createResourceVersion(
                id, new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()), null);
        List<ResourceVersion> versions = catalog.listResourceVersions(id);
        assertThat(versions).hasSize(3).allSatisfy(v -> assertThat(v.alias()).isEmpty());
        int second = versions.get(1).version();
        catalog.setResourceVersionAlias(id, first.version(), "release-a");
        catalog.setResourceVersionAlias(id, first.version(), "Release_1.2-beta");
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.getResourceVersionByAlias(id, "release-a"));
        ResourceVersion named = catalog.getResourceVersionByAlias(id, "Release_1.2-beta");
        assertThat(named.version()).isEqualTo(first.version());
        assertThat(named.uri()).isEqualTo(file.uri());
        assertThat(named.toBytes()).isEqualTo(data);
        assertThat(named.size()).isEqualTo(file.size());
        assertThat(named.lastModifiedTime()).isEqualTo(file.lastModifiedTime());
        assertThat(named.comment()).contains("comment");
        assertThrows(
                Catalog.ResourceVersionAlreadyExistException.class,
                () -> catalog.setResourceVersionAlias(id, second, "Release_1.2-beta"));
        assertThat(catalog.getResourceVersion(id, second).alias()).isEmpty();
        catalog.deleteResourceVersionAlias(id, "Release_1.2-beta");
        ResourceVersion cleared = catalog.getResourceVersion(id, first.version());
        assertThat(cleared.alias()).isEmpty();
        assertThat(cleared.toBytes()).isEqualTo(data);
        assertThat(catalog.listResourceVersions(id)).hasSize(3);
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.getResourceVersionByAlias(id, "Release_1.2-beta"));
        catalog.setResourceVersionAlias(id, second, "Release_1.2-beta");
        assertThat(catalog.getResourceVersionByAlias(id, "Release_1.2-beta").version())
                .isEqualTo(second);
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.setResourceVersionAlias(id, 999, "missing"));
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.deleteResourceVersionAlias(id, "missing"));
    }

    @Test
    void testLegacyResourceVersionUpdates() throws Exception {
        Identifier id = Identifier.create("legacy_versions", "lib.jar");
        catalog.createDatabase(id.getDatabaseName(), true);
        byte[] initialData = "first jar".getBytes(StandardCharsets.UTF_8);
        java.nio.file.Path initialFile = resourceFileDirectory.resolve("a.jar");
        Files.write(initialFile, initialData);
        Resource file =
                Resource.toResource(
                        org.apache.paimon.resource.ResourceType.JAR,
                        id,
                        "old",
                        initialFile.toUri().toString(),
                        initialData.length,
                        Files.getLastModifiedTime(initialFile).toMillis(),
                        LocalFileIO.create());
        catalog.createResource(id, file.resourceType(), file.comment().orElse(null), false);
        catalog.createResourceVersion(
                id, new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()), null);
        ResourceVersion initial = catalog.listResourceVersions(id).get(0);
        assertThat(initial.alias()).isEmpty();
        catalog.createResource(id, file.resourceType(), file.comment().orElse(null), true);
        assertThat(catalog.listResourceVersions(id)).hasSize(1);
        byte[] nextData = "latest jar".getBytes(StandardCharsets.UTF_8);
        java.nio.file.Path nextFile = resourceFileDirectory.resolve("b.jar");
        Files.write(nextFile, nextData);
        Resource next =
                Resource.toResource(
                        ResourceType.FILE,
                        id,
                        null,
                        nextFile.toUri().toString(),
                        nextData.length,
                        Files.getLastModifiedTime(nextFile).toMillis(),
                        LocalFileIO.create());
        catalog.createResourceVersion(
                id, new ResourceFileSpec(next.uri(), next.size(), next.lastModifiedTime()), "new");
        ResourceVersion newer = catalog.getResourceVersionByAlias(id, "new");
        java.nio.file.Path relocatedFile = resourceFileDirectory.resolve("c.jar");
        Files.move(nextFile, relocatedFile);
        String relocatedUri = relocatedFile.toUri().toString();
        catalog.alterResource(id, singletonList(ResourceChange.updateUri(relocatedUri)), false);
        ResourceVersion relocated = catalog.getResourceVersion(id, newer.version());
        assertThat(relocated.uri()).isEqualTo(relocatedUri);
        assertThat(relocated.version()).isEqualTo(newer.version());
        assertThat(relocated.alias()).contains("new");
        assertThat(relocated.toBytes()).isEqualTo(nextData);
        assertThat(relocated.size()).isEqualTo(newer.size());
        assertThat(relocated.size()).isEqualTo(Files.size(relocatedFile));
        assertThat(relocated.lastModifiedTime()).isEqualTo(newer.lastModifiedTime());
        assertThat(relocated.lastModifiedTime())
                .isEqualTo(Files.getLastModifiedTime(relocatedFile).toMillis());
        assertThat(catalog.getResource(id).toBytes()).isEqualTo(nextData);
        assertThat(catalog.getResourceVersion(id, initial.version()).uri()).isEqualTo(file.uri());
        assertThat(catalog.getResourceVersion(id, initial.version()).toBytes())
                .isEqualTo(initialData);
        assertThat(catalog.listResourceVersions(id)).hasSize(2);
        catalog.alterResource(
                id, singletonList(ResourceChange.updateComment("new comment")), false);
        assertThat(catalog.getResourceVersion(id, initial.version()).comment())
                .contains("new comment");
        assertThat(catalog.getResourceVersion(id, newer.version()).comment())
                .contains("new comment");
    }

    @Test
    void testResourceVersionErrors() throws Exception {
        Identifier id = Identifier.create("error_versions", "weights.bin");
        catalog.createDatabase(id.getDatabaseName(), true);
        Resource file = MockRESTMessage.resource(id);
        catalog.createResource(id, file.resourceType(), file.comment().orElse(null), false);
        catalog.createResourceVersion(
                id, new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()), "a");
        assertThrows(
                Catalog.ResourceAlreadyExistException.class,
                () ->
                        catalog.createResource(
                                id, file.resourceType(), file.comment().orElse(null), false));
        Resource uploaded =
                Resource.toResource(
                        ResourceType.FILE, id, null, "/b", 11L, 1L, LocalFileIO.create());
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(uploaded.uri(), uploaded.size(), uploaded.lastModifiedTime()),
                "Release_1.2-beta");
        ResourceVersion version = catalog.getResourceVersionByAlias(id, "Release_1.2-beta");
        assertThat(version.uri()).isEqualTo("/b");
        assertThrows(
                Catalog.ResourceVersionAlreadyExistException.class,
                () ->
                        catalog.createResourceVersion(
                                id,
                                new ResourceFileSpec(
                                        file.uri(), file.size(), file.lastModifiedTime()),
                                "Release_1.2-beta"));
        assertThat(catalog.listResourceVersions(id)).hasSize(2);
        assertThat(catalog.getResourceVersionByAlias(id, "Release_1.2-beta").uri()).isEqualTo("/b");
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.createResourceVersion(id, null, "missing-file"));
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.getResourceVersionByAlias(id, "missing-file"));
        assertThat(catalog.listResourceVersions(id)).hasSize(2);
        assertThrows(
                IllegalArgumentException.class,
                () -> new CreateResourceVersionRequest("invalid", "", 0, 0));
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.getResourceVersion(id, 999));
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.getResourceVersionByAlias(id, "missing"));
        assertThrows(
                Catalog.ResourceVersionNotExistException.class,
                () -> catalog.deleteResourceVersion(id, 999));
        assertThrows(
                Catalog.ResourceNotExistException.class,
                () ->
                        catalog.getResourceVersion(
                                Identifier.create("error_versions", "missing.bin"),
                                version.version()));
        assertThrows(IllegalArgumentException.class, () -> new ResourceVersion(id, -1, "a", file));
        assertThrows(IllegalArgumentException.class, () -> catalog.getResourceVersion(id, -1));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ResourceVersion(
                                Identifier.create("error_versions", "other.bin"), 0, "a", file));
        assertThrows(IllegalArgumentException.class, () -> new ResourceFileSpec("", 0, 0));
    }

    @Test
    void testResourceVersionPagination() throws Exception {
        Identifier id = Identifier.create("paged_versions", "script.py");
        catalog.createDatabase(id.getDatabaseName(), true);
        Resource file = MockRESTMessage.resource(id);
        catalog.createResource(id, file.resourceType(), file.comment().orElse(null), false);
        catalog.createResourceVersion(
                id, new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()), "a");
        for (int i = 0; i < 5; i++) {
            catalog.createResourceVersion(
                    id,
                    new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()),
                    "v" + i);
        }
        List<ResourceVersion> all = catalog.listResourceVersions(id);
        assertThat(all).hasSize(6);
        PagedList<ResourceVersion> firstPage = catalog.listResourceVersionsPaged(id, 1, null);
        assertThat(firstPage.getElements().get(0).version()).isZero();
        assertThat(firstPage.getNextPageToken()).isEqualTo("0");
        assertThat(catalog.listResourceVersionsPaged(id, 1, "0").getElements().get(0).version())
                .isEqualTo(1);
        List<Integer> numbers = new ArrayList<>();
        String token = null;
        do {
            PagedList<ResourceVersion> page = catalog.listResourceVersionsPaged(id, 2, token);
            page.getElements().forEach(v -> numbers.add(v.version()));
            token = page.getNextPageToken();
        } while (token != null);
        assertThat(numbers)
                .containsExactlyElementsOf(
                        all.stream().map(ResourceVersion::version).collect(Collectors.toList()));
    }

    @Test
    void testAlterResource() throws Exception {
        Identifier identifier = new Identifier("rest_catalog_db", "alter_resource_name");
        catalog.createDatabase(identifier.getDatabaseName(), false);
        Resource resource = MockRESTMessage.resource(identifier);
        ResourceChange updateUri = ResourceChange.updateUri("/new/path/to/resource");
        assertDoesNotThrow(
                () -> catalog.alterResource(identifier, ImmutableList.of(updateUri), true));
        assertThrows(
                Catalog.ResourceNotExistException.class,
                () -> catalog.alterResource(identifier, ImmutableList.of(updateUri), false));
        catalog.createResource(
                identifier, resource.resourceType(), resource.comment().orElse(null), true);
        catalog.createResourceVersion(
                identifier,
                new ResourceFileSpec(resource.uri(), resource.size(), resource.lastModifiedTime()),
                null);

        // update uri
        catalog.alterResource(identifier, ImmutableList.of(updateUri), false);
        Resource catalogResource = catalog.getResource(identifier);
        assertThat(catalogResource.uri()).isEqualTo("/new/path/to/resource");

        // update comment
        String newComment = "new comment";
        catalog.alterResource(
                identifier, ImmutableList.of(ResourceChange.updateComment(newComment)), false);
        catalogResource = catalog.getResource(identifier);
        assertThat(catalogResource.comment().orElse(null)).isEqualTo(newComment);
    }

    @Test
    void testTableAuth() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "col1", DataTypes.INT()),
                                new DataField(1, "col2", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);
        authTableColumns(identifier, singletonList("col2"));
        Table table = catalog.getTable(identifier);

        assertThatThrownBy(() -> table.newReadBuilder().newScan().plan())
                .hasMessageContaining("Table test_table_db.auth_table has no permission.");

        // no exception
        table.newReadBuilder().withProjection(new int[] {1}).newScan().plan();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void testTableAuthIncludesUnprojectedFilterFields(boolean streaming, boolean partitionFilter)
            throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_filter_columns");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        Arrays.asList(
                                new DataField(0, "public_id", DataTypes.INT()),
                                new DataField(1, "secret_score", DataTypes.INT())),
                        partitionFilter ? singletonList("secret_score") : Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap());
        commitRows(table, GenericRow.of(1, 10), GenericRow.of(2, 20), GenericRow.of(3, 30));
        authTableColumns(identifier, singletonList("public_id"));

        assertThatThrownBy(
                        () -> table.newReadBuilder().withProjection(new int[] {1}).newScan().plan())
                .hasMessageContaining("has no permission");

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0});
        if (partitionFilter) {
            readBuilder.withPartitionFilter(singletonMap("secret_score", "20"));
        } else {
            readBuilder.withFilter(new PredicateBuilder(table.rowType()).equal(1, 20));
        }
        TableScan scan = streaming ? readBuilder.newStreamScan() : readBuilder.newScan();
        TableRead read = readBuilder.newRead().executeFilter();
        assertThatThrownBy(
                        () -> {
                            try (RecordReader<InternalRow> reader =
                                    read.createReader(scan.plan().splits())) {
                                reader.forEachRemaining(row -> {});
                            }
                        })
                .hasMessageContaining("has no permission");

        // Granting the filter operand allows the same query without exposing the extra column.
        authTableColumns(identifier, Arrays.asList("public_id", "secret_score"));
        List<InternalRow> rows =
                collectRows(
                        read.createReader(scan.plan().splits()),
                        table.rowType().project("public_id"));
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getFieldCount()).isEqualTo(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(2);
    }

    @Test
    void testTableAuthWithCombinedPartitionFilter() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_combined_partition_filter");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p1", "p2", "v"),
                        Arrays.asList("p1", "p2"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRows(table, new String[] {"x", "a", "v1"}, new String[] {"y", "b", "v2"});
        authTableColumns(identifier, Arrays.asList("p1", "v"));

        RowType partitionType = table.rowType().project(table.partitionKeys());
        Predicate onP1 = new PredicateBuilder(partitionType).equal(0, BinaryString.fromString("x"));
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withProjection(new int[] {2})
                        .withPartitionFilter(
                                PartitionPredicate.and(
                                        Arrays.asList(
                                                PartitionPredicate.fromPredicate(
                                                        partitionType, onP1),
                                                PartitionPredicate.ALWAYS_TRUE)));
        assertThat(batchRead(table, readBuilder.newScan().plan().splits(), readBuilder))
                .containsExactly("+I[v1]");
    }

    @Test
    void testSnapshotMethods() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "snapshots_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                new Schema(
                        Lists.newArrayList(new DataField(0, "col", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        emptyMap(),
                        ""),
                true);
        Table table = catalog.getTable(identifier);

        assertThat(catalog.loadSnapshot(identifier, "EARLIEST")).isEmpty();
        assertThat(catalog.loadSnapshot(identifier, "LATEST")).isEmpty();

        batchWrite(table, singletonList(1));
        batchWrite(table, singletonList(1));
        batchWrite(table, singletonList(1));
        batchWrite(table, singletonList(1));

        assertThat(catalog.listSnapshotsPaged(identifier, null, null).getElements())
                .containsExactlyInAnyOrder(
                        table.snapshot(1), table.snapshot(2), table.snapshot(3), table.snapshot(4));

        assertThat(catalog.loadSnapshot(identifier, "3"))
                .isPresent()
                .get()
                .isEqualTo(table.snapshot(3));

        assertThat(catalog.loadSnapshot(identifier, "EARLIEST"))
                .isPresent()
                .get()
                .isEqualTo(table.snapshot(1));

        assertThat(catalog.loadSnapshot(identifier, "8")).isEmpty();

        assertThat(catalog.loadSnapshot(identifier, "LATEST"))
                .isPresent()
                .get()
                .isEqualTo(table.snapshot(4));

        table.createTag("MY_TAG", 2);
        assertThat(catalog.loadSnapshot(identifier, "MY_TAG"))
                .isPresent()
                .get()
                .isEqualTo(table.snapshot(2));

        assertThat(catalog.loadSnapshot(identifier, "NONE_TAG")).isEmpty();

        assertThat(catalog.loadSnapshot(identifier, "15")).isEmpty();

        // test more snapshots
        for (int i = 0; i < 10; i++) {
            batchWrite(table, singletonList(1));
        }
        RESTApi api = ((RESTCatalog) catalog).api();
        List<Snapshot> snapshots =
                PagedList.listAllFromPagedApi(
                        token -> api.listSnapshotsPaged(identifier, null, token));
        assertThat(snapshots)
                .containsExactlyInAnyOrder(
                        table.snapshot(1),
                        table.snapshot(2),
                        table.snapshot(3),
                        table.snapshot(4),
                        table.snapshot(5),
                        table.snapshot(6),
                        table.snapshot(7),
                        table.snapshot(8),
                        table.snapshot(9),
                        table.snapshot(10),
                        table.snapshot(11),
                        table.snapshot(12),
                        table.snapshot(13),
                        table.snapshot(14));

        // expire snapshots
        SnapshotManager snapshotManager = ((FileStoreTable) table).snapshotManager();
        snapshotManager.deleteSnapshot(1);
        snapshotManager.deleteSnapshot(2);
        snapshots =
                PagedList.listAllFromPagedApi(
                        token -> api.listSnapshotsPaged(identifier, null, token));
        assertThat(snapshots)
                .containsExactlyInAnyOrder(
                        table.snapshot(3),
                        table.snapshot(4),
                        table.snapshot(5),
                        table.snapshot(6),
                        table.snapshot(7),
                        table.snapshot(8),
                        table.snapshot(9),
                        table.snapshot(10),
                        table.snapshot(11),
                        table.snapshot(12),
                        table.snapshot(13),
                        table.snapshot(14));
    }

    @Test
    void testListConsumers() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "consumers_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                new Schema(
                        Lists.newArrayList(new DataField(0, "col", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        emptyMap(),
                        ""),
                true);
        FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(identifier);

        // Create some snapshots
        batchWrite(fileStoreTable, singletonList(1));
        batchWrite(fileStoreTable, singletonList(1));
        batchWrite(fileStoreTable, singletonList(1));

        // Create consumers
        ConsumerManager consumerManager =
                new ConsumerManager(fileStoreTable.fileIO(), fileStoreTable.location());
        consumerManager.resetConsumer("consumer1", new org.apache.paimon.consumer.Consumer(1));
        consumerManager.resetConsumer("consumer2", new org.apache.paimon.consumer.Consumer(2));

        // Test listConsumersPaged
        assertThat(catalog.listConsumersPaged(identifier, null, null).getElements().size())
                .isEqualTo(2);

        // Test with RESTApi directly
        RESTApi api = ((RESTCatalog) catalog).api();
        List<ConsumerInfo> consumers =
                PagedList.listAllFromPagedApi(
                        token -> api.listConsumersPaged(identifier, null, token));
        assertThat(consumers)
                .extracting(ConsumerInfo::getConsumerId)
                .containsExactlyInAnyOrder("consumer1", "consumer2");
        assertThat(consumers)
                .extracting(ConsumerInfo::getNextSnapshot)
                .containsExactlyInAnyOrder(1L, 2L);
    }

    @Test
    void testResetConsumer() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "reset_consumer_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                new Schema(
                        Lists.newArrayList(new DataField(0, "col", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        emptyMap(),
                        ""),
                true);
        FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(identifier);

        // Create some snapshots
        batchWrite(fileStoreTable, singletonList(1));
        batchWrite(fileStoreTable, singletonList(1));
        batchWrite(fileStoreTable, singletonList(1));

        // Create consumers
        ConsumerManager consumerManager =
                new ConsumerManager(fileStoreTable.fileIO(), fileStoreTable.location());
        consumerManager.resetConsumer("consumer1", new org.apache.paimon.consumer.Consumer(1));
        consumerManager.resetConsumer("consumer2", new org.apache.paimon.consumer.Consumer(2));

        // Verify initial state
        List<ConsumerInfo> consumers =
                PagedList.listAllFromPagedApi(
                        token ->
                                ((RESTCatalog) catalog)
                                        .api()
                                        .listConsumersPaged(identifier, null, token));
        assertThat(consumers).hasSize(2);

        // Test reset consumer with new snapshot id
        catalog.resetConsumer(identifier, "consumer1", 3L);

        // Verify consumer1 has been reset
        consumers =
                PagedList.listAllFromPagedApi(
                        token ->
                                ((RESTCatalog) catalog)
                                        .api()
                                        .listConsumersPaged(identifier, null, token));
        assertThat(consumers).hasSize(2);
        assertThat(consumers)
                .filteredOn(c -> c.getConsumerId().equals("consumer1"))
                .extracting(ConsumerInfo::getNextSnapshot)
                .containsExactly(3L);

        // Test reset consumer with null snapshot id (delete consumer)
        catalog.resetConsumer(identifier, "consumer2", null);

        // Verify consumer2 has been deleted
        consumers =
                PagedList.listAllFromPagedApi(
                        token ->
                                ((RESTCatalog) catalog)
                                        .api()
                                        .listConsumersPaged(identifier, null, token));
        assertThat(consumers).hasSize(1);
        assertThat(consumers).extracting(ConsumerInfo::getConsumerId).containsExactly("consumer1");
    }

    @Test
    public void testObjectTable() throws Exception {
        // create object table with custom options
        catalog.createDatabase("test_db", false);
        Identifier identifier = Identifier.create("test_db", "object_table");
        Schema schema =
                Schema.newBuilder()
                        .option(TYPE.key(), OBJECT_TABLE.toString())
                        .option("custom-key", "custom-value")
                        .build();
        catalog.createTable(identifier, schema, false);
        Table table = catalog.getTable(identifier);
        assertThat(table).isInstanceOf(ObjectTable.class);
        ObjectTable objectTable = (ObjectTable) table;

        // verify options are preserved
        assertThat(objectTable.options()).containsEntry("custom-key", "custom-value");
        assertThat(objectTable.options().containsKey("path")).isTrue();

        // verify copy merges dynamic options
        ObjectTable copiedTable =
                objectTable.copy(Collections.singletonMap("dynamic-key", "dynamic-value"));
        assertThat(copiedTable.options()).containsEntry("custom-key", "custom-value");
        assertThat(copiedTable.options()).containsEntry("dynamic-key", "dynamic-value");

        // verify copy can override existing options
        ObjectTable overriddenTable =
                objectTable.copy(Collections.singletonMap("custom-key", "overridden"));
        assertThat(overriddenTable.options()).containsEntry("custom-key", "overridden");

        // verify original table is not modified after copy
        assertThat(objectTable.options()).containsEntry("custom-key", "custom-value");
        assertThat(objectTable.options()).doesNotContainKey("dynamic-key");

        // write file to object path
        FileIO fileIO = objectTable.fileIO();
        Path path = new Path(objectTable.location());
        fileIO.writeFile(new Path(path, "my_file1"), "my_content1", false);
        fileIO.writeFile(new Path(path, "my_file2"), "my_content2", false);
        fileIO.writeFile(new Path(path, "dir1/my_file3"), "my_content3", false);

        // read from object table
        ReadBuilder readBuilder = objectTable.newReadBuilder();
        List<String> files = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(row -> files.add(row.getString(0).toString()));
        assertThat(files).containsExactlyInAnyOrder("my_file1", "my_file2", "dir1/my_file3");
    }

    @Test
    public void testCreateLanceTable() throws Exception {
        Catalog catalog = newRestCatalogWithDataToken();
        catalog.createDatabase("test_db", false);
        List<String> tables = catalog.listTables("test_db");
        assertThat(tables).isEmpty();

        Map<String, String> options = new HashMap<>();
        options.put("type", "lance-table");
        options.put("a", "b");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "col1", DataTypes.STRING()),
                                new DataField(2, "col2", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");
        catalog.createTable(Identifier.create("test_db", "table1"), schema, false);

        tables = catalog.listTables("test_db");
        Table table = catalog.getTable(Identifier.create("test_db", "table1"));
        assertThat(table.options()).containsEntry("a", "b");
        assertThat(table.options().containsKey("path")).isTrue();
        assertThat(table.fileIO()).isInstanceOf(RESTTokenFileIO.class);
        assertThat(tables).containsExactlyInAnyOrder("table1");
    }

    @Test
    public void testCreateIcebergTable() throws Exception {
        Catalog catalog = newRestCatalogWithDataToken();
        catalog.createDatabase("test_db", false);
        List<String> tables = catalog.listTables("test_db");
        assertThat(tables).isEmpty();

        Map<String, String> options = new HashMap<>();
        options.put("type", "iceberg-table");
        options.put("a", "b");
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pt", DataTypes.INT()),
                                new DataField(1, "col1", DataTypes.STRING()),
                                new DataField(2, "col2", DataTypes.STRING()),
                                new DataField(3, "payload", DataTypes.VARIANT())),
                        Collections.singletonList("pt"),
                        Collections.emptyList(),
                        options,
                        "");
        catalog.createTable(Identifier.create("test_db", "table1"), schema, false);

        tables = catalog.listTables("test_db");
        Table table = catalog.getTable(Identifier.create("test_db", "table1"));
        assertThat(table.options()).containsEntry("a", "b");
        assertThat(table.options().containsKey("path")).isTrue();
        assertThat(table.partitionKeys()).containsExactly("pt");
        assertThat(table.fileIO()).isInstanceOf(RESTTokenFileIO.class);
        assertThat(tables).containsExactlyInAnyOrder("table1");
        assertThat(table.uuid()).isNotEmpty();
        assertThat(table.uuid()).isNotEqualTo(table.fullName());
        assertThat(table.rowType().getField("payload").type())
                .isInstanceOf(org.apache.paimon.types.VariantType.class);
    }

    @Test
    void testAllTablesAndAllPartitionsTable() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "all_tables");

        // create table
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("f1", DataTypes.INT())
                        .column("f2", DataTypes.INT())
                        .primaryKey("pk", "f1")
                        .partitionKeys("f1")
                        .option("bucket", "1")
                        .build(),
                true);
        Table table = catalog.getTable(identifier);

        // write table
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(GenericRow.of(1, 1, 1));
        write.write(GenericRow.of(2, 2, 2));
        List<CommitMessage> messages = write.prepareCommit();
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(messages);
        write.close();
        commit.close();

        // query tables
        Table tables = catalog.getTable(Identifier.create("sys", "tables"));
        InternalRow row;
        {
            ReadBuilder readBuilder = tables.newReadBuilder();
            List<Split> splits = readBuilder.newScan().plan().splits();
            TableRead read = readBuilder.newRead();
            RecordReader<InternalRow> reader = read.createReader(splits);
            List<InternalRow> result = new ArrayList<>();
            reader.forEachRemaining(result::add);
            assertThat(result).hasSize(1);
            row = result.get(0);
        }

        Consumer<InternalRow> tablesCheck =
                r -> {
                    assertThat(r.getString(0).toString()).isEqualTo("test_table_db");
                    assertThat(r.getString(1).toString()).isEqualTo("all_tables");
                    assertThat(r.getString(2).toString()).isEqualTo("table");
                    assertThat(r.getBoolean(3)).isEqualTo(true);
                    assertThat(r.getBoolean(4)).isEqualTo(true);
                    assertThat(r.getString(5).toString()).isEqualTo("owner");
                    assertThat(r.getLong(6)).isEqualTo(1);
                    assertThat(r.getString(7).toString()).isEqualTo("created");
                    assertThat(r.getLong(8)).isEqualTo(1);
                    assertThat(r.getString(9).toString()).isEqualTo("updated");
                    assertThat(r.getLong(10)).isEqualTo(2);
                    assertThat(r.getLong(11)).isGreaterThan(0);
                    assertThat(r.getLong(12)).isEqualTo(2);
                };
        tablesCheck.accept(row);

        // check tables types
        tablesCheck.accept(new InternalRowSerializer(tables.rowType()).toBinaryRow(row));

        // query partitions
        Table partitions = catalog.getTable(Identifier.create("sys", "partitions"));
        List<InternalRow> result = new ArrayList<>();
        {
            ReadBuilder readBuilder = partitions.newReadBuilder();
            List<Split> splits = readBuilder.newScan().plan().splits();
            TableRead read = readBuilder.newRead();
            RecordReader<InternalRow> reader = read.createReader(splits);
            reader.forEachRemaining(result::add);
            assertThat(result).hasSize(2);
        }

        Consumer<InternalRow> partitionsCheck =
                r -> {
                    assertThat(r.getString(0).toString()).isEqualTo("test_table_db");
                    assertThat(r.getString(1).toString()).isEqualTo("all_tables");
                    assertThat(r.getString(2).toString()).isEqualTo("f1=2");
                    assertThat(r.getLong(3)).isEqualTo(1);
                    assertThat(r.getLong(4)).isGreaterThan(0);
                    assertThat(r.getLong(5)).isEqualTo(1);
                    assertThat(r.getBoolean(7)).isEqualTo(false);
                };
        partitionsCheck.accept(result.get(0));

        // check types
        partitionsCheck.accept(
                new InternalRowSerializer(partitions.rowType()).toBinaryRow(result.get(0)));
    }

    @Test
    void testReadPartitionsTable() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "partitions_audit_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("f1", DataTypes.INT())
                        .primaryKey("pk")
                        .partitionKeys("f1")
                        .option("bucket", "1")
                        .option("metastore.partitioned-table", "true")
                        .build(),
                true);

        Table table = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, 1));
            commit.commit(write.prepareCommit());
        }

        Table partitionsTable =
                catalog.getTable(
                        Identifier.create(
                                identifier.getDatabaseName(),
                                identifier.getObjectName() + "$partitions"));
        ReadBuilder readBuilder = partitionsTable.newReadBuilder();
        List<Split> splits = readBuilder.newScan().plan().splits();
        TableRead read = readBuilder.newRead();
        List<InternalRow> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader = read.createReader(splits)) {
            reader.forEachRemaining(result::add);
        }

        assertThat(result).isNotEmpty();
        for (InternalRow row : result) {
            if (!row.isNullAt(5)) { // created_at
                assertThat(row.getTimestamp(5, 3)).isNotNull();
            }
            assertThat(row.isNullAt(6)).isFalse(); // created_by
            assertThat(row.getString(6).toString()).isEqualTo("created");

            assertThat(row.isNullAt(7)).isFalse(); // updated_by
            assertThat(row.getString(7).toString()).isEqualTo("updated");

            if (!row.isNullAt(8)) {
                String optionsJson = row.getString(8).toString();
                assertThat(optionsJson).isNotEmpty();
            }
        }
    }

    private TestPagedResponse generateTestPagedResponse(
            Map<String, String> queryParams,
            List<Integer> testData,
            int maxResults,
            AtomicInteger fetchTimes,
            boolean supportPageTokenNull) {
        String nextToken = queryParams.getOrDefault(PAGE_TOKEN, null);
        fetchTimes.incrementAndGet();
        if (nextToken == null) {
            return new TestPagedResponse(maxResults + "", testData.subList(0, maxResults));
        } else {
            int index = Integer.parseInt(nextToken);
            if (index >= testData.size()) {
                return new TestPagedResponse(null, null);
            } else {
                int endIndex = Math.min((index + maxResults), testData.size());
                String nextPageToken =
                        supportPageTokenNull && endIndex >= (testData.size())
                                ? null
                                : endIndex + "";
                return new TestPagedResponse(nextPageToken, testData.subList(index, endIndex));
            }
        }
    }

    @Override
    protected boolean supportsFormatTable() {
        return true;
    }

    @Override
    protected boolean supportsAlterFormatTable() {
        return true;
    }

    @Override
    protected boolean supportPartitions() {
        return true;
    }

    @Override
    protected boolean supportsView() {
        return true;
    }

    @Override
    protected boolean supportPagedList() {
        return true;
    }

    @Override
    protected boolean supportsAlterDatabase() {
        return true;
    }

    @Override
    protected boolean supportsReplaceTable() {
        return true;
    }

    // TODO implement this
    @Override
    @Test
    public void testTableUUID() {}

    @Test
    public void testCreateExternalTable(@TempDir java.nio.file.Path path) throws Exception {
        // Create external table with specified location
        Path externalTablePath = new Path(path.toString(), "external_table_location");

        Map<String, String> options = new HashMap<>();
        options.put("type", TableType.TABLE.toString());
        options.put("path", externalTablePath.toString());

        Schema externalTableSchema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "name", DataTypes.STRING()),
                                new DataField(2, "age", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "External table for testing");

        // Create database and external table
        restCatalog.createDatabase("test_external_table_db", true);
        Identifier identifier = Identifier.create("test_external_table_db", "external_test_table");

        try {
            catalog.dropTable(identifier, true);
        } catch (Exception e) {
            // Ignore drop errors - table might not exist
        }

        // Pre-create external table directory and schema files (simulating existing external table)
        createExternalTableDirectory(externalTablePath, externalTableSchema);

        catalog.createTable(identifier, externalTableSchema, false);

        // Verify table exists
        Table table = catalog.getTable(identifier);
        assertThat(table).isNotNull();

        // Verify table is external (path should be the specified external path)
        FileIO fileIO = table.fileIO();
        assertTrue(fileIO.exists(externalTablePath), "External table path should exist");

        // Verify table metadata
        assertThat(table.comment()).isEqualTo(Optional.of("External table for testing"));
        assertThat(table.rowType().getFieldCount()).isEqualTo(3);
        assertThat(table.rowType().getFieldNames()).containsExactly("id", "name", "age");

        // Test writing data to external table
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        BatchTableCommit commit = writeBuilder.newCommit();

        // Write test data
        InternalRowSerializer serializer = InternalSerializers.create(table.rowType());
        InternalRow row1 = GenericRow.of(100, BinaryString.fromString("Alice"), 25);
        InternalRow row2 = GenericRow.of(200, BinaryString.fromString("Bob"), 30);

        write.write(row1);
        write.write(row2);
        List<CommitMessage> commitMessages = write.prepareCommit();
        commit.commit(commitMessages);
        write.close();
        commit.close();

        // Verify data can be read from external table
        ReadBuilder readBuilder = table.newReadBuilder();
        TableRead read = readBuilder.newRead();
        List<Split> splits = readBuilder.newScan().plan().splits();

        List<InternalRow> results = new ArrayList<>();
        for (Split split : splits) {
            try (RecordReader<InternalRow> reader = read.createReader(split)) {
                reader.forEachRemaining(results::add);
            }
        }

        // Verify we can read data from external table (at least one row)
        assertThat(results).isNotEmpty();

        // Verify the data structure is correct
        for (InternalRow row : results) {
            assertThat(row.getInt(0)).isGreaterThan(0); // id should be positive
            assertThat(row.getString(1).toString()).isNotEmpty(); // name should not be empty
            assertThat(row.getInt(2)).isGreaterThan(0); // age should be positive
        }

        // Test snapshot reading functionality - should read from client side, not server side
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        SnapshotManager snapshotManager = fileStoreTable.snapshotManager();

        // Verify that snapshot manager can read latest snapshot ID from file system
        Long latestSnapshotId = snapshotManager.latestSnapshotId();
        assertThat(latestSnapshotId).isNotNull();
        assertThat(latestSnapshotId).isPositive();

        // Verify that snapshot manager can read the latest snapshot from file system
        Snapshot latestSnapshot = snapshotManager.latestSnapshot();
        assertThat(latestSnapshot).isNotNull();
        assertThat(latestSnapshot.id()).isEqualTo(latestSnapshotId);

        // Verify that snapshot manager can read specific snapshot from file system
        Snapshot specificSnapshot = snapshotManager.snapshot(latestSnapshotId);
        assertThat(specificSnapshot).isNotNull();
        assertThat(specificSnapshot.id()).isEqualTo(latestSnapshotId);

        // Verify snapshot contains our committed data
        assertThat(latestSnapshot.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);

        // Test that external table can be listed in catalog
        List<String> tables = catalog.listTables("test_external_table_db");
        assertThat(tables).contains("external_test_table");

        // Test that external table can be accessed again after operations
        Table tableAgain = catalog.getTable(identifier);
        assertThat(tableAgain).isNotNull();
        assertThat(tableAgain.comment()).isEqualTo(Optional.of("External table for testing"));
    }

    @Test
    public void testCreateExternalTableWithSchemaInference(@TempDir java.nio.file.Path path)
            throws Exception {
        Path externalTablePath = new Path(path.toString(), "external_table_inference_location");
        DEFAULT_TABLE_SCHEMA.options().put(CoreOptions.PATH.key(), externalTablePath.toString());
        restCatalog.createDatabase("test_schema_inference_db", true);
        Identifier identifier =
                Identifier.create("test_schema_inference_db", "external_inference_table");
        try {
            catalog.dropTable(identifier, true);
        } catch (Exception e) {
            // Ignore drop errors
        }

        createExternalTableDirectory(externalTablePath, DEFAULT_TABLE_SCHEMA);
        Schema emptySchema =
                new Schema(
                        Lists.newArrayList(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        DEFAULT_TABLE_SCHEMA.options(),
                        "");
        catalog.createTable(identifier, emptySchema, false);

        Table table = catalog.getTable(identifier);
        assertThat(table).isNotNull();
        assertThat(table.rowType().getFieldCount()).isEqualTo(3);
        assertThat(table.rowType().getFieldNames()).containsExactly("pk", "col1", "col2");

        Schema clientProvidedSchema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "col1", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        DEFAULT_TABLE_SCHEMA.options(),
                        "");
        // schema mismatch should throw an exception
        Assertions.assertThrows(
                RuntimeException.class,
                () -> catalog.createTable(identifier, clientProvidedSchema, false));
        DEFAULT_TABLE_SCHEMA.options().remove(CoreOptions.PATH.key());
    }

    @Test
    public void testReadSystemTablesWithExternalTable(@TempDir java.nio.file.Path path)
            throws Exception {
        // Create an external table
        Path externalTablePath = new Path(path.toString(), "external_sys_table_location");
        DEFAULT_TABLE_SCHEMA.options().put(CoreOptions.PATH.key(), externalTablePath.toString());

        restCatalog.createDatabase("test_sys_table_db", true);
        Identifier identifier = Identifier.create("test_sys_table_db", "external_sys_table");

        try {
            catalog.dropTable(identifier, true);
        } catch (Exception e) {
            // Ignore drop errors
        }

        createExternalTableDirectory(externalTablePath, DEFAULT_TABLE_SCHEMA);
        catalog.createTable(identifier, DEFAULT_TABLE_SCHEMA, false);

        // Test reading system table with external table
        Identifier allTablesIdentifier = Identifier.create("sys", "tables");
        Table allTablesTable = catalog.getTable(allTablesIdentifier);
        assertThat(allTablesTable).isNotNull();

        ReadBuilder readBuilder = allTablesTable.newReadBuilder();
        TableRead read = readBuilder.newRead();
        List<Split> splits = readBuilder.newScan().plan().splits();

        List<InternalRow> results = new ArrayList<>();
        for (Split split : splits) {
            try (RecordReader<InternalRow> reader = read.createReader(split)) {
                reader.forEachRemaining(results::add);
            }
        }

        // Verify external table appears in system table
        assertThat(results).isNotEmpty();
        boolean foundExternalTable = false;
        for (InternalRow row : results) {
            String databaseName = row.getString(0).toString();
            String tableName = row.getString(1).toString();
            if ("test_sys_table_db".equals(databaseName)
                    && "external_sys_table".equals(tableName)) {
                foundExternalTable = true;
                break;
            }
        }
        assertThat(foundExternalTable).isTrue();
        DEFAULT_TABLE_SCHEMA.options().remove(CoreOptions.PATH.key());
    }

    @Test
    void testColumnMaskingApplyOnRead() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_apply");
        catalog.createDatabase(identifier.getDatabaseName(), true);

        // Create table with multiple columns of different types
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "col1", DataTypes.STRING()));
        fields.add(new DataField(1, "col2", DataTypes.STRING()));
        fields.add(new DataField(2, "col3", DataTypes.INT()));
        fields.add(new DataField(3, "col4", DataTypes.STRING()));
        fields.add(new DataField(4, "col5", DataTypes.STRING()));

        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);

        Table table = catalog.getTable(identifier);

        // Write test data
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(
                GenericRow.of(
                        BinaryString.fromString("hello"),
                        BinaryString.fromString("world"),
                        100,
                        BinaryString.fromString("test"),
                        BinaryString.fromString("data")));
        write.write(
                GenericRow.of(
                        BinaryString.fromString("foo"),
                        BinaryString.fromString("bar"),
                        200,
                        BinaryString.fromString("example"),
                        BinaryString.fromString("value")));
        List<CommitMessage> messages = write.prepareCommit();
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(messages);
        write.close();
        commit.close();

        // Set up column masking with various transform types
        Map<String, Transform> columnMasking = new HashMap<>();

        // Test 1: ConcatTransform - mask col1 with "****"
        ConcatTransform concatTransform =
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("****")));
        columnMasking.put("col1", concatTransform);

        // Test 2: UpperTransform - convert col2 to uppercase
        UpperTransform upperTransform =
                new UpperTransform(
                        Collections.singletonList(new FieldRef(1, "col2", DataTypes.STRING())));
        columnMasking.put("col2", upperTransform);

        // Test 3: CastTransform - cast col3 (INT) to STRING
        CastTransform castTransform =
                new CastTransform(new FieldRef(2, "col3", DataTypes.INT()), DataTypes.STRING());
        columnMasking.put("col3", castTransform);

        // Test 4: ConcatWsTransform - concatenate col4 with separator
        ConcatWsTransform concatWsTransform =
                new ConcatWsTransform(
                        java.util.Arrays.asList(
                                BinaryString.fromString("-"),
                                BinaryString.fromString("prefix"),
                                new FieldRef(3, "col4", DataTypes.STRING())));
        columnMasking.put("col4", concatWsTransform);

        // col5 is intentionally not masked to verify unmasked columns work correctly

        setColumnMasking(identifier, columnMasking);

        // Read and verify masked data
        ReadBuilder readBuilder = table.newReadBuilder();
        List<Split> splits = readBuilder.newScan().plan().splits();
        TableRead read = readBuilder.newRead();
        RecordReader<InternalRow> reader = read.createReader(splits);

        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);

        assertThat(rows).hasSize(2);

        // Verify first row
        InternalRow row1 = rows.get(0);
        assertThat(row1.getString(0).toString())
                .isEqualTo("****"); // col1 masked with ConcatTransform
        assertThat(row1.getString(1).toString())
                .isEqualTo("WORLD"); // col2 masked with UpperTransform
        assertThat(row1.getString(2).toString())
                .isEqualTo("100"); // col3 masked with CastTransform (INT->STRING)
        assertThat(row1.getString(3).toString())
                .isEqualTo("prefix-test"); // col4 masked with ConcatWsTransform
        assertThat(row1.getString(4).toString())
                .isEqualTo("data"); // col5 NOT masked - original value

        // Verify second row
        InternalRow row2 = rows.get(1);
        assertThat(row2.getString(0).toString())
                .isEqualTo("****"); // col1 masked with ConcatTransform
        assertThat(row2.getString(1).toString())
                .isEqualTo("BAR"); // col2 masked with UpperTransform
        assertThat(row2.getString(2).toString())
                .isEqualTo("200"); // col3 masked with CastTransform (INT->STRING)
        assertThat(row2.getString(3).toString())
                .isEqualTo("prefix-example"); // col4 masked with ConcatWsTransform
        assertThat(row2.getString(4).toString())
                .isEqualTo("value"); // col5 NOT masked - original value
    }

    private Table createMaskingAuthTable(
            Identifier identifier, List<DataField> fields, Map<String, String> extraOptions)
            throws Exception {
        return createMaskingAuthTable(
                identifier, fields, Collections.emptyList(), Collections.emptyList(), extraOptions);
    }

    private Table createMaskingAuthTable(
            Identifier identifier,
            List<DataField> fields,
            List<String> partitionKeys,
            List<String> primaryKeys,
            Map<String, String> extraOptions)
            throws Exception {
        catalog.createDatabase(identifier.getDatabaseName(), true);
        Map<String, String> options = new HashMap<>(extraOptions);
        options.put(QUERY_AUTH_ENABLED.key(), "true");
        catalog.createTable(
                identifier, new Schema(fields, partitionKeys, primaryKeys, options, ""), true);
        return catalog.getTable(identifier);
    }

    private static LeafPredicate leaf(
            int index, String name, DataType type, LeafFunction function, Object literal) {
        return LeafPredicate.of(
                new FieldTransform(new FieldRef(index, name, type)),
                function,
                Collections.singletonList(literal));
    }

    private void setColumnMask(Identifier identifier, String target, Transform transform) {
        Map<String, Transform> masking = new HashMap<>();
        masking.put(target, transform);
        setColumnMasking(identifier, masking);
    }

    /** Masks {@code target} with the constant {@code ****}. */
    private void maskConstant(Identifier identifier, String target) {
        setColumnMask(
                identifier,
                target,
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("****"))));
    }

    private static List<DataField> stringFields(String... names) {
        List<DataField> fields = new ArrayList<>();
        for (int i = 0; i < names.length; i++) {
            fields.add(new DataField(i, names[i], DataTypes.STRING()));
        }
        return fields;
    }

    private static void writeStringRows(Table table, String[]... rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        for (String[] values : rows) {
            Object[] converted = new Object[values.length];
            for (int i = 0; i < values.length; i++) {
                converted[i] = BinaryString.fromString(values[i]);
            }
            write.write(GenericRow.of(converted));
        }
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();
    }

    private static void writeStringRow(Table table, String... values) throws Exception {
        writeStringRows(table, values);
    }

    private void maskDisplayWithFullName(Identifier identifier) {
        setColumnMask(
                identifier,
                "display",
                new ConcatWsTransform(
                        Arrays.asList(
                                BinaryString.fromString("-"),
                                new FieldRef(0, "first", DataTypes.STRING()),
                                new FieldRef(1, "last", DataTypes.STRING()))));
    }

    private static List<InternalRow> collectRows(RecordReader<InternalRow> reader, RowType rowType)
            throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(InternalRowUtils.copyInternalRow(row, rowType)));
        return rows;
    }

    @Test
    void testColumnMaskingCrossColumnWithProjection() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_cross_column");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("first", "last", "display", "other"),
                        Collections.emptyMap());
        writeStringRows(
                table,
                new String[] {"john", "doe", "ignored", "o1"},
                new String[] {"jane", "roe", "ignored", "o2"});
        maskDisplayWithFullName(identifier);

        // Trusted masking inputs do not require the caller to have column access.
        authTableColumns(identifier, singletonList("display"));

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {2});
        List<Split> splits = readBuilder.newScan().plan().splits();
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(splits),
                        table.rowType().project("display"));

        assertThat(rows).hasSize(2);
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(1);
        }
        assertThat(
                        rows.stream()
                                .map(row -> row.getString(0).toString())
                                .collect(java.util.stream.Collectors.toList()))
                .containsExactlyInAnyOrder("john-doe", "jane-roe");
    }

    @Test
    void testColumnMaskingProjectionAcrossMultipleSplits() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_multi_split");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("first", "last", "display"),
                        Collections.singletonMap(
                                CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b"));
        writeStringRow(table, "john", "doe", "ignored");
        writeStringRow(table, "jane", "roe", "ignored");
        maskDisplayWithFullName(identifier);

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {2});
        List<Split> splits = readBuilder.newScan().plan().splits();
        assertThat(splits.size()).isGreaterThan(1);
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(splits),
                        table.rowType().project("display"));

        List<String> values = new ArrayList<>();
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(1);
            values.add(row.getString(0).toString());
        }
        assertThat(values).containsExactlyInAnyOrder("john-doe", "jane-roe");
    }

    @Test
    void testColumnMaskingOnRowFilterColumnWithProjection() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_filter_target");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("first", "last", "display", "other"),
                        Collections.emptyMap());
        writeStringRow(table, "john", "doe", "secret", "o1");

        LeafPredicate displayFilter =
                leaf(
                        2,
                        "display",
                        DataTypes.STRING(),
                        Equal.INSTANCE,
                        BinaryString.fromString("secret"));
        setRowFilter(identifier, Collections.singletonList(displayFilter));
        maskDisplayWithFullName(identifier);

        // Trusted row-filter inputs do not require the caller to have column access either.
        authTableColumns(identifier, singletonList("other"));

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {3});
        List<Split> splits = readBuilder.newScan().plan().splits();
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(splits),
                        table.rowType().project("other"));

        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getFieldCount()).isEqualTo(1);
        assertThat(rows.get(0).getString(0).toString()).isEqualTo("o1");
    }

    @Test
    void testColumnMaskingRevokedOnSameTableRead() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_revoked");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("first", "last", "display"),
                        Collections.emptyMap());
        writeStringRow(table, "john", "doe", "plain");
        maskDisplayWithFullName(identifier);

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {2});
        TableRead read = readBuilder.newRead();
        List<InternalRow> masked =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("display"));
        assertThat(masked).hasSize(1);
        assertThat(masked.get(0).getString(0).toString()).isEqualTo("john-doe");

        setColumnMasking(identifier, new HashMap<>());
        List<InternalRow> plain =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("display"));
        assertThat(plain).hasSize(1);
        assertThat(plain.get(0).getFieldCount()).isEqualTo(1);
        assertThat(plain.get(0).getString(0).toString()).isEqualTo("plain");
    }

    @Test
    void testColumnMaskingGrantedAfterReadSchemaFixed() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_granted");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("first", "last", "display"),
                        Collections.emptyMap());
        writeStringRow(table, "john", "doe", "plain");

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {2});
        TableRead read = readBuilder.newRead();
        List<InternalRow> plain =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("display"));
        assertThat(plain.get(0).getString(0).toString()).isEqualTo("plain");

        // a mask granted afterwards needs columns outside that projection: the same reader
        // widens for this split and still emits only the projected column
        maskDisplayWithFullName(identifier);
        List<InternalRow> masked =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("display"));
        assertThat(masked.get(0).getFieldCount()).isEqualTo(1);
        assertThat(masked.get(0).getString(0).toString()).isEqualTo("john-doe");
    }

    @Test
    void testColumnMaskingPreservesNestedProjection() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_nested");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "display", DataTypes.STRING()));
        fields.add(
                new DataField(
                        1,
                        "s",
                        DataTypes.ROW(
                                new DataField(2, "a", DataTypes.STRING()),
                                new DataField(3, "b", DataTypes.STRING()))));
        fields.add(new DataField(4, "extra", DataTypes.STRING()));
        Table table = createMaskingAuthTable(identifier, fields, Collections.emptyMap());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(
                GenericRow.of(
                        BinaryString.fromString("ignored"),
                        GenericRow.of(BinaryString.fromString("AV"), BinaryString.fromString("BV")),
                        BinaryString.fromString("EX")));
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();

        RowType tableRowType = table.rowType();
        DataField sField = tableRowType.getField("s");
        RowType prunedS = ((RowType) sField.type()).project("b");
        RowType prunedReadType =
                new RowType(
                        Arrays.asList(
                                tableRowType.getField("display"),
                                new DataField(sField.id(), "s", prunedS)));

        ReadBuilder readBuilder = table.newReadBuilder().withReadType(prunedReadType);
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        prunedReadType);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getRow(1, 1).getString(0).toString()).isEqualTo("BV");

        setColumnMask(
                identifier,
                "display",
                new ConcatWsTransform(
                        Arrays.asList(
                                BinaryString.fromString("-"),
                                new FieldRef(4, "extra", DataTypes.STRING()))));

        readBuilder = table.newReadBuilder().withReadType(prunedReadType);
        rows =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        prunedReadType);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getFieldCount()).isEqualTo(2);
        assertThat(rows.get(0).getString(0).toString()).isEqualTo("EX");
        assertThat(rows.get(0).getRow(1, 1).getString(0).toString()).isEqualTo("BV");
    }

    @Test
    void testColumnMaskingStaleRuleFailsClosed() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_stale");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("first", "last", "display"),
                        Collections.emptyMap());
        writeStringRow(table, "john", "doe", "secret");

        maskConstant(identifier, "renamed_away");
        assertThatThrownBy(() -> readFully(table))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist in table schema");

        setColumnMask(
                identifier,
                "display",
                new ConcatWsTransform(
                        Arrays.asList(
                                BinaryString.fromString("-"),
                                new FieldRef(0, "ghost", DataTypes.STRING()))));
        assertThatThrownBy(() -> readFully(table))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist in table schema");
    }

    @Test
    void testColumnMaskingRuleChangeOnRetainedColumn() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_retained");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("display", "hidden_a", "hidden_b"),
                        Collections.emptyMap());
        writeStringRow(table, "d1", "a1", "b1");

        Map<String, Transform> rules = new HashMap<>();
        rules.put(
                "display",
                new ConcatWsTransform(
                        Arrays.asList(
                                BinaryString.fromString("-"),
                                new FieldRef(1, "hidden_a", DataTypes.STRING()))));
        setColumnMasking(identifier, rules);

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0});
        TableRead read = readBuilder.newRead();
        List<InternalRow> masked =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("display"));
        assertThat(masked.get(0).getString(0).toString()).isEqualTo("a1");

        rules.clear();
        rules.put(
                "hidden_a",
                new ConcatWsTransform(
                        Arrays.asList(
                                BinaryString.fromString("-"),
                                new FieldRef(2, "hidden_b", DataTypes.STRING()))));
        setColumnMasking(identifier, rules);
        List<InternalRow> plain =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("display"));
        assertThat(plain).hasSize(1);
        assertThat(plain.get(0).getFieldCount()).isEqualTo(1);
        assertThat(plain.get(0).getString(0).toString()).isEqualTo("d1");
    }

    @Test
    void testColumnMaskingRejectsNestedPrunedMaskTarget() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_pruned_target");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "display", DataTypes.STRING()));
        fields.add(
                new DataField(
                        1,
                        "s",
                        DataTypes.ROW(
                                new DataField(2, "a", DataTypes.STRING()),
                                new DataField(3, "b", DataTypes.STRING()))));
        Table table = createMaskingAuthTable(identifier, fields, Collections.emptyMap());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(
                GenericRow.of(
                        BinaryString.fromString("d1"),
                        GenericRow.of(
                                BinaryString.fromString("AV"), BinaryString.fromString("BV"))));
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();

        RowType tableRowType = table.rowType();
        DataField sField = tableRowType.getField("s");
        maskConstant(identifier, "s");

        RowType prunedS = ((RowType) sField.type()).project("b");
        RowType prunedReadType =
                new RowType(
                        Arrays.asList(
                                tableRowType.getField("display"),
                                new DataField(sField.id(), "s", prunedS)));
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(prunedReadType);
        assertThatThrownBy(
                        () ->
                                collectRows(
                                        readBuilder
                                                .newRead()
                                                .createReader(
                                                        readBuilder.newScan().plan().splits()),
                                        prunedReadType))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("pruned");
    }

    @Test
    void testColumnMaskingOnColumnAddedAfterSnapshot() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_time_travel");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("first", "display"), Collections.emptyMap());
        writeStringRow(table, "john", "d1"); // snapshot 1

        catalog.alterTable(
                identifier,
                Collections.singletonList(SchemaChange.addColumn("extra", DataTypes.STRING())),
                false);
        maskConstant(identifier, "extra");

        Table latest = catalog.getTable(identifier);
        ReadBuilder latestRead = latest.newReadBuilder();
        List<InternalRow> latestRows =
                collectRows(
                        latestRead.newRead().createReader(latestRead.newScan().plan().splits()),
                        latest.rowType());
        assertThat(latestRows).hasSize(1);
        assertThat(latestRows.get(0).getString(2).toString()).isEqualTo("****");

        Table old =
                catalog.getTable(identifier)
                        .copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        ReadBuilder oldRead = old.newReadBuilder();
        List<InternalRow> oldRows =
                collectRows(
                        oldRead.newRead().createReader(oldRead.newScan().plan().splits()),
                        old.rowType());
        assertThat(oldRows).hasSize(1);
        assertThat(oldRows.get(0).getString(0).toString()).isEqualTo("john");
    }

    @Test
    void testColumnMaskingRenamedColumnTimeTravelFailsClosed() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_rename_travel");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("first", "secret"), Collections.emptyMap());
        writeStringRow(table, "john", "s1"); // snapshot 1, column named "secret"

        catalog.alterTable(
                identifier,
                Collections.singletonList(SchemaChange.renameColumn("secret", "masked_secret")),
                false);
        maskConstant(identifier, "masked_secret");

        Table latest = catalog.getTable(identifier);
        ReadBuilder latestRead = latest.newReadBuilder();
        List<InternalRow> latestRows =
                collectRows(
                        latestRead.newRead().createReader(latestRead.newScan().plan().splits()),
                        latest.rowType());
        assertThat(latestRows.get(0).getString(1).toString()).isEqualTo("****");

        Table old =
                catalog.getTable(identifier)
                        .copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        ReadBuilder oldRead = old.newReadBuilder();
        assertThatThrownBy(() -> oldRead.newScan().plan())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("renamed");
    }

    @Test
    void testColumnMaskingSystemTargetInertWhenUnprojected() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_system_target");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("display", "other"),
                        Collections.singletonMap(CoreOptions.ROW_TRACKING_ENABLED.key(), "true"));
        writeStringRow(table, "d1", "o1");

        maskConstant(identifier, "_ROW_ID");

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0});
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("display"));
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getString(0).toString()).isEqualTo("d1");
    }

    @Test
    void testColumnMaskingInertTargetWithRenamedInputTimeTravel() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_inert_input");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("first", "old_input"), Collections.emptyMap());
        writeStringRow(table, "john", "in1"); // snapshot 1

        catalog.alterTable(
                identifier,
                Collections.singletonList(SchemaChange.renameColumn("old_input", "renamed_input")),
                false);
        catalog.alterTable(
                identifier,
                Collections.singletonList(SchemaChange.addColumn("display", DataTypes.STRING())),
                false);
        setColumnMask(
                identifier,
                "display",
                new FieldTransform(new FieldRef(1, "renamed_input", DataTypes.STRING())));

        Table old =
                catalog.getTable(identifier)
                        .copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        ReadBuilder oldRead = old.newReadBuilder();
        List<InternalRow> rows =
                collectRows(
                        oldRead.newRead().createReader(oldRead.newScan().plan().splits()),
                        old.rowType());
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getString(0).toString()).isEqualTo("john");
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("in1");
    }

    @Test
    void testColumnMaskingRevalidatedAfterRulesDisappear() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_revalidate");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("first", "secret"), Collections.emptyMap());
        writeStringRow(table, "john", "s1");

        StreamTableScan scan = table.newReadBuilder().newStreamScan();

        Map<String, Transform> masking = new HashMap<>();
        masking.put(
                "secret",
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("****"))));
        setColumnMasking(identifier, masking);
        scan.plan();

        setColumnMasking(identifier, Collections.emptyMap());
        scan.plan();

        catalog.alterTable(
                identifier,
                Collections.singletonList(SchemaChange.renameColumn("secret", "hidden")),
                false);
        setColumnMasking(identifier, masking);
        assertThatThrownBy(scan::plan)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist in table schema");
    }

    @Test
    void testColumnMaskingRenamedUnderLiveScanFailsClosed() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_live_rename");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("first", "secret"), Collections.emptyMap());
        writeStringRow(table, "john", "s1");

        maskConstant(identifier, "secret");

        StreamTableScan scan = table.newReadBuilder().newStreamScan();
        scan.plan();

        catalog.alterTable(
                identifier,
                Collections.singletonList(SchemaChange.renameColumn("secret", "hidden")),
                false);
        assertThatThrownBy(scan::plan)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist in table schema");
    }

    @Test
    void testStreamScanWithAuthRulesKeepsSnapshotNotExistPlan() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_stream_no_snapshot");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("name", "secret"), Collections.emptyMap());
        setRowFilter(
                identifier,
                Collections.singletonList(
                        leaf(
                                0,
                                "name",
                                DataTypes.STRING(),
                                Equal.INSTANCE,
                                BinaryString.fromString("john"))));
        maskConstant(identifier, "secret");

        // stream consumers tell "no new snapshot yet" from an empty plan by this instance
        StreamTableScan scan = table.newReadBuilder().newStreamScan();
        assertThat(scan.plan()).isSameAs(SnapshotNotExistPlan.INSTANCE);

        writeStringRow(table, "john", "s1");
        assertThat(scan.plan().splits()).isNotEmpty();
        assertThat(scan.plan()).isSameAs(SnapshotNotExistPlan.INSTANCE);
    }

    @Test
    void testColumnMaskingRejectsNestedPrunedRuleInput() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_pruned_input");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "display", DataTypes.STRING()));
        fields.add(
                new DataField(
                        1,
                        "s",
                        DataTypes.ROW(
                                new DataField(2, "a", DataTypes.STRING()),
                                new DataField(3, "b", DataTypes.STRING()))));
        Table table = createMaskingAuthTable(identifier, fields, Collections.emptyMap());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(
                GenericRow.of(
                        BinaryString.fromString("d1"),
                        GenericRow.of(
                                BinaryString.fromString("AV"), BinaryString.fromString("BV"))));
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();

        RowType tableRowType = table.rowType();
        DataField sField = tableRowType.getField("s");
        setColumnMask(
                identifier,
                "display",
                new CastTransform(new FieldRef(1, "s", sField.type()), DataTypes.STRING()));

        RowType prunedS = ((RowType) sField.type()).project("b");
        RowType prunedReadType =
                new RowType(
                        Arrays.asList(
                                tableRowType.getField("display"),
                                new DataField(sField.id(), "s", prunedS)));
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(prunedReadType);
        assertThatThrownBy(
                        () ->
                                collectRows(
                                        readBuilder
                                                .newRead()
                                                .createReader(
                                                        readBuilder.newScan().plan().splits()),
                                        prunedReadType))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("pruned");
    }

    @Test
    void testColumnMaskingWithDataEvolutionColumnFiles() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_data_evolution");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "f0", DataTypes.INT()));
        fields.add(new DataField(1, "f1", DataTypes.STRING()));
        fields.add(new DataField(2, "f2", DataTypes.STRING()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        Table table = createMaskingAuthTable(identifier, fields, options);

        RowType tableRowType = table.rowType();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write0 =
                builder.newWrite().withWriteType(tableRowType.project("f0", "f1"))) {
            write0.write(GenericRow.of(0, BinaryString.fromString("a0")));
            write0.write(GenericRow.of(1, BinaryString.fromString("a1")));
            builder.newCommit().commit(write0.prepareCommit());
        }
        long rowId = ((FileStoreTable) table).snapshotManager().latestSnapshot().nextRowId() - 2;
        builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write1 =
                builder.newWrite().withWriteType(tableRowType.project("f2"))) {
            write1.write(GenericRow.of(BinaryString.fromString("b0")));
            write1.write(GenericRow.of(BinaryString.fromString("b1")));
            List<CommitMessage> commitables = write1.prepareCommit();
            for (CommitMessage c : commitables) {
                CommitMessageImpl message = (CommitMessageImpl) c;
                List<DataFileMeta> newFiles =
                        new ArrayList<>(message.newFilesIncrement().newFiles());
                message.newFilesIncrement().newFiles().clear();
                for (DataFileMeta file : newFiles) {
                    message.newFilesIncrement().newFiles().add(file.assignFirstRowId(rowId));
                }
            }
            builder.newCommit().commit(commitables);
        }

        setColumnMask(
                identifier,
                "f1",
                new ConcatWsTransform(
                        Arrays.asList(
                                BinaryString.fromString("-"),
                                new FieldRef(2, "f2", DataTypes.STRING()))));

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {1});
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        tableRowType.project("f1"));
        assertThat(rows).hasSize(2);
        assertThat(
                        rows.stream()
                                .map(row -> row.isNullAt(0) ? null : row.getString(0).toString())
                                .collect(java.util.stream.Collectors.toList()))
                .containsExactlyInAnyOrder("b0", "b1");
    }

    @Test
    void testColumnMaskingRejectsUnprojectedBlobViewInput() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_blob_view");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "display", DataTypes.STRING()));
        fields.add(new DataField(1, "image", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.BLOB_FIELD.key(), "image");
        options.put(CoreOptions.BLOB_VIEW_FIELD.key(), "image");
        options.put(CoreOptions.BLOB_VIEW_RESOLVE_ENABLED.key(), "true");
        Table table = createMaskingAuthTable(identifier, fields, options);

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(
                GenericRow.of(
                        BinaryString.fromString("d1"),
                        Blob.fromView(new BlobViewStruct(identifier, 1, 0L))));
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();

        setColumnMask(
                identifier,
                "display",
                new ConcatWsTransform(
                        Arrays.asList(
                                BinaryString.fromString("-"),
                                new FieldRef(1, "image", DataTypes.STRING()))));

        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0});
        assertThatThrownBy(
                        () ->
                                collectRows(
                                        readBuilder
                                                .newRead()
                                                .createReader(
                                                        readBuilder.newScan().plan().splits()),
                                        table.rowType().project("display")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("blob-view");
    }

    @Test
    void testColumnMaskingDisablesTopNPushdown() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_topn");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "display", DataTypes.INT()));
        fields.add(new DataField(1, "source", DataTypes.INT()));
        Table table =
                createMaskingAuthTable(
                        identifier,
                        fields,
                        Collections.singletonMap(
                                CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b"));
        for (int[] row : new int[][] {{100, 0}, {50, 1000}}) {
            commitRows(table, GenericRow.of(row[0], row[1]));
        }

        setColumnMask(
                identifier,
                "display",
                new FieldTransform(new FieldRef(1, "source", DataTypes.INT())));

        TopN topN =
                new TopN(new FieldRef(0, "display", DataTypes.INT()), DESCENDING, NULLS_LAST, 1);
        ReadBuilder readBuilder =
                table.newReadBuilder().withProjection(new int[] {0}).withTopN(topN);
        List<Split> splits = readBuilder.newScan().plan().splits();
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(splits),
                        table.rowType().project("display"));
        assertThat(
                        rows.stream()
                                .map(row -> row.getInt(0))
                                .collect(java.util.stream.Collectors.toList()))
                .contains(1000);
    }

    @Test
    void testColumnMaskingReadingSystemField() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_row_id");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "display", DataTypes.BIGINT()));
        Table table =
                createMaskingAuthTable(
                        identifier,
                        fields,
                        Collections.singletonMap(CoreOptions.ROW_TRACKING_ENABLED.key(), "true"));

        commitRows(table, GenericRow.of(42L));

        setColumnMask(
                identifier,
                "display",
                new FieldTransform(new FieldRef(0, "_ROW_ID", DataTypes.BIGINT().notNull())));

        RowType readType =
                new RowType(
                        Arrays.asList(
                                table.rowType().getField("display"),
                                org.apache.paimon.table.SpecialFields.ROW_ID));
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(readType);
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        readType);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getLong(0)).isEqualTo(rows.get(0).getLong(1));
    }

    @Test
    void testColumnMaskingSystemFieldValidation() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_system_validation");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("display", "other"),
                        Collections.singletonMap(CoreOptions.ROW_TRACKING_ENABLED.key(), "true"));
        writeStringRow(table, "d1", "o1");

        Map<String, Transform> masking = new HashMap<>();
        masking.put(
                "_KEY_display",
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("****"))));
        setColumnMasking(identifier, masking);
        assertThatThrownBy(() -> readFully(table))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist in table schema");

        masking.clear();
        masking.put(
                "display",
                new FieldTransform(new FieldRef(0, "_ROW_ID", DataTypes.BIGINT().notNull())));
        setColumnMasking(identifier, masking);
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0});
        assertThatThrownBy(() -> readBuilder.newScan().plan())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not project");
    }

    @Test
    void testColumnMaskingDisablesFilterStatsPruning() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_filter_stats");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "amount", DataTypes.INT()));
        fields.add(new DataField(1, "src", DataTypes.INT()));
        Table table =
                createMaskingAuthTable(
                        identifier,
                        fields,
                        Collections.singletonMap(
                                CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b"));
        for (int[] row : new int[][] {{1, 1000}, {900, 10}}) {
            commitRows(table, GenericRow.of(row[0], row[1]));
        }
        setColumnMask(
                identifier, "amount", new FieldTransform(new FieldRef(1, "src", DataTypes.INT())));

        LeafPredicate amountFilter = leaf(0, "amount", DataTypes.INT(), GreaterThan.INSTANCE, 500);
        ReadBuilder readBuilder =
                table.newReadBuilder().withProjection(new int[] {0}).withFilter(amountFilter);
        TableRead read = readBuilder.newRead();
        List<InternalRow> rows =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("amount"));
        assertThat(
                        rows.stream()
                                .map(row -> row.getInt(0))
                                .collect(java.util.stream.Collectors.toList()))
                .containsExactly(1000);
    }

    @Test
    void testStreamScanFilterOnMaskedColumnNotPushedToStats() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_stream_masking_filter_stats");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "amount", DataTypes.INT()));
        fields.add(new DataField(1, "src", DataTypes.INT()));
        Table table =
                createMaskingAuthTable(
                        identifier,
                        fields,
                        Collections.singletonMap(
                                CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b"));
        for (int[] row : new int[][] {{1, 1000}, {900, 10}}) {
            commitRows(table, GenericRow.of(row[0], row[1]));
        }
        setColumnMask(
                identifier, "amount", new FieldTransform(new FieldRef(1, "src", DataTypes.INT())));

        LeafPredicate amountFilter = leaf(0, "amount", DataTypes.INT(), GreaterThan.INSTANCE, 500);
        ReadBuilder readBuilder =
                table.newReadBuilder().withProjection(new int[] {0}).withFilter(amountFilter);
        StreamTableScan scan = readBuilder.newStreamScan();
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(scan.plan().splits()),
                        table.rowType().project("amount"));
        assertThat(
                        rows.stream()
                                .map(row -> row.getInt(0))
                                .collect(java.util.stream.Collectors.toList()))
                .containsExactly(1000);
    }

    @Test
    void testMaskGrowthOnPushedFilterColumn() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_pushed_filter");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("display", "other"), Collections.emptyMap());
        writeStringRow(table, "d1", "o1");

        LeafPredicate displayFilter =
                leaf(
                        0,
                        "display",
                        DataTypes.STRING(),
                        Equal.INSTANCE,
                        BinaryString.fromString("d1"));
        ReadBuilder readBuilder =
                table.newReadBuilder().withProjection(new int[] {0}).withFilter(displayFilter);
        TableScan scan = readBuilder.newScan();
        TableRead read = readBuilder.newRead();
        List<InternalRow> plain =
                collectRows(
                        read.createReader(scan.plan().splits()),
                        table.rowType().project("display"));
        assertThat(plain).hasSize(1);

        maskConstant(identifier, "display");

        assertThatThrownBy(scan::plan)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Recreate the scan");

        List<Split> splits = readBuilder.newScan().plan().splits();
        List<InternalRow> masked =
                collectRows(read.createReader(splits), table.rowType().project("display"));
        assertThat(masked).isEmpty();
    }

    @Test
    void testDeferredFilterAppliesToPartitionListing() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "filter_partition_listing");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "p", DataTypes.STRING()));
        fields.add(new DataField(1, "v", DataTypes.STRING()));
        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.singletonList("p"),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        ""),
                true);
        Table table = catalog.getTable(identifier);
        writeStringRow(table, "a", "v1");
        writeStringRow(table, "b", "v2");

        LeafPredicate partitionFilter =
                leaf(0, "p", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("a"));
        assertThat(
                        table.newReadBuilder()
                                .withFilter(partitionFilter)
                                .newScan()
                                .listPartitionEntries())
                .hasSize(1);
    }

    @Test
    void testRowFilterAppliesToPartitionListing() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_row_filter_partition_listing");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p", "v"),
                        Collections.singletonList("p"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRows(table, new String[] {"a", "v1"}, new String[] {"b", "v2"});

        LeafPredicate onA =
                leaf(0, "p", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("a"));
        setRowFilter(identifier, Collections.singletonList(onA));

        List<PartitionEntry> entries =
                catalog.getTable(identifier).newReadBuilder().newScan().listPartitionEntries();
        assertThat(entries).hasSize(1);
        assertThat(entries.get(0).partition().getString(0).toString()).isEqualTo("a");
    }

    @Test
    void testColumnMaskingDisablesLimitPushdown() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_limit");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "amount", DataTypes.INT()));
        fields.add(new DataField(1, "src", DataTypes.INT()));
        Table table =
                createMaskingAuthTable(
                        identifier,
                        fields,
                        Collections.singletonMap(
                                CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b"));
        for (int[] row : new int[][] {{900, 10}, {1, 1000}}) {
            commitRows(table, GenericRow.of(row[0], row[1]));
        }
        setColumnMask(
                identifier, "amount", new FieldTransform(new FieldRef(1, "src", DataTypes.INT())));

        LeafPredicate amountFilter = leaf(0, "amount", DataTypes.INT(), GreaterThan.INSTANCE, 500);
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withProjection(new int[] {0})
                        .withFilter(amountFilter)
                        .withLimit(1);
        TableRead read = readBuilder.newRead().executeFilter();
        List<InternalRow> rows =
                collectRows(
                        read.createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("amount"));
        assertThat(
                        rows.stream()
                                .map(row -> row.getInt(0))
                                .collect(java.util.stream.Collectors.toList()))
                .contains(1000);
    }

    @Test
    void testFilterOnMaskedPartitionColumn() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_partition");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p", "v"),
                        Collections.singletonList("p"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRow(table, "a", "va");
        writeStringRow(table, "b", "vb");

        setColumnMask(
                identifier, "p", new FieldTransform(new FieldRef(1, "v", DataTypes.STRING())));

        LeafPredicate maskedMatch =
                leaf(0, "p", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("vb"));
        List<InternalRow> rows = readWithFilter(table, maskedMatch, "p", "v");
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getString(0).toString()).isEqualTo("vb");
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("vb");

        LeafPredicate rawMatch =
                leaf(0, "p", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("a"));
        assertThat(readWithFilter(table, rawMatch, "p", "v")).isEmpty();

        List<InternalRow> unprojected = readWithFilter(table, maskedMatch, "v");
        assertThat(unprojected).hasSize(1);
        assertThat(unprojected.get(0).getString(0).toString()).isEqualTo("vb");
    }

    @Test
    void testLimitWithFilterOnMaskedPartitionColumn() throws Exception {
        Identifier identifier =
                Identifier.create("test_table_db", "auth_table_masking_partition_limit");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p", "v"),
                        Collections.singletonList("p"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRow(table, "a", "va");
        writeStringRow(table, "b", "vb");
        setColumnMask(
                identifier, "p", new FieldTransform(new FieldRef(1, "v", DataTypes.STRING())));

        LeafPredicate maskedMatch =
                leaf(0, "p", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("vb"));
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withProjection(new int[] {0, 1})
                        .withFilter(maskedMatch)
                        .withLimit(1);
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        table.rowType().project("p", "v"));
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("vb");
    }

    @Test
    void testMaskedPkFilterNotAppliedOnRawValues() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_masking_pk_filter");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "id", DataTypes.INT().notNull()));
        fields.add(new DataField(1, "src", DataTypes.INT()));
        Table table =
                createMaskingAuthTable(
                        identifier,
                        fields,
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        Collections.singletonMap(CoreOptions.BUCKET.key(), "1"));
        commitRows(table, GenericRow.of(1, 500), GenericRow.of(2, 600));

        setColumnMask(
                identifier, "id", new FieldTransform(new FieldRef(1, "src", DataTypes.INT())));

        LeafPredicate idFilter = leaf(0, "id", DataTypes.INT(), Equal.INSTANCE, 500);
        List<InternalRow> rows = readWithFilter(table, idFilter, "id", "src");
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(500);
    }

    private List<InternalRow> readWithFilter(Table table, Predicate filter, String... projected)
            throws Exception {
        int[] projection = table.rowType().getFieldIndices(Arrays.asList(projected));
        ReadBuilder readBuilder =
                table.newReadBuilder().withProjection(projection).withFilter(filter);
        return collectRows(
                readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                table.rowType().project(projected));
    }

    private static void readFully(Table table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        collectRows(
                readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                table.rowType());
    }

    @Test
    void testRowFilter() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_filter");
        catalog.createDatabase(identifier.getDatabaseName(), true);

        // Create table with multiple data types
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "id", DataTypes.INT()));
        fields.add(new DataField(1, "name", DataTypes.STRING()));
        fields.add(new DataField(2, "age", DataTypes.BIGINT()));
        fields.add(new DataField(3, "salary", DataTypes.DOUBLE()));
        fields.add(new DataField(4, "is_active", DataTypes.BOOLEAN()));
        fields.add(new DataField(5, "score", DataTypes.FLOAT()));

        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);

        Table table = catalog.getTable(identifier);

        // Write test data with various types
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(GenericRow.of(1, BinaryString.fromString("Alice"), 25L, 50000.0, true, 85.5f));
        write.write(GenericRow.of(2, BinaryString.fromString("Bob"), 30L, 60000.0, false, 90.0f));
        write.write(
                GenericRow.of(3, BinaryString.fromString("Charlie"), 35L, 70000.0, true, 95.5f));
        write.write(GenericRow.of(4, BinaryString.fromString("David"), 28L, 55000.0, true, 88.0f));
        List<CommitMessage> messages = write.prepareCommit();
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(messages);
        write.close();
        commit.close();

        // Test 1: Filter by INT type (id > 2)
        LeafPredicate intFilterPredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(0, "id", DataTypes.INT())),
                        GreaterThan.INSTANCE,
                        Collections.singletonList(2));
        setRowFilter(identifier, Collections.singletonList(intFilterPredicate));

        List<String> result1 = batchRead(table);
        assertThat(result1).hasSize(2);
        assertThat(result1)
                .contains(
                        "+I[3, Charlie, 35, 70000.0, true, 95.5]",
                        "+I[4, David, 28, 55000.0, true, 88.0]");

        // Test 2: Filter by BIGINT type (age >= 30)
        LeafPredicate bigintFilterPredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(2, "age", DataTypes.BIGINT())),
                        GreaterOrEqual.INSTANCE,
                        Collections.singletonList(30L));
        setRowFilter(identifier, Collections.singletonList(bigintFilterPredicate));

        List<String> result2 = batchRead(table);
        assertThat(result2).hasSize(2);
        assertThat(result2)
                .contains(
                        "+I[2, Bob, 30, 60000.0, false, 90.0]",
                        "+I[3, Charlie, 35, 70000.0, true, 95.5]");

        // Test 3: Filter by DOUBLE type (salary > 55000.0)
        LeafPredicate doubleFilterPredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(3, "salary", DataTypes.DOUBLE())),
                        GreaterThan.INSTANCE,
                        Collections.singletonList(55000.0));
        setRowFilter(identifier, Collections.singletonList(doubleFilterPredicate));

        List<String> result3 = batchRead(table);
        assertThat(result3).hasSize(2);
        assertThat(result3)
                .contains(
                        "+I[2, Bob, 30, 60000.0, false, 90.0]",
                        "+I[3, Charlie, 35, 70000.0, true, 95.5]");

        // Test 4: Filter by BOOLEAN type (is_active = true)
        LeafPredicate booleanFilterPredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(4, "is_active", DataTypes.BOOLEAN())),
                        Equal.INSTANCE,
                        Collections.singletonList(true));
        setRowFilter(identifier, Collections.singletonList(booleanFilterPredicate));

        List<String> result4 = batchRead(table);
        assertThat(result4).hasSize(3);
        assertThat(result4)
                .contains(
                        "+I[1, Alice, 25, 50000.0, true, 85.5]",
                        "+I[3, Charlie, 35, 70000.0, true, 95.5]",
                        "+I[4, David, 28, 55000.0, true, 88.0]");

        // Test 5: Filter by FLOAT type (score >= 90.0)
        LeafPredicate floatFilterPredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(5, "score", DataTypes.FLOAT())),
                        GreaterOrEqual.INSTANCE,
                        Collections.singletonList(90.0f));
        setRowFilter(identifier, Collections.singletonList(floatFilterPredicate));

        List<String> result5 = batchRead(table);
        assertThat(result5).hasSize(2);
        assertThat(result5)
                .contains(
                        "+I[2, Bob, 30, 60000.0, false, 90.0]",
                        "+I[3, Charlie, 35, 70000.0, true, 95.5]");

        // Test 6: Filter by STRING type (name = "Alice")
        LeafPredicate stringFilterPredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(1, "name", DataTypes.STRING())),
                        Equal.INSTANCE,
                        Collections.singletonList(BinaryString.fromString("Alice")));
        setRowFilter(identifier, Collections.singletonList(stringFilterPredicate));

        List<String> result6 = batchRead(table);
        assertThat(result6).hasSize(1);
        assertThat(result6).contains("+I[1, Alice, 25, 50000.0, true, 85.5]");

        // Test 7: Filter with two predicates (age >= 30 AND is_active = true)
        LeafPredicate ageGe30Predicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(2, "age", DataTypes.BIGINT())),
                        GreaterOrEqual.INSTANCE,
                        Collections.singletonList(30L));
        LeafPredicate isActiveTruePredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(4, "is_active", DataTypes.BOOLEAN())),
                        Equal.INSTANCE,
                        Collections.singletonList(true));
        setRowFilter(identifier, Arrays.asList(ageGe30Predicate, isActiveTruePredicate));

        List<String> result7 = batchRead(table);
        assertThat(result7).hasSize(1);
        assertThat(result7).contains("+I[3, Charlie, 35, 70000.0, true, 95.5]");

        // Test 8: Filter with two predicates (salary > 55000.0 AND score >= 90.0)
        LeafPredicate salaryGt55000Predicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(3, "salary", DataTypes.DOUBLE())),
                        GreaterThan.INSTANCE,
                        Collections.singletonList(55000.0));
        LeafPredicate scoreGe90Predicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(5, "score", DataTypes.FLOAT())),
                        GreaterOrEqual.INSTANCE,
                        Collections.singletonList(90.0f));
        setRowFilter(identifier, Arrays.asList(salaryGt55000Predicate, scoreGe90Predicate));

        List<String> result8 = batchRead(table);
        assertThat(result8).hasSize(2);
        assertThat(result8)
                .contains(
                        "+I[2, Bob, 30, 60000.0, false, 90.0]",
                        "+I[3, Charlie, 35, 70000.0, true, 95.5]");
    }

    @Test
    void testColumnMaskingAndRowFilter() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "combined_auth_table");
        catalog.createDatabase(identifier.getDatabaseName(), true);

        // Create table with test data
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "id", DataTypes.INT()));
        fields.add(new DataField(1, "name", DataTypes.STRING()));
        fields.add(new DataField(2, "salary", DataTypes.STRING()));
        fields.add(new DataField(3, "age", DataTypes.INT()));
        fields.add(new DataField(4, "department", DataTypes.STRING()));

        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);

        Table table = catalog.getTable(identifier);

        // Write test data
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(
                GenericRow.of(
                        1,
                        BinaryString.fromString("Alice"),
                        BinaryString.fromString("50000.0"),
                        25,
                        BinaryString.fromString("IT")));
        write.write(
                GenericRow.of(
                        2,
                        BinaryString.fromString("Bob"),
                        BinaryString.fromString("60000.0"),
                        30,
                        BinaryString.fromString("HR")));
        write.write(
                GenericRow.of(
                        3,
                        BinaryString.fromString("Charlie"),
                        BinaryString.fromString("70000.0"),
                        35,
                        BinaryString.fromString("IT")));
        write.write(
                GenericRow.of(
                        4,
                        BinaryString.fromString("David"),
                        BinaryString.fromString("55000.0"),
                        28,
                        BinaryString.fromString("Finance")));
        List<CommitMessage> messages = write.prepareCommit();
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(messages);
        write.close();
        commit.close();

        // Test column masking only
        Transform salaryMaskTransform =
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("***")));
        Map<String, Transform> columnMasking = new HashMap<>();
        columnMasking.put("salary", salaryMaskTransform);
        setColumnMasking(identifier, columnMasking);

        ReadBuilder readBuilder = table.newReadBuilder();
        List<Split> splits = readBuilder.newScan().plan().splits();
        TableRead read = readBuilder.newRead();
        RecordReader<InternalRow> reader = read.createReader(splits);

        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);
        assertThat(rows).hasSize(4);
        assertThat(rows.get(0).getString(2).toString()).isEqualTo("***");

        // Test row filter only (clear column masking first)
        setColumnMasking(identifier, new HashMap<>());
        Predicate ageGe30Predicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(3, "age", DataTypes.INT())),
                        GreaterOrEqual.INSTANCE,
                        Collections.singletonList(30));
        setRowFilter(identifier, Collections.singletonList(ageGe30Predicate));

        readBuilder = table.newReadBuilder();
        splits = readBuilder.newScan().plan().splits();
        read = readBuilder.newRead();
        reader = read.createReader(splits);

        rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);
        assertThat(rows).hasSize(2);

        // Test both column masking and row filter together
        columnMasking.put("salary", salaryMaskTransform);
        Transform nameMaskTransform =
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("***")));
        columnMasking.put("name", nameMaskTransform);
        setColumnMasking(identifier, columnMasking);
        Predicate deptPredicate =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(4, "department", DataTypes.STRING())),
                        Equal.INSTANCE,
                        Collections.singletonList(BinaryString.fromString("IT")));
        setRowFilter(identifier, Collections.singletonList(deptPredicate));

        readBuilder = table.newReadBuilder();
        splits = readBuilder.newScan().plan().splits();
        read = readBuilder.newRead();
        reader = read.createReader(splits);

        rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("***"); // name masked
        assertThat(rows.get(0).getString(2).toString()).isEqualTo("***"); // salary masked
        assertThat(rows.get(0).getString(4).toString()).isEqualTo("IT"); // department not masked

        // Test complex scenario: row filter + column masking combined
        Predicate combinedPredicate = PredicateBuilder.and(ageGe30Predicate, deptPredicate);
        setRowFilter(identifier, Collections.singletonList(combinedPredicate));

        readBuilder = table.newReadBuilder();
        splits = readBuilder.newScan().plan().splits();
        read = readBuilder.newRead();
        reader = read.createReader(splits);

        rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(3); // id
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("***"); // name masked
        assertThat(rows.get(0).getString(2).toString()).isEqualTo("***"); // salary masked
        assertThat(rows.get(0).getInt(3)).isEqualTo(35); // age not masked

        // Clear both column masking and row filter
        setColumnMasking(identifier, new HashMap<>());
        setRowFilter(identifier, null);

        readBuilder = table.newReadBuilder();
        splits = readBuilder.newScan().plan().splits();
        read = readBuilder.newRead();
        reader = read.createReader(splits);

        rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);
        assertThat(rows).hasSize(4);
        assertThat(rows.get(0).getString(1).toString()).isIn("Alice", "Bob", "Charlie", "David");
    }

    @Test
    void testRowFilterWithLimitReadsPastUnauthorizedFiles() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_limit");
        catalog.createDatabase(identifier.getDatabaseName(), true);

        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "id", DataTypes.INT()));
        fields.add(new DataField(1, "secret", DataTypes.INT()));
        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);

        Table table = catalog.getTable(identifier);

        // Two files, each with an authorized (secret=1) and an unauthorized (secret=0) row.
        commitRows(table, GenericRow.of(1, 1), GenericRow.of(2, 0));
        commitRows(table, GenericRow.of(3, 1), GenericRow.of(4, 0));

        // secret is a data column, so the filter is enforced at read time, not pushed to the store.
        LeafPredicate secretFilter =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(1, "secret", DataTypes.INT())),
                        Equal.INSTANCE,
                        Collections.singletonList(1));
        setRowFilter(identifier, Collections.singletonList(secretFilter));

        // The file-store limit must be disabled under the auth filter, else the scan stops at the
        // first file and misses the authorized row in the second.
        List<String> result = batchReadWithLimit(table, 1);
        assertThat(result).contains("+I[1, 1]", "+I[3, 1]");
    }

    @Test
    void testRowFilterReadBuilderLimitAfterAuth() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_read_limit");
        catalog.createDatabase(identifier.getDatabaseName(), true);

        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "id", DataTypes.INT()));
        fields.add(new DataField(1, "v", DataTypes.INT()));
        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);

        Table table = catalog.getTable(identifier);

        // Rows 1,2 unauthorized and come first; rows 3,4 authorized.
        commitRows(
                table,
                GenericRow.of(1, 10),
                GenericRow.of(2, 20),
                GenericRow.of(3, 30),
                GenericRow.of(4, 40));

        LeafPredicate idGt2 =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(0, "id", DataTypes.INT())),
                        GreaterThan.INSTANCE,
                        Collections.singletonList(2));
        setRowFilter(identifier, Collections.singletonList(idGt2));

        // withLimit(1) must return exactly one authorized row: skipping the limit returns 2,
        // applying it before auth returns 0.
        List<String> result = batchReadWithReadLimit(table, 1);
        assertThat(result).hasSize(1);
        assertThat(result.get(0)).isIn("+I[3, 30]", "+I[4, 40]");
    }

    @Test
    void testRowFilterReadLimitSkippedWithTopN() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_read_limit_topn");
        catalog.createDatabase(identifier.getDatabaseName(), true);

        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "id", DataTypes.INT()));
        fields.add(new DataField(1, "score", DataTypes.INT()));
        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);

        Table table = catalog.getTable(identifier);

        // Rows 1,2 unauthorized; 3,4 authorized. The highest-sorted authorized row (id=4) is last.
        commitRows(
                table,
                GenericRow.of(1, 10),
                GenericRow.of(2, 20),
                GenericRow.of(3, 30),
                GenericRow.of(4, 40));

        LeafPredicate idGt2 =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(0, "id", DataTypes.INT())),
                        GreaterThan.INSTANCE,
                        Collections.singletonList(2));
        setRowFilter(identifier, Collections.singletonList(idGt2));

        // With a TopN pushed, the read-side limit must be skipped so all authorized rows reach the
        // engine's ORDER BY; else id=4 (last in scan order) gets truncated.
        TopN topN = new TopN(new FieldRef(1, "score", DataTypes.INT()), DESCENDING, NULLS_LAST, 1);
        ReadBuilder readBuilder = table.newReadBuilder().withTopN(topN).withLimit(1);
        List<String> result = batchRead(table, readBuilder.newScan().plan().splits(), readBuilder);
        assertThat(result).containsExactlyInAnyOrder("+I[3, 30]", "+I[4, 40]");
    }

    @Test
    void testColumnMaskingOrFilterWithUnprojectedOperand() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_or_filter_unprojected");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("a", "b", "c"), Collections.emptyMap());
        commitRows(
                table,
                GenericRow.of(
                        BinaryString.fromString("raw"),
                        BinaryString.fromString("bee"),
                        BinaryString.fromString("cee")));

        setColumnMask(
                identifier,
                "a",
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("MASKED"))));

        Predicate onMasked =
                leaf(0, "a", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("MASKED"));
        Predicate onPlain =
                leaf(1, "b", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("bee"));
        Predicate disjunction = PredicateBuilder.or(onMasked, onPlain);

        ReadBuilder readBuilder =
                table.newReadBuilder().withProjection(new int[] {2}).withFilter(disjunction);
        List<Split> splits = readBuilder.newScan().plan().splits();
        List<String> out = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(splits)) {
            reader.forEachRemaining(r -> out.add(r.getString(0).toString()));
        }
        assertThat(out).containsExactly("cee");
    }

    @Test
    void testColumnMaskingPartitionListingBeforePlan() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_partition_listing");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("pt", "a"),
                        Collections.singletonList("pt"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        commitRows(
                table,
                GenericRow.of(BinaryString.fromString("p1"), BinaryString.fromString("raw")));

        setColumnMask(
                identifier,
                "a",
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("MASKED"))));

        Predicate onMasked =
                leaf(1, "a", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("MASKED"));

        InnerTableScan scan =
                (InnerTableScan) table.newReadBuilder().withFilter(onMasked).newScan();
        assertThat(scan.listPartitionEntries()).hasSize(1);
        assertThat(scan.plan().splits()).isNotEmpty();
    }

    @Test
    void testQueryAuthLimitDoesNotCutRowsBeforeFilter() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_limit_with_filter");
        Table table =
                createMaskingAuthTable(identifier, stringFields("a", "b"), Collections.emptyMap());
        commitRows(
                table,
                GenericRow.of(BinaryString.fromString("no"), BinaryString.fromString("r1")),
                GenericRow.of(BinaryString.fromString("yes"), BinaryString.fromString("r2")));

        Predicate onA =
                leaf(0, "a", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("yes"));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(onA).withLimit(1);
        List<String> out = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan().splits())) {
            reader.forEachRemaining(r -> out.add(r.getString(1).toString()));
        }
        assertThat(out).contains("r2");
    }

    @Test
    void testMaskedPartitionKeyRejectsPartitionFilter() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_masked_part_filter");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p", "v"),
                        Collections.singletonList("p"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRow(table, "a", "va");
        writeStringRow(table, "b", "vb");

        setColumnMask(
                identifier, "p", new FieldTransform(new FieldRef(1, "v", DataTypes.STRING())));

        LeafPredicate maskedMatch =
                leaf(0, "p", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("vb"));

        InnerTableScan partitionScan = (InnerTableScan) table.newReadBuilder().newScan();
        partitionScan.withPartitionFilter(maskedMatch);
        assertThatThrownBy(partitionScan::plan)
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("masked partition key");

        assertThat(readWithFilter(table, maskedMatch, "p", "v")).hasSize(1);
    }

    @Test
    void testPartitionFilterAllowedOnUnmaskedPartitionKey() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_two_part_keys");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p1", "p2", "v"),
                        Arrays.asList("p1", "p2"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRows(table, new String[] {"x", "a", "v1"}, new String[] {"y", "b", "v2"});

        setColumnMask(
                identifier, "p2", new FieldTransform(new FieldRef(2, "v", DataTypes.STRING())));

        LeafPredicate onP1 =
                leaf(0, "p1", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("x"));
        InnerTableScan okScan = (InnerTableScan) table.newReadBuilder().newScan();
        okScan.withPartitionFilter(onP1);
        assertThat(okScan.plan().splits()).isNotEmpty();

        LeafPredicate onP2 =
                leaf(1, "p2", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("v1"));
        InnerTableScan badScan = (InnerTableScan) table.newReadBuilder().newScan();
        badScan.withPartitionFilter(onP2);
        assertThatThrownBy(badScan::plan)
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("masked partition key");
    }

    @Test
    void testExplicitPartitionFilterSurvivesDeferredQueryFilter() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_part_filter_with_filter");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p", "v"),
                        Collections.singletonList("p"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRows(table, new String[] {"a", "va"}, new String[] {"b", "vb"});

        LeafPredicate pAtLeastA =
                leaf(
                        0,
                        "p",
                        DataTypes.STRING(),
                        GreaterOrEqual.INSTANCE,
                        BinaryString.fromString("a"));
        assertThat(readPartitionB(table, pAtLeastA)).containsExactly("b");

        Identifier plain = Identifier.create("test_table_db", "plain_part_filter_with_filter");
        catalog.createTable(
                plain,
                new Schema(
                        stringFields("p", "v"),
                        Collections.singletonList("p"),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        ""),
                true);
        Table plainTable = catalog.getTable(plain);
        writeStringRows(plainTable, new String[] {"a", "va"}, new String[] {"b", "vb"});
        assertThat(readPartitionB(plainTable, pAtLeastA)).containsExactly("b");
    }

    private static List<String> readPartitionB(Table table, Predicate filter) throws Exception {
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withFilter(filter)
                        .withPartitionFilter(Collections.singletonMap("p", "b"));
        return collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        table.rowType())
                .stream()
                .map(row -> row.getString(0).toString())
                .distinct()
                .collect(Collectors.toList());
    }

    @Test
    void testQueryAuthLimitAppliesWhenReaderExecutesFilter() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_limit_execute_filter");
        Table table =
                createMaskingAuthTable(identifier, stringFields("a", "b"), Collections.emptyMap());
        commitRows(
                table,
                GenericRow.of(BinaryString.fromString("yes"), BinaryString.fromString("r1")),
                GenericRow.of(BinaryString.fromString("yes"), BinaryString.fromString("r2")),
                GenericRow.of(BinaryString.fromString("yes"), BinaryString.fromString("r3")));

        Predicate onA =
                leaf(0, "a", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("yes"));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(onA).withLimit(2);
        List<String> out = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder
                        .newRead()
                        .executeFilter()
                        .createReader(readBuilder.newScan().plan().splits())) {
            reader.forEachRemaining(r -> out.add(r.getString(1).toString()));
        }
        assertThat(out).hasSize(2);
    }

    @Test
    void testPartitionFilterFieldsReplacedOnReapply() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_part_filter_reapply");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        stringFields("p1", "p2", "v"),
                        Arrays.asList("p1", "p2"),
                        Collections.emptyList(),
                        Collections.emptyMap());
        writeStringRows(table, new String[] {"x", "a", "v1"});

        setColumnMask(
                identifier, "p2", new FieldTransform(new FieldRef(2, "v", DataTypes.STRING())));

        LeafPredicate onMaskedP2 =
                leaf(1, "p2", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("v1"));
        LeafPredicate onPlainP1 =
                leaf(0, "p1", DataTypes.STRING(), Equal.INSTANCE, BinaryString.fromString("x"));

        InnerTableScan scan = (InnerTableScan) table.newReadBuilder().newScan();
        scan.withPartitionFilter(onMaskedP2);
        scan.withPartitionFilter(onPlainP1);
        assertThat(scan.plan().splits()).isNotEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testQueryAuthCannotBeDisabledDynamically(boolean withoutTimeTravel) throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_dynamic_options");
        FileStoreTable table =
                (FileStoreTable)
                        createMaskingAuthTable(
                                identifier, stringFields("secret", "other"), emptyMap());
        writeStringRows(
                table, new String[] {"secret1", "visible"}, new String[] {"secret2", "hidden"});
        maskConstant(identifier, "secret");
        setRowFilter(
                identifier,
                singletonList(
                        new PredicateBuilder(table.rowType())
                                .equal(1, BinaryString.fromString("visible"))));
        assertThat(batchRead(table)).containsExactly("+I[****, visible]");

        for (String value : Arrays.asList("false", "FaLsE", null, "", "invalid", " true ")) {
            Map<String, String> options = singletonMap(QUERY_AUTH_ENABLED.key(), value);
            assertThatThrownBy(
                            () -> {
                                if (withoutTimeTravel) {
                                    table.copyWithoutTimeTravel(options);
                                } else {
                                    table.copy(options);
                                }
                            })
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(
                            "Option 'query-auth.enabled' is not allowed to be disabled dynamically");
        }

        for (Map<String, String> options :
                Arrays.asList(
                        Collections.<String, String>emptyMap(),
                        singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        singletonMap(QUERY_AUTH_ENABLED.key(), "TrUe"))) {
            FileStoreTable copied =
                    withoutTimeTravel ? table.copyWithoutTimeTravel(options) : table.copy(options);
            assertThat(batchRead(copied)).containsExactly("+I[****, visible]");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testQueryAuthCanBeEnabledDynamically(boolean withoutTimeTravel) throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_dynamic_enable");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                Schema.newBuilder().column("secret", DataTypes.STRING()).build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        for (String value : Arrays.asList("false", "true", "TrUe")) {
            Map<String, String> options = singletonMap(QUERY_AUTH_ENABLED.key(), value);
            FileStoreTable copied =
                    withoutTimeTravel ? table.copyWithoutTimeTravel(options) : table.copy(options);
            assertThat(copied.coreOptions().queryAuthEnabled())
                    .isEqualTo(Boolean.parseBoolean(value));
        }
        assertThat(table.coreOptions().queryAuthEnabled()).isFalse();
    }

    @Test
    void testPhysicalMetadataSystemTablesRejectedUnderQueryAuth() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_systab_physical");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("secret", "other"), Collections.emptyMap());
        writeStringRow(table, "TOPSECRET", "o1");
        maskConstant(identifier, "secret");

        for (String suffix :
                Arrays.asList("files", "file_key_ranges", "row_ranges", "binlog", "statistics")) {
            Identifier sysId =
                    Identifier.create(
                            identifier.getDatabaseName(),
                            identifier.getObjectName() + "$" + suffix);
            assertThatThrownBy(() -> catalog.getTable(sysId))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("query-auth table");
        }

        for (String suffix : Arrays.asList("audit_log", "ro")) {
            Identifier sysId =
                    Identifier.create(
                            identifier.getDatabaseName(),
                            identifier.getObjectName() + "$" + suffix);
            assertThat(batchRead(catalog.getTable(sysId)).toString())
                    .contains("****")
                    .doesNotContain("TOPSECRET");
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testAuditLogQueryAuthWithSequenceNumber(boolean sequenceNumber, boolean masking)
            throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_audit_log_sequence");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.BIGINT()),
                                new DataField(1, "b", DataTypes.STRING()),
                                new DataField(2, "c", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.singletonList("a"),
                        Collections.singletonMap("bucket", "1"));
        GenericRow[] rows = new GenericRow[10];
        for (int i = 0; i < rows.length; i++) {
            long a = 9L - i;
            rows[i] =
                    GenericRow.of(
                            a,
                            BinaryString.fromString("secret" + a),
                            BinaryString.fromString("value" + a));
        }
        commitRows(table, rows);
        if (masking) {
            setColumnMask(
                    identifier,
                    "b",
                    new UpperTransform(
                            Collections.singletonList(new FieldRef(2, "c", DataTypes.STRING()))));
        }

        Table auditLog =
                SystemTableLoader.load(
                        "audit_log",
                        ((FileStoreTable) table)
                                .copy(
                                        Collections.singletonMap(
                                                CoreOptions.TABLE_READ_SEQUENCE_NUMBER_ENABLED
                                                        .key(),
                                                Boolean.toString(sequenceNumber))));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        for (boolean firstRows : new boolean[] {true, false}) {
            setRowFilter(
                    identifier,
                    Collections.singletonList(
                            firstRows
                                    ? predicates.lessOrEqual(0, 1L)
                                    : predicates.greaterOrEqual(0, 8L)));
            int first = firstRows ? 0 : 8;
            String prefix = masking ? "VALUE" : "secret";
            for (boolean projected : new boolean[] {false, true}) {
                RowType readType =
                        projected ? auditLog.rowType().project("b", "rowkind") : auditLog.rowType();
                ReadBuilder readBuilder = auditLog.newReadBuilder().withReadType(readType);
                List<InternalRow> result =
                        collectRows(
                                readBuilder
                                        .newRead()
                                        .createReader(readBuilder.newScan().plan().splits()),
                                readType);
                assertThat(result).hasSize(2);
                assertThat(result)
                        .extracting(row -> row.getString(readType.getFieldIndex("b")).toString())
                        .containsExactlyInAnyOrder(prefix + first, prefix + (first + 1));
                for (InternalRow row : result) {
                    assertThat(row.getFieldCount()).isEqualTo(readType.getFieldCount());
                    assertThat(row.getString(readType.getFieldIndex("rowkind")).toString())
                            .isEqualTo("+I");
                    if (sequenceNumber && !projected) {
                        assertThat(row.getLong(readType.getFieldIndex("_SEQUENCE_NUMBER")))
                                .isEqualTo(9L - row.getLong(readType.getFieldIndex("a")));
                    }
                }
                if (masking) {
                    readBuilder.withFilter(
                            new PredicateBuilder(auditLog.rowType())
                                    .equal(
                                            auditLog.rowType().getFieldIndex("b"),
                                            BinaryString.fromString(prefix + first)));
                    assertThat(
                                    collectRows(
                                            readBuilder
                                                    .newRead()
                                                    .createReader(
                                                            readBuilder.newScan().plan().splits()),
                                            readType))
                            .extracting(
                                    row -> row.getString(readType.getFieldIndex("b")).toString())
                            .containsExactly(prefix + first);
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testPrimaryKeyRawQueryAuthWithSequenceNumberOption(boolean masking, boolean projected)
            throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_pk_raw_sequence");
        Table table =
                createMaskingAuthTable(
                        identifier,
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.INT()),
                                new DataField(1, "b", DataTypes.INT()),
                                new DataField(2, "c", DataTypes.STRING()),
                                new DataField(3, "d", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.singletonList("a"),
                        Collections.singletonMap("bucket", "1"));
        commitRows(
                table,
                GenericRow.of(
                        1, 0, BinaryString.fromString("raw1"), BinaryString.fromString("visible")),
                GenericRow.of(
                        2, 1, BinaryString.fromString("raw2"), BinaryString.fromString("hidden")));
        setRowFilter(
                identifier,
                Collections.singletonList(new PredicateBuilder(table.rowType()).lessOrEqual(0, 1)));
        if (masking) {
            setColumnMask(
                    identifier,
                    "c",
                    new UpperTransform(
                            Collections.singletonList(new FieldRef(3, "d", DataTypes.STRING()))));
        }

        Table readTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.KEY_VALUE_SEQUENCE_NUMBER_ENABLED.key(), "true"));
        RowType readType = projected ? readTable.rowType().project("c") : readTable.rowType();
        ReadBuilder readBuilder = readTable.newReadBuilder().withReadType(readType);
        List<Split> splits = readBuilder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataSplit dataSplit = (DataSplit) ((QueryAuthSplit) splits.get(0)).split();
        assertThat(dataSplit.rawConvertible()).isTrue();
        assertThat(dataSplit.dataFiles()).hasSize(1);
        assertThat(dataSplit.dataFiles().get(0).deleteRowCount()).hasValue(0L);

        List<InternalRow> result =
                collectRows(readBuilder.newRead().createReader(splits), readType);
        assertThat(result)
                .extracting(row -> row.getString(readType.getFieldIndex("c")).toString())
                .containsExactly(masking ? "VISIBLE" : "raw1");
        assertThat(result.get(0).getFieldCount()).isEqualTo(readType.getFieldCount());
        if (!projected) {
            assertThat(result.get(0).getInt(0)).isEqualTo(1);
            assertThat(result.get(0).getInt(1)).isZero();
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testAppendQueryAuthWithSequenceNumberOption(boolean dataEvolution, boolean projected)
            throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_append_sequence");
        Map<String, String> options = new HashMap<>();
        if (dataEvolution) {
            options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
            options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        }
        Table table = createMaskingAuthTable(identifier, stringFields("a", "b", "c"), options);
        writeStringRows(
                table,
                new String[] {"yes", "raw", "visible"},
                new String[] {"no", "yes", "hidden"});
        setRowFilter(
                identifier,
                Collections.singletonList(
                        new PredicateBuilder(table.rowType())
                                .equal(0, BinaryString.fromString("yes"))));
        setColumnMask(
                identifier,
                "b",
                new UpperTransform(
                        Collections.singletonList(new FieldRef(2, "c", DataTypes.STRING()))));

        Table readTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.KEY_VALUE_SEQUENCE_NUMBER_ENABLED.key(), "true"));
        RowType readType = projected ? readTable.rowType().project("b") : readTable.rowType();
        ReadBuilder readBuilder = readTable.newReadBuilder().withReadType(readType);
        List<InternalRow> result =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        readType);
        assertThat(result)
                .extracting(row -> row.getString(readType.getFieldIndex("b")).toString())
                .containsExactly("VISIBLE");
        assertThat(result.get(0).getFieldCount()).isEqualTo(readType.getFieldCount());
    }

    @Test
    void testMaskReadingAnotherMaskedColumnRejected() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_mask_compose");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("secret", "display"), Collections.emptyMap());
        writeStringRow(table, "TOPSECRET", "ignored");

        Map<String, Transform> compose = new HashMap<>();
        compose.put(
                "secret",
                new ConcatTransform(Collections.singletonList(BinaryString.fromString("****"))));
        compose.put("display", new FieldTransform(new FieldRef(0, "secret", DataTypes.STRING())));
        setColumnMasking(identifier, compose);
        assertThatThrownBy(() -> batchRead(table))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("which is masked too");

        Map<String, Transform> plain = new HashMap<>();
        plain.put("display", new FieldTransform(new FieldRef(0, "secret", DataTypes.STRING())));
        setColumnMasking(identifier, plain);
        assertThat(batchRead(table).toString()).contains("TOPSECRET");

        Map<String, Transform> selfRef = new HashMap<>();
        selfRef.put(
                "secret",
                new UpperTransform(
                        Collections.singletonList(new FieldRef(0, "secret", DataTypes.STRING()))));
        setColumnMasking(identifier, selfRef);
        assertThat(batchRead(table).toString()).contains("TOPSECRET");
    }

    @Test
    void testQueryAuthRejectedWhereItCannotBeEnforced() throws Exception {
        for (String type : Arrays.asList("format-table", "object-table")) {
            Map<String, String> opts = new HashMap<>();
            opts.put(QUERY_AUTH_ENABLED.key(), "true");
            opts.put("type", type);
            opts.put("file.format", "csv");
            Identifier id =
                    Identifier.create(
                            "test_table_db", "auth_unsupported_" + type.replace('-', '_'));
            assertThatThrownBy(
                            () ->
                                    catalog.createTable(
                                            id,
                                            new Schema(
                                                    stringFields("secret"),
                                                    Collections.emptyList(),
                                                    Collections.emptyList(),
                                                    opts,
                                                    ""),
                                            false))
                    .hasMessageContaining(QUERY_AUTH_ENABLED.key());
        }

        Identifier identifier = Identifier.create("test_table_db", "auth_search_rejected");
        Table table =
                createMaskingAuthTable(
                        identifier, stringFields("secret", "other"), Collections.emptyMap());
        assertThatThrownBy(
                        () -> ((FileStoreTable) table).newFullTextSearchBuilder().newFullTextScan())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("query-auth table");

        assertThatThrownBy(() -> new LocalTableQuery((FileStoreTable) table))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("query-auth table");

        assertThatThrownBy(() -> ((FileStoreTable) table).newVectorSearchBuilder().newVectorRead())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("query-auth table");
    }

    @Test
    void testRowIdFilterOnDataEvolutionQueryAuthTable() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_de_rowid_filter");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "f0", DataTypes.INT()));
        fields.add(new DataField(1, "f1", DataTypes.STRING()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        Table table = createMaskingAuthTable(identifier, fields, options);

        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite()) {
            write.write(GenericRow.of(0, BinaryString.fromString("a0")));
            write.write(GenericRow.of(1, BinaryString.fromString("a1")));
            builder.newCommit().commit(write.prepareCommit());
        }

        Predicate onRowId =
                LeafPredicate.of(
                        new FieldTransform(
                                new FieldRef(
                                        SpecialFields.ROW_ID.id(),
                                        SpecialFields.ROW_ID.name(),
                                        DataTypes.BIGINT())),
                        Equal.INSTANCE,
                        Collections.singletonList(0L));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(onRowId);
        assertThat(readBuilder.newScan().plan().splits()).isNotEmpty();
    }

    @Test
    void testSuppliedGlobalIndexResultIgnoredUnderQueryAuth() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_de_supplied_index");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "f0", DataTypes.INT()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b");
        Table table = createMaskingAuthTable(identifier, fields, options);

        for (int v : new int[] {10, 20, 30}) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite()) {
                write.write(GenericRow.of(v));
                builder.newCommit().commit(write.prepareCommit());
            }
        }

        InnerTableScan scan = (InnerTableScan) table.newReadBuilder().newScan();
        scan.withGlobalIndexResult(GlobalIndexResult.fromRange(new Range(0, 1)));
        assertThat(scan.plan().splits()).hasSize(3);
    }

    @Test
    void testRowIdFilterWithLimitOnDataEvolutionQueryAuthTable() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_de_rowid_limit");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "f0", DataTypes.INT()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b");
        Table table = createMaskingAuthTable(identifier, fields, options);

        for (int v : new int[] {10, 20, 30}) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite()) {
                write.write(GenericRow.of(v));
                builder.newCommit().commit(write.prepareCommit());
            }
        }

        Predicate onLastRowId =
                LeafPredicate.of(
                        new FieldTransform(
                                new FieldRef(
                                        SpecialFields.ROW_ID.id(),
                                        SpecialFields.ROW_ID.name(),
                                        DataTypes.BIGINT())),
                        Equal.INSTANCE,
                        Collections.singletonList(2L));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(onLastRowId).withLimit(1);
        assertThat(readBuilder.newScan().plan().splits()).hasSize(3);
    }

    @Test
    void testMaskedRowIdFilterOnDataEvolutionQueryAuthTable() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_de_masked_rowid");
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "f0", DataTypes.BIGINT()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        Table table = createMaskingAuthTable(identifier, fields, options);

        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite()) {
            write.write(GenericRow.of(42L));
            builder.newCommit().commit(write.prepareCommit());
        }

        Map<String, Transform> masking = new HashMap<>();
        masking.put(
                SpecialFields.ROW_ID.name(),
                new FieldTransform(new FieldRef(0, "f0", DataTypes.BIGINT())));
        setColumnMasking(identifier, masking);

        Predicate onMaskedRowId =
                LeafPredicate.of(
                        new FieldTransform(
                                new FieldRef(
                                        SpecialFields.ROW_ID.id(),
                                        SpecialFields.ROW_ID.name(),
                                        DataTypes.BIGINT())),
                        Equal.INSTANCE,
                        Collections.singletonList(42L));
        RowType readType =
                new RowType(Arrays.asList(table.rowType().getField("f0"), SpecialFields.ROW_ID));
        ReadBuilder readBuilder =
                table.newReadBuilder().withReadType(readType).withFilter(onMaskedRowId);
        List<InternalRow> rows =
                collectRows(
                        readBuilder.newRead().createReader(readBuilder.newScan().plan().splits()),
                        readType);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getLong(1)).isEqualTo(42L);
    }

    @Test
    void testRowFilterWithTopNKeepsAuthorizedSplits() throws Exception {
        Identifier identifier = Identifier.create("test_table_db", "auth_table_topn");
        catalog.createDatabase(identifier.getDatabaseName(), true);

        // Partitioned so each row is its own split; TopN pruning works at split granularity.
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "pt", DataTypes.INT()));
        fields.add(new DataField(1, "score", DataTypes.INT()));
        fields.add(new DataField(2, "secret", DataTypes.INT()));
        catalog.createTable(
                identifier,
                new Schema(
                        fields,
                        Collections.singletonList("pt"),
                        Collections.emptyList(),
                        Collections.singletonMap(QUERY_AUTH_ENABLED.key(), "true"),
                        ""),
                true);

        Table table = catalog.getTable(identifier);

        // The split with the highest score is unauthorized; the authorized row has a lower score.
        commitRows(table, GenericRow.of(1, 100, 0));
        commitRows(table, GenericRow.of(2, 50, 1));

        LeafPredicate secretFilter =
                LeafPredicate.of(
                        new FieldTransform(new FieldRef(2, "secret", DataTypes.INT())),
                        Equal.INSTANCE,
                        Collections.singletonList(1));
        setRowFilter(identifier, Collections.singletonList(secretFilter));

        // ORDER BY score DESC LIMIT 1: TopN split pruning must be disabled under the auth filter,
        // else it keeps the top unauthorized split and drops the authorized row.
        TopN topN = new TopN(new FieldRef(1, "score", DataTypes.INT()), DESCENDING, NULLS_LAST, 1);
        List<String> result = batchReadWithTopN(table, topN);
        assertThat(result).contains("+I[2, 50, 1]");
    }

    @Test
    public void testConflictRollback() throws Exception {
        doTestConflictRollback(false);
    }

    @Test
    public void testConflictRollbackFail() throws Exception {
        doTestConflictRollback(true);
    }

    private void doTestConflictRollback(boolean insertMiddle) throws Exception {
        Identifier identifier =
                Identifier.create("test_conflict_rollback", "test_conflict_rollback");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                new Schema(
                        Lists.newArrayList(new DataField(0, "col1", DataTypes.INT())),
                        emptyList(),
                        emptyList(),
                        Collections.singletonMap("commit.auto-rollback.enabled", "true"),
                        ""),
                true);
        Table table = catalog.getTable(identifier);

        // write 5 files
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        List<DataFileMeta> files = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            try (BatchTableWrite write = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                write.write(GenericRow.of(i));
                List<CommitMessage> commitMessages = write.prepareCommit();
                commit.commit(commitMessages);
                DataFileMeta file =
                        ((CommitMessageImpl) commitMessages.get(0))
                                .newFilesIncrement()
                                .newFiles()
                                .get(0);
                files.add(file);
            }
        }

        // delete write
        DataFileMeta file = files.get(0);
        CommitMessageImpl deleteCommitMessage =
                new CommitMessageImpl(
                        EMPTY_ROW,
                        0,
                        -1,
                        new DataIncrement(emptyList(), singletonList(file), emptyList()),
                        new CompactIncrement(emptyList(), emptyList(), emptyList()));

        // compact write
        CommitMessage compactCommitMessage;
        try (BatchTableWrite write = writeBuilder.newWrite()) {
            AppendCompactTask compactTask = new AppendCompactTask(EMPTY_ROW, files);
            FileStoreWrite<?> fileStoreWrite = ((TableWriteImpl<?>) write).getWrite();
            compactCommitMessage =
                    compactTask.doCompact(
                            (FileStoreTable) table, (BaseAppendFileStoreWrite) fileStoreWrite);
        }

        // do compact commit first
        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            commit.commit(singletonList(compactCommitMessage));
        }

        if (insertMiddle) {
            try (BatchTableWrite write = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                write.write(GenericRow.of(0));
                commit.commit(write.prepareCommit());
            }
        }

        // do delete commit after
        // expire snapshots first
        SnapshotManager snapshotManager = ((FileStoreTable) table).snapshotManager();
        snapshotManager.deleteSnapshot(1);
        snapshotManager.deleteSnapshot(2);
        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            List<CommitMessage> messages = singletonList(deleteCommitMessage);
            if (insertMiddle) {
                assertThatThrownBy(() -> commit.commit(messages))
                        .hasMessageContaining("File deletion conflicts detected");
            } else {
                // should rollback compact commit
                commit.commit(messages);
            }
        }

        // scan for rollback success
        if (!insertMiddle) {
            ReadBuilder readBuilder = table.newReadBuilder();
            List<Integer> result = new ArrayList<>();
            readBuilder
                    .newRead()
                    .createReader(readBuilder.newScan().plan())
                    .forEachRemaining(r -> result.add(r.getInt(0)));
            assertThat(result).containsExactlyInAnyOrder(1, 2, 3, 4);
        }

        // clear
        catalog.dropDatabase(identifier.getDatabaseName(), false, true);
    }

    protected void createTable(
            Identifier identifier, Map<String, String> options, List<String> partitionKeys)
            throws Exception {
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                new Schema(
                        Lists.newArrayList(new DataField(0, "col1", DataTypes.INT())),
                        partitionKeys,
                        Collections.emptyList(),
                        options,
                        ""),
                true);
    }

    protected abstract Catalog newRestCatalogWithDataToken() throws IOException;

    protected abstract Catalog newRestCatalogWithDataToken(Map<String, String> extraOptions)
            throws IOException;

    protected abstract void revokeTablePermission(Identifier identifier);

    protected abstract void revokeViewPermission(Identifier identifier);

    protected abstract void authTableColumns(Identifier identifier, List<String> columns);

    protected abstract void revokeDatabasePermission(String database);

    protected abstract RESTToken getDataTokenFromRestServer(Identifier identifier);

    protected abstract void setDataTokenToRestServerForMock(
            Identifier identifier, RESTToken expiredDataToken);

    protected abstract void resetDataTokenOnRestServer(Identifier identifier);

    protected abstract void updateSnapshotOnRestServer(
            Identifier identifier,
            Snapshot snapshot,
            long recordCount,
            long fileSizeInBytes,
            long fileCount,
            long lastFileCreationTime);

    protected abstract void setColumnMasking(
            Identifier identifier, Map<String, Transform> columnMasking);

    protected abstract void setRowFilter(Identifier identifier, List<Predicate> rowFilter);

    protected void batchWrite(Table table, List<Integer> data) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        for (Integer i : data) {
            GenericRow record = GenericRow.of(i);
            write.write(record);
        }
        List<CommitMessage> messages = write.prepareCommit();
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(messages);
        write.close();
        commit.close();
    }

    protected void commitRows(Table table, GenericRow... rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        for (GenericRow row : rows) {
            write.write(row);
        }
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();
    }

    protected List<String> batchRead(Table table) throws IOException {
        return batchRead(table, table.newReadBuilder().newScan().plan().splits());
    }

    protected List<String> batchReadWithLimit(Table table, int limit) throws IOException {
        // Limit only the scan (file pruning), not the read, so the result reflects the kept files.
        InnerTableScan scan = (InnerTableScan) table.newReadBuilder().newScan();
        return batchRead(table, scan.withLimit(limit).plan().splits());
    }

    protected List<String> batchReadWithTopN(Table table, TopN topN) throws IOException {
        // Apply TopN only on the scan (split pruning), so the result reflects the kept splits.
        InnerTableScan scan = (InnerTableScan) table.newReadBuilder().newScan();
        return batchRead(table, scan.withTopN(topN).plan().splits());
    }

    protected List<String> batchReadWithReadLimit(Table table, int limit) throws IOException {
        // Exercises the ReadBuilder.withLimit path, which limits both the scan and the read side.
        ReadBuilder readBuilder = table.newReadBuilder().withLimit(limit);
        return batchRead(table, readBuilder.newScan().plan().splits(), readBuilder);
    }

    private List<String> batchRead(Table table, List<Split> splits) throws IOException {
        return batchRead(table, splits, table.newReadBuilder());
    }

    private List<String> batchRead(Table table, List<Split> splits, ReadBuilder readBuilder)
            throws IOException {
        TableRead read = readBuilder.newRead();
        RecordReader<InternalRow> reader = read.createReader(splits);
        List<String> result = new ArrayList<>();

        // Create field getters for each column
        InternalRow.FieldGetter[] fieldGetters =
                new InternalRow.FieldGetter[table.rowType().getFieldCount()];
        for (int i = 0; i < table.rowType().getFieldCount(); i++) {
            fieldGetters[i] = InternalRow.createFieldGetter(table.rowType().getTypeAt(i), i);
        }

        reader.forEachRemaining(
                row -> {
                    StringBuilder sb = new StringBuilder();
                    sb.append(row.getRowKind().shortString()).append("[");
                    for (int i = 0; i < row.getFieldCount(); i++) {
                        if (i > 0) {
                            sb.append(", ");
                        }
                        Object value = fieldGetters[i].getFieldOrNull(row);
                        sb.append(value);
                    }
                    sb.append("]");
                    result.add(sb.toString());
                });
        return result;
    }

    protected void generateTokenAndWriteToFile(String tokenPath) throws IOException {
        File tokenFile = new File(tokenPath);
        ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC);
        String expiration = now.format(TOKEN_DATE_FORMATTER);
        String secret = UUID.randomUUID().toString();
        DLFToken token = new DLFToken("accessKeyId", secret, "securityToken", expiration);
        String tokenStr = RESTApi.toJson(token);
        FileUtils.writeStringToFile(tokenFile, tokenStr);
    }

    private void createExternalTableDirectory(Path externalTablePath, Schema schema)
            throws Exception {
        // Create external table directory structure
        FileIO fileIO =
                FileIO.get(
                        externalTablePath, CatalogContext.create(new Options(catalog.options())));

        // Create the external table directory
        if (!fileIO.exists(externalTablePath)) {
            fileIO.mkdirs(externalTablePath);
        }

        // Create schema file in the external table directory
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, externalTablePath);
        schemaManager.createTable(schema, true); // true indicates external table
    }
}
