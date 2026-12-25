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
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.iceberg.IcebergOptions;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TraceableFileIO;

import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** Tests for {@link FileSystemCatalog}. */
public class FileSystemCatalogTest extends CatalogTestBase {

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        catalog =
                new FileSystemCatalog(
                        fileIO, new Path(warehouse), CatalogContext.create(new Options()));
    }

    @Test
    public void testGlobalSystemTableIdentifiers() throws Exception {
        Options options = new Options();
        options.set(CatalogOptions.CATALOG_OPTIONS_TABLE_ENABLED, true);
        catalog =
                new FileSystemCatalog(fileIO, new Path(warehouse), CatalogContext.create(options));
        for (String name : SystemTableLoader.GLOBAL_SYSTEM_TABLES) {
            Identifier identifier = Identifier.create(Catalog.SYSTEM_DATABASE_NAME, name);
            assertThat(catalog.getTable(identifier).identifier()).isEqualTo(identifier);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSystemTableIdentifiers(boolean cacheEnabled) throws Exception {
        if (cacheEnabled) {
            catalog = new CachingCatalog(catalog, new Options());
        }
        String database = "sales.cn";
        String table = "orders.v1";
        catalog.createDatabase(database, false);
        Identifier id = Identifier.create(database, table);
        // Enable both features so that row_ranges and row_tracking can also be loaded.
        catalog.createTable(
                id,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        Identifier snapshots = Identifier.create(database, table + "$snapshots");
        assertThat(catalog.getTable(snapshots).identifier()).isEqualTo(snapshots);

        // MAIN is a separate branch even when the default branch is already cached.
        catalog.getTable(id).createBranch("MAIN");
        Identifier upperCaseBranch = Identifier.create(database, table + "$branch_MAIN$snapshots");
        assertThat(catalog.getTable(upperCaseBranch).identifier()).isEqualTo(upperCaseBranch);

        catalog.getTable(id).createBranch("release.v1");
        for (String name : SystemTableLoader.SYSTEM_TABLES) {
            Identifier identifier = new Identifier(database, table, "release.v1", name);
            Table systemTable = catalog.getTable(identifier);
            Identifier actual = systemTable.identifier();
            assertThat(actual).isEqualTo(identifier);
            assertThat(actual.getTableName()).isEqualTo(table);
            assertThat(actual.getBranchName()).isEqualTo("release.v1");
            assertThat(actual.getSystemTableName()).isEqualTo(name);
            assertThat(systemTable.copy(Collections.emptyMap()).identifier()).isEqualTo(identifier);
        }
    }

    @Test
    public void testCreateTableCaseSensitive() throws Exception {
        catalog.createDatabase("test_db", false);
        Identifier identifier = Identifier.create("test_db", "new_TABLE");
        Schema schema =
                Schema.newBuilder()
                        .column("Pk1", DataTypes.INT())
                        .column("pk2", DataTypes.STRING())
                        .column("pk3", DataTypes.STRING())
                        .column(
                                "Col1",
                                DataTypes.ROW(
                                        DataTypes.STRING(),
                                        DataTypes.BIGINT(),
                                        DataTypes.TIMESTAMP(),
                                        DataTypes.ARRAY(DataTypes.STRING())))
                        .column("col2", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT()))
                        .column("col3", DataTypes.ARRAY(DataTypes.ROW(DataTypes.STRING())))
                        .partitionKeys("Pk1", "pk2")
                        .primaryKey("Pk1", "pk2", "pk3")
                        .build();
        catalog.createTable(identifier, schema, false);
    }

    @Test
    public void testValidateFormatTableDefaultOptions() throws Exception {
        String database = "format_table_default_validation_db";
        catalog.createDatabase(database, false);
        Identifier existing = Identifier.create(database, "existing_table");
        catalog.createTable(
                existing, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
        ((AbstractCatalog) DelegateCatalog.rootCatalog(catalog))
                .tableDefaultOptions.put(CoreOptions.TARGET_FILE_ROW_NUM.key(), "0");
        Schema createSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .build();

        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        Identifier.create(database, "format_table"),
                                        createSchema,
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("target-file-row-num should be at least 1.");

        Schema tableReplaceSchema = Schema.newBuilder().column("id", DataTypes.INT()).build();
        assertThatThrownBy(() -> catalog.replaceTable(existing, tableReplaceSchema, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("target-file-row-num should be at least 1.");
        assertThat(catalog.getTable(existing)).isNotNull();

        Schema replaceSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .build();
        assertThatThrownBy(() -> catalog.replaceTable(existing, replaceSchema, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("target-file-row-num should be at least 1.");
        assertThat(catalog.getTable(existing)).isNotNull();
    }

    @Test
    public void testAlterDatabase() throws Exception {
        String databaseName = "test_alter_db";
        catalog.createDatabase(databaseName, false);
        assertThatThrownBy(
                        () ->
                                catalog.alterDatabase(
                                        databaseName,
                                        Lists.newArrayList(PropertyChange.removeProperty("a")),
                                        false))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testPartitionsFromCatalogAreRejectedOutsideRestCatalog() throws Exception {
        String database = "rest_partition_source_db";
        Identifier identifier = Identifier.create(database, "rest_partition_source_table");
        catalog.createDatabase(database, false);
        // Write the schema file directly to simulate a format table carrying the REST-only
        // partition source in a filesystem catalog.
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(CoreOptions.METASTORE_PARTITIONED_TABLE.key(), "true")
                        .build();
        Path tablePath =
                ((FileSystemCatalog) DelegateCatalog.rootCatalog(catalog))
                        .getTableLocation(identifier);
        new FileSystemSchemaManager(fileIO, tablePath).createTable(schema);

        // The option names one thing only, so a catalog that cannot serve it says so rather than
        // reading the table's partitions from somewhere the option did not ask for.
        assertThatThrownBy(() -> catalog.getTable(identifier))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.METASTORE_PARTITIONED_TABLE.key())
                .hasMessageContaining("REST catalog");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAlterTableWithInvalidOptions(boolean cacheEnabled) throws Exception {
        Identifier identifier = Identifier.create("test_db", "legacy_table");
        FileSystemSchemaManager schemaManager = createLegacyTable(identifier, cacheEnabled);

        assertThatThrownBy(() -> ((FileStoreTable) catalog.getTable(identifier)).newScan())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("primary key");

        // Fixing just one of the two invalid options must not persist an invalid schema.
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier,
                                        SchemaChange.removeOption("full-compaction.delta-commits"),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("primary key");
        assertThat(schemaManager.listAllIds()).containsExactly(0L);

        catalog.alterTable(
                identifier,
                Arrays.asList(
                        SchemaChange.removeOption("full-compaction.delta-commits"),
                        SchemaChange.setOption("fields.seq.sequence-group", "v")),
                false);

        assertThat(schemaManager.latest().get().id()).isEqualTo(1L);
        assertThat(catalog.getTable(identifier).options())
                .doesNotContainKey("full-compaction.delta-commits")
                .containsEntry("fields.seq.sequence-group", "v");

        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier,
                                        SchemaChange.setOption("fields.seq.sequence-group", "id,v"),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("primary key");
        assertThat(schemaManager.latest().get().id()).isEqualTo(1L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAlterTableWithInvalidOptionsAndSnapshots(boolean cacheEnabled)
            throws Exception {
        Identifier identifier = Identifier.create("test_db", "legacy_table");
        FileSystemSchemaManager schemaManager = createLegacyTable(identifier, cacheEnabled, true);
        Path tablePath =
                ((FileSystemCatalog) DelegateCatalog.rootCatalog(catalog))
                        .getTableLocation(identifier);
        SnapshotManager snapshotManager =
                new SnapshotManager(fileIO, tablePath, Identifier.DEFAULT_MAIN_BRANCH, null, null);
        assertThat(snapshotManager.latestSnapshot()).isNotNull();
        long snapshotId = snapshotManager.latestSnapshot().id();
        assertThat(snapshotManager.latestSnapshot().schemaId()).isZero();
        assertThatThrownBy(() -> ((FileStoreTable) catalog.getTable(identifier)).newScan())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("primary key");

        List<SchemaChange> repairChanges =
                Arrays.asList(
                        SchemaChange.removeOption("full-compaction.delta-commits"),
                        SchemaChange.setOption("fields.seq.sequence-group", "v"));
        List<SchemaChange> immutableChanges = new ArrayList<>(repairChanges);
        immutableChanges.add(SchemaChange.setOption("merge-engine", "deduplicate"));
        assertThatThrownBy(() -> catalog.alterTable(identifier, immutableChanges, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change 'merge-engine' is not supported yet.");
        assertThat(schemaManager.listAllIds()).containsExactly(0L);
        assertThat(schemaManager.latest().get().options())
                .containsEntry("merge-engine", "partial-update")
                .containsEntry("full-compaction.delta-commits", "1")
                .containsEntry("fields.seq.sequence-group", "id,v");

        catalog.alterTable(identifier, repairChanges, false);

        FileStoreTable repairedTable = (FileStoreTable) catalog.getTable(identifier);
        assertThat(repairedTable.schema().id()).isEqualTo(1L);
        assertThat(repairedTable.options())
                .containsEntry("merge-engine", "partial-update")
                .containsEntry("fields.seq.sequence-group", "v")
                .doesNotContainKey("full-compaction.delta-commits");
        assertThat(snapshotManager.latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(snapshotManager.latestSnapshot().schemaId()).isZero();
        assertThat(read(repairedTable, null, null, null, null))
                .extracting(row -> row.getInt(0), row -> row.getInt(1), row -> row.getInt(2))
                .containsExactlyInAnyOrder(tuple(1, 10, 100), tuple(2, 20, 200));
    }

    @ParameterizedTest(name = "unchanged = {0}")
    @ValueSource(booleans = {false, true})
    public void testAlterTableValidatesHistoricalIcebergTypes(boolean unchanged) throws Exception {
        catalog.createDatabase("test_db", false);
        Identifier identifier = Identifier.create("test_db", "legacy_iceberg_table");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.VECTOR(4, DataTypes.FLOAT()))
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .build(),
                false);
        Path tablePath =
                ((FileSystemCatalog) DelegateCatalog.rootCatalog(catalog))
                        .getTableLocation(identifier);
        FileSystemSchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        TableSchema original = schemaManager.latest().get();
        catalog.alterTable(identifier, SchemaChange.dropColumn("payload"), false);
        TableSchema updated = schemaManager.latest().get();

        // Simulate a legacy table that enabled Iceberg metadata before historical type validation.
        String icebergStorage = IcebergOptions.METADATA_ICEBERG_STORAGE.key();
        for (TableSchema schema : Arrays.asList(original, updated)) {
            Map<String, String> options = new HashMap<>(schema.options());
            options.put(icebergStorage, "table-location");
            writeLegacySchema(schemaManager, schema, schema.id(), options);
        }
        TableSchema latest = schemaManager.latest().get();
        assertThat(latest.fieldNames()).containsExactly("id");

        SchemaChange change =
                unchanged
                        ? SchemaChange.setOption(icebergStorage, "table-location")
                        : SchemaChange.updateComment("changed");
        assertThatThrownBy(() -> catalog.alterTable(identifier, change, false))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("cannot be published as Iceberg metadata");
        assertThat(schemaManager.latest().get()).isEqualTo(latest);
        assertThat(schemaManager.listAllIds())
                .containsExactlyInAnyOrder(original.id(), updated.id());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAlterTableWithInvalidOptionsOnBranch(boolean cacheEnabled) throws Exception {
        Identifier identifier = Identifier.create("test_db", "legacy_table");
        FileSystemSchemaManager mainSchemaManager = createLegacyTable(identifier, cacheEnabled);
        TableSchema legacySchema = mainSchemaManager.latest().get();
        FileSystemSchemaManager branchSchemaManager = mainSchemaManager.copyWithBranch("dev");
        writeLegacySchema(branchSchemaManager, legacySchema, 0, legacySchema.options());
        Identifier branchIdentifier = new Identifier("test_db", "legacy_table", "dev");

        catalog.alterTable(
                branchIdentifier,
                Arrays.asList(
                        SchemaChange.removeOption("full-compaction.delta-commits"),
                        SchemaChange.setOption("fields.seq.sequence-group", "v")),
                false);

        assertThat(branchSchemaManager.latest().get().id()).isEqualTo(1L);
        assertThat(mainSchemaManager.latest().get().id()).isZero();
        assertThat(catalog.getTable(branchIdentifier).options())
                .containsEntry("fields.seq.sequence-group", "v");
        assertThatThrownBy(() -> ((FileStoreTable) catalog.getTable(identifier)).newScan())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testDropTableWithMissingChainBranch() throws Exception {
        catalog.createDatabase("chain_db", false);
        Identifier identifier = Identifier.create("chain_db", "chained");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("k", DataTypes.BIGINT())
                        .column("seq", DataTypes.BIGINT())
                        .column("dt", DataTypes.STRING())
                        .partitionKeys("dt")
                        .primaryKey("dt", "k")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.BUCKET_KEY.key(), "k")
                        .option(CoreOptions.SEQUENCE_FIELD.key(), "seq")
                        .option(CoreOptions.CHAIN_TABLE_ENABLED.key(), "true")
                        .option(CoreOptions.PARTITION_TIMESTAMP_PATTERN.key(), "$dt")
                        .option(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyyMMdd")
                        .option(CoreOptions.CHAIN_TABLE_CHAIN_PARTITION_KEYS.key(), "dt")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        table.createBranch("snapshot");
        table.createBranch("delta");
        Path tablePath =
                ((FileSystemCatalog) DelegateCatalog.rootCatalog(catalog))
                        .getTableLocation(identifier);
        for (String branch : Arrays.asList(Identifier.DEFAULT_MAIN_BRANCH, "snapshot", "delta")) {
            new FileSystemSchemaManager(fileIO, tablePath, branch)
                    .commitChanges(
                            SchemaChange.setOption(
                                    CoreOptions.SCAN_FALLBACK_SNAPSHOT_BRANCH.key(), "snapshot"),
                            SchemaChange.setOption(
                                    CoreOptions.SCAN_FALLBACK_DELTA_BRANCH.key(), "delta"));
        }
        // the chain loads while both branches are there
        assertThat(catalog.getTable(identifier)).isNotNull();

        table.branchManager().dropBranch("snapshot");

        catalog.dropTable(identifier, false);

        assertThatThrownBy(() -> catalog.getTable(identifier))
                .isInstanceOf(Catalog.TableNotExistException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDropTableWithInvalidOptions(boolean cacheEnabled) throws Exception {
        Identifier identifier = Identifier.create("test_db", "legacy_table");
        createLegacyTable(identifier, cacheEnabled);
        Path tablePath =
                ((FileSystemCatalog) DelegateCatalog.rootCatalog(catalog))
                        .getTableLocation(identifier);

        assertThatThrownBy(() -> ((FileStoreTable) catalog.getTable(identifier)).newScan())
                .isInstanceOf(IllegalArgumentException.class);
        catalog.dropTable(identifier, false);

        assertThat(fileIO.exists(tablePath)).isFalse();
        assertThatThrownBy(() -> catalog.dropTable(identifier, false))
                .isInstanceOf(Catalog.TableNotExistException.class);
        catalog.dropTable(identifier, true);
    }

    @ParameterizedTest
    @EnumSource(
            value = CoreOptions.ExternalPathStrategy.class,
            names = {"NONE", "SPECIFIC_FS"})
    public void testDropTableWithDynamicExternalPathStrategy(
            CoreOptions.ExternalPathStrategy strategy) throws Exception {
        Identifier identifier = Identifier.create("test_db", "dynamic_external_paths");
        catalog.createDatabase(identifier.getDatabaseName(), false);
        Path firstPath = new Path(tempFile.resolve("external-file").toUri().toString());
        Path secondPath =
                new Path(TraceableFileIO.SCHEME + "://" + tempFile.resolve("external-traceable"));
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                " " + firstPath + " , " + secondPath + " ")
                        .option(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(),
                                strategy.toString())
                        .option(CoreOptions.DATA_FILE_EXTERNAL_PATHS_SPECIFIC_FS.key(), "file")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        if (strategy == CoreOptions.ExternalPathStrategy.NONE) {
            assertThat(table.store().pathFactory().getExternalPaths()).isEmpty();
        } else {
            assertThat(table.store().pathFactory().getExternalPaths()).containsExactly(firstPath);
        }

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(), "specific-fs");
        dynamicOptions.put(
                CoreOptions.DATA_FILE_EXTERNAL_PATHS_SPECIFIC_FS.key(), TraceableFileIO.SCHEME);
        FileStoreTable writerTable = table.copy(dynamicOptions);
        assertThat(writerTable.store().pathFactory().getExternalPaths())
                .containsExactly(secondPath);
        BatchWriteBuilder writeBuilder = writerTable.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1));
            commit.commit(write.prepareCommit());
        }
        assertThat(fileIO.exists(secondPath)).isTrue();
        FileSystemSchemaManager schemaManager =
                new FileSystemSchemaManager(fileIO, table.location());
        assertThat(schemaManager.listAll()).hasSize(1);
        assertThat(schemaManager.latest().get().options())
                .containsEntry(CoreOptions.DATA_FILE_EXTERNAL_PATHS_SPECIFIC_FS.key(), "file");

        catalog.dropTable(identifier, false);
        assertThat(fileIO.exists(secondPath)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMigrateLegacyGlobalIndexExternalPath(boolean removeLegacyOption)
            throws Exception {
        Identifier identifier = Identifier.create("test_db", "legacy_index_path");
        java.nio.file.Path legacyRoot = tempFile.resolve("index,archive");
        java.nio.file.Path firstRoot = tempFile.resolve("index-a");
        java.nio.file.Path secondRoot = tempFile.resolve("index-b");
        java.nio.file.Path unrelated = Files.createDirectory(tempFile.resolve("index"));
        catalog.createDatabase(identifier.getDatabaseName(), false);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option("bucket", "-1")
                        .option("global-index.external-path", legacyRoot.toUri().toString())
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        Path oldIndexPath = table.store().pathFactory().globalIndexFileFactory().newPath();
        assertThat(oldIndexPath.getParent()).isEqualTo(new Path(legacyRoot.toUri()));
        fileIO.mkdirs(oldIndexPath.getParent());
        fileIO.overwriteFileUtf8(oldIndexPath, "legacy-index");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(1));
            commit.commit(write.prepareCommit());
        }

        List<SchemaChange> changes = new ArrayList<>();
        changes.add(
                SchemaChange.setOption(
                        CoreOptions.GLOBAL_INDEX_EXTERNAL_PATHS.key(),
                        firstRoot.toUri() + ", " + secondRoot.toUri()));
        if (removeLegacyOption) {
            changes.add(SchemaChange.removeOption("global-index.external-path"));
        }
        catalog.alterTable(identifier, changes, false);
        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.coreOptions().globalIndexExternalPaths())
                .containsExactly(new Path(firstRoot.toUri()), new Path(secondRoot.toUri()));
        assertThat(read(table, null, null, null, null))
                .extracting(row -> row.getInt(0))
                .containsExactly(1);
        assertThat(fileIO.readFileUtf8(oldIndexPath)).isEqualTo("legacy-index");
        Files.createDirectories(firstRoot);
        Files.createDirectories(secondRoot);

        catalog.dropTable(identifier, false);
        assertThat(legacyRoot).doesNotExist();
        assertThat(firstRoot).doesNotExist();
        assertThat(secondRoot).doesNotExist();
        assertThat(unrelated).exists();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDropTableWithInvalidOptionsAndExternalPaths(boolean cacheEnabled)
            throws Exception {
        Identifier identifier = Identifier.create("test_db", "legacy_table");
        FileSystemSchemaManager schemaManager = createLegacyTable(identifier, cacheEnabled);
        TableSchema legacySchema = schemaManager.latest().get();
        java.nio.file.Path oldMainPath = Files.createDirectory(tempFile.resolve("old-main-data"));
        java.nio.file.Path newMainPath = Files.createDirectory(tempFile.resolve("new-main-data"));
        java.nio.file.Path oldBranchPath =
                Files.createDirectory(tempFile.resolve("old-branch-index,archive"));
        java.nio.file.Path newBranchPath =
                Files.createDirectory(tempFile.resolve("new-branch-index"));
        java.nio.file.Path unrelatedPath = Files.createDirectory(tempFile.resolve("unrelated"));

        Map<String, String> mainOptions = new HashMap<>(legacySchema.options());
        mainOptions.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), oldMainPath.toUri().toString());
        writeLegacySchema(schemaManager, legacySchema, 0, mainOptions);
        mainOptions.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), newMainPath.toUri().toString());
        writeLegacySchema(schemaManager, legacySchema, 1, mainOptions);

        FileSystemSchemaManager branchSchemaManager = schemaManager.copyWithBranch("dev");
        Map<String, String> branchOptions = new HashMap<>(legacySchema.options());
        branchOptions.put("global-index.external-path", oldBranchPath.toUri().toString());
        writeLegacySchema(branchSchemaManager, legacySchema, 0, branchOptions);
        branchOptions.remove("global-index.external-path");
        branchOptions.put(
                CoreOptions.GLOBAL_INDEX_EXTERNAL_PATHS.key(), newBranchPath.toUri().toString());
        writeLegacySchema(branchSchemaManager, legacySchema, 1, branchOptions);

        assertThatThrownBy(() -> ((FileStoreTable) catalog.getTable(identifier)).newScan())
                .isInstanceOf(IllegalArgumentException.class);
        catalog.dropTable(identifier, false);

        for (java.nio.file.Path externalPath :
                Arrays.asList(oldMainPath, newMainPath, oldBranchPath, newBranchPath)) {
            assertThat(externalPath).doesNotExist();
        }
        assertThat(unrelatedPath).exists();
    }

    @ParameterizedTest
    @EnumSource(
            value = TableType.class,
            names = {"FORMAT_TABLE", "OBJECT_TABLE"})
    public void testDropNonDataTablePreservesExternalPaths(TableType tableType) throws Exception {
        Identifier identifier = Identifier.create("test_db", "non_data_table");
        java.nio.file.Path externalPath = Files.createDirectory(tempFile.resolve("external-data"));
        catalog.createDatabase(identifier.getDatabaseName(), false);
        // The filesystem catalog can load these table types but does not create them.
        Path tablePath = ((FileSystemCatalog) catalog).getTableLocation(identifier);
        new FileSystemSchemaManager(fileIO, tablePath)
                .createTable(
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .option(CoreOptions.TYPE.key(), tableType.toString())
                                .option(
                                        CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                        externalPath.toUri().toString())
                                .build());

        catalog.dropTable(identifier, false);

        assertThat(externalPath).exists();
    }

    private FileSystemSchemaManager createLegacyTable(Identifier identifier, boolean cacheEnabled)
            throws Exception {
        return createLegacyTable(identifier, cacheEnabled, false);
    }

    private FileSystemSchemaManager createLegacyTable(
            Identifier identifier, boolean cacheEnabled, boolean withData) throws Exception {
        if (cacheEnabled) {
            catalog = new CachingCatalog(catalog, new Options());
        }
        catalog.createDatabase(identifier.getDatabaseName(), false);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("seq", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("changelog-producer", "lookup")
                        .option("fields.seq.sequence-group", "v")
                        .build(),
                false);
        Path tablePath =
                ((FileSystemCatalog) DelegateCatalog.rootCatalog(catalog))
                        .getTableLocation(identifier);
        FileSystemSchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        if (withData) {
            BatchWriteBuilder writeBuilder = catalog.getTable(identifier).newBatchWriteBuilder();
            try (IOManager ioManager = IOManager.create(tempFile.resolve("io").toString());
                    BatchTableWrite write = writeBuilder.newWrite().withIOManager(ioManager);
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                write.write(GenericRow.of(1, 10, 100));
                write.write(GenericRow.of(2, 20, 200));
                commit.commit(write.prepareCommit());
            }
            catalog.invalidateTable(identifier);
        }
        TableSchema schema = schemaManager.latest().get();
        Map<String, String> options = new HashMap<>(schema.options());
        options.put("full-compaction.delta-commits", "1");
        options.put("fields.seq.sequence-group", "id,v");
        // Persist a legacy schema without passing it through the current CREATE validator.
        writeLegacySchema(schemaManager, schema, schema.id(), options);
        return schemaManager;
    }

    private void writeLegacySchema(
            FileSystemSchemaManager schemaManager,
            TableSchema schema,
            long id,
            Map<String, String> options)
            throws Exception {
        TableSchema legacySchema =
                new TableSchema(
                        id,
                        schema.fields(),
                        schema.highestFieldId(),
                        schema.partitionKeys(),
                        schema.primaryKeys(),
                        new HashMap<>(options),
                        schema.comment());
        Path schemaPath = schemaManager.toSchemaPath(id);
        fileIO.mkdirs(schemaPath.getParent());
        fileIO.overwriteFileUtf8(schemaPath, legacySchema.toString());
    }

    @Test
    public void testReplaceTableWithInvalidSchemaKeepsExistingTable() throws Exception {
        catalog.createDatabase("replace_invalid_db", false);
        Identifier identifier = Identifier.create("replace_invalid_db", "t");
        catalog.createTable(
                identifier, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);

        BatchWriteBuilder writeBuilder = catalog.getTable(identifier).newBatchWriteBuilder();
        try (IOManager ioManager = IOManager.create(tempFile.resolve("io").toString());
                BatchTableWrite write = writeBuilder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(7));
            commit.commit(write.prepareCommit());
        }
        Long snapshotId =
                ((FileStoreTable) catalog.getTable(identifier))
                        .snapshotManager()
                        .latestSnapshotId();

        Schema invalidSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option("changelog-producer", "input")
                        .build();

        assertThatThrownBy(() -> catalog.replaceTable(identifier, invalidSchema, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("changelog-producer");

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(readIds(table)).containsExactly(7);

        Schema invalidCollectSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "aggregation")
                        .option("fields.v.aggregate-function", "collect")
                        .build();

        assertThatThrownBy(() -> catalog.replaceTable(identifier, invalidCollectSchema, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Data type for collect column must be 'Array' but was 'INT'");

        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(readIds(table)).containsExactly(7);

        Schema invalidFallbackSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option("scan.fallback-branch", "non_existent_branch")
                        .build();

        assertThatThrownBy(() -> catalog.replaceTable(identifier, invalidFallbackSchema, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Cannot set 'scan.fallback-branch' = 'non_existent_branch' because the branch 'non_existent_branch' does not exist.");

        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(readIds(table)).containsExactly(7);

        Schema formatTableTarget =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option("type", "format-table")
                        .build();
        assertThatThrownBy(() -> catalog.replaceTable(identifier, formatTableTarget, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("does not support format table");

        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(readIds(table)).containsExactly(7);

        Schema objectTableTarget =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option("type", "object-table")
                        .build();
        assertThatThrownBy(() -> catalog.replaceTable(identifier, objectTableTarget, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("does not support object table");

        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(readIds(table)).containsExactly(7);

        for (String unsupportedType : Arrays.asList("lance-table", "iceberg-table")) {
            Schema unsupportedTypeTarget =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .option("type", unsupportedType)
                            .build();
            assertThatThrownBy(() -> catalog.replaceTable(identifier, unsupportedTypeTarget, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(unsupportedType);

            table = (FileStoreTable) catalog.getTable(identifier);
            assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
            assertThat(readIds(table)).containsExactly(7);
        }

        Schema invalidMaterializedTarget =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option("type", "materialized-table")
                        .option("changelog-producer", "input")
                        .build();
        assertThatThrownBy(() -> catalog.replaceTable(identifier, invalidMaterializedTarget, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("changelog-producer");

        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(readIds(table)).containsExactly(7);

        Schema invalidPartialUpdateStoreTarget =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("ignore-delete", "true")
                        .option("partial-update.remove-record-on-delete", "true")
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.replaceTable(
                                        identifier, invalidPartialUpdateStoreTarget, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("conflicting behavior");

        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
        assertThat(readIds(table)).containsExactly(7);
    }

    private List<Integer> readIds(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan scan = readBuilder.newScan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(scan.plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }
}
