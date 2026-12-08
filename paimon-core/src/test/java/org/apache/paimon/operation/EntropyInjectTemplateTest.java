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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ExternalPathStrategy;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for tables using {@link ExternalPathStrategy#ENTROPY_INJECT_TEMPLATE}, whose data files
 * live in external paths shared with other tables.
 */
public class EntropyInjectTemplateTest {

    private static final String DATABASE = "shared_db";

    @TempDir java.nio.file.Path tempPath;

    private Catalog catalog;
    private java.nio.file.Path sharedRoot;

    @BeforeEach
    public void before() throws Exception {
        catalog =
                CatalogFactory.createCatalog(
                        CatalogContext.create(new Path("file://" + tempPath + "/warehouse")));
        catalog.createDatabase(DATABASE, true);
        sharedRoot = tempPath.resolve("shared");
    }

    @Test
    public void testTablesShareHashPrefixes() throws Exception {
        FileStoreTable t1 = createTable("t1");
        FileStoreTable t2 = createTable("t2");
        write(t1, 1, "a");
        write(t2, 2, "b");

        // every data file is laid out as <hash dirs>/<db>.db/<table>/bucket-0/<file>
        for (String file : listSharedFiles()) {
            assertThat(file)
                    .matches(
                            "[01]{4}/[01]{4}/[01]{4}/[01]{8}/"
                                    + DATABASE
                                    + "\\.db/t[12]/bucket-0/.+");
        }
        assertThat(sharedTableFiles("t1")).hasSize(1);
        assertThat(sharedTableFiles("t2")).hasSize(1);
    }

    @Test
    public void testExpireSnapshotsDeletesSharedFiles() throws Exception {
        FileStoreTable table = createTable("t1");
        write(table, 1, "a");
        write(table, 2, "b");
        write(table, 3, "c");
        assertThat(sharedTableFiles("t1")).hasSize(3);

        // the overwrite makes the three files unreferenced by the latest snapshot
        overwrite(table, 4, "d");
        assertThat(sharedTableFiles("t1")).hasSize(4);

        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();

        // expiration locates the files by their full external path, the overwritten ones are gone
        assertThat(sharedTableFiles("t1")).hasSize(1);
    }

    /** The literal template path is excluded from recursive directory cleanup. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDropTablePreservesTheLiteralPlaceholderDirectory(boolean externalIndexes)
            throws Exception {
        FileStoreTable t1 = createTable("t1");
        FileStoreTable t2 = createTable("t2");
        write(t1, 1, "a");
        write(t2, 2, "b");
        Set<String> t2Files = sharedTableFiles("t2");

        java.nio.file.Path literal =
                sharedRoot.resolve("{hash}").resolve(DATABASE + ".db").resolve("t1");
        Files.createDirectories(literal);
        Files.write(literal.resolve("legacy.parquet"), new byte[] {1});

        Set<String> t1Files = sharedTableFiles("t1");
        assertThat(t1Files).hasSize(2);

        Identifier identifier = Identifier.create(DATABASE, "t1");
        java.nio.file.Path firstIndex = tempPath.resolve("index-a");
        java.nio.file.Path secondIndex = tempPath.resolve("index-b");
        if (externalIndexes) {
            catalog.alterTable(
                    identifier,
                    Collections.singletonList(
                            SchemaChange.setOption(
                                    CoreOptions.GLOBAL_INDEX_EXTERNAL_PATHS.key(),
                                    firstIndex.toUri() + "," + secondIndex.toUri())),
                    false);
            for (java.nio.file.Path index : Arrays.asList(firstIndex, secondIndex)) {
                Files.createDirectories(index);
                Files.write(index.resolve("test.index"), new byte[] {1});
            }
        }
        catalog.dropTable(identifier, false);

        assertThatThrownBy(() -> catalog.getTable(identifier))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThat(sharedTableFiles("t1")).isEqualTo(t1Files);
        assertThat(sharedTableFiles("t2")).isEqualTo(t2Files);
        for (java.nio.file.Path index : Arrays.asList(firstIndex, secondIndex)) {
            assertThat(index).doesNotExist();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSwitchTemplateStrategyDependsOnSnapshots(boolean withData) throws Exception {
        String strategy = CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key();
        String paths = CoreOptions.DATA_FILE_EXTERNAL_PATHS.key();
        String template = ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE.toString();
        String roundRobin = ExternalPathStrategy.ROUND_ROBIN.toString();
        String templatePath = "file://" + sharedRoot + "/{hash}/template";
        String normalPath = "file://" + tempPath.resolve("normal");
        Identifier templateId = Identifier.create(DATABASE, "template");
        Identifier normalId = Identifier.create(DATABASE, "normal");
        catalog.createTable(templateId, sharedSchema("template"), false);
        Schema normalSchema =
                schemaBuilder().option(paths, normalPath).option(strategy, roundRobin).build();
        catalog.createTable(normalId, normalSchema, false);
        FileStoreTable templateTable = (FileStoreTable) catalog.getTable(templateId);
        FileStoreTable normalTable = (FileStoreTable) catalog.getTable(normalId);
        if (withData) {
            write(templateTable, 1, "template");
            write(normalTable, 2, "normal");
        }

        assertThatThrownBy(() -> normalTable.copy(Collections.singletonMap(strategy, template)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(template);
        assertThatThrownBy(() -> templateTable.copy(Collections.singletonMap(strategy, roundRobin)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(template);

        assertThatThrownBy(() -> catalog.replaceTable(templateId, normalSchema, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(template);
        assertThatThrownBy(() -> catalog.replaceTable(normalId, sharedSchema("normal"), false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(template);
        List<SchemaChange> toTemplate =
                Arrays.asList(
                        SchemaChange.setOption(paths, templatePath),
                        SchemaChange.setOption(strategy, template));
        List<SchemaChange> toRoundRobin =
                Arrays.asList(
                        SchemaChange.setOption(paths, normalPath),
                        SchemaChange.setOption(strategy, roundRobin));
        List<SchemaChange> reset = Collections.singletonList(SchemaChange.removeOption(strategy));
        if (withData) {
            assertThatThrownBy(() -> catalog.alterTable(normalId, toTemplate, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(template);
            assertThatThrownBy(() -> catalog.alterTable(templateId, toRoundRobin, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(template);
            assertThatThrownBy(() -> catalog.alterTable(templateId, reset, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(template);
            assertThat(
                            ((FileStoreTable) catalog.getTable(templateId))
                                    .snapshotManager()
                                    .latestSnapshotId())
                    .isEqualTo(1L);
            assertThat(
                            ((FileStoreTable) catalog.getTable(normalId))
                                    .snapshotManager()
                                    .latestSnapshotId())
                    .isEqualTo(1L);
        } else {
            catalog.alterTable(normalId, toTemplate, false);
            assertThat(catalog.getTable(normalId).options()).containsEntry(strategy, template);
            catalog.alterTable(normalId, toRoundRobin, false);
            assertThat(catalog.getTable(normalId).options()).containsEntry(strategy, roundRobin);
            catalog.alterTable(templateId, reset, false);
            assertThat(catalog.getTable(templateId).options()).doesNotContainKey(strategy);
        }
    }

    @Test
    public void testSwitchToTemplateOnEmptyBranch() throws Exception {
        Identifier mainId = Identifier.create(DATABASE, "normal");
        catalog.createTable(mainId, schemaBuilder().build(), false);
        FileStoreTable main = (FileStoreTable) catalog.getTable(mainId);
        write(main, 1, "main");
        main.createBranch("empty");
        main.createBranch("populated");
        Identifier populated = new Identifier(DATABASE, "normal", "populated");
        write((FileStoreTable) catalog.getTable(populated), 2, "populated");

        String strategy = CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key();
        String template = ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE.toString();
        List<SchemaChange> changes =
                Arrays.asList(
                        SchemaChange.setOption(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                "file://" + sharedRoot + "/{hash}/" + DATABASE + ".db/normal"),
                        SchemaChange.setOption(strategy, template));
        assertThatThrownBy(() -> catalog.alterTable(populated, changes, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(template);

        Identifier empty = new Identifier(DATABASE, "normal", "empty");
        catalog.alterTable(empty, changes, false);
        FileStoreTable branch = (FileStoreTable) catalog.getTable(empty);
        assertThat(branch.schema().options()).containsEntry(strategy, template);
        write(branch, 3, "empty");
        assertThat(sharedTableFiles("normal")).hasSize(1);
    }

    @Test
    public void testOrphanCleanupDoesNotReachExpandedTemplatePath() throws Exception {
        FileStoreTable table = createTable("t1");
        write(table, 1, "a");

        Set<String> files = sharedTableFiles("t1");
        assertThat(files).hasSize(1);
        java.nio.file.Path committedFile = sharedRoot.resolve(files.iterator().next());
        java.nio.file.Path orphan = committedFile.resolveSibling("orphan.parquet");
        Files.copy(committedFile, orphan);
        long cutoff = Files.getLastModifiedTime(orphan).toMillis() + 1;

        CleanOrphanFilesResult result = new LocalOrphanFilesClean(table, cutoff).clean();
        assertThat(result.getDeletedFilesPath()).isEmpty();
        assertThat(orphan).exists();
    }

    @ParameterizedTest
    @ValueSource(strings = {"/bad", "/{hash}/.."})
    public void testExternalPathMustContainPlaceholder(String suffix) {
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        Identifier.create(DATABASE, "bad"),
                                        schemaBuilder()
                                                .option(
                                                        CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                                        "file://" + sharedRoot + suffix)
                                                .option(
                                                        CoreOptions
                                                                .DATA_FILE_EXTERNAL_PATHS_STRATEGY
                                                                .key(),
                                                        ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE
                                                                .toString())
                                                .build(),
                                        false))
                .rootCause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("{hash}");
    }

    @Test
    public void testRoundRobinAcceptsLiteralPlaceholderDirectory() throws Exception {
        Identifier identifier = Identifier.create(DATABASE, "literal");
        catalog.createTable(
                identifier,
                schemaBuilder()
                        .option(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                "file://" + sharedRoot + "/{hash}/literal")
                        .option(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(),
                                ExternalPathStrategy.ROUND_ROBIN.toString())
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        write(table, 1, "a");

        assertThat(table.newReadBuilder().newScan().plan().splits()).isNotEmpty();
        assertThat(Files.isDirectory(sharedRoot.resolve("{hash}").resolve("literal"))).isTrue();
    }

    @Test
    public void testRejectsChainTableWithTemplateStrategy() throws Exception {
        Identifier identifier = Identifier.create(DATABASE, "chain_template");
        String chainEnabled = CoreOptions.CHAIN_TABLE_ENABLED.key();
        Schema schema =
                schemaBuilder()
                        .partitionKeys("name")
                        .primaryKey("name", "id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.SEQUENCE_FIELD.key(), "id")
                        .option(CoreOptions.PARTITION_TIMESTAMP_PATTERN.key(), "$name")
                        .option(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyy-MM-dd")
                        .option(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                "file://"
                                        + sharedRoot
                                        + "/{hash}/"
                                        + DATABASE
                                        + ".db/chain_template")
                        .option(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(),
                                ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE.toString())
                        .option(chainEnabled, "true")
                        .build();
        String message = "Chain tables do not support the 'entropy-inject-template'";
        assertThatThrownBy(() -> catalog.createTable(identifier, schema, false))
                .rootCause()
                .hasMessageContaining(message);

        schema.options().remove(chainEnabled);
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        write(table, 1, "2026-11-19");
        assertThat(sharedTableFiles("chain_template")).hasSize(1);
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier,
                                        Collections.singletonList(
                                                SchemaChange.setOption(chainEnabled, "true")),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }

    @Test
    public void testTemplateRequiresAnExternalPathOnCreateAndAlter() throws Exception {
        String strategy = CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key();
        String template = ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE.toString();
        Identifier identifier = Identifier.create(DATABASE, "missing_path");
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        identifier,
                                        schemaBuilder().option(strategy, template).build(),
                                        false))
                .rootCause()
                .hasMessageContaining("requires a non-empty template");
        catalog.createTable(identifier, sharedSchema("missing_path"), false);
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier,
                                        Collections.singletonList(
                                                SchemaChange.removeOption(
                                                        CoreOptions.DATA_FILE_EXTERNAL_PATHS
                                                                .key())),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires a non-empty template");
    }

    @Test
    public void testOnlyOneTemplateIsAllowed() {
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        Identifier.create(DATABASE, "bad"),
                                        schemaBuilder()
                                                .option(
                                                        CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                                        "file://"
                                                                + sharedRoot
                                                                + "/a/{hash}/bad,file://"
                                                                + sharedRoot
                                                                + "/b/{hash}/bad")
                                                .option(
                                                        CoreOptions
                                                                .DATA_FILE_EXTERNAL_PATHS_STRATEGY
                                                                .key(),
                                                        ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE
                                                                .toString())
                                                .build(),
                                        false))
                .rootCause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only accepts a single path");
    }

    private Schema.Builder schemaBuilder() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("name", DataTypes.STRING())
                .option(CoreOptions.BUCKET.key(), "-1");
    }

    private Schema sharedSchema(String tableName) {
        return schemaBuilder()
                .option(
                        CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                        "file://" + sharedRoot + "/{hash}/" + DATABASE + ".db/" + tableName)
                .option(
                        CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(),
                        ExternalPathStrategy.ENTROPY_INJECT_TEMPLATE.toString())
                .build();
    }

    private FileStoreTable createTable(String tableName) throws Exception {
        Identifier identifier = Identifier.create(DATABASE, tableName);
        catalog.createTable(identifier, sharedSchema(tableName), false);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private void write(FileStoreTable table, int id, String name) throws Exception {
        write(table.newBatchWriteBuilder(), id, name);
    }

    private void overwrite(FileStoreTable table, int id, String name) throws Exception {
        write(table.newBatchWriteBuilder().withOverwrite(), id, name);
    }

    private void write(BatchWriteBuilder builder, int id, String name) throws Exception {
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(id, BinaryString.fromString(name)));
            commit.commit(write.prepareCommit());
        }
    }

    /** All data file paths under the shared root, relative to it. */
    private Set<String> listSharedFiles() throws IOException {
        if (!Files.exists(sharedRoot)) {
            return Collections.emptySet();
        }
        try (Stream<java.nio.file.Path> files = Files.walk(sharedRoot)) {
            return files.filter(Files::isRegularFile)
                    .map(sharedRoot::relativize)
                    .map(java.nio.file.Path::toString)
                    .collect(Collectors.toSet());
        }
    }

    private Set<String> sharedTableFiles(String tableName) throws IOException {
        return listSharedFiles().stream()
                .filter(file -> file.contains("/" + DATABASE + ".db/" + tableName + "/"))
                .collect(Collectors.toSet());
    }
}
