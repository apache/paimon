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

package org.apache.paimon.hive;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.hive.clone.HiveCloneExtractor;
import org.apache.paimon.hive.clone.HiveCloneUtils;
import org.apache.paimon.hive.clone.HivePartitionFiles;
import org.apache.paimon.hive.clone.HiveTableCloneExtractor;
import org.apache.paimon.hive.pool.TestingHiveClientPool;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.types.RowType;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.CoreOptions.PARTITION_DEFAULT_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Test for {@link HiveCloneUtils}. */
public class HiveCloneUtilsTest {

    private final HiveCatalog mockHiveCatalog = mock(HiveCatalog.class);
    private final IMetaStoreClient mockClient = mock(IMetaStoreClient.class);
    private final TestingHiveClientPool clients = new TestingHiveClientPool(mockClient);

    @BeforeEach
    void setUp() {
        when(mockHiveCatalog.clients()).thenReturn(clients);
        when(mockHiveCatalog.getHmsClient()).thenCallRealMethod();
    }

    @Test
    public void listAllTablesForCatalog() throws Exception {
        when(mockClient.getAllDatabases()).thenReturn(Arrays.asList("db1", "db2"));
        when(mockClient.getAllTables("db1")).thenReturn(Arrays.asList("tbl1", "tbl2", "tbl3"));
        when(mockClient.getAllTables("db2")).thenReturn(Arrays.asList("tbl1", "tbl2", "tbl3"));

        List<Identifier> sourceTables = HiveCloneUtils.listTables(mockHiveCatalog, null, null);
        List<Identifier> expectedTables =
                Arrays.asList(
                        Identifier.create("db1", "tbl1"),
                        Identifier.create("db1", "tbl2"),
                        Identifier.create("db1", "tbl3"),
                        Identifier.create("db2", "tbl1"),
                        Identifier.create("db2", "tbl2"),
                        Identifier.create("db2", "tbl3"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);

        sourceTables =
                HiveCloneUtils.listTables(
                        mockHiveCatalog, null, Arrays.asList("db1.tbl3", "db2.tbl1"));
        expectedTables =
                Arrays.asList(
                        Identifier.create("db1", "tbl1"),
                        Identifier.create("db1", "tbl2"),
                        Identifier.create("db2", "tbl2"),
                        Identifier.create("db2", "tbl3"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);

        sourceTables =
                HiveCloneUtils.listTables(
                        mockHiveCatalog, Arrays.asList("db1.tbl3", "db2.tbl1"), null);
        expectedTables =
                Arrays.asList(Identifier.create("db1", "tbl3"), Identifier.create("db2", "tbl1"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);

        sourceTables =
                HiveCloneUtils.listTables(
                        mockHiveCatalog,
                        Arrays.asList("db1.tbl3", "db2.tbl1"),
                        Arrays.asList("db1.tbl3"));
        expectedTables = Arrays.asList(Identifier.create("db2", "tbl1"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);
    }

    @Test
    public void listAllTablesForDatabase() throws Exception {
        when(mockClient.getAllTables("db1")).thenReturn(Arrays.asList("tbl1", "tbl2", "tbl3"));

        List<Identifier> sourceTables =
                HiveCloneUtils.listTables(mockHiveCatalog, "db1", null, null);
        List<Identifier> expectedTables =
                Arrays.asList(
                        Identifier.create("db1", "tbl1"),
                        Identifier.create("db1", "tbl2"),
                        Identifier.create("db1", "tbl3"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);

        sourceTables =
                HiveCloneUtils.listTables(mockHiveCatalog, "db1", null, Arrays.asList("db1.tbl1"));
        expectedTables =
                Arrays.asList(Identifier.create("db1", "tbl2"), Identifier.create("db1", "tbl3"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);

        sourceTables =
                HiveCloneUtils.listTables(mockHiveCatalog, "db1", Arrays.asList("db1.tbl1"), null);
        expectedTables = Arrays.asList(Identifier.create("db1", "tbl1"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);

        sourceTables =
                HiveCloneUtils.listTables(
                        mockHiveCatalog,
                        "db1",
                        Arrays.asList("db1.tbl1", "db1.tbl2"),
                        Arrays.asList("db1.tbl1"));
        expectedTables = Arrays.asList(Identifier.create("db1", "tbl2"));
        Assertions.assertThatList(sourceTables).containsExactlyInAnyOrderElementsOf(expectedTables);
    }

    @Test
    void cloneUsesClientOnlyForMetadata() throws Exception {
        Identifier identifier = Identifier.create("db", "tbl");
        Database database = new Database();
        database.setDescription("test database");
        when(mockClient.getDatabase("db")).thenReturn(database);
        Table table = unpartitionedOrcTable();
        when(mockClient.getTable("db", "tbl")).thenReturn(table);
        when(mockClient.getSchema("db", "tbl"))
                .thenReturn(Collections.singletonList(new FieldSchema("id", "int", null)));
        when(mockClient.getConfigValue(
                        "hive.exec.default.partition.name", "__HIVE_DEFAULT_PARTITION__"))
                .thenReturn("default_partition");

        assertThat(HiveCloneUtils.getDatabaseOptions(mockHiveCatalog, "db"))
                .containsEntry("comment", "test database");
        HiveCloneUtils.checkCopyFilesSupported(
                mockHiveCatalog, Collections.singletonList(identifier));
        assertThat(HiveCloneUtils.hiveTableToPaimonSchema(mockHiveCatalog, identifier).options())
                .containsEntry(PARTITION_DEFAULT_NAME.key(), "default_partition");

        FileIO fileIO = mock(FileIO.class);
        when(mockHiveCatalog.fileIO()).thenReturn(fileIO);
        Path location = new Path(table.getSd().getLocation());
        when(fileIO.listStatus(location))
                .thenAnswer(
                        invocation -> {
                            assertThat(clients.isBorrowed()).isFalse();
                            return new FileStatus[0];
                        });
        assertThat(
                        HiveCloneUtils.listFiles(
                                mockHiveCatalog,
                                identifier,
                                new RowType(Collections.emptyList()),
                                "default_partition",
                                null))
                .hasSize(1);
        verify(mockClient).listPartitions("db", "tbl", (short) -1);
        verify(fileIO).listStatus(location);
    }

    @Test
    void legacyExtractorUsesBorrowedClient() throws Exception {
        LegacyExtractor extractor = new LegacyExtractor();
        Table table = new Table();
        FieldSchema field = new FieldSchema("id", "int", null);
        when(mockClient.getSchema("db", "tbl")).thenReturn(Collections.singletonList(field));

        assertThat(extractor.extractSchema(clients, table, "db", "tbl")).containsExactly(field);
        assertThat(clients.isBorrowed()).isFalse();

        Identifier id = Identifier.create("db", "tbl");
        FileIO fileIO = mock(FileIO.class);
        Map<String, String> options = Collections.emptyMap();
        assertThat(
                        extractor.extractFiles(
                                options, clients, table, fileIO, id, RowType.of(), "default", null))
                .isEmpty();
        assertThatThrownBy(
                        () ->
                                extractor.extractFiles(
                                        options,
                                        clients,
                                        table,
                                        fileIO,
                                        id,
                                        RowType.of(),
                                        "default",
                                        null,
                                        true))
                .isSameAs(extractor.failure);
        assertThat(clients.isBorrowed()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void legacyTableExtractorPreservesFileSelection(boolean recursive) throws Exception {
        LegacyTableExtractor extractor = new LegacyTableExtractor();
        Table table = unpartitionedOrcTable();
        FileIO fileIO = mock(FileIO.class);
        when(fileIO.listStatus(new Path(table.getSd().getLocation())))
                .thenReturn(new FileStatus[0]);

        assertThat(
                        extractor.extractFiles(
                                Collections.emptyMap(),
                                clients,
                                table,
                                fileIO,
                                Identifier.create("db", "tbl"),
                                RowType.of(),
                                "default",
                                null,
                                recursive))
                .isEmpty();
        assertThat(extractor.recursive).isEqualTo(recursive);
        assertThat(clients.isBorrowed()).isFalse();
    }

    private static Table unpartitionedOrcTable() {
        StorageDescriptor sd = new StorageDescriptor();
        sd.setSerdeInfo(new SerDeInfo("orc", "OrcSerde", Collections.emptyMap()));
        sd.setLocation("file:///warehouse/tbl");
        Table table = new Table();
        table.setSd(sd);
        table.setPartitionKeys(Collections.emptyList());
        table.setParameters(Collections.emptyMap());
        return table;
    }

    private class LegacyTableExtractor extends HiveTableCloneExtractor {

        private Boolean recursive;

        @Override
        public List<HivePartitionFiles> extractFiles(
                Map<String, String> catalogOptions,
                IMetaStoreClient client,
                Table table,
                FileIO fileIO,
                Identifier identifier,
                RowType partitionRowType,
                String defaultPartitionName,
                PartitionPredicate predicate,
                boolean recursive) {
            assertThat(clients.isBorrowed()).isTrue();
            assertThat(client).isSameAs(mockClient);
            this.recursive = recursive;
            return Collections.emptyList();
        }
    }

    // Implements only the original IMetaStoreClient signatures.
    private class LegacyExtractor implements HiveCloneExtractor {

        private final IOException failure = new IOException("Failed to list files recursively");

        @Override
        public boolean matches(Table table) {
            return true;
        }

        @Override
        public List<FieldSchema> extractSchema(
                IMetaStoreClient client, Table hiveTable, String database, String table)
                throws Exception {
            assertThat(clients.isBorrowed()).isTrue();
            return client.getSchema(database, table);
        }

        @Override
        public List<HivePartitionFiles> extractFiles(
                Map<String, String> catalogOptions,
                IMetaStoreClient client,
                Table table,
                FileIO fileIO,
                Identifier identifier,
                RowType partitionRowType,
                String defaultPartitionName,
                PartitionPredicate predicate) {
            assertThat(clients.isBorrowed()).isTrue();
            assertThat(client).isSameAs(mockClient);
            return Collections.emptyList();
        }

        @Override
        public List<HivePartitionFiles> extractFiles(
                Map<String, String> catalogOptions,
                IMetaStoreClient client,
                Table table,
                FileIO fileIO,
                Identifier identifier,
                RowType partitionRowType,
                String defaultPartitionName,
                PartitionPredicate predicate,
                boolean recursive)
                throws Exception {
            if (recursive) {
                assertThat(clients.isBorrowed()).isTrue();
                throw failure;
            }
            return HiveCloneExtractor.super.extractFiles(
                    catalogOptions,
                    client,
                    table,
                    fileIO,
                    identifier,
                    partitionRowType,
                    defaultPartitionName,
                    predicate,
                    false);
        }

        @Override
        public List<String> extractPartitionKeys(Table table) {
            return Collections.emptyList();
        }

        @Override
        public Map<String, String> extractOptions(Table table) {
            return Collections.emptyMap();
        }

        @Override
        public boolean supportCloneSplits(String format) {
            return false;
        }
    }
}
