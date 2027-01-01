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

package org.apache.paimon.hive.migrate;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.hive.pool.TestingHiveClientPool;
import org.apache.paimon.migrate.Migrator;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

import static org.apache.hadoop.hive.conf.HiveConf.ConfVars.METASTORECONNECTURLKEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** Tests for {@link HiveMigrator}. */
class HiveMigratorTest {

    private static final String DATABASE = "test_db";
    private static final String TABLE = "partitioned_tbl";

    @TempDir Path tempDir;

    @Test
    void migrateListsPartitionsWithoutLimit() throws Exception {
        String warehouse = tempDir.resolve("warehouse").toUri().toString();
        HiveConf hiveConf = new HiveConf();
        hiveConf.setVar(
                METASTORECONNECTURLKEY, "jdbc:derby:memory:" + UUID.randomUUID() + ";create=true");
        Options catalogOptions = new Options();
        catalogOptions.set(CatalogOptions.SYNC_ALL_PROPERTIES.key(), "false");
        FileIO fileIO = LocalFileIO.create();
        try (HiveCatalog catalog =
                new HiveCatalog(
                        fileIO,
                        hiveConf,
                        "org.apache.hadoop.hive.metastore.HiveMetaStoreClient",
                        CatalogContext.create(catalogOptions, hiveConf),
                        warehouse)) {
            catalog.createDatabase(DATABASE, false);
            IMetaStoreClient client = catalog.getHmsClient();
            createHivePartitionedTable(client, 3);

            HiveCatalog spyCatalog = spy(catalog);
            IMetaStoreClient spyClient = spy(client);
            doReturn(new TestingHiveClientPool(spyClient)).when(spyCatalog).clients();

            List<Migrator> migrators =
                    HiveMigrator.databaseMigrators(spyCatalog, DATABASE, new HashMap<>(), 1);
            assertThat(migrators).hasSize(1);
            migrators.get(0).executeMigrate();

            // a max_parts of Short.MAX_VALUE would silently drop partitions beyond 32767
            verify(spyClient).listPartitions(eq(DATABASE), eq(TABLE), eq((short) -1));
            verify(spyClient, never()).listPartitions(eq(DATABASE), eq(TABLE), eq(Short.MAX_VALUE));
            assertThat(client.tableExists(DATABASE, TABLE)).isFalse();
            assertThat(catalog.getTable(Identifier.create(DATABASE, TABLE + "_paimon_")))
                    .isNotNull();
        }
    }

    private void createHivePartitionedTable(IMetaStoreClient client, int numPartitions)
            throws Exception {
        Path tableDir = tempDir.resolve("hive").resolve(TABLE);
        Files.createDirectories(tableDir);

        Table table = new Table();
        table.setDbName(DATABASE);
        table.setTableName(TABLE);
        table.setTableType("EXTERNAL_TABLE");
        table.setParameters(new HashMap<>(Collections.singletonMap("EXTERNAL", "TRUE")));
        table.setPartitionKeys(Collections.singletonList(new FieldSchema("dt", "string", null)));
        table.setSd(storageDescriptor(tableDir));
        client.createTable(table);

        for (int i = 0; i < numPartitions; i++) {
            Path partitionDir = tableDir.resolve("dt=" + i);
            Files.createDirectories(partitionDir);
            Partition partition = new Partition();
            partition.setDbName(DATABASE);
            partition.setTableName(TABLE);
            partition.setValues(Collections.singletonList(String.valueOf(i)));
            partition.setSd(storageDescriptor(partitionDir));
            partition.setParameters(new HashMap<>());
            client.add_partition(partition);
        }
        List<Partition> created = client.listPartitions(DATABASE, TABLE, (short) -1);
        assertThat(created).hasSize(numPartitions);
    }

    private static StorageDescriptor storageDescriptor(Path location) {
        StorageDescriptor sd = new StorageDescriptor();
        sd.setCols(Arrays.asList(new FieldSchema("id", "int", null)));
        sd.setLocation(location.toUri().toString());
        sd.setInputFormat("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat");
        sd.setOutputFormat("org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat");
        sd.setSerdeInfo(
                new SerDeInfo("orc", "org.apache.hadoop.hive.ql.io.orc.OrcSerde", new HashMap<>()));
        return sd;
    }
}
