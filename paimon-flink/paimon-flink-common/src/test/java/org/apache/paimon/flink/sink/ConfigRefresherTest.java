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

package org.apache.paimon.flink.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.memory.HeapMemorySegmentPool;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.io.disk.iomanager.IOManagerAsync;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.flink.sink.ConfigRefresher.configGroups;
import static org.apache.paimon.options.CatalogOptions.CACHE_ENABLED;
import static org.apache.paimon.options.CatalogOptions.WAREHOUSE;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link ConfigRefresher}. */
public class ConfigRefresherTest {
    @TempDir public java.nio.file.Path tempDir;

    Catalog catalog;

    @BeforeEach
    public void before() throws Exception {
        Options options = new Options();
        options.set(WAREHOUSE, tempDir.toString());
        options.set(CACHE_ENABLED, false);
        CatalogContext context = CatalogContext.create(options);
        catalog = CatalogFactory.createCatalog(context);
        catalog.createDatabase("default", true);
    }

    @Test
    public void testDoRefresh() throws Exception {
        String detectGroups = "external-paths";
        Map<String, String> options = new HashMap<>();
        options.put(FlinkConnectorOptions.SINK_WRITER_REFRESH_DETECTORS.key(), detectGroups);
        createTable(options);

        FileStoreTable table1 = getTable();

        table1.schemaManager()
                .commitChanges(
                        SchemaChange.setOption(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), "external-path1"),
                        SchemaChange.setOption(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(),
                                "round-robin"));
        FileStoreTable table2 = getTable();

        Map<String, String> refreshedOptions = new HashMap<>();
        Set<String> groups = Arrays.stream(detectGroups.split(",")).collect(Collectors.toSet());
        ConfigRefresher configRefresher =
                ConfigRefresher.create(
                        true, table1, new TestWriteRefresher(groups, refreshedOptions));
        configRefresher.tryRefresh();
        assertThat(refreshedOptions).isEqualTo(configGroups(groups, table2.coreOptions()));
        configRefresher.tryRefresh();
    }

    @Test
    public void testSparseWriterKeepsProjectionOnRefresh() throws Exception {
        Identifier identifier = Identifier.create("default", "T");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT(), null, "7")
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "sparse-update")
                        .option(
                                FlinkConnectorOptions.SINK_WRITER_REFRESH_DETECTORS.key(),
                                "external-paths")
                        .build(),
                false);
        FileStoreTable table = getTable();
        CoreOptions options = table.coreOptions();
        MemoryPoolFactory memory =
                new MemoryPoolFactory(
                        new HeapMemorySegmentPool(options.writeBufferSize(), options.pageSize()));
        try (IOManager ioManager = new IOManagerAsync()) {
            StoreSinkWriteImpl write =
                    new StoreSinkWriteImpl(
                            table,
                            "test",
                            new NoopStoreSinkWriteState(0),
                            ioManager,
                            false,
                            false,
                            true,
                            memory,
                            null);
            try {
                write.setSparseUpdateColumns(table.rowType(), new int[] {0, 1});
                assertThat(write.write(GenericRow.of(1, 10, null))).isNotNull();

                catalog.alterTable(
                        identifier,
                        Collections.singletonList(
                                SchemaChange.setOption(
                                        CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                        tempDir.resolve("external").toUri().toString())),
                        false);
                ConfigRefresher.create(true, table, write::replace).tryRefresh();

                assertThat(write.write(GenericRow.of(1, 11, null))).isNotNull();
            } finally {
                write.close();
            }
        }
    }

    @Test
    public void testRefreshWithNullConfigGroups() throws Exception {
        // Create table without SINK_WRITER_REFRESH_DETECTORS option
        Map<String, String> options = new HashMap<>();
        createTable(options);
        FileStoreTable table1 = getTable();
        ConfigRefresher configRefresher =
                ConfigRefresher.create(true, table1, new TestWriteRefresher(null, null));
        assertThat(configRefresher).isNull();
    }

    @Test
    public void testRefreshWithEmptyConfigGroups() throws Exception {
        // Create table with empty SINK_WRITER_REFRESH_DETECTORS option
        Map<String, String> options = new HashMap<>();
        options.put(FlinkConnectorOptions.SINK_WRITER_REFRESH_DETECTORS.key(), "");
        createTable(options);
        FileStoreTable table1 = getTable();
        ConfigRefresher configRefresher =
                ConfigRefresher.create(true, table1, new TestWriteRefresher(null, null));
        assertThat(configRefresher).isNull();
    }

    @Test
    public void testRefreshWithCommaOnlyConfigGroups() throws Exception {
        // Create table with comma-only SINK_WRITER_REFRESH_DETECTORS option
        Map<String, String> options = new HashMap<>();
        options.put(FlinkConnectorOptions.SINK_WRITER_REFRESH_DETECTORS.key(), ",,,");
        createTable(options);

        FileStoreTable table1 = getTable();

        Set<String> emptyGroups =
                Arrays.stream(",,,".split(","))
                        .filter(s -> !s.trim().isEmpty())
                        .collect(Collectors.toSet());

        ConfigRefresher configRefresher =
                ConfigRefresher.create(true, table1, new TestWriteRefresher(emptyGroups, null));
        assertThat(configRefresher).isNull();
    }

    @Test
    public void testNoRefreshWhenNoSchemaChange() throws Exception {
        String detectGroups = "external-paths";
        Map<String, String> options = new HashMap<>();
        options.put(FlinkConnectorOptions.SINK_WRITER_REFRESH_DETECTORS.key(), detectGroups);
        createTable(options);

        FileStoreTable table1 = getTable();

        Map<String, String> refreshedOptions = new HashMap<>();
        refreshedOptions.put("initial", "value");

        Set<String> groups = Arrays.stream(detectGroups.split(",")).collect(Collectors.toSet());
        ConfigRefresher configRefresher =
                ConfigRefresher.create(
                        true, table1, new TestWriteRefresher(groups, refreshedOptions));

        // No schema changes made, should not refresh
        configRefresher.tryRefresh();

        // Options should remain unchanged
        assertThat(refreshedOptions).containsEntry("initial", "value");
        assertThat(refreshedOptions).hasSize(1);
    }

    @Test
    public void testNoRefreshWhenConfigGroupsNotChanged() throws Exception {
        String detectGroups = "external-paths";
        Map<String, String> options = new HashMap<>();
        options.put(FlinkConnectorOptions.SINK_WRITER_REFRESH_DETECTORS.key(), detectGroups);
        // Set initial external paths option
        options.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), "external-path1");
        createTable(options);

        FileStoreTable table1 = getTable();

        // Make schema changes but keep the same external paths value
        table1.schemaManager()
                .commitChanges(
                        SchemaChange.setOption(
                                CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), "external-path1"),
                        SchemaChange.setOption(
                                CoreOptions.DATA_FILE_PREFIX.key(),
                                "data1")); // Change different option

        Map<String, String> refreshedOptions = new HashMap<>();
        refreshedOptions.put("initial", "value");

        Set<String> groups = Arrays.stream(detectGroups.split(",")).collect(Collectors.toSet());
        ConfigRefresher configRefresher =
                ConfigRefresher.create(
                        true, table1, new TestWriteRefresher(groups, refreshedOptions));

        // Should not refresh when monitored config groups haven't changed
        configRefresher.tryRefresh();

        // Options should remain unchanged
        assertThat(refreshedOptions).containsEntry("initial", "value");
        assertThat(refreshedOptions).hasSize(1);
    }

    private void createTable(Map<String, String> options) throws Exception {
        catalog.createTable(
                Identifier.create("default", "T"),
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .options(options)
                        .build(),
                false);
    }

    private FileStoreTable getTable() throws Exception {
        return (FileStoreTable) catalog.getTable(Identifier.create("default", "T"));
    }

    /** Test implementation of {@link WriteRefresher} for testing purposes. */
    protected static class TestWriteRefresher implements WriteRefresher {

        private final Set<String> groups;
        private final Map<String, String> options;
        private final List<DataField> dataFields;

        TestWriteRefresher(Set<String> groups, Map<String, String> options) {
            this(groups, options, null);
        }

        TestWriteRefresher(
                Set<String> groups, Map<String, String> options, List<DataField> fields) {
            this.groups = groups;
            this.options = options;
            this.dataFields = fields;
        }

        @Override
        public void refresh(FileStoreTable table) {
            options.clear();
            if (groups != null) {
                options.putAll(configGroups(groups, table.coreOptions()));
            }
            if (dataFields != null) {
                dataFields.clear();
                dataFields.addAll(table.schema().fields());
            }
        }
    }
}
