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

package org.apache.paimon.flink;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.flink.utils.MaterializedTableUtils;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaChange;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshStatus;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableChange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

import static org.apache.paimon.CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_ORIGINAL_QUERY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that {@link FlinkCatalog} stores and loads a materialized table on the Flink version of
 * this module. The catalog is compiled against a newer Flink version and reaches the classes that
 * changed since then through MaterializedTableUtils, which this module replaces with its own copy.
 */
public class FlinkCatalogMaterializedTableTest {

    private static final String DEFINITION_QUERY = "SELECT id FROM T";
    private static final ObjectPath TABLE_PATH = new ObjectPath("db1", "mt");

    @TempDir Path warehouse;

    @ParameterizedTest
    @EnumSource(IntervalFreshness.TimeUnit.class)
    void testCreateAndGetMaterializedTable(IntervalFreshness.TimeUnit timeUnit) throws Exception {
        Catalog catalog = createCatalog();
        ResolvedSchema schema = ResolvedSchema.of(Column.physical("id", DataTypes.INT()));
        IntervalFreshness freshness = IntervalFreshness.of("5", timeUnit);
        catalog.createTable(TABLE_PATH, materializedTable(schema, freshness), false);

        CatalogMaterializedTable actual = (CatalogMaterializedTable) catalog.getTable(TABLE_PATH);
        assertThat(actual.getDefinitionQuery()).isEqualTo(DEFINITION_QUERY);
        assertThat(actual.getDefinitionFreshness()).isEqualTo(freshness);
    }

    @Test
    void testOriginalQueryAndCreateOrAlterAreNotSupported() {
        // The original query of a materialized table and CREATE OR ALTER MATERIALIZED TABLE exist
        // since Flink 2.3. The MaterializedTableUtils of this module says so, and FlinkCatalog then
        // handles a materialized table as it did before.
        assertThat(MaterializedTableUtils.supportsCreateOrAlter()).isFalse();
        TableChange queryChange = TableChange.modifyDefinitionQuery(DEFINITION_QUERY);
        assertThat(MaterializedTableUtils.originalQuery(queryChange)).isNull();
        assertThat(MaterializedTableUtils.definitionQuery(queryChange)).isNull();

        // a table that was created through Flink 2.3 has an original query stored, which this
        // Flink version does not use
        CatalogMaterializedTable table =
                MaterializedTableUtils.definitionQuery(
                                CatalogMaterializedTable.newBuilder(), DEFINITION_QUERY, "SELECT 1")
                        .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                        .freshness(IntervalFreshness.ofMinute("5"))
                        .logicalRefreshMode(CatalogMaterializedTable.LogicalRefreshMode.AUTOMATIC)
                        .refreshMode(CatalogMaterializedTable.RefreshMode.CONTINUOUS)
                        .refreshStatus(CatalogMaterializedTable.RefreshStatus.INITIALIZING)
                        .build();
        assertThat(table.getDefinitionQuery()).isEqualTo(DEFINITION_QUERY);
        assertThat(MaterializedTableUtils.originalQuery(table)).isNull();
    }

    @Test
    void testAlterMaterializedTable() throws Exception {
        Catalog catalog = createCatalog();
        ResolvedSchema schema = ResolvedSchema.of(Column.physical("id", DataTypes.INT()));
        ResolvedCatalogMaterializedTable table =
                materializedTable(schema, IntervalFreshness.ofMinute("5"));
        catalog.createTable(TABLE_PATH, table, false);

        // this Flink version has one query, so no original query is stored
        assertThat(storedOptions(catalog))
                .doesNotContainKey(MATERIALIZED_TABLE_ORIGINAL_QUERY.key());

        // CREATE OR ALTER MATERIALIZED TABLE exists since Flink 2.3. What FlinkCatalog does for
        // it there, it does not do on this Flink version: an option is set, a reset removes it,
        // and a query change is not supported.
        alterTable(catalog, table, TableChange.set("k", "v"));
        assertThat(storedOptions(catalog)).containsEntry("k", "v");
        alterTable(catalog, table, TableChange.reset("k"));
        assertThat(storedOptions(catalog)).doesNotContainKey("k");
        TableChange queryChange = TableChange.modifyDefinitionQuery(DEFINITION_QUERY);
        assertThatThrownBy(() -> alterTable(catalog, table, queryChange))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change is not supported: " + queryChange.getClass());

        // Flink 2.3 suspends the table and stores another query, with its original query. The
        // original query is no option of the table for this Flink version.
        alterTable(
                catalog,
                table,
                TableChange.modifyRefreshStatus(RefreshStatus.SUSPENDED),
                TableChange.modifyRefreshHandler("job with savepoint", new byte[] {1}));
        ResolvedCatalogMaterializedTable suspended =
                new ResolvedCatalogMaterializedTable(
                        (CatalogMaterializedTable) catalog.getTable(TABLE_PATH),
                        schema,
                        CatalogMaterializedTable.RefreshMode.CONTINUOUS,
                        IntervalFreshness.ofMinute("5"));
        ((FlinkCatalog) catalog)
                .catalog()
                .alterTable(
                        FlinkCatalog.toIdentifier(TABLE_PATH),
                        Arrays.asList(
                                SchemaChange.setOption(
                                        MATERIALIZED_TABLE_DEFINITION_QUERY.key(), "SELECT 1"),
                                SchemaChange.setOption(
                                        MATERIALIZED_TABLE_ORIGINAL_QUERY.key(), "SELECT 1")),
                        false);
        assertThat(catalog.getTable(TABLE_PATH).getOptions())
                .doesNotContainKey(MATERIALIZED_TABLE_ORIGINAL_QUERY.key());

        // a call without changes does not put the queries of the suspended table back
        Map<String, String> storedOptions = storedOptions(catalog);
        alterTable(catalog, suspended);
        assertThat(storedOptions(catalog)).isEqualTo(storedOptions);
    }

    private Catalog createCatalog() throws Exception {
        Options options = new Options();
        options.setString("warehouse", warehouse.toString());
        Catalog catalog =
                FlinkCatalogFactory.createCatalog(
                        "test-catalog",
                        CatalogContext.create(options),
                        FlinkCatalogMaterializedTableTest.class.getClassLoader());
        catalog.createDatabase(TABLE_PATH.getDatabaseName(), null, false);
        return catalog;
    }

    private static ResolvedCatalogMaterializedTable materializedTable(
            ResolvedSchema schema, IntervalFreshness freshness) {
        CatalogMaterializedTable table =
                CatalogMaterializedTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                        .comment("")
                        .partitionKeys(Collections.emptyList())
                        .options(Collections.emptyMap())
                        .definitionQuery(DEFINITION_QUERY)
                        .freshness(freshness)
                        .logicalRefreshMode(CatalogMaterializedTable.LogicalRefreshMode.AUTOMATIC)
                        .refreshMode(CatalogMaterializedTable.RefreshMode.CONTINUOUS)
                        .refreshStatus(RefreshStatus.INITIALIZING)
                        .build();
        return new ResolvedCatalogMaterializedTable(
                table, schema, CatalogMaterializedTable.RefreshMode.CONTINUOUS, freshness);
    }

    private static void alterTable(
            Catalog catalog, ResolvedCatalogMaterializedTable newTable, TableChange... changes)
            throws Exception {
        catalog.alterTable(TABLE_PATH, newTable, Arrays.asList(changes), false);
    }

    private static Map<String, String> storedOptions(Catalog catalog) throws Exception {
        return ((FlinkCatalog) catalog)
                .catalog()
                .getTable(FlinkCatalog.toIdentifier(TABLE_PATH))
                .options();
    }
}
