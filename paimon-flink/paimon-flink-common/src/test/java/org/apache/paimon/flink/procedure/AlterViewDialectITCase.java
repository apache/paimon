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

package org.apache.paimon.flink.procedure;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkCatalog;
import org.apache.paimon.flink.RESTCatalogITCaseBase;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;
import org.apache.paimon.view.ViewImpl;

import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** IT Case for {@link AlterViewDialectProcedure}. */
public class AlterViewDialectITCase extends RESTCatalogITCaseBase {

    @Test
    public void testAlterViewDialect() {

        sql(
                String.format(
                        "INSERT INTO %s.%s VALUES ('1', 11), ('2', 22)",
                        DATABASE_NAME, TABLE_NAME));
        String viewName = "view_test";
        String query =
                String.format("SELECT * FROM `%s`.`%s` WHERE `b` > 1", DATABASE_NAME, TABLE_NAME);
        sql(String.format("CREATE VIEW %s.%s AS %s", DATABASE_NAME, viewName, query));
        String newQuery =
                String.format("SELECT * FROM `%s`.`%s` WHERE `b` > 2", DATABASE_NAME, TABLE_NAME);

        List<Row> result =
                sql(
                        String.format(
                                "CALL sys.alter_view_dialect('%s.%s', 'update', '%s', '%s')",
                                DATABASE_NAME, viewName, FlinkCatalog.DIALECT, newQuery));
        assertThat(result.toString()).contains("Success");
        result = sql(String.format("SHOW CREATE VIEW %s.%s", DATABASE_NAME, viewName));
        assertThat(result.toString()).contains(newQuery);

        result =
                sql(
                        String.format(
                                "CALL sys.alter_view_dialect('%s.%s', 'drop', '%s')",
                                DATABASE_NAME, viewName, FlinkCatalog.DIALECT));
        assertThat(result.toString()).contains("Success");

        result =
                sql(
                        String.format(
                                "CALL sys.alter_view_dialect('%s.%s', 'add', '%s', '%s')",
                                DATABASE_NAME, viewName, FlinkCatalog.DIALECT, query));
        assertThat(result.toString()).contains("Success");
        result = sql(String.format("SHOW CREATE VIEW %s.%s", DATABASE_NAME, viewName));
        assertThat(result.toString()).contains(query);

        sql(
                String.format(
                        "CALL sys.alter_view_dialect(`view` => '%s.%s', `action` => 'update', `query` => '%s')",
                        DATABASE_NAME, viewName, newQuery));
        result = sql(String.format("SHOW CREATE VIEW %s.%s", DATABASE_NAME, viewName));
        assertThat(result.toString()).contains(newQuery);
        sql(
                String.format(
                        "CALL sys.alter_view_dialect(`view` => '%s.%s', `action` => 'drop')",
                        DATABASE_NAME, viewName));
        result = sql(String.format("SHOW CREATE VIEW %s.%s", DATABASE_NAME, viewName));
        assertThat(result.toString()).contains("`b` > 1");
        sql(
                String.format(
                        "CALL sys.alter_view_dialect(`view` => '%s.%s', `action` => 'add', `query` => '%s')",
                        DATABASE_NAME, viewName, query));
        result = sql(String.format("SHOW CREATE VIEW %s.%s", DATABASE_NAME, viewName));
        assertThat(result.toString()).contains(query);
    }

    @Test
    public void testAlterSparkDialectRemovesReferredCatalogs() throws Exception {
        Catalog catalog = flinkCatalog().catalog();
        Identifier identifier = Identifier.create(DATABASE_NAME, "spark_view");
        String query = String.format("SELECT * FROM %s", TABLE_NAME);
        Map<String, String> options = new HashMap<>();
        options.put("spark.view.resolve-in-view-namespace", "true");
        options.put("spark.view.referred-catalogs", "[]");
        catalog.createView(
                identifier,
                new ViewImpl(
                        identifier,
                        Collections.singletonList(new DataField(0, "a", DataTypes.STRING())),
                        query,
                        Collections.singletonMap("spark", query),
                        null,
                        options),
                false);

        // A Flink dialect leaves the Spark record as it is.
        sql(
                String.format(
                        "CALL sys.alter_view_dialect('%s.spark_view', 'add', '%s', '%s')",
                        DATABASE_NAME, FlinkCatalog.DIALECT, query));
        assertThat(catalog.getView(identifier).options())
                .containsEntry("spark.view.referred-catalogs", "[]");

        sql(
                String.format(
                        "CALL sys.alter_view_dialect('%s.spark_view', 'update', 'spark', '%s')",
                        DATABASE_NAME, query));
        assertThat(catalog.getView(identifier).options())
                .containsEntry("spark.view.referred-catalogs", "[]")
                .doesNotContainKey("spark.view.default-referred-catalogs");

        // A new Spark query drops it, as this procedure cannot parse Spark SQL, and keeps that
        // of the default query apart.
        sql(
                String.format(
                        "CALL sys.alter_view_dialect('%s.spark_view', 'update', 'spark', '%s')",
                        DATABASE_NAME, query + " WHERE a IS NOT NULL"));
        assertThat(catalog.getView(identifier).options())
                .doesNotContainKey("spark.view.referred-catalogs")
                .containsEntry("spark.view.default-referred-catalogs", "[]")
                .containsEntry("spark.view.resolve-in-view-namespace", "true");

        // Updating back to the default SQL restores its recorded catalog binding.
        sql(
                String.format(
                        "CALL sys.alter_view_dialect('%s.spark_view', 'update', 'spark', '%s')",
                        DATABASE_NAME, query));
        assertThat(catalog.getView(identifier).options())
                .containsEntry("spark.view.referred-catalogs", "[]")
                .doesNotContainKey("spark.view.default-referred-catalogs");
        sql(
                String.format(
                        "CALL sys.alter_view_dialect('%s.spark_view', 'update', 'spark', '%s')",
                        DATABASE_NAME, query + " WHERE a IS NOT NULL"));

        // Dropping the Spark query brings back the record of the default query.
        sql(
                String.format(
                        "CALL sys.alter_view_dialect('%s.spark_view', 'drop', 'spark')",
                        DATABASE_NAME));
        assertThat(catalog.getView(identifier).options())
                .containsEntry("spark.view.referred-catalogs", "[]")
                .doesNotContainKey("spark.view.default-referred-catalogs");
    }

    @Test
    public void testUpdateSparkDialectWithoutDefaultQuery() throws Exception {
        Catalog catalog = flinkCatalog().catalog();
        Identifier identifier = Identifier.create(DATABASE_NAME, "spark_view_without_default");
        catalog.createView(
                identifier,
                new ViewImpl(
                        identifier,
                        Collections.singletonList(new DataField(0, "a", DataTypes.STRING())),
                        null,
                        Collections.singletonMap("spark", "SELECT 'a' AS a"),
                        null,
                        Collections.emptyMap()),
                false);

        AlterViewDialectProcedure procedure = new AlterViewDialectProcedure();
        procedure.withCatalog(catalog);
        String query = "SELECT 'b' AS a";
        assertThat(procedure.call(null, identifier.getFullName(), "update", "spark", query))
                .containsExactly("Success");
        View updated = catalog.getView(identifier);
        assertThat(updated.query()).isNull();
        assertThat(updated.query("spark")).isEqualTo(query);
    }

    @Test
    public void testConcurrentSparkDialectUpdatesKeepTheDefaultBinding() throws Exception {
        Catalog catalog = flinkCatalog().catalog();
        Identifier identifier = Identifier.create(DATABASE_NAME, "concurrent_spark_view");
        String original = "SELECT * FROM sales.orders";
        String replacement = original + " WHERE a IS NOT NULL";
        Map<String, String> options = new HashMap<>();
        options.put("spark.view.resolve-in-view-namespace", "true");
        options.put("spark.view.referred-catalogs", "[]");
        options.put("spark.view.file-relations", "[]");
        catalog.createView(
                identifier,
                new ViewImpl(
                        identifier,
                        Collections.singletonList(new DataField(0, "a", DataTypes.STRING())),
                        original,
                        Collections.singletonMap("spark", original),
                        null,
                        options),
                false);

        AlterViewDialectProcedure competing = new AlterViewDialectProcedure();
        competing.withCatalog(catalog);
        Catalog interleaved =
                new DelegateCatalog(catalog) {
                    private boolean firstUpdate = true;

                    @Override
                    public CatalogLoader catalogLoader() {
                        return catalog.catalogLoader();
                    }

                    @Override
                    public void alterView(
                            Identifier view, List<ViewChange> changes, boolean ignoreIfNotExists)
                            throws Catalog.ViewNotExistException,
                                    Catalog.DialectAlreadyExistException,
                                    Catalog.DialectNotExistException {
                        if (firstUpdate) {
                            firstUpdate = false;
                            assertThat(
                                            competing.call(
                                                    null,
                                                    identifier.getFullName(),
                                                    "update",
                                                    "spark",
                                                    replacement))
                                    .containsExactly("Success");
                        }
                        super.alterView(view, changes, ignoreIfNotExists);
                    }
                };

        AlterViewDialectProcedure procedure = new AlterViewDialectProcedure();
        procedure.withCatalog(interleaved);
        assertThat(procedure.call(null, identifier.getFullName(), "update", "spark", original))
                .containsExactly("Success");
        View updated = catalog.getView(identifier);
        assertThat(updated.query("spark")).isEqualTo(original);
        assertThat(updated.options())
                .containsEntry("spark.view.referred-catalogs", "[]")
                .containsEntry("spark.view.file-relations", "[]")
                .doesNotContainKeys(
                        "spark.view.default-referred-catalogs",
                        "spark.view.default-file-relations");
    }
}
