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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the sparse-update merge engine through Flink SQL inserts. */
@EnabledIf("supportsTargetColumns")
class SparseUpdateITCase extends CatalogITCaseBase {

    static boolean supportsTargetColumns() {
        return isFlinkVersionGreaterThanOrEqualTo("1.18");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, -1})
    void testSparseInsertWithDefaults(int bucket) throws Exception {
        createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("message", DataTypes.STRING(), null, "unknown")
                        .column("extra", DataTypes.INT(), null, "7")
                        .primaryKey("id")
                        .option("bucket", String.valueOf(bucket))
                        .option("merge-engine", "sparse-update")
                        .build());

        tEnv.executeSql("INSERT INTO T VALUES (1, 41, 'original', 19)").await();
        tEnv.executeSql("INSERT INTO T (amount, id) VALUES (100, 1), (200, 2)").await();

        assertThat(sql("SELECT * FROM T"))
                .containsExactlyInAnyOrder(
                        Row.of(1, 100, "original", 19), Row.of(2, 200, "unknown", 7));

        tEnv.executeSql(
                        "INSERT INTO T (id, message) VALUES (1, CAST(NULL AS STRING)), (3, CAST(NULL AS STRING))")
                .await();
        tEnv.executeSql("INSERT INTO T (id, amount) SELECT 1, 101").await();

        assertThat(sql("SELECT * FROM T"))
                .containsExactlyInAnyOrder(
                        Row.of(1, 101, null, 19),
                        Row.of(2, 200, "unknown", 7),
                        Row.of(3, null, null, 7));
    }

    @Test
    void testSparseInsertWithStaticPartition() throws Exception {
        createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT(), null, "7")
                        .column("message", DataTypes.STRING())
                        .column("p", DataTypes.STRING())
                        .primaryKey("id", "p")
                        .partitionKeys("p")
                        .option("bucket", "1")
                        .option("merge-engine", "sparse-update")
                        .build());

        tEnv.executeSql("INSERT INTO T VALUES (1, 10, 'before', 'uk'), (1, 20, 'before', 'us')")
                .await();
        sEnv.executeSql(
                        "INSERT INTO T PARTITION (p = 'uk') (message, id) VALUES ('after', 1), ('new', 2)")
                .await();

        assertThat(sql("SELECT id, amount, message, p FROM T"))
                .containsExactlyInAnyOrder(
                        Row.of(1, 10, "after", "uk"),
                        Row.of(1, 20, "before", "us"),
                        Row.of(2, 7, "new", "uk"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDeleteChangelogRequiresIgnoreDelete(boolean ignoreDelete) throws Exception {
        createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "sparse-update")
                        .option("ignore-delete", Boolean.toString(ignoreDelete))
                        .build());
        String dataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(Row.of(1, 10), Row.ofKind(RowKind.DELETE, 1, 10)));
        sEnv.executeSql(
                String.format(
                        "CREATE TEMPORARY TABLE input (id INT PRIMARY KEY NOT ENFORCED, amount INT)"
                                + " WITH ('connector' = 'values', 'bounded' = 'true',"
                                + " 'data-id' = '%s', 'changelog-mode' = 'I,D')",
                        dataId));
        String insert = "INSERT INTO T (id, amount) SELECT id, amount FROM input";
        if (ignoreDelete) {
            sEnv.executeSql(insert).await();
            assertThat(sql("SELECT * FROM T")).containsExactly(Row.of(1, 10));
        } else {
            assertThatThrownBy(() -> sEnv.explainSql(insert)).hasMessageContaining("delete");
        }
    }

    @Test
    void testAutomaticLookupCacheReadsMergedRows() throws Exception {
        createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("extra", DataTypes.INT(), null, "7")
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "sparse-update")
                        .option("changelog-producer", "lookup")
                        .build());
        tEnv.executeSql("INSERT INTO T VALUES (1, 10, 99)").await();
        tEnv.executeSql("INSERT INTO T (id, amount) VALUES (1, 11)").await();
        String dataId = TestValuesTableFactory.registerData(Collections.singletonList(Row.of(1)));
        sEnv.executeSql(
                String.format(
                        "CREATE TEMPORARY TABLE input (id INT, ts AS PROCTIME())"
                                + " WITH ('connector' = 'values', 'bounded' = 'true', 'data-id' = '%s')",
                        dataId));
        try (CloseableIterator<Row> rows =
                sEnv.executeSql(
                                "SELECT T.amount, T.extra FROM input JOIN T"
                                        + " FOR SYSTEM_TIME AS OF input.ts ON input.id = T.id")
                        .collect()) {
            assertThat(rows).toIterable().containsExactly(Row.of(11, 99));
        }
    }

    private void createTable(Schema schema) throws Exception {
        flinkCatalog()
                .catalog()
                .createTable(Identifier.create(tEnv.getCurrentDatabase(), "T"), schema, false);
    }
}
