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

package org.apache.paimon.flink.action.cdc.mysql;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.action.cdc.TableNameConverter;
import org.apache.paimon.flink.action.cdc.schema.JdbcTableInfo;
import org.apache.paimon.flink.action.cdc.schema.ShardsMergedJdbcTableInfo;
import org.apache.paimon.flink.action.cdc.schema.UnmergedJdbcTableInfo;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for resolving the Paimon table of a source group at startup. */
class MySqlSyncDatabaseActionTest {

    @Test
    void testTargetIsResolvedFromTheSourceIdentifier() {
        Map<String, String> dbPrefix = Collections.singletonMap("startup_routing", "eu_");
        TableNameConverter converter =
                new TableNameConverter(
                        true,
                        true,
                        dbPrefix,
                        Collections.emptyMap(),
                        "",
                        "",
                        Collections.emptyMap());

        Identifier source = Identifier.create("startup_routing", "orders");

        assertThat(
                        MySqlSyncDatabaseAction.targetIdentifier(
                                "sink_db", Collections.singletonList(source), converter))
                .isEqualTo(Identifier.create("sink_db", "eu_orders"));
    }

    @Test
    void testShardsResolvingToDifferentTargetsAreRejected() {
        // Only one of the two source databases is prefixed, so the shards do not share a target.
        TableNameConverter converter =
                new TableNameConverter(
                        true,
                        true,
                        Collections.singletonMap("db1", "eu_"),
                        Collections.emptyMap(),
                        "",
                        "",
                        Collections.emptyMap());
        List<Identifier> sources =
                Arrays.asList(
                        Identifier.create("db1", "orders"), Identifier.create("db2", "orders"));

        assertThatThrownBy(
                        () ->
                                MySqlSyncDatabaseAction.targetIdentifier(
                                        "sink_db", sources, converter))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("different target tables");
    }

    @Test
    void testLegacyResolutionIsKeptWithoutStartupEvolution() {
        // Shards which would route to different tables at runtime must not fail a job which does
        // not use startup schema evolution.
        TableNameConverter converter =
                new TableNameConverter(
                        true,
                        true,
                        Collections.singletonMap("regional1", "eu_"),
                        Collections.emptyMap(),
                        "",
                        "",
                        Collections.emptyMap());

        assertThat(
                        MySqlSyncDatabaseAction.resolveTarget(
                                "sink_db", false, mergedOrders(), converter))
                .isEqualTo(Identifier.create("sink_db", "orders"));
    }

    @Test
    void testRuntimeResolutionWithStartupEvolutionRejectsDivergentShards() {
        TableNameConverter converter =
                new TableNameConverter(
                        true,
                        true,
                        Collections.singletonMap("regional1", "eu_"),
                        Collections.emptyMap(),
                        "",
                        "",
                        Collections.emptyMap());

        assertThatThrownBy(
                        () ->
                                MySqlSyncDatabaseAction.resolveTarget(
                                        "sink_db", true, mergedOrders(), converter))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("different target tables");
    }

    @Test
    void testRuntimeResolutionWithStartupEvolutionAppliesDatabasePrefix() {
        TableNameConverter converter =
                new TableNameConverter(
                        true,
                        true,
                        Collections.singletonMap("startup_routing", "eu_"),
                        Collections.emptyMap(),
                        "",
                        "",
                        Collections.emptyMap());
        JdbcTableInfo tableInfo =
                new UnmergedJdbcTableInfo(
                        Identifier.create("startup_routing", "orders"), ordersSchema());

        assertThat(MySqlSyncDatabaseAction.resolveTarget("sink_db", true, tableInfo, converter))
                .isEqualTo(Identifier.create("sink_db", "eu_orders"));
    }

    @Test
    void testUnmergedSourceKeepsTheDatabaseInTheTableName() {
        TableNameConverter converter =
                new TableNameConverter(
                        true,
                        false,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        "",
                        "",
                        Collections.emptyMap());

        assertThat(
                        MySqlSyncDatabaseAction.targetIdentifier(
                                "sink_db",
                                Collections.singletonList(
                                        Identifier.create("startup_routing", "orders")),
                                converter))
                .isEqualTo(Identifier.create("sink_db", "startup_routing_orders"));
    }

    private static ShardsMergedJdbcTableInfo mergedOrders() {
        ShardsMergedJdbcTableInfo tableInfo = new ShardsMergedJdbcTableInfo();
        tableInfo.init(Identifier.create("regional1", "orders"), ordersSchema());
        tableInfo.merge(Identifier.create("regional2", "orders"), ordersSchema());
        return tableInfo;
    }

    private static Schema ordersSchema() {
        return Schema.newBuilder().column("id", DataTypes.INT().notNull()).primaryKey("id").build();
    }
}
