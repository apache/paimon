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

package org.apache.paimon.flink.metrics;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.metrics.MetricGroup;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.operation.metrics.CompactionMetrics;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.operation.metrics.WriterBufferMetric;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.metrics.testutils.MetricListener;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests database labels in the Flink metrics bridge. */
class FlinkMetricRegistryTest extends TableTestBase {

    @Test
    void testSameTableNameInDifferentDatabases() {
        MetricListener listener = new MetricListener();
        FlinkMetricRegistry registry = new FlinkMetricRegistry(listener.getMetricGroup());
        MetricGroup first =
                registry.createTableMetricGroup("commit", Identifier.create("db1", "orders"));
        MetricGroup second =
                registry.createTableMetricGroup("commit", Identifier.create("db2", "orders"));
        first.gauge("records", () -> 1L);
        second.gauge("records", () -> 2L);

        assertGauge(listener, "db1", "orders", "commit", "records", 1L);
        assertGauge(listener, "db2", "orders", "commit", "records", 2L);
        assertThat(
                        listener.getMetricGroup()
                                .addGroup("paimon")
                                .addGroup("database", "db1")
                                .addGroup("table", "orders")
                                .addGroup("commit")
                                .getAllVariables())
                .containsEntry("<database>", "db1")
                .containsEntry("<table>", "orders");
        first.close();
        second.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTableOperationsIncludeDatabaseName(boolean primaryKey) throws Exception {
        database = "metrics_db";
        catalog.createDatabase(database, false);
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT());
        if (primaryKey) {
            schema.primaryKey("id").option("bucket", "1");
        }
        catalog.createTable(identifier(), schema.build(), false);
        FileStoreTable table = getTableDefault();
        MetricListener listener = new MetricListener();
        FlinkMetricRegistry registry = new FlinkMetricRegistry(listener.getMetricGroup());
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.withMetricRegistry(registry);
            commit.withMetricRegistry(registry);
            write.write(GenericRow.of(1));
            commit.commit(write.prepareCommit());

            assertGauge(
                    listener,
                    database,
                    table.name(),
                    CommitMetrics.GROUP_NAME,
                    CommitMetrics.LAST_DELTA_RECORDS_APPENDED,
                    1L);
            assertThat(
                            listener.getGauge(
                                    "paimon",
                                    "database",
                                    database,
                                    "table",
                                    table.name(),
                                    WriterBufferMetric.GROUP_NAME,
                                    WriterBufferMetric.NUM_WRITERS))
                    .isPresent();
            assertThat(
                            listener.getGauge(
                                    "paimon",
                                    "database",
                                    database,
                                    "table",
                                    table.name(),
                                    "compaction",
                                    CompactionMetrics.MAX_LEVEL0_FILE_COUNT))
                    .isPresent();
        }

        MetricListener batchListener = new MetricListener();
        table.newScan()
                .withMetricRegistry(new FlinkMetricRegistry(batchListener.getMetricGroup()))
                .plan();
        assertGauge(
                batchListener,
                database,
                table.name(),
                ScanMetrics.GROUP_NAME,
                ScanMetrics.LAST_SCANNED_SNAPSHOT_ID,
                1L);

        MetricListener streamListener = new MetricListener();
        table.newStreamScan()
                .withMetricRegistry(new FlinkMetricRegistry(streamListener.getMetricGroup()))
                .plan();
        assertGauge(
                streamListener,
                database,
                table.name(),
                ScanMetrics.GROUP_NAME,
                ScanMetrics.LAST_SCANNED_SNAPSHOT_ID,
                1L);
    }

    private static void assertGauge(
            MetricListener listener,
            String database,
            String table,
            String group,
            String name,
            Object expected) {
        assertThat(listener.getGauge("paimon", "database", database, "table", table, group, name))
                .hasValueSatisfying(gauge -> assertThat(gauge.getValue()).isEqualTo(expected));
    }
}
