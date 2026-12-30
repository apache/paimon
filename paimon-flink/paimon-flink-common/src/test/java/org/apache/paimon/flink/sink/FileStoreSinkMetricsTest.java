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
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.metrics.FlinkMetricRegistry;
import org.apache.paimon.memory.HeapMemorySegmentPool;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.operation.FileSystemWriteRestore;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.io.disk.iomanager.IOManagerAsync;
import org.apache.flink.runtime.metrics.groups.AbstractMetricGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for sink manifest scan metrics. */
class FileStoreSinkMetricsTest extends TableTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWriterReplacementRefreshesScanMetrics(boolean primaryKey) throws Exception {
        FileStoreTable table = createTable(primaryKey);
        write(table, GenericRow.of(1, 10));

        MetricListener metrics = new MetricListener();
        TableScan queryScan =
                table.newStreamScan()
                        .withMetricRegistry(new FlinkMetricRegistry(metrics.getMetricGroup()));
        queryScan.plan();
        AbstractMetricGroup<?> queryScanGroup =
                scanMetricGroup(metrics, table, ScanMetrics.GROUP_NAME);
        Histogram queryDuration = scanDuration(metrics, table, ScanMetrics.GROUP_NAME);
        Gauge<Long> querySnapshot =
                scanGauge(
                        metrics,
                        table,
                        ScanMetrics.GROUP_NAME,
                        ScanMetrics.LAST_SCANNED_SNAPSHOT_ID);
        CoreOptions options = table.coreOptions();
        AbstractMetricGroup<?> replacementScanGroup;
        try (IOManager flinkIOManager = new IOManagerAsync()) {
            StoreSinkWriteImpl writer =
                    new StoreSinkWriteImpl(
                            table,
                            "metrics",
                            new NoopStoreSinkWriteState(0),
                            flinkIOManager,
                            false,
                            false,
                            true,
                            new MemoryPoolFactory(
                                    new HeapMemorySegmentPool(
                                            options.writeBufferSize(), options.pageSize())),
                            metrics.getMetricGroup());
            try {
                writer.write(GenericRow.of(1, 11));
                Histogram originalDuration = scanDuration(metrics, table);
                Gauge<Long> originalSnapshot = scanGauge(metrics, table, "lastScannedSnapshotId");
                assertThat(originalDuration).isNotSameAs(queryDuration);
                assertThat(originalDuration.getCount()).isEqualTo(1L);
                assertThat(originalSnapshot.getValue()).isEqualTo(1L);

                // Schema and configuration changes replace the writer under the same metric group.
                writer.replace(table);
                replacementScanGroup = scanMetricGroup(metrics, table);
                Histogram replacementDuration = scanDuration(metrics, table);
                assertThat(replacementDuration).isNotSameAs(originalDuration);
                assertThat(replacementDuration.getCount()).isZero();
                assertThat(scanGauge(metrics, table, "lastScannedSnapshotId").getValue()).isZero();
                assertThat(queryScanGroup.isClosed()).isFalse();

                write(table, GenericRow.of(2, 20));
                writer.write(GenericRow.of(2, 21));
                assertThat(replacementDuration.getCount()).isEqualTo(1L);
                assertThat(scanGauge(metrics, table, "lastScannedSnapshotId").getValue())
                        .isEqualTo(2L);
                assertThat(scanGauge(metrics, table, "lastScanResultedTableFiles").getValue())
                        .isEqualTo(1L);

                writer.write(GenericRow.of(3, 30));
                assertThat(replacementDuration.getCount()).isEqualTo(2L);
                assertThat(originalDuration.getCount()).isEqualTo(1L);
                assertThat(originalSnapshot.getValue()).isEqualTo(1L);
                assertThat(queryDuration.getCount()).isEqualTo(1L);
                assertThat(querySnapshot.getValue()).isEqualTo(1L);
            } finally {
                writer.close();
            }
        }
        assertThat(replacementScanGroup.isClosed()).isTrue();
        assertThat(queryScanGroup.isClosed()).isFalse();
        queryScan.plan();
        assertThat(scanDuration(metrics, table, ScanMetrics.GROUP_NAME)).isSameAs(queryDuration);
        assertThat(queryDuration.getCount()).isEqualTo(2L);
        assertThat(querySnapshot.getValue()).isEqualTo(2L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSameNamedTablesHaveIndependentRestoreScanMetrics(boolean primaryKey) throws Exception {
        FileStoreTable firstTable = createTable(Identifier.create("db1", "events"), primaryKey);
        FileStoreTable secondTable = createTable(Identifier.create("db2", "events"), primaryKey);
        write(firstTable, GenericRow.of(1, 10));
        write(secondTable, GenericRow.of(1, 10));
        write(secondTable, GenericRow.of(2, 20));

        MetricListener metrics = new MetricListener();
        FlinkMetricRegistry registry = new FlinkMetricRegistry(metrics.getMetricGroup());
        AbstractMetricGroup<?> firstScanGroup;
        try (TableWriteImpl<?> firstWriter = firstTable.newWrite("metrics")) {
            firstWriter.withIOManager(ioManager);
            firstWriter.withMetricRegistry(registry);
            firstScanGroup = scanMetricGroup(metrics, firstTable);
            Histogram firstDuration = scanDuration(metrics, firstTable);
            AbstractMetricGroup<?> secondScanGroup;
            try (TableWriteImpl<?> secondWriter = secondTable.newWrite("metrics")) {
                secondWriter.withIOManager(ioManager);
                secondWriter.withMetricRegistry(registry);
                secondScanGroup = scanMetricGroup(metrics, secondTable);
                assertThat(secondScanGroup).isNotSameAs(firstScanGroup);

                firstWriter.write(GenericRow.of(1, 11));
                secondWriter.write(GenericRow.of(1, 11));
                assertThat(scanGauge(metrics, firstTable, "lastScannedSnapshotId").getValue())
                        .isEqualTo(1L);
                assertThat(scanGauge(metrics, secondTable, "lastScannedSnapshotId").getValue())
                        .isEqualTo(2L);
                assertThat(firstDuration.getCount()).isEqualTo(1L);
                assertThat(scanDuration(metrics, secondTable).getCount()).isEqualTo(1L);
            }

            assertThat(secondScanGroup.isClosed()).isTrue();
            assertThat(firstScanGroup.isClosed()).isFalse();
            write(firstTable, GenericRow.of(2, 20));
            firstWriter.write(GenericRow.of(2, 21));
            assertThat(scanDuration(metrics, firstTable)).isSameAs(firstDuration);
            assertThat(firstDuration.getCount()).isEqualTo(2L);
            assertThat(scanGauge(metrics, firstTable, "lastScannedSnapshotId").getValue())
                    .isEqualTo(2L);
        }
        assertThat(firstScanGroup.isClosed()).isTrue();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testWriterRestoreScanMetrics(boolean primaryKey, boolean replaceRestore) throws Exception {
        FileStoreTable table = createTable(primaryKey);
        write(table, GenericRow.of(1, 10));
        write(table, GenericRow.of(2, 20));

        MetricListener metrics = new MetricListener();
        try (TableWriteImpl<?> writer = table.newWrite("metrics")) {
            writer.withIOManager(ioManager);
            writer.withMetricRegistry(new FlinkMetricRegistry(metrics.getMetricGroup()));
            if (replaceRestore) {
                writer.withWriteRestore(
                        new FileSystemWriteRestore(
                                table.coreOptions(),
                                table.snapshotManager(),
                                table.store().newScan(),
                                table.store().newIndexFileHandler()));
            }
            Histogram duration = scanDuration(metrics, table);
            assertThat(duration.getCount()).isZero();
            assertThat(scanGauge(metrics, table, "lastScanDuration").getValue()).isZero();

            // Creating the partition's writer restores its existing files from the table.
            writer.write(GenericRow.of(1, 11));
            assertThat(duration.getCount()).isEqualTo(1);
            assertThat(scanGauge(metrics, table, "lastScannedSnapshotId").getValue()).isEqualTo(2L);
            assertThat(scanGauge(metrics, table, "lastScannedManifests").getValue()).isEqualTo(1L);
            assertThat(scanGauge(metrics, table, "lastScanResultedTableFiles").getValue())
                    .isEqualTo(1L);
            assertThat(scanGauge(metrics, table, "lastScanDuration").getValue())
                    .isGreaterThanOrEqualTo(0L);

            // Further rows for an initialized writer do not perform another restore scan.
            writer.write(GenericRow.of(1, 12));
            assertThat(duration.getCount()).isEqualTo(1);

            writer.write(GenericRow.of(2, 21));
            assertThat(duration.getCount()).isEqualTo(2);
            assertThat(scanGauge(metrics, table, "lastScannedManifests").getValue()).isEqualTo(1L);
            assertThat(scanGauge(metrics, table, "lastScanResultedTableFiles").getValue())
                    .isEqualTo(1L);
        }
    }

    @Test
    void testSkippedRestoreDoesNotReportScan() throws Exception {
        FileStoreTable table = createTable(true);
        write(table, GenericRow.of(1, 10));

        MetricListener metrics = new MetricListener();
        try (TableWriteImpl<?> writer = table.newWrite("metrics")) {
            writer.withIOManager(ioManager);
            writer.withMetricRegistry(new FlinkMetricRegistry(metrics.getMetricGroup()));
            writer.withIgnorePreviousFiles(true);
            writer.write(GenericRow.of(1, 11));

            assertThat(scanDuration(metrics, table).getCount()).isZero();
            assertThat(scanGauge(metrics, table, "lastScannedSnapshotId").getValue()).isZero();
            assertThat(scanGauge(metrics, table, "lastScanDuration").getValue()).isZero();
        }
    }

    private FileStoreTable createTable(boolean primaryKey) throws Exception {
        return createTable(identifier(), primaryKey);
    }

    private FileStoreTable createTable(Identifier identifier, boolean primaryKey) throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .partitionKeys("pt")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.BUCKET_KEY.key(), "id")
                        .option(CoreOptions.WRITE_ONLY.key(), "true");
        if (primaryKey) {
            schema.primaryKey("pt", "id");
        }
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(identifier, schema.build(), false);
        return getTable(identifier);
    }

    private AbstractMetricGroup<?> scanMetricGroup(MetricListener metrics, FileStoreTable table) {
        return scanMetricGroup(metrics, table, ScanMetrics.RESTORE_GROUP_NAME);
    }

    private AbstractMetricGroup<?> scanMetricGroup(
            MetricListener metrics, FileStoreTable table, String groupName) {
        return (AbstractMetricGroup<?>)
                metrics.getMetricGroup()
                        .addGroup("paimon")
                        .addGroup("database", table.identifier().getDatabaseName())
                        .addGroup("table", table.name())
                        .addGroup(groupName);
    }

    private Gauge<Long> scanGauge(MetricListener metrics, FileStoreTable table, String name) {
        return scanGauge(metrics, table, ScanMetrics.RESTORE_GROUP_NAME, name);
    }

    private Gauge<Long> scanGauge(
            MetricListener metrics, FileStoreTable table, String groupName, String name) {
        return metrics.<Long>getGauge(
                        "paimon",
                        "database",
                        table.identifier().getDatabaseName(),
                        "table",
                        table.name(),
                        groupName,
                        name)
                .orElseThrow(AssertionError::new);
    }

    private Histogram scanDuration(MetricListener metrics, FileStoreTable table) {
        return scanDuration(metrics, table, ScanMetrics.RESTORE_GROUP_NAME);
    }

    private Histogram scanDuration(MetricListener metrics, FileStoreTable table, String groupName) {
        return metrics.getHistogram(
                        "paimon",
                        "database",
                        table.identifier().getDatabaseName(),
                        "table",
                        table.name(),
                        groupName,
                        "scanDuration")
                .orElseThrow(AssertionError::new);
    }
}
