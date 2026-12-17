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

package org.apache.paimon.flink.sink.coordinator;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.metrics.FlinkMetricRegistry;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.groups.OperatorCoordinatorMetricGroup;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.metrics.groups.AbstractMetricGroup;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.util.Collections;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_WRITER_COORDINATOR_PAGE_SIZE;
import static org.apache.paimon.utils.InstantiationUtil.deserializeObject;
import static org.apache.paimon.utils.InstantiationUtil.serializeObject;
import static org.apache.paimon.utils.SerializationUtils.serializeBinaryRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/** Tests for refreshing writer metadata after coordinator recovery. */
@Timeout(60)
class WriteOperatorCoordinatorTest extends TableTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProviderWorksWithoutCoordinatorMetrics(boolean metricGroupMethodPresent)
            throws Exception {
        FileStoreTable table = createTable(1024 * 1024);
        commit(table, 1, GenericRow.of(1L, 3));

        OperatorCoordinator.Context context = mock(OperatorCoordinator.Context.class);
        if (!metricGroupMethodPresent) {
            when(context.metricGroup())
                    .thenThrow(new NoSuchMethodError("OperatorCoordinator.Context.metricGroup()"));
        }

        try (WriteOperatorCoordinator coordinator =
                (WriteOperatorCoordinator)
                        new WriteOperatorCoordinator.Provider(new OperatorID(), table)
                                .create(context)) {
            coordinator.start();
            assertThat(scan(coordinator).extractDataFiles()).hasSize(1);
            assertThat(latestIdentifier(coordinator)).isEqualTo(1L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testScanMetricsIncludePrefetchAndRecovery(boolean prefetch) throws Exception {
        FileStoreTable table =
                createTable(128)
                        .copy(
                                Collections.singletonMap(
                                        FlinkConnectorOptions
                                                .SINK_WRITER_COORDINATOR_PREFETCH_MANIFESTS
                                                .key(),
                                        Boolean.toString(prefetch)));
        commit(table, 1, GenericRow.of(1L, 3));
        commit(table, 2, GenericRow.of(2L, 4));

        MetricListener metrics = new MetricListener();
        OperatorCoordinatorMetricGroup group = mock(OperatorCoordinatorMetricGroup.class);
        when(group.addGroup("paimon")).thenReturn(metrics.getMetricGroup().addGroup("paimon"));
        OperatorCoordinator.Context context = mock(OperatorCoordinator.Context.class);
        when(context.metricGroup()).thenReturn(group);

        try (WriteOperatorCoordinator coordinator =
                (WriteOperatorCoordinator)
                        new WriteOperatorCoordinator.Provider(new OperatorID(), table)
                                .create(context)) {
            coordinator.start();
            Histogram duration = scanDuration(metrics, table);
            assertThat(duration.getCount()).isEqualTo(prefetch ? 1 : 0);
            if (prefetch) {
                assertThat(scanGauge(metrics, table, "lastScanResultedTableFiles")).isEqualTo(2L);
            }

            // A paged restore response still performs just one metadata scan.
            assertThat(scan(coordinator).extractDataFiles()).hasSize(2);
            assertThat(duration.getCount()).isEqualTo(prefetch ? 2 : 1);
            assertThat(scanGauge(metrics, table, "lastScannedManifests")).isEqualTo(2L);
            assertThat(scanGauge(metrics, table, "lastScanDuration")).isGreaterThanOrEqualTo(0L);

            commit(table, 3, GenericRow.of(3L, 5));
            coordinator.subtaskReset(0, 2);
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(3L);
            assertThat(duration.getCount()).isEqualTo(prefetch ? 4 : 2);
            assertThat(scanGauge(metrics, table, "lastScannedSnapshotId")).isEqualTo(3L);
        }
    }

    @Test
    void testSameNamedTablesHaveIndependentCoordinatorScanMetrics() throws Exception {
        FileStoreTable firstTable = createTable(Identifier.create("db1", "events"), 1024 * 1024);
        FileStoreTable secondTable = createTable(Identifier.create("db2", "events"), 1024 * 1024);
        commit(firstTable, 1, GenericRow.of(1L, 3));
        commit(secondTable, 1, GenericRow.of(1L, 3));
        commit(secondTable, 2, GenericRow.of(2L, 4));

        MetricListener metrics = new MetricListener();
        FlinkMetricRegistry registry = new FlinkMetricRegistry(metrics.getMetricGroup());
        try (WriteOperatorCoordinator first = new WriteOperatorCoordinator(firstTable, registry)) {
            first.start();
            assertThat(scan(first).snapshot().id()).isEqualTo(1L);
            AbstractMetricGroup<?> firstScanGroup =
                    (AbstractMetricGroup<?>)
                            metrics.getMetricGroup()
                                    .addGroup("paimon")
                                    .addGroup("database", firstTable.identifier().getDatabaseName())
                                    .addGroup("table", firstTable.name())
                                    .addGroup(ScanMetrics.RESTORE_GROUP_NAME);
            try (WriteOperatorCoordinator second =
                    new WriteOperatorCoordinator(secondTable, registry)) {
                second.start();
                assertThat(scan(second).snapshot().id()).isEqualTo(2L);
                assertThat(scanGauge(metrics, firstTable, "lastScannedSnapshotId")).isEqualTo(1L);
                assertThat(scanGauge(metrics, secondTable, "lastScannedSnapshotId")).isEqualTo(2L);
                assertThat(scanDuration(metrics, firstTable).getCount()).isEqualTo(1L);
                assertThat(scanDuration(metrics, secondTable).getCount()).isEqualTo(1L);
            }

            assertThat(firstScanGroup.isClosed()).isFalse();
            commit(firstTable, 2, GenericRow.of(2L, 4));
            first.subtaskReset(0, 1);
            assertThat(scan(first).snapshot().id()).isEqualTo(2L);
            assertThat(scanGauge(metrics, firstTable, "lastScannedSnapshotId")).isEqualTo(2L);
            assertThat(scanDuration(metrics, firstTable).getCount()).isEqualTo(2L);
        }
    }

    @Test
    void testScanMetricsAreRecreatedAfterCoordinatorClose() throws Exception {
        FileStoreTable table = createTable(1024 * 1024);
        commit(table, 1, GenericRow.of(1L, 3));

        MetricListener metrics = new MetricListener();
        FlinkMetricRegistry registry = new FlinkMetricRegistry(metrics.getMetricGroup());
        Histogram firstDuration;
        try (WriteOperatorCoordinator coordinator = new WriteOperatorCoordinator(table, registry)) {
            coordinator.start();
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(1L);
            scan(coordinator);
            assertThat(scanGauge(metrics, table, "lastScannedSnapshotId")).isEqualTo(1L);
            firstDuration = scanDuration(metrics, table);
            assertThat(firstDuration.getCount()).isEqualTo(2L);
        }

        commit(table, 2, GenericRow.of(2L, 4));

        // Rescaling creates a replacement coordinator under the same JobManager metric group.
        try (WriteOperatorCoordinator coordinator = new WriteOperatorCoordinator(table, registry)) {
            coordinator.start();
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(2L);
            assertThat(scanGauge(metrics, table, "lastScannedSnapshotId")).isEqualTo(2L);
            Histogram duration = scanDuration(metrics, table);
            assertThat(duration).isNotSameAs(firstDuration);
            assertThat(duration.getCount()).isEqualTo(1L);
        }
    }

    @Test
    void testScanMetricsAreRecreatedAfterCoordinatorInitializationFailure() throws Exception {
        FileStoreTable table = createTable(1024 * 1024);
        commit(table, 1, GenericRow.of(1L, 3));
        FileStoreTable coordinatorTable = spy(table);
        RuntimeException failure = new RuntimeException("Expected initial refresh failure");
        doThrow(failure).doReturn(table.latestSnapshot()).when(coordinatorTable).latestSnapshot();

        MetricListener metrics = new MetricListener();
        FlinkMetricRegistry registry = new FlinkMetricRegistry(metrics.getMetricGroup());
        AbstractMetricGroup<?> failedScanGroup =
                (AbstractMetricGroup<?>)
                        metrics.getMetricGroup()
                                .addGroup("paimon")
                                .addGroup("database", table.identifier().getDatabaseName())
                                .addGroup("table", table.name())
                                .addGroup(ScanMetrics.RESTORE_GROUP_NAME);
        try (WriteOperatorCoordinator coordinator =
                new WriteOperatorCoordinator(coordinatorTable, registry)) {
            assertThatThrownBy(coordinator::start).isSameAs(failure);
            assertThat(failedScanGroup.isClosed()).isTrue();
        }

        try (WriteOperatorCoordinator coordinator =
                new WriteOperatorCoordinator(coordinatorTable, registry)) {
            coordinator.start();
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(1L);
            assertThat(scanGauge(metrics, table, "lastScannedSnapshotId")).isEqualTo(1L);
            assertThat(scanDuration(metrics, table).getCount()).isEqualTo(1L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRecoveryRefreshesFilesAndLatestIdentifier(boolean globalRecovery) throws Exception {
        FileStoreTable table = createTable(1024 * 1024);
        commit(table, 1, GenericRow.of(1L, 3));

        try (WriteOperatorCoordinator coordinator = new WriteOperatorCoordinator(table)) {
            coordinator.start();
            CompletableFuture<byte[]> checkpoint = new CompletableFuture<>();
            coordinator.checkpointCoordinator(2, checkpoint);
            checkpoint.get(30, TimeUnit.SECONDS);
            assertThat(latestIdentifier(coordinator)).isEqualTo(1);

            // The checkpoint refresh precedes publication of its table snapshot.
            InternalRow[] rows = new InternalRow[21];
            for (int i = 0; i < 20; i++) {
                rows[i] = GenericRow.of((long) i + 2, 1);
            }
            rows[20] = GenericRow.of(1L, 4);
            commit(table, 2, rows);
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(1);
            assertThat(latestIdentifier(coordinator)).isEqualTo(1);

            if (globalRecovery) {
                coordinator.resetToCheckpoint(2, checkpoint.get());
            } else {
                coordinator.subtaskReset(0, 2);
            }

            // No subsequent checkpoint should be needed to initialize the recovered writer.
            ScanCoordinationResponse restored = scan(coordinator);
            assertThat(restored.snapshot().id()).isEqualTo(2);
            assertThat(restored.extractDataFiles()).hasSize(2);
            assertThat(
                            restored.extractDataFiles().stream()
                                    .mapToLong(DataFileMeta::maxSequenceNumber)
                                    .max()
                                    .getAsLong())
                    .isEqualTo(21);
            assertThat(latestIdentifier(coordinator)).isEqualTo(2);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testResetBeforeStart(boolean restoredCheckpoint) throws Exception {
        FileStoreTable table = createTable(1024 * 1024);
        commit(table, 1, GenericRow.of(1L, 3));

        try (WriteOperatorCoordinator coordinator = new WriteOperatorCoordinator(table)) {
            coordinator.resetToCheckpoint(
                    restoredCheckpoint ? 1 : -1, restoredCheckpoint ? new byte[0] : null);
            coordinator.start();
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(1);
            assertThat(latestIdentifier(coordinator)).isEqualTo(1);
        }
    }

    @Test
    void testSubtaskResetPreservesInFlightPages() throws Exception {
        FileStoreTable table = createTable(128);
        commit(table, 1, GenericRow.of(1L, 3));

        try (WriteOperatorCoordinator coordinator = new WriteOperatorCoordinator(table)) {
            coordinator.start();
            byte[] content = scanRequest();
            String requestId = UUID.randomUUID().toString();
            PagedCoordinationResponse firstPage =
                    request(coordinator, new PagedCoordinationRequest(content, requestId, null));
            assertThat(firstPage.nextPageToken()).isNotNull();

            commit(table, 2, GenericRow.of(1L, 4));
            coordinator.subtaskReset(0, 2);
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(2);

            // An unaffected subtask may still be consuming a response from before the reset.
            ScanCoordinationResponse previous =
                    collectPages(coordinator, content, requestId, firstPage);
            assertThat(previous.snapshot().id()).isEqualTo(1);
            assertThat(previous.extractDataFiles()).hasSize(1);
        }
    }

    @Test
    void testFailedRefreshIsRetried() throws Exception {
        FileStoreTable table = createTable(1024 * 1024);
        commit(table, 1, GenericRow.of(1L, 3));
        FileStoreTable coordinatorTable = spy(table);

        try (WriteOperatorCoordinator coordinator =
                new WriteOperatorCoordinator(coordinatorTable)) {
            coordinator.start();
            commit(table, 2, GenericRow.of(1L, 4));
            doThrow(new RuntimeException("Expected refresh failure"))
                    .doReturn(table.latestSnapshot())
                    .when(coordinatorTable)
                    .latestSnapshot();
            coordinator.subtaskReset(0, 2);

            assertThatThrownBy(() -> scan(coordinator))
                    .hasRootCauseMessage("Expected refresh failure");
            assertThat(scan(coordinator).snapshot().id()).isEqualTo(2);
        }
    }

    @Test
    void testResetDuringRefreshIsNotLost() throws Exception {
        FileStoreTable table = createTable(1024 * 1024);
        commit(table, 1, GenericRow.of(1L, 3));
        FileStoreTable coordinatorTable = spy(table);
        CountDownLatch refreshing = new CountDownLatch(1);
        CountDownLatch continueRefresh = new CountDownLatch(1);

        try (WriteOperatorCoordinator coordinator =
                new WriteOperatorCoordinator(coordinatorTable)) {
            coordinator.start();
            commit(table, 2, GenericRow.of(1L, 4));
            Optional<Snapshot> snapshotBeforeReset = table.latestSnapshot();
            AtomicBoolean firstRefresh = new AtomicBoolean(true);
            doAnswer(
                            invocation -> {
                                if (firstRefresh.getAndSet(false)) {
                                    refreshing.countDown();
                                    if (!continueRefresh.await(30, TimeUnit.SECONDS)) {
                                        throw new IllegalStateException("Refresh was not released");
                                    }
                                    return snapshotBeforeReset;
                                }
                                return invocation.callRealMethod();
                            })
                    .when(coordinatorTable)
                    .latestSnapshot();

            coordinator.subtaskReset(0, 2);
            CompletableFuture<CoordinationResponse> pending =
                    coordinator.handleCoordinationRequest(
                            new PagedCoordinationRequest(
                                    scanRequest(), UUID.randomUUID().toString(), null));
            try {
                assertThat(refreshing.await(30, TimeUnit.SECONDS)).isTrue();
                commit(table, 3, GenericRow.of(1L, 5));
                coordinator.subtaskReset(1, 3);
            } finally {
                continueRefresh.countDown();
            }
            pending.get(30, TimeUnit.SECONDS);

            assertThat(scan(coordinator).snapshot().id()).isEqualTo(3);
        }
    }

    private long scanGauge(MetricListener metrics, FileStoreTable table, String name) {
        return metrics.<Long>getGauge(
                        "paimon",
                        "database",
                        table.identifier().getDatabaseName(),
                        "table",
                        table.name(),
                        ScanMetrics.RESTORE_GROUP_NAME,
                        name)
                .orElseThrow(AssertionError::new)
                .getValue();
    }

    private Histogram scanDuration(MetricListener metrics, FileStoreTable table) {
        return metrics.getHistogram(
                        "paimon",
                        "database",
                        table.identifier().getDatabaseName(),
                        "table",
                        table.name(),
                        ScanMetrics.RESTORE_GROUP_NAME,
                        "scanDuration")
                .orElseThrow(AssertionError::new);
    }

    private FileStoreTable createTable(int pageSize) throws Exception {
        return createTable(identifier(), pageSize);
    }

    private FileStoreTable createTable(Identifier identifier, int pageSize) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.BIGINT())
                        .column("version", DataTypes.INT())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.BUCKET_KEY.key(), "id")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .option(SINK_WRITER_COORDINATOR_PAGE_SIZE.key(), pageSize + " b")
                        .build();
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(identifier, schema, false);
        return getTable(identifier);
    }

    private void commit(FileStoreTable table, long identifier, InternalRow... rows)
            throws Exception {
        StreamWriteBuilder builder = table.newStreamWriteBuilder().withCommitUser(commitUser);
        try (StreamTableWrite write = builder.newWrite();
                StreamTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            commit.commit(identifier, write.prepareCommit(false, identifier));
        }
    }

    private long latestIdentifier(WriteOperatorCoordinator coordinator) throws Exception {
        LatestIdentifierResponse response =
                request(coordinator, new LatestIdentifierRequest(commitUser));
        return response.latestIdentifier();
    }

    private ScanCoordinationResponse scan(WriteOperatorCoordinator coordinator) throws Exception {
        byte[] content = scanRequest();
        String requestId = UUID.randomUUID().toString();
        PagedCoordinationResponse firstPage =
                request(coordinator, new PagedCoordinationRequest(content, requestId, null));
        return collectPages(coordinator, content, requestId, firstPage);
    }

    private ScanCoordinationResponse collectPages(
            WriteOperatorCoordinator coordinator,
            byte[] content,
            String requestId,
            PagedCoordinationResponse page)
            throws Exception {
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        while (true) {
            result.write(page.content());
            if (page.nextPageToken() == null) {
                break;
            }
            page =
                    request(
                            coordinator,
                            new PagedCoordinationRequest(content, requestId, page.nextPageToken()));
        }
        return deserializeObject(result.toByteArray(), getClass().getClassLoader());
    }

    private byte[] scanRequest() throws Exception {
        return serializeObject(
                new ScanCoordinationRequest(serializeBinaryRow(EMPTY_ROW), 0, false, false, false));
    }

    private <T extends CoordinationResponse> T request(
            WriteOperatorCoordinator coordinator, CoordinationRequest request) throws Exception {
        return CoordinationResponseUtils.unwrap(
                coordinator.handleCoordinationRequest(request).get(30, TimeUnit.SECONDS));
    }
}
