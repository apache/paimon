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

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.operation.RestoreFiles;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobgraph.tasks.TaskOperatorEventGateway;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.util.SerializedValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_WRITER_COORDINATOR_TASK_CACHE_MEMORY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CoordinatedWriteRestoreTest extends TableTestBase {

    private final OperatorID operatorId = new OperatorID();
    private final TaskOperatorEventGateway gateway = mock(TaskOperatorEventGateway.class);
    private final AtomicInteger requests = new AtomicInteger();
    private FileStoreTable table;
    private TableWriteCoordinator coordinator;
    private CoordinatedWriteRestore restore;
    private Runnable afterFirstPage;

    @BeforeEach
    void setUpCoordinator() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .option("sink.writer-coordinator.page-size", "128 b")
                        .build();
        catalog.createTable(identifier(), schema, false);
        table = getTableDefault();
        write(table, GenericRow.of(1));
        coordinator = spy(new TableWriteCoordinator(table));
        when(gateway.sendRequestToCoordinator(eq(operatorId), any()))
                .thenAnswer(
                        invocation -> {
                            requests.incrementAndGet();
                            SerializedValue<CoordinationRequest> serialized =
                                    invocation.getArgument(1);
                            PagedCoordinationRequest request =
                                    (PagedCoordinationRequest)
                                            serialized.deserializeValue(
                                                    getClass().getClassLoader());
                            PagedCoordinationResponse page = coordinator.scan(request);
                            if (request.pageToken() == null && afterFirstPage != null) {
                                Runnable action = afterFirstPage;
                                afterFirstPage = null;
                                action.run();
                            }
                            return CompletableFuture.completedFuture(
                                    CoordinationResponseUtils.wrap(page));
                        });
        restore = newRestore(MemorySize.ofMebiBytes(1));
    }

    @Test
    void testHitSkipsScanAndPagination() throws Exception {
        RestoreFiles first = restoreFiles();
        assertThat(first.dataFiles()).hasSize(1);
        assertThat(requests.get()).isGreaterThan(1);
        first.dataFiles().clear();
        requests.set(0);

        RestoreFiles second = restoreFiles();
        assertThat(second.dataFiles()).hasSize(1);
        assertThat(second.snapshot()).isEqualTo(first.snapshot());
        assertThat(requests.get()).isEqualTo(1);
        verify(coordinator, times(1)).scan(any(ScanCoordinationRequest.class));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSnapshotChange(boolean checkpoint) throws Exception {
        RestoreFiles first = restoreFiles();
        write(table, GenericRow.of(2));
        if (checkpoint) {
            coordinator.checkpoint();
        } else {
            coordinator.latestCommittedIdentifier(table.latestSnapshot().get().commitUser());
        }

        RestoreFiles current = restoreFiles();
        assertThat(current.snapshot().uuid()).isNotEqualTo(first.snapshot().uuid());
        assertThat(current.snapshot()).isEqualTo(table.latestSnapshot().get());
        assertThat(current.dataFiles()).hasSize(2);
        assertThat(restoreFiles().dataFiles()).isEqualTo(current.dataFiles());
        verify(coordinator, times(2)).scan(any(ScanCoordinationRequest.class));
    }

    @Test
    void testLegacySnapshotWithoutUuid() throws Exception {
        Snapshot snapshot = table.latestSnapshot().get();
        Snapshot legacy =
                Snapshot.fromJson(snapshot.toJson().replace("\"" + snapshot.uuid() + "\"", "null"));
        FileStoreTable legacyTable = spy(table);
        doReturn(Optional.of(legacy)).when(legacyTable).latestSnapshot();
        coordinator = spy(new TableWriteCoordinator(legacyTable));

        assertThat(restoreFiles().snapshot().uuid()).isNull();
        assertThat(restoreFiles().dataFiles()).hasSize(1);
        verify(coordinator, times(2)).scan(any(ScanCoordinationRequest.class));
    }

    @Test
    void testCheckpointDuringPagination() throws Exception {
        write(table, GenericRow.of(2));
        afterFirstPage = coordinator::checkpoint;
        RestoreFiles first = restoreFiles();
        assertThat(first.dataFiles()).hasSize(1);
        RestoreFiles current = restoreFiles();
        assertThat(current.dataFiles()).hasSize(2);
        assertThat(restoreFiles().snapshot()).isEqualTo(current.snapshot());
        verify(coordinator, times(2)).scan(any(ScanCoordinationRequest.class));
    }

    @Test
    void testSeparateScanFlagsAndOperators() throws Exception {
        assertThat(restoreFiles().dataFiles()).hasSize(1);
        assertThat(restore.restoreFiles(EMPTY_ROW, 0, false, false, false, false).dataFiles())
                .isEmpty();
        assertThat(restoreFiles().dataFiles()).hasSize(1);
        restore = newRestore(MemorySize.ofMebiBytes(1));
        assertThat(restoreFiles().dataFiles()).hasSize(1);
        verify(coordinator, times(3)).scan(any(ScanCoordinationRequest.class));
    }

    @Test
    void testDisabledByDefaultAndOversizedEntry() throws Exception {
        restore = new CoordinatedWriteRestore(gateway, operatorId);
        restoreFiles();
        restoreFiles();
        restore = newRestore(MemorySize.ofBytes(1));
        restoreFiles();
        restoreFiles();
        verify(coordinator, times(4)).scan(any(ScanCoordinationRequest.class));
    }

    @Test
    void testFailedValidationDoesNotServeCachedFiles() throws Exception {
        restoreFiles();
        afterFirstPage =
                () -> {
                    throw new IllegalStateException("Failed validation");
                };
        assertThatThrownBy(this::restoreFiles).hasMessageContaining("Failed validation");
        assertThat(restoreFiles().dataFiles()).hasSize(1);
    }

    @Test
    void testConcurrentHits() throws Exception {
        restoreFiles();
        requests.set(0);
        CompletableFuture<RestoreFiles> first = CompletableFuture.supplyAsync(this::restoreFiles);
        CompletableFuture<RestoreFiles> second = CompletableFuture.supplyAsync(this::restoreFiles);
        assertThat(first.get().dataFiles())
                .isNotSameAs(second.get().dataFiles())
                .isEqualTo(second.get().dataFiles());
        assertThat(requests.get()).isEqualTo(2);
        verify(coordinator, times(1)).scan(any(ScanCoordinationRequest.class));
    }

    private CoordinatedWriteRestore newRestore(MemorySize limit) {
        Options options = new Options();
        options.set(SINK_WRITER_COORDINATOR_TASK_CACHE_MEMORY, limit);
        return new CoordinatedWriteRestore(gateway, operatorId, options);
    }

    private RestoreFiles restoreFiles() {
        return restore.restoreFiles(EMPTY_ROW, 0, false, false, false);
    }
}
