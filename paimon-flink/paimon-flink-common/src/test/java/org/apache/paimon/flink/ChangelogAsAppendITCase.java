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

import org.apache.paimon.flink.sink.FlinkTableSink;
import org.apache.paimon.flink.source.AbstractNonCoordinatedSource;
import org.apache.paimon.flink.source.AbstractNonCoordinatedSourceReader;
import org.apache.paimon.flink.source.SimpleSourceSplit;
import org.apache.paimon.table.FileStoreTable;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.apache.paimon.flink.LogicalTypeConversion.toLogicalType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** SQL planner and committed append-table coverage for changelog payload materialization. */
@Timeout(120)
public class ChangelogAsAppendITCase extends CatalogITCaseBase {
    private static final Map<String, ReplayControl> REPLAY_CONTROLS = new ConcurrentHashMap<>();

    @Override
    protected int defaultParallelism() {
        return 1;
    }

    @Test
    public void testEveryRowKindSurvivesSqlAndCommittedRead() throws Exception {
        // Two equal inserts must remain separate. Deletes carry a full non-key payload.
        List<Row> input =
                Arrays.asList(
                        Row.ofKind(RowKind.INSERT, 1, 10),
                        Row.ofKind(RowKind.INSERT, 1, 10),
                        Row.ofKind(RowKind.UPDATE_BEFORE, 1, 10),
                        Row.ofKind(RowKind.UPDATE_AFTER, 1, 20),
                        Row.ofKind(RowKind.DELETE, 1, 20),
                        Row.ofKind(RowKind.DELETE, 1, 10));
        createSource(input);
        createLog();
        long started = System.currentTimeMillis();
        sEnv.executeSql(
                        "INSERT INTO event_log SELECT id, amount, CAST(NULL AS STRING), "
                                + "CAST(NULL AS BIGINT) FROM changes")
                .await();
        long finished = System.currentTimeMillis();

        // A separate batch reader sees only committed storage, not the converter's output.
        List<Row> stored = batchSql("SELECT * FROM event_log");
        assertThat(payloads(stored))
                .containsExactlyInAnyOrder(
                        Row.of(1, 10, "INSERT"), Row.of(1, 10, "INSERT"),
                        Row.of(1, 10, "UPDATE_BEFORE"), Row.of(1, 20, "UPDATE_AFTER"),
                        Row.of(1, 20, "DELETE"), Row.of(1, 10, "DELETE"));
        assertEmissionTimes(stored, started, finished);
    }

    @Test
    public void testCheckpointRecoveryRetainsEachEvent(@InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        createLog();
        FileStoreTable table = paimonTable("event_log");
        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ZERO);
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        // Only the explicitly triggered checkpoints can commit the inputs.
        env.enableCheckpointing(TimeUnit.HOURS.toMillis(1));
        String sourceId = UUID.randomUUID().toString();
        ReplayControl control = new ReplayControl();
        DataStream<RowData> source =
                env.fromSource(
                        new ReplayingChangelogSource(sourceId),
                        WatermarkStrategy.noWatermarks(),
                        "replaying-changelog",
                        InternalTypeInfo.of(toLogicalType(table.rowType())));
        ObjectIdentifier sinkId =
                ObjectIdentifier.of(
                        tEnv.getCurrentCatalog(), tEnv.getCurrentDatabase(), "event_log");
        FlinkTableSink sink = new FlinkTableSink(sinkId, table, null);
        ((PaimonDataStreamSinkProvider) sink.getSinkRuntimeProvider(null))
                .consumeDataStream(null, source);
        JobGraph jobGraph = env.getStreamGraph().getJobGraph();

        REPLAY_CONTROLS.put(sourceId, control);
        boolean submitted = false;
        long started = System.currentTimeMillis();
        try {
            miniCluster.submitJob(jobGraph).get(30, TimeUnit.SECONDS);
            submitted = true;
            control.initialEvent.get(30, TimeUnit.SECONDS);
            triggerCheckpointWhenRunning(miniCluster, jobGraph.getJobID());
            awaitSnapshot(table, 1);

            control.emitChangelog.complete(null);
            assertThat(control.restoredPosition.get(30, TimeUnit.SECONDS)).isOne();
            control.replayedEvents.get(30, TimeUnit.SECONDS);
            triggerCheckpointWhenRunning(miniCluster, jobGraph.getJobID());
            awaitSnapshot(table, 2);

            List<Row> stored = batchSql("SELECT * FROM event_log");
            assertThat(payloads(stored))
                    .containsExactlyInAnyOrder(
                            Row.of(0, 7, "INSERT"),
                            Row.of(1, 10, "INSERT"),
                            Row.of(1, 10, "INSERT"),
                            Row.of(1, 10, "UPDATE_BEFORE"),
                            Row.of(1, 20, "UPDATE_AFTER"),
                            Row.of(1, 20, "DELETE"));
            assertEmissionTimes(stored, started, System.currentTimeMillis());
        } finally {
            try {
                if (submitted) {
                    miniCluster.cancelJob(jobGraph.getJobID()).get(30, TimeUnit.SECONDS);
                }
            } finally {
                REPLAY_CONTROLS.remove(sourceId);
            }
        }
    }

    @Test
    public void testSqlAggregateSuppliesBeforeImages() throws Exception {
        // The aggregate must deliver 10 -> 30 -> 10, including both before-images.
        createSource(
                Arrays.asList(
                        Row.ofKind(RowKind.INSERT, 1, 10),
                        Row.ofKind(RowKind.INSERT, 1, 20),
                        Row.ofKind(RowKind.DELETE, 1, 20),
                        Row.ofKind(RowKind.DELETE, 1, 10)));
        createLog();
        sEnv.getConfig().getConfiguration().setString("table.exec.mini-batch.enabled", "false");
        long started = System.currentTimeMillis();
        sEnv.executeSql(
                        "INSERT INTO event_log SELECT id, SUM(amount), CAST(NULL AS STRING), "
                                + "CAST(NULL AS BIGINT) FROM changes GROUP BY id")
                .await();
        long finished = System.currentTimeMillis();

        List<Row> stored = batchSql("SELECT * FROM event_log");
        assertThat(payloads(stored))
                .containsExactlyInAnyOrder(
                        Row.of(1, 10, "INSERT"), Row.of(1, 10, "UPDATE_BEFORE"),
                        Row.of(1, 30, "UPDATE_AFTER"), Row.of(1, 30, "UPDATE_BEFORE"),
                        Row.of(1, 10, "UPDATE_AFTER"), Row.of(1, 10, "DELETE"));
        assertEmissionTimes(stored, started, finished);
    }

    @Test
    public void testGlobalAggregatePreservesSinkParallelism() throws Exception {
        setParallelism(4);
        createLog();
        batchSql("CREATE TABLE input_table (id INT) WITH ('bucket'='-1')");
        String plan =
                sEnv.explainSql(
                        "INSERT INTO event_log SELECT 1, CAST(COUNT(*) AS INT), "
                                + "CAST(NULL AS STRING), CAST(NULL AS BIGINT) FROM input_table",
                        ExplainDetail.JSON_EXECUTION_PLAN);
        assertForwardChainAtParallelismOne(
                plan, "Materialize changelog as append", "Writer : event_log");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "DELETE FROM event_log WHERE id = 1",
                "DELETE FROM event_log WHERE dt = 'A'",
                "DELETE FROM event_log"
            })
    public void testRejectsDataEvolutionRowLevelDelete(String statement) {
        // Data Evolution deletes use deletion vectors or partition truncation, not the event sink.
        batchSql(
                "CREATE TABLE event_log (id INT, amount INT, original_kind STRING, emitted_ms BIGINT, "
                        + "dt STRING) PARTITIONED BY (dt) WITH ("
                        + "'bucket'='-1', 'row-tracking.enabled'='true', "
                        + "'data-evolution.enabled'='true', 'deletion-vectors.enabled'='true', "
                        + "'sink.changelog-as-append'='true', "
                        + "'sink.changelog-as-append.kind-field'='original_kind', "
                        + "'sink.changelog-as-append.time-field'='emitted_ms')");
        batchSql(
                "INSERT INTO event_log VALUES "
                        + "(1, 10, CAST(NULL AS STRING), CAST(NULL AS BIGINT), 'A')");

        assertThatThrownBy(() -> batchSql(statement))
                .hasRootCauseInstanceOf(ValidationException.class)
                .hasRootCauseMessage("sink.changelog-as-append does not support row-level DELETE.");
        assertThat(payloads(batchSql("SELECT * FROM event_log")))
                .containsExactly(Row.of(1, 10, "INSERT"));
    }

    /** Asserts that each named operator runs at parallelism one behind a FORWARD edge. */
    static void assertForwardChainAtParallelismOne(String plan, String... operatorTypes)
            throws Exception {
        List<String> types = Arrays.asList(operatorTypes);
        String physicalPlanHeader = "== Physical Execution Plan ==";
        JsonNode nodes =
                new ObjectMapper()
                        .readTree(
                                plan.substring(
                                        plan.indexOf(physicalPlanHeader)
                                                + physicalPlanHeader.length()))
                        .get("nodes");
        assertThat(nodes)
                .filteredOn(node -> types.contains(node.get("type").asText()))
                .hasSize(types.size())
                .allSatisfy(
                        node -> {
                            assertThat(node.get("parallelism").asInt()).isOne();
                            assertThat(node.get("predecessors"))
                                    .allSatisfy(
                                            predecessor ->
                                                    assertThat(
                                                                    predecessor
                                                                            .get("ship_strategy")
                                                                            .asText())
                                                            .isEqualTo("FORWARD"));
                        });
    }

    private static void triggerCheckpointWhenRunning(MiniCluster miniCluster, JobID jobId)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            boolean running =
                    StreamSupport.stream(
                                    miniCluster
                                            .getExecutionGraph(jobId)
                                            .get(5, TimeUnit.SECONDS)
                                            .getAllExecutionVertices()
                                            .spliterator(),
                                    false)
                            .allMatch(
                                    vertex -> vertex.getExecutionState() == ExecutionState.RUNNING);
            if (running) {
                miniCluster.triggerCheckpoint(jobId).get(30, TimeUnit.SECONDS);
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("Tasks did not start before checkpointing job " + jobId);
    }

    private static void awaitSnapshot(FileStoreTable table, long snapshotId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            Long latest = table.snapshotManager().latestSnapshotId();
            if (latest != null && latest >= snapshotId) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("Snapshot " + snapshotId + " was not committed");
    }

    private static class ReplayControl {
        private final CompletableFuture<Void> initialEvent = new CompletableFuture<>();
        private final CompletableFuture<Void> emitChangelog = new CompletableFuture<>();
        private final CompletableFuture<Integer> restoredPosition = new CompletableFuture<>();
        private final CompletableFuture<Void> replayedEvents = new CompletableFuture<>();
    }

    private static class ReplayingChangelogSource extends AbstractNonCoordinatedSource<RowData> {
        private static final long serialVersionUID = 1L;

        private final String sourceId;

        private ReplayingChangelogSource(String sourceId) {
            this.sourceId = sourceId;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.CONTINUOUS_UNBOUNDED;
        }

        @Override
        public SourceReader<RowData, SimpleSourceSplit> createReader(SourceReaderContext context) {
            return new ReplayingChangelogReader(REPLAY_CONTROLS.get(sourceId));
        }
    }

    private static class ReplayingChangelogReader
            extends AbstractNonCoordinatedSourceReader<RowData> {
        private final ReplayControl control;
        private final CompletableFuture<Void> idle = new CompletableFuture<>();
        private int position;
        private boolean restored;

        private ReplayingChangelogReader(ReplayControl control) {
            this.control = control;
        }

        @Override
        public InputStatus pollNext(ReaderOutput<RowData> output) {
            if (position == 0) {
                output.collect(GenericRowData.of(0, 7, null, null));
                position = 1;
                control.initialEvent.complete(null);
            } else if (position == 1 && control.emitChangelog.isDone()) {
                output.collect(GenericRowData.of(1, 10, null, null));
                output.collect(GenericRowData.of(1, 10, null, null));
                output.collect(GenericRowData.ofKind(RowKind.UPDATE_BEFORE, 1, 10, null, null));
                output.collect(GenericRowData.ofKind(RowKind.UPDATE_AFTER, 1, 20, null, null));
                output.collect(GenericRowData.ofKind(RowKind.DELETE, 1, 20, null, null));
                position = 6;
                if (!restored) {
                    throw new IllegalStateException(
                            "Injected source failure after uncheckpointed changes");
                }
                control.replayedEvents.complete(null);
            }
            return InputStatus.NOTHING_AVAILABLE;
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            if (position == 0) {
                return CompletableFuture.completedFuture(null);
            }
            return position == 1 ? control.emitChangelog : idle;
        }

        @Override
        public List<SimpleSourceSplit> snapshotState(long checkpointId) {
            return Collections.singletonList(
                    new SimpleSourceSplit("position", String.valueOf(position)));
        }

        @Override
        public void addSplits(List<SimpleSourceSplit> splits) {
            assertThat(splits).hasSize(1);
            position = Integer.parseInt(splits.get(0).value());
            restored = true;
            control.restoredPosition.complete(position);
        }
    }

    private void createSource(List<Row> input) {
        String dataId = TestValuesTableFactory.registerData(input);
        sEnv.executeSql(
                "CREATE TEMPORARY TABLE changes (id INT, amount INT) WITH ("
                        + "'connector'='values', 'bounded'='true', 'changelog-mode'='I,UB,UA,D', "
                        + "'data-id'='"
                        + dataId
                        + "')");
    }

    private void createLog() {
        batchSql(
                "CREATE TABLE event_log (id INT, amount INT, original_kind STRING, emitted_ms BIGINT) WITH ("
                        + "'bucket'='-1', 'sink.changelog-as-append'='true', "
                        + "'sink.changelog-as-append.kind-field'='original_kind', "
                        + "'sink.changelog-as-append.time-field'='emitted_ms')");
    }

    private List<Row> payloads(List<Row> rows) {
        return rows.stream()
                .map(row -> Row.of(row.getField(0), row.getField(1), row.getField(2)))
                .collect(Collectors.toList());
    }

    private void assertEmissionTimes(List<Row> rows, long started, long finished) {
        for (Row row : rows) {
            assertThat(row.getKind()).isEqualTo(RowKind.INSERT);
            assertThat((Long) row.getField(3)).isNotNull().isBetween(started, finished);
        }
    }
}
