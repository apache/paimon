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

package org.apache.paimon.flink.source.operator;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.source.FlinkSourceBuilder;
import org.apache.paimon.flink.source.SimpleSourceSplit;
import org.apache.paimon.flink.utils.TestingMetricUtils;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.testutils.ManuallyTriggeredScheduledExecutorService;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.SourceOperator;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.function.SupplierWithException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.paimon.CoreOptions.CONSUMER_EXPIRATION_TIME;
import static org.apache.paimon.CoreOptions.CONSUMER_ID;
import static org.apache.paimon.flink.FlinkConnectorOptions.SCAN_MAX_SNAPSHOT_COUNT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link MonitorSource} and {@link ReadOperator}. */
public class OperatorSourceTest {

    @TempDir Path tempDir;

    private Table table;

    @BeforeEach
    public void before()
            throws Catalog.TableAlreadyExistException, Catalog.DatabaseNotExistException,
                    Catalog.TableNotExistException, Catalog.DatabaseAlreadyExistException {
        Catalog catalog =
                CatalogFactory.createCatalog(
                        CatalogContext.create(new org.apache.paimon.fs.Path(tempDir.toUri())));
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .primaryKey("a")
                        .option(CONSUMER_ID.key(), "my_consumer")
                        .option(CONSUMER_EXPIRATION_TIME.key(), "1 d")
                        .option(SCAN_MAX_SNAPSHOT_COUNT.key(), "1")
                        .option("bucket", "1")
                        .build();
        Identifier identifier = Identifier.create("default", "t");
        catalog.createDatabase("default", false);
        catalog.createTable(identifier, schema, false);
        this.table = catalog.getTable(identifier);
    }

    private void writeToTable(int a, int b, int c) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.write(GenericRow.of(a, b, c));
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(write.prepareCommit());
        write.close();
        commit.close();
    }

    private List<List<Integer>> readSplit(Split split) throws IOException {
        TableRead read = table.newReadBuilder().newRead();
        List<List<Integer>> result = new ArrayList<>();
        read.createReader(split)
                .forEachRemaining(
                        row ->
                                result.add(
                                        Arrays.asList(
                                                row.getInt(0), row.getInt(1), row.getInt(2))));
        return result;
    }

    @Test
    public void testMonitorSourceWhenIsBoundedIsTrue() throws Exception {
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, true);
        TestingSourceOperator<Split> operator =
                (TestingSourceOperator<Split>)
                        TestingSourceOperator.createTestOperator(
                                source.createReader(new TestingReaderContext()),
                                WatermarkStrategy.noWatermarks(),
                                false);
        AbstractStreamOperatorTestHarness<Split> testHarness =
                new AbstractStreamOperatorTestHarness<>(operator, 1, 1, 0);
        testHarness.open();
        testReadSplit(operator, () -> 1, 1, 1, 1);
    }

    @Test
    public void testMonitorSource() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 1. run first
        OperatorSubtaskState snapshot;
        {
            MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false);
            TestingSourceOperator<Split> operator =
                    (TestingSourceOperator<Split>)
                            TestingSourceOperator.createTestOperator(
                                    source.createReader(new TestingReaderContext()),
                                    WatermarkStrategy.noWatermarks(),
                                    false);
            AbstractStreamOperatorTestHarness<Split> testHarness =
                    new AbstractStreamOperatorTestHarness<>(operator, 1, 1, 0);
            testHarness.open();
            snapshot = testReadSplit(operator, () -> testHarness.snapshot(0, 0), 1, 1, 1);
        }

        // 2. restore from state
        {
            MonitorSource sourceCopy1 = new MonitorSource(table.newReadBuilder(), 10, false, false);
            TestingSourceOperator<Split> operatorCopy1 =
                    (TestingSourceOperator<Split>)
                            TestingSourceOperator.createTestOperator(
                                    sourceCopy1.createReader(new TestingReaderContext()),
                                    WatermarkStrategy.noWatermarks(),
                                    false);
            AbstractStreamOperatorTestHarness<Split> testHarnessCopy1 =
                    new AbstractStreamOperatorTestHarness<>(operatorCopy1, 1, 1, 0);
            testHarnessCopy1.initializeState(snapshot);
            testHarnessCopy1.open();
            testReadSplit(
                    operatorCopy1,
                    () -> {
                        testHarnessCopy1.snapshot(1, 1);
                        testHarnessCopy1.notifyOfCompletedCheckpoint(1);
                        return null;
                    },
                    2,
                    2,
                    2);
        }

        // 3. restore from consumer id
        {
            MonitorSource sourceCopy2 = new MonitorSource(table.newReadBuilder(), 10, false, false);
            TestingSourceOperator<Split> operatorCopy2 =
                    (TestingSourceOperator<Split>)
                            TestingSourceOperator.createTestOperator(
                                    sourceCopy2.createReader(new TestingReaderContext()),
                                    WatermarkStrategy.noWatermarks(),
                                    false);
            AbstractStreamOperatorTestHarness<Split> testHarnessCopy2 =
                    new AbstractStreamOperatorTestHarness<>(operatorCopy2, 1, 1, 0);
            testHarnessCopy2.open();
            testReadSplit(operatorCopy2, () -> null, 3, 3, 3);
        }
    }

    @Test
    public void testMonitorSourceSnapshotLimitRequiresCheckpointing() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        assertThatThrownBy(
                        () -> new FlinkSourceBuilder(table).env(env).sourceBounded(false).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(SCAN_MAX_SNAPSHOT_COUNT.key())
                .hasMessageContaining("checkpoint");
    }

    @Test
    public void testMonitorSourceLimitsSnapshotsUntilCheckpointCompletes() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10);
        DataStream<RowData> dataStream =
                new FlinkSourceBuilder(table).env(env).sourceBounded(false).build();
        SourceTransformation<?, ?, ?> sourceTransformation =
                dataStream.getTransformation().getTransitivePredecessors().stream()
                        .filter(SourceTransformation.class::isInstance)
                        .map(SourceTransformation.class::cast)
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        @SuppressWarnings("unchecked")
        SourceReader<Split, SimpleSourceSplit> reader =
                (SourceReader<Split, SimpleSourceSplit>)
                        sourceTransformation.getSource().createReader(new TestingReaderContext());
        TestingReaderOutput<Split> output = new TestingReaderOutput<>();

        writeToTable(1, 1, 1);
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.getEmittedRecords()).hasSize(1);

        writeToTable(2, 2, 2);
        assertThat(reader.isAvailable()).isNotDone();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.getEmittedRecords()).hasSize(1);

        reader.snapshotState(1L);
        reader.notifyCheckpointComplete(1L);

        assertThat(reader.isAvailable()).isDone();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.getEmittedRecords()).hasSize(2);
    }

    @Test
    public void testCheckpointBeforeSnapshotDoesNotReleaseSnapshotLimit() throws Exception {
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false, 1);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReader(new TestingReaderContext());
        TestingReaderOutput<Split> output = new TestingReaderOutput<>();

        reader.snapshotState(1L);
        writeToTable(1, 1, 1);
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);

        reader.notifyCheckpointComplete(1L);
        assertThat(reader.isAvailable()).isNotDone();

        reader.snapshotState(2L);
        reader.notifyCheckpointComplete(2L);
        assertThat(reader.isAvailable()).isDone();
    }

    @Test
    public void testCompletedCheckpointReleasesCoveredSnapshotCredits() throws Exception {
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false, 2);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReader(new TestingReaderContext());
        TestingReaderOutput<Split> output = new TestingReaderOutput<>();

        writeToTable(1, 1, 1);
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.MORE_AVAILABLE);
        reader.snapshotState(1L);

        writeToTable(2, 2, 2);
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.getEmittedRecords()).hasSize(2);

        reader.notifyCheckpointComplete(1L);
        assertThat(reader.isAvailable()).isDone();

        writeToTable(3, 3, 3);
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.getEmittedRecords()).hasSize(3);
    }

    @Test
    public void testMonitorSourceSnapshotLimitIsOpenAfterRestore() throws Exception {
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false, 1);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReader(new TestingReaderContext());

        writeToTable(1, 1, 1);
        assertThat(reader.pollNext(new TestingReaderOutput<>()))
                .isEqualTo(InputStatus.NOTHING_AVAILABLE);
        List<SimpleSourceSplit> checkpoint = reader.snapshotState(1L);

        MonitorSource restoredSource =
                new MonitorSource(table.newReadBuilder(), 10, false, false, 1);
        SourceReader<Split, SimpleSourceSplit> restoredReader =
                restoredSource.createReader(new TestingReaderContext());
        restoredReader.addSplits(checkpoint);
        assertThat(restoredReader.isAvailable()).isDone();

        writeToTable(2, 2, 2);
        TestingReaderOutput<Split> output = new TestingReaderOutput<>();
        assertThat(restoredReader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.getEmittedRecords()).hasSize(1);
        assertThat(readSplit(output.getEmittedRecords().get(0)))
                .containsExactlyInAnyOrder(Arrays.asList(2, 2, 2));
    }

    @Test
    public void testEmptyScanSchedulesWakeUpOnTimer() throws Exception {
        ManuallyTriggeredScheduledExecutorService timer =
                new ManuallyTriggeredScheduledExecutorService();
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReaderWithTimer(new TestingReaderContext(), timer);
        try {
            assertThat(reader.pollNext(new TestingReaderOutput<>()))
                    .isEqualTo(InputStatus.NOTHING_AVAILABLE);

            // the wait is a queued timer task, not a common-pool worker sleeping through it
            assertThat(reader.isAvailable()).isNotDone();
            List<ScheduledFuture<?>> wakeUps = timer.getAllNonPeriodicScheduledTask();
            assertThat(wakeUps).hasSize(1);
            assertThat(wakeUps.get(0).getDelay(TimeUnit.MILLISECONDS)).isEqualTo(10L);

            timer.triggerNonPeriodicScheduledTasks();

            assertThat(reader.isAvailable()).isDone();
        } finally {
            reader.close();
        }
    }

    @Test
    public void testCloseCancelsPendingWakeUpAndCompletesAvailability() throws Exception {
        ManuallyTriggeredScheduledExecutorService timer =
                new ManuallyTriggeredScheduledExecutorService();
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReaderWithTimer(new TestingReaderContext(), timer);

        assertThat(reader.pollNext(new TestingReaderOutput<>()))
                .isEqualTo(InputStatus.NOTHING_AVAILABLE);
        ScheduledFuture<?> wakeUp = timer.getAllNonPeriodicScheduledTask().get(0);

        reader.close();

        assertThat(wakeUp.isCancelled()).isTrue();
        assertThat(reader.isAvailable()).isDone();
    }

    @Test
    public void testCloseReleasesSnapshotLimit() throws Exception {
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false, 1);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReaderWithTimer(
                        new TestingReaderContext(),
                        new ManuallyTriggeredScheduledExecutorService());

        writeToTable(1, 1, 1);
        assertThat(reader.pollNext(new TestingReaderOutput<>()))
                .isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(reader.isAvailable()).isNotDone();

        reader.close();

        assertThat(reader.isAvailable()).isDone();
    }

    @Test
    public void testStaleWakeUpDoesNotReleaseSnapshotLimit() throws Exception {
        ManuallyTriggeredScheduledExecutorService timer =
                new ManuallyTriggeredScheduledExecutorService();
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false, 1);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReaderWithTimer(new TestingReaderContext(), timer);
        try {
            TestingReaderOutput<Split> output = new TestingReaderOutput<>();

            // an empty scan starts a timed wait
            assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            assertThat(timer.getAllNonPeriodicScheduledTask()).hasSize(1);

            // a restore ends the wait early, so the timer task is now stale
            reader.addSplits(Collections.emptyList());
            assertThat(reader.isAvailable()).isDone();

            // the next snapshot reaches the limit and blocks the reader
            writeToTable(1, 1, 1);
            assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            assertThat(output.getEmittedRecords()).hasSize(1);
            assertThat(reader.isAvailable()).isNotDone();

            // the stale timer must not release the snapshot limit
            timer.triggerNonPeriodicScheduledTasks();
            assertThat(reader.isAvailable()).isNotDone();

            // only a completed checkpoint does
            reader.snapshotState(1L);
            reader.notifyCheckpointComplete(1L);
            assertThat(reader.isAvailable()).isDone();
        } finally {
            reader.close();
        }
    }

    @Test
    public void testEmptyScanWakesUpWithOwnTimer() throws Exception {
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false);
        SourceReader<Split, SimpleSourceSplit> reader =
                source.createReader(new TestingReaderContext());
        try {
            TestingReaderOutput<Split> output = new TestingReaderOutput<>();
            assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            assertThat(reader.isAvailable()).succeedsWithin(Duration.ofSeconds(10));

            assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            assertThat(reader.isAvailable()).succeedsWithin(Duration.ofSeconds(10));
        } finally {
            reader.close();
        }
    }

    @Test
    public void testReadOperator() throws Exception {
        ReadOperator readOperator =
                new ReadOperator(
                        () -> table.newReadBuilder().newRead(), null, null, table.rowType(), false);
        OneInputStreamOperatorTestHarness<Split, RowData> harness =
                new OneInputStreamOperatorTestHarness<>(readOperator);
        harness.setup(
                InternalSerializers.create(
                        RowType.of(new IntType(), new IntType(), new IntType())));
        writeToTable(1, 1, 1);
        writeToTable(2, 2, 2);
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        harness.open();
        for (Split split : splits) {
            harness.processElement(new StreamRecord<>(split));
        }
        ArrayList<Object> values = new ArrayList<>(harness.getOutput());
        assertThat(values)
                .containsExactlyInAnyOrder(
                        new StreamRecord<>(GenericRowData.of(1, 1, 1)),
                        new StreamRecord<>(GenericRowData.of(2, 2, 2)));
    }

    @Test
    public void testReadOperatorWithLimit() throws Exception {
        ReadOperator readOperator =
                new ReadOperator(
                        () -> table.newReadBuilder().newRead(), null, 2L, table.rowType(), false);
        OneInputStreamOperatorTestHarness<Split, RowData> harness =
                new OneInputStreamOperatorTestHarness<>(readOperator);
        harness.setup(
                InternalSerializers.create(
                        RowType.of(new IntType(), new IntType(), new IntType())));
        writeToTable(1, 1, 1);
        writeToTable(2, 2, 2);
        writeToTable(3, 3, 3);
        writeToTable(4, 4, 4);
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        harness.open();
        for (Split split : splits) {
            harness.processElement(new StreamRecord<>(split));
        }
        ArrayList<Object> values = new ArrayList<>(harness.getOutput());

        // ReadOperator limit is enforced on emitted records.
        assertThat(values)
                .containsExactlyInAnyOrder(
                        new StreamRecord<>(GenericRowData.of(1, 1, 1)),
                        new StreamRecord<>(GenericRowData.of(2, 2, 2)));
    }

    @Test
    public void testReadOperatorMetricsRegisterAndUpdate() throws Exception {
        ReadOperator readOperator =
                new ReadOperator(
                        () -> table.newReadBuilder().newRead(), null, null, table.rowType(), false);
        OneInputStreamOperatorTestHarness<Split, RowData> harness =
                new OneInputStreamOperatorTestHarness<>(readOperator);
        harness.setup(
                InternalSerializers.create(
                        RowType.of(new IntType(), new IntType(), new IntType())));
        writeToTable(1, 1, 1);
        writeToTable(2, 2, 2);
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        assertThat(splits.size()).isGreaterThan(0);
        MetricGroup readerOperatorMetricGroup = readOperator.getMetricGroup();
        harness.open();
        assertThat(
                        TestingMetricUtils.getGauge(
                                        readerOperatorMetricGroup, "currentFetchEventTimeLag")
                                .getValue())
                .isEqualTo(-1L);
        assertThat(
                        TestingMetricUtils.getGauge(
                                        readerOperatorMetricGroup, "currentEmitEventTimeLag")
                                .getValue())
                .isEqualTo(-1L);

        Thread.sleep(300L);
        assertThat(
                        (Long)
                                TestingMetricUtils.getGauge(
                                                readerOperatorMetricGroup, "sourceIdleTime")
                                        .getValue())
                .isGreaterThan(299L);

        harness.processElement(new StreamRecord<>(splits.get(0)));
        assertThat(
                        (Long)
                                TestingMetricUtils.getGauge(
                                                readerOperatorMetricGroup,
                                                "currentFetchEventTimeLag")
                                        .getValue())
                .isGreaterThan(0);
        long emitEventTimeLag =
                (Long)
                        TestingMetricUtils.getGauge(
                                        readerOperatorMetricGroup, "currentEmitEventTimeLag")
                                .getValue();
        assertThat(emitEventTimeLag).isGreaterThan(0);

        // wait for a while and read metrics again, metrics should not change
        Thread.sleep(100);
        assertThat(
                        (Long)
                                TestingMetricUtils.getGauge(
                                                readerOperatorMetricGroup,
                                                "currentEmitEventTimeLag")
                                        .getValue())
                .isEqualTo(emitEventTimeLag);

        assertThat(
                        (Long)
                                TestingMetricUtils.getGauge(
                                                readerOperatorMetricGroup, "sourceIdleTime")
                                        .getValue())
                .isGreaterThan(99L)
                .isLessThan(300L);
    }

    private <T> T testReadSplit(
            SourceOperator<Split, ?> operator,
            SupplierWithException<T, Exception> beforeClose,
            int a,
            int b,
            int c)
            throws Exception {
        Throwable[] error = new Throwable[1];
        ArrayBlockingQueue<Split> queue = new ArrayBlockingQueue<>(10);
        AtomicReference<CloseableIterator<Split>> iteratorRef = new AtomicReference<>();

        PushingAsyncDataInput.DataOutput<Split> output =
                new PushingAsyncDataInput.DataOutput<Split>() {
                    @Override
                    public void emitRecord(StreamRecord<Split> streamRecord) {
                        queue.add(streamRecord.getValue());
                    }

                    @Override
                    public void emitWatermark(Watermark watermark) {}

                    @Override
                    public void emitWatermarkStatus(WatermarkStatus watermarkStatus) {}

                    @Override
                    public void emitLatencyMarker(LatencyMarker latencyMarker) {}

                    @Override
                    public void emitRecordAttributes(RecordAttributes recordAttributes) {}

                    // @Override is skipped for compatibility with Flink 1.x.
                    public void emitWatermark(WatermarkEvent watermarkEvent) {}
                };

        writeToTable(a, b, c);

        AtomicBoolean isRunning = new AtomicBoolean(true);
        Thread runner =
                new Thread(
                        () -> {
                            try {
                                while (isRunning.get()) {
                                    operator.emitNext(output);
                                }
                            } catch (Throwable t) {
                                t.printStackTrace();
                                error[0] = t;
                            }
                        });
        runner.start();

        Split split = queue.poll(1, TimeUnit.MINUTES);
        assertThat(readSplit(split)).containsExactlyInAnyOrder(Arrays.asList(a, b, c));

        T t = beforeClose.get();
        CloseableIterator<Split> iterator = iteratorRef.get();
        if (iterator != null) {
            iterator.close();
        }
        isRunning.set(false);
        runner.join();

        assertThat(error[0]).isNull();

        return t;
    }
}
