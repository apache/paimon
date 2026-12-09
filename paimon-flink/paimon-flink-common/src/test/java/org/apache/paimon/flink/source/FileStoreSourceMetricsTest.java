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

package org.apache.paimon.flink.source;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.source.operator.MonitorSource;
import org.apache.paimon.flink.utils.TestingMetricUtils;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.InnerTableWrite;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.metrics.MetricRegistry;
import org.apache.flink.runtime.metrics.groups.InternalOperatorCoordinatorMetricGroup;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.apache.flink.runtime.metrics.groups.InternalSplitEnumeratorMetricGroup;
import org.apache.flink.runtime.metrics.groups.JobManagerMetricGroup;
import org.apache.flink.runtime.metrics.groups.JobManagerOperatorMetricGroup;
import org.apache.flink.runtime.metrics.util.TestingMetricRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for file store sources with metrics. */
public class FileStoreSourceMetricsTest {
    private FileStoreTable table;
    private FileStoreTable fixBucketTable;
    private TestingSplitEnumeratorContextWithRegisteringGroup context;
    private MetricGroup scanMetricGroup;
    private MetricGroup enumeratorMetricGroup;

    @BeforeEach
    public void before(@TempDir java.nio.file.Path path) throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(path.toString());
        Path fixBucketTablePath = new Path(path.toString(), "fix_bucket");
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        SchemaManager fixBucketSchemaManager =
                new FileSystemSchemaManager(fileIO, fixBucketTablePath);
        TableSchema tableSchema =
                schemaManager.createTable(
                        Schema.newBuilder()
                                .column("a", DataTypes.INT())
                                .column("b", DataTypes.BIGINT())
                                .build());
        TableSchema fixBucketTableSchema =
                fixBucketSchemaManager.createTable(
                        Schema.newBuilder()
                                .column("a", DataTypes.INT())
                                .column("b", DataTypes.BIGINT())
                                .primaryKey("a")
                                .option("bucket", "2")
                                .option("bucket-key", "a")
                                .build());
        table = FileStoreTableFactory.create(fileIO, tablePath, tableSchema);
        fixBucketTable =
                FileStoreTableFactory.create(fileIO, fixBucketTablePath, fixBucketTableSchema);
        context = new TestingSplitEnumeratorContextWithRegisteringGroup(1);
        scanMetricGroup =
                context.metricGroup()
                        .addGroup("paimon")
                        .addGroup("database", table.identifier().getDatabaseName())
                        .addGroup("table", table.name())
                        .addGroup("scan");
        enumeratorMetricGroup = context.metricGroup();
    }

    @Test
    public void staticFileStoreSourceScanMetricsTest() throws Exception {
        writeOnce(table);
        StaticFileStoreSource staticFileStoreSource =
                new StaticFileStoreSource(
                        table.newReadBuilder(),
                        null,
                        1,
                        FlinkConnectorOptions.SplitAssignMode.FAIR,
                        false);
        staticFileStoreSource.restoreEnumerator(context, null);
        assertThat(TestingMetricUtils.getGauge(scanMetricGroup, "lastScannedManifests").getValue())
                .isEqualTo(1L);
        assertThat(
                        TestingMetricUtils.getGauge(scanMetricGroup, "lastScanResultedTableFiles")
                                .getValue())
                .isEqualTo(1L);
    }

    @Test
    public void continuousFileStoreSourceScanMetricsTest() throws Exception {
        writeOnce(table);
        ContinuousFileStoreSource continuousFileStoreSource =
                new ContinuousFileStoreSource(table.newReadBuilder(), table.options(), null);
        ContinuousFileSplitEnumerator enumerator =
                (ContinuousFileSplitEnumerator)
                        continuousFileStoreSource.restoreEnumerator(context, null);
        enumerator.scanNextSnapshot();
        assertThat(TestingMetricUtils.getHistogram(scanMetricGroup, "scanDuration").getCount())
                .isEqualTo(1);
        assertThat(TestingMetricUtils.getGauge(scanMetricGroup, "lastScannedManifests").getValue())
                .isEqualTo(1L);
        assertThat(
                        TestingMetricUtils.getGauge(scanMetricGroup, "lastScanResultedTableFiles")
                                .getValue())
                .isEqualTo(1L);

        writeAgain(table);
        enumerator.scanNextSnapshot();
        assertThat(TestingMetricUtils.getHistogram(scanMetricGroup, "scanDuration").getCount())
                .isEqualTo(2);
        assertThat(TestingMetricUtils.getGauge(scanMetricGroup, "lastScannedManifests").getValue())
                .isEqualTo(1L);
        assertThat(
                        TestingMetricUtils.getGauge(scanMetricGroup, "lastScanResultedTableFiles")
                                .getValue())
                .isEqualTo(1L);
    }

    @Test
    public void monitorSourceScanMetricsTest() throws Exception {
        writeOnce(table);
        MetricListener metrics = new MetricListener();
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false);
        try (SourceReader<Split, SimpleSourceSplit> reader =
                source.createReader(readerContext(metrics))) {
            assertThat(scanGauge(metrics, "lastScannedSnapshotId").getValue()).isZero();
            assertThat(scanGauge(metrics, "lastScannedManifests").getValue()).isZero();
            assertThat(scanDuration(metrics).getCount()).isZero();

            TestingReaderOutput<Split> output = new TestingReaderOutput<>();
            reader.start();
            reader.pollNext(output);
            assertThat(scanGauge(metrics, "lastScannedSnapshotId").getValue()).isEqualTo(1L);
            assertThat(scanGauge(metrics, "lastScannedManifests").getValue()).isEqualTo(1L);
            assertThat(scanGauge(metrics, "lastScanResultedTableFiles").getValue()).isEqualTo(1L);
            assertThat(scanGauge(metrics, "lastScanDuration").getValue())
                    .isGreaterThanOrEqualTo(0L);
            assertThat(scanDuration(metrics).getCount()).isEqualTo(1);

            writeAgain(table);
            reader.pollNext(output);
            assertThat(scanGauge(metrics, "lastScannedSnapshotId").getValue()).isEqualTo(2L);
            assertThat(scanGauge(metrics, "lastScannedManifests").getValue()).isEqualTo(1L);
            assertThat(scanGauge(metrics, "lastScanResultedTableFiles").getValue()).isEqualTo(1L);
            assertThat(scanDuration(metrics).getCount()).isEqualTo(2);
            assertThat(output.getEmittedRecords()).hasSize(2);
        }
    }

    @Test
    public void boundedMonitorSourceScanMetricsTest() throws Exception {
        writeOnce(table);
        writeAgain(table);
        MetricListener metrics = new MetricListener();
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, true);
        try (SourceReader<Split, SimpleSourceSplit> reader =
                source.createReader(readerContext(metrics))) {
            reader.start();
            TestingReaderOutput<Split> output = new TestingReaderOutput<>();
            assertThat(reader.pollNext(output)).isEqualTo(InputStatus.END_OF_INPUT);
            assertThat(scanGauge(metrics, "lastScannedSnapshotId").getValue()).isEqualTo(2L);
            assertThat(scanGauge(metrics, "lastScannedManifests").getValue()).isEqualTo(2L);
            assertThat(scanGauge(metrics, "lastScanResultedTableFiles").getValue()).isEqualTo(2L);
            assertThat(scanDuration(metrics).getCount()).isEqualTo(1);
            assertThat(output.getEmittedRecords()).isNotEmpty();
        }
    }

    @Test
    public void restoredMonitorSourceScanMetricsTest() throws Exception {
        writeOnce(table);
        List<SimpleSourceSplit> checkpoint;
        MonitorSource source = new MonitorSource(table.newReadBuilder(), 10, false, false);
        try (SourceReader<Split, SimpleSourceSplit> reader =
                source.createReader(readerContext(new MetricListener()))) {
            reader.start();
            reader.pollNext(new TestingReaderOutput<>());
            checkpoint = reader.snapshotState(1L);
        }

        writeAgain(table);
        MetricListener metrics = new MetricListener();
        MonitorSource restoredSource = new MonitorSource(table.newReadBuilder(), 10, false, false);
        try (SourceReader<Split, SimpleSourceSplit> reader =
                restoredSource.createReader(readerContext(metrics))) {
            reader.addSplits(checkpoint);
            reader.start();
            assertThat(scanGauge(metrics, "lastScannedSnapshotId").getValue()).isZero();
            assertThat(scanDuration(metrics).getCount()).isZero();

            TestingReaderOutput<Split> output = new TestingReaderOutput<>();
            reader.pollNext(output);
            assertThat(scanGauge(metrics, "lastScannedSnapshotId").getValue()).isEqualTo(2L);
            assertThat(scanGauge(metrics, "lastScannedManifests").getValue()).isEqualTo(1L);
            assertThat(scanGauge(metrics, "lastScanResultedTableFiles").getValue()).isEqualTo(1L);
            assertThat(scanDuration(metrics).getCount()).isEqualTo(1);
            assertThat(output.getEmittedRecords()).hasSize(1);
        }
    }

    @Test
    public void continuousFileStoreFixBucketEnumeratorMetricsTest() throws Exception {
        writeOnce(fixBucketTable);

        ContinuousFileStoreSource continuousFileStoreSource =
                new ContinuousFileStoreSource(
                        fixBucketTable.newReadBuilder(), fixBucketTable.options(), null);
        ContinuousFileSplitEnumerator enumerator =
                (ContinuousFileSplitEnumerator)
                        continuousFileStoreSource.restoreEnumerator(context, null);
        enumerator.start();

        // equal bucketNum when bucket > 0
        assertThat(
                        TestingMetricUtils.getGauge(
                                        enumeratorMetricGroup,
                                        ContinuousFileSplitEnumerator
                                                .SOURCE_PARALLELISM_UPPER_BOUND)
                                .getValue())
                .isEqualTo(2);
    }

    @Test
    public void continuousFileStoreDynBucketEnumeratorMetricsTest() throws Exception {
        writeOnce(table);

        ContinuousFileStoreSource continuousFileStoreSource =
                new ContinuousFileStoreSource(table.newReadBuilder(), table.options(), null);
        ContinuousFileSplitEnumerator enumerator =
                (ContinuousFileSplitEnumerator)
                        continuousFileStoreSource.restoreEnumerator(context, null);
        enumerator.start();

        // equal parallelism when bucket < 0
        assertThat(
                        TestingMetricUtils.getGauge(
                                        enumeratorMetricGroup,
                                        ContinuousFileSplitEnumerator
                                                .SOURCE_PARALLELISM_UPPER_BOUND)
                                .getValue())
                .isEqualTo(ContinuousFileStoreSource.MAX_PARALLELISM_OF_SOURCE);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testUnassignedSplitsMetric(boolean unordered) throws Exception {
        ContinuousFileStoreSource source =
                new ContinuousFileStoreSource(
                        table.newReadBuilder(), table.options(), null, unordered, null);
        try (ContinuousFileSplitEnumerator enumerator =
                (ContinuousFileSplitEnumerator) source.restoreEnumerator(context, null)) {
            enumerator.start();
            Gauge<Long> unassignedSplits =
                    TestingMetricUtils.getGauge(enumeratorMetricGroup, "unassignedSplits");
            assertThat(unassignedSplits).isNotNull();
            assertThat(unassignedSplits.getValue()).isZero();

            writeOnce(table);
            enumerator.processDiscoveredSplits(enumerator.scanNextSnapshot(), null);
            assertThat(unassignedSplits.getValue()).isEqualTo(1L);

            context.registerReader(0, "localhost");
            enumerator.handleSplitRequest(0, "localhost");
            assertThat(context.getSplitAssignments().get(0).getAssignedSplits()).hasSize(1);
            assertThat(unassignedSplits.getValue()).isZero();

            enumerator.addSplitsBack(context.getSplitAssignments().get(0).getAssignedSplits(), 0);
            assertThat(unassignedSplits.getValue()).isEqualTo(1L);

            PendingSplitsCheckpoint checkpoint = enumerator.snapshotState(1L);
            TestingSplitEnumeratorContextWithRegisteringGroup restoredContext =
                    new TestingSplitEnumeratorContextWithRegisteringGroup(1);
            try (ContinuousFileSplitEnumerator restored =
                    (ContinuousFileSplitEnumerator)
                            source.restoreEnumerator(restoredContext, checkpoint)) {
                restored.start();
                Gauge<Long> restoredUnassignedSplits =
                        TestingMetricUtils.getGauge(
                                restoredContext.metricGroup(), "unassignedSplits");
                assertThat(restoredUnassignedSplits.getValue()).isEqualTo(1L);

                restoredContext.registerReader(0, "localhost");
                restored.handleSplitRequest(0, "localhost");
                assertThat(restoredContext.getSplitAssignments().get(0).getAssignedSplits())
                        .hasSize(1);
                assertThat(restoredUnassignedSplits.getValue()).isZero();
            }
        }
    }

    private TestingReaderContext readerContext(MetricListener metrics) {
        return new TestingReaderContext(
                new Configuration(),
                InternalSourceReaderMetricGroup.mock(metrics.getMetricGroup()));
    }

    private Gauge<Long> scanGauge(MetricListener metrics, String name) {
        return metrics.<Long>getGauge(
                        "paimon",
                        "database",
                        table.identifier().getDatabaseName(),
                        "table",
                        table.name(),
                        "scan",
                        name)
                .orElseThrow(AssertionError::new);
    }

    private Histogram scanDuration(MetricListener metrics) {
        return metrics.getHistogram(
                        "paimon",
                        "database",
                        table.identifier().getDatabaseName(),
                        "table",
                        table.name(),
                        "scan",
                        "scanDuration")
                .orElseThrow(AssertionError::new);
    }

    private void writeOnce(FileStoreTable table) throws Exception {
        InnerTableWrite writer = table.newWrite("test");
        TableCommitImpl commit = table.newCommit("test");
        writer.write(GenericRow.of(1, 2L));
        writer.write(GenericRow.of(3, 4L));
        writer.write(GenericRow.of(5, 6L));
        writer.write(GenericRow.of(7, 8L));
        writer.write(GenericRow.of(9, 10L));
        commit.commit(writer.prepareCommit());

        commit.close();
        writer.close();
    }

    private void writeAgain(FileStoreTable table) throws Exception {
        InnerTableWrite writer = table.newWrite("test");
        TableCommitImpl commit = table.newCommit("test");
        writer.write(GenericRow.of(10, 2L));
        writer.write(GenericRow.of(13, 24L));
        writer.write(GenericRow.of(15, 26L));
        writer.write(GenericRow.of(17, 28L));
        writer.write(GenericRow.of(19, 10L));
        commit.commit(writer.prepareCommit());

        commit.close();
        writer.close();
    }

    private class TestingSplitEnumeratorContextWithRegisteringGroup
            extends TestingSplitEnumeratorContext<FileStoreSourceSplit> {
        private final SplitEnumeratorMetricGroup metricGroup;

        public TestingSplitEnumeratorContextWithRegisteringGroup(int parallelism) {
            super(parallelism);
            final JobID jobId = new JobID();
            final JobVertexID jobVertexId = new JobVertexID();
            final OperatorID operatorId = new OperatorID();
            final MetricRegistry registry = TestingMetricRegistry.builder().build();
            JobManagerOperatorMetricGroup jmJobGroup =
                    JobManagerMetricGroup.createJobManagerMetricGroup(registry, "localhost")
                            .addJob(jobId, "myJobName")
                            .getOrAddOperator(jobVertexId, "taskName", operatorId, "opName");
            InternalOperatorCoordinatorMetricGroup operatorCoordinatorMetricGroup =
                    new InternalOperatorCoordinatorMetricGroup(jmJobGroup);
            InternalSplitEnumeratorMetricGroup splitEnumeratorMetricGroup =
                    new InternalSplitEnumeratorMetricGroup(operatorCoordinatorMetricGroup);
            this.metricGroup = splitEnumeratorMetricGroup;
        }

        @Override
        public SplitEnumeratorMetricGroup metricGroup() {
            return this.metricGroup;
        }
    }
}
