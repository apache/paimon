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

package org.apache.paimon.flink.compact;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.source.FileStoreSourceReaderTest;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.system.RowTrackingTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.ExecutorThreadFactory;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.apache.paimon.operation.metrics.CompactionMetrics.AVG_COMPACTION_TIME;
import static org.apache.paimon.operation.metrics.CompactionMetrics.COMPACTION_COMPLETED_COUNT;
import static org.apache.paimon.operation.metrics.CompactionMetrics.COMPACTION_QUEUED_COUNT;
import static org.apache.paimon.operation.metrics.CompactionMetrics.COMPACTION_THREAD_BUSY;
import static org.apache.paimon.operation.metrics.CompactionMetrics.COMPACTION_TOTAL_COUNT;

/** Test for {@link AppendTableCompactor}. */
public class AppendTableCompactorTest {

    @TempDir private Path dir;
    private String tableName = "Orders1";
    private String dataBaseName = "my_db";
    private Catalog catalog;

    @Test
    public void testGaugeCollection() throws Exception {
        createTable();
        ExecutorService executorService =
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory(
                                Thread.currentThread().getName() + "-append-only-compact-worker"));
        Map<String, Gauge> gaugeMap = new HashMap<>();
        Map<String, Counter> counterMap = new HashMap<>();
        AppendTableCompactor unawareBucketCompactor =
                new AppendTableCompactor(
                        (FileStoreTable) catalog.getTable(identifier()),
                        "10086",
                        () -> executorService,
                        new FileStoreSourceReaderTest.DummyMetricGroup() {
                            @Override
                            public <T, G extends Gauge<T>> G gauge(String name, G gauge) {
                                gaugeMap.put(name, gauge);
                                return null;
                            }

                            @Override
                            public MetricGroup addGroup(String name) {
                                return this;
                            }

                            @Override
                            public MetricGroup addGroup(String key, String value) {
                                return this;
                            }

                            @Override
                            public Counter counter(String name) {
                                SimpleCounter counter = new SimpleCounter();
                                counterMap.put(name, counter);
                                return counter;
                            }
                        },
                        false);

        for (int i = 0; i < 320; i++) {
            unawareBucketCompactor.processElement(new MockCompactTask());
            Thread.sleep(250);
        }

        double compactionThreadBusy = (double) gaugeMap.get(COMPACTION_THREAD_BUSY).getValue();
        double compactionAvgTime = (double) gaugeMap.get(AVG_COMPACTION_TIME).getValue();
        long compactionsCompletedCount = counterMap.get(COMPACTION_COMPLETED_COUNT).getCount();
        long compactionsTotalCount = counterMap.get(COMPACTION_TOTAL_COUNT).getCount();
        long compactionsQueuedCount = counterMap.get(COMPACTION_QUEUED_COUNT).getCount();

        Assertions.assertThat(compactionThreadBusy).isGreaterThan(45).isLessThan(55);
        Assertions.assertThat(compactionAvgTime).isGreaterThan(120).isLessThan(140);
        Assertions.assertThat(compactionsCompletedCount).isEqualTo(320L);
        Assertions.assertThat(compactionsTotalCount).isEqualTo(320L);
        Assertions.assertThat(compactionsQueuedCount).isEqualTo(0L);
    }

    @Test
    public void testRowTrackingAfterSchemaRefresh() throws Exception {
        getCatalog().createDatabase(dataBaseName, true);
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier());
        FileStoreTable compactTable =
                table.copy(Collections.singletonMap(CoreOptions.TARGET_FILE_SIZE.key(), "1 b"));
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AppendTableCompactor compactor =
                new AppendTableCompactor(compactTable, "compact", () -> executor, null, true);
        try {
            appendRows(table, 0, 1);
            catalog.alterTable(identifier(), SchemaChange.renameColumn("id", "new_id"), false);
            table = table.copyWithLatestSchema();

            // Roll after a file spanning both snapshots, leaving one row from snapshot 2.
            appendRows(table, 1, RollingFileWriter.CHECK_ROLLING_RECORD_CNT);
            RowTrackingTable tracked = new RowTrackingTable(table);
            List<InternalRow> before = readTrackedRows(tracked);
            List<DataFileMeta> files =
                    table.store().newScan().plan().files().stream()
                            .map(ManifestEntry::file)
                            .sorted(Comparator.comparingLong(DataFileMeta::nonNullFirstRowId))
                            .collect(Collectors.toList());
            AppendCompactTask task = new AppendCompactTask(BinaryRow.EMPTY_ROW, files);
            compactor.tryRefreshWrite(task.compactBefore());
            compactor.processElement(task);
            List<Committable> committables = compactor.prepareCommit(true, 1L);
            Assertions.assertThat(committables).hasSize(1);
            try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
                commit.commit(Collections.singletonList(committables.get(0).commitMessage()));
            }

            long schemaId = table.schema().id();
            Assertions.assertThat(task.compactAfter())
                    .extracting(
                            DataFileMeta::schemaId,
                            DataFileMeta::minSequenceNumber,
                            DataFileMeta::maxSequenceNumber)
                    .containsExactly(
                            Assertions.tuple(schemaId, 1L, 2L), Assertions.tuple(schemaId, 2L, 2L));
            Assertions.assertThat(readTrackedRows(tracked))
                    .containsExactlyInAnyOrderElementsOf(before);
        } finally {
            executor.shutdownNow();
            compactor.close();
        }
    }

    private void appendRows(FileStoreTable table, int start, int count) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < count; i++) {
                write.write(GenericRow.of(start + i));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private List<InternalRow> readTrackedRows(RowTrackingTable table) throws IOException {
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        table.newRead()
                .createReader(table.newScan().plan())
                .forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }

    protected Catalog getCatalog() {
        if (catalog == null) {
            Options options = new Options();
            options.set(
                    CatalogOptions.WAREHOUSE,
                    new org.apache.paimon.fs.Path(dir.toString()).toUri().toString());
            catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        }
        return catalog;
    }

    protected void createTable() throws Exception {
        getCatalog().createDatabase(dataBaseName, true);
        getCatalog().createTable(identifier(), schema(), true);
    }

    protected Identifier identifier() {
        return Identifier.create(dataBaseName, tableName);
    }

    protected static Schema schema() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.INT());
        schemaBuilder.column("f2", DataTypes.SMALLINT());
        schemaBuilder.column("f3", DataTypes.STRING());
        schemaBuilder.column("f4", DataTypes.DOUBLE());
        schemaBuilder.column("f5", DataTypes.CHAR(100));
        schemaBuilder.column("f6", DataTypes.VARCHAR(100));
        schemaBuilder.column("f7", DataTypes.BOOLEAN());
        schemaBuilder.column("f8", DataTypes.DATE());
        schemaBuilder.column("f10", DataTypes.TIMESTAMP(9));
        schemaBuilder.column("f11", DataTypes.DECIMAL(10, 2));
        schemaBuilder.column("f12", DataTypes.BYTES());
        schemaBuilder.column("f13", DataTypes.FLOAT());
        schemaBuilder.column("f14", DataTypes.BINARY(10));
        schemaBuilder.column("f15", DataTypes.VARBINARY(10));
        return schemaBuilder.build();
    }

    /** Mock compaction task for test. */
    private static class MockCompactTask extends AppendCompactTask {

        public MockCompactTask() {
            super(BinaryRow.EMPTY_ROW, Collections.emptyList());
        }

        @Override
        public CommitMessage doCompact(FileStoreTable table, BaseAppendFileStoreWrite write)
                throws Exception {
            Thread.sleep(125);
            return null;
        }
    }
}
