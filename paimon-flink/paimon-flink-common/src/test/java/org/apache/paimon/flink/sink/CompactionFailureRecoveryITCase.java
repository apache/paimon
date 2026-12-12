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
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.flink.util.MiniClusterWithClientExtension;
import org.apache.paimon.flink.utils.InternalTypeInfo;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.CompactRewriter;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.CloseableIterator;

import org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests restarting a writer after compaction has already failed on the first attempt. */
class CompactionFailureRecoveryITCase {

    @RegisterExtension
    static final MiniClusterWithClientExtension CLUSTER =
            new MiniClusterWithClientExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(1)
                            .build());

    private static final String COMMIT_USER = "writer";
    private static final AtomicInteger FAILED_COMPACTIONS = new AtomicInteger();
    private static final AtomicInteger SUCCESSFUL_ATTEMPT = new AtomicInteger(-1);

    @TempDir java.nio.file.Path tempDir;

    @Test
    @Timeout(45)
    void retryAfterFailedCompactionDuringTaskCleanup() throws Exception {
        LocalFileIO fileIO = new LocalFileIO();
        Path path = new Path(tempDir.resolve("table").toString());
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("k")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key(), "99")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "lookup")
                        .build();
        new FileSystemSchemaManager(fileIO, path).createTable(schema);
        FileStoreTable table = FileStoreTableFactory.create(fileIO, path);
        String spillDir = Files.createDirectory(tempDir.resolve("spill")).toString();
        try (IOManagerImpl ioManager = new IOManagerImpl(spillDir);
                TableWriteImpl<?> writer = table.newWrite("seed").withIOManager(ioManager);
                TableCommitImpl commit = table.newCommit("seed")) {
            writer.write(GenericRow.of(1, 10));
            commit.commit(0, writer.prepareCommit(false, 0));
        }

        List<Split> seedSplits = table.newReadBuilder().newScan().plan().splits();
        FAILED_COMPACTIONS.set(0);
        SUCCESSFUL_ATTEMPT.set(-1);
        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ZERO);
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        BinaryRow row =
                new InternalRowSerializer(table.rowType()).toBinaryRow(GenericRow.of(1, 20));
        env.fromData(InternalTypeInfo.fromRowType(table.rowType()), row)
                .transform("writer", new CommittableTypeInfo(), new FailingWriterFactory(table))
                .transform(
                        "committer",
                        new CommittableTypeInfo(),
                        new CommitterOperatorFactory<Committable, ManifestCommittable>(
                                false,
                                true,
                                COMMIT_USER,
                                context ->
                                        new StoreCommitter(
                                                table,
                                                table.newCommit(context.commitUser()),
                                                context),
                                new NoopCommittableStateManager()))
                .sinkTo(new DiscardingSink<>());
        env.execute();

        assertThat(FAILED_COMPACTIONS.get()).isEqualTo(1);
        assertThat(SUCCESSFUL_ATTEMPT.get()).isEqualTo(1);
        assertRow(table, seedSplits, 10);
        assertRow(table, table.newReadBuilder().newScan().plan().splits(), 20);
    }

    private static void assertRow(FileStoreTable table, List<Split> splits, int value)
            throws Exception {
        try (CloseableIterator<InternalRow> rows =
                new RecordReaderIterator<>(table.newReadBuilder().newRead().createReader(splits))) {
            assertThat(rows.hasNext()).isTrue();
            InternalRow row = rows.next();
            assertThat(row.getInt(0)).isEqualTo(1);
            assertThat(row.getInt(1)).isEqualTo(value);
            assertThat(rows.hasNext()).isFalse();
        }
    }

    private static class FailingWriterFactory extends RowDataStoreWriteOperator.Factory {

        private static final long serialVersionUID = 1L;

        private FailingWriterFactory(FileStoreTable table) {
            super(table, FailingCompactionWrite::new, COMMIT_USER);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T extends StreamOperator<Committable>> T createStreamOperator(
                StreamOperatorParameters<Committable> parameters) {
            return (T)
                    new RowDataStoreWriteOperator(
                            parameters, table, storeSinkWriteProvider, initialCommitUser) {
                        @Override
                        public void processElement(StreamRecord<InternalRow> element)
                                throws Exception {
                            int attempt = getRuntimeContext().getTaskInfo().getAttemptNumber();
                            if (attempt == 0) {
                                ((FailingCompactionWrite) write).failCompaction();
                                throw new IOException("first task attempt failed");
                            }
                            super.processElement(element);
                            SUCCESSFUL_ATTEMPT.set(attempt);
                        }
                    };
        }
    }

    private static class FailingCompactionWrite extends StoreSinkWriteImpl {

        private FailingCompactionWrite(
                FileStoreTable table,
                String commitUser,
                StoreSinkWriteState state,
                IOManager ioManager,
                MemoryPoolFactory memoryPoolFactory,
                MetricGroup metricGroup) {
            super(
                    table,
                    commitUser,
                    state,
                    ioManager,
                    false,
                    false,
                    true,
                    memoryPoolFactory,
                    metricGroup);
        }

        private void failCompaction() throws Exception {
            write.withCompactRewriterFactory(
                    (partition, bucket, delegate) ->
                            new CompactRewriter() {
                                @Override
                                public CompactResult rewrite(
                                        int level,
                                        boolean dropDelete,
                                        List<List<SortedRun>> sections)
                                        throws IOException {
                                    throw compactionFailure();
                                }

                                @Override
                                public CompactResult upgrade(int level, DataFileMeta file)
                                        throws IOException {
                                    throw compactionFailure();
                                }

                                @Override
                                public void close() throws IOException {
                                    delegate.close();
                                }
                            });
            ExecutorService executor = MoreExecutors.newDirectExecutorService();
            try {
                write.withCompactExecutor(executor);
                // Complete the failed future before Flink starts the task failure cleanup.
                write.compact(BinaryRow.EMPTY_ROW, 0, true);
            } finally {
                executor.shutdown();
            }
        }

        private static IOException compactionFailure() {
            FAILED_COMPACTIONS.incrementAndGet();
            return new IOException("injected compaction read failure");
        }
    }
}
