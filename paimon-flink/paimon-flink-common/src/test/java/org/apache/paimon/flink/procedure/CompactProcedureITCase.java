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

package org.apache.paimon.flink.procedure;

import org.apache.paimon.Snapshot;
import org.apache.paimon.flink.CatalogITCaseBase;
import org.apache.paimon.flink.action.CompactAction;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.utils.BlockingIterator;
import org.apache.paimon.utils.SlowFileIO;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.StringUtils;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** IT Case for {@link CompactProcedure}. */
public class CompactProcedureITCase extends CatalogITCaseBase {

    // ----------------------- Non-sort Compact -----------------------
    @Test
    public void testCompactSpecifiedBucketRanges() throws Exception {
        sql(
                "CREATE TABLE T ("
                        + " k INT,"
                        + " v INT,"
                        + " PRIMARY KEY (k) NOT ENFORCED"
                        + ") WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '4'"
                        + ")");
        FileStoreTable table = paimonTable("T");

        sql(
                "INSERT INTO T VALUES "
                        + IntStream.range(0, 40)
                                .mapToObj(i -> String.format("(%d, 1)", i))
                                .collect(Collectors.joining(",")));
        sql(
                "INSERT INTO T VALUES "
                        + IntStream.range(40, 80)
                                .mapToObj(i -> String.format("(%d, 2)", i))
                                .collect(Collectors.joining(",")));

        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CALL sys.compact(`table` => 'default.T', compact_strategy => 'full', "
                        + "`buckets` => '0-1')");

        Map<Integer, Integer> filesPerBucket =
                table.newSnapshotReader().read().dataSplits().stream()
                        .collect(
                                Collectors.toMap(
                                        DataSplit::bucket, split -> split.dataFiles().size()));
        assertThat(filesPerBucket.get(0)).isEqualTo(1);
        assertThat(filesPerBucket.get(1)).isEqualTo(1);
        assertThat(filesPerBucket.get(2)).isEqualTo(2);
        assertThat(filesPerBucket.get(3)).isEqualTo(2);
    }

    @Test
    public void testBatchCompact() throws Exception {
        sql(
                "CREATE TABLE T ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING,"
                        + " PRIMARY KEY (k, dt, hh) NOT ENFORCED"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1'"
                        + ")");
        FileStoreTable table = paimonTable("T");

        sql(
                "INSERT INTO T VALUES (1, 100, 15, '20221208'), (1, 100, 16, '20221208'), (1, 100, 15, '20221209')");
        sql(
                "INSERT INTO T VALUES (2, 100, 15, '20221208'), (2, 100, 16, '20221208'), (2, 100, 15, '20221209')");

        checkLatestSnapshot(table, 2, Snapshot.CommitKind.APPEND);

        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        if (random.nextBoolean()) {
            sql(
                    "CALL sys.compact(`table` => 'default.T', partitions => 'dt=20221208,hh=15;dt=20221209,hh=15')");
        } else {
            sql(
                    "CALL sys.compact(`table` => 'default.T', `where` => '(dt=20221208 and hh=15) or (dt=20221209 and hh=15)')");
        }

        checkLatestSnapshot(table, 3, Snapshot.CommitKind.COMPACT);

        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        assertThat(splits.size()).isEqualTo(3);
        for (DataSplit split : splits) {
            if (split.partition().getInt(1) == 15) {
                // compacted
                assertThat(split.dataFiles().size()).isEqualTo(1);
            } else {
                // not compacted
                assertThat(split.dataFiles().size()).isEqualTo(2);
            }
        }
    }

    @Test
    public void testStreamingCompact() throws Exception {
        sql(
                "CREATE TABLE T ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING,"
                        + " PRIMARY KEY (k, dt, hh) NOT ENFORCED"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1',"
                        + " 'changelog-producer' = 'full-compaction',"
                        + " 'full-compaction.delta-commits' = '1',"
                        + " 'continuous.discovery-interval' = '1s'"
                        + ")");
        FileStoreTable table = paimonTable("T");
        BlockingIterator<Row, Row> select = streamSqlBlockIter("SELECT * FROM T");

        sql(
                "INSERT INTO T VALUES (1, 100, 15, '20221208'), (1, 100, 16, '20221208'), (1, 100, 15, '20221209')");
        checkLatestSnapshot(table, 1, Snapshot.CommitKind.APPEND);

        // no full compaction has happened, so plan should be empty
        StreamTableScan scan = table.newReadBuilder().newStreamScan();
        TableScan.Plan plan = scan.plan();
        assertThat(plan.splits()).isEmpty();

        ThreadLocalRandom random = ThreadLocalRandom.current();
        // submit streaming compaction job
        if (random.nextBoolean()) {
            streamSqlIter(
                            "CALL sys.compact(`table` => 'default.T', partitions => 'dt=20221208,hh=15;dt=20221209,hh=15', "
                                    + "options => 'scan.parallelism=1')")
                    .close();
        } else {
            streamSqlIter(
                            "CALL sys.compact(`table` => 'default.T', `where` => '(dt=20221208 and hh=15) or (dt=20221209 and hh=15)', "
                                    + "options => 'scan.parallelism=1')")
                    .close();
        }

        // first full compaction
        assertThat(select.collect(2))
                .containsExactlyInAnyOrder(
                        Row.of(1, 100, 15, "20221208"), Row.of(1, 100, 15, "20221209"));

        // incremental records
        sql(
                "INSERT INTO T VALUES (1, 101, 15, '20221208'), (1, 101, 16, '20221208'), (1, 101, 15, '20221209')");

        // second full compaction
        assertThat(select.collect(4))
                .containsExactlyInAnyOrder(
                        Row.ofKind(RowKind.UPDATE_BEFORE, 1, 100, 15, "20221208"),
                        Row.ofKind(RowKind.UPDATE_AFTER, 1, 101, 15, "20221208"),
                        Row.ofKind(RowKind.UPDATE_BEFORE, 1, 100, 15, "20221209"),
                        Row.ofKind(RowKind.UPDATE_AFTER, 1, 101, 15, "20221209"));

        select.close();
    }

    @Test
    public void testHistoryPartitionCompact() throws Exception {
        sql(
                "CREATE TABLE T ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING,"
                        + " PRIMARY KEY (k, dt, hh) NOT ENFORCED"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1'"
                        + ")");
        FileStoreTable table = paimonTable("T");

        sql(
                "INSERT INTO T VALUES (1, 100, 15, '20221208'), (1, 100, 16, '20221208'), (1, 100, 15, '20221209')");
        sql(
                "INSERT INTO T VALUES (2, 100, 15, '20221208'), (2, 100, 16, '20221208'), (2, 100, 15, '20221209')");

        Thread.sleep(5000);
        sql("INSERT INTO T VALUES (3, 100, 16, '20221208')");

        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);

        sql("CALL sys.compact(`table` => 'default.T', partition_idle_time => '5s')");

        checkLatestSnapshot(table, 4, Snapshot.CommitKind.COMPACT);

        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        assertThat(splits.size()).isEqualTo(3);
        for (DataSplit split : splits) {
            if (split.partition().getInt(1) == 15) {
                // compacted
                assertThat(split.dataFiles().size()).isEqualTo(1);
            } else {
                // not compacted
                assertThat(split.dataFiles().size()).isEqualTo(3);
            }
        }
    }

    @Test
    public void testForceCompactToExternalPath() throws Exception {
        // test for pk table
        String tmpPath = getTempDirPath("external/" + UUID.randomUUID());
        sql(
                "CREATE TABLE Tpk ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING,"
                        + " PRIMARY KEY (k, dt, hh) NOT ENFORCED"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1'"
                        + ")");
        FileStoreTable pkTable = paimonTable("Tpk");

        sql(
                "INSERT INTO Tpk VALUES (1, 100, 15, '20221208'), (1, 100, 16, '20221208'), (1, 100, 15, '20221209')");
        sql(
                "INSERT INTO Tpk VALUES (2, 100, 15, '20221208'), (2, 100, 16, '20221208'), (2, 100, 15, '20221209')");
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CALL sys.compact(`table` => 'default.Tpk',"
                        + " options => 'compaction.force-rewrite-all-files=true,data-file.external-paths=file://%s,data-file.external-paths.strategy=specific-fs,data-file.external-paths.specific-fs=file')",
                tmpPath);
        List<DataSplit> splits = pkTable.newSnapshotReader().read().dataSplits();
        for (DataSplit split : splits) {
            for (DataFileMeta meta : split.dataFiles()) {
                assertThat(meta.externalPath().get().startsWith("file:" + tmpPath)).isTrue();
            }
        }

        // test for append table
        tmpPath = getTempDirPath("external/" + UUID.randomUUID());
        sql(
                "CREATE TABLE Tap ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1',"
                        + " 'bucket-key' = 'k'"
                        + ")");
        FileStoreTable apTable = paimonTable("Tap");

        sql(
                "INSERT INTO Tap VALUES (1, 100, 15, '20221208'), (1, 100, 16, '20221208'), (1, 100, 15, '20221209')");
        sql(
                "INSERT INTO Tap VALUES (2, 100, 15, '20221208'), (2, 100, 16, '20221208'), (2, 100, 15, '20221209')");
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CALL sys.compact(`table` => 'default.Tap',"
                        + " options => 'compaction.force-rewrite-all-files=true,data-file.external-paths=file://%s,data-file.external-paths.strategy=specific-fs,data-file.external-paths.specific-fs=file')",
                tmpPath);
        splits = apTable.newSnapshotReader().read().dataSplits();
        for (DataSplit split : splits) {
            for (DataFileMeta meta : split.dataFiles()) {
                assertThat(meta.externalPath().get().startsWith("file:" + tmpPath)).isTrue();
            }
        }
    }

    // ----------------------- Sort Compact -----------------------

    @Test
    public void testDynamicBucketSortCompact() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        sql(
                "CREATE TABLE T ("
                        + " f0 BIGINT PRIMARY KEY NOT ENFORCED,"
                        + " f1 BIGINT,"
                        + " f2 BIGINT,"
                        + " f3 BIGINT,"
                        + " f4 STRING"
                        + ") WITH ("
                        + " 'write-only' = 'true',"
                        + " 'dynamic-bucket.target-row-num' = '100',"
                        + " 'zorder.var-length-contribution' = '14'"
                        + ")");
        boolean overwriteUpgrade = random.nextBoolean();
        if (!overwriteUpgrade) {
            sql("ALTER TABLE T SET ('overwrite-upgrade' = 'false')");
        }
        FileStoreTable table = paimonTable("T");

        int commitTimes = 20;
        for (int i = 0; i < commitTimes; i++) {
            String value =
                    IntStream.range(0, 100)
                            .mapToObj(
                                    in ->
                                            String.format(
                                                    "(%s, %s, %s, %s, '%s')",
                                                    random.nextLong(),
                                                    random.nextLong(),
                                                    random.nextLong(),
                                                    random.nextLong(),
                                                    StringUtils.randomNumericString(14)))
                            .collect(Collectors.joining(","));

            sql("INSERT INTO T VALUES %s", value);
        }
        checkLatestSnapshot(table, 20, Snapshot.CommitKind.APPEND);

        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CALL sys.compact(`table` => 'default.T', order_strategy => 'zorder', order_by => 'f2,f1')");

        checkLatestSnapshot(table, 21, Snapshot.CommitKind.OVERWRITE);
    }

    // ----------------------- Minor Compact -----------------------

    @Test
    @Timeout(90)
    public void testBatchMinorCompactWaitsForSnapshotExpiryAfterPublishing() throws Exception {
        sql(
                "CREATE CATALOG slow_catalog WITH ('type' = 'paimon', 'warehouse' = '%s://%s')",
                SlowFileIO.SCHEME, getTempDirPath());
        tEnv.useCatalog("slow_catalog");
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T (k INT, dt STRING) PARTITIONED BY (dt) WITH ("
                        + "'bucket' = '1', 'bucket-key' = 'k', 'write-only' = 'true',"
                        + "'compaction.min.file-num' = '2', 'snapshot.num-retained.min' = '1',"
                        + "'snapshot.num-retained.max' = '1', 'snapshot.expire.execution-mode' = 'sync')");
        sql("INSERT INTO T VALUES (1, '20260101')");
        sql("INSERT INTO T VALUES (2, '20260101')");

        FileStoreTable table = paimonTable("T");
        checkLatestSnapshot(table, 2, Snapshot.CommitKind.APPEND);
        List<DataFileMeta> files = table.newSnapshotReader().read().dataSplits().get(0).dataFiles();
        assertThat(files).hasSize(2);
        String oldFile = files.get(0).fileName();

        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, false);
        try (ClusterClient<?> client = MINI_CLUSTER_EXTENSION.createRestClusterClient()) {
            CountDownLatch deleteStarted = new CountDownLatch(1);
            CountDownLatch resumeDelete =
                    SlowFileIO.holdNextDelete(
                            path -> oldFile.equals(path.getName()), deleteStarted);
            JobID jobId;
            try {
                String result =
                        sql("CALL sys.compact(`table` => 'default.T', "
                                        + "partitions => 'dt=20260101', compact_strategy => 'minor')")
                                .get(0)
                                .getFieldAs(0);
                jobId = JobID.fromHexString(result.substring("JobID=".length()));
                assertThat(deleteStarted.await(30, TimeUnit.SECONDS)).isTrue();
                checkLatestSnapshot(table, 3, Snapshot.CommitKind.COMPACT);
                assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(1L);
                assertThat(client.getJobStatus(jobId).get(10, TimeUnit.SECONDS))
                        .isEqualTo(JobStatus.RUNNING);
            } finally {
                resumeDelete.countDown();
            }
            client.requestJobResult(jobId)
                    .get(30, TimeUnit.SECONDS)
                    .toJobExecutionResult(getClass().getClassLoader());
            assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(3L);
        }
    }

    @Test
    public void testBatchMinorCompactStrategy() throws Exception {
        sql(
                "CREATE TABLE T ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING,"
                        + " PRIMARY KEY (k, dt, hh) NOT ENFORCED"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1'"
                        + ")");
        FileStoreTable table = paimonTable("T");
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);

        sql("INSERT INTO T VALUES (1, 100, 15, '20221208'), (1, 100, 16, '20221208')");
        sql("INSERT INTO T VALUES (2, 100, 15, '20221208'), (2, 100, 16, '20221208')");

        checkLatestSnapshot(table, 2, Snapshot.CommitKind.APPEND);

        sql(
                "CALL sys.compact(`table` => 'default.T', compact_strategy => 'minor', "
                        + "options => 'num-sorted-run.compaction-trigger=3')");

        // Due to the limitation of parameter 'num-sorted-run.compaction-trigger' = 3, so compact is
        // not
        // performed.
        checkLatestSnapshot(table, 2, Snapshot.CommitKind.APPEND);

        // Make par-15 has 3 datafile and par-16 has 2 datafile, so par-16 will not be picked out to
        // compact.
        sql("INSERT INTO T VALUES (1, 100, 15, '20221208')");

        sql(
                "CALL sys.compact(`table` => 'default.T', compact_strategy => 'minor', "
                        + "options => 'num-sorted-run.compaction-trigger=3')");

        checkLatestSnapshot(table, 4, Snapshot.CommitKind.COMPACT);

        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        assertThat(splits.size()).isEqualTo(2);
        for (DataSplit split : splits) {
            // Par-16 is not compacted.
            assertThat(split.dataFiles().size())
                    .isEqualTo(split.partition().getInt(1) == 16 ? 2 : 1);
        }
    }

    @Test
    public void testBatchFullCompactStrategy() throws Exception {
        sql(
                "CREATE TABLE T ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING,"
                        + " PRIMARY KEY (k, dt, hh) NOT ENFORCED"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1'"
                        + ")");
        FileStoreTable table = paimonTable("T");
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);

        sql("INSERT INTO T VALUES (1, 100, 15, '20221208'), (1, 100, 16, '20221208')");
        sql("INSERT INTO T VALUES (2, 100, 15, '20221208'), (2, 100, 16, '20221208')");

        checkLatestSnapshot(table, 2, Snapshot.CommitKind.APPEND);

        sql(
                "CALL sys.compact(`table` => 'default.T', compact_strategy => 'full', "
                        + "options => 'num-sorted-run.compaction-trigger=3')");

        checkLatestSnapshot(table, 3, Snapshot.CommitKind.COMPACT);

        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        assertThat(splits.size()).isEqualTo(2);
        for (DataSplit split : splits) {
            // Par-16 is not compacted.
            assertThat(split.dataFiles().size()).isEqualTo(1);
        }
    }

    @Test
    public void testStreamFullCompactStrategy() throws Exception {
        sql(
                "CREATE TABLE T ("
                        + " k INT,"
                        + " v INT,"
                        + " hh INT,"
                        + " dt STRING,"
                        + " PRIMARY KEY (k, dt, hh) NOT ENFORCED"
                        + ") PARTITIONED BY (dt, hh) WITH ("
                        + " 'write-only' = 'true',"
                        + " 'bucket' = '1'"
                        + ")");
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);

        Assertions.assertThatThrownBy(
                        () ->
                                streamSqlIter(
                                                "CALL sys.compact(`table` => 'default.T', compact_strategy => 'full', "
                                                        + "options => 'num-sorted-run.compaction-trigger=3')")
                                        .close())
                .hasMessageContaining(
                        "The full compact strategy is only supported in batch mode. Please add -Dexecution.runtime-mode=BATCH.");
    }

    // ----------------------- Schema Evolution -----------------------

    @Test
    public void testFailWhenSchemaChanged() throws Exception {
        tEnv.executeSql(
                "CREATE TABLE T (\n"
                        + "  pt INT,\n"
                        + "  k INT,\n"
                        + "  v INT,\n"
                        + "  PRIMARY KEY (pt, k) NOT ENFORCED\n"
                        + ") PARTITIONED BY (pt) WITH (\n"
                        + "  'bucket' = '1',\n"
                        + "  'deletion-vectors.enabled' = 'true',\n"
                        + "  'write-only' = 'true'\n"
                        + ")");
        sql("INSERT INTO T VALUES (1, 0, 0), (2, 0, 0)");
        StreamExecutionEnvironment env =
                streamExecutionEnvironmentBuilder()
                        .parallelism(1)
                        .checkpointIntervalMs(100)
                        .build();
        Map<String, String> catalogOptions = new HashMap<>();
        catalogOptions.put("warehouse", path);
        CompactAction action = new CompactAction("default", "T", catalogOptions, new HashMap<>());
        action.withStreamExecutionEnvironment(env);
        action.build();
        JobClient jobClient = env.executeAsync();
        sqlAssertWithRetry(
                "SELECT * FROM T",
                result -> result.containsExactlyInAnyOrder(Row.of(1, 0, 0), Row.of(2, 0, 0)));

        sql("ALTER TABLE T ADD v2 INT");
        sql("INSERT INTO T VALUES (1, 0, 10, 10), (2, 2, 20, 20)");
        // compact job should fail with new schema
        assertThatThrownBy(() -> jobClient.getJobExecutionResult().get())
                .rootCause()
                .hasMessageContaining("has schema id");

        sql("CALL sys.compact(`table` => 'default.T')");
        sqlAssertWithRetry(
                "SELECT * FROM T",
                result ->
                        result.containsExactlyInAnyOrder(
                                Row.of(1, 0, 10, 10), Row.of(2, 0, 0, null), Row.of(2, 2, 20, 20)));
    }

    private void checkLatestSnapshot(
            FileStoreTable table, long snapshotId, Snapshot.CommitKind commitKind) {
        SnapshotManager snapshotManager = table.snapshotManager();
        Snapshot snapshot = snapshotManager.snapshot(snapshotManager.latestSnapshotId());
        assertThat(snapshot.id()).isEqualTo(snapshotId);
        assertThat(snapshot.commitKind()).isEqualTo(commitKind);
    }
}
