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

import org.apache.paimon.consumer.Consumer;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.CatalogITCaseBase;
import org.apache.paimon.flink.action.ActionBase;
import org.apache.paimon.flink.action.ActionFactory;
import org.apache.paimon.flink.action.ExpireSnapshotsAction;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.utils.SnapshotManager;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** IT Case for {@link ExpireSnapshotsProcedure}. */
public class ExpireSnapshotsProcedureITCase extends CatalogITCaseBase {

    @Test
    public void testExpireSnapshotsProcedure() throws Exception {
        sql(
                "CREATE TABLE word_count ( word STRING PRIMARY KEY NOT ENFORCED, cnt INT)"
                        + " WITH ( 'num-sorted-run.compaction-trigger' = '9999',"
                        + "'write-only' = 'true', 'snapshot.num-retained.min' = '1')");
        FileStoreTable table = paimonTable("word_count");
        SnapshotManager snapshotManager = table.snapshotManager();

        // initially prepare 6 snapshots, expected snapshots (1, 2, 3, 4, 5, 6)
        for (int i = 0; i < 6; ++i) {
            sql("INSERT INTO word_count VALUES ('" + String.valueOf(i) + "', " + i + ")");
        }
        checkSnapshots(snapshotManager, 1, 6);

        // retain_max => 5, expected snapshots (2, 3, 4, 5, 6)
        sql("CALL sys.expire_snapshots(`table` => 'default.word_count', retain_max => 5)");
        checkSnapshots(snapshotManager, 2, 6);

        // older_than => timestamp of snapshot 6, max_deletes => 1, expected snapshots (3, 4, 5, 6)
        Timestamp ts6 = new Timestamp(snapshotManager.latestSnapshot().timeMillis());
        sql(
                "CALL sys.expire_snapshots(`table` => 'default.word_count', older_than => '"
                        + ts6.toString()
                        + "', max_deletes => 1)");
        checkSnapshots(snapshotManager, 3, 6);

        // older_than => timestamp of snapshot 6, retain_min => 3, expected snapshots (4, 5, 6)
        sql(
                "CALL sys.expire_snapshots(`table` => 'default.word_count', older_than => '"
                        + ts6.toString()
                        + "', retain_min => 3)");
        checkSnapshots(snapshotManager, 4, 6);

        // older_than => timestamp + 1 of snapshot 6, expected snapshots (6)
        sql(
                "CALL sys.expire_snapshots(`table`  => 'default.word_count', older_than => '"
                        + new Timestamp(ts6.getTime() + 1)
                        + "')");
        checkSnapshots(snapshotManager, 6, 6);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testExpireSnapshotsAction(boolean forceStartFlinkJob) throws Exception {
        sql(
                "CREATE TABLE word_count ( word STRING PRIMARY KEY NOT ENFORCED, cnt INT)"
                        + " WITH ( 'num-sorted-run.compaction-trigger' = '9999',"
                        + "'write-only' = 'true', 'snapshot.num-retained.min' = '1')");

        FileStoreTable table = paimonTable("word_count");
        StreamExecutionEnvironment env =
                streamExecutionEnvironmentBuilder().streamingMode().build();
        SnapshotManager snapshotManager = table.snapshotManager();

        // initially prepare 6 snapshots, expected snapshots (1, 2, 3, 4, 5, 6)
        for (int i = 0; i < 6; ++i) {
            sql("INSERT INTO word_count VALUES ('" + String.valueOf(i) + "', " + i + ")");
        }
        checkSnapshots(snapshotManager, 1, 6);

        // retain_max => 5, expected snapshots (2, 3, 4, 5, 6)
        createAction(
                        ExpireSnapshotsAction.class,
                        "expire_snapshots",
                        "--warehouse",
                        path,
                        "--database",
                        "default",
                        "--table",
                        "word_count",
                        "--retain_max",
                        "5",
                        "--force_start_flink_job",
                        Boolean.toString(forceStartFlinkJob))
                .withStreamExecutionEnvironment(env)
                .run();
        checkSnapshots(snapshotManager, 2, 6);

        // older_than => timestamp of snapshot 6, max_deletes => 1, expected snapshots (3, 4, 5, 6)
        Timestamp ts6 = new Timestamp(snapshotManager.latestSnapshot().timeMillis());
        createAction(
                        ExpireSnapshotsAction.class,
                        "expire_snapshots",
                        "--warehouse",
                        path,
                        "--database",
                        "default",
                        "--table",
                        "word_count",
                        "--older_than",
                        ts6.toString(),
                        "--max_deletes",
                        "1",
                        "--force_start_flink_job",
                        Boolean.toString(forceStartFlinkJob))
                .withStreamExecutionEnvironment(env)
                .run();
        checkSnapshots(snapshotManager, 3, 6);

        createAction(
                        ExpireSnapshotsAction.class,
                        "expire_snapshots",
                        "--warehouse",
                        path,
                        "--database",
                        "default",
                        "--table",
                        "word_count",
                        "--older_than",
                        ts6.toString(),
                        "--retain_min",
                        "3",
                        "--force_start_flink_job",
                        Boolean.toString(forceStartFlinkJob))
                .withStreamExecutionEnvironment(env)
                .run();
        checkSnapshots(snapshotManager, 4, 6);

        // older_than => timestamp + 1 of snapshot 6, expected snapshots (6)
        createAction(
                        ExpireSnapshotsAction.class,
                        "expire_snapshots",
                        "--warehouse",
                        path,
                        "--database",
                        "default",
                        "--table",
                        "word_count",
                        "--older_than",
                        new Timestamp(ts6.getTime() + 1).toString(),
                        "--force_start_flink_job",
                        Boolean.toString(forceStartFlinkJob))
                .withStreamExecutionEnvironment(env)
                .run();
        checkSnapshots(snapshotManager, 6, 6);
    }

    @Test
    public void testLoadTablePropsFirstAndOptions() throws Exception {
        sql(
                "CREATE TABLE word_count ( word STRING PRIMARY KEY NOT ENFORCED, cnt INT)"
                        + " WITH ( 'num-sorted-run.compaction-trigger' = '9999',"
                        + "'write-only' = 'true', 'snapshot.num-retained.min' = '1', 'snapshot.num-retained.max' = '5')");
        FileStoreTable table = paimonTable("word_count");
        SnapshotManager snapshotManager = table.snapshotManager();

        // initially prepare 6 snapshots, expected snapshots (1, 2, 3, 4, 5, 6)
        for (int i = 0; i < 6; ++i) {
            sql("INSERT INTO word_count VALUES ('" + String.valueOf(i) + "', " + i + ")");
        }
        checkSnapshots(snapshotManager, 1, 6);

        // snapshot.num-retained.max is 5, expected snapshots (2, 3, 4, 5, 6)
        sql("CALL sys.expire_snapshots(`table` => 'default.word_count')");
        checkSnapshots(snapshotManager, 2, 6);

        // older_than => timestamp of snapshot 6, snapshot.expire.limit => 1, expected snapshots (3,
        // 4, 5, 6)
        Timestamp ts6 = new Timestamp(snapshotManager.latestSnapshot().timeMillis());
        sql(
                "CALL sys.expire_snapshots(`table` => 'default.word_count', older_than => '"
                        + ts6.toString()
                        + "', options => 'snapshot.expire.limit=1')");
        checkSnapshots(snapshotManager, 3, 6);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testChangelogRetention(boolean useAction, boolean independentRetention)
            throws Exception {
        sql(
                "CREATE TABLE changelog_retention (id INT PRIMARY KEY NOT ENFORCED, v INT)"
                        + " WITH ('bucket' = '1', 'write-only' = 'true',"
                        + "'changelog-producer' = 'input', 'snapshot.num-retained.min' = '1',"
                        + "'snapshot.num-retained.max' = '1'"
                        + (independentRetention ? ", 'changelog.time-retained' = '7 d'" : "")
                        + ")");
        FileStoreTable table = paimonTable("changelog_retention");
        StreamWriteBuilder builder = table.newStreamWriteBuilder().withCommitUser("test");
        try (StreamTableWrite write = builder.newWrite();
                StreamTableCommit commit = builder.newCommit()) {
            for (int i = 1; i <= 4; i++) {
                write.write(GenericRow.of(i, i * 10));
                commit.commit(i, write.prepareCommit(true, i));
            }
        }
        checkSnapshots(table.snapshotManager(), 1, 4);
        StreamTableScan scan = table.newReadBuilder().newStreamScan();
        scan.restore(1L);
        List<Split> firstChangelog = scan.plan().splits();
        assertThat(readIds(table, firstChangelog)).containsExactly(1);
        if (useAction) {
            createAction(
                            ExpireSnapshotsAction.class,
                            "expire_snapshots",
                            "--warehouse",
                            path,
                            "--database",
                            "default",
                            "--table",
                            "changelog_retention")
                    .run();
        } else {
            sql("CALL sys.expire_snapshots(`table` => 'default.changelog_retention')");
        }
        checkSnapshots(table.snapshotManager(), 4, 4);
        for (Split split : firstChangelog) {
            DataSplit dataSplit = (DataSplit) split;
            for (DataFileMeta file : dataSplit.dataFiles()) {
                assertThat(table.fileIO().exists(new Path(dataSplit.bucketPath(), file.fileName())))
                        .isEqualTo(independentRetention);
            }
        }
        if (independentRetention) {
            assertThat(table.changelogManager().earliestLongLivedChangelogId()).isEqualTo(1);
            assertThat(table.changelogManager().latestLongLivedChangelogId()).isEqualTo(3);
            assertThat(readIds(table, firstChangelog)).containsExactly(1);
            // Re-plan after expiration to verify retained metadata as well as data files.
            StreamTableScan restored = table.newReadBuilder().newStreamScan();
            restored.restore(1L);
            for (int i = 1; i <= 4; i++) {
                assertThat(readIds(table, restored.plan().splits())).containsExactly(i);
            }
        } else {
            assertThat(table.changelogManager().safelyGetAllChangelogs()).isEmpty();
        }
        assertThat(readIds(table, table.newReadBuilder().newScan().plan().splits()))
                .containsExactlyInAnyOrder(1, 2, 3, 4);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testConsumerFenceWithCoupledChangelogLifecycle(boolean useOptions)
            throws Exception {
        sql(
                "CREATE TABLE consumer_fence (id INT, v INT)"
                        + " WITH ('write-only' = 'true', 'snapshot.num-retained.min' = '1',"
                        + "'snapshot.num-retained.max' = '4', 'changelog.num-retained.max' = '4',"
                        + "'consumer.changelog-only' = 'true')");
        for (int i = 1; i <= 6; i++) {
            sql("INSERT INTO consumer_fence VALUES (" + i + ", " + i * 10 + ")");
        }
        FileStoreTable table = paimonTable("consumer_fence");
        checkSnapshots(table.snapshotManager(), 1, 6);
        new ConsumerManager(table.fileIO(), table.location())
                .resetConsumer("my_consumer", new Consumer(2));

        // Both forms decouple changelogs only for this expiration. The stored lifecycle is
        // coupled, so readers cannot fall back to changelogs and the consumer must still fence.
        if (useOptions) {
            sql(
                    "CALL sys.expire_snapshots(`table` => 'default.consumer_fence',"
                            + " options => 'snapshot.num-retained.max=1')");
        } else {
            sql(
                    "CALL sys.expire_snapshots(`table` => 'default.consumer_fence',"
                            + " retain_max => 1)");
        }

        table = paimonTable("consumer_fence");
        checkSnapshots(table.snapshotManager(), 2, 6);
        StreamTableScan scan = table.newReadBuilder().newStreamScan();
        scan.restore(2L);
        assertThat(readIds(table, scan.plan().splits())).containsExactly(2);
    }

    @Test
    public void testConsumerFenceWithCoupledBranchLifecycle() throws Exception {
        sql(
                "CREATE TABLE branch_fence (id INT, v INT)"
                        + " WITH ('write-only' = 'true', 'snapshot.num-retained.min' = '1',"
                        + "'snapshot.num-retained.max' = '4', 'changelog.num-retained.max' = '4',"
                        + "'consumer.changelog-only' = 'true')");
        sql("CALL sys.create_branch('default.branch_fence', 'dev')");
        for (int i = 1; i <= 6; i++) {
            sql("INSERT INTO `branch_fence$branch_dev` VALUES (" + i + ", " + i * 10 + ")");
        }
        // only the main branch decouples changelogs, the dev branch keeps the coupled lifecycle
        sql("ALTER TABLE branch_fence SET ('snapshot.num-retained.max' = '1')");
        FileStoreTable dev = paimonTable("branch_fence$branch_dev");
        checkSnapshots(dev.snapshotManager(), 1, 6);
        new ConsumerManager(dev.fileIO(), dev.location(), "dev")
                .resetConsumer("my_consumer", new Consumer(2));

        sql(
                "CALL sys.expire_snapshots(`table` => 'default.branch_fence',"
                        + " options => 'branch=dev,snapshot.num-retained.max=1')");

        dev = paimonTable("branch_fence$branch_dev");
        checkSnapshots(dev.snapshotManager(), 2, 6);
    }

    private List<Integer> readIds(FileStoreTable table, List<Split> splits) throws IOException {
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newReadBuilder().newRead().createReader(splits)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    protected void checkSnapshots(SnapshotManager sm, int earliest, int latest) throws IOException {
        assertThat(sm.snapshotCount()).isEqualTo(latest - earliest + 1);
        assertThat(sm.earliestSnapshotId()).isEqualTo(earliest);
        assertThat(sm.latestSnapshotId()).isEqualTo(latest);
    }

    private <T extends ActionBase> T createAction(Class<T> clazz, String... args) {
        return ActionFactory.createAction(args)
                .filter(clazz::isInstance)
                .map(clazz::cast)
                .orElseThrow(() -> new RuntimeException("Failed to create action"));
    }
}
