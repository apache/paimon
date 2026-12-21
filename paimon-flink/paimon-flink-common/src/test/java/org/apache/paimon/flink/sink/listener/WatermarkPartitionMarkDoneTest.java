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

package org.apache.paimon.flink.sink.listener;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.sink.StoreCommitter;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.partition.file.SuccessFile;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static java.util.Collections.emptyList;
import static org.apache.paimon.CoreOptions.BUCKET;
import static org.apache.paimon.CoreOptions.FILE_FORMAT;
import static org.apache.paimon.CoreOptions.PARTITION_MARK_DONE_ACTION;
import static org.apache.paimon.flink.sink.listener.ListenerTestUtils.createMockContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FlinkConnectorOptions.PartitionMarkDoneActionMode}. */
public class WatermarkPartitionMarkDoneTest extends TableTestBase {
    @Test
    public void testWaterMarkPartitionMarkDone() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.STRING())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .partitionKeys("a")
                        .primaryKey("a", "b")
                        .option(PARTITION_MARK_DONE_ACTION.key(), "success-file")
                        .option(FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_AVRO)
                        .option(FlinkConnectorOptions.PARTITION_MARK_DONE_MODE.key(), "watermark")
                        .option(FlinkConnectorOptions.PARTITION_TIME_INTERVAL.key(), "1 h")
                        .option(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE.key(), "15 min")
                        .option(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyy-MM-dd HH")
                        .option(BUCKET.key(), "1")
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        TableWriteImpl<?> write = table.newWrite("user1");
        TableCommitImpl commit = table.newCommit("user1");
        StoreCommitter committer =
                new StoreCommitter(table, commit, createMockContext(true, false));

        write.write(GenericRow.of(BinaryString.fromString("2025-03-01 12"), 1, 1));
        ManifestCommittable initialCommittable = new ManifestCommittable(1L, Long.MIN_VALUE);
        write.prepareCommit(true, 1L).forEach(initialCommittable::addFileCommittable);
        committer.commit(Collections.singletonList(initialCommittable));
        validatePartitions(table, emptyList(), Collections.singletonList("2025-03-01 12"));

        write.write(GenericRow.of(BinaryString.fromString("2025-03-01 13"), 1, 1));
        write.write(GenericRow.of(BinaryString.fromString("2025-03-01 14"), 1, 1));
        ManifestCommittable committable1 =
                new ManifestCommittable(
                        2L,
                        LocalDateTime.parse("2025-03-01T12:50:30.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());

        write.prepareCommit(true, 2L).forEach(committable1::addFileCommittable);
        committer.commit(Collections.singletonList(committable1));

        // No partition will be marked done.
        validatePartitions(
                table,
                emptyList(),
                Arrays.asList("2025-03-01 12", "2025-03-01 13", "2025-03-01 14"));

        write.write(GenericRow.of(BinaryString.fromString("2025-03-01 15"), 1, 1));
        ManifestCommittable committable2 =
                new ManifestCommittable(
                        3L,
                        LocalDateTime.parse("2025-03-01T14:30:30.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());
        write.prepareCommit(true, 3L).forEach(committable2::addFileCommittable);
        committer.commit(Collections.singletonList(committable2));

        // Partitions before 2025-03-01T13:15 will be marked done.
        validatePartitions(
                table,
                Arrays.asList("2025-03-01 12", "2025-03-01 13"),
                Arrays.asList("2025-03-01 14", "2025-03-01 15"));

        write.write(GenericRow.of(BinaryString.fromString("2025-03-01 16"), 2, 1));
        ManifestCommittable committable3 =
                new ManifestCommittable(
                        4L,
                        LocalDateTime.parse("2025-03-01T16:20:30.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());
        write.prepareCommit(true, 4L).forEach(committable3::addFileCommittable);
        committer.commit(Collections.singletonList(committable3));

        // Partitions before 2025-03-01T15:15 will be marked done.
        validatePartitions(
                table,
                Arrays.asList("2025-03-01 12", "2025-03-01 13", "2025-03-01 14", "2025-03-01 15"),
                Collections.singletonList("2025-03-01 16"));

        committer.close();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "15 min")
    void testPartitionEndTrigger(String idleTime) throws Exception {
        Schema.Builder schema =
                partitionEndSchema()
                        .option(FlinkConnectorOptions.PARTITION_TIME_INTERVAL.key(), "1 h");
        if (idleTime != null) {
            schema.option(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE.key(), idleTime);
        }
        FileStoreTable table = createPartitionedTable(schema);
        String first = "2025-03-01 10";
        String second = "2025-03-01 11";
        long end = Instant.parse("2025-03-01T11:00:00Z").toEpochMilli();
        try (TableWriteImpl<?> write = table.newWrite("user1");
                StoreCommitter committer =
                        new StoreCommitter(
                                table,
                                table.newCommit("user1").ignoreEmptyCommit(false),
                                createMockContext(true, false))) {
            commitFile(write, committer, 1L, first, Long.MIN_VALUE);
            validatePartitions(table, emptyList(), Collections.singletonList(first));

            commitFile(write, committer, 2L, second, end - 1);
            validatePartitions(table, emptyList(), Arrays.asList(first, second));

            commitFile(write, committer, 3L, second, end);
            validatePartitions(table, emptyList(), Arrays.asList(first, second));

            // Neither an empty checkpoint nor a forced empty snapshot evaluates pending partitions.
            Long snapshotId = table.snapshotManager().latestSnapshotId();
            committer.commit(emptyList());
            assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId);
            validatePartitions(table, emptyList(), Arrays.asList(first, second));

            committer.commit(Collections.singletonList(new ManifestCommittable(4L, end + 1)));
            assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId + 1);
            validatePartitions(table, emptyList(), Arrays.asList(first, second));

            // A file in the next partition can advance the watermark for the whole table.
            commitFile(write, committer, 5L, second, end + 1);
            validatePartitions(
                    table, Collections.singletonList(first), Collections.singletonList(second));

            // A late write does not postpone completion until the next watermark.
            long secondEnd = Instant.parse("2025-03-01T12:00:00Z").toEpochMilli();
            commitFile(write, committer, 6L, second, secondEnd + 1);
            validatePartitions(table, Arrays.asList(first, second), emptyList());
        }
    }

    @Test
    void testPartitionEndRequiresTimeInterval() throws Exception {
        FileStoreTable table = createPartitionedTable(partitionEndSchema());
        assertThatThrownBy(() -> createListener(table))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("partition.time-interval");
    }

    @Test
    void testPartitionEndDoesNotEnableProcessTime() throws Exception {
        FileStoreTable table =
                createPartitionedTable(
                        partitionEndSchema()
                                .option(
                                        FlinkConnectorOptions.PARTITION_MARK_DONE_MODE.key(),
                                        "process-time"));
        assertThat(createListener(table)).isEmpty();
    }

    private Optional<PartitionMarkDoneListener> createListener(FileStoreTable table)
            throws Exception {
        return PartitionMarkDoneListener.create(
                getClass().getClassLoader(),
                true,
                false,
                createMockContext(true, false).stateStore(),
                table);
    }

    private Schema.Builder partitionEndSchema() {
        return Schema.newBuilder()
                .column("a", DataTypes.STRING())
                .column("b", DataTypes.INT())
                .partitionKeys("a")
                .primaryKey("a", "b")
                .option(PARTITION_MARK_DONE_ACTION.key(), "success-file")
                .option(FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_AVRO)
                .option(FlinkConnectorOptions.PARTITION_MARK_DONE_MODE.key(), "watermark")
                .option(
                        FlinkConnectorOptions.PARTITION_MARK_DONE_WATERMARK_TRIGGER.key(),
                        "partition-end")
                .option(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyy-MM-dd HH")
                .option(BUCKET.key(), "1");
    }

    private FileStoreTable createPartitionedTable(Schema.Builder schema) throws Exception {
        Identifier identifier = identifier("T");
        catalog.createTable(identifier, schema.build(), true);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private void commitFile(
            TableWriteImpl<?> write,
            StoreCommitter committer,
            long checkpointId,
            String partition,
            long watermark)
            throws Exception {
        write.write(GenericRow.of(BinaryString.fromString(partition), (int) checkpointId));
        ManifestCommittable committable = new ManifestCommittable(checkpointId, watermark);
        write.prepareCommit(true, checkpointId).forEach(committable::addFileCommittable);
        committer.commit(Collections.singletonList(committable));
    }

    private void validatePartitions(
            FileStoreTable table, List<String> donePartitions, List<String> pendingPartitions)
            throws Exception {
        for (String partition : donePartitions) {
            LocalFileIO fileIO = new LocalFileIO();
            Path successPath =
                    new Path(table.location(), String.format("a=%s/_SUCCESS", partition));
            SuccessFile successFile = SuccessFile.safelyFromPath(fileIO, successPath);
            assertThat(successFile).isNotNull();
        }

        for (String partition : pendingPartitions) {
            LocalFileIO fileIO = new LocalFileIO();
            Path dir = new Path(table.location(), String.format("a=%s", partition));
            assertThat(fileIO.exists(dir)).isTrue();
            Path successPath =
                    new Path(table.location(), String.format("a=%s/_SUCCESS", partition));
            SuccessFile successFile = SuccessFile.safelyFromPath(fileIO, successPath);
            assertThat(successFile).isNull();
        }
    }
}
