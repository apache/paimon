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
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static java.util.Collections.emptyList;
import static org.apache.paimon.CoreOptions.BUCKET;
import static org.apache.paimon.CoreOptions.FILE_FORMAT;
import static org.apache.paimon.CoreOptions.PARTITION_MARK_DONE_ACTION;
import static org.apache.paimon.flink.sink.listener.ListenerTestUtils.createMockContext;
import static org.assertj.core.api.Assertions.assertThat;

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
    @ValueSource(booleans = {true, false})
    public void testWaterMarkPartitionMarkDoneWithDatePartition(boolean legacyPartitionName)
            throws Exception {
        Identifier identifier = identifier("T_DATE_" + legacyPartitionName);
        Schema schema =
                Schema.newBuilder()
                        .column("dt", DataTypes.DATE())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .partitionKeys("dt")
                        .primaryKey("dt", "b")
                        .option(PARTITION_MARK_DONE_ACTION.key(), "success-file")
                        .option(FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_AVRO)
                        .option(FlinkConnectorOptions.PARTITION_MARK_DONE_MODE.key(), "watermark")
                        .option(FlinkConnectorOptions.PARTITION_TIME_INTERVAL.key(), "1 d")
                        .option(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE.key(), "15 min")
                        .option(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyy-MM-dd")
                        .option(
                                CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key(),
                                String.valueOf(legacyPartitionName))
                        .option(BUCKET.key(), "1")
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        TableWriteImpl<?> write = table.newWrite("user1");
        TableCommitImpl commit = table.newCommit("user1");
        StoreCommitter committer =
                new StoreCommitter(table, commit, createMockContext(true, false));

        int day1 = (int) LocalDate.of(2025, 3, 1).toEpochDay();
        int day2 = (int) LocalDate.of(2025, 3, 2).toEpochDay();
        String day1Dir = legacyPartitionName ? "20148" : "2025-03-01";
        String day2Dir = legacyPartitionName ? "20149" : "2025-03-02";

        write.write(GenericRow.of(day1, 1, 1));
        ManifestCommittable committable1 =
                new ManifestCommittable(
                        1L,
                        LocalDateTime.parse("2025-03-01T12:00:00.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());
        write.prepareCommit(true, 1L).forEach(committable1::addFileCommittable);
        committer.commit(Collections.singletonList(committable1));
        validatePartitions(table, "dt", emptyList(), Collections.singletonList(day1Dir));

        write.write(GenericRow.of(day2, 1, 1));
        ManifestCommittable committable2 =
                new ManifestCommittable(
                        2L,
                        LocalDateTime.parse("2025-03-02T00:10:00.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());
        write.prepareCommit(true, 2L).forEach(committable2::addFileCommittable);
        committer.commit(Collections.singletonList(committable2));

        // Watermark has not passed day1 + 1d + 15min yet.
        validatePartitions(table, "dt", emptyList(), Arrays.asList(day1Dir, day2Dir));

        write.write(GenericRow.of(day2, 2, 1));
        ManifestCommittable committable3 =
                new ManifestCommittable(
                        3L,
                        LocalDateTime.parse("2025-03-02T00:16:00.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());
        write.prepareCommit(true, 3L).forEach(committable3::addFileCommittable);
        committer.commit(Collections.singletonList(committable3));

        // Watermark passed day1 + 1d + 15min; day1 is marked done, day2 remains pending.
        validatePartitions(
                table,
                "dt",
                Collections.singletonList(day1Dir),
                Collections.singletonList(day2Dir));

        write.close();
        committer.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testWaterMarkDateNullPartitionWithParseableDefaultNotMarkedDone(
            boolean legacyPartitionName) throws Exception {
        Identifier identifier = identifier("T_DATE_NULL_" + legacyPartitionName);
        Schema schema =
                Schema.newBuilder()
                        .column("dt", DataTypes.DATE())
                        .column("v", DataTypes.INT())
                        .partitionKeys("dt")
                        .option(PARTITION_MARK_DONE_ACTION.key(), "success-file")
                        .option(FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_AVRO)
                        .option(FlinkConnectorOptions.PARTITION_MARK_DONE_MODE.key(), "watermark")
                        .option(FlinkConnectorOptions.PARTITION_TIME_INTERVAL.key(), "1 d")
                        .option(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE.key(), "15 min")
                        .option(CoreOptions.PARTITION_TIMESTAMP_PATTERN.key(), "$dt")
                        .option(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyy-MM-dd")
                        .option(CoreOptions.PARTITION_DEFAULT_NAME.key(), "2000-01-01")
                        .option(
                                CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key(),
                                String.valueOf(legacyPartitionName))
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        TableWriteImpl<?> write = table.newWrite("user1");
        TableCommitImpl commit = table.newCommit("user1");
        StoreCommitter committer =
                new StoreCommitter(table, commit, createMockContext(true, false));

        int day1 = (int) LocalDate.of(2025, 3, 1).toEpochDay();
        int day2 = (int) LocalDate.of(2025, 3, 3).toEpochDay();
        String day1Dir = legacyPartitionName ? "20148" : "2025-03-01";
        String day2Dir = legacyPartitionName ? String.valueOf(day2) : "2025-03-03";

        write.write(GenericRow.of(null, 1));
        write.write(GenericRow.of(day1, 2));
        ManifestCommittable committable1 =
                new ManifestCommittable(
                        1L,
                        LocalDateTime.parse("2025-03-01T12:00:00.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());
        write.prepareCommit(true, 1L).forEach(committable1::addFileCommittable);
        committer.commit(Collections.singletonList(committable1));

        write.write(GenericRow.of(day2, 3));
        ManifestCommittable committable2 =
                new ManifestCommittable(
                        2L,
                        LocalDateTime.parse("2025-03-03T00:00:00.00")
                                .atZone(ZoneId.of("UTC"))
                                .toInstant()
                                .toEpochMilli());
        write.prepareCommit(true, 2L).forEach(committable2::addFileCommittable);
        committer.commit(Collections.singletonList(committable2));

        validatePartitions(
                table,
                "dt",
                Collections.singletonList(day1Dir),
                Arrays.asList("2000-01-01", day2Dir));

        write.close();
        committer.close();
    }

    private void validatePartitions(
            FileStoreTable table, List<String> donePartitions, List<String> pendingPartitions)
            throws Exception {
        validatePartitions(table, "a", donePartitions, pendingPartitions);
    }

    private void validatePartitions(
            FileStoreTable table,
            String partitionKey,
            List<String> donePartitions,
            List<String> pendingPartitions)
            throws Exception {
        for (String partition : donePartitions) {
            LocalFileIO fileIO = new LocalFileIO();
            Path successPath =
                    new Path(
                            table.location(),
                            String.format("%s=%s/_SUCCESS", partitionKey, partition));
            SuccessFile successFile = SuccessFile.safelyFromPath(fileIO, successPath);
            assertThat(successFile).isNotNull();
        }

        for (String partition : pendingPartitions) {
            LocalFileIO fileIO = new LocalFileIO();
            Path dir = new Path(table.location(), String.format("%s=%s", partitionKey, partition));
            assertThat(fileIO.exists(dir)).isTrue();
            Path successPath =
                    new Path(
                            table.location(),
                            String.format("%s=%s/_SUCCESS", partitionKey, partition));
            SuccessFile successFile = SuccessFile.safelyFromPath(fileIO, successPath);
            assertThat(successFile).isNull();
        }
    }
}
