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

package org.apache.paimon.utils;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.PartitionModification;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;
import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** Test for {@link PartitionStatisticsReporter}. */
public class PartitionStatisticsReporterTest {

    @TempDir java.nio.file.Path tempDir;

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true"})
    public void testReportAction(boolean primaryKey, boolean dataEvolution) throws Exception {
        Path tablePath = new Path(tempDir.toString(), "table");
        SchemaManager schemaManager = new FileSystemSchemaManager(LocalFileIO.create(), tablePath);
        Map<String, String> options = Maps.newHashMap();
        if (primaryKey) {
            options.put("bucket", "1");
        }
        if (dataEvolution) {
            options.put("row-tracking.enabled", "true");
            options.put("data-evolution.enabled", "true");
        }
        Schema schema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "c1", DataTypes.STRING()),
                                new DataField(1, "c2", DataTypes.STRING()),
                                new DataField(2, "c3", DataTypes.STRING())),
                        Collections.singletonList("c1"),
                        primaryKey ? Lists.newArrayList("c1", "c2") : Collections.emptyList(),
                        options,
                        "");
        schemaManager.createTable(schema);

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        BatchTableWrite writer = table.newBatchWriteBuilder().newWrite();
        writer.write(
                GenericRow.of(
                        BinaryString.fromString("a"),
                        BinaryString.fromString("a"),
                        BinaryString.fromString("a")));
        writer.write(
                GenericRow.of(
                        BinaryString.fromString("a"),
                        BinaryString.fromString("c"),
                        BinaryString.fromString("c")));
        writer.write(
                GenericRow.of(
                        BinaryString.fromString("b"),
                        BinaryString.fromString("a"),
                        BinaryString.fromString("a")));
        List<CommitMessage> messages = writer.prepareCommit();
        BatchTableCommit committer = table.newBatchWriteBuilder().newCommit();
        committer.commit(messages);
        AtomicBoolean closed = new AtomicBoolean(false);
        Map<String, PartitionStatistics> partitionParams = Maps.newHashMap();

        PartitionModification partitionModification =
                new PartitionModification() {

                    @Override
                    public void createPartitions(List<Map<String, String>> partitions) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void dropPartitions(List<Map<String, String>> partitions) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void alterPartitions(List<PartitionStatistics> partitions) {
                        partitions.forEach(
                                partition ->
                                        partitionParams.put(
                                                PartitionPathUtils.generatePartitionPath(
                                                        partition.spec(),
                                                        table.rowType()
                                                                .project(table.partitionKeys()),
                                                        false),
                                                partition));
                    }

                    @Override
                    public void close() {
                        closed.set(true);
                    }
                };

        FileStoreTable reportingTable = spy(table);
        SnapshotReader reader = spy(table.newSnapshotReader());
        doReturn(reader).when(reportingTable).newSnapshotReader();
        PartitionModification modification = spy(partitionModification);
        PartitionStatisticsReporter action =
                new PartitionStatisticsReporter(reportingTable, modification);
        long time = 1729598544974L;
        action.report("c1=a/", time);
        assertThat(partitionParams).containsKey("c1=a/");
        PartitionStatistics stats = partitionParams.get("c1=a/");
        assertThat(stats.spec()).containsEntry("c1", "a");
        assertThat(stats.recordCount()).isEqualTo(2);
        assertThat(stats.fileSizeInBytes()).isGreaterThan(0); // fileSizeInBytes
        assertThat(stats.fileCount()).isEqualTo(1);
        assertThat(stats.lastFileCreationTime()).isEqualTo(1729598544974L);
        assertThat(stats.totalBuckets()).isEqualTo(primaryKey ? 1 : -1);

        if (dataEvolution) {
            updateColumn(table, stats.spec());
        }
        Map<String, Long> requested = Maps.newHashMap();
        requested.put("c1=a/", time);
        requested.put("c1=b/", time + 1);
        requested.put("c1=empty/", time + 2);
        partitionParams.clear();
        action.report(requested);
        action.report(Collections.emptyMap());
        verify(reader, times(2)).partitionEntries();
        verify(reader, never()).read();
        verify(modification, times(2)).alterPartitions(anyList());
        assertThat(partitionParams).hasSize(3);
        PartitionStatistics reported = partitionParams.get("c1=a/");
        if (dataEvolution) {
            // The previous reporter summed physical files, including overlapping column files.
            DataSplit split = readPartition(table, stats.spec());
            assertThat(split.mergedRowCount()).hasValue(2);
            assertThat(split.rowCount()).isEqualTo(4);
            assertThat(reported.recordCount()).isEqualTo(split.rowCount());
            assertThat(reported.fileCount()).isEqualTo(split.dataFiles().size());
            assertThat(reported.fileSizeInBytes())
                    .isEqualTo(split.dataFiles().stream().mapToLong(DataFileMeta::fileSize).sum());
            assertThat(reported.totalBuckets()).isEqualTo(split.totalBuckets());
        } else {
            assertThat(reported.recordCount()).isEqualTo(2);
        }
        assertThat(partitionParams.get("c1=b/").recordCount()).isEqualTo(1);
        assertThat(partitionParams.get("c1=b/").lastFileCreationTime()).isEqualTo(time + 1);
        PartitionStatistics empty = partitionParams.get("c1=empty/");
        assertThat(empty.fileCount()).isZero();
        assertThat(empty.recordCount()).isZero();
        assertThat(empty.fileSizeInBytes()).isZero();
        assertThat(empty.lastFileCreationTime()).isEqualTo(time + 2);
        action.close();
        assertThat(closed).isTrue();
    }

    private static DataSplit readPartition(FileStoreTable table, Map<String, String> spec) {
        List<DataSplit> splits =
                table.newSnapshotReader().withPartitionFilter(spec).read().dataSplits();
        assertThat(splits).hasSize(1);
        return splits.get(0);
    }

    private static void updateColumn(FileStoreTable table, Map<String, String> spec)
            throws Exception {
        long firstRowId = readPartition(table, spec).dataFiles().get(0).nonNullFirstRowId();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(table.rowType().project(Arrays.asList("c1", "c3")));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 2; i++) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(spec.get("c1")),
                                BinaryString.fromString("updated")));
            }
            List<CommitMessage> updates = write.prepareCommit();
            for (CommitMessage update : updates) {
                ((CommitMessageImpl) update)
                        .newFilesIncrement()
                        .newFiles()
                        .replaceAll(file -> file.assignFirstRowId(firstRowId));
            }
            commit.commit(updates);
        }
    }
}
