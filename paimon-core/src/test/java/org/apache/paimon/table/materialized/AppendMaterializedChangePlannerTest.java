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

package org.apache.paimon.table.materialized;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.RefreshState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for incremental snapshot planning of ordinary append sources. */
class AppendMaterializedChangePlannerTest extends TableTestBase {

    @Test
    void readsOnlyAddsThroughThePinnedCompaction() throws Exception {
        AppendOnlyFileStoreTable table = createSource();
        write(table, GenericRow.of(1));
        long start = latest(table).id();
        write(table, GenericRow.of(2), GenericRow.of(2));
        long appended = latest(table).id();

        List<DataFileMeta> files =
                table.newScan().plan().splits().stream()
                        .map(split -> (DataSplit) split)
                        .flatMap(split -> split.dataFiles().stream())
                        .collect(Collectors.toList());
        BaseAppendFileStoreWrite writer = table.store().newWrite("compact");
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new AppendCompactTask(BinaryRow.EMPTY_ROW, files)
                                    .doCompact(table, writer)));
        } finally {
            writer.close();
        }

        assertThat(latest(table).commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(readAdds(source(table, appended))).isEmpty();
        MaterializedSource pinned = source(table, start);
        write(table, GenericRow.of(3));
        assertThat(readAdds(pinned)).containsExactly(2, 2);
    }

    @Test
    void readsCurrentRowsAfterAnEmptyPosition() throws Exception {
        FileStoreTable table = createSource();
        assertThat(readAdds(source(table, 0))).isEmpty();
        write(table, GenericRow.of(1));
        overwrite(table, 2);
        assertThat(readAdds(source(table, 0))).containsExactly(2);
    }

    @Test
    void requiresRebuildIfHistoryContainsAnOverwrite() throws Exception {
        FileStoreTable table = createSource();
        write(table, GenericRow.of(1));
        long start = latest(table).id();
        overwrite(table, 2);
        write(table, GenericRow.of(3));
        assertThat(AppendMaterializedChangePlanner.plan(source(table, start))).isEmpty();
    }

    @Test
    void findsEveryPartitionChangedBetweenThePinnedSnapshots() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("value", DataTypes.INT())
                        .column("p", DataTypes.INT())
                        .partitionKeys("p")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(10, 1), GenericRow.of(20, 2), GenericRow.of(30, 3));
        long start = latest(table).id();
        overwrite(table, Collections.singletonMap("p", "1"), GenericRow.of(11, 1));
        write(table, GenericRow.of(40, 4));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.truncatePartitions(
                    Collections.singletonList(Collections.singletonMap("p", "3")));
        }
        MaterializedSource pinned = source(table, start);
        write(table, GenericRow.of(50, 5));

        AppendMaterializedChangePlanner.Changes changes =
                AppendMaterializedChangePlanner.plan(pinned).orElseThrow(AssertionError::new);
        assertThat(changes.appendedSplits).isEmpty();
        assertThat(partitions(pinned.before(), changes.affected)).containsExactlyInAnyOrder(1, 3);
        assertThat(partitions(pinned.after(), changes.affected)).containsExactlyInAnyOrder(1, 4);
        assertThat(partitions(pinned.before(), changes.remaining)).containsExactly(2);
        assertThat(partitions(pinned.after(), changes.remaining)).containsExactly(2);
    }

    @Test
    void requiresRebuildIfAnIntermediateSnapshotIsMissing() throws Exception {
        FileStoreTable table = createSource();
        write(table, GenericRow.of(1));
        long start = latest(table).id();
        write(table, GenericRow.of(2));
        long missing = latest(table).id();
        write(table, GenericRow.of(3));
        table.snapshotManager().deleteSnapshot(missing);
        assertThat(AppendMaterializedChangePlanner.plan(source(table, start))).isEmpty();
    }

    @Test
    void requiresRebuildAcrossSchemaVersions() throws Exception {
        FileStoreTable table = createSource();
        write(table, GenericRow.of(1));
        long start = latest(table).id();
        catalog.alterTable(identifier(), SchemaChange.addColumn("extra", DataTypes.INT()), false);
        FileStoreTable evolved = getTableDefault();
        write(evolved, GenericRow.of(2, 10));
        assertThat(AppendMaterializedChangePlanner.plan(source(evolved, start))).isEmpty();
    }

    private AppendOnlyFileStoreTable createSource() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("value", DataTypes.INT())
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .build(),
                false);
        return (AppendOnlyFileStoreTable) getTableDefault();
    }

    private static void overwrite(FileStoreTable table, int value) throws Exception {
        overwrite(table, Collections.emptyMap(), GenericRow.of(value));
    }

    private static void overwrite(
            FileStoreTable table, Map<String, String> partition, InternalRow row) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite(partition);
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    private static List<Integer> partitions(FileStoreTable table, PartitionPredicate filter) {
        return table.newReadBuilder().withPartitionFilter(filter).newScan().plan().splits().stream()
                .map(split -> ((DataSplit) split).partition().getInt(0))
                .distinct()
                .collect(Collectors.toList());
    }

    private static MaterializedSource source(FileStoreTable table, long start) {
        return new MaterializedSource(
                table,
                Collections.singletonList("value"),
                new RefreshState(Collections.singletonMap(table.name(), start)));
    }

    private static List<Integer> readAdds(MaterializedSource source) throws Exception {
        List<Split> splits =
                AppendMaterializedChangePlanner.plan(source)
                        .orElseThrow(AssertionError::new)
                        .appendedSplits;
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = source.input.newRead().createReader(splits)) {
            reader.forEachRemaining(row -> values.add(row.getInt(0)));
        }
        return values;
    }

    private static Snapshot latest(FileStoreTable table) {
        return table.snapshotManager().latestSnapshot();
    }
}
