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

package org.apache.paimon.flink.dataevolution;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MergeIntoUpdateChecker}. */
class MergeIntoUpdateCheckerTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    void testEmptyAffectedPartitionsSkipsSnapshotCheck() throws Exception {
        FileStoreTable table = createTable("THROW_ERROR");
        MergeIntoUpdateChecker operator =
                new MergeIntoUpdateChecker(table, Collections.singleton("name"), 0L);
        try (OneInputStreamOperatorTestHarness<Committable, Committable> harness =
                new OneInputStreamOperatorTestHarness<>(
                        operator,
                        new CommittableTypeInfo().createSerializer(new ExecutionConfig()))) {
            harness.open();
            harness.endInput();
            assertThat(harness.extractOutputValues()).isEmpty();
        }
    }

    @Test
    void testDroppedIndexedColumnDoesNotFailUnrelatedUpdate() throws Exception {
        FileStoreTable table = createTable("THROW_ERROR");
        writeRow(table, 1, "a", "t1");
        commitGlobalIndex(table, "btree", "idx-tag", 2, null);

        SchemaManager schemaManager =
                new FileSystemSchemaManager(LocalFileIO.create(), table.location());
        schemaManager.commitChanges(SchemaChange.dropColumn("tag"));
        FileStoreTable evolved =
                FileStoreTableFactory.create(LocalFileIO.create(), table.location());

        long baseSnapshot = evolved.latestSnapshot().get().id();
        MergeIntoUpdateChecker operator =
                new MergeIntoUpdateChecker(evolved, Collections.singleton("name"), baseSnapshot);
        try (OneInputStreamOperatorTestHarness<Committable, Committable> harness =
                new OneInputStreamOperatorTestHarness<>(
                        operator,
                        new CommittableTypeInfo().createSerializer(new ExecutionConfig()))) {
            harness.open();
            harness.processElement(new StreamRecord<>(dummyCommittable()));
            harness.endInput();
            assertThat(harness.extractOutputValues()).hasSize(1);
        }
    }

    @Test
    void testCompositeIndexWithDroppedExtraColumnThrowsCleanConflict() throws Exception {
        FileStoreTable table = createTable("THROW_ERROR");
        writeRow(table, 1, "a", "t1");
        commitGlobalIndex(table, "btree", "idx-composite", 1, new int[] {2});

        SchemaManager schemaManager =
                new FileSystemSchemaManager(LocalFileIO.create(), table.location());
        schemaManager.commitChanges(SchemaChange.dropColumn("tag"));
        FileStoreTable evolved =
                FileStoreTableFactory.create(LocalFileIO.create(), table.location());

        long baseSnapshot = evolved.latestSnapshot().get().id();
        MergeIntoUpdateChecker operator =
                new MergeIntoUpdateChecker(evolved, Collections.singleton("name"), baseSnapshot);
        try (OneInputStreamOperatorTestHarness<Committable, Committable> harness =
                new OneInputStreamOperatorTestHarness<>(
                        operator,
                        new CommittableTypeInfo().createSerializer(new ExecutionConfig()))) {
            harness.open();
            harness.processElement(new StreamRecord<>(dummyCommittable()));
            assertThatThrownBy(harness::endInput)
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining(
                            "MergeInto: update columns contain globally indexed columns, not supported now.")
                    .hasMessageContaining("Conflicted columns: [name]");
        }
    }

    private FileStoreTable createTable(String updateAction) throws Exception {
        Path tablePath = new Path(tempDir.resolve("t_" + System.nanoTime()).toString());
        SchemaManager schemaManager = new FileSystemSchemaManager(LocalFileIO.create(), tablePath);
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("tag", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION.key(), updateAction)
                        .build());
        return FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
    }

    private void writeRow(FileStoreTable table, int id, String name, String tag) throws Exception {
        try (BatchTableWrite write = table.newBatchWriteBuilder().newWrite();
                BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            write.write(
                    GenericRow.of(id, BinaryString.fromString(name), BinaryString.fromString(tag)));
            commit.commit(write.prepareCommit());
        }
    }

    private void commitGlobalIndex(
            FileStoreTable table,
            String indexType,
            String fileName,
            int fieldId,
            int[] extraFieldIds)
            throws Exception {
        IndexFileMeta meta =
                new IndexFileMeta(
                        indexType,
                        fileName,
                        100L,
                        1L,
                        new GlobalIndexMeta(0L, 0L, fieldId, extraFieldIds, null),
                        null);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.indexIncrement(Collections.singletonList(meta)),
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private Committable dummyCommittable() {
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.emptyIncrement(),
                        CompactIncrement.emptyIncrement());
        return new Committable(1L, message);
    }
}
