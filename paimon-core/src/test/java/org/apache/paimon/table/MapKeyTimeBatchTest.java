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

package org.apache.paimon.table;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.paimon.types.DataTypes.BIGINT;
import static org.apache.paimon.types.DataTypes.FIELD;
import static org.apache.paimon.types.DataTypes.INT;
import static org.apache.paimon.types.DataTypes.MAP;
import static org.apache.paimon.types.DataTypes.ROW;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MapKeyTimeBatchTest {

    @TempDir java.nio.file.Path warehouse;

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc"})
    void removeAndReinsertAcrossCommits(String format) throws Exception {
        create(format, "write-only", "true");
        write(event(1, 7, 10), event(2, 7, 10), event(3, 7, 10), event(4, 7, 10));
        write(
                event(1, 7, 20),
                remove(1, 7),
                event(2, 7, 20),
                remove(2, 7),
                event(2, 7, 5),
                event(3, 8, 40),
                remove(3, 7),
                event(4, 7, 5));
        assertResults();
        compact();
        assertResults();
    }

    private void assertResults() throws Exception {
        Map<Integer, Map<Integer, Integer>> rows = read();
        assertThat(rows).hasSize(4);
        assertThat(rows.get(1)).isEmpty();
        assertThat(rows.get(2)).containsExactlyEntriesOf(Collections.singletonMap(7, 5));
        assertThat(rows.get(3)).containsExactlyEntriesOf(Collections.singletonMap(8, 40));
        assertThat(rows.get(4)).containsExactlyEntriesOf(Collections.singletonMap(7, 10));
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc"})
    void deletionMustReachOlderLevels(String format) throws Exception {
        create(
                format,
                "num-sorted-run.compaction-trigger",
                "2",
                "compaction.max-size-amplification-percent",
                "100000",
                "commit.force-compact",
                "true");
        // Leave an older run large enough for the two small updates to compact separately.
        Random random = new Random(42);
        List<GenericRow> first = new ArrayList<>();
        first.add(event(1, 7, 10));
        for (int key = 2; key <= 2000; key++) {
            first.add(event(key, 7, random.nextInt()));
        }
        write(first.toArray(new GenericRow[0]));
        compact();
        String olderFile = files().get(0).fileName();
        write(event(1, 7, 20));

        StreamWriteBuilder builder = table().newStreamWriteBuilder();
        try (StreamTableWrite writer = builder.newWrite();
                StreamTableCommit commit = builder.newCommit()) {
            writer.write(remove(1, 7));
            commit.commit(1, writer.prepareCommit(true, 1));
            assertThat(files()).extracting(DataFileMeta::fileName).contains(olderFile);
            assertThat(read().get(1)).isEmpty();

            // Compact the split result with the older run, then leave the bucket idle.
            commit.commit(2, writer.prepareCommit(true, 2));
            List<DataFileMeta> compacted = files();
            assertThat(compacted).hasSize(1);
            String fileName = compacted.get(0).fileName();
            for (long id = 3; id <= 5; id++) {
                commit.commit(id, writer.prepareCommit(true, id));
                assertThat(files()).extracting(DataFileMeta::fileName).containsExactly(fileName);
            }
            assertThat(read().get(1)).isEmpty();
        }

        write(event(1, 7, 5));
        assertThat(read().get(1)).containsEntry(7, 5);
        compact();
        assertThat(read().get(1)).containsEntry(7, 5);
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc"})
    void manyKeysShareSortedRuns(String format) throws Exception {
        create(format, "write-only", "true");
        List<GenericRow> initial = new ArrayList<>();
        List<GenericRow> updates = new ArrayList<>();
        for (int id = 128; id > 0; id--) {
            initial.add(event(id, 7, 10));
            for (int i = 0; i < 4; i++) {
                updates.add(event(id, 7, 20));
                updates.add(remove(id, 7));
            }
            updates.add(event(id, 7, 5));
        }
        write(initial.toArray(new GenericRow[0]));
        write(updates.toArray(new GenericRow[0]));
        Map<Integer, Map<Integer, Integer>> rows = read();
        assertThat(rows).hasSize(128);
        for (Map<Integer, Integer> map : rows.values()) {
            assertThat(map).containsExactlyEntriesOf(Collections.singletonMap(7, 5));
        }
        assertThat(files()).hasSize(3);
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc"})
    void keepSnapshotOrderedUpdatesInOneRun(String format) throws Exception {
        create(format, "write-only", "true", "sequence.snapshot-ordering", "true");
        write(event(1, 7, 20), remove(1, 7), event(1, 7, 5));
        assertThat(files()).hasSize(1);
        assertThat(read().get(1)).containsEntry(7, 5);
    }

    @Test
    void validateLeadingRetractBeforeSplitting() throws Exception {
        create("parquet", "write-only", "true");
        GenericRow retract = event(1, 7, 10);
        retract.setRowKind(RowKind.UPDATE_BEFORE);
        assertThatThrownBy(() -> write(retract, remove(1, 7)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("does not support retraction");
    }

    @Test
    void reinsertAfterIgnoredRetract() throws Exception {
        create("parquet", "write-only", "true", "fields.events.ignore-retract", "true");
        write(event(1, 7, 10));
        GenericRow retract = event(1, 7, 20);
        retract.setRowKind(RowKind.UPDATE_BEFORE);
        write(remove(1, 7), retract, event(1, 7, 5));
        assertThat(read().get(1)).containsEntry(7, 5);
    }

    private void create(String format, String... options) throws Exception {
        RowType value = ROW(FIELD(0, "amount", INT()), FIELD(1, "ts", BIGINT()));
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", INT().notNull())
                        .column("events", MAP(INT().notNull(), value))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("file.format", format)
                        .option("merge-engine", "aggregation")
                        .option("fields.events.aggregate-function", "merge_map_with_keytime")
                        .option("fields.events.ts-field", "ts");
        for (int i = 0; i < options.length; i += 2) {
            schema.option(options[i], options[i + 1]);
        }
        new FileSystemSchemaManager(LocalFileIO.create(), new Path(warehouse.toUri()))
                .createTable(schema.build());
    }

    private static GenericRow event(int id, int key, int amount) {
        return GenericRow.of(
                id,
                new GenericMap(Collections.singletonMap(key, GenericRow.of(amount, amount * 10L))));
    }

    private static GenericRow remove(int id, int key) {
        return GenericRow.of(id, new GenericMap(Collections.singletonMap(key, null)));
    }

    private FileStoreTable table() throws Exception {
        return FileStoreTableFactory.create(LocalFileIO.create(), new Path(warehouse.toUri()));
    }

    private void write(GenericRow... batch) throws Exception {
        BatchWriteBuilder builder = table().newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (GenericRow row : batch) {
                writer.write(row);
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private void compact() throws Exception {
        BatchWriteBuilder builder =
                table().copy(Collections.singletonMap("write-only", "false"))
                        .newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            writer.compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(writer.prepareCommit());
        }
    }

    private List<DataFileMeta> files() throws Exception {
        List<DataFileMeta> files = new ArrayList<>();
        for (DataSplit split : table().newSnapshotReader().read().dataSplits()) {
            files.addAll(split.dataFiles());
        }
        return files;
    }

    private Map<Integer, Map<Integer, Integer>> read() throws Exception {
        ReadBuilder builder = table().newReadBuilder();
        Map<Integer, Map<Integer, Integer>> rows = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        InternalMap data = row.getMap(1);
                        Map<Integer, Integer> values = new HashMap<>();
                        for (int i = 0; i < data.size(); i++) {
                            values.put(
                                    data.keyArray().getInt(i),
                                    data.valueArray().getRow(i, 2).getInt(0));
                        }
                        assertThat(rows.put(row.getInt(0), values)).isNull();
                    });
        }
        return rows;
    }
}
