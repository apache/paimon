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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for merging maps with composite keys across data files. */
class PrimaryKeyMapMergeTest {

    @TempDir java.nio.file.Path tempDir;

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc"})
    void testMergeAndRetractRowKey(String format) throws Exception {
        FileStoreTable table =
                createTable(
                        format,
                        DataTypes.ROW(DataTypes.INT(), DataTypes.INT()),
                        DataTypes.INT(),
                        "merge_map");
        write(table, GenericRow.of(1, entry(GenericRow.of(3, 7), 10)));
        write(table, GenericRow.of(1, entry(GenericRow.of(3, 7), 20)));

        InternalMap merged = readMap(table);
        assertThat(merged.size()).isEqualTo(1);
        assertThat(merged.valueArray().getInt(0)).isEqualTo(20);
        compact(table);
        write(table, GenericRow.ofKind(RowKind.DELETE, 1, entry(GenericRow.of(3, 7), 20)));
        assertThat(readMap(table).size()).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc"})
    void testMergeAndDeleteArrayKeyByTimestamp(String format) throws Exception {
        FileStoreTable table =
                createTable(
                        format,
                        DataTypes.ARRAY(DataTypes.INT()),
                        DataTypes.ROW(DataTypes.INT(), DataTypes.BIGINT()),
                        "merge_map_with_keytime");
        write(
                table,
                GenericRow.of(
                        1, entry(new GenericArray(new int[] {3, 7}), GenericRow.of(20, 200L))));
        write(
                table,
                GenericRow.of(
                        1, entry(new GenericArray(new int[] {3, 7}), GenericRow.of(10, 100L))));

        compact(table);
        InternalMap merged = readMap(table);
        assertThat(merged.size()).isEqualTo(1);
        assertThat(merged.keyArray().getArray(0).toIntArray()).containsExactly(3, 7);
        assertThat(merged.valueArray().getRow(0, 2).getInt(0)).isEqualTo(20);
        write(table, GenericRow.of(1, entry(new GenericArray(new int[] {3, 7}), null)));
        assertThat(readMap(table).size()).isZero();
    }

    @Test
    void testMultisetKeyIgnoresEntryOrder() throws Exception {
        FileStoreTable table =
                createTable(
                        "parquet",
                        DataTypes.MULTISET(DataTypes.INT()),
                        DataTypes.INT(),
                        "merge_map");
        Map<Integer, Integer> first = new LinkedHashMap<>();
        first.put(1, 2);
        first.put(7, 3);
        Map<Integer, Integer> second = new LinkedHashMap<>();
        second.put(7, 3);
        second.put(1, 2);
        write(
                table,
                GenericRow.of(1, entry(new GenericMap(first), 10)),
                GenericRow.of(1, entry(new GenericMap(second), 20)));

        InternalMap merged = readMap(table);
        assertThat(merged.size()).isEqualTo(1);
        assertThat(merged.valueArray().getInt(0)).isEqualTo(20);
    }

    private FileStoreTable createTable(String format, DataType key, DataType value, String function)
            throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("events", DataTypes.MAP(key.notNull(), value))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("file.format", format)
                        .option("merge-engine", "aggregation")
                        .option("fields.events.aggregate-function", function)
                        .option(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key(), "99")
                        .build();
        Path location = new Path(tempDir.toUri());
        new FileSystemSchemaManager(LocalFileIO.create(), location).createTable(schema);
        return FileStoreTableFactory.create(LocalFileIO.create(), location);
    }

    private static GenericMap entry(Object key, Object value) {
        return new GenericMap(Collections.singletonMap(key, value));
    }

    private void write(FileStoreTable table, InternalRow... rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                writer.write(row);
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private void compact(FileStoreTable table) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            writer.compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(writer.prepareCommit());
        }
    }

    private InternalMap readMap(FileStoreTable table) throws Exception {
        ReadBuilder builder = table.newReadBuilder();
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        builder.newRead()
                .createReader(builder.newScan().plan())
                .forEachRemaining(row -> rows.add(serializer.copy(row)));
        assertThat(rows).hasSize(1);
        return rows.get(0).getMap(1);
    }
}
