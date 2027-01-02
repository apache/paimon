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

import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.paimon.types.DataTypes.FIELD;
import static org.apache.paimon.types.DataTypes.INT;
import static org.apache.paimon.types.DataTypes.MAP;
import static org.apache.paimon.types.DataTypes.ROW;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for nested projections of maps merged by timestamp. */
class MergeMapWithKeyTimeProjectionTest extends TableTestBase {

    static Stream<Arguments> projections() {
        return Stream.of(
                Arguments.of("x,y,ts", null, new Integer[] {20, 1, 200}),
                Arguments.of("x,y", null, new Integer[] {20, 1}),
                Arguments.of("x", null, new Integer[] {20}),
                Arguments.of("ts", null, new Integer[] {200}),
                Arguments.of("ts,y", null, new Integer[] {200, 1}),
                Arguments.of("ts,x", "y", new Integer[] {100, 10}));
    }

    @ParameterizedTest
    @MethodSource("projections")
    void testProjectMapValue(String fields, String tsField, Integer[] expected) throws Exception {
        FileStoreTable table = createMapTable(tsField);
        write(table, entry(10, 2, 100));
        write(table, entry(20, 1, 200));

        ReadBuilder read = project(table, fields);
        List<Integer> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        InternalRow item = row.getMap(0).valueArray().getRow(0, expected.length);
                        assertThat(item.getFieldCount()).isEqualTo(expected.length);
                        for (int i = 0; i < item.getFieldCount(); i++) {
                            result.add(item.getInt(i));
                        }
                    });
        }
        assertThat(result).containsExactly(expected);
    }

    @Test
    void testMergeReadsOnlyRequestedFieldsAndTimestamp() throws Exception {
        FileStoreTable table = createMapTable(null);
        MergeFunctionFactory<?> factory =
                PrimaryKeyTableUtils.createMergeFunctionFactory(table.schema());
        RowType timestamp = project(table, "ts").readType();
        assertThat(factory.adjustReadType(timestamp)).isSameAs(timestamp);
        assertThat(factory.adjustReadType(project(table, "x").readType()))
                .isEqualTo(project(table, "x,ts").readType());
    }

    @Test
    void testDeltaProjection() throws Exception {
        FileStoreTable table = createMapTable(null);
        write(table, entry(10, 2, 100));
        write(table, entry(20, 1, 50));

        DataSplit delta =
                table.newSnapshotReader().withMode(ScanMode.DELTA).read().dataSplits().get(0);
        assertThat(delta.isStreaming()).isTrue();
        List<Integer> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader = project(table, "y").newRead().createReader(delta)) {
            reader.forEachRemaining(
                    row -> {
                        InternalRow item = row.getMap(0).valueArray().getRow(0, 1);
                        assertThat(item.getFieldCount()).isOne();
                        result.add(item.getInt(0));
                    });
        }
        assertThat(result).containsExactly(1);
    }

    @Test
    void testProjectedValuesForDifferentKeys() throws Exception {
        FileStoreTable table = createMapTable(null);
        Map<Integer, GenericRow> items = new HashMap<>();
        items.put(1, GenericRow.of(10, 2, 100));
        items.put(2, GenericRow.of(30, 3, 300));
        write(table, GenericRow.of(1, new GenericMap(items)));
        write(table, entry(20, 1, 200));

        ReadBuilder read = project(table, "x");
        Map<Integer, Integer> result = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        InternalMap map = row.getMap(0);
                        InternalArray values = map.valueArray();
                        InternalRow first = values.getRow(0, 1);
                        InternalRow second = values.getRow(1, 1);
                        result.put(map.keyArray().getInt(0), first.getInt(0));
                        result.put(map.keyArray().getInt(1), second.getInt(0));
                    });
        }
        assertThat(result).containsEntry(1, 20).containsEntry(2, 30);
    }

    private FileStoreTable createMapTable(String tsField) throws Exception {
        RowType value = ROW(FIELD(0, "x", INT()), FIELD(1, "y", INT()), FIELD(2, "ts", INT()));
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", INT())
                        .column("items", MAP(INT(), value))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("file.format", "parquet")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option("fields.items.aggregate-function", "merge_map_with_keytime");
        if (tsField != null) {
            schema.option("fields.items.ts-field", tsField);
        }
        catalog.createTable(identifier(), schema.build(), false);
        return getTable(identifier());
    }

    private ReadBuilder project(FileStoreTable table, String fields) {
        DataField items = table.rowType().getField("items");
        RowType full = (RowType) ((MapType) items.type()).getValueType();
        RowType projected = full.project(fields.split(","));
        return table.newReadBuilder().withReadType(ROW(items.newType(MAP(INT(), projected))));
    }

    private GenericRow entry(int x, int y, int ts) {
        return GenericRow.of(
                1, new GenericMap(Collections.singletonMap(1, GenericRow.of(x, y, ts))));
    }
}
