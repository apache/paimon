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

import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Nested projections on aggregate fields in a partial-update sequence group. */
class PartialUpdateNestedReadTest extends TableTestBase {

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update", "nested_partial_update"})
    void testNestedProjection(String function) throws Exception {
        FileStoreTable table = createTable(function);
        // Both updates have the same value but belong to different nested keys.
        write(table, update(1, 5, 1));
        write(table, update(2, 5, 2));
        RowType element = elementType(table);
        assertThat(readValues(table, element)).containsExactly(5, 5);
        assertThat(readValues(table, element.project("v"))).containsExactly(5, 5);
    }

    @ParameterizedTest
    @ValueSource(strings = {"nested_update", "nested_partial_update"})
    void testSequenceAndNestedKey(String function) throws Exception {
        FileStoreTable table = createTable(function);
        write(table, update(1, 10, 2));
        write(table, update(1, 20, 1));
        RowType projection = elementType(table).project("v");
        assertThat(readValues(table, projection)).containsExactly(10);
        write(table, update(1, 30, 3));
        assertThat(readValues(table, projection)).containsExactly(30);
    }

    @Test
    void testDistinctUsesUnprojectedPayload() throws Exception {
        FileStoreTable table = createTable("collect");
        write(table, update(1, 10, 1));
        write(
                table,
                GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(1, 10, 200)}), 2));
        write(table, update(1, 10, 3));
        assertThat(readValues(table, elementType(table).project("v"))).containsExactly(10, 10);
    }

    private FileStoreTable createTable(String function) throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT()),
                        DataTypes.FIELD(2, "payload", DataTypes.INT()));
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.ARRAY(element))
                        .column("seq", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("file.format", "parquet")
                        .option("write-only", "true")
                        .option("merge-engine", "partial-update")
                        .option("fields.seq.sequence-group", "items")
                        .option("fields.items.aggregate-function", function);
        if ("collect".equals(function)) {
            schema.option("fields.items.distinct", "true");
        } else {
            schema.option("fields.items.nested-key", "k");
        }
        catalog.createTable(identifier(), schema.build(), false);
        return getTable(identifier());
    }

    private static GenericRow update(int k, int v, int seq) {
        return GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(k, v, 100)}), seq);
    }

    private static RowType elementType(FileStoreTable table) {
        return (RowType) ((ArrayType) table.rowType().getField("items").type()).getElementType();
    }

    private static List<Integer> readValues(FileStoreTable table, RowType element)
            throws Exception {
        DataField items = table.rowType().getField("items").newType(DataTypes.ARRAY(element));
        ReadBuilder builder = table.newReadBuilder().withReadType(DataTypes.ROW(items));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            InternalRow item = array.getRow(i, element.getFieldCount());
                            values.add(item.getInt(element.getFieldIndex("v")));
                        }
                    });
        }
        return values;
    }
}
