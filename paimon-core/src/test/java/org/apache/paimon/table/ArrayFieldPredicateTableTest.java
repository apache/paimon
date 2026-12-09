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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrayFieldPredicateTableTest extends TableTestBase {

    @Override
    protected Schema schemaDefault() {
        return schema(DataTypes.BIGINT());
    }

    private Schema schema(DataType tagIdType) {
        return Schema.newBuilder()
                .column("clip_id", DataTypes.STRING())
                .column("data_revision", DataTypes.BIGINT())
                .column(
                        "collection_tag_details",
                        DataTypes.ARRAY(
                                DataTypes.ROW(
                                        DataTypes.FIELD(10, "id", tagIdType),
                                        DataTypes.FIELD(11, "key", DataTypes.STRING()),
                                        DataTypes.FIELD(12, "value", DataTypes.STRING()))))
                .option("bucket", "-1")
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build();
    }

    @Test
    void filtersClipRevisionsAndPreservesProjectionAcrossSerialization() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                clip("a", 1, tag(123, "场景", "厨房")),
                clip("a", 2, tag(456, "场景", "客厅")),
                clip("b", 1, tag(789, "场景", "客厅"), tag(790, "地点", "厨房")),
                clip("c", 1, null, tag(123, "场景", "厨房"), tag(123, "场景", "厨房")),
                GenericRow.of(str("d"), 1L, null),
                clip("e", 1));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        String tags = "collection_tag_details";
        Predicate contains = builder.arrayContains(tags + ".id", 123L);
        Predicate overlaps = builder.arraysOverlap(tags + ".id", Arrays.asList(123L, 789L));
        Predicate all = builder.arrayContainsAll(tags + ".id", Arrays.asList(789L, 790L));
        Predicate independent =
                PredicateBuilder.and(
                        builder.arrayContains(tags + ".key", str("场景")),
                        builder.arrayContains(tags + ".value", str("厨房")));
        assertThat(read(table, contains)).containsExactly("a@1", "c@1");
        assertThat(read(table, overlaps)).containsExactly("a@1", "b@1", "c@1");
        assertThat(read(table, all)).containsExactly("b@1");
        assertThat(read(table, independent)).containsExactly("a@1", "b@1", "c@1");
        for (Predicate filter : Arrays.asList(contains, overlaps, all, independent)) {
            List<String> expected = read(table, filter);
            assertThat(read(table, InstantiationUtil.clone(filter))).isEqualTo(expected);
            assertThat(
                            read(
                                    table,
                                    JsonSerdeUtil.fromJson(
                                            JsonSerdeUtil.toJson(filter), Predicate.class)))
                    .isEqualTo(expected);
        }
    }

    @Test
    void readsSavedPredicatesAfterArrayChildTypeWidens() throws Exception {
        catalog.createTable(identifier(), schema(DataTypes.INT()), false);
        FileStoreTable table = getTableDefault();
        write(
                table,
                clip("a", 1, GenericRow.of(7, str("scene"), str("kitchen"))),
                clip("b", 1, GenericRow.of(8, str("scene"), str("office"))));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<String> saved = new ArrayList<>();
        for (Predicate filter :
                Arrays.asList(
                        builder.arrayContains("collection_tag_details.id", 7),
                        builder.arraysOverlap("collection_tag_details.id", Arrays.asList(7, 9)),
                        builder.arrayContainsAll("collection_tag_details.id", Arrays.asList(7)))) {
            saved.add(JsonSerdeUtil.toJson(filter));
        }
        catalog.alterTable(
                identifier(),
                SchemaChange.updateColumnType(
                        new String[] {"collection_tag_details", "element", "id"},
                        DataTypes.BIGINT(),
                        true),
                false);
        table = getTableDefault();
        write(table, clip("c", 2, tag(7L, "scene", "kitchen")));
        assertThat(
                        read(
                                table,
                                new PredicateBuilder(table.rowType())
                                        .arrayContains("collection_tag_details.id", 7L)))
                .containsExactly("a@1", "c@2");
        for (String json : saved) {
            assertThat(read(table, JsonSerdeUtil.fromJson(json, Predicate.class)))
                    .containsExactly("a@1", "c@2");
        }
    }

    @Test
    void savedPredicatesFollowRenamedChildrenAndRejectDroppedChildren() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                clip("a", 1, tag(123L, "scene", "kitchen")),
                clip("b", 1, tag(456L, "scene", "office")));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<String> saved = new ArrayList<>();
        for (Predicate predicate :
                Arrays.asList(
                        builder.arrayContains("collection_tag_details.id", 123L),
                        builder.arraysOverlap("collection_tag_details.id", Arrays.asList(123L)),
                        builder.arrayContainsAll(
                                "collection_tag_details.id", Arrays.asList(123L)))) {
            saved.add(JsonSerdeUtil.toJson(predicate));
        }
        catalog.alterTable(
                identifier(),
                SchemaChange.renameColumn(
                        new String[] {"collection_tag_details", "element", "id"}, "tag_id"),
                false);
        FileStoreTable renamed = getTableDefault();
        write(renamed, clip("c", 2, tag(123L, "scene", "kitchen")));
        for (String json : saved) {
            assertThat(read(renamed, JsonSerdeUtil.fromJson(json, Predicate.class)))
                    .containsExactly("a@1", "c@2");
        }
        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(
                        new String[] {"collection_tag_details", "element", "tag_id"}),
                false);
        FileStoreTable dropped = getTableDefault();
        assertThat(
                        read(
                                dropped,
                                new PredicateBuilder(dropped.rowType())
                                        .arrayContains("collection_tag_details.key", str("scene"))))
                .containsExactly("a@1", "b@1", "c@2");
        for (String json : saved) {
            assertThatThrownBy(() -> read(dropped, JsonSerdeUtil.fromJson(json, Predicate.class)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unknown array child field id");
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {Long.MAX_VALUE, 1L << 53})
    void rejectsSavedLongPredicateAfterLossySchemaEvolution(long value) throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                clip("a", 1, tag(value, "scene", "kitchen")),
                clip(
                        "b",
                        1,
                        tag(value == Long.MAX_VALUE ? value - 1 : value + 1, "scene", "office")),
                clip("c", 1, tag(value - 2, "scene", "office")));
        Predicate original =
                new PredicateBuilder(table.rowType())
                        .arrayContains("collection_tag_details.id", value);
        assertThat(read(table, original)).containsExactly("a@1");
        String json = JsonSerdeUtil.toJson(original);
        catalog.alterTable(
                identifier(),
                SchemaChange.updateColumnType(
                        new String[] {"collection_tag_details", "element", "id"},
                        DataTypes.DOUBLE(),
                        true),
                false);
        FileStoreTable evolved = getTableDefault();
        assertThat(
                        read(
                                evolved,
                                new PredicateBuilder(evolved.rowType())
                                        .arrayContains(
                                                "collection_tag_details.id", (double) value)))
                .hasSize(value == Long.MAX_VALUE ? 3 : 2);
        assertThatThrownBy(() -> read(evolved, JsonSerdeUtil.fromJson(json, Predicate.class)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot safely remap");
    }

    @Test
    void rejectsSavedDecimalPredicateWhenReducedScaleMergesRows() throws Exception {
        catalog.createTable(identifier(), schema(DataTypes.DECIMAL(5, 2)), false);
        FileStoreTable table = getTableDefault();
        Decimal value = Decimal.fromBigDecimal(new BigDecimal("1.20"), 5, 2);
        write(
                table,
                clip("a", 1, GenericRow.of(value, str("scene"), str("kitchen"))),
                clip(
                        "b",
                        1,
                        GenericRow.of(
                                Decimal.fromBigDecimal(new BigDecimal("1.24"), 5, 2),
                                str("scene"),
                                str("office"))));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        List<String> saved = new ArrayList<>();
        for (Predicate predicate :
                Arrays.asList(
                        b.arrayContains("collection_tag_details.id", value),
                        b.arraysOverlap("collection_tag_details.id", Arrays.asList(value)),
                        b.arrayContainsAll("collection_tag_details.id", Arrays.asList(value)))) {
            assertThat(read(table, predicate)).containsExactly("a@1");
            saved.add(JsonSerdeUtil.toJson(predicate));
        }
        catalog.alterTable(
                identifier(),
                SchemaChange.updateColumnType(
                        new String[] {"collection_tag_details", "element", "id"},
                        DataTypes.DECIMAL(5, 1),
                        true),
                false);
        FileStoreTable evolved = getTableDefault();
        assertThat(
                        read(
                                evolved,
                                new PredicateBuilder(evolved.rowType())
                                        .arrayContains(
                                                "collection_tag_details.id",
                                                Decimal.fromBigDecimal(
                                                        new BigDecimal("1.2"), 5, 1))))
                .containsExactly("a@1", "b@1");
        for (String json : saved) {
            assertThatThrownBy(() -> read(evolved, JsonSerdeUtil.fromJson(json, Predicate.class)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Cannot safely remap");
        }
    }

    private List<String> read(FileStoreTable table, Predicate filter) throws Exception {
        ReadBuilder builder =
                table.newReadBuilder().withFilter(filter).withProjection(new int[] {0, 1});
        List<String> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().executeFilter().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(row -> result.add(row.getString(0) + "@" + row.getLong(1)));
        }
        Collections.sort(result);
        return result;
    }

    private static GenericRow clip(String id, long revision, Object... tags) {
        return GenericRow.of(str(id), revision, new GenericArray(tags));
    }

    private static GenericRow tag(long id, String key, String value) {
        return GenericRow.of(id, str(key), str(value));
    }

    private static BinaryString str(String value) {
        return BinaryString.fromString(value);
    }
}
