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

package org.apache.paimon.schema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TableSchema}. */
class TableSchemaTest {

    @Test
    void testNestedProjectionRequiresEnabledOption() {
        TableSchema disabled = nestedSchema(Collections.emptyMap());
        assertThatThrownBy(() -> disabled.project(Collections.singletonList("nest.a")))
                .isInstanceOf(IndexOutOfBoundsException.class);

        Map<String, String> enabledOptions = new HashMap<>();
        enabledOptions.put(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key(), "true");
        TableSchema enabled = nestedSchema(enabledOptions);
        RowType projected = enabled.project(Collections.singletonList("nest.a")).logicalRowType();

        assertThat(projected.getFieldNames()).containsExactly("nest");
        assertThat(((RowType) projected.getTypeAt(0)).getFieldNames()).containsExactly("a");
    }

    @Test
    void testDisabledProjectionTreatsDotAsPartOfTopLevelName() {
        TableSchema schema =
                new TableSchema(
                        1L,
                        Arrays.asList(
                                new DataField(1, "nest.a", DataTypes.INT()),
                                new DataField(
                                        2,
                                        "nest",
                                        DataTypes.ROW(new DataField(3, "a", DataTypes.STRING())))),
                        3,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");

        assertThat(schema.project(Collections.singletonList("nest.a")).fields())
                .extracting(DataField::id)
                .containsExactly(1);
    }

    @Test
    void testCompactNullWriteColsRequiresSchemaOption() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        TableSchema legacy = dedicatedSchema(options);
        assertThat(legacy.dataFileSchema(null).fieldNames()).containsExactly("id", "blob", "name");

        options.put(CoreOptions.DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED.key(), "true");
        TableSchema optimized = dedicatedSchema(options);
        assertThat(optimized.dataFileSchema(null).fieldNames()).containsExactly("id", "name");
    }

    @Test
    void testBucketKeyTrimsWhitespaceAroundSeparator() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET_KEY.key(), " id , name ");
        assertThat(bucketKeySchema(options).bucketKeys()).containsExactly("id", "name");
    }

    @Test
    void testStatsCompatibleFromSchemaIdSerialization() {
        TableSchema base = bucketKeySchema(Collections.emptyMap());
        assertThat(base.statsCompatibleFromSchemaId()).isEqualTo(1L);
        assertThat(base.toString()).doesNotContain("statsCompatibleFromSchemaId");
        assertThat(TableSchema.fromJson(base.toString())).isEqualTo(base);

        TableSchema compatible = base.withStatsCompatibleFromSchemaId(0L);
        assertThat(compatible.statsCompatibleFromSchemaId()).isEqualTo(0L);
        String json = compatible.toString();
        assertThat(json).contains("\"statsCompatibleFromSchemaId\" : 0");
        TableSchema restored = TableSchema.fromJson(json);
        assertThat(restored).isEqualTo(compatible);
        assertThat(restored.statsCompatibleFromSchemaId()).isEqualTo(0L);

        // Out-of-range values normalize to self ID and are omitted from JSON
        assertThat(base.withStatsCompatibleFromSchemaId(1L).statsCompatibleFromSchemaId())
                .isEqualTo(1L);
        assertThat(base.withStatsCompatibleFromSchemaId(5L).statsCompatibleFromSchemaId())
                .isEqualTo(1L);
        assertThat(base.withStatsCompatibleFromSchemaId(-1L).statsCompatibleFromSchemaId())
                .isEqualTo(1L);
        assertThat(base.withStatsCompatibleFromSchemaId(1L).toString())
                .doesNotContain("statsCompatibleFromSchemaId");

        // Overflowing JSON integers (e.g. 2^64) must not wrap to 0 and widen compatibility
        String overflowJson =
                json.replace(
                        "\"statsCompatibleFromSchemaId\" : 0",
                        "\"statsCompatibleFromSchemaId\" : 18446744073709551616");
        assertThat(TableSchema.fromJson(overflowJson).statsCompatibleFromSchemaId()).isEqualTo(1L);

        // copy preserves boundary only when options are unchanged
        assertThat(compatible.copy(Collections.emptyMap()).statsCompatibleFromSchemaId())
                .isEqualTo(0L);
        assertThat(
                        compatible
                                .copy(Collections.singletonMap("k", "v"))
                                .statsCompatibleFromSchemaId())
                .isEqualTo(1L);
    }

    private static TableSchema bucketKeySchema(Map<String, String> options) {
        return new TableSchema(
                1L,
                Arrays.asList(
                        new DataField(1, "id", DataTypes.INT()),
                        new DataField(2, "name", DataTypes.STRING())),
                2,
                Collections.emptyList(),
                Collections.emptyList(),
                options,
                "");
    }

    private static TableSchema nestedSchema(Map<String, String> options) {
        return new TableSchema(
                1L,
                Collections.singletonList(
                        new DataField(
                                1,
                                "nest",
                                DataTypes.ROW(
                                        new DataField(2, "a", DataTypes.INT()),
                                        new DataField(3, "b", DataTypes.STRING())))),
                3,
                Collections.emptyList(),
                Collections.emptyList(),
                options,
                "");
    }

    private static TableSchema dedicatedSchema(Map<String, String> options) {
        return new TableSchema(
                1L,
                Arrays.asList(
                        new DataField(1, "id", DataTypes.INT()),
                        new DataField(2, "blob", DataTypes.BLOB()),
                        new DataField(3, "name", DataTypes.STRING())),
                3,
                Collections.emptyList(),
                Collections.emptyList(),
                options,
                "");
    }
}
