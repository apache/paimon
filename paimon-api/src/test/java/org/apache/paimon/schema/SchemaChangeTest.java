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

import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.UncheckedIOException;

import java.util.Arrays;
import java.util.HashSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link SchemaChange}. */
public class SchemaChangeTest {

    private static String[] fieldNames() {
        return new String[] {"outer", "inner"};
    }

    private static void assertEqualHashCode(SchemaChange a, SchemaChange b) {
        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 42L, Long.MAX_VALUE})
    void testCheckSchemaVersionJsonRoundTrip(long schemaId) {
        SchemaChange change = SchemaChange.checkSchemaVersion(schemaId);

        SchemaChange.CheckSchemaVersion restored =
                (SchemaChange.CheckSchemaVersion)
                        JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(change), SchemaChange.class);

        assertEqualHashCode(change, restored);
        assertThat(restored.schemaId()).isEqualTo(schemaId);
        assertThat(JsonSerdeUtil.toFlatJson(change)).contains("\"action\":\"checkSchemaVersion\"");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                ",\"schemaId\":null",
                ",\"schemaId\":0.5",
                ",\"schemaId\":\"0\"",
                ",\"schemaId\":9223372036854775808"
            })
    void testCheckSchemaVersionRejectsInvalidSchemaId(String schemaIdProperty) {
        String json = "{\"action\":\"checkSchemaVersion\"" + schemaIdProperty + "}";

        assertThatThrownBy(() -> JsonSerdeUtil.fromJson(json, SchemaChange.class))
                .isInstanceOf(UncheckedIOException.class)
                .hasMessageContaining("schemaId");
    }

    @Test
    void testCheckSchemaVersionEquality() {
        assertEqualHashCode(
                SchemaChange.checkSchemaVersion(42L), SchemaChange.checkSchemaVersion(42L));
        assertThat(SchemaChange.checkSchemaVersion(42L))
                .isNotEqualTo(SchemaChange.checkSchemaVersion(43L));
    }

    @Test
    void testAddColumnHashCodeUsesFieldNamesContent() {
        assertEqualHashCode(
                SchemaChange.addColumn(fieldNames(), DataTypes.INT(), "c", null),
                SchemaChange.addColumn(fieldNames(), DataTypes.INT(), "c", null));
    }

    @Test
    void testRenameColumnHashCodeUsesFieldNamesContent() {
        assertEqualHashCode(
                SchemaChange.renameColumn(fieldNames(), "newName"),
                SchemaChange.renameColumn(fieldNames(), "newName"));
    }

    @Test
    void testDropColumnHashCodeUsesFieldNamesContent() {
        assertEqualHashCode(
                SchemaChange.dropColumn(fieldNames()), SchemaChange.dropColumn(fieldNames()));
    }

    @Test
    void testUpdateColumnTypeHashCodeUsesFieldNamesContent() {
        assertEqualHashCode(
                SchemaChange.updateColumnType(fieldNames(), DataTypes.BIGINT(), false),
                SchemaChange.updateColumnType(fieldNames(), DataTypes.BIGINT(), false));
    }

    @Test
    void testUpdateColumnTypeEqualityIncludesKeepNullability() {
        SchemaChange keep = SchemaChange.updateColumnType("v", DataTypes.BIGINT(), true);
        SchemaChange replace = SchemaChange.updateColumnType("v", DataTypes.BIGINT(), false);

        assertThat(new HashSet<>(Arrays.asList(keep, replace))).hasSize(2);
        assertThat(keep).isNotEqualTo(replace);
        assertEqualHashCode(keep, SchemaChange.updateColumnType("v", DataTypes.BIGINT(), true));
    }

    @Test
    void testUpdateColumnDefaultValueHashCodeUsesFieldNamesContent() {
        assertEqualHashCode(
                SchemaChange.updateColumnDefaultValue(fieldNames(), "1"),
                SchemaChange.updateColumnDefaultValue(fieldNames(), "1"));
    }
}
