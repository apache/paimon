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
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Collections;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for data type cast error message contains column name. */
public class DataTypeCastTableTest extends TableTestBase {

    @ParameterizedTest
    @MethodSource("narrowingTypes")
    public void testDisableNarrowing(DataType source, DataType narrower, DataType wider)
            throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("v", source)
                        .option("disable-explicit-type-casting", "true")
                        .build(),
                false);

        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier(),
                                        SchemaChange.updateColumnType("v", narrower),
                                        false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("without losing information");
        assertThat(getTableDefault().rowType().getTypeAt(0)).isEqualTo(source);

        catalog.alterTable(identifier(), SchemaChange.updateColumnType("v", wider), false);
        assertThat(getTableDefault().rowType().getTypeAt(0)).isEqualTo(wider);
    }

    private static Stream<Arguments> narrowingTypes() {
        return Stream.of(
                Arguments.of(DataTypes.CHAR(4), DataTypes.CHAR(3), DataTypes.CHAR(5)),
                Arguments.of(DataTypes.CHAR(4), DataTypes.VARCHAR(3), DataTypes.VARCHAR(4)),
                Arguments.of(DataTypes.VARCHAR(12), DataTypes.VARCHAR(3), DataTypes.STRING()),
                Arguments.of(DataTypes.BINARY(4), DataTypes.BINARY(3), DataTypes.BINARY(5)),
                Arguments.of(DataTypes.BINARY(4), DataTypes.VARBINARY(3), DataTypes.VARBINARY(4)),
                Arguments.of(DataTypes.VARBINARY(4), DataTypes.VARBINARY(3), DataTypes.BYTES()),
                Arguments.of(
                        DataTypes.DECIMAL(9, 3),
                        DataTypes.DECIMAL(10, 2),
                        DataTypes.DECIMAL(10, 3)),
                Arguments.of(
                        DataTypes.DECIMAL(9, 3),
                        DataTypes.DECIMAL(10, 5),
                        DataTypes.DECIMAL(10, 4)),
                Arguments.of(
                        DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP(0), DataTypes.TIMESTAMP(6)),
                Arguments.of(
                        DataTypes.TIMESTAMP(6),
                        DataTypes.TIMESTAMP_LTZ_MILLIS(),
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)),
                Arguments.of(
                        DataTypes.TIMESTAMP_LTZ_MILLIS(),
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(0),
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)));
    }

    @Test
    public void testReadAfterExplicitNarrowing() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("s", DataTypes.VARCHAR(12))
                        .column("d", DataTypes.DECIMAL(9, 3))
                        .build(),
                false);
        write(
                getTableDefault(),
                GenericRow.of(
                        BinaryString.fromString("abcd"), Decimal.fromUnscaledLong(12345, 9, 3)));

        catalog.alterTable(
                identifier(), SchemaChange.updateColumnType("s", DataTypes.VARCHAR(3)), false);
        catalog.alterTable(
                identifier(), SchemaChange.updateColumnType("d", DataTypes.DECIMAL(6, 1)), false);
        catalog.alterTable(
                identifier(),
                SchemaChange.setOption("disable-explicit-type-casting", "true"),
                false);

        InternalRow row = read(getTableDefault()).get(0);
        assertThat(row.getString(0).toString()).isEqualTo("abc");
        assertThat(row.getDecimal(1, 6, 1).toString()).isEqualTo("12.3");
    }

    @Test
    public void testStringToIntCastErrorMessageContainsColumnName() throws Exception {
        // Create table with STRING column
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("str_col", DataTypes.STRING())
                        .primaryKey("pk")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier("CastTestTable"), schema, true);

        // Write data with non-numeric string that cannot be cast to INT
        FileStoreTable table = getTable(identifier("CastTestTable"));
        write(
                table,
                GenericRow.of(1, BinaryString.fromString("not_a_number")),
                GenericRow.of(2, BinaryString.fromString("123")),
                GenericRow.of(3, BinaryString.fromString("invalid_value")));

        // Alter table: change column type from STRING to INT
        catalog.alterTable(
                identifier("CastTestTable"),
                Collections.singletonList(
                        SchemaChange.updateColumnType("str_col", DataTypes.INT())),
                false);

        // Read the table, should throw exception with column name in message
        FileStoreTable alteredTable = getTable(identifier("CastTestTable"));
        assertThatThrownBy(() -> read(alteredTable))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to cast value for field 'str_col'");
    }

    @Test
    public void testStringToIntCastSuccess() throws Exception {
        // Create table with STRING column
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("str_col", DataTypes.STRING())
                        .primaryKey("pk")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier("CastSuccessTable"), schema, true);

        // Write data with numeric strings that can be cast to INT
        FileStoreTable table = getTable(identifier("CastSuccessTable"));
        write(
                table,
                GenericRow.of(1, BinaryString.fromString("100")),
                GenericRow.of(2, BinaryString.fromString("200")),
                GenericRow.of(3, BinaryString.fromString("300")));

        // Alter table: change column type from STRING to INT
        catalog.alterTable(
                identifier("CastSuccessTable"),
                Collections.singletonList(
                        SchemaChange.updateColumnType("str_col", DataTypes.INT())),
                false);

        // Read should succeed
        FileStoreTable alteredTable = getTable(identifier("CastSuccessTable"));
        read(alteredTable);
    }
}
