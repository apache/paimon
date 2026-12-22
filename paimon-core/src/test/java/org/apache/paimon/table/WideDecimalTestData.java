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

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.CloseableIterator;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Table shared by SQL connectors that expose wide decimals as strings. */
public class WideDecimalTestData {

    public static final String AMOUNT =
            "10000000000000000000000000000000000000.12345678901234567890123456789012345670";
    public static final String TINY = "-0.00000000000000000000000000000000000001";

    public static void assertDirectiveSchema(Table table) {
        assertThat(table.rowType().getTypeAt(0)).isEqualTo(DataTypes.DECIMAL(76, 38).notNull());
        assertThat(table.rowType().getField("amount").description()).isEqualTo("order amount");
        assertThat(table.rowType().getTypeAt(1)).isEqualTo(DataTypes.DECIMAL(39, 0));
        assertThat(table.rowType().getField("units").description()).isNull();
    }

    public static void createCompositeMapTable(Catalog catalog, Identifier identifier)
            throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "m",
                                DataTypes.MAP(
                                        DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                0, "n", DataTypes.DECIMAL(40, 2)))
                                                .notNull(),
                                        DataTypes.STRING()))
                        .build();
        catalog.createTable(identifier, schema, false);
    }

    public static void createBucketedTable(Catalog catalog, Identifier identifier)
            throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("amount", DataTypes.DECIMAL(76, 38))
                        .column("id", DataTypes.INT())
                        .primaryKey("amount")
                        .option("bucket", "8")
                        .build();
        catalog.createTable(identifier, schema, false);
    }

    public static void createEmptyTable(Catalog catalog, Identifier identifier) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.DECIMAL(76, 38))
                        .column("price", DataTypes.DECIMAL(38, 2))
                        .column("items", DataTypes.ARRAY(DataTypes.DECIMAL(39, 0)))
                        .column(
                                "attrs",
                                DataTypes.MAP(
                                        DataTypes.STRING(),
                                        DataTypes.ROW(
                                                DataTypes.FIELD(
                                                        0, "tiny", DataTypes.DECIMAL(76, 38)))))
                        .build();
        catalog.createTable(identifier, schema, false);
    }

    public static void createTable(Catalog catalog, Identifier identifier) throws Exception {
        createEmptyTable(catalog, identifier);
        BatchWriteBuilder builder = catalog.getTable(identifier).newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            Decimal ten = Decimal.fromBigDecimal(BigDecimal.TEN, 39, 0);
            GenericRow nested = GenericRow.of(Decimal.fromBigDecimal(new BigDecimal(TINY), 76, 38));
            write.write(
                    GenericRow.of(
                            1,
                            Decimal.fromBigDecimal(new BigDecimal(AMOUNT), 76, 38),
                            Decimal.fromBigDecimal(new BigDecimal("12.30"), 38, 2),
                            new GenericArray(new Object[] {ten}),
                            new GenericMap(
                                    Collections.singletonMap(
                                            BinaryString.fromString("k"), nested))));
            write.write(
                    GenericRow.of(
                            2,
                            Decimal.fromBigDecimal(BigDecimal.valueOf(3), 76, 38),
                            null,
                            null,
                            null));
            write.write(GenericRow.of(3, null, null, null, null));
            commit.commit(write.prepareCommit());
        }
    }

    public static void assertWrittenRows(Table table) throws Exception {
        assertThat(table.rowType().getTypeAt(1)).isEqualTo(DataTypes.DECIMAL(76, 38));
        ReadBuilder read = table.newReadBuilder();
        List<Integer> ids = new ArrayList<>();
        try (CloseableIterator<InternalRow> rows =
                read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                int id = row.getInt(0);
                ids.add(id);
                if (id == 1) {
                    assertThat(row.getDecimal(1, 76, 38).toString()).isEqualTo(AMOUNT);
                    assertThat(row.getDecimal(2, 38, 2).toString()).isEqualTo("12.30");
                    assertThat(row.getArray(3).getDecimal(0, 39, 0).toString()).isEqualTo("10");
                    assertThat(row.getArray(3).isNullAt(1)).isTrue();
                    InternalRow nested = row.getMap(4).valueArray().getRow(0, 1);
                    assertThat(nested.getDecimal(0, 76, 38).toString()).isEqualTo(TINY);
                } else {
                    assertThat(row.isNullAt(1)).isTrue();
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrder(1, 2);
    }
}
