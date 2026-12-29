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

package org.apache.paimon.table.system;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.ReadonlyTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.apache.paimon.catalog.Catalog.SYSTEM_DATABASE_NAME;
import static org.apache.paimon.table.system.AllTableOptionsTable.ALL_TABLE_OPTIONS;
import static org.apache.paimon.table.system.AllTablesTable.ALL_TABLES;
import static org.apache.paimon.table.system.AllTablesTable.TABLE_TYPE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

/** Unit tests for {@link AllTablesTable}. */
public class AllTablesTableTest extends TableTestBase {

    private AllTablesTable allTablesTable;

    @BeforeEach
    public void before() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("f1", DataTypes.INT())
                        .column("f2", DataTypes.INT())
                        .primaryKey("pk")
                        .partitionKeys("f1")
                        .build();
        catalog.createTable(identifier, schema, true);
        allTablesTable =
                (AllTablesTable) catalog.getTable(new Identifier(SYSTEM_DATABASE_NAME, ALL_TABLES));
    }

    @Test
    public void testAllTablesTable() throws Exception {
        List<String> result =
                read(allTablesTable).stream().map(Objects::toString).collect(Collectors.toList());
        result = result.stream().filter(r -> !r.contains("path")).collect(Collectors.toList());
        assertThat(result)
                .containsOnly(
                        "+I(default,T,table,true,true,null,null,null,null,null,null,null,null,null)");
    }

    @Test
    void testDistinctIdentifiersWithSameFullName() throws Exception {
        Identifier first = Identifier.create("sales.cn", "orders");
        Identifier second = Identifier.create("sales", "cn.orders");
        for (Identifier id : Arrays.asList(first, second)) {
            catalog.createDatabase(id.getDatabaseName(), false);
            catalog.createTable(
                    id,
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .option("owner-db", id.getDatabaseName())
                            .build(),
                    false);
        }

        // The setup loaded sys.tables before these two tables existed.
        Identifier tables = Identifier.create(SYSTEM_DATABASE_NAME, ALL_TABLES);
        catalog.invalidateTable(tables);
        assertThat(read(catalog.getTable(tables)))
                .extracting(row -> row.getString(0).toString(), row -> row.getString(1).toString())
                .contains(tuple("sales.cn", "orders"), tuple("sales", "cn.orders"));
        Table options =
                catalog.getTable(Identifier.create(SYSTEM_DATABASE_NAME, ALL_TABLE_OPTIONS));
        assertThat(read(options))
                .filteredOn(row -> "owner-db".equals(row.getString(2).toString()))
                .extracting(
                        row -> row.getString(0).toString(),
                        row -> row.getString(1).toString(),
                        row -> row.getString(3).toString())
                .containsExactlyInAnyOrder(
                        tuple("sales.cn", "orders", "sales.cn"),
                        tuple("sales", "cn.orders", "sales"));
    }

    @Test
    void testListsRemainingTablesWhenListedTableDisappears() throws Exception {
        Catalog reader = spy(DelegateCatalog.rootCatalog(catalog));
        // The first name was listed before a concurrent rename.
        doReturn(Arrays.asList("OldName", "T")).when(reader).listTables(database);

        Table tables = reader.getTable(Identifier.create(SYSTEM_DATABASE_NAME, ALL_TABLES));
        assertThat(read(tables))
                .extracting(row -> row.getString(1).toString())
                .containsExactly("T");
    }

    @Test
    void testAllTablesTableWithOwnerField() throws Exception {
        ReadonlyTable table = allTablesTable;

        RowType readType =
                new RowType(
                        Arrays.asList(
                                TABLE_TYPE.getField(0), // database_name
                                TABLE_TYPE.getField(1), // table_name
                                TABLE_TYPE.getField(5))); // owner (field ID 5)

        InnerTableScan scan = table.newScan();
        InnerTableRead read = table.newRead().withReadType(readType);

        List<InternalRow> rows = new java.util.ArrayList<>();
        try (RecordReader<InternalRow> reader = read.createReader(scan.plan())) {
            reader.forEachRemaining(rows::add);
        }

        assertThat(rows).isNotEmpty();
        for (InternalRow row : rows) {
            assertThat(row.getFieldCount()).isEqualTo(3);
            assertThat(row.isNullAt(2) || row.getString(2) != null).isTrue();
        }
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(TABLE_TYPE);
        int databaseName = builder.indexOf("database_name");
        int tableName = builder.indexOf("table_name");
        Predicate filter = builder.equal(databaseName, BinaryString.fromString(database));
        Predicate missing = builder.contains(databaseName, BinaryString.fromString("ZZZ_MISSING"));

        assertThat(readWithFilter(filter, tableName))
                .containsExactly(GenericRow.of(BinaryString.fromString("T")));
        assertThat(readWithFilter(missing, tableName)).isEmpty();
    }

    private List<InternalRow> readWithFilter(Predicate filter, int... projection) throws Exception {
        ReadBuilder readBuilder =
                allTablesTable.newReadBuilder().withFilter(filter).withProjection(projection);
        RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
