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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for reading append-only tables with a filter together with a limit or a TopN. */
public class AppendOnlyFilterLimitTest extends TableTestBase {

    @Test
    public void testFilterOnColumnWithChangedType() throws Exception {
        createTable();
        catalog.alterTable(
                identifier("T"), SchemaChange.updateColumnType("v", DataTypes.STRING()), false);
        Table table = catalog.getTable(identifier("T"));

        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(2, BinaryString.fromString("5"));
        assertThat(readWithLimit(table, filter, 1)).containsExactly(5);
        assertThat(readWithTopN(table, filter)).containsExactly(5);
    }

    @Test
    public void testFilterOnAddedColumn() throws Exception {
        createTable();
        catalog.alterTable(identifier("T"), SchemaChange.addColumn("n", DataTypes.INT()), false);
        Table table = catalog.getTable(identifier("T"));

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter = PredicateBuilder.or(builder.equal(3, 1), builder.equal(1, 5));
        assertThat(readWithLimit(table, filter, 1)).containsExactly(5);
        assertThat(readWithTopN(table, filter)).containsExactly(5);
    }

    @Test
    public void testFilterMixingPartitionAndDataColumns() throws Exception {
        Table table = createTable();

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter = PredicateBuilder.or(builder.equal(0, 2), builder.equal(1, 5));
        assertThat(readWithLimit(table, filter, 1)).containsExactly(5);
        assertThat(readWithTopN(table, filter)).containsExactly(5);
    }

    @Test
    public void testLimitAndTopNPushDownWithPartitionFilter() throws Exception {
        Table table = createTable();

        Predicate filter = new PredicateBuilder(table.rowType()).equal(0, 1);
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(filter);
        assertThat(read(readBuilder.withLimit(3), false)).containsExactly(0, 1, 2);

        readBuilder = table.newReadBuilder().withFilter(filter);
        assertThat(read(readBuilder.withTopN(topN(table)), false)).containsExactly(9);
    }

    /** One file with the rows (1, 0, 0), (1, 1, 1), ..., (1, 9, 9). */
    private Table createTable() throws Exception {
        Identifier id = identifier("T");
        catalog.createTable(
                id,
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .partitionKeys("pt")
                        .option("bucket", "-1")
                        .option("file-index.range-bitmap.columns", "k")
                        .build(),
                false);
        Table table = catalog.getTable(id);
        InternalRow[] rows = new InternalRow[10];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(1, i, i);
        }
        write(table, rows);
        return table;
    }

    private static TopN topN(Table table) {
        return new TopN(
                new FieldRef(1, "k", table.rowType().getTypeAt(1)), DESCENDING, NULLS_LAST, 1);
    }

    private static List<Integer> readWithLimit(Table table, Predicate filter, int limit)
            throws Exception {
        return read(table.newReadBuilder().withFilter(filter).withLimit(limit), true);
    }

    private static List<Integer> readWithTopN(Table table, Predicate filter) throws Exception {
        return read(table.newReadBuilder().withFilter(filter).withTopN(topN(table)), true);
    }

    private static List<Integer> read(ReadBuilder readBuilder, boolean executeFilter)
            throws Exception {
        TableRead read = readBuilder.newRead();
        if (executeFilter) {
            read = read.executeFilter();
        }
        List<Integer> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader = read.createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> result.add(row.getInt(1)));
        }
        return result;
    }
}
