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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.index.HashIndexFile.HASH_INDEX;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link TableIndexesTable}. */
public class TableIndexesTableTest extends TableTestBase {

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .primaryKey("id", "pt")
                        .partitionKeys("pt")
                        .option("bucket", "-1")
                        .build();
        catalog.createTable(identifier("T"), schema, false);
        writeWithBucketAssigner(getTable(identifier("T")), row -> 0, GenericRow.of(1, 1));

        Table table = catalog.getTable(identifier("T$table_indexes"));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        int indexType = builder.indexOf("index_type");
        int partition = builder.indexOf("partition");
        Predicate filter = builder.equal(indexType, BinaryString.fromString(HASH_INDEX));
        Predicate missing = builder.contains(indexType, BinaryString.fromString("ZZZ_MISSING"));

        assertThat(readWithFilter(table, filter, partition))
                .containsExactly(GenericRow.of(BinaryString.fromString("{1}")));
        assertThat(readWithFilter(table, missing, partition)).isEmpty();
    }

    private List<InternalRow> readWithFilter(Table table, Predicate filter, int... projection)
            throws Exception {
        ReadBuilder readBuilder =
                table.newReadBuilder().withFilter(filter).withProjection(projection);
        RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
