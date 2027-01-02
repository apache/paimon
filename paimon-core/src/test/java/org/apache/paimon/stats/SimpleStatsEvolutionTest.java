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

package org.apache.paimon.stats;

import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.schema.IndexCastMapping;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.apache.paimon.io.DataFileTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SimpleStatsEvolution}. */
public class SimpleStatsEvolutionTest {

    @Test
    public void testRenamedVectorWithDottedColumnName() {
        DataField old = new DataField(0, "a.b", DataTypes.VECTOR(2, DataTypes.FLOAT()));
        DataField renamed = new DataField(0, "embedding", old.type());
        DataField id = new DataField(1, "id", DataTypes.INT());
        DataField parent =
                new DataField(2, "a", DataTypes.ROW(DataTypes.FIELD(3, "b", DataTypes.INT())));
        SimpleStatsEvolutions evolutions =
                new SimpleStatsEvolutions(
                        schemaId ->
                                schemaId == 0
                                        ? Arrays.asList(old, id, parent)
                                        : Arrays.asList(id, renamed),
                        1L);
        SimpleStats stats =
                new SimpleStats(
                        row(0, 0), row(0, 0), BinaryArray.fromLongArray(new Long[] {1L, 0L}));
        InternalArray counts =
                evolutions
                        .getOrCreate(0L)
                        .evolution(stats, 2L, Arrays.asList("id", "a.b"))
                        .nullCounts();
        assertThat(counts.getLong(0)).isEqualTo(1L);
        assertThat(counts.isNullAt(1)).isTrue();
    }

    @Test
    public void testEmptyNullCountsWithAmbiguousVector() {
        RowType type =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("a.b", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .field("a", DataTypes.ROW(DataTypes.FIELD(3, "b", DataTypes.INT())))
                        .build();
        SimpleStatsEvolution evolution = new SimpleStatsEvolution(type, null, null);
        BinaryArray empty = BinaryArray.fromLongArray(new Long[0]);
        BinaryRow bounds =
                new InternalRowSerializer(type).toBinaryRow(GenericRow.of(42, null, null));
        SimpleStats stats = new SimpleStats(bounds, bounds, empty);
        SimpleStatsEvolution.Result result = evolution.evolution(stats, 1L, null);
        assertThat(result.minValues().getInt(0)).isEqualTo(42);
        assertThat(result.nullCounts().isNullAt(0)).isTrue();
        assertThat(evolution.evolution(empty, 1L, null).isNullAt(0)).isTrue();
    }

    @Test
    public void testFromBinary() {
        TableSchema dataSchema =
                new TableSchema(
                        0,
                        Arrays.asList(
                                new DataField(0, "a", new IntType()),
                                new DataField(1, "b", new IntType()),
                                new DataField(2, "c", new IntType()),
                                new DataField(3, "d", new IntType())),
                        3,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");
        TableSchema tableSchema =
                new TableSchema(
                        0,
                        Arrays.asList(
                                new DataField(1, "c", new IntType()),
                                new DataField(3, "a", new IntType()),
                                new DataField(5, "d", new IntType()),
                                new DataField(6, "e", new IntType()),
                                new DataField(7, "b", new IntType())),
                        7,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");

        IndexCastMapping indexCastMapping =
                SchemaEvolutionUtil.createIndexCastMapping(
                        tableSchema.fields(), dataSchema.fields());
        int[] indexMapping = indexCastMapping.getIndexMapping();
        SimpleStatsEvolution evolution =
                new SimpleStatsEvolution(
                        tableSchema.logicalRowType(),
                        indexMapping,
                        indexCastMapping.getCastMapping());
        BinaryRow minRowData = row(1, 2, 3, 4);
        BinaryRow maxRowData = row(100, 99, 98, 97);
        Long[] nullCounts = new Long[] {1L, 0L, 10L, 100L};
        SimpleStats stats =
                new SimpleStats(minRowData, maxRowData, BinaryArray.fromLongArray(nullCounts));
        SimpleStatsEvolution.Result result = evolution.evolution(stats, 1000L, null);
        InternalRow min = result.minValues();
        InternalRow max = result.maxValues();
        InternalArray nulls = result.nullCounts();

        checkFieldStats(min, max, nulls, 0, 2, 99, 0L);
        checkFieldStats(min, max, nulls, 1, 4, 97, 100L);
        checkFieldStats(min, max, nulls, 2, null, null, 1000L);
        checkFieldStats(min, max, nulls, 3, null, null, 1000L);
        checkFieldStats(min, max, nulls, 4, null, null, 1000L);
    }

    private void checkFieldStats(
            InternalRow minRow,
            InternalRow maxRow,
            InternalArray nulls,
            int i,
            Integer min,
            Integer max,
            Long nullCount) {
        assertThat(minRow.isNullAt(i) ? null : minRow.getInt(i)).isEqualTo(min);
        assertThat(maxRow.isNullAt(i) ? null : maxRow.getInt(i)).isEqualTo(max);
        assertThat(nulls.getLong(i)).isEqualTo(nullCount);
    }
}
