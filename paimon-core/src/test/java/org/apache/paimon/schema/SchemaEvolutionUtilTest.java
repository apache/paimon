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

import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SchemaEvolutionUtil}. */
public class SchemaEvolutionUtilTest {

    private final List<DataField> dataFields =
            Arrays.asList(
                    new DataField(0, "a", new IntType()),
                    new DataField(1, "b", new IntType()),
                    new DataField(2, "c", new IntType()),
                    new DataField(3, "d", new IntType()));
    private final List<DataField> tableFields1 =
            Arrays.asList(
                    new DataField(1, "c", new BigIntType()),
                    new DataField(3, "a", new FloatType()),
                    new DataField(5, "d", new IntType()),
                    new DataField(6, "e", new IntType()));
    private final List<DataField> tableFields2 =
            Arrays.asList(
                    new DataField(1, "c", new DoubleType()),
                    new DataField(3, "d", new DecimalType(10, 2)),
                    new DataField(5, "f", new BigIntType()),
                    new DataField(7, "a", new FloatType()),
                    new DataField(8, "b", new IntType()),
                    new DataField(9, "e", new DoubleType()));

    @Test
    public void testRetainCastedArrayElements() {
        DataField input =
                DataTypes.FIELD(
                        0,
                        "items",
                        DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(1, "v", DataTypes.INT()))));
        DataField target =
                input.newType(
                        DataTypes.ARRAY(
                                DataTypes.ROW(DataTypes.FIELD(1, "v", DataTypes.BIGINT()))));
        GenericArray array = new GenericArray(new Object[] {GenericRow.of(10), GenericRow.of(20)});
        InternalArray casted =
                SchemaEvolutionUtil.createIndexCastMapping(
                                Collections.singletonList(target), Collections.singletonList(input))
                        .getCastMapping()[0]
                        .getFieldOrNull(GenericRow.of(array));
        InternalRow first = casted.getRow(0, 1);
        InternalRow second = casted.getRow(1, 1);
        assertThat(first.getLong(0)).isEqualTo(10L);
        assertThat(second.getLong(0)).isEqualTo(20L);
    }

    @Test
    public void testRejectMapKeyTypeChange() {
        DataField input = DataTypes.FIELD(0, "m", DataTypes.MAP(DataTypes.INT(), DataTypes.INT()));
        DataField target = input.newType(DataTypes.MAP(DataTypes.BIGINT(), DataTypes.INT()));
        assertThatThrownBy(
                        () ->
                                SchemaEvolutionUtil.createIndexCastMapping(
                                        Collections.singletonList(target),
                                        Collections.singletonList(input)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("different key types");
    }

    @Test
    public void testCreateIndexMapping() {
        assertThat(SchemaEvolutionUtil.createIndexMapping(dataFields, dataFields)).isNull();
        assertThat(SchemaEvolutionUtil.createIndexMapping(Collections.emptyList(), dataFields))
                .isEmpty();
        assertThat(SchemaEvolutionUtil.createIndexMapping(dataFields.subList(0, 2), dataFields))
                .containsExactly(0, 1);
        int[] indexMapping = SchemaEvolutionUtil.createIndexMapping(tableFields1, dataFields);

        assert indexMapping != null;
        assertThat(indexMapping.length).isEqualTo(tableFields1.size()).isEqualTo(4);
        assertThat(indexMapping[0]).isEqualTo(1);
        assertThat(indexMapping[1]).isEqualTo(3);
        assertThat(indexMapping[2]).isLessThan(0);
        assertThat(indexMapping[3]).isLessThan(0);
    }

    @Test
    public void testDevolveDataFilters() {
        List<Predicate> predicates = new ArrayList<>();
        predicates.add(
                new LeafPredicate(
                        IsNull.INSTANCE, DataTypes.INT(), 0, "c", Collections.emptyList()));
        // Field 9->e is not exist in data
        predicates.add(
                new LeafPredicate(
                        IsNotNull.INSTANCE, DataTypes.INT(), 9, "e", Collections.emptyList()));
        // Field 7->a is not exist in data
        predicates.add(
                new LeafPredicate(
                        IsNull.INSTANCE, DataTypes.INT(), 7, "a", Collections.emptyList()));

        List<Predicate> filters =
                SchemaEvolutionUtil.devolveFilters(tableFields2, dataFields, predicates, false);
        assertThat(filters).isNotNull();
        assertThat(filters.size()).isEqualTo(1);

        LeafPredicate child1 = (LeafPredicate) filters.get(0);
        assertThat(child1.function()).isEqualTo(IsNull.INSTANCE);
        FieldRef fieldRef = child1.fieldRefOptional().get();
        assertThat(fieldRef.name()).isEqualTo("b");
        assertThat(fieldRef.index()).isEqualTo(1);
    }
}
