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

import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.ConcatTransform;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.NotEqual;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.UpperTransform;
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
    public void testCreateIndexMapping() {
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

    @Test
    public void testDevolveEmptyAndNullFilters() {
        assertThat(SchemaEvolutionUtil.devolveFilters(tableFields2, dataFields, null, false))
                .isEmpty();
        assertThat(
                        SchemaEvolutionUtil.devolveFilters(
                                tableFields2, dataFields, Collections.emptyList(), false))
                .isEmpty();
    }

    @Test
    public void testDevolveFiltersWideSchemaRenameReorderAndCompound() {
        int numCols = 1024;
        List<DataField> wideDataFields = new ArrayList<>(numCols);
        for (int i = 0; i < numCols; i++) {
            if (i == 60 || i == 61) {
                wideDataFields.add(new DataField(i, "orig_" + i, DataTypes.STRING()));
            } else {
                wideDataFields.add(new DataField(i, "orig_" + i, DataTypes.INT()));
            }
        }

        // Reorder and rename selected columns in table schema, widen orig_700 to BIGINT, add new
        // field 2000.
        List<DataField> wideTableFields = new ArrayList<>(numCols + 1);
        for (int i = numCols - 1; i >= 0; i--) {
            if (i == 50) {
                wideTableFields.add(new DataField(i, "renamed_50", DataTypes.INT()));
            } else if (i == 60) {
                wideTableFields.add(new DataField(i, "renamed_60", DataTypes.STRING()));
            } else if (i == 61) {
                wideTableFields.add(new DataField(i, "orig_61", DataTypes.STRING()));
            } else if (i == 700) {
                wideTableFields.add(new DataField(i, "widened_700", DataTypes.BIGINT()));
            } else {
                wideTableFields.add(new DataField(i, "orig_" + i, DataTypes.INT()));
            }
        }
        wideTableFields.add(new DataField(2000, "added_col", DataTypes.INT()));

        LeafPredicate p1 =
                new LeafPredicate(
                        Equal.INSTANCE,
                        DataTypes.INT(),
                        0,
                        "renamed_50",
                        Collections.singletonList(42));
        LeafPredicate p2 =
                new LeafPredicate(
                        Equal.INSTANCE,
                        DataTypes.BIGINT(),
                        1,
                        "widened_700",
                        Collections.singletonList(123L));
        LeafPredicate pNew =
                new LeafPredicate(
                        Equal.INSTANCE,
                        DataTypes.INT(),
                        numCols,
                        "added_col",
                        Collections.singletonList(7));
        LeafPredicate pUpper =
                LeafPredicate.of(
                        new UpperTransform(
                                Collections.singletonList(
                                        new FieldRef(963, "renamed_60", DataTypes.STRING()))),
                        IsNotNull.INSTANCE,
                        Collections.emptyList());
        LeafPredicate pConcat =
                LeafPredicate.of(
                        new ConcatTransform(
                                Arrays.asList(
                                        new FieldRef(963, "renamed_60", DataTypes.STRING()),
                                        new FieldRef(962, "orig_61", DataTypes.STRING()))),
                        IsNotNull.INSTANCE,
                        Collections.emptyList());
        Predicate compoundOr = PredicateBuilder.or(p1, p2);
        Predicate mixedOr = PredicateBuilder.or(p1, pUpper);
        Predicate mixedAnd = PredicateBuilder.and(p1, pConcat);
        Predicate negatedCompound = PredicateBuilder.and(p1, p2).negate().get();

        List<Predicate> devolved =
                SchemaEvolutionUtil.devolveFilters(
                        wideTableFields,
                        wideDataFields,
                        Arrays.asList(
                                p1,
                                p2,
                                pNew,
                                pUpper,
                                pConcat,
                                compoundOr,
                                mixedOr,
                                mixedAnd,
                                negatedCompound),
                        false);
        assertThat(devolved).hasSize(4);

        LeafPredicate d1 = (LeafPredicate) devolved.get(0);
        assertThat(d1.fieldRefOptional().get().index()).isEqualTo(50);
        assertThat(d1.fieldRefOptional().get().name()).isEqualTo("orig_50");
        assertThat(d1.literals()).containsExactly(42);

        LeafPredicate d2 = (LeafPredicate) devolved.get(1);
        assertThat(d2.fieldRefOptional().get().index()).isEqualTo(700);
        assertThat(d2.fieldRefOptional().get().name()).isEqualTo("orig_700");
        assertThat(d2.fieldRefOptional().get().type()).isEqualTo(DataTypes.INT());
        assertThat(d2.literals()).containsExactly(123);

        CompoundPredicate dCompound = (CompoundPredicate) devolved.get(2);
        assertThat(dCompound.children()).containsExactly(d1, d2);

        CompoundPredicate dNegated = (CompoundPredicate) devolved.get(3);
        assertThat(dNegated.children()).hasSize(2);
        LeafPredicate dn1 = (LeafPredicate) dNegated.children().get(0);
        LeafPredicate dn2 = (LeafPredicate) dNegated.children().get(1);
        assertThat(dn1.function()).isEqualTo(NotEqual.INSTANCE);
        assertThat(dn1.fieldRefOptional().get().index()).isEqualTo(50);
        assertThat(dn1.fieldRefOptional().get().name()).isEqualTo("orig_50");
        assertThat(dn2.function()).isEqualTo(NotEqual.INSTANCE);
        assertThat(dn2.fieldRefOptional().get().index()).isEqualTo(700);
        assertThat(dn2.fieldRefOptional().get().name()).isEqualTo("orig_700");
        assertThat(dn2.literals()).containsExactly(123);

        // keepNewFieldFilter = true retains pNew unchanged.
        List<Predicate> devolvedKeepNew =
                SchemaEvolutionUtil.devolveFilters(
                        wideTableFields, wideDataFields, Collections.singletonList(pNew), true);
        assertThat(devolvedKeepNew).containsExactly(pNew);

        // Unknown field in tableFields still throws NullPointerException.
        LeafPredicate unknown =
                new LeafPredicate(
                        IsNull.INSTANCE,
                        DataTypes.INT(),
                        0,
                        "does_not_exist",
                        Collections.emptyList());
        assertThatThrownBy(
                        () ->
                                SchemaEvolutionUtil.devolveFilters(
                                        wideTableFields,
                                        wideDataFields,
                                        Collections.singletonList(unknown),
                                        false))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Find no field does_not_exist");
    }
}
