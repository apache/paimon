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

package org.apache.paimon.predicate;

import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class LeafPredicateTest {

    @Test
    void testBinaryLiteralsRetainEqualityAndCacheIdentityAfterSerialization() throws Exception {
        for (DataType type : new DataType[] {DataTypes.BYTES(), DataTypes.BINARY(3)}) {
            PredicateBuilder builder =
                    new PredicateBuilder(RowType.of(type, DataTypes.ARRAY(type)));
            byte[] value = {0, (byte) 255, 127};
            for (Predicate predicate :
                    Arrays.asList(
                            builder.equal(0, value),
                            builder.in(0, Arrays.asList(new byte[] {1, 2, 3}, value, null)),
                            builder.arrayContains(1, value))) {
                Map<Predicate, String> cache = new HashMap<>();
                cache.put(predicate, "match");
                Set<Predicate> unique = new HashSet<>();
                unique.add(predicate);
                for (Predicate restored :
                        Arrays.asList(
                                JsonSerdeUtil.fromJson(
                                        JsonSerdeUtil.toJson(predicate), Predicate.class),
                                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.convertValue(
                                        predicate, Predicate.class),
                                InstantiationUtil.clone(predicate))) {
                    assertThat(restored).isEqualTo(predicate);
                    assertThat(predicate).isEqualTo(restored);
                    assertThat(restored.hashCode()).isEqualTo(predicate.hashCode());
                    assertThat(cache.get(restored)).isEqualTo("match");
                    assertThat(unique.add(restored)).isFalse();
                    assertThat(restored.toString()).isEqualTo(predicate.toString());
                    assertThat(restored.toString()).doesNotContain("[B@");
                }
            }
            assertThat(builder.equal(0, value)).isEqualTo(builder.equal(0, value.clone()));
            assertThat(builder.equal(0, value))
                    .isNotEqualTo(builder.equal(0, new byte[] {1, 2, 3}));
        }
    }

    @Test
    public void testReturnTrue() {
        LeafPredicate predicate = create();
        boolean result =
                predicate.test(
                        GenericRow.of(
                                BinaryString.fromString("ha"), BinaryString.fromString("-he")));
        assertThat(result).isTrue();
    }

    @Test
    public void testReturnFalse() {
        LeafPredicate predicate = create();
        boolean result =
                predicate.test(
                        GenericRow.of(
                                BinaryString.fromString("he"), BinaryString.fromString("-he")));
        assertThat(result).isFalse();
    }

    @Test
    public void testMinMax() {
        LeafPredicate predicate = create();
        boolean result = predicate.test(1, null, null, null);
        assertThat(result).isTrue();
    }

    @Test
    public void testClass() throws IOException, ClassNotFoundException {
        LeafPredicate predicate = create();
        LeafPredicate clone = InstantiationUtil.clone(predicate);
        assertThat(clone).isEqualTo(predicate);
        assertThat(clone.hashCode()).isEqualTo(predicate.hashCode());
        assertThat(clone.toString()).isEqualTo(predicate.toString());
    }

    @Test
    public void testArrayContainsSerializationUsesElementSerializer()
            throws IOException, ClassNotFoundException {
        PredicateBuilder builder =
                new PredicateBuilder(RowType.of(DataTypes.ARRAY(DataTypes.STRING())));
        LeafPredicate predicate =
                (LeafPredicate) builder.arrayContains(0, BinaryString.fromString("vip"));

        LeafPredicate clone = InstantiationUtil.clone(predicate);

        assertThat(clone).isEqualTo(predicate);
        assertThat(
                        clone.test(
                                GenericRow.of(
                                        new GenericArray(
                                                new BinaryString[] {
                                                    BinaryString.fromString("trial"),
                                                    BinaryString.fromString("vip")
                                                }))))
                .isTrue();
    }

    @Test
    public void testArraySetPredicateSerializationUsesElementSerializer()
            throws IOException, ClassNotFoundException {
        PredicateBuilder builder =
                new PredicateBuilder(RowType.of(DataTypes.ARRAY(DataTypes.STRING())));
        LeafPredicate overlap =
                (LeafPredicate)
                        builder.arraysOverlap(
                                0,
                                java.util.Arrays.asList(
                                        BinaryString.fromString("trial"),
                                        BinaryString.fromString("vip")));
        LeafPredicate containsAll =
                (LeafPredicate)
                        builder.arrayContainsAll(
                                0,
                                java.util.Arrays.asList(
                                        BinaryString.fromString("trial"),
                                        BinaryString.fromString("vip")));

        GenericRow row =
                GenericRow.of(
                        new GenericArray(
                                new BinaryString[] {
                                    BinaryString.fromString("trial"), BinaryString.fromString("vip")
                                }));
        assertThat(InstantiationUtil.clone(overlap).test(row)).isTrue();
        assertThat(InstantiationUtil.clone(containsAll).test(row)).isTrue();
    }

    @Test
    public void testVectorNullCountsWithoutBounds() {
        PredicateBuilder builder =
                new PredicateBuilder(RowType.of(DataTypes.VECTOR(2, DataTypes.FLOAT())));
        GenericRow bounds = new GenericRow(0);
        for (Long count : Arrays.asList(0L, 1L, 2L, null, -1L, 3L)) {
            GenericArray counts = new GenericArray(new Long[] {count});
            assertThat(builder.isNull(0).test(2, bounds, bounds, counts))
                    .isEqualTo(!Long.valueOf(0).equals(count));
            assertThat(builder.isNotNull(0).test(2, bounds, bounds, counts))
                    .isEqualTo(!Long.valueOf(2).equals(count));
        }
    }

    @Test
    public void testEmptyNullCountsWithCompleteBounds() {
        RowType type = RowType.of(DataTypes.STRING(), DataTypes.STRING());
        PredicateBuilder builder = new PredicateBuilder(type);
        InternalRowSerializer serializer = new InternalRowSerializer(type);
        BinaryRow bounds =
                serializer
                        .toBinaryRow(
                                GenericRow.of(
                                        BinaryString.fromString("sample"),
                                        BinaryString.fromString("1")))
                        .copy();
        BinaryArray nullCounts = BinaryArray.fromLongArray(new Long[0]);
        Predicate first = builder.equal(0, BinaryString.fromString("other"));
        Predicate second = builder.equal(1, BinaryString.fromString("1"));

        assertThat(first.test(1, bounds, bounds, nullCounts)).isFalse();
        assertThat(second.test(1, bounds, bounds, nullCounts)).isTrue();
        assertThat(builder.isNull(0).test(1, bounds, bounds, nullCounts)).isTrue();
        assertThat(builder.isNotNull(1).test(1, bounds, bounds, nullCounts)).isTrue();
        assertThat(PredicateBuilder.and(first, second).test(1, bounds, bounds, nullCounts))
                .isFalse();
        assertThat(PredicateBuilder.or(first, second).test(1, bounds, bounds, nullCounts)).isTrue();
    }

    @Test
    public void testNullComparisonLiteralWithUnknownNullCount() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.INT()));
        for (Predicate predicate :
                Arrays.asList(
                        builder.equal(0, null),
                        builder.notEqual(0, null),
                        builder.lessThan(0, null),
                        builder.lessOrEqual(0, null),
                        builder.greaterThan(0, null),
                        builder.greaterOrEqual(0, null))) {
            assertNullLiteralDoesNotMatchStats(predicate);
        }
    }

    @Test
    public void testNullBetweenBoundsWithUnknownNullCount() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.INT()));
        for (Predicate predicate :
                Arrays.asList(
                        builder.between(0, null, 3),
                        builder.between(0, 1, null),
                        builder.between(0, null, null))) {
            assertNullLiteralDoesNotMatchStats(predicate);
        }
    }

    private void assertNullLiteralDoesNotMatchStats(Predicate predicate) {
        for (InternalArray nullCounts :
                Arrays.asList(
                        BinaryArray.fromLongArray(new Long[0]),
                        BinaryArray.fromLongArray(new Long[] {null}),
                        BinaryArray.fromLongArray(new Long[] {0L}))) {
            assertThat(predicate.test(3, GenericRow.of(1), GenericRow.of(3), nullCounts)).isFalse();
        }
    }

    @Test
    public void testYearMinMax() {
        for (DataType type : new DataType[] {DataTypes.DATE(), DataTypes.TIMESTAMP()}) {
            YearTransform year = new YearTransform(new FieldRef(0, "f0", type));
            GenericRow min = day(type, 2023, 6, 1);
            GenericRow max = day(type, 2024, 3, 1);
            InternalArray noNulls = new GenericArray(new long[] {0});

            assertThat(yearStats(year, Equal.INSTANCE, min, max, noNulls, 2022)).isFalse();
            assertThat(yearStats(year, Equal.INSTANCE, min, max, noNulls, 2023)).isTrue();
            assertThat(yearStats(year, Equal.INSTANCE, min, max, noNulls, 2024)).isTrue();
            assertThat(yearStats(year, Equal.INSTANCE, min, max, noNulls, 2025)).isFalse();
            assertThat(yearStats(year, GreaterThan.INSTANCE, min, max, noNulls, 2024)).isFalse();
            assertThat(yearStats(year, GreaterOrEqual.INSTANCE, min, max, noNulls, 2024)).isTrue();
            assertThat(yearStats(year, LessThan.INSTANCE, min, max, noNulls, 2023)).isFalse();
            assertThat(yearStats(year, LessOrEqual.INSTANCE, min, max, noNulls, 2023)).isTrue();
            assertThat(yearStats(year, In.INSTANCE, min, max, noNulls, 2021, 2025)).isFalse();
            assertThat(yearStats(year, In.INSTANCE, min, max, noNulls, 2021, 2024)).isTrue();
            assertThat(yearStats(year, NotEqual.INSTANCE, min, max, noNulls, 2023)).isTrue();
            assertThat(yearStats(year, NotEqual.INSTANCE, min, min, noNulls, 2023)).isFalse();
            assertThat(yearStats(year, IsNull.INSTANCE, min, max, noNulls)).isFalse();
            assertThat(yearStats(year, IsNotNull.INSTANCE, min, max, noNulls)).isTrue();

            // a file of nulls, and a file without min/max
            GenericRow unknown = GenericRow.of((Object) null);
            InternalArray allNulls = new GenericArray(new long[] {10});
            assertThat(yearStats(year, Equal.INSTANCE, unknown, unknown, allNulls, 2023)).isFalse();
            assertThat(yearStats(year, IsNull.INSTANCE, unknown, unknown, allNulls)).isTrue();
            assertThat(yearStats(year, Equal.INSTANCE, unknown, unknown, noNulls, 2023)).isTrue();
        }
    }

    private static GenericRow day(DataType type, int year, int month, int dayOfMonth) {
        LocalDate date = LocalDate.of(year, month, dayOfMonth);
        return GenericRow.of(
                type.equals(DataTypes.DATE())
                        ? (Object) (int) date.toEpochDay()
                        : Timestamp.fromLocalDateTime(date.atStartOfDay()));
    }

    private static boolean yearStats(
            YearTransform year,
            LeafFunction function,
            GenericRow min,
            GenericRow max,
            InternalArray nullCounts,
            Object... literals) {
        return LeafPredicate.of(year, function, Arrays.asList(literals))
                .test(10, min, max, nullCounts);
    }

    private LeafPredicate create() {
        List<Object> inputs = new ArrayList<>();
        inputs.add(new FieldRef(0, "f0", DataTypes.STRING()));
        inputs.add(new FieldRef(1, "f1", DataTypes.STRING()));
        ConcatTransform transform = new ConcatTransform(inputs);
        List<Object> literals = new ArrayList<>();
        literals.add(BinaryString.fromString("ha-he"));
        return LeafPredicate.of(transform, Equal.INSTANCE, literals);
    }

    @Test
    public void testAlwaysTrueRow() {
        LeafPredicate predicate = alwaysTrue();
        assertThat(predicate.test(GenericRow.of(1))).isTrue();
        assertThat(predicate.test(GenericRow.of((Object) null))).isTrue();
    }

    @Test
    public void testAlwaysFalseRow() {
        LeafPredicate predicate = alwaysFalse();
        assertThat(predicate.test(GenericRow.of(1))).isFalse();
        assertThat(predicate.test(GenericRow.of((Object) null))).isFalse();
    }

    @Test
    public void testAlwaysTrueMinMax() {
        LeafPredicate predicate = alwaysTrue();
        assertThat(
                        predicate.test(
                                10,
                                GenericRow.of(1),
                                GenericRow.of(10),
                                new GenericArray(new long[] {0})))
                .isTrue();
        assertThat(predicate.test(1, null, null, null)).isTrue();
    }

    @Test
    public void testAlwaysFalseMinMax() {
        LeafPredicate predicate = alwaysFalse();
        assertThat(
                        predicate.test(
                                10,
                                GenericRow.of(1),
                                GenericRow.of(10),
                                new GenericArray(new long[] {0})))
                .isFalse();
        assertThat(predicate.test(1, null, null, null)).isFalse();
    }

    @Test
    public void testAlwaysTrueNegate() {
        LeafPredicate predicate = alwaysTrue();
        Predicate negated = predicate.negate().get();
        assertThat(negated).isInstanceOf(LeafPredicate.class);
        LeafPredicate negatedLeaf = (LeafPredicate) negated;
        assertThat(negatedLeaf.function()).isEqualTo(AlwaysFalse.INSTANCE);
        assertThat(negatedLeaf.test(GenericRow.of(1))).isFalse();
    }

    @Test
    public void testAlwaysFalseNegate() {
        LeafPredicate predicate = alwaysFalse();
        Predicate negated = predicate.negate().get();
        assertThat(negated).isInstanceOf(LeafPredicate.class);
        LeafPredicate negatedLeaf = (LeafPredicate) negated;
        assertThat(negatedLeaf.function()).isEqualTo(AlwaysTrue.INSTANCE);
        assertThat(negatedLeaf.test(GenericRow.of(1))).isTrue();
    }

    @Test
    public void testAlwaysTrueSerialization() throws IOException, ClassNotFoundException {
        LeafPredicate predicate = alwaysTrue();
        LeafPredicate clone = InstantiationUtil.clone(predicate);
        assertThat(clone).isEqualTo(predicate);
        assertThat(clone.hashCode()).isEqualTo(predicate.hashCode());
    }

    @Test
    public void testAlwaysFalseSerialization() throws IOException, ClassNotFoundException {
        LeafPredicate predicate = alwaysFalse();
        LeafPredicate clone = InstantiationUtil.clone(predicate);
        assertThat(clone).isEqualTo(predicate);
        assertThat(clone.hashCode()).isEqualTo(predicate.hashCode());
    }

    private LeafPredicate alwaysTrue() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of());
        return (LeafPredicate) builder.alwaysTrue();
    }

    private LeafPredicate alwaysFalse() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of());
        return (LeafPredicate) builder.alwaysFalse();
    }
}
