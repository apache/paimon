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

package org.apache.paimon.format.orc.filter;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;

import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf;
import org.assertj.core.util.Lists;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit Tests for {@link org.apache.paimon.format.orc.filter.OrcPredicateFunctionVisitor}. */
public class OrcFilterConverterTest {

    @Test
    public void testBoundingBoxIsNotPushedDown() {
        PredicateBuilder builder =
                new PredicateBuilder(RowType.of(DataTypes.INT(), DataTypes.GEOMETRY()));
        Predicate bbox = builder.bboxIntersects(1, 0, 0, 1, 1);

        assertThat(bbox.visit(OrcPredicateFunctionVisitor.VISITOR)).isEmpty();
        assertThat(
                        PredicateBuilder.and(builder.equal(0, 7), bbox)
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEmpty();
        assertThat(
                        PredicateBuilder.or(builder.equal(0, 7), bbox)
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEmpty();
    }

    @Test
    public void testApplyCompoundPredicate() {

        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "long1", new BigIntType()))));
        test(
                builder.in(0, Arrays.asList(1L, 2L, 3L)),
                new OrcFilters.Or(
                        new OrcFilters.Equals("long1", PredicateLeaf.Type.LONG, 1),
                        new OrcFilters.Or(
                                new OrcFilters.Equals("long1", PredicateLeaf.Type.LONG, 2),
                                new OrcFilters.Equals("long1", PredicateLeaf.Type.LONG, 3))),
                true);

        test(
                builder.between(0, 1L, 3L),
                new OrcFilters.And(
                        new OrcFilters.Not(
                                new OrcFilters.LessThan("long1", PredicateLeaf.Type.LONG, 1)),
                        new OrcFilters.LessThanEquals("long1", PredicateLeaf.Type.LONG, 3)),
                true);

        test(
                builder.notIn(0, Arrays.asList(1L, 2L, 3L)),
                new OrcFilters.And(
                        new OrcFilters.Not(
                                new OrcFilters.Equals("long1", PredicateLeaf.Type.LONG, 1)),
                        new OrcFilters.And(
                                new OrcFilters.Not(
                                        new OrcFilters.Equals("long1", PredicateLeaf.Type.LONG, 2)),
                                new OrcFilters.Not(
                                        new OrcFilters.Equals(
                                                "long1", PredicateLeaf.Type.LONG, 3)))),
                true);

        assertThat(
                        builder.in(
                                        0,
                                        LongStream.range(1L, 22L)
                                                .boxed()
                                                .collect(Collectors.toList()))
                                .visit(OrcPredicateFunctionVisitor.VISITOR)
                                .isPresent())
                .isTrue();

        assertThat(
                        builder.notIn(
                                        0,
                                        LongStream.range(1L, 22L)
                                                .boxed()
                                                .collect(Collectors.toList()))
                                .visit(OrcPredicateFunctionVisitor.VISITOR)
                                .isPresent())
                .isTrue();
    }

    @ParameterizedTest
    @MethodSource("dataTypeProvider")
    public void testApplyPredicate(Tuple4 tuple4) {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "fieldName", tuple4.dataType))));

        test(
                builder.isNull(0),
                new OrcFilters.IsNull("fieldName", tuple4.type),
                tuple4.canPushDown);
        test(
                builder.isNotNull(0),
                new OrcFilters.Not(new OrcFilters.IsNull("fieldName", tuple4.type)),
                tuple4.canPushDown);
        test(
                builder.equal(0, tuple4.value),
                new OrcFilters.Equals("fieldName", tuple4.type, tuple4.value),
                tuple4.canPushDown);

        test(
                builder.notEqual(0, tuple4.value),
                new OrcFilters.Not(new OrcFilters.Equals("fieldName", tuple4.type, tuple4.value)),
                tuple4.canPushDown);
        test(
                builder.lessThan(0, tuple4.value),
                new OrcFilters.LessThan("fieldName", tuple4.type, tuple4.value),
                tuple4.canPushDown);
        test(
                builder.lessOrEqual(0, tuple4.value),
                new OrcFilters.LessThanEquals("fieldName", tuple4.type, tuple4.value),
                tuple4.canPushDown);
        test(
                builder.greaterThan(0, tuple4.value),
                new OrcFilters.Not(
                        new OrcFilters.LessThanEquals("fieldName", tuple4.type, tuple4.value)),
                tuple4.canPushDown);
        test(
                builder.greaterOrEqual(0, tuple4.value),
                new OrcFilters.Not(new OrcFilters.LessThan("fieldName", tuple4.type, tuple4.value)),
                tuple4.canPushDown);

        test(
                builder.in(0, Collections.singletonList(tuple4.value)),
                new OrcFilters.Equals("fieldName", tuple4.type, tuple4.value),
                tuple4.canPushDown);

        test(
                builder.notIn(0, Collections.singletonList(tuple4.value)),
                new OrcFilters.Not(new OrcFilters.Equals("fieldName", tuple4.type, tuple4.value)),
                tuple4.canPushDown);
    }

    @Test
    public void testInPredicateWithMultipleValues() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "testField", new BigIntType()))));

        // Test IN with multiple values
        test(
                builder.in(0, Arrays.asList(1L, 2L, 3L)),
                new OrcFilters.Or(
                        new OrcFilters.Equals("testField", PredicateLeaf.Type.LONG, 1L),
                        new OrcFilters.Or(
                                new OrcFilters.Equals("testField", PredicateLeaf.Type.LONG, 2L),
                                new OrcFilters.Equals("testField", PredicateLeaf.Type.LONG, 3L))),
                true);

        // Test NOT IN with multiple values
        test(
                builder.notIn(0, Arrays.asList(1L, 2L, 3L)),
                new OrcFilters.And(
                        new OrcFilters.Not(
                                new OrcFilters.Equals("testField", PredicateLeaf.Type.LONG, 1L)),
                        new OrcFilters.And(
                                new OrcFilters.Not(
                                        new OrcFilters.Equals(
                                                "testField", PredicateLeaf.Type.LONG, 2L)),
                                new OrcFilters.Not(
                                        new OrcFilters.Equals(
                                                "testField", PredicateLeaf.Type.LONG, 3L)))),
                true);
    }

    @Test
    public void testInPredicateWithManyValues() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "testField", new BigIntType()))));

        // Test IN with >20 values (should use real IN operation)
        List<Object> manyValues = LongStream.range(1L, 22L).boxed().collect(Collectors.toList());
        test(
                builder.in(0, manyValues),
                new OrcFilters.In("testField", PredicateLeaf.Type.LONG, manyValues.toArray()),
                true);

        // Test NOT IN with >20 values (should use real NOT IN operation)
        test(
                builder.notIn(0, manyValues),
                new OrcFilters.Not(
                        new OrcFilters.In(
                                "testField", PredicateLeaf.Type.LONG, manyValues.toArray())),
                true);
    }

    /**
     * {@link PredicateBuilder#in(int, List)} special-cases an empty literal list the same way it
     * special-cases more than 20, building a raw {@code In} leaf rather than an OR chain - so an
     * empty list reaches {@link OrcPredicateFunctionVisitor#visitIn} exactly like the many-values
     * case above. Unlike parquet-mr, Hive's own {@code SearchArgument.Builder.in(...)} rejects a
     * zero-length varargs call with {@code IllegalArgumentException("Can't create in expression
     * with no arguments")}, so this predicate must never reach it - the visitor has to decline the
     * pushdown for an empty literal list instead of building an {@code OrcFilters.In} with an empty
     * array.
     */
    @Test
    public void testInPredicateWithEmptyValuesIsNotPushedDown() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "testField", new BigIntType()))));

        assertThat(
                        builder.in(0, Collections.emptyList())
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(
                        builder.notIn(0, Collections.emptyList())
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());

        // or()/and() only fold away AlwaysFalse.INSTANCE, not an empty In leaf, so the leaf
        // survives into a compound; a declined child must decline the whole compound, not crash.
        assertThat(
                        PredicateBuilder.or(
                                        builder.in(0, Collections.emptyList()),
                                        builder.equal(0, 1L))
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(
                        PredicateBuilder.and(
                                        builder.notIn(0, Collections.emptyList()),
                                        builder.equal(0, 1L))
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
    }

    @Test
    public void testIsNaN() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Arrays.asList(
                                        new DataField(0, "floatField", new FloatType()),
                                        new DataField(1, "doubleField", new DoubleType()))));

        // ORC has no isNaN SearchArgument leaf, so the visitor must skip push-down and
        // return Optional.empty() instead of throwing UnsupportedOperationException.
        assertThat(builder.isNaN(0).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(builder.isNaN(1).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
    }

    @Test
    public void testSignedZeroIsNotPushedDown() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Arrays.asList(
                                        new DataField(0, "floatField", new FloatType()),
                                        new DataField(1, "doubleField", new DoubleType()))));

        assertThat(builder.equal(0, 0.0f).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(builder.equal(0, -0.0f).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(builder.greaterThan(0, -0.0f).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(builder.equal(1, 0.0d).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(builder.equal(1, -0.0d).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(builder.greaterThan(1, -0.0d).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(
                        builder.in(1, Arrays.asList(-1.0d, 0.0d))
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
        assertThat(builder.equal(1, 1.0d).visit(OrcPredicateFunctionVisitor.VISITOR)).isPresent();
    }

    @Test
    public void testNotLike() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "stringField", new VarCharType()))));

        assertThat(
                        builder.notLike(0, BinaryString.fromString("%value%"))
                                .visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEqualTo(Optional.empty());
    }

    private void test(Predicate predicate, OrcFilters.Predicate orcPredicate, boolean canPushDown) {
        Optional<OrcFilters.Predicate> optionalPredicate =
                predicate.visit(OrcPredicateFunctionVisitor.VISITOR);
        if (canPushDown) {

            // asset the literal is same.
            optionalPredicate.ifPresent(
                    value -> assertThat(value).hasToString(orcPredicate.toString()));

            // asset the type is same.
            if (predicate instanceof LeafPredicate
                    && orcPredicate instanceof OrcFilters.ColumnPredicate) {
                OrcFilters.ColumnPredicate columnPredicate =
                        (OrcFilters.ColumnPredicate) orcPredicate;
                assertThat(
                                OrcPredicateFunctionVisitor.toOrcType(
                                        ((LeafPredicate) predicate)
                                                .fieldRefOptional()
                                                .get()
                                                .type()))
                        .isEqualTo(columnPredicate.literalType);
            }
        } else {
            assertThat(optionalPredicate).isEqualTo(Optional.empty());
        }
    }

    static Stream<Tuple4> dataTypeProvider() {
        // TODO : add date and timestamp type
        return Stream.of(
                Tuple4.of(new RowType(Lists.newArrayList()), null, null, false),
                Tuple4.of(new MultisetType(new TimeType()), null, null, false),
                Tuple4.of(new ArrayType(new TimeType()), null, null, false),
                Tuple4.of(new MapType(new BooleanType(), new BooleanType()), null, null, false),
                Tuple4.of(new TimeType(), PredicateLeaf.Type.LONG, 10, true),
                Tuple4.of(new BinaryType(), PredicateLeaf.Type.STRING, LocalDateTime.now(), false),
                Tuple4.of(
                        new VarBinaryType(), PredicateLeaf.Type.STRING, LocalDateTime.now(), false),
                Tuple4.of(new BooleanType(), PredicateLeaf.Type.BOOLEAN, true, true),
                Tuple4.of(new CharType(), PredicateLeaf.Type.STRING, "a", true),
                Tuple4.of(new VarCharType(), PredicateLeaf.Type.STRING, "paimon", true),
                Tuple4.of(
                        new DecimalType(),
                        PredicateLeaf.Type.DECIMAL,
                        Decimal.fromBigDecimal(new BigDecimal("1.23"), 10, 2),
                        true),
                Tuple4.of(new FloatType(), PredicateLeaf.Type.FLOAT, 1.2, true),
                Tuple4.of(new DoubleType(), PredicateLeaf.Type.FLOAT, 3.4, true),
                Tuple4.of(new TinyIntType(), PredicateLeaf.Type.LONG, 10, true),
                Tuple4.of(new SmallIntType(), PredicateLeaf.Type.LONG, 10, true),
                Tuple4.of(new BigIntType(), PredicateLeaf.Type.LONG, 10, true),
                Tuple4.of(new IntType(), PredicateLeaf.Type.LONG, 10, true));
    }

    @Test
    public void testNegativeFractionalTimestampPushdownSuppressed() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "ts", new TimestampType(6)))));
        Timestamp literal =
                Timestamp.fromLocalDateTime(
                        LocalDateTime.of(1969, 12, 31, 23, 59, 58, 999_000_000));
        assertThat(builder.greaterThan(0, literal).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEmpty();
        assertThat(builder.equal(0, literal).visit(OrcPredicateFunctionVisitor.VISITOR)).isEmpty();
        assertThat(builder.notEqual(0, literal).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEmpty();
    }

    @Test
    public void testNegativeIntegralSecondTimestampRangePushdownSuppressed() {
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(
                                        new DataField(0, "ts", new TimestampType(6)))));
        Timestamp literal = Timestamp.fromEpochMillis(-2000L);
        assertThat(builder.greaterThan(0, literal).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEmpty();
        assertThat(builder.lessThan(0, literal).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEmpty();
    }

    static class Tuple4 {
        DataType dataType;
        PredicateLeaf.Type type;
        Serializable value;
        boolean canPushDown;

        Tuple4(
                DataType dataType,
                PredicateLeaf.Type type,
                Serializable value,
                boolean canPushDown) {
            this.dataType = dataType;
            this.type = type;
            this.value = value;
            this.canPushDown = canPushDown;
        }

        static Tuple4 of(
                DataType dataType,
                PredicateLeaf.Type type,
                Serializable value,
                boolean canPushDown) {
            return new Tuple4(dataType, type, value, canPushDown);
        }
    }
}
