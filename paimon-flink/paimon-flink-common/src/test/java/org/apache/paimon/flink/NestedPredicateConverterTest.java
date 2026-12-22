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

package org.apache.paimon.flink;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.NestedFieldTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.PredicateRemapper;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.NestedFieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that {@link PredicateConverter} converts a predicate on a field nested inside a row, which
 * Flink hands down as a {@code NestedFieldReferenceExpression}.
 */
public class NestedPredicateConverterTest {

    private static final RowType DEEP =
            RowType.of(new DataType[] {DataTypes.INT()}, new String[] {"x"});

    private static final RowType NESTED =
            RowType.of(
                    new DataType[] {
                        DataTypes.INT(),
                        DataTypes.STRING(),
                        DataTypes.DOUBLE(),
                        DataTypes.BOOLEAN(),
                        DEEP,
                        DataTypes.FLOAT()
                    },
                    new String[] {"a", "b", "d", "flag", "inner", "f"});

    private static final RowType TABLE =
            RowType.of(
                    new DataType[] {DataTypes.INT(), NESTED, DataTypes.INT(), DataTypes.DOUBLE()},
                    new String[] {"pk", "s", "t", "td"});

    /**
     * The type the converter itself works on. Round-tripping through Flink's type system is what
     * {@link PredicateConverter#convert} does, and it assigns its own field ids, so expected
     * predicates have to be built from the same type to compare equal.
     */
    private static final RowType CONVERTED =
            LogicalTypeConversion.toDataType(LogicalTypeConversion.toLogicalType(TABLE));

    private static final PredicateBuilder BUILDER = new PredicateBuilder(CONVERTED);

    private static NestedFieldTransform transform(String... path) {
        return new NestedFieldTransform(
                new FieldRef(1, "s", CONVERTED.getTypeAt(1)), Arrays.asList(path));
    }

    private static final NestedFieldTransform S_A = transform("a");
    private static final NestedFieldTransform S_B = transform("b");
    private static final NestedFieldTransform S_D = transform("d");
    private static final NestedFieldTransform S_FLAG = transform("flag");
    private static final NestedFieldTransform S_INNER_X = transform("inner", "x");

    private static NestedFieldReferenceExpression ref(
            org.apache.flink.table.types.DataType type, String... path) {
        int[] indices = new int[path.length];
        return new NestedFieldReferenceExpression(path, indices, type);
    }

    private static NestedFieldReferenceExpression intRef(String... path) {
        return ref(org.apache.flink.table.api.DataTypes.INT(), path);
    }

    private static ResolvedExpression call(
            BuiltInFunctionDefinition func, ResolvedExpression... children) {
        return CallExpression.permanent(
                func, Arrays.asList(children), org.apache.flink.table.api.DataTypes.BOOLEAN());
    }

    private static ResolvedExpression not(ResolvedExpression child) {
        return call(BuiltInFunctionDefinitions.NOT, child);
    }

    private static Predicate convert(ResolvedExpression expression) {
        return PredicateConverter.convert(LogicalTypeConversion.toLogicalType(TABLE), expression)
                .orElse(null);
    }

    // ------------------------------------------------------------------------------------
    // comparisons
    // ------------------------------------------------------------------------------------

    @Test
    public void testNestedComparisons() {
        ValueLiteralExpression seven = new ValueLiteralExpression(7);

        assertThat(convert(call(BuiltInFunctionDefinitions.EQUALS, intRef("s", "a"), seven)))
                .isEqualTo(BUILDER.equal(S_A, 7));
        assertThat(convert(call(BuiltInFunctionDefinitions.NOT_EQUALS, intRef("s", "a"), seven)))
                .isEqualTo(BUILDER.notEqual(S_A, 7));
        assertThat(convert(call(BuiltInFunctionDefinitions.GREATER_THAN, intRef("s", "a"), seven)))
                .isEqualTo(BUILDER.greaterThan(S_A, 7));
        assertThat(
                        convert(
                                call(
                                        BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                        intRef("s", "a"),
                                        seven)))
                .isEqualTo(BUILDER.greaterOrEqual(S_A, 7));
        assertThat(convert(call(BuiltInFunctionDefinitions.LESS_THAN, intRef("s", "a"), seven)))
                .isEqualTo(BUILDER.lessThan(S_A, 7));
        assertThat(
                        convert(
                                call(
                                        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                                        intRef("s", "a"),
                                        seven)))
                .isEqualTo(BUILDER.lessOrEqual(S_A, 7));
    }

    /** The field may be on either side of the comparison; the operator flips with it. */
    @Test
    public void testNestedComparisonWithLiteralOnTheLeft() {
        ValueLiteralExpression seven = new ValueLiteralExpression(7);

        assertThat(convert(call(BuiltInFunctionDefinitions.GREATER_THAN, seven, intRef("s", "a"))))
                .isEqualTo(BUILDER.lessThan(S_A, 7));
        assertThat(convert(call(BuiltInFunctionDefinitions.LESS_THAN, seven, intRef("s", "a"))))
                .isEqualTo(BUILDER.greaterThan(S_A, 7));
    }

    @Test
    public void testNegatedNestedComparison() {
        ValueLiteralExpression seven = new ValueLiteralExpression(7);

        assertThat(convert(not(call(BuiltInFunctionDefinitions.EQUALS, intRef("s", "a"), seven))))
                .isEqualTo(BUILDER.notEqual(S_A, 7));
        assertThat(
                        convert(
                                not(
                                        call(
                                                BuiltInFunctionDefinitions.GREATER_THAN,
                                                intRef("s", "a"),
                                                seven))))
                .isEqualTo(BUILDER.lessOrEqual(S_A, 7));
    }

    // ------------------------------------------------------------------------------------
    // set, range, null and string predicates
    // ------------------------------------------------------------------------------------

    @Test
    public void testNestedInAndNotIn() {
        ResolvedExpression in =
                call(
                        BuiltInFunctionDefinitions.IN,
                        intRef("s", "a"),
                        new ValueLiteralExpression(1),
                        new ValueLiteralExpression(2));

        assertThat(convert(in)).isEqualTo(BUILDER.in(S_A, Arrays.asList(1, 2)));
        assertThat(convert(not(in))).isEqualTo(BUILDER.notIn(S_A, Arrays.asList(1, 2)));
    }

    /** {@code v NOT IN (..., NULL, ...)} is never true, whatever the field. */
    @Test
    public void testNestedNotInWithNullLiteralIsAlwaysFalse() {
        ResolvedExpression in =
                call(
                        BuiltInFunctionDefinitions.IN,
                        intRef("s", "a"),
                        new ValueLiteralExpression(1),
                        new ValueLiteralExpression(
                                null, org.apache.flink.table.api.DataTypes.INT()));

        assertThat(convert(not(in))).isEqualTo(PredicateBuilder.alwaysFalse());
    }

    @Test
    public void testNestedIsNullAndIsNotNull() {
        assertThat(convert(call(BuiltInFunctionDefinitions.IS_NULL, intRef("s", "a"))))
                .isEqualTo(BUILDER.isNull(S_A));
        assertThat(convert(call(BuiltInFunctionDefinitions.IS_NOT_NULL, intRef("s", "a"))))
                .isEqualTo(BUILDER.isNotNull(S_A));
        assertThat(convert(not(call(BuiltInFunctionDefinitions.IS_NULL, intRef("s", "a")))))
                .isEqualTo(BUILDER.isNotNull(S_A));
    }

    @Test
    public void testNestedBetweenAndNotBetween() {
        ResolvedExpression between =
                call(
                        BuiltInFunctionDefinitions.BETWEEN,
                        intRef("s", "a"),
                        new ValueLiteralExpression(1),
                        new ValueLiteralExpression(3));

        assertThat(convert(between)).isEqualTo(BUILDER.between(S_A, 1, 3));
        assertThat(convert(not(between)))
                .isEqualTo(BUILDER.between(S_A, 1, 3).negate().orElseThrow(AssertionError::new));
    }

    @Test
    public void testNestedLike() {
        NestedFieldReferenceExpression field =
                ref(org.apache.flink.table.api.DataTypes.STRING(), "s", "b");
        BinaryString ab = BinaryString.fromString("ab");
        ResolvedExpression prefix =
                call(BuiltInFunctionDefinitions.LIKE, field, new ValueLiteralExpression("ab%"));
        ResolvedExpression suffix =
                call(BuiltInFunctionDefinitions.LIKE, field, new ValueLiteralExpression("%ab"));
        ResolvedExpression contains =
                call(BuiltInFunctionDefinitions.LIKE, field, new ValueLiteralExpression("%ab%"));

        assertThat(convert(prefix)).isEqualTo(BUILDER.startsWith(S_B, ab));
        assertThat(convert(not(prefix))).isEqualTo(BUILDER.startsWith(S_B, ab).negate().get());
        assertThat(convert(suffix)).isEqualTo(BUILDER.endsWith(S_B, ab));
        assertThat(convert(contains)).isEqualTo(BUILDER.contains(S_B, ab));
    }

    @Test
    public void testNestedBooleanTests() {
        NestedFieldReferenceExpression flag =
                ref(org.apache.flink.table.api.DataTypes.BOOLEAN(), "s", "flag");

        assertThat(convert(call(BuiltInFunctionDefinitions.IS_TRUE, flag)))
                .isEqualTo(BUILDER.equal(S_FLAG, true));
        assertThat(convert(call(BuiltInFunctionDefinitions.IS_FALSE, flag)))
                .isEqualTo(BUILDER.equal(S_FLAG, false));
        assertThat(convert(call(BuiltInFunctionDefinitions.IS_NOT_TRUE, flag)))
                .isEqualTo(
                        PredicateBuilder.or(
                                BUILDER.isNull(S_FLAG), BUILDER.notEqual(S_FLAG, true)));
        assertThat(convert(call(BuiltInFunctionDefinitions.IS_NOT_FALSE, flag)))
                .isEqualTo(
                        PredicateBuilder.or(
                                BUILDER.isNull(S_FLAG), BUILDER.notEqual(S_FLAG, false)));
    }

    // ------------------------------------------------------------------------------------
    // floating point: comparisons on a nested FLOAT/DOUBLE are left to Flink
    // ------------------------------------------------------------------------------------

    /**
     * Flink compares FLOAT/DOUBLE with Java operators ({@code -0.0 = 0.0} holds), Paimon with
     * {@code compareTo} (it does not), so no comparison on a nested floating-point field is
     * converted: not in either operand order, not negated, not as IN or BETWEEN.
     */
    @Test
    public void testNestedFloatingPointComparisonsAreNotConverted() {
        NestedFieldReferenceExpression d =
                ref(org.apache.flink.table.api.DataTypes.DOUBLE(), "s", "d");
        NestedFieldReferenceExpression f =
                ref(org.apache.flink.table.api.DataTypes.FLOAT(), "s", "f");
        ValueLiteralExpression one = new ValueLiteralExpression(1.0d);
        ValueLiteralExpression two = new ValueLiteralExpression(2.0d);

        for (BuiltInFunctionDefinition comparison :
                Arrays.asList(
                        BuiltInFunctionDefinitions.EQUALS,
                        BuiltInFunctionDefinitions.NOT_EQUALS,
                        BuiltInFunctionDefinitions.GREATER_THAN,
                        BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                        BuiltInFunctionDefinitions.LESS_THAN,
                        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL)) {
            assertThat(convert(call(comparison, d, one))).as("s.d %s", comparison).isNull();
            assertThat(convert(call(comparison, one, d))).as("%s s.d", comparison).isNull();
            assertThat(convert(not(call(comparison, d, one))))
                    .as("NOT s.d %s", comparison)
                    .isNull();
            assertThat(convert(call(comparison, f, new ValueLiteralExpression(1.0f))))
                    .as("s.f %s", comparison)
                    .isNull();
        }

        ResolvedExpression in = call(BuiltInFunctionDefinitions.IN, d, one, two);
        assertThat(convert(in)).as("IN").isNull();
        assertThat(convert(not(in))).as("NOT IN").isNull();
        ResolvedExpression between = call(BuiltInFunctionDefinitions.BETWEEN, d, one, two);
        assertThat(convert(between)).as("BETWEEN").isNull();
        assertThat(convert(not(between))).as("NOT BETWEEN").isNull();
    }

    /** A null check is not a comparison and has no signed-zero problem, so it is still pushed. */
    @Test
    public void testNestedFloatingPointNullChecksAreStillConverted() {
        NestedFieldReferenceExpression d =
                ref(org.apache.flink.table.api.DataTypes.DOUBLE(), "s", "d");

        assertThat(convert(call(BuiltInFunctionDefinitions.IS_NULL, d)))
                .isEqualTo(BUILDER.isNull(S_D));
        assertThat(convert(call(BuiltInFunctionDefinitions.IS_NOT_NULL, d)))
                .isEqualTo(BUILDER.isNotNull(S_D));
    }

    /** The guard is for nested fields only: a top-level double converts as before. */
    @Test
    public void testTopLevelFloatingPointComparisonIsUnchanged() {
        ResolvedExpression equals =
                call(
                        BuiltInFunctionDefinitions.EQUALS,
                        new FieldReferenceExpression(
                                "td", org.apache.flink.table.api.DataTypes.DOUBLE(), 0, 3),
                        new ValueLiteralExpression(1.0d));

        assertThat(convert(equals)).isEqualTo(BUILDER.equal(3, 1.0d));
    }

    // ------------------------------------------------------------------------------------
    // field ids
    // ------------------------------------------------------------------------------------

    /**
     * On an evolved schema the table's field ids have gaps; a type round-tripped through Flink
     * numbers them afresh. Given the table's type, the nested transform carries the table's own
     * ids, so remapping it onto the table - as a masked read does - keeps its identity.
     */
    @Test
    public void testTableTypeEntryPointKeepsTheTablesFieldIds() {
        RowType evolved = evolvedTable();
        ResolvedExpression onC =
                call(
                        BuiltInFunctionDefinitions.EQUALS,
                        intRef("s", "c"),
                        new ValueLiteralExpression(7));

        Predicate predicate =
                PredicateConverter.convert(evolved, onC).orElseThrow(AssertionError::new);
        assertThatCode(() -> PredicateRemapper.remap(predicate, evolved))
                .doesNotThrowAnyException();
    }

    /**
     * Why callers pass the table's type: from a Flink type alone the converter cannot know the
     * table's ids, and the transform it builds carries renumbered ones.
     */
    @Test
    public void testFlinkTypeEntryPointCannotKnowTheTablesFieldIds() {
        RowType evolved = evolvedTable();
        ResolvedExpression onC =
                call(
                        BuiltInFunctionDefinitions.EQUALS,
                        intRef("s", "c"),
                        new ValueLiteralExpression(7));

        Predicate predicate =
                PredicateConverter.convert(LogicalTypeConversion.toLogicalType(evolved), onC)
                        .orElseThrow(AssertionError::new);
        assertThatThrownBy(() -> PredicateRemapper.remap(predicate, evolved))
                .hasMessageContaining("changed identity");
    }

    /** Only nested fields use the table's type; every top-level predicate converts as before. */
    @Test
    public void testTableTypeEntryPointLeavesTopLevelPredicatesUnchanged() {
        FieldReferenceExpression pk =
                new FieldReferenceExpression(
                        "pk", org.apache.flink.table.api.DataTypes.INT(), 0, 0);
        for (ResolvedExpression topLevel :
                Arrays.asList(
                        call(BuiltInFunctionDefinitions.EQUALS, pk, new ValueLiteralExpression(1)),
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN,
                                pk,
                                new ValueLiteralExpression(1)),
                        call(
                                BuiltInFunctionDefinitions.IN,
                                pk,
                                new ValueLiteralExpression(1),
                                new ValueLiteralExpression(2)),
                        call(BuiltInFunctionDefinitions.IS_NULL, pk))) {
            assertThat(PredicateConverter.convert(TABLE, topLevel))
                    .isEqualTo(
                            PredicateConverter.convert(
                                    LogicalTypeConversion.toLogicalType(TABLE), topLevel));
        }
    }

    /** {@code pk#0 s#1{a#2 b#3 c#6} t#4}: s.c was added after another column was dropped. */
    private static RowType evolvedTable() {
        RowType nested =
                new RowType(
                        Arrays.asList(
                                new DataField(2, "a", DataTypes.INT()),
                                new DataField(3, "b", DataTypes.STRING()),
                                new DataField(6, "c", DataTypes.INT())));
        return new RowType(
                Arrays.asList(
                        new DataField(0, "pk", DataTypes.INT()),
                        new DataField(1, "s", nested),
                        new DataField(4, "t", DataTypes.INT())));
    }

    // ------------------------------------------------------------------------------------
    // paths
    // ------------------------------------------------------------------------------------

    @Test
    public void testPathThroughSeveralRows() {
        assertThat(
                        convert(
                                call(
                                        BuiltInFunctionDefinitions.EQUALS,
                                        intRef("s", "inner", "x"),
                                        new ValueLiteralExpression(7))))
                .isEqualTo(BUILDER.equal(S_INNER_X, 7));
    }

    @Test
    public void testNestedCombinesWithTopLevelPredicates() {
        ResolvedExpression nested =
                call(
                        BuiltInFunctionDefinitions.EQUALS,
                        intRef("s", "a"),
                        new ValueLiteralExpression(7));
        ResolvedExpression topLevel =
                call(
                        BuiltInFunctionDefinitions.EQUALS,
                        new FieldReferenceExpression(
                                "pk", org.apache.flink.table.api.DataTypes.INT(), 0, 0),
                        new ValueLiteralExpression(1));

        assertThat(convert(call(BuiltInFunctionDefinitions.AND, nested, topLevel)))
                .isEqualTo(PredicateBuilder.and(BUILDER.equal(S_A, 7), BUILDER.equal(0, 1)));
        assertThat(convert(call(BuiltInFunctionDefinitions.OR, nested, topLevel)))
                .isEqualTo(PredicateBuilder.or(BUILDER.equal(S_A, 7), BUILDER.equal(0, 1)));
    }

    /** A path whose leaf is not a field of the row is left for Flink to evaluate. */
    @Test
    public void testUnknownLeafIsNotConverted() {
        assertThat(
                        convert(
                                call(
                                        BuiltInFunctionDefinitions.EQUALS,
                                        intRef("s", "missing"),
                                        new ValueLiteralExpression(7))))
                .isNull();
    }

    /** Nor is a path rooted at a field the table does not have. */
    @Test
    public void testUnknownRootIsNotConverted() {
        assertThat(
                        convert(
                                call(
                                        BuiltInFunctionDefinitions.EQUALS,
                                        intRef("missing", "a"),
                                        new ValueLiteralExpression(7))))
                .isNull();
    }

    /** Only rows can be descended into; a path rooted at a non-row field is not converted. */
    @Test
    public void testPathUnderNonRowFieldIsNotConverted() {
        assertThat(
                        convert(
                                call(
                                        BuiltInFunctionDefinitions.EQUALS,
                                        intRef("t", "a"),
                                        new ValueLiteralExpression(7))))
                .isNull();
    }

    /** A reference that names only a top-level field is not a nested path. */
    @Test
    public void testSingleComponentPathIsNotConverted() {
        assertThat(
                        convert(
                                call(
                                        BuiltInFunctionDefinitions.EQUALS,
                                        intRef("pk"),
                                        new ValueLiteralExpression(7))))
                .isNull();
    }
}
