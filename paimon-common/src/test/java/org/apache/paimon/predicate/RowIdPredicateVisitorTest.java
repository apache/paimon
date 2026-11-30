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

import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.apache.paimon.table.SpecialFields.ROW_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/** Tests for {@link RowIdPredicateVisitor}. */
public class RowIdPredicateVisitorTest {

    private PredicateBuilder builder;
    private RowIdPredicateVisitor visitor;
    private int rowIdIndex;

    @BeforeEach
    public void setUp() {
        RowType rowType =
                RowType.of(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, ROW_ID.name(), DataTypes.BIGINT()),
                        new DataField(2, "name", DataTypes.STRING()));
        builder = new PredicateBuilder(rowType);
        rowIdIndex = builder.indexOf(ROW_ID.name());
        visitor = new RowIdPredicateVisitor();
    }

    @Test
    public void testSimplePredicate() {
        // Test Equal
        Predicate equal = builder.equal(rowIdIndex, 5L);
        assertThat(equal.visit(visitor)).contains(Collections.singletonList(new Range(5, 5)));

        // Test In with single value
        Predicate inSingle = builder.in(rowIdIndex, Collections.singletonList(10L));
        assertThat(inSingle.visit(visitor)).contains(Collections.singletonList(new Range(10, 10)));

        // Test In with multiple values (consecutive should merge)
        Predicate inConsecutive = builder.in(rowIdIndex, Arrays.asList(1L, 2L, 3L, 5L, 6L));
        Optional<List<Range>> result = inConsecutive.visit(visitor);
        assertThat(result).isPresent();
        assertThat(result.get()).containsExactly(new Range(1, 3), new Range(5, 6));

        // Test Between
        Predicate between = builder.between(rowIdIndex, 10L, 20L);
        assertThat(between.visit(visitor)).contains(Collections.singletonList(new Range(10, 20)));

        // Test non-ROW_ID field (should return empty)
        Predicate otherField = builder.equal(0, 5);
        assertThat(otherField.visit(visitor)).isEmpty();

        // Test unrecognized predicate (should return empty)
        Predicate unrecognized = builder.greaterThan(0, 10);
        assertThat(unrecognized.visit(visitor)).isEmpty();
    }

    @Test
    public void testComparisonRangesUnderOr() {
        Predicate inclusive =
                PredicateBuilder.and(
                        builder.greaterOrEqual(rowIdIndex, 10L),
                        builder.lessOrEqual(rowIdIndex, 20L));
        Predicate exclusive =
                PredicateBuilder.and(
                        builder.greaterThan(rowIdIndex, 29L), builder.lessThan(rowIdIndex, 41L));
        Predicate filter =
                PredicateBuilder.or(
                        Arrays.asList(inclusive, exclusive, builder.equal(rowIdIndex, 50L)));
        assertThat(filter.visit(visitor))
                .contains(Arrays.asList(new Range(10, 20), new Range(30, 40), new Range(50, 50)));
    }

    @Test
    public void testComparisonRangesAtLongLimits() {
        assertThat(builder.greaterThan(rowIdIndex, Long.MAX_VALUE).visit(visitor))
                .contains(Collections.emptyList());
        assertThat(builder.lessThan(rowIdIndex, Long.MIN_VALUE).visit(visitor))
                .contains(Collections.emptyList());
        assertThat(builder.greaterOrEqual(rowIdIndex, Long.MAX_VALUE).visit(visitor))
                .contains(Collections.singletonList(new Range(Long.MAX_VALUE, Long.MAX_VALUE)));
        assertThat(builder.lessOrEqual(rowIdIndex, Long.MIN_VALUE).visit(visitor))
                .contains(Collections.singletonList(new Range(Long.MIN_VALUE, Long.MIN_VALUE)));
        assertThat(builder.greaterThan(rowIdIndex, null).visit(visitor))
                .contains(Collections.emptyList());
    }

    @Test
    public void testInWithNullLiterals() {
        Predicate smallIn = builder.in(rowIdIndex, Arrays.asList(1L, null, 2L));
        assertThat(assertDoesNotThrow(() -> smallIn.visit(visitor)))
                .contains(Collections.singletonList(new Range(1, 2)));

        // More than 20 literals keeps an IN leaf instead of an OR of equalities.
        List<Object> literals = new ArrayList<>();
        literals.add(null);
        for (long id = 20; id >= 1; id--) {
            literals.add(id);
        }
        Predicate largeIn = builder.in(rowIdIndex, literals);
        assertThat(assertDoesNotThrow(() -> largeIn.visit(visitor)))
                .contains(Collections.singletonList(new Range(1, 20)));
        assertThat(literals.get(0)).isNull();
        assertThat(literals.get(1)).isEqualTo(20L);
    }

    @Test
    public void testNullLiteralsMatchNoRowIds() {
        List<Predicate> predicates =
                Arrays.asList(
                        builder.equal(rowIdIndex, null),
                        builder.in(rowIdIndex, Collections.singletonList(null)),
                        builder.in(rowIdIndex, new ArrayList<>(Collections.nCopies(21, null))),
                        builder.between(rowIdIndex, null, 5L),
                        builder.between(rowIdIndex, 1L, null),
                        builder.between(rowIdIndex, null, null));
        for (Predicate predicate : predicates) {
            assertThat(assertDoesNotThrow(() -> predicate.visit(visitor)))
                    .contains(Collections.emptyList());
            assertThat(
                            assertDoesNotThrow(
                                    () ->
                                            PredicateBuilder.or(
                                                            predicate,
                                                            builder.equal(rowIdIndex, 7L))
                                                    .visit(visitor)))
                    .contains(Collections.singletonList(new Range(7, 7)));
            assertThat(
                            assertDoesNotThrow(
                                    () ->
                                            PredicateBuilder.and(
                                                            predicate,
                                                            builder.between(rowIdIndex, 1L, 10L))
                                                    .visit(visitor)))
                    .contains(Collections.emptyList());
        }
    }

    @Test
    public void testNullLiteralsOnOtherFieldsDoNotConstrainRowIds() {
        Predicate predicate =
                PredicateBuilder.and(builder.equal(0, null), builder.equal(rowIdIndex, 7L));
        assertThat(predicate.visit(visitor)).contains(Collections.singletonList(new Range(7, 7)));
        assertThat(builder.equal(0, null).visit(visitor)).isEmpty();
    }

    @Test
    public void testUnsortedInLiteralsIntersectCorrectly() {
        // IN literals in descending engine order: unsorted input to Range.and's
        // two-pointer intersection silently drops rows (e.g. only [5,5] instead of
        // [1,2] and [5,6]).
        // >20 literals so PredicateBuilder keeps a real In leaf (smaller INs become
        // an OR of equals): descending 25..5 exercises the In branch unsorted.
        List<Object> descending = new ArrayList<>();
        for (long v = 25; v >= 5; v--) {
            descending.add(v);
        }
        Predicate inUnsorted = builder.in(rowIdIndex, descending);
        Predicate between1To6 = builder.between(rowIdIndex, 1L, 6L);
        Predicate and = PredicateBuilder.and(inUnsorted, between1To6);
        Optional<List<Range>> result = and.visit(visitor);
        assertThat(result).isPresent();
        assertThat(result.get()).containsExactly(new Range(5, 6));

        // Duplicates in the IN list must not produce overlapping ranges.
        List<Object> duplicates = new ArrayList<>();
        for (int i = 0; i < 21; i++) {
            duplicates.add(15L);
        }
        Predicate inDuplicates = builder.in(rowIdIndex, duplicates);
        Predicate between10To20 = builder.between(rowIdIndex, 10L, 20L);
        Optional<List<Range>> dedup =
                PredicateBuilder.and(inDuplicates, between10To20).visit(visitor);
        assertThat(dedup).isPresent();
        assertThat(dedup.get()).containsExactly(new Range(15, 15));
    }

    @Test
    public void testInvertedBetweenIsEmpty() {
        // SQL allows BETWEEN 10 AND 5; it matches nothing and must not fabricate an
        // inverted Range that breaks the from <= to invariant.
        Predicate inverted = builder.between(rowIdIndex, 10L, 5L);
        Optional<List<Range>> result = inverted.visit(visitor);
        assertThat(result).isPresent();
        assertThat(result.get()).isEmpty();

        // Inverted BETWEEN under OR must not break the union accumulation.
        Predicate equal7 = builder.equal(rowIdIndex, 7L);
        Optional<List<Range>> orResult = PredicateBuilder.or(inverted, equal7).visit(visitor);
        assertThat(orResult).isPresent();
        assertThat(orResult.get()).containsExactly(new Range(7, 7));
    }

    @Test
    public void testOrWithMaximumRowIdBound() {
        Predicate predicate =
                PredicateBuilder.or(
                        builder.between(rowIdIndex, 0L, Long.MAX_VALUE),
                        builder.equal(rowIdIndex, 0L));
        assertThat(predicate.visit(visitor))
                .contains(Collections.singletonList(new Range(0, Long.MAX_VALUE)));
    }

    @Test
    public void testCompoundedPredicate() {
        // Test AND intersection
        Predicate equal5 = builder.equal(rowIdIndex, 5L);
        Predicate between1To10 = builder.between(rowIdIndex, 1L, 10L);
        Predicate andIntersect = PredicateBuilder.and(equal5, between1To10);
        assertThat(andIntersect.visit(visitor))
                .contains(Collections.singletonList(new Range(5, 5)));

        // Test AND with no overlap (should return empty list)
        Predicate equal3 = builder.equal(rowIdIndex, 3L);
        Predicate andNoOverlap = PredicateBuilder.and(equal5, equal3);
        Optional<List<Range>> noOverlapResult = andNoOverlap.visit(visitor);
        assertThat(noOverlapResult).isPresent();
        assertThat(noOverlapResult.get()).isEmpty();

        // Test OR union
        Predicate orUnion = PredicateBuilder.or(equal5, equal3);
        Optional<List<Range>> unionResult = orUnion.visit(visitor);
        assertThat(unionResult).isPresent();
        assertThat(unionResult.get()).containsExactly(new Range(3, 3), new Range(5, 5));

        // Test OR with overlapping ranges (should merge)
        Predicate between1To5 = builder.between(rowIdIndex, 1L, 5L);
        Predicate between3To7 = builder.between(rowIdIndex, 3L, 7L);
        Predicate orOverlap = PredicateBuilder.or(between1To5, between3To7);
        assertThat(orOverlap.visit(visitor)).contains(Collections.singletonList(new Range(1, 7)));

        // Test OR with adjacent ranges (should merge)
        Predicate between1To3 = builder.between(rowIdIndex, 1L, 3L);
        Predicate between4To6 = builder.between(rowIdIndex, 4L, 6L);
        Predicate orAdjacent = PredicateBuilder.or(between1To3, between4To6);
        assertThat(orAdjacent.visit(visitor)).contains(Collections.singletonList(new Range(1, 6)));

        // Test OR with mixed fields (should return empty)
        Predicate otherField = builder.equal(0, 5);
        Predicate orMixed = PredicateBuilder.or(equal5, otherField);
        assertThat(orMixed.visit(visitor)).isEmpty();

        // Test complex nested: (1 OR 2) AND (2 OR 3) should result in 2
        Predicate p1 = builder.equal(rowIdIndex, 1L);
        Predicate p2 = builder.equal(rowIdIndex, 2L);
        Predicate p3 = builder.equal(rowIdIndex, 3L);
        Predicate leftOr = PredicateBuilder.or(p1, p2);
        Predicate rightOr = PredicateBuilder.or(p2, p3);
        Predicate complexAnd = PredicateBuilder.and(leftOr, rightOr);
        assertThat(complexAnd.visit(visitor)).contains(Collections.singletonList(new Range(2, 2)));
    }
}
