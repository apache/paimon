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

package org.apache.paimon.table.source;

import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.params.provider.Arguments;

import java.util.Arrays;
import java.util.Collections;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.apache.paimon.predicate.PredicateBuilder.and;
import static org.apache.paimon.predicate.PredicateBuilder.or;
import static org.assertj.core.api.Assertions.assertThat;

/** Shared filters for full-text and vector searches on (id, content, tags). */
final class ArrayFieldSearchTestUtils {
    private ArrayFieldSearchTestUtils() {}

    static DataType tagsType() {
        return DataTypes.ARRAY(
                RowType.of(
                        new DataField(10, "key", DataTypes.INT()),
                        new DataField(11, "value", DataTypes.INT())));
    }

    static GenericArray tag(int key, int value) {
        return new GenericArray(new Object[] {GenericRow.of(key, value)});
    }

    static void assertPartialDisjunction(
            PredicateBuilder b, BiFunction<Predicate, Integer, RoaringNavigableMap64> search) {
        Predicate key = b.arrayContains("tags.key", 1);
        Predicate second = b.arrayContains("tags.key", 2);
        Predicate other = b.arrayContains("tags.key", 3);
        Predicate missing = b.arrayContains("tags.value", 99);
        Predicate partial = and(key, missing);
        for (Predicate filter :
                Arrays.asList(
                        key,
                        or(key, missing),
                        or(missing, key),
                        or(key, partial),
                        or(partial, key),
                        and(second, key),
                        or(and(second, key), and(second, missing)),
                        and(second, or(key, missing)),
                        and(or(missing, key), second),
                        or(other, and(second, or(key, missing))))) {
            assertThat(search.apply(filter, 1)).as("%s", filter).containsExactly(0L);
        }
        for (Predicate filter :
                Arrays.asList(
                        or(other, partial),
                        or(other, missing, partial),
                        and(key, or(other, missing)))) {
            assertThat(search.apply(filter, 1)).as("%s", filter).isEmpty();
        }
    }

    static void assertConfirmedMatches(
            PredicateBuilder b, BiFunction<Predicate, Integer, RoaringNavigableMap64> search) {
        Predicate key = b.arrayContains("tags.key", 1);
        Predicate second = b.arrayContains("tags.key", 2);
        Predicate partial = and(second, b.arrayContains("tags.value", 99));
        Predicate guard = b.isNotNull(2);
        Predicate projected = b.isNotNull(b.arrayField(2, "key"));
        Predicate nullRow = b.equal(0, 2);
        Predicate keyOrNullRow = or(key, nullRow);
        Predicate guardOrSecond = or(guard, b.equal(0, 1));
        Predicate disjunction = or(b.equal(0, 0), partial);
        assertThat(search.apply(and(guard, or(key, second)), 2)).containsExactly(0L, 1L);
        assertThat(search.apply(and(keyOrNullRow, or(guard, nullRow)), 2)).containsExactly(0L, 2L);
        for (Predicate filter :
                Arrays.asList(
                        and(projected, key),
                        and(guard, keyOrNullRow),
                        and(keyOrNullRow, guardOrSecond),
                        and(guardOrSecond, keyOrNullRow),
                        and(key, or(and(guard, b.equal(0, 0)), nullRow)),
                        and(or(projected, nullRow), key),
                        or(and(guard, key), and(guard, nullRow)),
                        and(disjunction, guard, key),
                        and(guard, key, disjunction),
                        or(and(guard, key, b.equal(0, 0)), partial),
                        or(key, partial),
                        or(partial, key),
                        and(guard, key),
                        and(guard, b.arraysOverlap("tags.key", Arrays.asList(1, 3))),
                        and(guard, b.arrayContainsAll("tags.key", Collections.singletonList(1))))) {
            assertThat(search.apply(filter, 2)).as("%s", filter).containsExactly(0L);
        }
    }

    static void assertMixedCoverage(
            PredicateBuilder b,
            String mode,
            BiFunction<Predicate, Integer, RoaringNavigableMap64> search) {
        Predicate key = b.arrayContains("tags.key", 1);
        Predicate value = b.arrayContains("tags.value", 7);
        Predicate missingKey = b.arrayContains("tags.key", 99);
        Predicate missingValue = b.arrayContains("tags.value", 99);
        for (Predicate filter : Arrays.asList(value, and(key, value))) {
            assertThat(search.apply(filter, 10))
                    .as("%s", filter)
                    .containsExactly(mode.equals("fast") ? new Long[] {1L} : new Long[] {0L, 1L});
        }
        for (Predicate filter :
                Arrays.asList(
                        or(key, missingValue),
                        or(missingValue, key),
                        or(key, and(missingKey, missingValue)),
                        or(key, and(missingValue, missingKey)))) {
            assertThat(search.apply(filter, 10)).as("%s", filter).containsExactly(0L, 1L);
        }
    }

    static Stream<Arguments> coverageCases(String... siblings) {
        Stream.Builder<Arguments> cases = Stream.builder();
        for (String mode : Arrays.asList("fast", "full", "detail")) {
            for (String sibling : siblings) {
                cases.add(Arguments.of(mode, false, sibling));
                cases.add(Arguments.of(mode, true, sibling));
            }
        }
        return cases.build();
    }

    static void assertEmptyAnd(
            Predicate value,
            Predicate empty,
            Predicate sibling,
            boolean partialFast,
            BiFunction<Predicate, Integer, RoaringNavigableMap64> search) {
        RoaringNavigableMap64 top = search.apply(value, 1);
        for (Predicate left : Arrays.asList(and(empty, sibling), and(sibling, empty))) {
            for (Predicate filter : Arrays.asList(or(left, value), or(value, left))) {
                assertThat(search.apply(filter, 10))
                        .as("%s", filter)
                        .containsExactly(partialFast ? new Long[] {1L} : new Long[] {0L, 1L});
                assertThat(search.apply(filter, 1)).as("%s", filter).isEqualTo(top);
            }
        }
    }
}
