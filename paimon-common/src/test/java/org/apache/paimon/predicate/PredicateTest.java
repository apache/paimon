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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.statistics.TruncateSimpleColStatsCollector;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.paimon.data.BinaryString.fromString;
import static org.apache.paimon.predicate.SimpleColStatsTestUtils.test;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link Predicate}s. */
public class PredicateTest {

    @Test
    public void testEqual() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.equal(0, 5);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(5))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 6, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.notEqual(0, 5));
    }

    @Test
    public void testBinaryUnsignedComparison() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.BYTES()));

        Predicate greaterThan = builder.greaterThan(0, new byte[] {(byte) 0x7F});
        assertThat(greaterThan.test(GenericRow.of((Object) new byte[] {(byte) 0x80}))).isTrue();
        assertThat(greaterThan.test(GenericRow.of((Object) new byte[] {(byte) 0x7E}))).isFalse();

        Predicate greaterThanLow = builder.greaterThan(0, new byte[] {(byte) 0x01});
        assertThat(greaterThanLow.test(GenericRow.of((Object) new byte[] {(byte) 0xFF}))).isTrue();

        Predicate lessThan = builder.lessThan(0, new byte[] {(byte) 0x80});
        assertThat(lessThan.test(GenericRow.of((Object) new byte[] {(byte) 0x01}))).isTrue();
        assertThat(lessThan.test(GenericRow.of((Object) new byte[] {(byte) 0xFF}))).isFalse();

        Predicate between = builder.between(0, new byte[] {(byte) 0x70}, new byte[] {(byte) 0x90});
        assertThat(between.test(GenericRow.of((Object) new byte[] {(byte) 0x80}))).isTrue();
        assertThat(between.test(GenericRow.of((Object) new byte[] {(byte) 0x60}))).isFalse();
    }

    @Test
    public void testEqualNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.equal(0, null);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testNotEqual() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.notEqual(0, 5);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(5))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 6, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(5, 5, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.equal(0, 5));
    }

    @Test
    public void testNotEqualNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.notEqual(0, null);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testGreater() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.greaterThan(0, 5);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(5))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(6))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 4, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 6, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.lessOrEqual(0, 5));
    }

    @Test
    public void testGreaterNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.greaterThan(0, null);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 4, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testGreaterOrEqual() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.greaterOrEqual(0, 5);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(5))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(6))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 4, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 6, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.lessThan(0, 5));
    }

    @Test
    public void testGreaterOrEqualNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.greaterOrEqual(0, null);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 4, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testLess() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.lessThan(0, 5);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(5))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(6))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(5, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(4, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.greaterOrEqual(0, 5));
    }

    @Test
    public void testLessNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.lessThan(0, null);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testLessOrEqual() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.lessOrEqual(0, 5);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(5))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(6))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(5, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(4, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.greaterThan(0, 5));
    }

    @Test
    public void testLessOrEqualNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.lessOrEqual(0, null);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testIsNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.isNull(0);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(true);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(5, 7, 1L)}))
                .isEqualTo(true);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.isNotNull(0));
    }

    @Test
    public void testIsNotNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.isNotNull(0);

        assertThat(predicate.test(GenericRow.of(4))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(5, 7, 1L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(null, null, 3L)}))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null)).isEqualTo(builder.isNull(0));
    }

    @Test
    public void testIsNaNDouble() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new DoubleType()));
        Predicate predicate = builder.isNaN(0);

        assertThat(predicate.test(GenericRow.of(Double.NaN))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(1.5))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(Double.POSITIVE_INFINITY))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0.0, 1.0, 0L)}))
                .isEqualTo(true);

        assertThat(predicate.negate()).isEmpty();
    }

    @Test
    public void testIsNaNFloat() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new FloatType()));
        Predicate predicate = builder.isNaN(0);

        assertThat(predicate.test(GenericRow.of(Float.NaN))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(1.5f))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);
    }

    @Test
    public void testIn() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.in(0, Arrays.asList(1, 3));
        assertThat(predicate).isInstanceOf(CompoundPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testInNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.in(0, Arrays.asList(1, null, 3));
        assertThat(predicate).isInstanceOf(CompoundPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testNotIn() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.notIn(0, Arrays.asList(1, 3));
        assertThat(predicate).isInstanceOf(CompoundPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 1, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(3, 3, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 3, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testNotInNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.notIn(0, Arrays.asList(1, null, 3));
        assertThat(predicate).isInstanceOf(CompoundPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 1, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(3, 3, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 3, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
    }

    @Test
    public void testEndsWith() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new VarCharType()));
        Predicate predicate = builder.endsWith(0, fromString("bcc"));
        GenericRow row = GenericRow.of(fromString("aabbcc"));

        GenericRow max = GenericRow.of(fromString("aaba"));
        GenericRow min = GenericRow.of(fromString("aabb"));
        Integer[] nullCount = {null};
        assertThat(predicate.test(row)).isEqualTo(true);
        assertThat(predicate.test(10, min, max, new GenericArray(nullCount))).isEqualTo(true);

        PredicateBuilder builder2 = new PredicateBuilder(RowType.of(new CharType()));
        Predicate predicate2 = builder2.endsWith(0, fromString("bcc"));
        assertThat(predicate2.test(row)).isEqualTo(true);
        assertThat(predicate2.test(10, min, max, new GenericArray(nullCount))).isEqualTo(true);
    }

    @Test
    public void testNegatedStringPredicates() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new VarCharType()));
        List<Predicate> positives =
                Arrays.asList(
                        builder.startsWith(0, fromString("he")),
                        builder.endsWith(0, fromString("lo")),
                        builder.contains(0, fromString("ell")));

        for (Predicate positive : positives) {
            Predicate negative = positive.negate().get();
            assertThat(negative.test(GenericRow.of(fromString("hello")))).isFalse();
            assertThat(negative.test(GenericRow.of(fromString("world")))).isTrue();
            assertThat(negative.test(GenericRow.of((Object) null))).isFalse();
            assertThat(negative.negate()).contains(positive);

            // "world" matches all three negated predicates, but null never matches.
            assertThat(
                            test(
                                    negative,
                                    3,
                                    new SimpleColStats[] {
                                        new SimpleColStats(
                                                fromString("hello"), fromString("world"), 0L)
                                    }))
                    .isTrue();
            assertThat(test(negative, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                    .isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"%east", "%-eas%"})
    public void testEndsWithAndContainsStats(String pattern) {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.STRING()));
        Predicate predicate = builder.like(0, fromString(pattern));

        assertThat(test(predicate, 3, stringStats("app-east", "app-east", 1L))).isTrue();
        assertThat(test(predicate, 3, stringStats("app-west", "app-west", 1L))).isFalse();
        assertThat(test(predicate, 3, stringStats("", "", null))).isFalse();

        // Neither bound matches, but "app-east" is in the range.
        assertThat(test(predicate, 3, stringStats("app-a", "app-z", 0L))).isTrue();
    }

    @Test
    public void testNotStartsWithStats() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.STRING()));
        Predicate predicate = builder.startsWith(0, fromString("K4")).negate().get();

        assertThat(test(predicate, 3, stringStats("K4A42", "K4B43", 1L))).isFalse();
        assertThat(test(predicate, 3, stringStats("K4", "K4", null))).isFalse();
        assertThat(test(predicate, 3, stringStats("K3", "K4B43", 0L))).isTrue();
        assertThat(test(predicate, 3, stringStats("K4A42", "K5", 0L))).isTrue();
        assertThat(test(predicate, 3, stringStats("K3", "K5", 0L))).isTrue();

        Predicate unicode = builder.startsWith(0, fromString("京")).negate().get();
        assertThat(test(unicode, 3, stringStats("京东", "京都", 0L))).isFalse();
    }

    @Test
    public void testStringPredicatesWithMissingStats() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.STRING()));
        // The largest Unicode code point cannot be incremented to form an upper bound.
        BinaryString value =
                fromString(new String(Character.toChars(Character.MAX_CODE_POINT)) + "x");
        SimpleColStats truncated =
                new TruncateSimpleColStatsCollector(1)
                        .convert(new SimpleColStats(value, value, 1L));
        for (Predicate predicate :
                Arrays.asList(
                        builder.endsWith(0, fromString("east")),
                        builder.contains(0, fromString("-eas")),
                        builder.startsWith(0, fromString("K4")).negate().get())) {
            assertThat(test(predicate, 3, new SimpleColStats[] {SimpleColStats.NONE})).isTrue();
            assertThat(test(predicate, 3, new SimpleColStats[] {truncated})).isTrue();
            assertThat(test(predicate, 3, stringStats("K4", null, 1L))).isTrue();
            assertThat(test(predicate, 3, stringStats(null, "K4", 1L))).isTrue();
            assertThat(test(predicate, 3, stringStats(null, null, 3L))).isFalse();
        }
    }

    @Test
    public void testStringPredicatesWithTruncatedStats() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.STRING()));
        TruncateSimpleColStatsCollector truncate = new TruncateSimpleColStatsCollector(3);
        SimpleColStats category =
                new SimpleColStats(fromString("app-east"), fromString("app-east"), 1L);
        SimpleColStats[] stats = {truncate.convert(category)};
        assertThat(test(builder.endsWith(0, fromString("east")), 3, stats)).isTrue();
        assertThat(test(builder.contains(0, fromString("-eas")), 3, stats)).isTrue();

        Predicate predicate = builder.startsWith(0, fromString("K4")).negate().get();
        SimpleColStats sku = new SimpleColStats(fromString("K4A42"), fromString("K4B43"), 1L);
        // Truncating to three characters gives [K4A, K4C], but two gives [K4, K5].
        assertThat(test(predicate, 3, new SimpleColStats[] {truncate.convert(sku)})).isFalse();
        SimpleColStats wider = new TruncateSimpleColStatsCollector(2).convert(sku);
        assertThat(test(predicate, 3, new SimpleColStats[] {wider})).isTrue();
    }

    private SimpleColStats[] stringStats(String min, String max, Long nullCount) {
        return new SimpleColStats[] {
            new SimpleColStats(fromString(min), fromString(max), nullCount)
        };
    }

    @Test
    public void testLargeIn() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        List<Object> literals = new ArrayList<>();
        literals.add(1);
        literals.add(3);
        for (int i = 10; i < 30; i++) {
            literals.add(i);
        }
        Predicate predicate = builder.in(0, literals);
        assertThat(predicate).isInstanceOf(LeafPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(29, 32, 0L)}))
                .isEqualTo(true);
    }

    @Test
    public void testLargeInNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        List<Object> literals = new ArrayList<>();
        literals.add(1);
        literals.add(null);
        literals.add(3);
        for (int i = 10; i < 30; i++) {
            literals.add(i);
        }
        Predicate predicate = builder.in(0, literals);
        assertThat(predicate).isInstanceOf(LeafPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(29, 32, 0L)}))
                .isEqualTo(true);
    }

    @Test
    public void testLargeNotIn() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        List<Object> literals = new ArrayList<>();
        literals.add(1);
        literals.add(3);
        for (int i = 10; i < 30; i++) {
            literals.add(i);
        }
        Predicate predicate = builder.notIn(0, literals);
        assertThat(predicate).isInstanceOf(LeafPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 1, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(3, 3, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 3, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(true);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(29, 32, 0L)}))
                .isEqualTo(true);
    }

    @Test
    public void testLargeNotInNull() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        List<Object> literals = new ArrayList<>();
        literals.add(1);
        literals.add(null);
        literals.add(3);
        for (int i = 10; i < 30; i++) {
            literals.add(i);
        }
        Predicate predicate = builder.notIn(0, literals);
        assertThat(predicate).isInstanceOf(LeafPredicate.class);

        assertThat(predicate.test(GenericRow.of(1))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(2))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 1, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(3, 3, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(1, 3, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(0, 5, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(6, 7, 0L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 1, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(false);
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(29, 32, 0L)}))
                .isEqualTo(false);
    }

    @Test
    public void executeLike() {
        // test eval
        assertThat(executeLike("abc", "a.c")).isEqualTo(false);
        assertThat(executeLike("a.c", "a.c")).isEqualTo(true);
        assertThat(executeLike("abcd", "a.*d")).isEqualTo(false);
        assertThat(executeLike("abcde", "%c.e")).isEqualTo(false);
        assertThat(executeLike("a-c", "a\\_c")).isEqualTo(false);
        assertThat(executeLike("a_c", "a\\_c")).isEqualTo(true);
        assertThat(Arrays.asList(executeLike("a%", "a\\%"), executeLike("a\\anything", "a\\%")))
                .containsExactly(true, false);
        assertThat(executeLike("startX", "start%")).isEqualTo(true);
        assertThat(executeLike("not_startX", "start%")).isEqualTo(false);
        assertThat(executeLike("xxmiddleyy", "%middle%")).isEqualTo(true);
        assertThat(executeLike("xxmidxdleyy", "%middle%")).isEqualTo(false);
        assertThat(executeLike("xxend", "%end")).isEqualTo(true);
        assertThat(executeLike("xxendyy", "%end")).isEqualTo(false);
        assertThat(executeLike("equal", "equal")).isEqualTo(true);
        assertThat(executeLike("equalxx", "equal")).isEqualTo(false);
        assertThat(executeLike("startxx", "st_rt%")).isEqualTo(true);
        assertThat(executeLike("stbrtxx", "st_rt%")).isEqualTo(true);
        assertThat(executeLike("xxstbrtxx", "st_rt%")).isEqualTo(false);
        assertThat(executeLike("abchahadefxx", "abc%def%")).isEqualTo(true);
        assertThat(executeLike("abchahadafxx", "abc%def%")).isEqualTo(false);

        // test instance
        assertThat(getLikeFunc("equal")).isEqualTo(Equal.INSTANCE);
        assertThat(getLikeFunc("start%")).isEqualTo(StartsWith.INSTANCE);
        assertThat(getLikeFunc("%end")).isEqualTo(EndsWith.INSTANCE);
        assertThat(getLikeFunc("%middle%")).isEqualTo(Contains.INSTANCE);
        assertThat(getLikeFunc("a_c")).isEqualTo(Like.INSTANCE);
    }

    @Test
    public void testLikeSingleCharacterWildcardMatchesLineTerminators() {
        String[] lineTerminators = {"\n", "\r", "\u0085", "\u2028", "\u2029"};
        for (String lineTerminator : lineTerminators) {
            assertThat(
                            Like.INSTANCE.test(
                                    DataTypes.STRING(),
                                    fromString("a" + lineTerminator + "b"),
                                    fromString("a_b")))
                    .isTrue();
        }

        assertThat(Like.INSTANCE.test(DataTypes.STRING(), fromString("a\r\nb"), fromString("a_b")))
                .isFalse();
        assertThat(Like.INSTANCE.test(DataTypes.STRING(), fromString("a\r\nb"), fromString("a__b")))
                .isTrue();
    }

    @Test
    public void testNotLike() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new VarCharType()));
        Predicate predicate = builder.notLike(0, fromString("h%"));

        assertThat(predicate.test(GenericRow.of(fromString("hello")))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(fromString("world")))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of((Object) null))).isEqualTo(false);

        // unknown stats cannot prune
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(null, null, 1L)}))
                .isEqualTo(true);
        assertThat(
                        test(
                                predicate,
                                3,
                                new SimpleColStats[] {
                                    new SimpleColStats(fromString("a"), fromString("z"), 0L)
                                }))
                .isEqualTo(true);

        // like and not like negate each other, 'a_c' cannot be optimized to starts/ends/contains
        assertThat(builder.like(0, fromString("a_c")).negate().orElse(null))
                .isEqualTo(builder.notLike(0, fromString("a_c")));
        assertThat(builder.notLike(0, fromString("a_c")).negate().orElse(null))
                .isEqualTo(builder.like(0, fromString("a_c")));
    }

    private boolean executeLike(String s, String pattern) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        if (rnd.nextBoolean()) {
            PredicateBuilder builder = new PredicateBuilder(RowType.of(new VarCharType()));
            Predicate predicate = builder.like(0, fromString(pattern));
            return predicate.test(GenericRow.of(fromString(s)));
        } else {
            return Like.INSTANCE.test(DataTypes.STRING(), fromString(s), fromString(pattern));
        }
    }

    private LeafFunction getLikeFunc(String pattern) {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new VarCharType()));
        Predicate predicate = builder.like(0, fromString(pattern));
        return ((LeafPredicate) predicate).function();
    }

    @Test
    public void testAnd() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType(), new IntType()));
        Predicate predicate = PredicateBuilder.and(builder.equal(0, 3), builder.equal(1, 5));

        assertThat(predicate.test(GenericRow.of(4, 5))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3, 6))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3, 5))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(null, 5))).isEqualTo(false);

        assertThat(
                        test(
                                predicate,
                                3,
                                new SimpleColStats[] {
                                    new SimpleColStats(3, 6, 0L), new SimpleColStats(4, 6, 0L)
                                }))
                .isEqualTo(true);
        assertThat(
                        test(
                                predicate,
                                3,
                                new SimpleColStats[] {
                                    new SimpleColStats(3, 6, 0L), new SimpleColStats(6, 8, 0L)
                                }))
                .isEqualTo(false);
        assertThat(
                        test(
                                predicate,
                                3,
                                new SimpleColStats[] {
                                    new SimpleColStats(6, 7, 0L), new SimpleColStats(4, 6, 0L)
                                }))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null))
                .isEqualTo(PredicateBuilder.or(builder.notEqual(0, 3), builder.notEqual(1, 5)));
    }

    @Test
    public void testOr() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType(), new IntType()));
        Predicate predicate = PredicateBuilder.or(builder.equal(0, 3), builder.equal(1, 5));

        assertThat(predicate.test(GenericRow.of(4, 6))).isEqualTo(false);
        assertThat(predicate.test(GenericRow.of(3, 6))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(3, 5))).isEqualTo(true);
        assertThat(predicate.test(GenericRow.of(null, 5))).isEqualTo(true);

        assertThat(
                        test(
                                predicate,
                                3,
                                new SimpleColStats[] {
                                    new SimpleColStats(3, 6, 0L), new SimpleColStats(4, 6, 0L)
                                }))
                .isEqualTo(true);
        assertThat(
                        test(
                                predicate,
                                3,
                                new SimpleColStats[] {
                                    new SimpleColStats(3, 6, 0L), new SimpleColStats(6, 8, 0L)
                                }))
                .isEqualTo(true);
        assertThat(
                        test(
                                predicate,
                                3,
                                new SimpleColStats[] {
                                    new SimpleColStats(6, 7, 0L), new SimpleColStats(8, 10, 0L)
                                }))
                .isEqualTo(false);

        assertThat(predicate.negate().orElse(null))
                .isEqualTo(PredicateBuilder.and(builder.notEqual(0, 3), builder.notEqual(1, 5)));
    }

    @Test
    public void testUnknownStats() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        Predicate predicate = builder.equal(0, 5);

        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(null, null, 3L)}))
                .isEqualTo(false);

        // unknown stats, we don't know, likely to hit
        assertThat(test(predicate, 3, new SimpleColStats[] {new SimpleColStats(null, null, 4L)}))
                .isEqualTo(true);
    }

    @Test
    public void testPredicateToString() {
        PredicateBuilder builder1 = new PredicateBuilder(RowType.of(new IntType()));
        Predicate p1 = builder1.equal(0, 5);
        assertThat(p1.toString()).isEqualTo("Equal(f0, 5)");

        PredicateBuilder builder2 = new PredicateBuilder(RowType.of(new IntType()));
        Predicate p2 = builder2.greaterThan(0, 5);
        assertThat(p2.toString()).isEqualTo("GreaterThan(f0, 5)");

        PredicateBuilder builder3 = new PredicateBuilder(RowType.of(new IntType(), new IntType()));
        Predicate p3 = PredicateBuilder.and(builder3.equal(0, 3), builder3.equal(1, 5));
        assertThat(p3.toString()).isEqualTo("And([Equal(f0, 3), Equal(f1, 5)])");

        PredicateBuilder builder4 = new PredicateBuilder(RowType.of(new IntType(), new IntType()));
        Predicate p4 = PredicateBuilder.or(builder4.equal(0, 3), builder4.equal(1, 5));
        assertThat(p4.toString()).isEqualTo("Or([Equal(f0, 3), Equal(f1, 5)])");

        PredicateBuilder builder5 = new PredicateBuilder(RowType.of(new IntType()));
        Predicate p5 = builder5.isNotNull(0);
        assertThat(p5.toString()).isEqualTo("IsNotNull(f0)");

        PredicateBuilder builder6 = new PredicateBuilder(RowType.of(new IntType()));
        Predicate p6 = builder6.in(0, Arrays.asList(1, null, 3, 4));
        assertThat(p6.toString())
                .isEqualTo(
                        "Or([Or([Equal(f0, 1), Equal(f0, null)]), Or([Equal(f0, 3), Equal(f0, 4)])])");

        PredicateBuilder builder7 = new PredicateBuilder(RowType.of(new IntType()));
        Predicate p7 = builder7.notIn(0, Arrays.asList(1, null, 3, 4));
        assertThat(p7.toString())
                .isEqualTo(
                        "And([And([NotEqual(f0, 1), NotEqual(f0, null)]), And([NotEqual(f0, 3), NotEqual(f0, 4)])])");

        PredicateBuilder builder8 = new PredicateBuilder(RowType.of(new IntType()));
        List<Object> literals = new ArrayList<>();
        for (int i = 1; i <= 21; i++) {
            literals.add(i);
        }
        Predicate p8 = builder8.in(0, literals);
        assertThat(p8.toString())
                .isEqualTo(
                        "In(f0, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21])");

        PredicateBuilder builder9 = new PredicateBuilder(RowType.of(new IntType()));
        Predicate p9 = builder9.notIn(0, literals);
        assertThat(p9.toString())
                .isEqualTo(
                        "NotIn(f0, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21])");
    }

    @Test
    public void testPredicateToStringWithManyFields() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(new IntType()));
        List<Object> literals = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            literals.add(i);
        }
        Predicate p = builder.in(0, literals);
        assertThat(p.toString())
                .isEqualTo(
                        "In(f0, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, ... 76 more fields])");
    }
}
