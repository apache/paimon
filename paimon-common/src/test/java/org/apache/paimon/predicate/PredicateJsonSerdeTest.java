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
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PredicateJsonSerdeTest {

    private static Stream<TestSpec> testData() {
        PredicateBuilder builder = newBuilder();

        return Stream.of(
                // LeafPredicate - Equal
                TestSpec.forPredicate(builder.equal(0, 1))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"EQUAL\",\"literals\":[1]}"),

                // LeafPredicate - NotEqual
                TestSpec.forPredicate(builder.notEqual(0, 1))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"NOT_EQUAL\",\"literals\":[1]}"),

                // LeafPredicate - LessThan
                TestSpec.forPredicate(builder.lessThan(0, 10))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"LESS_THAN\",\"literals\":[10]}"),

                // LeafPredicate - LessOrEqual
                TestSpec.forPredicate(builder.lessOrEqual(0, 10))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"LESS_OR_EQUAL\",\"literals\":[10]}"),

                // LeafPredicate - GreaterThan
                TestSpec.forPredicate(builder.greaterThan(0, 5))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"GREATER_THAN\",\"literals\":[5]}"),

                // LeafPredicate - GreaterOrEqual
                TestSpec.forPredicate(builder.greaterOrEqual(0, 5))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"GREATER_OR_EQUAL\",\"literals\":[5]}"),

                // LeafPredicate - IsNull
                TestSpec.forPredicate(builder.isNull(0))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"IS_NULL\",\"literals\":[]}"),

                // LeafPredicate - IsNotNull
                TestSpec.forPredicate(builder.isNotNull(0))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"IS_NOT_NULL\",\"literals\":[]}"),

                // LeafPredicate - IsNaN
                TestSpec.forPredicate(new PredicateBuilder(RowType.of(DataTypes.FLOAT())).isNaN(0))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"FLOAT\"}},\"function\":\"IS_NAN\",\"literals\":[]}"),
                TestSpec.forPredicate(new PredicateBuilder(RowType.of(DataTypes.DOUBLE())).isNaN(0))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"DOUBLE\"}},\"function\":\"IS_NAN\",\"literals\":[]}"),

                // LeafPredicate - In
                TestSpec.forPredicate(builder.in(0, Arrays.asList(1, 2, 3)))
                        .expectJson(
                                "{\"kind\":\"COMPOUND\",\"function\":\"OR\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"EQUAL\",\"literals\":[1]},{\"kind\":\"COMPOUND\",\"function\":\"OR\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"EQUAL\",\"literals\":[2]},{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"EQUAL\",\"literals\":[3]}]}]}"),

                // LeafPredicate - NotIn
                TestSpec.forPredicate(builder.notIn(0, Arrays.asList(1, 2, 3)))
                        .expectJson(
                                "{\"kind\":\"COMPOUND\",\"function\":\"AND\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"NOT_EQUAL\",\"literals\":[1]},{\"kind\":\"COMPOUND\",\"function\":\"AND\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"NOT_EQUAL\",\"literals\":[2]},{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"NOT_EQUAL\",\"literals\":[3]}]}]}"),

                // LeafPredicate - CastTransform
                TestSpec.forPredicate(
                                builder.greaterThan(
                                        new CastTransform(
                                                new FieldRef(0, "f0", new IntType()),
                                                DataTypes.BIGINT()),
                                        10L))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"CAST\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"},\"type\":\"BIGINT\"},\"function\":\"GREATER_THAN\",\"literals\":[10]}"),

                // LeafPredicate - UpperTransform
                TestSpec.forPredicate(
                                builder.startsWith(
                                        new UpperTransform(
                                                Collections.singletonList(
                                                        new FieldRef(2, "f2", DataTypes.STRING()))),
                                        BinaryString.fromString("ABC")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"UPPER\",\"inputs\":[{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}]},\"function\":\"STARTS_WITH\",\"literals\":[\"ABC\"]}"),

                // LeafPredicate - UpperTransform
                TestSpec.forPredicate(
                                builder.startsWith(
                                        new LowerTransform(
                                                Collections.singletonList(
                                                        new FieldRef(2, "f2", DataTypes.STRING()))),
                                        BinaryString.fromString("abc")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"LOWER\",\"inputs\":[{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}]},\"function\":\"STARTS_WITH\",\"literals\":[\"abc\"]}"),

                // LeafPredicate - ConcatTransform
                TestSpec.forPredicate(
                                builder.contains(
                                        new ConcatTransform(
                                                Arrays.asList(
                                                        new FieldRef(1, "f1", DataTypes.STRING()),
                                                        BinaryString.fromString("-"),
                                                        new FieldRef(2, "f2", DataTypes.STRING()),
                                                        null)),
                                        BinaryString.fromString("m")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"CONCAT\",\"inputs\":[{\"index\":1,\"name\":\"f1\",\"type\":\"STRING\"},\"-\",{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"},null]},\"function\":\"CONTAINS\",\"literals\":[\"m\"]}"),

                // LeafPredicate - ConcatWsTransform
                TestSpec.forPredicate(
                                builder.endsWith(
                                        new ConcatWsTransform(
                                                Arrays.asList(
                                                        BinaryString.fromString("|"),
                                                        new FieldRef(1, "f1", DataTypes.STRING()),
                                                        BinaryString.fromString("X"),
                                                        null,
                                                        new FieldRef(2, "f2", DataTypes.STRING()))),
                                        BinaryString.fromString("z")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"CONCAT_WS\",\"inputs\":[\"|\",{\"index\":1,\"name\":\"f1\",\"type\":\"STRING\"},\"X\",null,{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}]},\"function\":\"ENDS_WITH\",\"literals\":[\"z\"]}"),

                // LeafPredicate - Like
                TestSpec.forPredicate(builder.like(2, BinaryString.fromString("%a%b%")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"LIKE\",\"literals\":[\"%a%b%\"]}"),

                // LeafPredicate - NotLike
                TestSpec.forPredicate(builder.notLike(2, BinaryString.fromString("%a%b%")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"NOT_LIKE\",\"literals\":[\"%a%b%\"]}"),

                // LeafPredicate - NotLike (negate of Like)
                TestSpec.forPredicate(
                                builder.like(2, BinaryString.fromString("%a%b%")).negate().get())
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"NOT_LIKE\",\"literals\":[\"%a%b%\"]}"),

                // LeafPredicate - StartsWith (field index)
                TestSpec.forPredicate(builder.startsWith(2, BinaryString.fromString("hello")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"STARTS_WITH\",\"literals\":[\"hello\"]}"),

                // LeafPredicate - EndsWith (field index)
                TestSpec.forPredicate(builder.endsWith(2, BinaryString.fromString("world")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"ENDS_WITH\",\"literals\":[\"world\"]}"),

                // LeafPredicate - Contains (field index)
                TestSpec.forPredicate(builder.contains(2, BinaryString.fromString("foo")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"CONTAINS\",\"literals\":[\"foo\"]}"),

                // LeafPredicate - negated string predicates
                TestSpec.forPredicate(
                                builder.startsWith(2, BinaryString.fromString("hello"))
                                        .negate()
                                        .get())
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"NOT_STARTS_WITH\",\"literals\":[\"hello\"]}"),
                TestSpec.forPredicate(
                                builder.endsWith(2, BinaryString.fromString("world"))
                                        .negate()
                                        .get())
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"NOT_ENDS_WITH\",\"literals\":[\"world\"]}"),
                TestSpec.forPredicate(
                                builder.contains(2, BinaryString.fromString("foo")).negate().get())
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"NOT_CONTAINS\",\"literals\":[\"foo\"]}"),

                // LeafPredicate - ArrayContains uses the element type for literal serde
                TestSpec.forPredicate(builder.arrayContains(4, BinaryString.fromString("vip")))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":4,\"name\":\"f4\",\"type\":{\"type\":\"ARRAY\",\"element\":\"STRING\"}}},\"function\":\"ARRAY_CONTAINS\",\"literals\":[\"vip\"]}"),

                // LeafPredicate - ArraysOverlap uses the element type for literal serde
                TestSpec.forPredicate(
                                builder.arraysOverlap(
                                        4,
                                        Arrays.asList(
                                                BinaryString.fromString("vip"),
                                                BinaryString.fromString("trial"))))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":4,\"name\":\"f4\",\"type\":{\"type\":\"ARRAY\",\"element\":\"STRING\"}}},\"function\":\"ARRAYS_OVERLAP\",\"literals\":[\"vip\",\"trial\"]}"),

                // LeafPredicate - ArrayContainsAll uses the element type for literal serde
                TestSpec.forPredicate(
                                builder.arrayContainsAll(
                                        4,
                                        Arrays.asList(
                                                BinaryString.fromString("vip"),
                                                BinaryString.fromString("trial"))))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":4,\"name\":\"f4\",\"type\":{\"type\":\"ARRAY\",\"element\":\"STRING\"}}},\"function\":\"ARRAY_CONTAINS_ALL\",\"literals\":[\"vip\",\"trial\"]}"),

                // LeafPredicate - Between
                TestSpec.forPredicate(builder.between(0, 3, 7))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"BETWEEN\",\"literals\":[3,7]}"),

                // LeafPredicate - NotBetween (negate of Between)
                TestSpec.forPredicate(builder.between(0, 3, 7).negate().get())
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"NOT_BETWEEN\",\"literals\":[3,7]}"),

                // LeafPredicate - AlwaysTrue
                TestSpec.forPredicate(PredicateBuilder.alwaysTrue())
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"NULL\"},\"function\":\"TRUE\",\"literals\":[]}"),

                // LeafPredicate - AlwaysFalse
                TestSpec.forPredicate(PredicateBuilder.alwaysFalse())
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"NULL\"},\"function\":\"FALSE\",\"literals\":[]}"),

                // LeafPredicate - In with many values including nulls
                TestSpec.forPredicate(
                                builder.in(
                                        new UpperTransform(
                                                Collections.singletonList(
                                                        new FieldRef(2, "f2", DataTypes.STRING()))),
                                        manyUpperStringsWithNulls()))
                        .expectJson(
                                "{\"kind\":\"LEAF\",\"transform\":{\"name\":\"UPPER\",\"inputs\":[{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}]},\"function\":\"IN\",\"literals\":[null,\"S1\",\"S2\",\"S3\",\"S4\",null,\"S6\",\"S7\",\"S8\",\"S9\",null,\"S11\",\"S12\",\"S13\",\"S14\",null,\"S16\",\"S17\",\"S18\",\"S19\",null]}"),

                // CompoundPredicate - Complex combination with empty list
                TestSpec.forPredicate(
                                PredicateBuilder.and(
                                        builder.equal(0, 1),
                                        builder.in(3, manyInts()),
                                        builder.in(3, Collections.emptyList()),
                                        builder.like(2, BinaryString.fromString("%a%b%")),
                                        PredicateBuilder.or(
                                                builder.equal(0, 7), builder.isNotNull(2))))
                        .expectJson(
                                "{\"kind\":\"COMPOUND\",\"function\":\"AND\",\"children\":[{\"kind\":\"COMPOUND\",\"function\":\"AND\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"EQUAL\",\"literals\":[1]},{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":3,\"name\":\"f3\",\"type\":\"INT\"}},\"function\":\"IN\",\"literals\":[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20]}]},{\"kind\":\"COMPOUND\",\"function\":\"AND\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":3,\"name\":\"f3\",\"type\":\"INT\"}},\"function\":\"IN\",\"literals\":[]},{\"kind\":\"COMPOUND\",\"function\":\"AND\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"LIKE\",\"literals\":[\"%a%b%\"]},{\"kind\":\"COMPOUND\",\"function\":\"OR\",\"children\":[{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":0,\"name\":\"f0\",\"type\":\"INT\"}},\"function\":\"EQUAL\",\"literals\":[7]},{\"kind\":\"LEAF\",\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{\"index\":2,\"name\":\"f2\",\"type\":\"STRING\"}},\"function\":\"IS_NOT_NULL\",\"literals\":[]}]}]}]}]}"),

                // error message testing
                TestSpec.forJson("{\"kind\":\"invalid\"}")
                        .expectErrorMessage("Could not resolve type id 'invalid'"),
                TestSpec.forJson("{\"kind\":\"LEAF\",\"function\":\"unknown\"}")
                        .expectErrorMessage("Could not resolve leaf function 'unknown'"));
    }

    @ParameterizedTest(name = "{index}: {0}")
    @MethodSource("testData")
    void testParsing(TestSpec testSpec) {
        if (testSpec.expectedJson != null) {
            Predicate parsed = parse(testSpec.expectedJson);
            assertThat(parsed).isEqualTo(testSpec.predicate);
        }
    }

    @ParameterizedTest(name = "{index}: {0}")
    @MethodSource("testData")
    void testJsonParsing(TestSpec testSpec) {
        if (testSpec.expectedJson != null) {
            Predicate parsed = parse(toJson(testSpec.predicate));
            assertThat(parsed).isEqualTo(testSpec.predicate);
        }
    }

    @ParameterizedTest(name = "{index}: {0}")
    @MethodSource("testData")
    void testErrorMessage(TestSpec testSpec) {
        if (testSpec.expectedErrorMessage != null) {
            assertThatThrownBy(() -> parse(testSpec.jsonString))
                    .hasMessageContaining(testSpec.expectedErrorMessage);
        }
    }

    @Test
    void testTextMatchRoundTrip() {
        PredicateBuilder builder = newBuilder();
        Predicate any = builder.matchAny(1, "error \"timeout\"");
        Predicate all = builder.textMatch(2, "服务 超时", true, "{\"tokenizer\":\"jieba\"}");
        Predicate predicate = PredicateBuilder.or(any, all);
        assertThat(parse(toJson(predicate))).isEqualTo(predicate);
        assertThat(any.negate()).isEmpty();
        assertThat(all.negate()).isEmpty();
        assertThatThrownBy(() -> builder.matchAll(0, "1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("character string");
    }

    @Test
    void testTemporalAndDecimalLiteralsRoundTrip() {
        Predicate predicate =
                PredicateBuilder.and(
                        temporalBuilder().equal(0, (int) LocalDate.of(2026, 1, 15).toEpochDay()),
                        temporalBuilder().equal(1, 45_296_789), // 12:34:56.789
                        temporalBuilder()
                                .equal(
                                        2,
                                        Timestamp.fromLocalDateTime(
                                                LocalDateTime.of(
                                                        2026, 1, 15, 12, 34, 56, 789_000_000))),
                        temporalBuilder()
                                .equal(
                                        3,
                                        Timestamp.fromInstant(
                                                Instant.parse("2026-01-15T04:34:56.789Z"))),
                        temporalBuilder()
                                .equal(
                                        4,
                                        Decimal.fromBigDecimal(
                                                new BigDecimal("12345678901234567.891"), 20, 3)));

        assertThat(parse(toJson(predicate))).isEqualTo(predicate);
    }

    private static PredicateBuilder temporalBuilder() {
        return new PredicateBuilder(
                RowType.of(
                        DataTypes.DATE(),
                        DataTypes.TIME(3),
                        DataTypes.TIMESTAMP(6),
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9),
                        DataTypes.DECIMAL(20, 3),
                        DataTypes.STRING()));
    }

    private static PredicateBuilder newBuilder() {
        return new PredicateBuilder(
                RowType.of(
                        new IntType(),
                        DataTypes.STRING(),
                        DataTypes.STRING(),
                        new IntType(),
                        DataTypes.ARRAY(DataTypes.STRING())));
    }

    private static List<Object> manyInts() {
        List<Object> ints = new ArrayList<>();
        for (int i = 0; i < 21; i++) {
            ints.add(i);
        }
        return ints;
    }

    private static List<Object> manyUpperStringsWithNulls() {
        List<Object> strings = new ArrayList<>();
        for (int i = 0; i < 21; i++) {
            strings.add(i % 5 == 0 ? null : BinaryString.fromString("S" + i));
        }
        return strings;
    }

    private static String toJson(Predicate predicate) {
        return JsonSerdeUtil.toFlatJson(predicate);
    }

    private static Predicate parse(String json) {
        return JsonSerdeUtil.fromJson(json, Predicate.class);
    }

    private static class TestSpec {

        private final Predicate predicate;

        private final String jsonString;

        private @Nullable String expectedJson;

        private @Nullable String expectedErrorMessage;

        private TestSpec(Predicate predicate) {
            this.predicate = predicate;
            this.jsonString = null;
        }

        private TestSpec(String jsonString) {
            this.predicate = null;
            this.jsonString = jsonString;
        }

        static TestSpec forPredicate(Predicate predicate) {
            return new TestSpec(predicate);
        }

        static TestSpec forJson(String jsonString) {
            return new TestSpec(jsonString);
        }

        TestSpec expectJson(String expectedJson) {
            this.expectedJson = expectedJson;
            return this;
        }

        TestSpec expectErrorMessage(String expectedErrorMessage) {
            this.expectedErrorMessage = expectedErrorMessage;
            return this;
        }

        @Override
        public String toString() {
            return predicate != null ? predicate.toString() : jsonString;
        }
    }
}
