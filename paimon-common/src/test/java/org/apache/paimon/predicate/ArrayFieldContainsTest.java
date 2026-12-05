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
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrayFieldContainsTest {
    private final RowType element =
            new RowType(
                    Arrays.asList(
                            new DataField(10, "id", DataTypes.INT()),
                            new DataField(11, "value", DataTypes.STRING())));
    private final PredicateBuilder builder =
            new PredicateBuilder(RowType.of(DataTypes.ARRAY(element)));

    @Test
    void matchesOnlySelectedFieldAndRoundTrips() throws Exception {
        Predicate predicate = builder.arrayFieldContains(0, "value", BinaryString.fromString("厨房"));
        GenericRow row =
                GenericRow.of(
                        new GenericArray(
                                new Object[] {
                                    null,
                                    GenericRow.of(123, null),
                                    GenericRow.of(456, BinaryString.fromString("厨房"))
                                }));
        assertThat(predicate.test(row)).isTrue();
        assertThat(builder.arrayFieldContains(0, "id", 456).test(row)).isTrue();
        assertThat(builder.arrayFieldContains(0, "id", 789).test(row)).isFalse();
        assertThat(predicate.test(GenericRow.of((Object) null))).isFalse();
        assertThat(predicate.test(GenericRow.of(new GenericArray(new Object[0])))).isFalse();
        assertThat(builder.arrayFieldContains(0, "id", null).test(row)).isFalse();
        assertThat(InstantiationUtil.clone(predicate)).isEqualTo(predicate);
        Predicate restored =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(predicate), Predicate.class);
        assertThat(restored).isEqualTo(predicate);
        assertThat(restored.test(row)).isTrue();
    }

    @Test
    void jsonDecimalDoesNotRoundBeforeNormalization() throws Exception {
        for (int precision : new int[] {8, 20}) {
            PredicateBuilder decimalBuilder =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(
                                            RowType.of(
                                                    new DataField(
                                                            10,
                                                            "value",
                                                            DataTypes.DECIMAL(precision, 2))))));
            Decimal one = Decimal.fromBigDecimal(new BigDecimal("1.00"), precision, 2);
            String template =
                    JsonSerdeUtil.toJson(decimalBuilder.arrayFieldContains(0, "value", one));
            assertThat(template).contains("\"1.00\"");
            GenericRow row = GenericRow.of(new GenericArray(new Object[] {GenericRow.of(one)}));
            for (String text : new String[] {"1.0", "1.001", "0.999", "100000000000000000000"}) {
                Predicate restored =
                        JsonSerdeUtil.fromJson(
                                template.replace("\"1.00\"", "\"" + text + "\""), Predicate.class);
                Decimal literal =
                        Decimal.fromBigDecimal(
                                new BigDecimal(text), 38, new BigDecimal(text).scale());
                Predicate expected = decimalBuilder.arrayFieldContains(0, "value", literal);
                assertThat(restored).isEqualTo(expected);
                assertThat(restored.test(row)).isEqualTo(expected.test(row));
                assertThat(InstantiationUtil.clone(restored)).isEqualTo(expected);
            }
        }
    }

    @Test
    void jsonDecimalRequiresStringsToPreservePrecision() throws Exception {
        PredicateBuilder decimalBuilder =
                new PredicateBuilder(
                        RowType.of(
                                DataTypes.ARRAY(
                                        RowType.of(
                                                new DataField(
                                                        10, "value", DataTypes.DECIMAL(20, 2))))));
        Decimal stored = Decimal.fromBigDecimal(new BigDecimal("9007199254740992.00"), 20, 2);
        String template =
                JsonSerdeUtil.toJson(decimalBuilder.arrayFieldContains(0, "value", stored));
        String token = "\"9007199254740992.00\"";
        assertThat(template).contains(token);
        GenericRow row = GenericRow.of(new GenericArray(new Object[] {GenericRow.of(stored)}));
        assertThat(JsonSerdeUtil.fromJson(template, Predicate.class).test(row)).isTrue();
        Predicate different =
                JsonSerdeUtil.fromJson(
                        template.replace(token, "\"9007199254740993.00\""), Predicate.class);
        assertThat(different.test(row)).isFalse();
        assertThat(InstantiationUtil.clone(different).test(row)).isFalse();
        for (String number :
                new String[] {
                    "9007199254740993.00", "9007199254740993", "9.007199254740993e15", "1.0", "1"
                }) {
            assertThatThrownBy(
                            () ->
                                    JsonSerdeUtil.fromJson(
                                            template.replace(token, number), Predicate.class))
                    .hasMessageContaining("Decimal JSON literal must be a string");
        }
        assertThat(
                        JsonSerdeUtil.fromJson(template.replace(token, "null"), Predicate.class)
                                .test(row))
                .isFalse();
    }

    @Test
    void jsonFloatingPointSpecialValuesRoundTrip() throws Exception {
        for (DataType type : new DataType[] {DataTypes.FLOAT(), DataTypes.DOUBLE()}) {
            PredicateBuilder floatingBuilder =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(RowType.of(new DataField(10, "value", type)))));
            for (double value :
                    new double[] {
                        Double.NaN,
                        Double.POSITIVE_INFINITY,
                        Double.NEGATIVE_INFINITY,
                        -0.0d,
                        0.0d,
                        0.1d,
                        -0.1d,
                        Float.MIN_VALUE,
                        Float.MAX_VALUE,
                        Double.MIN_VALUE,
                        Double.MAX_VALUE
                    }) {
                Object literal;
                if (type.equals(DataTypes.FLOAT())) {
                    literal = (float) value;
                } else {
                    literal = value;
                }
                Predicate predicate = floatingBuilder.arrayFieldContains(0, "value", literal);
                assertThat(
                                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.convertValue(
                                        predicate, Predicate.class))
                        .isEqualTo(predicate);
                Predicate restored =
                        JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(predicate), Predicate.class);
                assertThat(restored).isEqualTo(predicate);
                assertThat(
                                restored.test(
                                        GenericRow.of(
                                                new GenericArray(
                                                        new Object[] {GenericRow.of(literal)}))))
                        .isTrue();
            }
        }
    }

    @Test
    void ordinaryDecimalHonorsReaderConfiguration() throws Exception {
        PredicateBuilder scalar = new PredicateBuilder(RowType.of(DataTypes.DECIMAL(10, 2)));
        Decimal value = Decimal.fromBigDecimal(new BigDecimal("1.25"), 10, 2);
        Predicate expected = scalar.equal(0, value);
        String json = JsonSerdeUtil.toFlatJson(expected).replace("\"1.25\"", "1.25");
        assertThat(json).doesNotContain("\"1.25\"");
        Predicate restored =
                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE
                        .readerFor(Predicate.class)
                        .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                        .readValue(json);
        assertThat(restored).isEqualTo(expected);
        assertThat(restored.test(GenericRow.of(value))).isTrue();
    }

    @Test
    void ordinaryFloatingPredicatesConvertValue() {
        for (DataType type : new DataType[] {DataTypes.FLOAT(), DataTypes.DOUBLE()}) {
            PredicateBuilder scalar = new PredicateBuilder(RowType.of(type));
            for (double value :
                    new double[] {
                        Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -0.0, 0.1
                    }) {
                Object literal;
                if (type.equals(DataTypes.FLOAT())) {
                    literal = (float) value;
                } else {
                    literal = value;
                }
                Predicate expected = scalar.equal(0, literal);
                assertThat(
                                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.convertValue(
                                        expected, Predicate.class))
                        .isEqualTo(expected);
            }
        }
    }

    @Test
    void jsonNegativeZeroMatchesOnlyNegativeZero() {
        for (DataType type : new DataType[] {DataTypes.FLOAT(), DataTypes.DOUBLE()}) {
            PredicateBuilder typed =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(RowType.of(new DataField(10, "value", type)))));
            Object negative;
            Object positive;
            if (type.equals(DataTypes.FLOAT())) {
                negative = -0.0f;
                positive = 0.0f;
            } else {
                negative = -0.0d;
                positive = 0.0d;
            }
            Predicate expected = typed.arrayFieldContains(0, "value", negative);
            String template = JsonSerdeUtil.toFlatJson(expected);
            for (String token : new String[] {"-0", "-0.0", "-0e0"}) {
                String json =
                        template.replaceFirst(
                                "\"literals\"\\s*:\\s*\\[[^\\]]*\\]",
                                "\"literals\":[" + token + "]");
                Predicate actual = JsonSerdeUtil.fromJson(json, Predicate.class);
                assertThat(actual).isEqualTo(expected);
                assertThat(
                                actual.test(
                                        GenericRow.of(
                                                new GenericArray(
                                                        new Object[] {GenericRow.of(negative)}))))
                        .isTrue();
                assertThat(
                                actual.test(
                                        GenericRow.of(
                                                new GenericArray(
                                                        new Object[] {GenericRow.of(positive)}))))
                        .isFalse();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("lossyJsonCases")
    void rejectsLossyJsonConversion(DataType type, Object stored, String jsonLiteral) {
        PredicateBuilder typed =
                new PredicateBuilder(
                        RowType.of(DataTypes.ARRAY(RowType.of(new DataField(10, "value", type)))));
        Predicate expected = typed.arrayFieldContains(0, "value", stored);
        String template = JsonSerdeUtil.toFlatJson(expected);
        Predicate restored = JsonSerdeUtil.fromJson(template, Predicate.class);
        assertThat(restored).isEqualTo(expected);
        String lossy =
                template.replaceFirst(
                        "\"literals\"\\s*:\\s*\\[[^\\]]*\\]", "\"literals\":[" + jsonLiteral + "]");
        assertThat(lossy).isNotEqualTo(template);
        assertThatThrownBy(() -> JsonSerdeUtil.fromJson(lossy, Predicate.class))
                .hasMessageContaining("Array-field JSON literal cannot be represented exactly");
    }

    private static Stream<Arguments> lossyJsonCases() {
        return Stream.of(
                Arguments.of(DataTypes.FLOAT(), Float.POSITIVE_INFINITY, "1e39"),
                Arguments.of(DataTypes.FLOAT(), 0.0f, "1e-50"),
                Arguments.of(DataTypes.DOUBLE(), 0.0d, "1e-400"),
                Arguments.of(DataTypes.DOUBLE(), Double.POSITIVE_INFINITY, "1e400"),
                Arguments.of(DataTypes.DOUBLE(), -0.0d, "-1e-400"),
                Arguments.of(DataTypes.DATE(), 0, "\"+12000000-01-01\""),
                Arguments.of(
                        DataTypes.TIMESTAMP(3),
                        Timestamp.fromEpochMillis(0),
                        "\"+999999999-01-01T00:00:00\""),
                Arguments.of(
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                        Timestamp.fromEpochMillis(0),
                        "\"+999999999-01-01T00:00:00Z\""),
                Arguments.of(DataTypes.TINYINT(), (byte) 1, "257"),
                Arguments.of(DataTypes.SMALLINT(), (short) 1, "65537"),
                Arguments.of(DataTypes.INT(), 1, "1.9"),
                Arguments.of(DataTypes.INT(), 1, "2147483648"),
                Arguments.of(DataTypes.BIGINT(), 1L, "9223372036854775808"),
                Arguments.of(DataTypes.BIGINT(), 1L, "9007199254740993.0"),
                Arguments.of(DataTypes.TIME(3), 43200123, "\"12:00:00.1239\""),
                Arguments.of(DataTypes.TIME(3), 43200123, "\"12:00:00.123000001\""));
    }

    @Test
    void rejectsInvalidField() {
        assertThatThrownBy(() -> builder.arrayFieldContains(0, "missing", 1))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(
                        () ->
                                new PredicateBuilder(RowType.of(DataTypes.ARRAY(DataTypes.INT())))
                                        .arrayFieldContains(0, "id", 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new ArrayFieldContains(10)).isNotEqualTo(new ArrayFieldContains(11));
    }
}
