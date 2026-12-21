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

import java.math.BigDecimal;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrayFieldTransformTest {
    private final RowType element =
            new RowType(
                    Arrays.asList(
                            new DataField(10, "id", DataTypes.INT()),
                            new DataField(11, "value", DataTypes.STRING())));
    private final PredicateBuilder builder =
            new PredicateBuilder(RowType.of(DataTypes.ARRAY(element)));

    @Test
    void rejectsMissingArrayFieldReference() {
        assertThatThrownBy(() -> new ArrayFieldTransform(null, 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fieldRef");
        assertThatThrownBy(
                        () ->
                                JsonSerdeUtil.fromJson(
                                        "{\"name\":\"ARRAY_FIELD\",\"fieldId\":10}",
                                        Transform.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasStackTraceContaining("fieldRef");
    }

    @Test
    void reusesOutputTypeAndRestoresAccessorsAfterSerialization() throws Exception {
        RowType rows =
                RowType.of(
                        new DataField(11, "value", DataTypes.STRING()),
                        new DataField(10, "id", DataTypes.INT().notNull()));
        ArrayFieldTransform projection =
                new ArrayFieldTransform(new FieldRef(0, "tags", DataTypes.ARRAY(rows)), 10);
        GenericRow row =
                GenericRow.of(
                        new GenericArray(
                                new Object[] {
                                    GenericRow.of(null, 7), null, GenericRow.of(null, null)
                                }));
        Transform coldCopy = InstantiationUtil.clone(projection);
        for (Transform transform : Arrays.asList(projection, coldCopy)) {
            DataType outputType = transform.outputType();
            for (int i = 0; i < 3; i++) {
                assertThat(transform.outputType()).isSameAs(outputType);
                assertThat(((GenericArray) transform.transform(row)).toObjectArray())
                        .containsExactly(7, null, null);
            }
            Transform warmCopy = InstantiationUtil.clone(transform);
            assertThat(warmCopy.outputType()).isEqualTo(outputType);
            assertThat(((GenericArray) warmCopy.transform(row)).toObjectArray())
                    .containsExactly(7, null, null);
            assertThat(warmCopy.transform(GenericRow.of((Object) null))).isNull();
            assertThat(JsonSerdeUtil.toFlatJson(warmCopy))
                    .isEqualTo(JsonSerdeUtil.toFlatJson(transform));
        }
    }

    @Test
    void rejectsCompositeMembershipBeforeDecodingJsonLiterals() {
        for (DataType child :
                new DataType[] {
                    RowType.of(DataTypes.INT()),
                    DataTypes.ARRAY(DataTypes.INT()),
                    DataTypes.MAP(DataTypes.INT(), DataTypes.STRING())
                }) {
            Transform transform =
                    new PredicateBuilder(arrayFieldType(child)).arrayField(0, "value");
            for (LeafFunction function :
                    Arrays.asList(
                            ArrayContains.INSTANCE,
                            ArraysOverlap.INSTANCE,
                            ArrayContainsAll.INSTANCE)) {
                assertThatThrownBy(() -> new LeafPredicate(transform, function, null))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("scalar child");
                for (String literals : Arrays.asList("[{}]", "[null]", "null")) {
                    String json =
                            "{\"kind\":\"LEAF\",\"transform\":"
                                    + JsonSerdeUtil.toFlatJson(transform)
                                    + ",\"function\":\""
                                    + function.toJson()
                                    + "\",\"literals\":"
                                    + literals
                                    + "}";
                    assertThatThrownBy(() -> JsonSerdeUtil.fromJson(json, Predicate.class))
                            .hasRootCauseInstanceOf(IllegalArgumentException.class)
                            .hasStackTraceContaining("scalar child");
                }
            }
        }
    }

    @Test
    void fieldPathsResolveArraysAndRejectInvalidChildren() {
        PredicateBuilder b =
                new PredicateBuilder(
                        RowType.of(
                                new DataField(1, "tags", DataTypes.ARRAY(element)),
                                new DataField(2, "ids", DataTypes.ARRAY(DataTypes.INT())),
                                new DataField(3, "scalar", DataTypes.INT()),
                                new DataField(4, "literal.dot", DataTypes.ARRAY(DataTypes.INT()))));
        assertThat(b.arrayContains("tags.id", 7))
                .isEqualTo(
                        b.arrayContains(
                                new ArrayFieldTransform(
                                        new FieldRef(0, "tags", b.rowType().getTypeAt(0)), 10),
                                7));
        assertThat(b.arrayContains("ids", 7)).isEqualTo(b.arrayContains(1, 7));
        assertThat(b.arraysOverlap("ids", Arrays.asList(7, 8)))
                .isEqualTo(b.arraysOverlap(1, Arrays.asList(7, 8)));
        assertThat(b.arrayContainsAll("ids", Arrays.asList(7, 8)))
                .isEqualTo(b.arrayContainsAll(1, Arrays.asList(7, 8)));
        assertThat(b.arrayContains("literal.dot", 7)).isEqualTo(b.arrayContains(3, 7));
        for (String path :
                new String[] {
                    null,
                    "",
                    "missing",
                    ".id",
                    "tags.",
                    "tags.missing",
                    "tags.id.more",
                    "scalar.id",
                    "ids.id",
                    "scalar"
                }) {
            assertThatThrownBy(() -> b.arrayContains(path, 7))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static RowType arrayFieldType(DataType child) {
        return RowType.of(DataTypes.ARRAY(RowType.of(new DataField(10, "value", child))));
    }

    @Test
    void rejectsCompositeMembershipChildrenAtConstruction() {
        for (DataType child :
                new DataType[] {
                    RowType.of(DataTypes.INT()),
                    DataTypes.ARRAY(DataTypes.INT()),
                    DataTypes.MAP(DataTypes.INT(), DataTypes.STRING())
                }) {
            PredicateBuilder b =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(RowType.of(new DataField(10, "meta", child)))));
            Transform field = b.arrayField(0, "meta");
            assertThatThrownBy(() -> b.arrayContains("f0.meta", GenericRow.of(7)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("scalar child");
            assertThatThrownBy(() -> b.arraysOverlap(field, Arrays.asList(GenericRow.of(7))))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> b.arrayContainsAll(field, Arrays.asList()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void dottedColumnNamesUseExplicitProjection() {
        PredicateBuilder b =
                new PredicateBuilder(RowType.of(new DataField(0, "a.b", DataTypes.ARRAY(element))));
        GenericRow row = GenericRow.of(new GenericArray(new Object[] {GenericRow.of(7, null)}));
        assertThat(b.arrayContains(b.arrayField(0, "id"), 7).test(row)).isTrue();
        assertThatThrownBy(() -> b.arrayContains("a.b.id", 7))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void genericArrayTransformNormalizesMembershipLiterals() throws Exception {
        DataType type =
                DataTypes.ARRAY(RowType.of(new DataField(10, "value", DataTypes.DECIMAL(10, 2))));
        PredicateBuilder b = new PredicateBuilder(RowType.of(new DataField(0, "tags", type)));
        Transform transform = b.arrayField(0, "value");
        Decimal literal = Decimal.fromBigDecimal(new BigDecimal("1.200"), 10, 3);
        Decimal stored = Decimal.fromBigDecimal(new BigDecimal("1.20"), 10, 2);
        GenericRow row = GenericRow.of(new GenericArray(new Object[] {GenericRow.of(stored)}));
        for (Predicate predicate :
                Arrays.asList(
                        b.arrayContains(transform, literal),
                        b.arraysOverlap(transform, Arrays.asList(literal)),
                        b.arrayContainsAll(transform, Arrays.asList(literal)))) {
            assertThat(((LeafPredicate) predicate).literals()).containsExactly(stored);
            assertThat(InstantiationUtil.clone(predicate).test(row)).isTrue();
        }
    }

    @Test
    void timestampPrecisionSurvivesJsonAndJavaSerialization() throws Exception {
        for (DataType type :
                new DataType[] {
                    DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                    DataTypes.TIMESTAMP(9), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)
                }) {
            PredicateBuilder b =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(RowType.of(new DataField(10, "value", type)))));
            Timestamp exact = Timestamp.fromEpochMillis(10);
            Timestamp precise = Timestamp.fromEpochMillis(10, 1);
            GenericRow row = GenericRow.of(new GenericArray(new Object[] {GenericRow.of(exact)}));
            Predicate match = b.arrayContains("f0.value", exact);
            assertThat(InstantiationUtil.clone(match).test(row)).isTrue();
            String json = JsonSerdeUtil.toFlatJson(match);
            String changed = json.replace(".010", ".010000001");
            assertThat(changed).isNotEqualTo(json);
            for (Predicate predicate :
                    Arrays.asList(
                            b.arrayContains("f0.value", precise),
                            JsonSerdeUtil.fromJson(changed, Predicate.class))) {
                for (Predicate restored :
                        Arrays.asList(
                                predicate,
                                InstantiationUtil.clone(predicate),
                                JsonSerdeUtil.fromJson(
                                        JsonSerdeUtil.toJson(predicate), Predicate.class))) {
                    assertThat(restored.test(row)).isFalse();
                    if (type.equals(DataTypes.TIMESTAMP(9))
                            || type.equals(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9))) {
                        assertThat(
                                        restored.test(
                                                GenericRow.of(
                                                        new GenericArray(
                                                                new Object[] {
                                                                    GenericRow.of(precise)
                                                                }))))
                                .isTrue();
                    }
                }
            }
        }
    }

    @Test
    void jsonRejectsLossyNumericAndTimeConversions() {
        DataType[] types = {
            DataTypes.INT(), DataTypes.FLOAT(), DataTypes.DOUBLE(), DataTypes.TIME(3)
        };
        String[] literals = {"1.9", "\"1e39\"", "\"1e-400\"", "\"12:00:00.1239\""};
        for (int i = 0; i < types.length; i++) {
            PredicateBuilder b =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(
                                            RowType.of(new DataField(10, "value", types[i])))));
            String json =
                    JsonSerdeUtil.toFlatJson(b.arrayContains("f0.value", null))
                            .replace("[null]", "[" + literals[i] + "]");
            assertThatThrownBy(() -> JsonSerdeUtil.fromJson(json, Predicate.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void decimalJsonPreservesEqualityAndRejectsNumbers() throws Exception {
        for (int precision : new int[] {8, 20}) {
            PredicateBuilder builder =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(
                                            RowType.of(
                                                    new DataField(
                                                            10,
                                                            "value",
                                                            DataTypes.DECIMAL(precision, 2))))));
            Decimal one = Decimal.fromBigDecimal(new BigDecimal("1.00"), precision, 2);
            GenericRow row = GenericRow.of(new GenericArray(new Object[] {GenericRow.of(one)}));
            for (Predicate predicate :
                    new Predicate[] {
                        builder.arrayContains("f0.value", one),
                        builder.arraysOverlap("f0.value", Arrays.asList(one, null)),
                        builder.arrayContainsAll("f0.value", Arrays.asList(one))
                    }) {
                String json = JsonSerdeUtil.toFlatJson(predicate);
                for (String value :
                        new String[] {"1.0", "1.001", "0.999", "100000000000000000000"}) {
                    Predicate restored =
                            JsonSerdeUtil.fromJson(
                                    json.replace("\"1.00\"", "\"" + value + "\""), Predicate.class);
                    boolean matches = value.equals("1.0");
                    assertThat(restored.test(row)).isEqualTo(matches);
                    assertThat(InstantiationUtil.clone(restored).test(row)).isEqualTo(matches);
                }
                for (String number : new String[] {"1.001", "9007199254740993.00", "1"}) {
                    assertThatThrownBy(
                                    () ->
                                            JsonSerdeUtil.fromJson(
                                                    json.replace("\"1.00\"", number),
                                                    Predicate.class))
                            .hasStackTraceContaining(
                                    "ARRAY_FIELD Decimal JSON literal must be a string");
                }
            }
        }
    }

    @Test
    void binaryJsonRoundTrips() throws Exception {
        for (DataType type : new DataType[] {DataTypes.BYTES(), DataTypes.BINARY(3)}) {
            PredicateBuilder builder =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(RowType.of(new DataField(10, "value", type)))));
            byte[] value = {0, (byte) 255, 127};
            GenericRow row =
                    GenericRow.of(new GenericArray(new Object[] {null, GenericRow.of(value)}));
            for (Predicate predicate :
                    new Predicate[] {
                        builder.arrayContains("f0.value", value),
                        builder.arraysOverlap(
                                "f0.value", Arrays.asList(new byte[] {1}, value, null)),
                        builder.arrayContainsAll("f0.value", Arrays.asList(value))
                    }) {
                String json = JsonSerdeUtil.toFlatJson(predicate);
                assertThat(json).contains("AP9/");
                Predicate restored = JsonSerdeUtil.fromJson(json, Predicate.class);
                assertThat(restored).isEqualTo(predicate);
                assertThat(restored.hashCode()).isEqualTo(predicate.hashCode());
                assertThat(InstantiationUtil.clone(predicate)).isEqualTo(predicate);
                assertThat(
                                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.convertValue(
                                        predicate, Predicate.class))
                        .isEqualTo(predicate);
                assertThat(restored.test(row)).isTrue();
                assertThat(
                                restored.test(
                                        GenericRow.of(
                                                new GenericArray(
                                                        new Object[] {
                                                            GenericRow.of(new byte[] {1, 2, 3})
                                                        }))))
                        .isFalse();
                assertThat(InstantiationUtil.clone(restored).test(row)).isTrue();
                assertThat(
                                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE
                                        .convertValue(predicate, Predicate.class)
                                        .test(row))
                        .isTrue();
            }
            Predicate empty = builder.arrayContains("f0.value", new byte[0]);
            assertThat(
                            JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(empty), Predicate.class)
                                    .test(
                                            GenericRow.of(
                                                    new GenericArray(
                                                            new Object[] {
                                                                GenericRow.of(new byte[0])
                                                            }))))
                    .isTrue();
        }
    }

    @Test
    void booleanAndCharacterJsonRequireMatchingTokenTypes() {
        for (DataType type :
                new DataType[] {DataTypes.BOOLEAN(), DataTypes.CHAR(8), DataTypes.VARCHAR(8)}) {
            boolean bool = type.equals(DataTypes.BOOLEAN());
            PredicateBuilder b =
                    new PredicateBuilder(
                            RowType.of(
                                    new DataField(
                                            0,
                                            "tags",
                                            DataTypes.ARRAY(
                                                    RowType.of(
                                                            new DataField(10, "value", type))))));
            String json = JsonSerdeUtil.toFlatJson(b.arrayContains("tags.value", null));
            String[] invalid =
                    bool
                            ? new String[] {"\"true\"", "1", "[]", "{}"}
                            : new String[] {"123", "true", "[\"a\"]", "{}"};
            for (String literal : invalid) {
                assertThatThrownBy(
                                () ->
                                        JsonSerdeUtil.fromJson(
                                                json.replace("[null]", "[" + literal + "]"),
                                                Predicate.class))
                        .hasRootCauseInstanceOf(IllegalArgumentException.class);
            }
            Object value = bool ? true : BinaryString.fromString("true");
            Predicate expected = b.arrayContains("tags.value", value);
            Predicate restored =
                    JsonSerdeUtil.fromJson(JsonSerdeUtil.toFlatJson(expected), Predicate.class);
            assertThat(restored).isEqualTo(expected);
            assertThat(
                            restored.test(
                                    GenericRow.of(
                                            new GenericArray(new Object[] {GenericRow.of(value)}))))
                    .isTrue();
            assertThat(JsonSerdeUtil.fromJson(json, Predicate.class))
                    .isEqualTo(b.arrayContains("tags.value", null));
            assertThat(((LeafPredicate) expected).transform().toString())
                    .isEqualTo("ARRAY_FIELD(tags, fieldId=10)");
        }
    }

    @Test
    void invalidTemporalJsonHasAnArgumentError() {
        for (DataType type :
                new DataType[] {
                    DataTypes.TIME(3),
                    DataTypes.DATE(),
                    DataTypes.TIMESTAMP(3),
                    DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)
                }) {
            PredicateBuilder b =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(RowType.of(new DataField(10, "value", type)))));
            String json = JsonSerdeUtil.toFlatJson(b.arrayContains("f0.value", null));
            for (String literal : new String[] {"123", "true", "[]", "{}"}) {
                assertThatThrownBy(
                                () ->
                                        JsonSerdeUtil.fromJson(
                                                json.replace("[null]", "[" + literal + "]"),
                                                Predicate.class))
                        .hasRootCauseInstanceOf(IllegalArgumentException.class)
                        .hasStackTraceContaining("JSON literal must be a string");
            }
        }
    }

    @Test
    void overflowingJsonHasAnArgumentError() {
        DataType[] types = {
            DataTypes.TINYINT(),
            DataTypes.INT(),
            DataTypes.DATE(),
            DataTypes.TIMESTAMP(3),
            DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)
        };
        String[] literals = {
            "257",
            "2147483648",
            "\"+999999999-01-01\"",
            "\"+999999999-01-01T00:00:00\"",
            "\"+999999999-01-01T00:00:00Z\""
        };
        for (int i = 0; i < types.length; i++) {
            PredicateBuilder b =
                    new PredicateBuilder(
                            RowType.of(
                                    DataTypes.ARRAY(
                                            RowType.of(new DataField(10, "value", types[i])))));
            String json =
                    JsonSerdeUtil.toFlatJson(b.arrayContains("f0.value", null))
                            .replace("[null]", "[" + literals[i] + "]");
            assertThatThrownBy(() -> JsonSerdeUtil.fromJson(json, Predicate.class))
                    .hasStackTraceContaining(
                            "IllegalArgumentException: ARRAY_FIELD JSON literal is out of range");
        }
    }

    @Test
    void arrayFunctionsAndRemapping() {
        GenericArray tags =
                new GenericArray(
                        new Object[] {
                            null,
                            GenericRow.of(1, null),
                            GenericRow.of(2, BinaryString.fromString("kitchen"))
                        });
        GenericRow row = GenericRow.of(tags);
        assertThat(builder.arraysOverlap("f0.id", Arrays.asList(null, 2, 3)).test(row)).isTrue();
        assertThat(builder.arrayContainsAll("f0.id", Arrays.asList(1, 2)).test(row)).isTrue();
        assertThat(builder.arrayContainsAll("f0.id", Arrays.asList(1, 3)).test(row)).isFalse();
        assertThat(builder.arrayContainsAll("f0.id", Arrays.asList(1, null)).test(row)).isFalse();
        assertThat(builder.arrayContainsAll("f0.id", java.util.Collections.emptyList()).test(row))
                .isTrue();
        assertThat(
                        builder.arrayContainsAll("f0.id", java.util.Collections.emptyList())
                                .test(GenericRow.of((Object) null)))
                .isFalse();
        LeafPredicate predicate = (LeafPredicate) builder.arrayContains("f0.id", 2);
        assertThat(predicate.fieldRefOptional()).isEmpty();
        Predicate projected =
                predicate
                        .visit(PredicateProjectionConverter.fromProjection(new int[] {1, 0}))
                        .get();
        assertThat(projected.test(GenericRow.of("unused", tags))).isTrue();
        assertThat(predicate.visit(PredicateProjectionConverter.fromProjection(new int[] {1})))
                .isEmpty();
        RowType reordered =
                RowType.of(
                        new DataField(11, "value", DataTypes.STRING()),
                        new DataField(10, "renamed", DataTypes.INT()));
        RowType remapped =
                RowType.of(
                        new DataField(3, "unused", DataTypes.INT()),
                        new DataField(0, "f0", DataTypes.ARRAY(reordered)));
        Predicate restored = PredicateRemapper.remap(predicate, remapped);
        assertThat(
                        restored.test(
                                GenericRow.of(
                                        0,
                                        new GenericArray(new Object[] {GenericRow.of(null, 2)}))))
                .isTrue();
        RowType withoutId = RowType.of(DataTypes.ARRAY(element.project("value")));
        assertThatThrownBy(() -> PredicateRemapper.remap(predicate, withoutId))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown array child field id");
    }

    @Test
    void matchesOnlySelectedFieldAndRoundTrips() throws Exception {
        Predicate predicate = builder.arrayContains("f0.value", BinaryString.fromString("厨房"));
        GenericRow row =
                GenericRow.of(
                        new GenericArray(
                                new Object[] {
                                    null,
                                    GenericRow.of(123, null),
                                    GenericRow.of(456, BinaryString.fromString("厨房"))
                                }));
        assertThat(predicate.test(row)).isTrue();
        assertThat(builder.arrayContains("f0.id", 456).test(row)).isTrue();
        assertThat(builder.arrayContains("f0.id", 789).test(row)).isFalse();
        assertThat(predicate.test(GenericRow.of((Object) null))).isFalse();
        assertThat(predicate.test(GenericRow.of(new GenericArray(new Object[0])))).isFalse();
        assertThat(builder.arrayContains("f0.id", null).test(row)).isFalse();
        assertThat(InstantiationUtil.clone(predicate)).isEqualTo(predicate);
        Predicate restored =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(predicate), Predicate.class);
        assertThat(restored).isEqualTo(predicate);
        assertThat(restored.test(row)).isTrue();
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
                Predicate predicate = floatingBuilder.arrayContains("f0.value", literal);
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
    void floatingJsonRejectsJavaSuffixesAndHexForZeroAndNonzeroValues() {
        for (DataType type : new DataType[] {DataTypes.FLOAT(), DataTypes.DOUBLE()}) {
            PredicateBuilder builder = new PredicateBuilder(arrayFieldType(type));
            String json = JsonSerdeUtil.toFlatJson(builder.arrayContains("f0.value", null));
            for (String literal :
                    Arrays.asList("1.0f", "0.0f", "1.0d", "0.0d", "0x1.0p0", "0x0.0p0")) {
                assertThatThrownBy(
                                () ->
                                        JsonSerdeUtil.fromJson(
                                                json.replace("[null]", "[\"" + literal + "\"]"),
                                                Predicate.class))
                        .hasRootCauseInstanceOf(IllegalArgumentException.class);
            }
        }
    }
}
