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

package org.apache.paimon.format.parquet;

import org.apache.paimon.data.variant.Variant;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.EdgeAlgorithm;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;

import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.paimon.format.parquet.ParquetSchemaConverter.convertToPaimonRowType;
import static org.apache.paimon.format.parquet.ParquetSchemaConverter.convertToParquetMessageType;
import static org.apache.paimon.types.DataTypesTest.assertThat;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

/** Test for {@link ParquetSchemaConverter}. */
public class ParquetSchemaConverterTest {

    public static final RowType ALL_TYPES =
            new RowType(
                    Arrays.asList(
                            new DataField(0, "string", DataTypes.STRING()),
                            new DataField(1, "stringNotNull", DataTypes.STRING().notNull()),
                            new DataField(2, "boolean", DataTypes.BOOLEAN()),
                            new DataField(3, "bytes", DataTypes.BYTES()),
                            new DataField(4, "decimal(9,2)", DataTypes.DECIMAL(9, 2)),
                            new DataField(5, "decimal(18,2)", DataTypes.DECIMAL(18, 2)),
                            new DataField(6, "decimal(27,2)", DataTypes.DECIMAL(27, 2)),
                            new DataField(7, "tinyint", DataTypes.TINYINT()),
                            new DataField(8, "smallint", DataTypes.SMALLINT()),
                            new DataField(9, "int", DataTypes.INT()),
                            new DataField(10, "bigint", DataTypes.BIGINT()),
                            new DataField(11, "float", DataTypes.FLOAT()),
                            new DataField(12, "double", DataTypes.DOUBLE()),
                            new DataField(13, "date", DataTypes.DATE()),
                            new DataField(14, "time", DataTypes.TIME()),
                            new DataField(15, "timestamp(3)", DataTypes.TIMESTAMP_MILLIS()),
                            new DataField(16, "timestamp", DataTypes.TIMESTAMP()),
                            new DataField(17, "timestampLtz(3)", DataTypes.TIMESTAMP_LTZ_MILLIS()),
                            new DataField(
                                    18, "timestampLtz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE()),
                            new DataField(19, "array", new ArrayType(DataTypes.STRING())),
                            new DataField(
                                    20, "map", new MapType(DataTypes.STRING(), DataTypes.STRING())),
                            new DataField(
                                    21,
                                    "row",
                                    new RowType(
                                            Arrays.asList(
                                                    new DataField(
                                                            22, "f1", DataTypes.INT().notNull()),
                                                    new DataField(23, "f2", DataTypes.STRING())))),
                            new DataField(
                                    24,
                                    "nested",
                                    new RowType(
                                            Arrays.asList(
                                                    new DataField(
                                                            25,
                                                            "f1",
                                                            new MapType(
                                                                    DataTypes.STRING(),
                                                                    new ArrayType(
                                                                            DataTypes.STRING()))),
                                                    new DataField(
                                                            26,
                                                            "f2",
                                                            new RowType(
                                                                            Arrays.asList(
                                                                                    new DataField(
                                                                                            27,
                                                                                            "f1",
                                                                                            DataTypes
                                                                                                    .INT()
                                                                                                    .notNull()),
                                                                                    new DataField(
                                                                                            28,
                                                                                            "f2",
                                                                                            DataTypes
                                                                                                    .STRING())))
                                                                    .notNull()))))));

    @Test
    public void testParquetTimestampNanosSchemaConvert() {
        MessageType messageType =
                new MessageType(
                        "origin-parquet",
                        Types.primitive(INT64, Type.Repetition.OPTIONAL)
                                .as(
                                        LogicalTypeAnnotation.timestampType(
                                                false, LogicalTypeAnnotation.TimeUnit.NANOS))
                                .named("timestamp_nanos")
                                .withId(0),
                        Types.primitive(INT64, Type.Repetition.OPTIONAL)
                                .as(
                                        LogicalTypeAnnotation.timestampType(
                                                true, LogicalTypeAnnotation.TimeUnit.NANOS))
                                .named("timestamp_ltz_nanos")
                                .withId(1));

        RowType rowType = convertToPaimonRowType(messageType);

        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(0, "timestamp_nanos", DataTypes.TIMESTAMP(9)),
                                        new DataField(
                                                1,
                                                "timestamp_ltz_nanos",
                                                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)))))
                .isEqualTo(rowType);
    }

    @Test
    public void testPaimonParquetSchemaConvert() {
        MessageType messageType = convertToParquetMessageType(ALL_TYPES);
        RowType rowType = convertToPaimonRowType(messageType);
        assertThat(ALL_TYPES).isEqualTo(rowType);
    }

    @Test
    public void testGeospatialLogicalTypesRoundTrip() {
        RowType expected =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "geom", DataTypes.GEOMETRY("EPSG:3857")),
                                new DataField(
                                        1,
                                        "geog",
                                        DataTypes.GEOGRAPHY("OGC:CRS84", EdgeAlgorithm.KARNEY)
                                                .notNull())));

        MessageType messageType = convertToParquetMessageType(expected);
        Type geometry = messageType.getType("geom");
        Type geography = messageType.getType("geog");

        Assertions.assertThat(geometry.asPrimitiveType().getPrimitiveTypeName()).isEqualTo(BINARY);
        Assertions.assertThat(geometry.asPrimitiveType().columnOrder().getColumnOrderName())
                .isEqualTo(ColumnOrder.ColumnOrderName.UNDEFINED);
        Assertions.assertThat(geography.asPrimitiveType().columnOrder().getColumnOrderName())
                .isEqualTo(ColumnOrder.ColumnOrderName.UNDEFINED);
        Assertions.assertThat(geometry.getLogicalTypeAnnotation())
                .isInstanceOf(LogicalTypeAnnotation.GeometryLogicalTypeAnnotation.class);
        Assertions.assertThat(
                        ((LogicalTypeAnnotation.GeometryLogicalTypeAnnotation)
                                        geometry.getLogicalTypeAnnotation())
                                .getCrs())
                .isEqualTo("EPSG:3857");
        Assertions.assertThat(
                        ((LogicalTypeAnnotation.GeographyLogicalTypeAnnotation)
                                        geography.getLogicalTypeAnnotation())
                                .getAlgorithm()
                                .name())
                .isEqualTo("KARNEY");
        assertThat(expected).isEqualTo(convertToPaimonRowType(messageType));
    }

    @Test
    public void testGeographyLogicalTypeDefaults() {
        MessageType messageType =
                new MessageType(
                        "geography-defaults",
                        Types.primitive(BINARY, Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.geographyType())
                                .named("default_geography")
                                .withId(0),
                        Types.primitive(BINARY, Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.geographyType("EPSG:4326", null))
                                .named("default_algorithm")
                                .withId(1));

        RowType expected =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "default_geography", DataTypes.GEOGRAPHY()),
                                new DataField(
                                        1, "default_algorithm", DataTypes.GEOGRAPHY("EPSG:4326"))));

        assertThat(expected).isEqualTo(convertToPaimonRowType(messageType));
    }

    /**
     * Backward-compatibility Rules 1, 2 and 4: two-level lists (a repeated primitive, a repeated
     * struct, and a legacy {@code array} wrapper) infer a non-nullable element, because a {@code
     * REPEATED} node is never null. This matches parquet-cpp's {@code SchemaManifest} contract and
     * keeps the inferred schema symmetric with what Paimon's own writer produces.
     *
     * <p>Rule 5 (three-level wrapper) is the contrast case: the wrapper child's own nullability is
     * preserved, so an {@code OPTIONAL} element stays nullable.
     */
    @Test
    public void testInferTwoLevelListElementNotNull() {
        // Rule 1: optional group my_list (LIST) { repeated int32 element; }
        MessageType rule1 =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.listType())
                                .addField(
                                        Types.primitive(INT32, Type.Repetition.REPEATED)
                                                .named("element")
                                                .withId(1))
                                .named("my_list")
                                .withId(0));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                0,
                                                "my_list",
                                                new ArrayType(DataTypes.INT().notNull())))))
                .isEqualTo(convertToPaimonRowType(rule1));

        // Rule 2: optional group my_list (LIST) { repeated group element { optional int32 x;
        // optional int32 y; } }
        MessageType rule2 =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.listType())
                                .addField(
                                        Types.buildGroup(Type.Repetition.REPEATED)
                                                .addField(
                                                        Types.primitive(
                                                                        INT32,
                                                                        Type.Repetition.OPTIONAL)
                                                                .named("x")
                                                                .withId(2))
                                                .addField(
                                                        Types.primitive(
                                                                        INT32,
                                                                        Type.Repetition.OPTIONAL)
                                                                .named("y")
                                                                .withId(3))
                                                .named("element")
                                                .withId(1))
                                .named("my_list")
                                .withId(0));
        RowType rule2Element =
                new RowType(
                        Arrays.asList(
                                new DataField(2, "x", DataTypes.INT()),
                                new DataField(3, "y", DataTypes.INT())));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                0,
                                                "my_list",
                                                new ArrayType(rule2Element.notNull())))))
                .isEqualTo(convertToPaimonRowType(rule2));

        // Rule 4: optional group my_list (LIST) { repeated group array { optional int32 foo; } }
        MessageType rule4 =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.listType())
                                .addField(
                                        Types.buildGroup(Type.Repetition.REPEATED)
                                                .addField(
                                                        Types.primitive(
                                                                        INT32,
                                                                        Type.Repetition.OPTIONAL)
                                                                .named("foo")
                                                                .withId(2))
                                                .named("array")
                                                .withId(1))
                                .named("my_list")
                                .withId(0));
        RowType rule4Element = new RowType(Arrays.asList(new DataField(2, "foo", DataTypes.INT())));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                0,
                                                "my_list",
                                                new ArrayType(rule4Element.notNull())))))
                .isEqualTo(convertToPaimonRowType(rule4));

        // Rule 5 (contrast): optional group my_list (LIST) { repeated group bag { optional int32
        // array_element; } } keeps the OPTIONAL element nullable.
        MessageType rule5 =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.listType())
                                .addField(
                                        Types.buildGroup(Type.Repetition.REPEATED)
                                                .addField(
                                                        Types.primitive(
                                                                        INT32,
                                                                        Type.Repetition.OPTIONAL)
                                                                .named("array_element")
                                                                .withId(2))
                                                .named("bag")
                                                .withId(1))
                                .named("my_list")
                                .withId(0));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                0, "my_list", new ArrayType(DataTypes.INT())))))
                .isEqualTo(convertToPaimonRowType(rule5));
    }

    /**
     * Backward-compatibility Rule 3: an annotated list whose element is a nested legacy list infers
     * {@code ARRAY<ARRAY<INT NOT NULL> NOT NULL>}.
     */
    @Test
    public void testInferNestedLegacyList() {
        // Rule 3: optional group my_list (LIST) { repeated group element { repeated int32 array; }
        // }
        MessageType annotated =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.listType())
                                .addField(
                                        Types.buildGroup(Type.Repetition.REPEATED)
                                                .addField(
                                                        Types.primitive(
                                                                        INT32,
                                                                        Type.Repetition.REPEATED)
                                                                .named("array")
                                                                .withId(2))
                                                .named("element")
                                                .withId(1))
                                .named("my_list")
                                .withId(0));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                0,
                                                "my_list",
                                                new ArrayType(
                                                        new ArrayType(DataTypes.INT().notNull())
                                                                .notNull())))))
                .isEqualTo(convertToPaimonRowType(annotated));

        // Without the annotation: repeated group my_list { repeated group array { optional int32
        // x; } } infers ARRAY<ROW<x INT> NOT NULL>.
        MessageType unannotated =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.REPEATED)
                                .addField(
                                        Types.buildGroup(Type.Repetition.REPEATED)
                                                .addField(
                                                        Types.primitive(
                                                                        INT32,
                                                                        Type.Repetition.OPTIONAL)
                                                                .named("x")
                                                                .withId(2))
                                                .named("array")
                                                .withId(1))
                                .named("my_list")
                                .withId(0));
        RowType unannotatedElement =
                new RowType(Arrays.asList(new DataField(2, "x", DataTypes.INT())));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                0,
                                                "my_list",
                                                new ArrayType(unannotatedElement.notNull())))))
                .isEqualTo(convertToPaimonRowType(unannotated));
    }

    @Test
    public void testInferArrayOfMapsFromOldAvroList() {
        MessageType oldAvroListOfMaps =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.listType())
                                .addField(
                                        Types.buildGroup(Type.Repetition.REPEATED)
                                                .as(LogicalTypeAnnotation.mapType())
                                                .addField(
                                                        Types.buildGroup(Type.Repetition.REPEATED)
                                                                .addField(
                                                                        Types.primitive(
                                                                                        BINARY,
                                                                                        Type
                                                                                                .Repetition
                                                                                                .REQUIRED)
                                                                                .as(
                                                                                        LogicalTypeAnnotation
                                                                                                .stringType())
                                                                                .named("key")
                                                                                .withId(3))
                                                                .addField(
                                                                        Types.primitive(
                                                                                        INT32,
                                                                                        Type
                                                                                                .Repetition
                                                                                                .OPTIONAL)
                                                                                .named("value")
                                                                                .withId(4))
                                                                .named("key_value")
                                                                .withId(2))
                                                .named("array")
                                                .withId(1))
                                .named("my_list")
                                .withId(0));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                0,
                                                "my_list",
                                                new ArrayType(
                                                        new MapType(
                                                                        DataTypes.STRING(),
                                                                        DataTypes.INT())
                                                                .notNull())))))
                .isEqualTo(convertToPaimonRowType(oldAvroListOfMaps));
    }

    private static final RowType PHYSICAL_VARIANT_ROW =
            new RowType(
                    Arrays.asList(
                            new DataField(0, Variant.VALUE, DataTypes.BYTES().notNull()),
                            new DataField(1, Variant.METADATA, DataTypes.BYTES().notNull())));

    @Test
    public void testVariantChildFieldsHaveNoFieldId() {
        // Two-column zero-based layout: footer omits child IDs and reverse conversion succeeds.
        RowType twoColumn =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.VARIANT()},
                        new String[] {"id", "payload"});
        MessageType twoColumnParquet = convertToParquetMessageType(twoColumn);
        List<Integer> twoColumnIds = new ArrayList<>();
        collectParquetFieldIds(twoColumnParquet, twoColumnIds);
        Assertions.assertThat(twoColumnIds).containsExactly(0, 1);
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(0, "id", DataTypes.INT()),
                                        new DataField(1, "payload", PHYSICAL_VARIANT_ROW))))
                .isEqualTo(convertToPaimonRowType(twoColumnParquet));

        // Common zero-based layout with fields at IDs 0 and 1 before VARIANT (no duplicate IDs).
        RowType zeroBased =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING(), DataTypes.VARIANT()},
                        new String[] {"id", "name", "payload"});
        MessageType zeroBasedParquet = convertToParquetMessageType(zeroBased);
        List<Integer> zeroBasedIds = new ArrayList<>();
        collectParquetFieldIds(zeroBasedParquet, zeroBasedIds);
        Assertions.assertThat(zeroBasedIds).containsExactly(0, 1, 2);
        GroupType zeroBasedVariant = zeroBasedParquet.getType("payload").asGroupType();
        Assertions.assertThat(zeroBasedVariant.getType(Variant.VALUE).getId()).isNull();
        Assertions.assertThat(zeroBasedVariant.getType(Variant.METADATA).getId()).isNull();
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(0, "id", DataTypes.INT()),
                                        new DataField(1, "name", DataTypes.STRING()),
                                        new DataField(2, "payload", PHYSICAL_VARIANT_ROW))))
                .isEqualTo(convertToPaimonRowType(zeroBasedParquet));

        // One-based layout with no field ID 0 anywhere in the Parquet footer.
        RowType oneBased =
                new RowType(
                        Arrays.asList(
                                new DataField(1, "id", DataTypes.INT()),
                                new DataField(2, "payload", DataTypes.VARIANT())));
        MessageType oneBasedParquet = convertToParquetMessageType(oneBased);
        List<Integer> oneBasedIds = new ArrayList<>();
        collectParquetFieldIds(oneBasedParquet, oneBasedIds);
        Assertions.assertThat(oneBasedIds).containsExactly(1, 2);
        GroupType oneBasedVariant = oneBasedParquet.getType("payload").asGroupType();
        Assertions.assertThat(oneBasedVariant.getType(Variant.VALUE).getId()).isNull();
        Assertions.assertThat(oneBasedVariant.getType(Variant.METADATA).getId()).isNull();
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(1, "id", DataTypes.INT()),
                                        new DataField(2, "payload", PHYSICAL_VARIANT_ROW))))
                .isEqualTo(convertToPaimonRowType(oneBasedParquet));
    }

    @Test
    public void testVariantReverseConversionNestedAndEdgeCases() {
        // NOT NULL VARIANT, nested VARIANT in ROW/ARRAY/MAP/MULTISET, plus an explicit user
        // ROW<value BYTES NOT NULL, metadata BYTES NOT NULL> whose own field IDs must survive.
        RowType explicitRowWithSameNames =
                new RowType(
                        Arrays.asList(
                                new DataField(10, Variant.VALUE, DataTypes.BYTES().notNull()),
                                new DataField(11, Variant.METADATA, DataTypes.BYTES().notNull())));
        RowType schema =
                new RowType(
                        Arrays.asList(
                                new DataField(1, "non_null_v", DataTypes.VARIANT().notNull()),
                                new DataField(
                                        2,
                                        "struct_v",
                                        new RowType(
                                                Arrays.asList(
                                                        new DataField(
                                                                3, "inner", DataTypes.VARIANT())))),
                                new DataField(4, "arr_v", new ArrayType(DataTypes.VARIANT())),
                                new DataField(
                                        5,
                                        "map_v",
                                        new MapType(DataTypes.STRING(), DataTypes.VARIANT())),
                                new DataField(6, "ms_v", new MultisetType(DataTypes.VARIANT())),
                                new DataField(7, "explicit_row", explicitRowWithSameNames)));

        MessageType parquet = convertToParquetMessageType(schema);
        List<Integer> parquetIds = new ArrayList<>();
        collectParquetFieldIds(parquet, parquetIds);
        Assertions.assertThat(parquetIds)
                .doesNotHaveDuplicates()
                .containsExactly(
                        1,
                        2,
                        3,
                        4,
                        SpecialFields.getArrayElementFieldId(4, 1),
                        5,
                        SpecialFields.getMapKeyFieldId(5, 1),
                        SpecialFields.getMapValueFieldId(5, 1),
                        6,
                        SpecialFields.getMapKeyFieldId(6, 1),
                        SpecialFields.getMapValueFieldId(6, 1),
                        7,
                        10,
                        11);

        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                1, "non_null_v", PHYSICAL_VARIANT_ROW.notNull()),
                                        new DataField(
                                                2,
                                                "struct_v",
                                                new RowType(
                                                        Arrays.asList(
                                                                new DataField(
                                                                        3,
                                                                        "inner",
                                                                        PHYSICAL_VARIANT_ROW)))),
                                        new DataField(
                                                4, "arr_v", new ArrayType(PHYSICAL_VARIANT_ROW)),
                                        new DataField(
                                                5,
                                                "map_v",
                                                new MapType(
                                                        DataTypes.STRING(), PHYSICAL_VARIANT_ROW)),
                                        new DataField(
                                                6,
                                                "ms_v",
                                                new MapType(
                                                        PHYSICAL_VARIANT_ROW,
                                                        DataTypes.INT().notNull())),
                                        new DataField(
                                                7, "explicit_row", explicitRowWithSameNames))))
                .isEqualTo(convertToPaimonRowType(parquet));

        // Variant-annotated group with [metadata, value] child order and OPTIONAL value.
        MessageType specOrderedVariant =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .as(LogicalTypeAnnotation.variantType((byte) 1))
                                .addField(
                                        Types.primitive(BINARY, Type.Repetition.REQUIRED)
                                                .named(Variant.METADATA))
                                .addField(
                                        Types.primitive(BINARY, Type.Repetition.OPTIONAL)
                                                .named(Variant.VALUE))
                                .named("payload")
                                .withId(1));
        assertThat(
                        new RowType(
                                Arrays.asList(
                                        new DataField(
                                                1,
                                                "payload",
                                                new RowType(
                                                        Arrays.asList(
                                                                new DataField(
                                                                        0,
                                                                        Variant.METADATA,
                                                                        DataTypes.BYTES()
                                                                                .notNull()),
                                                                new DataField(
                                                                        1,
                                                                        Variant.VALUE,
                                                                        DataTypes.BYTES())))))))
                .isEqualTo(convertToPaimonRowType(specOrderedVariant));

        // Legacy Parquet VARIANT carrying hardcoded child IDs 0 and 1 keeps backward compatibility.
        MessageType legacyVariant =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .addField(
                                        Types.primitive(BINARY, Type.Repetition.REQUIRED)
                                                .named(Variant.VALUE)
                                                .withId(0))
                                .addField(
                                        Types.primitive(BINARY, Type.Repetition.REQUIRED)
                                                .named(Variant.METADATA)
                                                .withId(1))
                                .named("payload")
                                .withId(2));
        assertThat(new RowType(Arrays.asList(new DataField(2, "payload", PHYSICAL_VARIANT_ROW))))
                .isEqualTo(convertToPaimonRowType(legacyVariant));

        // Negative guard: ID-less {STRING value, BINARY metadata} must not be treated as VARIANT.
        MessageType nonVariantIdlessGroup =
                new MessageType(
                        "origin-parquet",
                        Types.buildGroup(Type.Repetition.OPTIONAL)
                                .addField(
                                        Types.primitive(BINARY, Type.Repetition.REQUIRED)
                                                .as(LogicalTypeAnnotation.stringType())
                                                .named(Variant.VALUE))
                                .addField(
                                        Types.primitive(BINARY, Type.Repetition.REQUIRED)
                                                .named(Variant.METADATA))
                                .named("not_variant")
                                .withId(1));
        Assertions.assertThatThrownBy(() -> convertToPaimonRowType(nonVariantIdlessGroup))
                .isInstanceOf(NullPointerException.class);
    }

    private void collectParquetFieldIds(GroupType groupType, List<Integer> out) {
        for (Type field : groupType.getFields()) {
            if (field.getId() != null) {
                out.add(field.getId().intValue());
            }
            if (!field.isPrimitive()) {
                collectParquetFieldIds(field.asGroupType(), out);
            }
        }
    }
}
