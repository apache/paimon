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
import org.apache.paimon.format.parquet.ParquetListLayoutResolver.LayoutContext;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.EdgeAlgorithm;
import org.apache.paimon.types.GeographyType;
import org.apache.paimon.types.GeometryType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.Pair;

import org.apache.parquet.column.schema.EdgeInterpolationAlgorithm;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.ConversionPatterns;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

/** Schema converter converts Parquet schema to and from Paimon internal types. */
public class ParquetSchemaConverter {

    public static final String PAIMON_SCHEMA = "paimon_schema";

    public static final String MAP_REPEATED_NAME = "key_value";
    public static final String MAP_KEY_NAME = "key";
    public static final String MAP_VALUE_NAME = "value";
    public static final String LIST_ELEMENT_NAME = "element";

    /**
     * Whether {@code type} is an unsigned integer. Such a column stores a signed value whose bits
     * have to be reinterpreted on read, and its statistics are ordered unsigned, so both the reader
     * and the predicate pushdown have to treat it apart from an ordinary int.
     */
    public static boolean isUnsignedInt(PrimitiveType type) {
        LogicalTypeAnnotation logicalType = type.getLogicalTypeAnnotation();
        return logicalType instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation
                && !((LogicalTypeAnnotation.IntLogicalTypeAnnotation) logicalType).isSigned();
    }

    /**
     * Whether an INT32 or INT64 column's logical annotation can be represented as BIGINT. Unsigned
     * INT32 fits in BIGINT, but unsigned INT64 and non-integer annotations do not. Other physical
     * types are outside this annotation check.
     */
    public static boolean isBigIntLogicalTypeCompatible(PrimitiveType type) {
        PrimitiveType.PrimitiveTypeName physicalType = type.getPrimitiveTypeName();
        if (physicalType != INT32 && physicalType != INT64) {
            return true;
        }

        LogicalTypeAnnotation logicalType = type.getLogicalTypeAnnotation();
        if (logicalType == null) {
            return true;
        }
        if (!(logicalType instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation)) {
            return false;
        }
        return physicalType == INT32
                || ((LogicalTypeAnnotation.IntLogicalTypeAnnotation) logicalType).isSigned();
    }

    /** Convert paimon {@link RowType} to parquet {@link MessageType}. */
    public static MessageType convertToParquetMessageType(RowType rowType) {
        return convertToParquetMessageType(rowType, false);
    }

    public static MessageType convertToParquetMessageType(
            RowType rowType, boolean timestampMillisAsMicros) {
        return new MessageType(
                PAIMON_SCHEMA, convertToParquetTypes(rowType, timestampMillisAsMicros));
    }

    public static Type[] convertToParquetTypes(RowType rowType) {
        return convertToParquetTypes(rowType, false);
    }

    private static Type[] convertToParquetTypes(RowType rowType, boolean timestampMillisAsMicros) {
        return rowType.getFields().stream()
                .map(field -> convertToParquetType(field, timestampMillisAsMicros))
                .toArray(Type[]::new);
    }

    /** Convert paimon {@link DataField} to parquet {@link Type}. */
    public static Type convertToParquetType(DataField field) {
        return convertToParquetType(field, false);
    }

    public static Type convertToParquetType(DataField field, boolean timestampMillisAsMicros) {
        return convertToParquetType(
                field.name(), field.type(), field.id(), 0, timestampMillisAsMicros);
    }

    public static Type convertToParquetType(String name, DataType type, int fieldId, int depth) {
        return convertToParquetType(name, type, fieldId, depth, false);
    }

    private static Type convertToParquetType(
            String name, DataType type, int fieldId, int depth, boolean timestampMillisAsMicros) {
        Type.Repetition repetition =
                type.isNullable() ? Type.Repetition.OPTIONAL : Type.Repetition.REQUIRED;
        switch (type.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .as(LogicalTypeAnnotation.stringType())
                        .named(name)
                        .withId(fieldId);
            case BOOLEAN:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BOOLEAN, repetition)
                        .named(name)
                        .withId(fieldId);
            case BINARY:
            case VARBINARY:
            case BLOB:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .named(name)
                        .withId(fieldId);
            case GEOMETRY:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .as(LogicalTypeAnnotation.geometryType(((GeometryType) type).getCrs()))
                        .columnOrder(ColumnOrder.undefined())
                        .named(name)
                        .withId(fieldId);
            case GEOGRAPHY:
                GeographyType geographyType = (GeographyType) type;
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .as(
                                LogicalTypeAnnotation.geographyType(
                                        geographyType.getCrs(),
                                        EdgeInterpolationAlgorithm.valueOf(
                                                geographyType.getAlgorithm().name())))
                        .columnOrder(ColumnOrder.undefined())
                        .named(name)
                        .withId(fieldId);
            case DECIMAL:
                int precision = ((DecimalType) type).getPrecision();
                int scale = ((DecimalType) type).getScale();
                if (is32BitDecimal(precision)) {
                    return Types.primitive(INT32, repetition)
                            .as(LogicalTypeAnnotation.decimalType(scale, precision))
                            .named(name)
                            .withId(fieldId);
                } else if (is64BitDecimal(precision)) {
                    return Types.primitive(INT64, repetition)
                            .as(LogicalTypeAnnotation.decimalType(scale, precision))
                            .named(name)
                            .withId(fieldId);
                } else {
                    return Types.primitive(FIXED_LEN_BYTE_ARRAY, repetition)
                            .as(LogicalTypeAnnotation.decimalType(scale, precision))
                            .length(computeMinBytesForDecimalPrecision(precision))
                            .named(name)
                            .withId(fieldId);
                }
            case TINYINT:
                return Types.primitive(INT32, repetition)
                        .as(LogicalTypeAnnotation.intType(8, true))
                        .named(name)
                        .withId(fieldId);
            case SMALLINT:
                return Types.primitive(INT32, repetition)
                        .as(LogicalTypeAnnotation.intType(16, true))
                        .named(name)
                        .withId(fieldId);
            case INTEGER:
                return Types.primitive(INT32, repetition).named(name).withId(fieldId);
            case BIGINT:
                return Types.primitive(INT64, repetition).named(name).withId(fieldId);
            case FLOAT:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.FLOAT, repetition)
                        .named(name)
                        .withId(fieldId);
            case DOUBLE:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.DOUBLE, repetition)
                        .named(name)
                        .withId(fieldId);
            case DATE:
                return Types.primitive(INT32, repetition)
                        .as(LogicalTypeAnnotation.dateType())
                        .named(name)
                        .withId(fieldId);
            case TIME_WITHOUT_TIME_ZONE:
                return Types.primitive(INT32, repetition)
                        .as(
                                LogicalTypeAnnotation.timeType(
                                        true, LogicalTypeAnnotation.TimeUnit.MILLIS))
                        .named(name)
                        .withId(fieldId);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                TimestampType timestampType = (TimestampType) type;
                return createTimestampWithLogicalType(
                                name,
                                timestampType.getPrecision(),
                                repetition,
                                false,
                                timestampMillisAsMicros)
                        .withId(fieldId);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                LocalZonedTimestampType localZonedTimestampType = (LocalZonedTimestampType) type;
                return createTimestampWithLogicalType(
                                name,
                                localZonedTimestampType.getPrecision(),
                                repetition,
                                true,
                                timestampMillisAsMicros)
                        .withId(fieldId);
            case ARRAY:
            case VECTOR:
                DataType listElementType =
                        type instanceof ArrayType
                                ? ((ArrayType) type).getElementType()
                                : ((VectorType) type).getElementType();
                Type elementParquetType =
                        convertToParquetType(
                                        LIST_ELEMENT_NAME,
                                        listElementType,
                                        fieldId,
                                        depth + 1,
                                        timestampMillisAsMicros)
                                .withId(SpecialFields.getArrayElementFieldId(fieldId, depth + 1));
                return ConversionPatterns.listOfElements(repetition, name, elementParquetType)
                        .withId(fieldId);
            case MAP:
                MapType mapType = (MapType) type;
                DataType keyType = mapType.getKeyType();
                if (keyType.isNullable()) {
                    // key is nullable, but Parquet does not support nullable keys, so we configure
                    // it as not nullable
                    keyType = keyType.copy(false);
                }
                Type mapKeyParquetType =
                        convertToParquetType(
                                        MAP_KEY_NAME,
                                        keyType,
                                        fieldId,
                                        depth + 1,
                                        timestampMillisAsMicros)
                                .withId(SpecialFields.getMapKeyFieldId(fieldId, depth + 1));
                Type mapValueParquetType =
                        convertToParquetType(
                                        MAP_VALUE_NAME,
                                        mapType.getValueType(),
                                        fieldId,
                                        depth + 1,
                                        timestampMillisAsMicros)
                                .withId(SpecialFields.getMapValueFieldId(fieldId, depth + 1));
                return ConversionPatterns.mapType(
                                repetition,
                                name,
                                MAP_REPEATED_NAME,
                                mapKeyParquetType,
                                mapValueParquetType)
                        .withId(fieldId);
            case MULTISET:
                MultisetType multisetType = (MultisetType) type;
                DataType elementType = multisetType.getElementType();
                if (elementType.isNullable()) {
                    // element type is nullable, but Parquet does not support nullable map keys,
                    // so we configure it as not nullable
                    elementType = elementType.copy(false);
                }
                Type multisetKeyParquetType =
                        convertToParquetType(
                                        MAP_KEY_NAME,
                                        elementType,
                                        fieldId,
                                        depth + 1,
                                        timestampMillisAsMicros)
                                .withId(SpecialFields.getMapKeyFieldId(fieldId, depth + 1));
                Type multisetValueParquetType =
                        convertToParquetType(
                                        MAP_VALUE_NAME,
                                        new IntType(false),
                                        fieldId,
                                        depth + 1,
                                        timestampMillisAsMicros)
                                .withId(SpecialFields.getMapValueFieldId(fieldId, depth + 1));
                return ConversionPatterns.mapType(
                                repetition,
                                name,
                                MAP_REPEATED_NAME,
                                multisetKeyParquetType,
                                multisetValueParquetType)
                        .withId(fieldId);
            case ROW:
                RowType rowType = (RowType) type;
                Types.GroupBuilder<GroupType> groupTypeBuilder = Types.buildGroup(repetition);
                // TODO Use Variant until all engines are upgraded to the latest Parquet
                // if (VariantMetadataUtils.isVariantRowType(rowType)) {
                //     groupTypeBuilder.as(
                //            LogicalTypeAnnotation.variantType(Variant.VARIANT_SPEC_VERSION));
                // }
                return groupTypeBuilder
                        .addFields(convertToParquetTypes(rowType, timestampMillisAsMicros))
                        .named(name)
                        .withId(fieldId);
            case VARIANT:
                return Types.buildGroup(repetition)
                        // TODO Use Variant until all engines are upgraded to the latest Parquet
                        // .as(LogicalTypeAnnotation.variantType(Variant.VARIANT_SPEC_VERSION))
                        .addField(
                                Types.primitive(
                                                PrimitiveType.PrimitiveTypeName.BINARY,
                                                Type.Repetition.REQUIRED)
                                        .named(Variant.VALUE))
                        .addField(
                                Types.primitive(
                                                PrimitiveType.PrimitiveTypeName.BINARY,
                                                Type.Repetition.REQUIRED)
                                        .named(Variant.METADATA))
                        .named(name)
                        .withId(fieldId);
            default:
                throw new UnsupportedOperationException("Unsupported type: " + type);
        }
    }

    public static Type createTimestampWithLogicalType(
            String name, int precision, Type.Repetition repetition, boolean isAdjustToUTC) {
        return createTimestampWithLogicalType(name, precision, repetition, isAdjustToUTC, false);
    }

    public static Type createTimestampWithLogicalType(
            String name,
            int precision,
            Type.Repetition repetition,
            boolean isAdjustToUTC,
            boolean timestampMillisAsMicros) {
        if (precision <= 3 && !timestampMillisAsMicros) {
            return Types.primitive(INT64, repetition)
                    .as(
                            LogicalTypeAnnotation.timestampType(
                                    isAdjustToUTC, LogicalTypeAnnotation.TimeUnit.MILLIS))
                    .named(name);
        } else if (precision > 6) {
            return Types.primitive(PrimitiveType.PrimitiveTypeName.INT96, repetition).named(name);
        } else {
            return Types.primitive(INT64, repetition)
                    .as(
                            LogicalTypeAnnotation.timestampType(
                                    isAdjustToUTC, LogicalTypeAnnotation.TimeUnit.MICROS))
                    .named(name);
        }
    }

    public static int computeMinBytesForDecimalPrecision(int precision) {
        int numBytes = 1;
        while (Math.pow(2.0, 8 * numBytes - 1) < Math.pow(10.0, precision)) {
            numBytes += 1;
        }
        return numBytes;
    }

    // From Decimal.Utils
    public static boolean is32BitDecimal(int precision) {
        return precision <= 9;
    }

    public static boolean is64BitDecimal(int precision) {
        return precision <= 18 && precision > 9;
    }

    /** Convert parquet {@link MessageType} to paimon {@link RowType}. */
    public static RowType convertToPaimonRowType(MessageType messageType) {
        List<DataField> dataFields =
                messageType.asGroupType().getFields().stream()
                        .map(ParquetSchemaConverter::convertToPaimonField)
                        .collect(Collectors.toList());
        return new RowType(dataFields);
    }

    /** Convert parquet {@link Type} to paimon {@link DataField} to. */
    public static DataField convertToPaimonField(Type parquetType) {
        return new FieldConverter(LayoutContext.empty()).convert(parquetType);
    }

    public static DataField convertToPaimonField(
            Type parquetType, LayoutContext listLayout, String[] parentPath) {
        return new FieldConverter(listLayout).convertAt(parquetType, parentPath);
    }

    private static final class FieldConverter {

        private final LayoutContext listLayout;
        private final LinkedList<String> path = new LinkedList<>();

        FieldConverter(LayoutContext listLayout) {
            this.listLayout = listLayout == null ? LayoutContext.empty() : listLayout;
        }

        /**
         * Converts {@code parquetType} whose parent in the file schema sits at {@code parentPath}.
         * The converter instance is discarded after this call, so the seeded path stack does not
         * need to be unwound.
         */
        DataField convertAt(Type parquetType, String[] parentPath) {
            for (String segment : parentPath) {
                path.addLast(segment);
            }
            path.addLast(parquetType.getName());
            return convert(parquetType);
        }

        DataField convert(Type parquetType) {
            LogicalTypeAnnotation logicalType = parquetType.getLogicalTypeAnnotation();
            DataType paimonDataType;

            if (parquetType.isPrimitive()) {
                switch (parquetType.asPrimitiveType().getPrimitiveTypeName()) {
                    case BINARY:
                        if (logicalType
                                instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation) {
                            paimonDataType = DataTypes.STRING();
                        } else if (logicalType
                                instanceof LogicalTypeAnnotation.GeometryLogicalTypeAnnotation) {
                            paimonDataType =
                                    DataTypes.GEOMETRY(
                                            ((LogicalTypeAnnotation.GeometryLogicalTypeAnnotation)
                                                            logicalType)
                                                    .getCrs());
                        } else if (logicalType
                                instanceof LogicalTypeAnnotation.GeographyLogicalTypeAnnotation) {
                            LogicalTypeAnnotation.GeographyLogicalTypeAnnotation geography =
                                    (LogicalTypeAnnotation.GeographyLogicalTypeAnnotation)
                                            logicalType;
                            EdgeAlgorithm algorithm =
                                    geography.getAlgorithm() == null
                                            ? null
                                            : EdgeAlgorithm.valueOf(
                                                    geography.getAlgorithm().name());
                            paimonDataType = DataTypes.GEOGRAPHY(geography.getCrs(), algorithm);
                        } else {
                            paimonDataType = DataTypes.BYTES();
                        }
                        break;
                    case BOOLEAN:
                        paimonDataType = DataTypes.BOOLEAN();
                        break;
                    case FLOAT:
                        paimonDataType = DataTypes.FLOAT();
                        break;
                    case DOUBLE:
                        paimonDataType = DataTypes.DOUBLE();
                        break;
                    case INT32:
                        if (logicalType
                                instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) {
                            LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimalType =
                                    (LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)
                                            logicalType;
                            paimonDataType =
                                    new DecimalType(
                                            decimalType.getPrecision(), decimalType.getScale());
                        } else if (logicalType
                                instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation) {
                            LogicalTypeAnnotation.IntLogicalTypeAnnotation intType =
                                    (LogicalTypeAnnotation.IntLogicalTypeAnnotation) logicalType;
                            int bitWidth = intType.getBitWidth();
                            if (bitWidth == 8) {
                                paimonDataType = DataTypes.TINYINT();
                            } else if (bitWidth == 16) {
                                paimonDataType = DataTypes.SMALLINT();
                            } else {
                                paimonDataType = DataTypes.INT();
                            }
                        } else if (logicalType
                                instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
                            paimonDataType = DataTypes.DATE();
                        } else if (logicalType
                                instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                            paimonDataType = DataTypes.TIME();
                        } else {
                            paimonDataType = DataTypes.INT();
                        }
                        break;
                    case INT64:
                        if (logicalType
                                instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) {
                            LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimalType =
                                    (LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)
                                            logicalType;
                            paimonDataType =
                                    new DecimalType(
                                            decimalType.getPrecision(), decimalType.getScale());
                        } else if (logicalType
                                instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) {
                            LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestampType =
                                    (LogicalTypeAnnotation.TimestampLogicalTypeAnnotation)
                                            logicalType;
                            int precision;
                            if (timestampType
                                    .getUnit()
                                    .equals(LogicalTypeAnnotation.TimeUnit.MILLIS)) {
                                precision = 3;
                            } else if (timestampType
                                    .getUnit()
                                    .equals(LogicalTypeAnnotation.TimeUnit.MICROS)) {
                                precision = 6;
                            } else {
                                precision = 9;
                            }
                            paimonDataType =
                                    timestampType.isAdjustedToUTC()
                                            ? new LocalZonedTimestampType(precision)
                                            : new TimestampType(precision);
                        } else {
                            paimonDataType = DataTypes.BIGINT();
                        }
                        break;
                    case INT96:
                        paimonDataType = new TimestampType(9);
                        break;
                    case FIXED_LEN_BYTE_ARRAY:
                        LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimalType =
                                (LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) logicalType;
                        paimonDataType =
                                new DecimalType(decimalType.getPrecision(), decimalType.getScale());
                        break;
                    default:
                        throw new UnsupportedOperationException("Unsupported type: " + parquetType);
                }
                if (parquetType.getRepetition().equals(Type.Repetition.REQUIRED)) {
                    paimonDataType = paimonDataType.notNull();
                }
                return new DataField(
                        parquetType.getId().intValue(), parquetType.getName(), paimonDataType);
            } else {
                GroupType groupType = parquetType.asGroupType();
                if (ParquetListLayoutResolver.isList(groupType)) {
                    paimonDataType = convertList(groupType);
                } else if (logicalType instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation) {
                    paimonDataType = convertMap(groupType);
                } else if (ParquetListLayoutResolver.isLegacyNestedList(groupType)) {
                    paimonDataType = convertTwoLevelList(groupType);
                } else {
                    paimonDataType = convertRow(groupType);
                }
            }

            if (parquetType.getRepetition().equals(Type.Repetition.REQUIRED)) {
                paimonDataType = paimonDataType.notNull();
            }

            return new DataField(
                    parquetType.getId().intValue(), parquetType.getName(), paimonDataType);
        }

        private DataType convertList(GroupType groupType) {
            return listLayout.isThreeLevelList(groupType, path)
                    ? convertThreeLevelList(groupType)
                    : convertTwoLevelList(groupType);
        }

        private DataType convertThreeLevelList(GroupType groupType) {
            GroupType repeated = groupType.getType(0).asGroupType();
            DataType elementType = convertChild(repeated.getType(0), repeated.getName()).type();
            return new ArrayType(elementType);
        }

        /**
         * Rules 1-4: the repeated node itself is the element. A REPEATED node is never null, so the
         * element type is not nullable.
         */
        private DataType convertTwoLevelList(GroupType groupType) {
            return new ArrayType(convertChild(groupType.getType(0)).type().notNull());
        }

        private DataType convertRow(GroupType groupType) {
            if (isUnshreddedVariantGroup(groupType)) {
                List<DataField> fields = new ArrayList<>(2);
                for (int i = 0; i < groupType.getFieldCount(); i++) {
                    Type child = groupType.getType(i);
                    DataType childType =
                            child.getRepetition() == Type.Repetition.REQUIRED
                                    ? DataTypes.BYTES().notNull()
                                    : DataTypes.BYTES();
                    fields.add(new DataField(i, child.getName(), childType));
                }
                return new RowType(fields);
            }
            return new RowType(
                    groupType.getFields().stream()
                            .map(this::convertChild)
                            .collect(Collectors.toList()));
        }

        private static boolean isUnshreddedVariantGroup(GroupType groupType) {
            LogicalTypeAnnotation logicalType = groupType.getLogicalTypeAnnotation();
            if (logicalType != null
                    && !(logicalType
                            instanceof LogicalTypeAnnotation.VariantLogicalTypeAnnotation)) {
                return false;
            }
            if (groupType.getFieldCount() != 2) {
                return false;
            }
            Type first = groupType.getType(0);
            Type second = groupType.getType(1);
            if (!isUnshreddedVariantChild(first) || !isUnshreddedVariantChild(second)) {
                return false;
            }
            String firstName = first.getName();
            String secondName = second.getName();
            return (Variant.VALUE.equals(firstName)
                            && Variant.METADATA.equals(secondName)
                            && second.getRepetition() == Type.Repetition.REQUIRED)
                    || (Variant.METADATA.equals(firstName)
                            && Variant.VALUE.equals(secondName)
                            && first.getRepetition() == Type.Repetition.REQUIRED);
        }

        private static boolean isUnshreddedVariantChild(Type child) {
            return child.isPrimitive()
                    && child.getId() == null
                    && child.getRepetition() != Type.Repetition.REPEATED
                    && child.asPrimitiveType().getPrimitiveTypeName()
                            == PrimitiveType.PrimitiveTypeName.BINARY
                    && child.getLogicalTypeAnnotation() == null;
        }

        private DataType convertMap(GroupType groupType) {
            Pair<Type, Type> keyValueType = parquetMapKeyValueType(groupType);
            String keyValueName = groupType.getType(0).getName();
            // Since parquet does not support nullable key, when converting back to Paimon, set as
            // nullable by default.
            return new MapType(
                    convertChild(keyValueType.getLeft(), keyValueName).type().nullable(),
                    convertChild(keyValueType.getRight(), keyValueName).type());
        }

        private DataField convertChild(Type child) {
            path.addLast(child.getName());
            try {
                return convert(child);
            } finally {
                path.removeLast();
            }
        }

        private DataField convertChild(Type child, String parentName) {
            path.addLast(parentName);
            try {
                return convertChild(child);
            } finally {
                path.removeLast();
            }
        }
    }

    public static Pair<Type, Type> parquetMapKeyValueType(GroupType mapType) {
        GroupType keyValue = mapType.getType(0).asGroupType();
        return Pair.of(keyValue.getType(MAP_KEY_NAME), keyValue.getType(MAP_VALUE_NAME));
    }
}
