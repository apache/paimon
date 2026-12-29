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

package org.apache.paimon.spark;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.InternalVector;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.spark.data.SparkArrayData;
import org.apache.paimon.spark.data.SparkInternalRow;
import org.apache.paimon.spark.util.shim.TypeUtils;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.GeographyType;
import org.apache.paimon.types.GeometryType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.Preconditions;

import org.apache.spark.sql.catalyst.util.ArrayBasedMapData;
import org.apache.spark.sql.catalyst.util.ArrayData;
import org.apache.spark.sql.catalyst.util.DateTimeUtils;
import org.apache.spark.sql.catalyst.util.MapData;
import org.apache.spark.sql.paimon.shims.SparkShimLoader;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.unsafe.types.UTF8String;

/** A data converter that convert Paimon data to Spark Data. */
public class DataConverter {

    public static Object fromPaimon(Object o, DataType type) {
        if (o == null) {
            return null;
        }
        switch (type.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return fromPaimon((Timestamp) o);
            case CHAR:
            case VARCHAR:
                return fromPaimon((BinaryString) o);
            case DECIMAL:
                if (DataTypeChecks.isDecimal256(type)) {
                    return UTF8String.fromString(o.toString());
                }
                return fromPaimon((org.apache.paimon.data.Decimal) o);
            case ARRAY:
                return fromPaimon((InternalArray) o, (ArrayType) type);
            case VECTOR:
                return fromPaimon((InternalVector) o, (VectorType) type);
            case MAP:
            case MULTISET:
                return fromPaimon((InternalMap) o, type);
            case ROW:
                return fromPaimon((InternalRow) o, (RowType) type);
            case BLOB:
                return ((Blob) o).toData();
            case GEOMETRY:
                return SparkShimLoader.shim()
                        .toSparkGeometry((byte[]) o, ((GeometryType) type).getCrs());
            case GEOGRAPHY:
                GeographyType geographyType = (GeographyType) type;
                return SparkShimLoader.shim()
                        .toSparkGeography(
                                (byte[]) o,
                                geographyType.getCrs(),
                                geographyType.getAlgorithm().toString());
            default:
                return o;
        }
    }

    public static UTF8String getUTF8String(DataGetters data, int ordinal, DataType type) {
        if (DataTypeChecks.isDecimal256(type)) {
            DecimalType decimal = (DecimalType) type;
            return UTF8String.fromString(
                    data.getDecimal(ordinal, decimal.getPrecision(), decimal.getScale())
                            .toString());
        }
        return fromPaimon(data.getString(ordinal));
    }

    public static UTF8String fromPaimon(BinaryString string) {
        return UTF8String.fromBytes(string.toBytes());
    }

    public static Decimal fromPaimon(org.apache.paimon.data.Decimal decimal) {
        return Decimal.apply(decimal.toBigDecimal());
    }

    public static org.apache.spark.sql.catalyst.InternalRow fromPaimon(
            InternalRow row, RowType rowType) {
        return SparkInternalRow.create(rowType).replace(row);
    }

    public static long fromPaimon(Timestamp timestamp) {
        if (TypeUtils.treatPaimonTimestampTypeAsSparkTimestampType()) {
            return DateTimeUtils.fromJavaTimestamp(timestamp.toSQLTimestamp());
        } else {
            return timestamp.toMicros();
        }
    }

    public static ArrayData fromPaimon(InternalArray array, ArrayType arrayType) {
        return fromPaimon(array, arrayType, false);
    }

    public static ArrayData fromPaimon(
            InternalArray array, ArrayType arrayType, boolean blobAsDescriptor) {
        return fromPaimonArrayElementType(array, arrayType.getElementType(), blobAsDescriptor);
    }

    public static ArrayData fromPaimon(InternalVector vector, VectorType vectorType) {
        if (vector.size() != vectorType.getLength()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Vector length mismatch. Expected %d but was %d.",
                            vectorType.getLength(), vector.size()));
        }
        return fromPaimonArrayElementType(vector, vectorType.getElementType(), false);
    }

    private static ArrayData fromPaimonArrayElementType(InternalArray array, DataType elementType) {
        return fromPaimonArrayElementType(array, elementType, false);
    }

    private static ArrayData fromPaimonArrayElementType(
            InternalArray array, DataType elementType, boolean blobAsDescriptor) {
        return SparkArrayData.create(elementType, blobAsDescriptor).replace(array);
    }

    public static MapData fromPaimon(InternalMap map, DataType mapType) {
        return fromPaimon(map, mapType, false);
    }

    public static MapData fromPaimon(InternalMap map, DataType mapType, boolean blobAsDescriptor) {
        DataType keyType;
        DataType valueType;
        if (mapType instanceof MapType) {
            keyType = ((MapType) mapType).getKeyType();
            valueType = ((MapType) mapType).getValueType();
        } else if (mapType instanceof MultisetType) {
            keyType = ((MultisetType) mapType).getElementType();
            valueType = new IntType();
        } else {
            throw new UnsupportedOperationException("Unsupported type: " + mapType);
        }

        InternalArray keys = map.keyArray();
        String nullKeyErrorMessage =
                valueType.getTypeRoot() == org.apache.paimon.types.DataTypeRoot.BLOB
                        ? "Spark MAP<X, BLOB> does not support null keys."
                        : "Spark map data does not support null keys.";
        for (int i = 0; i < keys.size(); i++) {
            Preconditions.checkArgument(!keys.isNullAt(i), nullKeyErrorMessage);
        }

        return new ArrayBasedMapData(
                fromPaimonArrayElementType(keys, keyType),
                fromPaimonArrayElementType(map.valueArray(), valueType, blobAsDescriptor));
    }
}
