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

package org.apache.paimon.data;

import org.apache.paimon.data.serializer.InternalArraySerializer;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DecimalUtils;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Checks keys whose STRING representation in an engine differs from the stored DECIMAL. */
public final class DecimalKeyChecks {

    private DecimalKeyChecks() {}

    /** A check reads only the branches of a row or array containing relevant keys. */
    @FunctionalInterface
    public interface Check extends Serializable {
        boolean test(DataGetters data, int pos);

        default boolean testArray(InternalArray array) {
            for (int i = 0; i < array.size(); i++) {
                if (!array.isNullAt(i) && !test(array, i)) {
                    return false;
                }
            }
            return true;
        }
    }

    /** Only the exact strings exposed on read can match a lookup key. */
    @Nullable
    public static Check lookup(DataType type) {
        return create(type, true);
    }

    /** Validate whole composite keys after conversion, before dispatching to a file writer. */
    @Nullable
    public static Consumer<InternalRow> mapKeys(RowType rowType) {
        Check check = rowCheck(rowType, false);
        return check == null ? null : row -> check.test(row, 0);
    }

    @Nullable
    private static Check rowCheck(RowType rowType, boolean lookup) {
        Check[] checks = new Check[rowType.getFieldCount()];
        boolean required = false;
        for (int i = 0; i < checks.length; i++) {
            checks[i] = create(rowType.getTypeAt(i), lookup);
            required |= checks[i] != null;
        }
        if (!required) {
            return null;
        }
        return (row, ignored) -> {
            for (int i = 0; i < checks.length; i++) {
                if (checks[i] != null && !row.isNullAt(i) && !checks[i].test(row, i)) {
                    return false;
                }
            }
            return true;
        };
    }

    @Nullable
    private static Check create(DataType type, boolean lookup) {
        if (!DataTypeChecks.containsDecimal256(type)) {
            return null;
        }
        switch (type.getTypeRoot()) {
            case DECIMAL:
                DecimalType decimal = (DecimalType) type;
                return lookup
                        ? (data, pos) -> isCanonical(data.getString(pos).toString(), decimal)
                        : null;
            case ROW:
                RowType rowType = (RowType) type;
                Check fields = rowCheck(rowType, lookup);
                int count = rowType.getFieldCount();
                return fields == null
                        ? null
                        : (data, pos) -> fields.test(data.getRow(pos, count), 0);
            case ARRAY:
                Check element = create(DataTypeChecks.getNestedTypes(type).get(0), lookup);
                return element == null
                        ? null
                        : (data, pos) -> element.testArray(data.getArray(pos));
            case MULTISET:
            case MAP:
                List<DataType> types = DataTypeChecks.getNestedTypes(type);
                DataType key = types.get(0);
                Check keys = create(key, lookup);
                Check values = types.size() == 2 ? create(types.get(1), lookup) : null;
                // Scalar decimal keys are checked by StringDecimalArray.getDecimal.
                boolean composite =
                        !lookup
                                && key.is(DataTypeFamily.CONSTRUCTED)
                                && DataTypeChecks.containsDecimal256(key);
                if (!composite && keys == null && values == null) {
                    return null;
                }
                InternalArraySerializer serializer =
                        composite ? new InternalArraySerializer(key) : null;
                InternalArray.ElementGetter getter =
                        composite ? InternalArray.createElementGetter(key) : null;
                return (data, pos) -> {
                    InternalMap map = data.getMap(pos);
                    if (composite && map.size() > 1) {
                        validateKeys(serializer.toBinaryArray(map.keyArray()), getter, key);
                    }
                    return (keys == null || keys.testArray(map.keyArray()))
                            && (values == null || values.testArray(map.valueArray()));
                };
            default:
                return null;
        }
    }

    private static void validateKeys(
            BinaryArray converted, InternalArray.ElementGetter getter, DataType type) {
        Set<Object> seen = new HashSet<>();
        for (int i = 0; i < converted.size(); i++) {
            checkArgument(
                    seen.add(getter.getElementOrNull(converted, i)),
                    "Duplicate map key after conversion to %s.",
                    type);
        }
    }

    private static boolean isCanonical(String key, DecimalType type) {
        try {
            Decimal parsed = DecimalUtils.castFrom(key, type.getPrecision(), type.getScale());
            return parsed != null && key.equals(parsed.toString());
        } catch (NumberFormatException e) {
            return false;
        }
    }
}
