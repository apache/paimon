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

package org.apache.paimon.flink.lookup;

import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.flink.FlinkRowWrapper;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DecimalUtils;

import org.apache.flink.table.data.RowData;

import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Lookup keys must equal the exact string returned by the source, even when shuffled by bucket. */
public final class DecimalLookupKeyFilter implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Map<Integer, DataType> keys = new HashMap<>();

    public DecimalLookupKeyFilter(RowType type, List<String> joinKeys) {
        for (int i = 0; i < joinKeys.size(); i++) {
            DataType key = type.getField(joinKeys.get(i)).type();
            if (DataTypeChecks.containsDecimal256(key)) {
                keys.put(i, key);
            }
        }
    }

    public boolean canMatch(RowData row) {
        if (keys.isEmpty()) {
            return true;
        }
        FlinkRowWrapper wrapped = new FlinkRowWrapper(row);
        for (Map.Entry<Integer, DataType> entry : keys.entrySet()) {
            if (!canMatch(wrapped, entry.getKey(), entry.getValue())) {
                return false;
            }
        }
        return true;
    }

    private static boolean canMatch(DataGetters data, int pos, DataType type) {
        if (data.isNullAt(pos)) {
            return true;
        }
        if (DataTypeChecks.isDecimal256(type)) {
            DecimalType decimal = (DecimalType) type;
            String key = data.getString(pos).toString();
            try {
                Decimal parsed =
                        DecimalUtils.castFrom(key, decimal.getPrecision(), decimal.getScale());
                return parsed != null && key.equals(parsed.toString());
            } catch (NumberFormatException e) {
                return false;
            }
        }
        if (!DataTypeChecks.containsDecimal256(type)) {
            return true;
        }
        List<DataType> children = DataTypeChecks.getNestedTypes(type);
        switch (type.getTypeRoot()) {
            case ROW:
                DataGetters row = data.getRow(pos, children.size());
                for (int i = 0; i < children.size(); i++) {
                    if (!canMatch(row, i, children.get(i))) {
                        return false;
                    }
                }
                return true;
            case ARRAY:
                return canMatch(data.getArray(pos), children.get(0));
            case MULTISET:
            case MAP:
                InternalMap map = data.getMap(pos);
                return canMatch(map.keyArray(), children.get(0))
                        && (children.size() == 1 || canMatch(map.valueArray(), children.get(1)));
            default:
                return true;
        }
    }

    private static boolean canMatch(InternalArray array, DataType type) {
        for (int i = 0; i < array.size(); i++) {
            if (!canMatch(array, i, type)) {
                return false;
            }
        }
        return true;
    }
}
