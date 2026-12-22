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

import org.apache.paimon.data.Decimal;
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

    private final Map<Integer, DecimalType> decimals = new HashMap<>();

    public DecimalLookupKeyFilter(RowType type, List<String> joinKeys) {
        for (int i = 0; i < joinKeys.size(); i++) {
            DataType field = type.getField(joinKeys.get(i)).type();
            if (DataTypeChecks.isDecimal256(field)) {
                decimals.put(i, (DecimalType) field);
            }
        }
    }

    public boolean canMatch(RowData row) {
        for (Map.Entry<Integer, DecimalType> entry : decimals.entrySet()) {
            int pos = entry.getKey();
            if (row.isNullAt(pos)) {
                continue;
            }
            DecimalType type = entry.getValue();
            String key = row.getString(pos).toString();
            try {
                Decimal parsed = DecimalUtils.castFrom(key, type.getPrecision(), type.getScale());
                if (parsed == null || !key.equals(parsed.toString())) {
                    return false;
                }
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return true;
    }
}
