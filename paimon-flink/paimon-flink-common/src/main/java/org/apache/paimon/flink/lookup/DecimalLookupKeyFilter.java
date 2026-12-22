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

import org.apache.paimon.data.DecimalKeyChecks;
import org.apache.paimon.flink.FlinkRowWrapper;
import org.apache.paimon.types.RowType;

import org.apache.flink.table.data.RowData;

import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Lookup keys must equal the exact string returned by the source, even when shuffled by bucket. */
public final class DecimalLookupKeyFilter implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Map<Integer, DecimalKeyChecks.Check> checks = new HashMap<>();

    public DecimalLookupKeyFilter(RowType type, List<String> joinKeys) {
        for (int i = 0; i < joinKeys.size(); i++) {
            DecimalKeyChecks.Check check =
                    DecimalKeyChecks.lookup(type.getField(joinKeys.get(i)).type());
            if (check != null) {
                checks.put(i, check);
            }
        }
    }

    public boolean canMatch(RowData row) {
        if (checks.isEmpty()) {
            return true;
        }
        FlinkRowWrapper wrapped = new FlinkRowWrapper(row);
        for (Map.Entry<Integer, DecimalKeyChecks.Check> entry : checks.entrySet()) {
            int pos = entry.getKey();
            if (!row.isNullAt(pos) && !entry.getValue().test(wrapped, pos)) {
                return false;
            }
        }
        return true;
    }
}
