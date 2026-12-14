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

package org.apache.paimon.data.shredding;

import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.types.InternalRowToSizeVisitor;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

/** Reserves the first dictionary IDs for the file's dedicated keys, in column order. */
final class DedicatedMapSharedShreddingColumnAllocator extends MapSharedShreddingColumnAllocator {

    private final int dedicatedCount;

    DedicatedMapSharedShreddingColumnAllocator(
            int numColumns, MapSharedShreddingFieldDict dict, List<String> keys) {
        super(numColumns);
        keys.forEach(dict::getOrAssign);
        dedicatedCount = keys.size();
    }

    @Override
    public RowAllocation allocateRow(List<Integer> fieldIds) {
        int[] mapping = emptyColumnMapping();
        List<Integer> overflow = new ArrayList<>();
        for (int id : fieldIds) {
            if (id < dedicatedCount) {
                mapping[id] = id;
            } else {
                overflow.add(id);
            }
        }
        RowAllocation allocation = new RowAllocation(mapping, overflow);
        commitRow(allocation, fieldIds);
        return allocation;
    }

    static List<String> selectKeys(
            RowType type,
            String field,
            List<String> required,
            int maxColumns,
            List<InternalRow> rows) {
        if (rows.isEmpty() || required.size() == maxColumns) {
            return required;
        }
        int index = type.getFieldIndex(field);
        MapType mapType = (MapType) type.getTypeAt(index);
        BiFunction<DataGetters, Integer, Integer> size =
                mapType.getValueType().accept(new InternalRowToSizeVisitor());
        // Stable sorting preserves first occurrence for keys with the same total value size.
        Map<String, Long> sizes = new LinkedHashMap<>();
        for (InternalRow row : rows) {
            if (row.isNullAt(index)) {
                continue;
            }
            InternalMap map = row.getMap(index);
            InternalArray keys = map.keyArray();
            InternalArray values = map.valueArray();
            for (int i = 0; i < map.size(); i++) {
                sizes.merge(keys.getString(i).toString(), (long) size.apply(values, i), Long::sum);
            }
        }
        required.forEach(sizes::remove);
        List<String> selected = new ArrayList<>(required);
        sizes.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(maxColumns - required.size())
                .map(Map.Entry::getKey)
                .forEach(selected::add);
        return selected;
    }
}
