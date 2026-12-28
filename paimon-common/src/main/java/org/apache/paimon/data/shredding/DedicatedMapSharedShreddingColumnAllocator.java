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

import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Reserves the first dictionary IDs for the file's dedicated keys, in column order. */
final class DedicatedMapSharedShreddingColumnAllocator extends MapSharedShreddingColumnAllocator {

    DedicatedMapSharedShreddingColumnAllocator(
            int numColumns, MapSharedShreddingFieldDict dict, List<String> keys) {
        super(numColumns);
        checkArgument(
                !keys.isEmpty() && keys.size() == numColumns,
                "Dedicated placement requires one column per required key.");
        keys.forEach(dict::getOrAssign);
    }

    @Override
    public RowAllocation allocateRow(List<Integer> fieldIds) {
        int[] mapping = emptyColumnMapping();
        List<Integer> overflow = new ArrayList<>();
        for (int id : fieldIds) {
            if (id < numColumns) {
                mapping[id] = id;
            } else {
                overflow.add(id);
            }
        }
        RowAllocation allocation = new RowAllocation(mapping, overflow);
        commitRow(allocation, fieldIds);
        return allocation;
    }
}
