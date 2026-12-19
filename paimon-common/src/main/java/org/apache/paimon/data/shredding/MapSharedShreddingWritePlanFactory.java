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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.MapSharedShreddingColumnPlacementPolicy;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.shredding.ShreddingWritePlanFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.RowType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Creates per-file shared-shredding MAP write plans. */
public class MapSharedShreddingWritePlanFactory implements ShreddingWritePlanFactory {

    private final RowType logicalRowType;
    private final Map<String, Integer> fieldToMaxColumns;
    private final Map<String, MapSharedShreddingColumnPlacementPolicy> fieldToColumnPlacementPolicy;
    private final MapSharedShreddingContext context;
    private final Map<String, List<String>> requiredKeys = new LinkedHashMap<>();
    private final int inferRows;
    private final long inferMemory;

    public MapSharedShreddingWritePlanFactory(RowType logicalRowType, Options options) {
        this.logicalRowType = logicalRowType;
        CoreOptions coreOptions = new CoreOptions(options);
        List<String> shreddingFields =
                MapSharedShreddingUtils.detectShreddingColumns(logicalRowType, coreOptions);
        this.fieldToMaxColumns =
                MapSharedShreddingUtils.buildColumnToNumColumns(shreddingFields, coreOptions);
        this.fieldToColumnPlacementPolicy = new LinkedHashMap<>();
        boolean sample = false;
        for (String field : shreddingFields) {
            MapSharedShreddingColumnPlacementPolicy policy =
                    coreOptions.mapSharedShreddingColumnPlacementPolicy(field);
            fieldToColumnPlacementPolicy.put(field, policy);
            if (policy == MapSharedShreddingColumnPlacementPolicy.DEDICATED) {
                List<String> keys = coreOptions.mapSharedShreddingRequiredKeys(field);
                requiredKeys.put(field, keys);
                sample |= keys.size() < fieldToMaxColumns.get(field);
            }
        }
        inferRows = sample ? options.get(CoreOptions.MAP_SHARED_SHREDDING_INFER_ROWS) : 0;
        inferMemory = options.get(CoreOptions.MAP_SHARED_SHREDDING_INFER_MEMORY).getBytes();
        this.context = new MapSharedShreddingContext(fieldToMaxColumns);
    }

    @Override
    public RowType logicalRowType() {
        return logicalRowType;
    }

    @Override
    public boolean shouldCreateWritePlan() {
        return !fieldToMaxColumns.isEmpty();
    }

    @Override
    public boolean shouldInferWritePlan() {
        return inferRows > 0;
    }

    @Override
    public int inferBufferRowCount() {
        return inferRows;
    }

    @Override
    public long inferBufferBytes() {
        return inferMemory;
    }

    @Override
    public ShreddingWritePlan createWritePlan(List<InternalRow> sampleRows) {
        checkArgument(shouldCreateWritePlan(), "MAP shared-shredding write plan is not active.");
        Map<String, Integer> widths = context.computeNextK();
        Map<String, List<String>> dedicatedKeys = new LinkedHashMap<>();
        requiredKeys.forEach(
                (field, required) -> {
                    List<String> keys =
                            DedicatedMapSharedShreddingColumnAllocator.selectKeys(
                                    logicalRowType,
                                    field,
                                    required,
                                    fieldToMaxColumns.get(field),
                                    sampleRows);
                    dedicatedKeys.put(field, keys);
                    // Dedicated widths depend on the selected keys, not previous files' row widths.
                    // Keep a valid physical column even if the sample contained only empty maps.
                    widths.put(field, Math.max(1, keys.size()));
                });
        return new MapSharedShreddingWritePlan(
                logicalRowType, widths, fieldToColumnPlacementPolicy, dedicatedKeys);
    }

    @Override
    public void onFileCompleted(ShreddingWritePlan writePlan) {
        checkArgument(
                writePlan instanceof MapSharedShreddingWritePlan,
                "Unexpected MAP shared-shredding write plan: %s",
                writePlan.getClass().getName());
        ((MapSharedShreddingWritePlan) writePlan)
                .fileMaxRowWidths()
                .forEach(context::reportFileStats);
    }
}
