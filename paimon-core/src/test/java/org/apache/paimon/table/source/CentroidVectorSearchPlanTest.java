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

package org.apache.paimon.table.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for {@link CentroidVectorSearchPlan}. */
class CentroidVectorSearchPlanTest {

    @ParameterizedTest
    @ValueSource(longs = {8, 9})
    void rejectsOverlappingRanges(long end) {
        // Row 8 could otherwise be the best hit in both splits and occupy both top-2 slots.
        assertThatThrownBy(() -> plan(split(8, 17), split(0, end)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-overlapping")
                .hasMessageContaining("[0, " + end + "] and [8, 17]");
    }

    @Test
    void acceptsAdjacentRangesInReverseOrder() {
        assertThat(plan(split(9, 17), split(0, 8)).rangeCount()).isEqualTo(2);
    }

    private static CentroidVectorSearchPlan plan(VectorSearchSplit... splits) {
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.rowType()).thenReturn(RowType.of(DataTypes.ARRAY(DataTypes.FLOAT())));
        when(table.coreOptions()).thenReturn(CoreOptions.fromMap(Collections.emptyMap()));
        VectorScan.Plan scan = mock(VectorScan.Plan.class);
        Snapshot snapshot = mock(Snapshot.class);
        when(scan.snapshot()).thenReturn(snapshot);
        when(scan.splits()).thenReturn(Arrays.asList(splits));
        return CentroidVectorSearchPlan.create(
                table, "f0", 2, Collections.singletonMap("centroid.nprobe", "1"), scan);
    }

    private static IndexVectorSearchSplit split(long from, long to) {
        long rows = to - from + 1;
        ResultEntry shard =
                CentroidIndexMeta.shard(new ResultEntry("shard-" + from, rows, null), 0, 0, rows);
        IndexFileMeta file =
                new IndexFileMeta(
                        "ivf-flat",
                        shard.filePath(),
                        100,
                        rows,
                        new GlobalIndexMeta(from, to, 0, null, shard.meta()),
                        null);
        return new IndexVectorSearchSplit(
                from, to, Collections.singletonList(file), Collections.emptyList());
    }
}
