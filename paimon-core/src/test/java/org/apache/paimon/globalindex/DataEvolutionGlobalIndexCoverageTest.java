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

package org.apache.paimon.globalindex;

import org.apache.paimon.CoreOptions.GlobalIndexSearchMode;
import org.apache.paimon.Snapshot;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for {@link DataEvolutionGlobalIndexCoverage}. */
public class DataEvolutionGlobalIndexCoverageTest {

    @Test
    public void testExcludeSortedEdgeCases() {
        assertThat(
                        DataEvolutionGlobalIndexCoverage.excludeSorted(
                                Collections.emptyList(),
                                Collections.singletonList(new Range(0, 10))))
                .isEmpty();

        List<Range> data = Arrays.asList(new Range(0, 10), new Range(20, 30), new Range(40, 50));
        assertThat(DataEvolutionGlobalIndexCoverage.excludeSorted(data, Collections.emptyList()))
                .isEqualTo(data);

        // Excluded range spans across multiple data ranges and hits Long.MAX_VALUE.
        List<Range> excluded =
                Arrays.asList(
                        new Range(3, 5),
                        new Range(8, 25),
                        new Range(30, 30),
                        new Range(45, Long.MAX_VALUE));
        assertThat(
                        DataEvolutionGlobalIndexCoverage.excludeSorted(
                                Arrays.asList(
                                        new Range(0, 10),
                                        new Range(20, 30),
                                        new Range(40, Long.MAX_VALUE)),
                                excluded))
                .containsExactly(
                        new Range(0, 2), new Range(6, 7), new Range(26, 29), new Range(40, 44));

        // Full coverage yields empty list.
        assertThat(
                        DataEvolutionGlobalIndexCoverage.excludeSorted(
                                data, Collections.singletonList(new Range(0, 100))))
                .isEmpty();
    }

    @Test
    public void testPreMergedCoverageAndSearchModes() {
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.nextRowId()).thenReturn(100L);
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);

        IndexFileMeta f1a = indexFile(1, 0, 19);
        IndexFileMeta f1b = indexFile(1, 20, 49);
        IndexFileMeta f1c = indexFile(1, 10, 30);
        IndexFileMeta f2a = indexFile(2, 15, 39);
        when(schema.supportsColumnFilter(f1a)).thenReturn(true);
        when(schema.supportsColumnFilter(f1b)).thenReturn(true);
        when(schema.supportsColumnFilter(f1c)).thenReturn(true);
        when(schema.supportsColumnFilter(f2a)).thenReturn(true);
        List<IndexFileMeta> files = Arrays.asList(f1b, f1a, f1c, f2a);

        DataEvolutionGlobalIndexCoverage detail =
                new DataEvolutionGlobalIndexCoverage(
                        null, snapshot, null, files, GlobalIndexSearchMode.DETAIL, schema);
        List<Range> planned = Arrays.asList(new Range(0, 59), new Range(70, 99));
        // Field 1 covers [0, 49]; Field 2 covers [15, 39]. Intersection is [15, 39].
        assertThat(detail.unindexedRanges(Arrays.asList(1, 2), planned))
                .containsExactly(new Range(0, 14), new Range(40, 59), new Range(70, 99));
        assertThat(
                        detail.unindexedRanges(
                                Collections.singletonList(1),
                                Collections.singletonList(new Range(0, 99))))
                .containsExactly(new Range(50, 99));

        DataEvolutionGlobalIndexCoverage fast =
                new DataEvolutionGlobalIndexCoverage(
                        null, snapshot, null, files, GlobalIndexSearchMode.FAST, schema);
        assertThat(fast.unindexedRanges(Arrays.asList(1, 2), planned)).isEmpty();
    }

    @Test
    public void testExcludeSortedMatchesNaiveAndBenchmark() {
        int count = 2_000;
        List<Range> dataRanges = new ArrayList<>(count);
        List<Range> excludedRanges = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long start = i * 100L;
            dataRanges.add(new Range(start, start + 80));
            excludedRanges.add(new Range(start + 10, start + 30));
        }

        assertThat(DataEvolutionGlobalIndexCoverage.excludeSorted(dataRanges, excludedRanges))
                .isEqualTo(naiveExclude(dataRanges, excludedRanges));
    }

    private static List<Range> naiveExclude(List<Range> dataRanges, List<Range> excludedRanges) {
        List<Range> result = new ArrayList<>();
        for (Range dataRange : Range.sortAndMergeOverlap(dataRanges, true)) {
            result.addAll(dataRange.exclude(excludedRanges));
        }
        return Range.sortAndMergeOverlap(result, true);
    }

    private static IndexFileMeta indexFile(int fieldId, long from, long to) {
        IndexFileMeta meta = mock(IndexFileMeta.class);
        GlobalIndexMeta global = new GlobalIndexMeta(from, to, fieldId, null, new byte[0]);
        when(meta.globalIndexMeta()).thenReturn(global);
        return meta;
    }
}
