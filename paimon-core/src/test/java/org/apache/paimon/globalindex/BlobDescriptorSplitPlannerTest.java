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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.stats.SimpleStats.EMPTY_STATS;
import static org.assertj.core.api.Assertions.assertThat;

class BlobDescriptorSplitPlannerTest {
    @Test
    void testOnlyUseIdleReaders() {
        DataSplit large = group(512);
        List<Split> inputs = Arrays.asList(large, large);
        assertThat(BlobDescriptorSplitPlanner.plan(inputs, 2)).isSameAs(inputs);
        assertThat(BlobDescriptorSplitPlanner.plan(inputs, 4)).hasSize(4);
        assertThat(BlobDescriptorSplitPlanner.plan(Collections.singletonList(large), 64))
                .hasSize(4);
        DataSplit small = group(255);
        assertThat(BlobDescriptorSplitPlanner.plan(Collections.singletonList(small), 8))
                .containsExactly(small);
    }

    @Test
    void testMoreInputsThanIdleReaders() {
        List<Split> inputs =
                Arrays.asList(group(512), group(512), group(512), group(512), group(512));
        List<Split> result = BlobDescriptorSplitPlanner.plan(inputs, 8);
        assertThat(result).hasSize(8);
        assertThat(result.subList(0, 6))
                .extracting(BlobDescriptorSplitPlannerTest::blobCount)
                .containsExactly(256, 256, 256, 256, 256, 256);
        assertThat(result.get(6)).isSameAs(inputs.get(3));
        assertThat(result.get(7)).isSameAs(inputs.get(4));
    }

    @Test
    void testAllocateByLoadAndIgnoreUnsupportedGroups() {
        DataSplit unsupported =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("bucket-0")
                        .withDataFiles(group(100).dataFiles())
                        .isStreaming(true)
                        .build();
        List<Split> result =
                BlobDescriptorSplitPlanner.plan(
                        Arrays.asList(group(5), unsupported, group(10)), 6, 1);
        assertThat(result).hasSize(6);
        assertThat(result.get(2)).isSameAs(unsupported);
        assertThat(result)
                .extracting(BlobDescriptorSplitPlannerTest::blobCount)
                .containsExactly(3, 2, 100, 4, 3, 3);
    }

    private static int blobCount(Split split) {
        return split instanceof IndexedSplit
                ? ((IndexedSplit) split).dataSplit().dataFiles().size() - 1
                : ((DataSplit) split).dataFiles().size() - 1;
    }

    private static DataSplit group(int count) {
        DataFileMeta[] files = new DataFileMeta[count + 1];
        files[0] = file("base.parquet", 0, count);
        for (int i = 1; i < files.length; i++) {
            files[i] = file(i + ".blob", i - 1, 1);
        }
        return split(files);
    }

    private static List<Split> plan(DataSplit input) {
        return BlobDescriptorSplitPlanner.plan(Collections.singletonList(input), 2, 1);
    }

    @Test
    void testRangesPreserveGapsAndPruneFiles() {
        DataFileMeta base = file("base.parquet", 100, 100);
        DataFileMeta a = file("a.blob", 110, 10);
        DataFileMeta b = file("b.blob", 140, 10);
        DataFileMeta c = file("c.blob", 170, 10);
        DataSplit input = split(base, c, a, b);
        List<Split> result = plan(input);
        assertThat(result).hasSize(2);
        IndexedSplit first = (IndexedSplit) result.get(0);
        IndexedSplit second = (IndexedSplit) result.get(1);
        assertThat(first.rowRanges()).containsExactly(new Range(100, 169));
        assertThat(second.rowRanges()).containsExactly(new Range(170, 199));
        assertThat(first.dataSplit().dataFiles()).containsExactly(base, a, b);
        assertThat(second.dataSplit().dataFiles()).containsExactly(base, c);
        assertThat(first.dataSplit().snapshotId()).isEqualTo(5);
        assertThat(first.dataSplit().partition()).isEqualTo(input.partition());
        assertThat(first.dataSplit().rawConvertible()).isFalse();
        assertThat(input.dataFiles()).containsExactly(base, c, a, b);
    }

    @Test
    void testEmptyDeletionVectorsAllowSplitting() {
        DataSplit input =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("bucket-0")
                        .withDataFiles(
                                Arrays.asList(
                                        file("base.parquet", 0, 20),
                                        file("a.blob", 0, 10),
                                        file("b.blob", 10, 10)))
                        .withDataDeletionFiles(Collections.nCopies(3, null))
                        .build();
        assertThat(plan(input)).hasSize(2);
    }

    @Test
    void testUnsupportedLayoutsKeepOriginalSplit() {
        DataFileMeta base = file("base.parquet", 100, 100);
        DataFileMeta a = file("a.blob", 110, 30);
        DataFileMeta overlapping = file("b.blob", 120, 30);
        DataFileMeta outside = file("outside.blob", 190, 20);
        for (DataSplit input :
                Arrays.asList(
                        split(base, a, overlapping), split(base, a, outside),
                        split(base, file("update.parquet", 100, 100), a), split(a, outside))) {
            assertThat(plan(input)).containsExactly(input);
        }
        DataSplit input = split(base, a);
        assertThat(plan(input)).containsExactly(input);
        DataSplit streaming =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("bucket-0")
                        .withDataFiles(Arrays.asList(base, a, outside))
                        .isStreaming(true)
                        .build();
        assertThat(plan(streaming)).containsExactly(streaming);
        DataSplit withDv =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("bucket-0")
                        .withDataFiles(Arrays.asList(base, a, file("c.blob", 150, 10)))
                        .withDataDeletionFiles(
                                Arrays.asList(
                                        new org.apache.paimon.table.source.DeletionFile(
                                                "dv", 0, 10, 1L),
                                        null,
                                        null))
                        .build();
        assertThat(plan(withDv)).containsExactly(withDv);
    }

    private static DataSplit split(DataFileMeta... files) {
        return DataSplit.builder()
                .withSnapshot(5)
                .withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(0)
                .withBucketPath("bucket-0")
                .withDataFiles(Arrays.asList(files))
                .build();
    }

    private static DataFileMeta file(String name, long first, long count) {
        return DataFileMeta.forAppend(
                name,
                1024L,
                count,
                EMPTY_STATS,
                0L,
                first + count - 1,
                1L,
                Collections.emptyList(),
                null,
                null,
                null,
                null,
                first,
                null);
    }
}
