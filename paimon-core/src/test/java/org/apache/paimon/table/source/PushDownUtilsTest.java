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

import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileTestUtils;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.stats.SimpleStatsEvolutions;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;

import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link PushDownUtils}. */
public class PushDownUtilsTest {

    @Test
    public void testNonDataSplitReturnsFalse() {
        Split nonDataSplit =
                new Split() {
                    @Override
                    public long rowCount() {
                        return 0;
                    }

                    @Override
                    public OptionalLong mergedRowCount() {
                        return OptionalLong.empty();
                    }
                };
        assertThat(PushDownUtils.tightBoundsAvailable(nonDataSplit)).isFalse();
    }

    @Test
    public void testEmptySplitReturnsTrue() {
        DataSplit split = newSplit(Collections.emptyList(), null);
        assertThat(PushDownUtils.tightBoundsAvailable(split)).isTrue();
    }

    @Test
    public void testAllFilesTightReturnsTrue() {
        List<DataFileMeta> files =
                Arrays.asList(
                        DataFileTestUtils.newFile(),
                        DataFileTestUtils.newFile(),
                        DataFileTestUtils.newFile());
        DataSplit split = newSplit(files, null);
        assertThat(PushDownUtils.tightBoundsAvailable(split)).isTrue();
    }

    @Test
    public void testAnyFileWithPopulatedDvReturnsFalse() {
        List<DataFileMeta> files =
                Arrays.asList(
                        DataFileTestUtils.newFile(),
                        DataFileTestUtils.newFile(),
                        DataFileTestUtils.newFile());
        List<DeletionFile> dvs =
                Arrays.asList(
                        new DeletionFile("dv-0", 0L, 0L, 0L),
                        new DeletionFile("dv-1", 0L, 16L, 5L),
                        new DeletionFile("dv-2", 0L, 0L, 0L));
        DataSplit split = newSplit(files, dvs);
        assertThat(PushDownUtils.tightBoundsAvailable(split)).isFalse();
    }

    @Test
    public void testFileWithDeleteRowCountReturnsFalse() {
        List<DataFileMeta> files =
                Arrays.asList(
                        DataFileTestUtils.newFile("f0", 0, 0, 9, 10L, 5L),
                        DataFileTestUtils.newFile(),
                        DataFileTestUtils.newFile());
        List<DeletionFile> dvs =
                Arrays.asList(
                        new DeletionFile("dv-0", 0L, 0L, 0L),
                        new DeletionFile("dv-1", 0L, 0L, 0L),
                        new DeletionFile("dv-2", 0L, 0L, 0L));
        DataSplit split = newSplit(files, dvs);
        assertThat(PushDownUtils.tightBoundsAvailable(split)).isFalse();
    }

    @Test
    public void testNonNullCount() {
        // a and b of the current schema; the file of schema 0 was written before b was added
        assertThat(nonNullCount("a", file(10, 1, null, null, 2L, 3L))).hasValue(8);
        assertThat(nonNullCount("b", file(10, 1, null, null, 2L, 3L), file(5, 0, null, null, 1L)))
                .hasValue(7);
        assertThat(nonNullCount("b", file(10, 1, singletonList("b"), null, 4L))).hasValue(6);

        // no null count of the column
        assertThat(nonNullCount("a", file(10, 1, singletonList("b"), null, 4L))).isEmpty();
        assertThat(nonNullCount("a", file(10, 1, null, null, null, 3L))).isEmpty();
        // a null count that cannot be one
        assertThat(nonNullCount("a", file(10, 1, null, null, 11L, 3L))).isEmpty();
        assertThat(nonNullCount("a", file(10, 1, null, null, -1L, 3L))).isEmpty();
        // fewer null counts than fields, with nothing telling which fields they are of
        assertThat(nonNullCount("a", file(10, 1, null, null, 2L))).isEmpty();
        // a file that holds only a part of the columns
        assertThat(nonNullCount("a", file(10, 1, null, singletonList("a"), 2L, 3L))).isEmpty();
        // a file of the old schema without statistics: unknown for a, only nulls for b
        assertThat(nonNullCount("a", file(5, 0, Collections.emptyList(), null))).isEmpty();
        assertThat(nonNullCount("b", file(5, 0, Collections.emptyList(), null))).hasValue(0);

        DataSplit split = newSplit(singletonList(file(10, 1, null, null, 2L, 3L)), null, true);
        assertThat(PushDownUtils.nonNullCount(split, "a", ROW_TYPE, evolutions())).hasValue(8);
        // rows of the files are yet to be merged
        assertThat(
                        PushDownUtils.nonNullCount(
                                newSplit(split.dataFiles(), null, false),
                                "a",
                                ROW_TYPE,
                                evolutions()))
                .isEmpty();
        // rows of the file are deleted
        assertThat(
                        PushDownUtils.nonNullCount(
                                newSplit(
                                        split.dataFiles(),
                                        singletonList(new DeletionFile("dv", 0L, 16L, 5L)),
                                        true),
                                "a",
                                ROW_TYPE,
                                evolutions()))
                .isEmpty();
        // the schema id of the file may count in another branch
        assertThat(
                        PushDownUtils.nonNullCount(
                                FallbackReadFileStoreTable.toFallbackSplit(split, false),
                                "a",
                                ROW_TYPE,
                                evolutions()))
                .isEmpty();
        assertThat(
                        PushDownUtils.minmaxAvailable(
                                FallbackReadFileStoreTable.toFallbackSplit(split, false),
                                Collections.singleton("a")))
                .isFalse();
        assertThat(PushDownUtils.minmaxAvailable(split, Collections.singleton("a"))).isTrue();
    }

    private static final RowType ROW_TYPE =
            RowType.of(
                    new DataField(0, "a", DataTypes.INT()), new DataField(1, "b", DataTypes.INT()));

    private static SimpleStatsEvolutions evolutions() {
        return new SimpleStatsEvolutions(
                schemaId ->
                        schemaId == 0 ? ROW_TYPE.getFields().subList(0, 1) : ROW_TYPE.getFields(),
                1);
    }

    private static OptionalLong nonNullCount(String column, DataFileMeta... files) {
        return PushDownUtils.nonNullCount(
                newSplit(Arrays.asList(files), null, true), column, ROW_TYPE, evolutions());
    }

    private static DataFileMeta file(
            long rowCount,
            long schemaId,
            List<String> valueStatsCols,
            List<String> writeCols,
            Long... nullCounts) {
        return DataFileMeta.forAppend(
                "f",
                100,
                rowCount,
                new SimpleStats(
                        BinaryRow.EMPTY_ROW,
                        BinaryRow.EMPTY_ROW,
                        BinaryArray.fromLongArray(nullCounts)),
                0,
                0,
                schemaId,
                Collections.emptyList(),
                null,
                null,
                valueStatsCols,
                null,
                null,
                writeCols);
    }

    private static DataSplit newSplit(List<DataFileMeta> files, List<DeletionFile> deletionFiles) {
        return newSplit(files, deletionFiles, false);
    }

    private static DataSplit newSplit(
            List<DataFileMeta> files, List<DeletionFile> deletionFiles, boolean rawConvertible) {
        DataSplit.Builder builder =
                DataSplit.builder()
                        .withSnapshot(1L)
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("dummy")
                        .rawConvertible(rawConvertible)
                        .withDataFiles(files);
        if (deletionFiles != null) {
            builder.withDataDeletionFiles(deletionFiles);
        }
        return builder.build();
    }
}
