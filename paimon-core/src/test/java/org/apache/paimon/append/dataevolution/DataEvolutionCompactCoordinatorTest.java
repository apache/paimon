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

package org.apache.paimon.append.dataevolution;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.io.ProjectedDataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.ManifestsReader;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.stats.StatsTestUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongFunction;
import java.util.stream.Collectors;

import static org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator.largeFileThreshold;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link DataEvolutionCompactCoordinator.CompactPlanner}. */
public class DataEvolutionCompactCoordinatorTest {

    @Test
    public void testIncrementalSelectionKeepsAContinuousNewestPrefix() {
        DataFileMeta base = createDataFileMeta("base.parquet", 0, 10, 1, 10000);
        DataFileMeta old = createDataFileMeta("old.parquet", 0, 10, 2, 1000);
        DataFileMeta middle = createDataFileMeta("middle.parquet", 0, 10, 3, 10);
        DataFileMeta latest = createDataFileMeta("latest.parquet", 0, 10, 4, 10);
        List<DataFileMeta> files = Arrays.asList(middle, base, latest, old);
        assertThat(DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(files, 3, 1))
                .containsExactly(latest, middle);
        // A lower file-count limit must include the intervening large version, not skip it.
        assertThat(DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(files, 2, 1))
                .containsExactly(latest, middle, old);
    }

    @Test
    public void testIncrementalSelectionPreservesSameVersionFilesAndRatioBoundary() {
        DataFileMeta base = createDataFileMeta("base.parquet", 0, 10, 1, 10000);
        DataFileMeta sameVersion = createDataFileMeta("same.parquet", 0, 10, 2, 1000);
        DataFileMeta small = createDataFileMeta("small.parquet", 0, 10, 2, 1);
        DataFileMeta latest = createDataFileMeta("latest.parquet", 0, 10, 3, 100);
        assertThat(
                        DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(
                                Arrays.asList(base, sameVersion, small, latest), 3, 0))
                .containsExactly(latest, sameVersion, small);
        DataFileMeta boundary = createDataFileMeta("boundary.parquet", 0, 10, 2, 101);
        assertThat(
                        DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(
                                Arrays.asList(base, boundary, latest), 3, 1))
                .containsExactly(latest, boundary);
        assertThat(
                        DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(
                                Arrays.asList(base, boundary, latest), 3, 0))
                .isEmpty();
    }

    @Test
    public void testIncrementalSelectionSkipsSingleOutputsAndAvoidsSizeOverflow() {
        DataFileMeta base = createDataFileMeta("base.parquet", 0, 10, 1, Long.MAX_VALUE);
        DataFileMeta latest = createDataFileMeta("latest.parquet", 0, 10, 2, 10);
        assertThat(
                        DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(
                                Arrays.asList(base, latest), 2, 1))
                .isEmpty();
        assertThat(
                        DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(
                                Arrays.asList(base, latest), 3, 1))
                .isEmpty();
        DataFileMeta middle = createDataFileMeta("middle.parquet", 0, 10, 2, Long.MAX_VALUE);
        latest = createDataFileMeta("latest.parquet", 0, 10, 3, Long.MAX_VALUE);
        assertThat(
                        DataEvolutionIncrementalCompactPlanner.pickIncrementalFiles(
                                Arrays.asList(base, middle, latest), 3, 1))
                .containsExactly(latest, middle, base);
    }

    @Test
    public void testPartialNormalTaskRejectsAdjacentNormalRanges() {
        assertThatThrownBy(
                        () ->
                                new DataEvolutionNormalCompactTask(
                                        BinaryRow.EMPTY_ROW,
                                        Arrays.asList(
                                                createDataFileMeta("a.parquet", 0, 10, 1, 100),
                                                createDataFileMeta("b.parquet", 10, 10, 2, 100)),
                                        Collections.emptyList(),
                                        true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("identical row-ID ranges");
    }

    @Test
    public void testRejectsRewriteRowIdsOption() {
        FileStoreTable table = mock(FileStoreTable.class);
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_COMPACTION_REWRITE_ROW_IDS, true);
        when(table.coreOptions()).thenReturn(new CoreOptions(options));

        assertThatThrownBy(
                        () ->
                                new DataEvolutionCompactCoordinator(
                                        table, false, false, mock(Snapshot.class)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.DATA_EVOLUTION_COMPACTION_REWRITE_ROW_IDS.key())
                .hasMessageContaining("materialize_deletion_vectors");
    }

    @Test
    public void testLargeFileRatioOptions() {
        assertThat(new CoreOptions(new Options()).dataEvolutionCompactionLargeFileRatio())
                .isEqualTo(2.0d);
        for (double ratio : new double[] {1.0d, 1.15d, Double.MAX_VALUE}) {
            Options options = new Options();
            options.set(CoreOptions.DATA_EVOLUTION_COMPACTION_LARGE_FILE_RATIO, ratio);
            assertThat(new CoreOptions(options).dataEvolutionCompactionLargeFileRatio())
                    .isEqualTo(ratio);
        }
    }

    @ParameterizedTest
    @ValueSource(
            doubles = {
                0.0d,
                0.99d,
                -1.0d,
                Double.NaN,
                Double.NEGATIVE_INFINITY,
                Double.POSITIVE_INFINITY
            })
    public void testRejectsInvalidLargeFileRatio(double ratio) {
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_COMPACTION_LARGE_FILE_RATIO, ratio);
        assertThatThrownBy(() -> new CoreOptions(options).dataEvolutionCompactionLargeFileRatio())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.DATA_EVOLUTION_COMPACTION_LARGE_FILE_RATIO.key());
    }

    @Test
    public void testLargeFileThresholdPreservesByteBoundaries() {
        // Direct double multiplication rounds 100 * 1.15 below 115.
        assertThat(largeFileThreshold(100L, 1.15d)).isEqualTo(115L);
        assertThat(largeFileThreshold(3L, 1.5d)).isEqualTo(4L);
        assertThat(largeFileThreshold((1L << 53) + 1, 1.0d)).isEqualTo((1L << 53) + 1);
        assertThat(largeFileThreshold(Long.MAX_VALUE / 2, 2.0d)).isEqualTo(Long.MAX_VALUE - 1);
        assertThat(largeFileThreshold(Long.MAX_VALUE / 2 + 1, 2.0d)).isEqualTo(Long.MAX_VALUE);
        assertThat(largeFileThreshold(Long.MAX_VALUE, 1.0d)).isEqualTo(Long.MAX_VALUE);
        assertThat(largeFileThreshold(100L, Double.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);
    }

    @ParameterizedTest
    @CsvSource({"1.0,100", "1.15,115", "1.5,150", "3.0,300"})
    public void testCustomLargeFileRatioUsesIndividualPhysicalFileSize(
            double ratio, long threshold) {
        long versionSize = threshold * 3 / 4;
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("below.parquet", 0L, 10L, 0, threshold - 1),
                        makeEntryWithSize("boundary.parquet", 10L, 10L, 0, threshold),
                        makeEntryWithSize("base.parquet", 20L, 10L, 0, 10L),
                        makeEntryWithSize("large-update.parquet", 20L, 10L, 1, threshold + 1),
                        makeEntryWithSize("version1.parquet", 30L, 10L, 0, versionSize),
                        makeEntryWithSize("version2.parquet", 30L, 10L, 1, versionSize),
                        makeEntryWithSize("large.parquet", 40L, 10L, 0, threshold + 1),
                        makeBlobEntry("large.blob", 0L, 10L, 1000L),
                        makeVectorStoreEntry("large.vector.lance", 10L, 10L, 1000L));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        largeFileThreshold(100L, ratio),
                        100L,
                        100L,
                        1000L,
                        10L,
                        schemaId -> null,
                        null,
                        100L,
                        null,
                        null);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(3);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(2).file(), entries.get(3).file());
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(entries.get(4).file(), entries.get(5).file());
        assertThat(tasks.get(2).compactBefore()).containsExactly(entries.get(6).file());
    }

    @Test
    public void testCompactPlannerSingleFile() {
        // Single file should not produce compaction tasks
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                planner(false, false, 128 * 1024 * 1024, 4 * 1024 * 1024, 2);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({
        "false,false,false",
        "false,false,true",
        "false,true,false",
        "false,true,true",
        "true,false,false",
        "true,false,true",
        "true,true,false",
        "true,true,true"
    })
    public void testCompactPlannerSizeTriggerBelowMinimumFileCount(
            boolean incremental, boolean columnUpdates, boolean splitLargeFiles) {
        long fileSize = columnUpdates ? 300L : 225L;
        List<ManifestEntry> entries =
                new ArrayList<>(
                        Arrays.asList(
                                makeEntryWithSize("first.parquet", 0L, 10L, 0, fileSize),
                                makeEntryWithSize(
                                        "second.parquet",
                                        columnUpdates ? 0L : 10L,
                                        10L,
                                        1,
                                        fileSize)));
        if (columnUpdates) {
            // Merging versions is useful even when a retained BLOB forbids splitting the range.
            entries.add(makeBlobEntry("whole.blob", 0L, 10L, 1000L));
        }
        DataEvolutionIncrementalCompactPlanner incrementalPlanner =
                incremental
                        ? new DataEvolutionIncrementalCompactPlanner(
                                new CoreOptions(new Options()),
                                file -> Collections.singleton(0),
                                file -> true,
                                files -> true)
                        : null;
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        splitLargeFiles,
                        Long.MAX_VALUE,
                        512L,
                        512L,
                        300L,
                        5L,
                        schemaId -> null,
                        null,
                        512L,
                        null,
                        incrementalPlanner);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0)).isInstanceOf(DataEvolutionNormalCompactTask.class);
        assertThat(tasks.get(0).compactBefore())
                .containsExactlyInAnyOrder(entries.get(0).file(), entries.get(1).file());
        assertThat(((DataEvolutionNormalCompactTask) tasks.get(0)).partialRewrite()).isFalse();
        if (splitLargeFiles) {
            assertThat(((DataEvolutionNormalCompactTask) tasks.get(0)).planOutputRanges(512L))
                    .containsExactly(new Range(0, columnUpdates ? 9 : 19));
        }
    }

    @Test
    public void testSizeTriggerConsolidatesVersionsWithAdjacentRange() {
        ManifestEntry base = makeEntryWithSize("base.parquet", 0L, 2L, 0, 55L);
        ManifestEntry update = makeEntryWithSize("update.parquet", 0L, 2L, 1, 30L);
        ManifestEntry adjacent = makeEntryWithSize("adjacent.parquet", 2L, 1L, 0, 90L);
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        200L,
                        100L,
                        100L,
                        1L,
                        5L,
                        schemaId -> null,
                        null,
                        100L,
                        null,
                        null);

        List<DataEvolutionCompactTask> tasks =
                planner.compactPlan(Arrays.asList(base, update, adjacent));

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0)).isInstanceOf(DataEvolutionNormalCompactTask.class);
        DataEvolutionNormalCompactTask task = (DataEvolutionNormalCompactTask) tasks.get(0);
        // Consolidating the column versions is useful even when the file count stays the same.
        assertThat(task.compactBefore())
                .containsExactlyInAnyOrder(base.file(), update.file(), adjacent.file());
        assertThat(task.partialRewrite()).isFalse();
    }

    @ParameterizedTest
    @CsvSource({
        // blobTargetFileSize, largeFileRatio, mergeBlobsAcrossRanges, expectNormal
        "100,2.0,true,true",
        "10,2.0,false,true",
        "100,1.0,false,false"
    })
    public void testSizeTriggerUsesFinalDedicatedOutputRanges(
            long blobTargetFileSize,
            double largeFileRatio,
            boolean mergeBlobsAcrossRanges,
            boolean expectNormal) {
        RowType rowType = rowType(new DataField(1, "blob", DataTypes.BLOB()));
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("first.avro", 0L, 1L, 0, 228L),
                        makeEntryWithSize("second.avro", 1L, 1L, 0, 228L),
                        makeBlobEntry("first-old.blob", 0L, 1L, 6L, "blob"),
                        makeBlobEntry("first-new.blob", 0L, 1L, 6L, "blob"),
                        makeBlobEntry("second-old.blob", 1L, 1L, 6L, "blob"),
                        makeBlobEntry("second-new.blob", 1L, 1L, 6L, "blob"));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        true,
                        false,
                        true,
                        largeFileThreshold(342L, largeFileRatio),
                        342L,
                        blobTargetFileSize,
                        1L,
                        5L,
                        schemaId -> rowType,
                        fieldIds(rowType),
                        342L,
                        null,
                        null);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize((expectNormal ? 1 : 0) + (mergeBlobsAcrossRanges ? 1 : 2));
        int blobStart = expectNormal ? 1 : 0;
        if (expectNormal) {
            DataEvolutionNormalCompactTask normal = (DataEvolutionNormalCompactTask) tasks.get(0);
            assertThat(normal.type()).isEqualTo(DataEvolutionCompactTask.TaskType.NORMAL);
            assertThat(normal.compactBefore())
                    .containsExactly(entries.get(0).file(), entries.get(1).file());
            // Merging the two normal files exceeds target-file-size but stays below the split
            // ceiling, so the carried plan is a single output range.
            assertThat(normal.plannedOutputRanges()).containsExactly(new Range(0, 1));
        }
        if (mergeBlobsAcrossRanges) {
            assertThat(tasks.get(blobStart).type())
                    .isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
            assertThat(tasks.get(blobStart).compactBefore()).hasSize(4);
        } else {
            assertThat(tasks.get(blobStart).type())
                    .isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
            assertThat(tasks.get(blobStart).compactBefore())
                    .containsExactly(entries.get(2).file(), entries.get(3).file());
            assertThat(tasks.get(blobStart + 1).type())
                    .isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
            assertThat(tasks.get(blobStart + 1).compactBefore())
                    .containsExactly(entries.get(4).file(), entries.get(5).file());
        }
    }

    @ParameterizedTest
    @CsvSource({"300,300,true", "400,400,true", "420,420,false", "600,600,false"})
    public void testSizeTriggerMergesUpToSafeCap(
            long firstFileSize, long secondFileSize, boolean expectMerge) {
        // Boundary case from review: two 300-byte files exceed the 512-byte target but fit under
        // the 1024-byte split threshold, so they must merge. The packing ceiling keeps a 20% gap
        // below that threshold (820 bytes): a 840-byte pair is left unchanged even though it is
        // under the split threshold, because re-encoding could push it across. Two 600-byte files
        // are also left unchanged.
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("first.parquet", 0L, 1L, 0, firstFileSize),
                        makeEntryWithSize("second.parquet", 1L, 1L, 0, secondFileSize));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        1024L,
                        512L,
                        512L,
                        1L,
                        5L,
                        schemaId -> null,
                        null,
                        512L,
                        null,
                        null);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        if (expectMerge) {
            assertThat(tasks).hasSize(1);
            DataEvolutionNormalCompactTask task = (DataEvolutionNormalCompactTask) tasks.get(0);
            assertThat(task.compactBefore())
                    .containsExactly(entries.get(0).file(), entries.get(1).file());
            assertThat(task.plannedOutputRanges()).containsExactly(new Range(0, 1));
        } else {
            assertThat(tasks).isEmpty();
        }
    }

    @Test
    public void testPackingCeilingIsAtLeastTarget() {
        // ratio=1.2 -> threshold=120, and 0.8*threshold would be 96, below the 100-byte target.
        // The ceiling is floored at target, so the 99-byte file packs with its neighbour instead
        // of being rewritten on its own.
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("a.parquet", 0L, 1L, 0, 99L),
                        makeEntryWithSize("b.parquet", 1L, 1L, 0, 1L),
                        makeEntryWithSize("c.parquet", 2L, 1L, 0, 1L));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        120L,
                        100L,
                        100L,
                        1L,
                        5L,
                        schemaId -> null,
                        null,
                        100L,
                        null,
                        null);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);
        assertThat(tasks).hasSize(1);
        assertThat(((DataEvolutionNormalCompactTask) tasks.get(0)).plannedOutputRanges())
                .containsExactly(new Range(0, 1), new Range(2, 2));
    }

    @Test
    public void testVersionConsolidationMayExceedThresholdThenStabilizes() {
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        1024L,
                        512L,
                        512L,
                        1L,
                        5L,
                        schemaId -> null,
                        null,
                        512L,
                        null,
                        null);

        // Two column versions of the same range: consolidation is always useful, so the planned
        // output is allowed to exceed the split threshold.
        List<ManifestEntry> versions =
                Arrays.asList(
                        makeEntryWithSize("v0.parquet", 0L, 2L, 0, 600L),
                        makeEntryWithSize("v1.parquet", 0L, 2L, 1, 600L));
        List<DataEvolutionCompactTask> tasks = planner.compactPlan(versions);
        assertThat(tasks).hasSize(1);
        DataEvolutionNormalCompactTask task = (DataEvolutionNormalCompactTask) tasks.get(0);
        assertThat(task.plannedOutputRanges()).containsExactly(new Range(0, 1));

        // The physical output can exceed the threshold; the next run may split it once.
        List<ManifestEntry> merged =
                Collections.singletonList(makeEntryWithSize("merged.parquet", 0L, 2L, 0, 1200L));
        assertThat(planner.compactPlan(merged)).hasSize(1);

        // The split pieces sum to more than the packing cap, so they are not merged back.
        List<ManifestEntry> pieces =
                Arrays.asList(
                        makeEntryWithSize("piece0.parquet", 0L, 1L, 0, 600L),
                        makeEntryWithSize("piece1.parquet", 1L, 1L, 0, 600L));
        assertThat(planner.compactPlan(pieces)).isEmpty();
    }

    @Test
    public void testCountTriggerMergesVectorCompactionAcrossNormalRanges() {
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("first.parquet", 0L, 1L, 0, 228L),
                        makeEntryWithSize("second.parquet", 1L, 1L, 0, 228L),
                        makeVectorStoreEntry(
                                "first-old.vector.json",
                                0L,
                                1L,
                                1L,
                                6L,
                                Collections.singletonList("vec")),
                        makeVectorStoreEntry(
                                "first-new.vector.json",
                                0L,
                                1L,
                                2L,
                                6L,
                                Collections.singletonList("vec")),
                        makeVectorStoreEntry(
                                "second-old.vector.json",
                                1L,
                                1L,
                                1L,
                                6L,
                                Collections.singletonList("vec")),
                        makeVectorStoreEntry(
                                "second-new.vector.json",
                                1L,
                                1L,
                                2L,
                                6L,
                                Collections.singletonList("vec")));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        true,
                        true,
                        342L,
                        342L,
                        342L,
                        1L,
                        2L,
                        schemaId ->
                                new RowType(
                                        Arrays.asList(
                                                new DataField(0, "id", DataTypes.INT()),
                                                new DataField(
                                                        1,
                                                        "vec",
                                                        DataTypes.VECTOR(2, DataTypes.FLOAT())))),
                        null,
                        100L,
                        Collections.singleton(1),
                        null);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        // A file-count trigger keeps the existing cross-range dedicated compaction.
        assertThat(tasks)
                .extracting(DataEvolutionCompactTask::type)
                .containsExactly(
                        DataEvolutionCompactTask.TaskType.NORMAL,
                        DataEvolutionCompactTask.TaskType.VECTOR);
        assertThat(tasks.get(1).compactBefore())
                .containsExactlyInAnyOrder(
                        entries.get(2).file(),
                        entries.get(3).file(),
                        entries.get(4).file(),
                        entries.get(5).file());
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 10L})
    public void testFileCountTriggerKeepsRewrite(long rowsPerFile) {
        // File-count triggers keep their existing behavior: the rewrite is planned even if the
        // output layout does not reduce the number of files.
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("first.avro", 0L, rowsPerFile, 0, 228L),
                        makeEntryWithSize("second.avro", rowsPerFile, rowsPerFile, 0, 228L));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        largeFileThreshold(342L, 2.0d),
                        342L,
                        342L,
                        1L,
                        2L,
                        schemaId -> null,
                        null,
                        342L,
                        null,
                        null);

        assertThat(planner.compactPlan(entries)).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource({"50,50,true", "50,51,false"})
    public void testSizeTriggerAcceptsOutputAtThresholdAndSkipsAbove(
            long firstFileSize, long secondFileSize, boolean expectCompaction) {
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("first.parquet", 0L, 1L, 0, firstFileSize),
                        makeEntryWithSize("second.parquet", 1L, 1L, 0, secondFileSize),
                        makeEntryWithSize("third.parquet", 2L, 1L, 0, 10L));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        100L,
                        100L,
                        100L,
                        1L,
                        3L,
                        schemaId -> null,
                        null,
                        100L,
                        null,
                        null);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        if (expectCompaction) {
            assertThat(tasks).hasSize(1);
            assertThat(tasks.get(0).compactBefore())
                    .containsExactlyInAnyOrder(
                            entries.get(0).file(), entries.get(1).file(), entries.get(2).file());
        } else {
            assertThat(tasks).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {4, 6})
    public void testNormalSizeTriggerPreservesVectorMinimumFileCount(int vectorFileCount) {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntryWithSize("first.parquet", 0L, 30L, 0, 300L));
        entries.add(makeEntryWithSize("second.parquet", 30L, 30L, 0, 300L));
        int rowCount = 60 / vectorFileCount;
        for (int i = 0; i < vectorFileCount; i++) {
            entries.add(
                    makeVectorStoreEntry(
                            "v" + i + ".vector.json", i * (long) rowCount, rowCount, 10L));
        }

        List<DataEvolutionCompactTask> tasks =
                vectorStorePlanner(512L, 1L, 5L).compactPlan(entries);

        assertThat(tasks).hasSize(vectorFileCount >= 5 ? 2 : 1);
        assertThat(tasks.get(0).type()).isEqualTo(DataEvolutionCompactTask.TaskType.NORMAL);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(0).file(), entries.get(1).file());
        if (vectorFileCount >= 5) {
            assertThat(tasks.get(1).type()).isEqualTo(DataEvolutionCompactTask.TaskType.VECTOR);
            assertThat(tasks.get(1).compactBefore()).hasSize(vectorFileCount);
            assertThat(((DataEvolutionNormalCompactTask) tasks.get(0)).protectedRanges())
                    .contains(new Range(0, 59));
        }
    }

    @Test
    public void testSplitLargeFilesUsesPhysicalSizeAndIncludesColumnUpdates() {
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("below.parquet", 0L, 10L, 0, 199L),
                        makeEntryWithSize("boundary.parquet", 10L, 10L, 0, 200L),
                        makeEntryWithSize("large.parquet", 20L, 10L, 0, 201L),
                        makeEntryWithSize("update.parquet", 20L, 10L, 1, 10L),
                        makeEntryWithSize("single-large.parquet", 30L, 10L, 0, 201L));
        for (boolean enabled : new boolean[] {false, true}) {
            DataEvolutionCompactCoordinator.CompactPlanner planner =
                    new DataEvolutionCompactCoordinator.CompactPlanner(
                            false,
                            false,
                            enabled,
                            enabled ? 200L : Long.MAX_VALUE,
                            100L,
                            100L,
                            1000L,
                            10L,
                            schemaId -> null,
                            null,
                            100L,
                            null,
                            null);
            List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);
            assertThat(tasks.get(0).compactBefore())
                    .containsExactly(entries.get(2).file(), entries.get(3).file());
            if (enabled) {
                assertThat(tasks).hasSize(2);
                assertThat(tasks.get(1).compactBefore()).containsExactly(entries.get(4).file());
            } else {
                assertThat(tasks).hasSize(1);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDoNotSplitInsideDedicatedFile(boolean vector) {
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("large.parquet", 0L, 10L, 0, 1000L),
                        vector
                                ? makeVectorStoreEntry("whole.vector.lance", 0L, 10L, 10L)
                                : makeBlobEntry("whole.blob", 0L, 10L, 10L));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        200L,
                        100L,
                        100L,
                        1L,
                        2L,
                        schemaId -> null,
                        null,
                        100L,
                        null,
                        null);

        assertThat(planner.compactPlan(entries)).isEmpty();
    }

    @Test
    public void testSplitTriggerKeepsProtectedTailRewrite() {
        // The 101 MiB file exceeds the 100 MiB threshold, but its only estimated cut
        // (row 98) falls inside the protected BLOB range [80, 99], so the plan snaps
        // back to the whole input range. The layout check only covers the size trigger,
        // so the split trigger still plans its existing rewrite.
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("large.parquet", 0L, 100L, 0, 101L),
                        makeBlobEntry("tail.blob", 80L, 20L, 10L));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        largeFileThreshold(100L, 1.0d),
                        100L,
                        100L,
                        1L,
                        5L,
                        schemaId -> null,
                        null,
                        100L,
                        null,
                        null);

        assertThat(planner.compactPlan(entries)).hasSize(1);
    }

    @Test
    public void testSplitLargeFilesAndMergeSmallFilesKeepDedicatedFiles() {
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntryWithSize("large.parquet", 0L, 10L, 0, 201L),
                        makeEntryWithSize("small1.parquet", 10L, 10L, 0, 20L),
                        makeEntryWithSize("small2.parquet", 20L, 10L, 0, 20L),
                        makeBlobEntry("original.blob", 0L, 5L, 1000L),
                        makeVectorStoreEntry("original.vector.lance", 5L, 5L, 1000L));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                new DataEvolutionCompactCoordinator.CompactPlanner(
                        false,
                        false,
                        true,
                        200L,
                        100L,
                        100L,
                        1L,
                        2L,
                        schemaId -> null,
                        null,
                        100L,
                        null,
                        null);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(2);
        assertThat(tasks.get(0).compactBefore()).containsExactly(entries.get(0).file());
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());
    }

    @Test
    public void testCompactPlannerContiguousFiles() {
        // Multiple contiguous files should be grouped together
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeEntry("file2.parquet", 100L, 100L, 100));
        entries.add(makeEntry("file3.parquet", 200L, 100L, 100));

        // Use small target file size to trigger compaction
        DataEvolutionCompactCoordinator.CompactPlanner planner = planner(false, false, 199, 1, 2);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).isNotEmpty();
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(0).file(), entries.get(1).file());

        planner = planner(false, false, 200, 1, 2);
        tasks = planner.compactPlan(entries);
        assertThat(tasks).isNotEmpty();
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(
                        entries.get(0).file(), entries.get(1).file(), entries.get(2).file());
    }

    @Test
    public void testCompactPlannerWithRowIdGap() {
        // Files with a gap in row IDs should trigger compaction of previous group
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeEntry("file2.parquet", 100L, 100L, 100));
        // Gap: row IDs 200-999 are missing
        entries.add(makeEntry("file3.parquet", 1000L, 100L, 100));
        entries.add(makeEntry("file3.parquet", 1100L, 100L, 100));

        // Use large target file size so compaction is triggered by gap, not size
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                planner(false, false, 128 * 1024 * 1024, 4 * 1024 * 1024, 2);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        // Gap should trigger compaction of the first group (file1 + file2)
        assertThat(tasks).hasSize(2);
        assertThat(tasks.get(0).compactBefore()).hasSize(2);
        assertThat(tasks.get(1).compactBefore()).hasSize(2);
    }

    @Test
    public void testCompactPlannerSkipsLargeFiles() {
        // Files larger than target size should be skipped
        List<ManifestEntry> entries = new ArrayList<>();
        // This file is larger than target
        entries.add(makeEntryWithSize("large.parquet", 0L, 100L, 100, 200 * 1024 * 1024));
        entries.add(makeEntry("file1.parquet", 100L, 100L, 100));
        entries.add(makeEntry("file2.parquet", 200L, 100L, 100));
        entries.add(makeEntryWithSize("large2.parquet", 300L, 100L, 100, 200 * 1024 * 1024));
        entries.add(makeEntryWithSize("large2-1.blob", 300L, 50L, 100, 200 * 1024 * 1024));
        entries.add(makeEntryWithSize("large2-2.blob", 350L, 50L, 100, 200 * 1024 * 1024));
        entries.add(makeEntry("file3.parquet", 400L, 100L, 100));
        entries.add(makeEntry("file4.parquet", 500L, 100L, 100));
        entries.add(makeEntry(BinaryRow.singleColumn(0), "file5.parquet", 600L, 100L, 100));
        entries.add(makeEntry(BinaryRow.singleColumn(0), "file6.parquet", 700L, 100L, 100));
        entries.add(makeEntry(BinaryRow.singleColumn(1), "file7.parquet", 800L, 100L, 100));
        entries.add(makeEntry(BinaryRow.singleColumn(1), "file8.parquet", 900L, 100L, 100));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                planner(false, false, 100 * 1024 * 1024, 4 * 1024 * 1024, 2);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks.size()).isEqualTo(4);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(entries.get(6).file(), entries.get(7).file());
        assertThat(tasks.get(2).compactBefore())
                .containsExactly(entries.get(8).file(), entries.get(9).file());
        assertThat(tasks.get(3).compactBefore())
                .containsExactly(entries.get(10).file(), entries.get(11).file());
    }

    @Test
    public void testCompactPlannerWithBlobFiles() {
        // Test blob file compaction when enabled
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeBlobEntry("file1.blob", 0L, 50L, 100, "pic"));
        entries.add(makeBlobEntry("file1b.blob", 50L, 50L, 100, "pic"));
        entries.add(makeEntry("file2.parquet", 100L, 100L, 100));
        entries.add(makeBlobEntry("file2.blob", 100L, 50L, 100, "pic"));
        entries.add(makeBlobEntry("file2b.blob", 150L, 50L, 100, "pic"));

        // Use small target to trigger compaction, with blob compaction enabled
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(1024, 1024, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        // Should have compaction tasks for data files and blob files within the data compaction
        // range.
        assertThat(tasks.size()).isEqualTo(2);

        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(0).file(), entries.get(3).file());
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(
                        entries.get(1).file(),
                        entries.get(2).file(),
                        entries.get(4).file(),
                        entries.get(5).file());
    }

    @Test
    public void testCompactPlannerWithUpdatedBlobFiles() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 3L, 100));
        entries.add(makeBlobEntry("old.blob", 0L, 3L, 100, 0, "pic"));
        entries.add(makeBlobEntry("updated.blob", 0L, 3L, 100, 1, "pic"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(1024, 1, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).type()).isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());
    }

    @Test
    public void testCompactPlannerWithUpdatedBlobFilesSpanningAdjacentDataFiles() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 10L, 200));
        entries.add(makeEntry("file2.parquet", 10L, 10L, 200));
        entries.add(makeBlobEntry("old.blob", 5L, 10L, 40, 0, "pic"));
        entries.add(makeBlobEntry("updated.blob", 5L, 10L, 40, 1, "pic"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(100, 100, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).type()).isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(2).file(), entries.get(3).file());
    }

    @Test
    public void testSpanningBlobFilesDoNotReconnectDisjointNormalRanges() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("prefix-0.parquet", 0L, 5L, 20));
        entries.add(makeEntry("prefix-1.parquet", 0L, 5L, 20));
        entries.add(makeBlobEntry("old.blob", 0L, 13L, 40, 0, "pic"));
        entries.add(makeBlobEntry("updated.blob", 0L, 13L, 40, 1, "pic"));
        // The oversized normal file covering [5, 9] is not part of the candidate scan.
        entries.add(makeEntry("suffix-0.parquet", 10L, 2L, 20));
        entries.add(makeEntry("suffix-1.parquet", 12L, 2L, 20));
        entries.add(makeEntry("suffix-2.parquet", 14L, 2L, 20));
        entries.add(makeEntry("suffix-3.parquet", 16L, 4L, 20));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(100, 1, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> normalTasks =
                planner.compactPlan(entries).stream()
                        .filter(task -> task.type() == DataEvolutionCompactTask.TaskType.NORMAL)
                        .collect(Collectors.toList());

        assertThat(normalTasks).hasSize(2);
        assertThat(normalTasks.get(0).compactBefore())
                .containsExactly(entries.get(0).file(), entries.get(1).file());
        assertThat(normalTasks.get(1).compactBefore())
                .containsExactly(
                        entries.get(4).file(),
                        entries.get(5).file(),
                        entries.get(6).file(),
                        entries.get(7).file());
    }

    @Test
    public void testCompactPlannerMergesAdjacentOverlappingBlobGroups() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 2L, 100));
        entries.add(makeBlobEntry("old-prefix.blob", 0L, 1L, 100, 0, "pic"));
        entries.add(makeBlobEntry("updated-prefix.blob", 0L, 1L, 100, 1, "pic"));
        entries.add(makeBlobEntry("old-suffix.blob", 1L, 1L, 100, 0, "pic"));
        entries.add(makeBlobEntry("updated-suffix.blob", 1L, 1L, 100, 1, "pic"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(250, 1, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).type()).isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(
                        entries.get(1).file(),
                        entries.get(2).file(),
                        entries.get(3).file(),
                        entries.get(4).file());
    }

    @Test
    public void testCompactPlannerUsesMergedOverlappingBlobRangeBoundary() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 11L, 100));
        entries.add(makeBlobEntry("prefix.blob", 0L, 5L, 100, 0, "pic"));
        entries.add(makeBlobEntry("overlap.blob", 3L, 7L, 100, 1, "pic"));
        entries.add(makeBlobEntry("suffix.blob", 10L, 1L, 100, 0, "pic"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(1024, 1, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).type()).isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(
                        entries.get(1).file(), entries.get(2).file(), entries.get(3).file());
    }

    @Test
    public void testCompactPlannerDoesNotCompactBlobFilesAcrossDataFiles() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeBlobEntry("file1.blob", 0L, 100L, 100, "pic"));
        entries.add(makeEntry("file2.parquet", 100L, 100L, 100));
        entries.add(makeBlobEntry("file2.blob", 100L, 100L, 100, "pic"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(1024, 1, 100, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).isEmpty();

        planner = blobPlanner(1024, 1, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));
        tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(2);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(0).file(), entries.get(2).file());
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(3).file());
    }

    @Test
    public void testCompactPlannerDoesNotCompactVectorStoreFilesAcrossDataFiles() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeVectorStoreEntry("file1.vector.json", 0L, 100L, 100));
        entries.add(makeEntry("file2.parquet", 100L, 100L, 100));
        entries.add(makeVectorStoreEntry("file2.vector.json", 100L, 100L, 100));

        DataEvolutionCompactCoordinator.CompactPlanner planner = vectorStorePlanner(1024, 1, 100);

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).isEmpty();

        planner = vectorStorePlanner(1024, 1, 2);
        tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(2);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(0).file(), entries.get(2).file());
        assertThat(tasks.get(1)).isInstanceOf(DataEvolutionVectorCompactTask.class);
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(3).file());
    }

    @Test
    public void testCompactPlannerCompactsVectorStoreFilesWithinOneDataFile() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeVectorStoreEntry("v1.vector.json", 0L, 50L, 10));
        entries.add(makeVectorStoreEntry("v2.vector.json", 50L, 50L, 10));

        List<DataEvolutionCompactTask> tasks =
                vectorStorePlanner(1024, 1024, 2).compactPlan(entries);

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).type()).isEqualTo(DataEvolutionCompactTask.TaskType.VECTOR);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());

        tasks = vectorStorePlanner(1024, 1024, 3).compactPlan(entries);
        assertThat(tasks).isEmpty();
    }

    @Test
    public void testCompactPlannerSkipsCompactedVectorStoreFiles() {
        // Rolled compaction output: non-overlapping files, only the last below the target size.
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 300L, 100));
        entries.add(makeVectorStoreEntry("v1.vector.json", 0L, 100L, 1024));
        entries.add(makeVectorStoreEntry("v2.vector.json", 100L, 100L, 1024));
        entries.add(makeVectorStoreEntry("v3.vector.json", 200L, 100L, 10));
        assertThat(vectorStorePlanner(1024, 1024, 2).compactPlan(entries)).isEmpty();

        // Two small files are worth merging, and the task still takes every file of the range.
        List<ManifestEntry> twoSmall = new ArrayList<>(entries);
        twoSmall.set(2, makeVectorStoreEntry("v2.vector.json", 100L, 100L, 10));
        List<DataEvolutionCompactTask> tasks =
                vectorStorePlanner(1024, 1024, 2).compactPlan(twoSmall);
        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(
                        twoSmall.get(1).file(), twoSmall.get(2).file(), twoSmall.get(3).file());

        // Overlapping files are always merged, regardless of their sizes.
        List<ManifestEntry> overlapping = new ArrayList<>(entries);
        overlapping.add(makeVectorStoreEntry("update.vector.json", 0L, 100L, 1024));
        tasks = vectorStorePlanner(1024, 1024, 2).compactPlan(overlapping);
        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).compactBefore()).hasSize(4);
    }

    @Test
    public void testCompactPlannerSkipsCompletedVectorStoreFiles() {
        // Estimated rolling sizes may leave several outputs below the target size.
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 200L, 100));
        entries.add(makeVectorStoreEntry("out1.vector.json", 0L, 100L, 10));
        entries.add(makeVectorStoreEntry("out2.vector.json", 100L, 100L, 10));
        Set<String> completed =
                new HashSet<>(Arrays.asList("out1.vector.json", "out2.vector.json"));
        assertThat(vectorStorePlanner(1024, 1024, 2).compactPlan(entries)).hasSize(1);
        assertThat(
                        vectorStorePlanner(1024, 1024, 2)
                                .withCompletedVectorFiles(completed)
                                .compactPlan(entries))
                .isEmpty();

        // A new file in the range requires rewriting the completed outputs with it.
        entries.add(makeVectorStoreEntry("update.vector.json", 0L, 100L, 10));
        List<DataEvolutionCompactTask> tasks =
                vectorStorePlanner(1024, 1024, 2)
                        .withCompletedVectorFiles(completed)
                        .compactPlan(entries);
        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).compactBefore()).hasSize(3);
    }

    @Test
    public void testCompactPlannerSkipsVectorFieldMissingForPartOfRange() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeVectorStoreEntry("v1.vector.json", 0L, 100L, 1, 10, Arrays.asList("vec")));
        entries.add(makeVectorStoreEntry("v2.vector.json", 50L, 50L, 2, 10, Arrays.asList("vec2")));

        assertThat(vectorStorePlanner(1024, 1024, 2).compactPlan(entries)).isEmpty();

        entries.add(makeVectorStoreEntry("v3.vector.json", 0L, 50L, 3, 10, Arrays.asList("vec2")));
        List<DataEvolutionCompactTask> tasks =
                vectorStorePlanner(1024, 1024, 2).compactPlan(entries);
        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).compactBefore())
                .containsExactlyInAnyOrder(
                        entries.get(1).file(), entries.get(2).file(), entries.get(3).file());
    }

    @Test
    public void testCompactPlannerIgnoresDroppedVectorFieldCoverage() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeVectorStoreEntry("v1.vector.json", 0L, 100L, 1, 10, Arrays.asList("vec")));
        entries.add(
                makeVectorStoreEntry(
                        "v2.vector.json", 50L, 50L, 2, 10, Arrays.asList("vec", "dropped")));

        List<DataEvolutionCompactTask> tasks =
                vectorStorePlanner(1024, 1024, 2).compactPlan(entries);
        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());

        List<ManifestEntry> droppedOnly =
                Arrays.asList(
                        makeEntry("file1.parquet", 0L, 100L, 100),
                        makeVectorStoreEntry(
                                "v1.vector.json", 0L, 50L, 1, 10, Arrays.asList("dropped")),
                        makeVectorStoreEntry(
                                "v2.vector.json", 50L, 50L, 2, 10, Arrays.asList("dropped")));
        assertThat(vectorStorePlanner(1024, 1024, 2).compactPlan(droppedOnly)).isEmpty();
    }

    @Test
    public void testCompactPlannerSkipsSingleFilePerBlobField() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeBlobEntry("pic1.blob", 0L, 100L, 100, "pic1"));
        entries.add(makeBlobEntry("pic2.blob", 0L, 100L, 100, "pic2"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(
                        1024,
                        1024,
                        2,
                        rowType(
                                new DataField(1, "pic1", DataTypes.BLOB()),
                                new DataField(2, "pic2", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).isEmpty();
    }

    @Test
    public void testCompactPlannerCreatesOneBlobTaskPerField() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeBlobEntry("a1-1.blob", 0L, 50L, 100, "a1"));
        entries.add(makeBlobEntry("a1-2.blob", 50L, 50L, 100, "a1"));
        entries.add(makeBlobEntry("a2-1.blob", 0L, 30L, 100, "a2"));
        entries.add(makeBlobEntry("a2-2.blob", 30L, 30L, 100, "a2"));
        entries.add(makeBlobEntry("a2-3.blob", 60L, 40L, 100, "a2"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(
                        1024,
                        1024,
                        2,
                        rowType(
                                new DataField(1, "a1", DataTypes.BLOB()),
                                new DataField(2, "a2", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(2);
        assertThat(tasks).allMatch(task -> task.type() == DataEvolutionCompactTask.TaskType.BLOB);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(
                        entries.get(3).file(), entries.get(4).file(), entries.get(5).file());
    }

    @Test
    public void testCompactPlannerSplitsBlobFilesByTargetSizeAndRowId() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 70L, 100));
        entries.add(makeBlobEntry("a.blob", 0L, 10L, 400, "pic"));
        entries.add(makeBlobEntry("b.blob", 10L, 10L, 400, "pic"));
        entries.add(makeBlobEntry("c.blob", 20L, 10L, 1024, "pic"));
        entries.add(makeBlobEntry("d.blob", 30L, 10L, 600, "pic"));
        entries.add(makeBlobEntry("e.blob", 40L, 10L, 600, "pic"));
        entries.add(makeBlobEntry("f.blob", 50L, 10L, 400, "pic"));
        entries.add(makeBlobEntry("g.blob", 60L, 10L, 500, "pic"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(1024, 1, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(3);
        assertThat(tasks).allMatch(task -> task.type() == DataEvolutionCompactTask.TaskType.BLOB);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());
        assertThat(tasks.get(1).compactBefore())
                .containsExactly(entries.get(4).file(), entries.get(5).file());
        assertThat(tasks.get(2).compactBefore())
                .containsExactly(entries.get(6).file(), entries.get(7).file());
    }

    @Test
    public void testCompactPlannerSkipsBlobGroupsWithTooFewSmallFiles() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 200L, 100));
        entries.add(makeBlobEntry("large-pic.blob", 0L, 100L, 1024, "pic"));
        entries.add(makeBlobEntry("small-pic.blob", 100L, 100L, 100, "pic"));

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(1024, 1, 2, rowType(new DataField(1, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).isEmpty();
    }

    @Test
    public void testCompactPlannerGroupsBlobFilesByFieldId() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 200L, 100));
        entries.add(makeBlobEntry("old-pic.blob", 0L, 100L, 100, 0, "old_pic"));
        entries.add(makeBlobEntry("new-pic.blob", 100L, 100L, 100, 1, "new_pic"));

        Map<Long, RowType> schemas = new HashMap<>();
        schemas.put(0L, rowType(new DataField(1, "old_pic", DataTypes.BLOB())));
        schemas.put(1L, rowType(new DataField(1, "new_pic", DataTypes.BLOB())));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(
                        1024,
                        1024,
                        2,
                        schemaId -> schemas.get(schemaId),
                        rowType(new DataField(1, "new_pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).type()).isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
        assertThat(tasks.get(0).compactBefore())
                .containsExactly(entries.get(1).file(), entries.get(2).file());
    }

    @Test
    public void testCompactPlannerSeparatesBlobFilesByFieldIdWhenNameReused() {
        List<ManifestEntry> entries = new ArrayList<>();
        entries.add(makeEntry("file1.parquet", 0L, 100L, 100));
        entries.add(makeBlobEntry("old-pic.blob", 0L, 100L, 100, 0, "pic"));
        entries.add(makeBlobEntry("new-pic.blob", 0L, 100L, 100, 1, "pic"));

        Map<Long, RowType> schemas = new HashMap<>();
        schemas.put(0L, rowType(new DataField(1, "pic", DataTypes.BLOB())));
        schemas.put(1L, rowType(new DataField(2, "pic", DataTypes.BLOB())));
        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobPlanner(
                        1024,
                        1024,
                        2,
                        schemaId -> schemas.get(schemaId),
                        rowType(new DataField(2, "pic", DataTypes.BLOB())));

        List<DataEvolutionCompactTask> tasks = planner.compactPlan(entries);

        assertThat(tasks).isEmpty();
    }

    @Test
    public void testPlanWithNullManifestRowId() {
        FileStoreTable table = mock(FileStoreTable.class);
        SnapshotReader snapshotReader = mock(SnapshotReader.class);
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        Snapshot snapshot = mock(Snapshot.class);
        ManifestsReader manifestsReader = mock(ManifestsReader.class);
        FileStore fileStore = mock(FileStore.class);
        FileStoreScan scan = mock(FileStoreScan.class);
        ManifestFile.Factory manifestFileFactory = mock(ManifestFile.Factory.class);
        ManifestFile manifestFile = mock(ManifestFile.class);

        Options options = new Options();
        options.set("target-file-size", "1 kb");
        options.set("source.split.open-file-cost", "1 b");
        options.set("compaction.min.file-num", "2");
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        when(table.newSnapshotReader()).thenReturn(snapshotReader);
        when(snapshotReader.withPartitionFilter((PartitionPredicate) null))
                .thenReturn(snapshotReader);
        when(snapshotReader.snapshotManager()).thenReturn(snapshotManager);
        when(snapshotManager.latestSnapshot()).thenReturn(snapshot);
        when(snapshotReader.manifestsReader()).thenReturn(manifestsReader);
        when(table.store()).thenReturn(fileStore);
        when(fileStore.newScan()).thenReturn(scan);
        when(fileStore.manifestFileFactory()).thenReturn(manifestFileFactory);
        when(manifestFileFactory.create()).thenReturn(manifestFile);
        when(scan.withPartitionFilter((PartitionPredicate) null)).thenReturn(scan);
        when(scan.dropStats()).thenReturn(scan);
        when(scan.withRowRanges(any())).thenReturn(scan);

        ManifestFileMeta metaWithNullRowId =
                new ManifestFileMeta(
                        "manifest-1",
                        1L,
                        1L,
                        0L,
                        StatsTestUtils.newEmptySimpleStats(),
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        ManifestFileMeta metaWithRowId =
                new ManifestFileMeta(
                        "manifest-2",
                        1L,
                        1L,
                        0L,
                        StatsTestUtils.newEmptySimpleStats(),
                        0L,
                        null,
                        null,
                        null,
                        null,
                        0L,
                        199L,
                        null,
                        null);
        List<ManifestFileMeta> metas = Arrays.asList(metaWithNullRowId, metaWithRowId);
        when(manifestsReader.read(snapshot, ScanMode.ALL))
                .thenReturn(new ManifestsReader.Result(snapshot, metas, metas));

        ManifestEntry entry1 = makeEntry("file1.parquet", 0L, 100L, 600);
        ManifestEntry entry2 = makeEntry("file2.parquet", 100L, 100L, 600);
        ProjectedManifestEntry projectedEntry1 = mockProjectedAdd(entry1);
        ProjectedManifestEntry projectedEntry2 = mockProjectedAdd(entry2);
        when(manifestFile.scan(eq(metaWithNullRowId.fileName()), any()))
                .thenReturn(
                        CloseableIterator.ofElement(
                                projectedEntry1, ProjectedManifestEntry::clear));
        when(manifestFile.scan(eq(metaWithRowId.fileName()), any()))
                .thenReturn(
                        CloseableIterator.ofElement(
                                projectedEntry2, ProjectedManifestEntry::clear));
        when(scan.readFileIterator(Arrays.asList(metaWithNullRowId, metaWithRowId)))
                .thenReturn(Arrays.asList(entry1, entry2).iterator());

        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(table, false, false, snapshot);
        List<DataEvolutionCompactTask> tasks = coordinator.plan();

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).compactBefore().stream().map(DataFileMeta::fileName))
                .containsExactly(entry1.file().fileName(), entry2.file().fileName());
        verify(manifestFile)
                .scan(
                        eq(metaWithNullRowId.fileName()),
                        any(ProjectedManifestEntry.Projection.class));
        verify(manifestFile)
                .scan(eq(metaWithRowId.fileName()), any(ProjectedManifestEntry.Projection.class));
        verify(scan).withRowRanges(any());
    }

    @Test
    public void testPlanWithPartitionFilterDoesNotCompactOtherPartitions() {
        FileStoreTable table = mock(FileStoreTable.class);
        SnapshotReader snapshotReader = mock(SnapshotReader.class);
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        Snapshot snapshot = mock(Snapshot.class);
        ManifestsReader manifestsReader = mock(ManifestsReader.class);
        FileStore fileStore = mock(FileStore.class);
        FileStoreScan scan = mock(FileStoreScan.class);
        ManifestFile.Factory manifestFileFactory = mock(ManifestFile.Factory.class);
        ManifestFile manifestFile = mock(ManifestFile.class);
        PartitionPredicate partitionPredicate = mock(PartitionPredicate.class);
        AtomicBoolean entryPartitionFilterApplied = new AtomicBoolean(false);

        Options options = new Options();
        options.set("target-file-size", "1 kb");
        options.set("source.split.open-file-cost", "1 b");
        options.set("compaction.min.file-num", "2");
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        when(table.newSnapshotReader()).thenReturn(snapshotReader);
        when(snapshotReader.withPartitionFilter(partitionPredicate)).thenReturn(snapshotReader);
        when(snapshotReader.snapshotManager()).thenReturn(snapshotManager);
        when(snapshotManager.latestSnapshot()).thenReturn(snapshot);
        when(snapshotReader.manifestsReader()).thenReturn(manifestsReader);
        when(manifestsReader.partitionFilter()).thenReturn(partitionPredicate);
        when(table.store()).thenReturn(fileStore);
        when(fileStore.newScan()).thenReturn(scan);
        when(fileStore.manifestFileFactory()).thenReturn(manifestFileFactory);
        when(manifestFileFactory.create()).thenReturn(manifestFile);
        when(scan.withPartitionFilter(partitionPredicate))
                .thenAnswer(
                        invocation -> {
                            entryPartitionFilterApplied.set(true);
                            return scan;
                        });
        when(scan.dropStats()).thenReturn(scan);
        when(scan.withRowRanges(any())).thenReturn(scan);

        ManifestFileMeta sharedManifest =
                new ManifestFileMeta(
                        "shared-manifest",
                        1L,
                        4L,
                        0L,
                        StatsTestUtils.newEmptySimpleStats(),
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        when(manifestsReader.read(snapshot, ScanMode.ALL))
                .thenReturn(
                        new ManifestsReader.Result(
                                snapshot,
                                Collections.singletonList(sharedManifest),
                                Collections.singletonList(sharedManifest)));

        BinaryRow partitionA = BinaryRow.singleColumn(0);
        BinaryRow partitionB = BinaryRow.singleColumn(1);
        ManifestEntry a1 = makeEntry(partitionA, "a-1.parquet", 0L, 100L, 600);
        ManifestEntry a2 = makeEntry(partitionA, "a-2.parquet", 100L, 100L, 600);
        ManifestEntry b1 = makeEntry(partitionB, "b-1.parquet", 0L, 100L, 600);
        ManifestEntry b2 = makeEntry(partitionB, "b-2.parquet", 100L, 100L, 600);
        List<ProjectedManifestEntry> projectedEntries =
                Arrays.asList(
                        mockProjectedAdd(a1),
                        mockProjectedAdd(a2),
                        mockProjectedAdd(b1),
                        mockProjectedAdd(b2));
        when(manifestFile.scan(eq(sharedManifest.fileName()), any()))
                .thenReturn(
                        CloseableIterator.fromList(
                                projectedEntries, ProjectedManifestEntry::clear));
        when(scan.readFileIterator(Collections.singletonList(sharedManifest)))
                .thenAnswer(
                        invocation ->
                                Arrays.asList(a1, a2, b1, b2).stream()
                                        .filter(
                                                entry ->
                                                        !entryPartitionFilterApplied.get()
                                                                || partitionPredicate.test(
                                                                        entry.partition()))
                                        .iterator());
        when(partitionPredicate.test(partitionA)).thenReturn(false);
        when(partitionPredicate.test(partitionB)).thenReturn(true);

        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, partitionPredicate, false, false, snapshot);
        List<DataEvolutionCompactTask> tasks = coordinator.plan();

        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0).partition()).isEqualTo(partitionB);
        assertThat(tasks.get(0).compactBefore().stream().map(DataFileMeta::fileName))
                .containsExactly(b1.file().fileName(), b2.file().fileName());
    }

    private ManifestEntry makeEntry(
            String fileName, long firstRowId, long rowCount, long fileSize) {
        return makeEntryWithSize(
                BinaryRow.EMPTY_ROW, fileName, firstRowId, rowCount, fileSize, fileSize);
    }

    private ProjectedManifestEntry mockProjectedAdd(ManifestEntry entry) {
        ProjectedManifestEntry projected = mock(ProjectedManifestEntry.class);
        ProjectedDataFileMeta file = mock(ProjectedDataFileMeta.class);
        when(projected.isAdd()).thenReturn(true);
        when(projected.partition()).thenReturn(entry.partition());
        when(projected.file()).thenReturn(file);
        when(file.hasFirstRowId()).thenReturn(true);
        when(file.nonNullFirstRowId()).thenReturn(entry.file().nonNullFirstRowId());
        when(file.rowCount()).thenReturn(entry.file().rowCount());
        when(file.fileSize()).thenReturn(entry.file().fileSize());
        when(file.fileNameBinary()).thenReturn(BinaryString.fromString(entry.file().fileName()));
        return projected;
    }

    private ManifestEntry makeEntry(
            BinaryRow partition, String fileName, long firstRowId, long rowCount, long fileSize) {
        return makeEntryWithSize(partition, fileName, firstRowId, rowCount, fileSize, fileSize);
    }

    private ManifestEntry makeEntryWithSize(
            String fileName, long firstRowId, long rowCount, long minSeq, long fileSize) {
        return makeEntryWithSize(
                BinaryRow.EMPTY_ROW, fileName, firstRowId, rowCount, minSeq, fileSize);
    }

    private ManifestEntry makeEntryWithSize(
            BinaryRow partition,
            String fileName,
            long firstRowId,
            long rowCount,
            long minSeq,
            long fileSize) {
        return ManifestEntry.create(
                FileKind.ADD,
                partition,
                0,
                0,
                createDataFileMeta(fileName, firstRowId, rowCount, minSeq, fileSize));
    }

    private ManifestEntry makeBlobEntry(
            String fileName, long firstRowId, long rowCount, long fileSize) {
        return makeBlobEntry(fileName, firstRowId, rowCount, fileSize, null);
    }

    private ManifestEntry makeBlobEntry(
            String fileName, long firstRowId, long rowCount, long fileSize, String writeCol) {
        return makeBlobEntry(fileName, firstRowId, rowCount, fileSize, 0, writeCol);
    }

    private ManifestEntry makeBlobEntry(
            String fileName,
            long firstRowId,
            long rowCount,
            long fileSize,
            long schemaId,
            String writeCol) {
        // Blob files have .blob extension
        String blobFileName = fileName.endsWith(".blob") ? fileName : fileName + ".blob";
        return ManifestEntry.create(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                0,
                createDataFileMeta(
                        blobFileName,
                        firstRowId,
                        rowCount,
                        0,
                        fileSize,
                        schemaId,
                        writeCol == null ? null : Collections.singletonList(writeCol)));
    }

    private ManifestEntry makeVectorStoreEntry(
            String fileName, long firstRowId, long rowCount, long fileSize) {
        return makeVectorStoreEntry(
                fileName, firstRowId, rowCount, 0, fileSize, Collections.singletonList("vec"));
    }

    private ManifestEntry makeVectorStoreEntry(
            String fileName,
            long firstRowId,
            long rowCount,
            long maxSeq,
            long fileSize,
            List<String> writeCols) {
        return ManifestEntry.create(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                0,
                createDataFileMeta(fileName, firstRowId, rowCount, maxSeq, fileSize, 0, writeCols));
    }

    private DataFileMeta createDataFileMeta(
            String fileName, long firstRowId, long rowCount, long maxSeq, long fileSize) {
        return createDataFileMeta(fileName, firstRowId, rowCount, maxSeq, fileSize, 0, null);
    }

    private DataFileMeta createDataFileMeta(
            String fileName,
            long firstRowId,
            long rowCount,
            long maxSeq,
            long fileSize,
            List<String> writeCols) {
        return createDataFileMeta(fileName, firstRowId, rowCount, maxSeq, fileSize, 0, writeCols);
    }

    private DataFileMeta createDataFileMeta(
            String fileName,
            long firstRowId,
            long rowCount,
            long maxSeq,
            long fileSize,
            long schemaId,
            List<String> writeCols) {
        return DataFileMeta.create(
                fileName,
                fileSize,
                rowCount,
                BinaryRow.EMPTY_ROW,
                BinaryRow.EMPTY_ROW,
                StatsTestUtils.newEmptySimpleStats(),
                StatsTestUtils.newEmptySimpleStats(),
                0,
                maxSeq,
                schemaId,
                0,
                Collections.emptyList(),
                Timestamp.fromEpochMillis(System.currentTimeMillis()),
                0L,
                null,
                FileSource.APPEND,
                null,
                null,
                firstRowId,
                writeCols,
                null);
    }

    private DataEvolutionCompactCoordinator.CompactPlanner planner(
            boolean compactBlob,
            boolean compactVector,
            long targetFileSize,
            long openFileCost,
            long compactMinFileNum) {
        return new DataEvolutionCompactCoordinator.CompactPlanner(
                compactBlob,
                compactVector,
                false,
                Long.MAX_VALUE,
                targetFileSize,
                targetFileSize,
                openFileCost,
                compactMinFileNum,
                schemaId -> {
                    throw new IllegalStateException(
                            "Schema fetcher is required for blob compaction.");
                },
                null,
                targetFileSize,
                null,
                null);
    }

    private DataEvolutionCompactCoordinator.CompactPlanner blobPlanner(
            long targetFileSize, long openFileCost, long compactMinFileNum, RowType rowType) {
        return blobPlanner(
                targetFileSize, openFileCost, compactMinFileNum, schemaId -> rowType, rowType);
    }

    private DataEvolutionCompactCoordinator.CompactPlanner blobPlanner(
            long targetFileSize,
            long openFileCost,
            long compactMinFileNum,
            LongFunction<RowType> schemaFetcher,
            RowType currentRowType) {
        return new DataEvolutionCompactCoordinator.CompactPlanner(
                true,
                false,
                false,
                Long.MAX_VALUE,
                targetFileSize,
                targetFileSize,
                openFileCost,
                compactMinFileNum,
                schemaFetcher,
                fieldIds(currentRowType),
                targetFileSize,
                null,
                null);
    }

    private DataEvolutionCompactCoordinator.CompactPlanner vectorStorePlanner(
            long targetFileSize, long openFileCost, long compactMinFileNum) {
        RowType rowType =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "vec", DataTypes.VECTOR(2, DataTypes.FLOAT())),
                                new DataField(2, "vec2", DataTypes.VECTOR(2, DataTypes.FLOAT())),
                                new DataField(
                                        3, "dropped", DataTypes.VECTOR(2, DataTypes.FLOAT()))));
        return new DataEvolutionCompactCoordinator.CompactPlanner(
                false,
                true,
                false,
                Long.MAX_VALUE,
                targetFileSize,
                targetFileSize,
                openFileCost,
                compactMinFileNum,
                schemaId -> rowType,
                null,
                targetFileSize,
                new HashSet<>(Arrays.asList(1, 2)),
                null);
    }

    private RowType rowType(DataField... fields) {
        return new RowType(Arrays.asList(fields));
    }

    private Set<Integer> fieldIds(RowType rowType) {
        Set<Integer> fieldIds = new HashSet<>();
        for (DataField field : rowType.getFields()) {
            fieldIds.add(field.id());
        }
        return fieldIds;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSerializerBasic(boolean partialRewrite) throws IOException {
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();

        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.parquet", 0L, 100L, 0, 1024),
                        createDataFileMeta(
                                "file2.parquet", partialRewrite ? 0L : 100L, 100L, 1, 1024));

        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW,
                        files,
                        Arrays.asList(new Range(0L, 49L), new Range(50L, 99L)),
                        partialRewrite);

        byte[] bytes = serializer.serialize(task);
        DataEvolutionCompactTask deserialized =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(deserialized).isEqualTo(task);
        assertThat(deserialized.type()).isEqualTo(DataEvolutionCompactTask.TaskType.NORMAL);
        assertThat(((DataEvolutionNormalCompactTask) deserialized).partialRewrite())
                .isEqualTo(partialRewrite);
    }

    @Test
    public void testSerializerMixedTaskModes() throws IOException {
        List<DataFileMeta> normalFiles =
                Arrays.asList(
                        createDataFileMeta("first.parquet", 0, 10, 1, 100),
                        createDataFileMeta("second.parquet", 0, 10, 2, 100));
        List<DataEvolutionCompactTask> tasks =
                Arrays.asList(
                        new DataEvolutionNormalCompactTask(
                                BinaryRow.EMPTY_ROW,
                                normalFiles,
                                Collections.singletonList(new Range(0, 4)),
                                false),
                        new DataEvolutionNormalCompactTask(
                                BinaryRow.EMPTY_ROW, normalFiles, Collections.emptyList(), true),
                        new DataEvolutionBlobCompactTask(
                                BinaryRow.EMPTY_ROW,
                                Arrays.asList(
                                        createDataFileMeta("first.blob", 0, 10, 1, 100),
                                        createDataFileMeta("second.blob", 0, 10, 2, 100))),
                        new DataEvolutionVectorCompactTask(
                                BinaryRow.EMPTY_ROW,
                                Arrays.asList(
                                        createDataFileMeta("first.vector.json", 0, 10, 1, 100),
                                        createDataFileMeta("second.vector.json", 0, 10, 2, 100))));
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();
        DataOutputSerializer output = new DataOutputSerializer(128);
        serializer.serializeList(tasks, output);
        List<DataEvolutionCompactTask> restored =
                serializer.deserializeList(
                        serializer.getVersion(),
                        new DataInputDeserializer(output.getCopyOfBuffer()));
        assertThat(restored).containsExactlyElementsOf(tasks);
    }

    @Test
    public void testPartialRewriteIsPartOfNormalTaskIdentity() {
        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("base.parquet", 0, 10, 1, 100),
                        createDataFileMeta("update.parquet", 0, 10, 2, 100));
        DataEvolutionNormalCompactTask full =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW, files, Collections.emptyList(), false);
        DataEvolutionNormalCompactTask partial =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW, files, Collections.emptyList(), true);
        assertThat(full).isNotEqualTo(partial);
        assertThat(partial).isNotEqualTo(full);
    }

    @Test
    public void testSerializerBlobTask() throws IOException {
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();

        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.blob", 0L, 100L, 0, 1024),
                        createDataFileMeta("file2.blob", 0L, 100L, 0, 1024));

        DataEvolutionCompactTask task =
                new DataEvolutionBlobCompactTask(BinaryRow.EMPTY_ROW, files);

        byte[] bytes = serializer.serialize(task);
        DataEvolutionCompactTask deserialized =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(deserialized).isEqualTo(task);
        assertThat(deserialized.type()).isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
    }

    @Test
    public void testSerializerBlobTaskWithDeletionFiles() throws IOException {
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();

        List<DataFileMeta> files =
                Collections.singletonList(createDataFileMeta("single.blob", 0L, 100L, 0, 1024));
        List<DataEvolutionBlobCompactTask.AnchorDeletionFile> deletionFiles =
                Arrays.asList(
                        new DataEvolutionBlobCompactTask.AnchorDeletionFile(
                                new Range(50L, 99L), new DeletionFile("index-2", 64L, 32L, 15L)),
                        new DataEvolutionBlobCompactTask.AnchorDeletionFile(
                                new Range(0L, 49L), new DeletionFile("index-1", 0L, 24L, 10L)));

        BinaryRow partition = BinaryRow.singleColumn(7);
        DataEvolutionBlobCompactTask task =
                new DataEvolutionBlobCompactTask(partition, files, deletionFiles);

        byte[] bytes = serializer.serialize(task);
        DataEvolutionCompactTask deserialized =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(deserialized).isEqualTo(task);
        assertThat(deserialized.type()).isEqualTo(DataEvolutionCompactTask.TaskType.BLOB);
        DataEvolutionBlobCompactTask blobTask = (DataEvolutionBlobCompactTask) deserialized;
        assertThat(blobTask.deletionFiles())
                .containsExactly(
                        new DataEvolutionBlobCompactTask.AnchorDeletionFile(
                                new Range(0L, 49L), new DeletionFile("index-1", 0L, 24L, 10L)),
                        new DataEvolutionBlobCompactTask.AnchorDeletionFile(
                                new Range(50L, 99L), new DeletionFile("index-2", 64L, 32L, 15L)));
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0d, -0.1d, 1.1d, Double.NaN, Double.POSITIVE_INFINITY})
    public void testBlobCompactionDeleteRatioThresholdValidation(double invalidRatio) {
        CoreOptions defaults = new CoreOptions(new Options());
        assertThat(defaults.blobCompactionRemoveDeletedPayloads()).isFalse();
        assertThat(defaults.blobCompactionDeleteRatioThreshold()).isEqualTo(0.2d);

        Options options = new Options();
        options.set(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD, invalidRatio);
        assertThatThrownBy(() -> new CoreOptions(options).blobCompactionDeleteRatioThreshold())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key());
    }

    @Test
    public void testAssignDeleteRowCountValidation() {
        DataFileMeta file = createDataFileMeta("file.blob", 0L, 100L, 0, 1024);
        assertThat(file.assignDeleteRowCount(0L).deleteRowCount()).contains(0L);
        assertThat(file.assignDeleteRowCount(100L).deleteRowCount()).contains(100L);
        assertThatThrownBy(() -> file.assignDeleteRowCount(-1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> file.assignDeleteRowCount(101L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testDvReclaimDoesNotDragLargeHealthyNeighborOverTargetSize() {
        RowType blobRowType = rowType(new DataField(1, "pic", DataTypes.BLOB()));
        long mb = 1024L * 1024L;
        long target = 64L * mb;

        // Case 1: healthy 58 MiB before shrunk 70->42 MiB (58+42 > 64) -> only D1 rewritten.
        List<ManifestEntry> entries1 =
                Arrays.asList(
                        makeEntry("n1.parquet", 0L, 100L, 100),
                        makeEntry("n2.parquet", 100L, 100L, 100),
                        makeBlobEntry("h1.blob", 0L, 100L, 58L * mb, "pic"),
                        makeBlobEntry("d1.blob", 100L, 100L, 70L * mb, "pic"));
        Map<String, DeletionFile> dvs1 =
                Collections.singletonMap("n2.parquet", new DeletionFile("dv-1", 0L, 16L, 40L));
        List<DataEvolutionCompactTask> blobTasks1 =
                blobTasksOnly(
                        blobDvPlanner(target, 2, dvs1, 0.3d, blobRowType).compactPlan(entries1));
        assertThat(blobTasks1).hasSize(1);
        assertThat(blobTasks1.get(0).compactBefore()).containsExactly(entries1.get(3).file());

        // Case 2: shrunk 70->42 MiB before healthy 58 MiB (42+58 > 64) -> only D1 rewritten.
        List<ManifestEntry> entries2 =
                Arrays.asList(
                        makeEntry("n1.parquet", 0L, 100L, 100),
                        makeEntry("n2.parquet", 100L, 100L, 100),
                        makeBlobEntry("d1.blob", 0L, 100L, 70L * mb, "pic"),
                        makeBlobEntry("h1.blob", 100L, 100L, 58L * mb, "pic"));
        Map<String, DeletionFile> dvs2 =
                Collections.singletonMap("n1.parquet", new DeletionFile("dv-2", 0L, 16L, 40L));
        List<DataEvolutionCompactTask> blobTasks2 =
                blobTasksOnly(
                        blobDvPlanner(target, 2, dvs2, 0.3d, blobRowType).compactPlan(entries2));
        assertThat(blobTasks2).hasSize(1);
        assertThat(blobTasks2.get(0).compactBefore()).containsExactly(entries2.get(2).file());

        // Case 3: healthy 58 MiB + fully-deleted 70->4 MiB floor + healthy 58 MiB -> [H1, D1]
        // flushed at 62 MiB, H2 is NOT dragged into a 120 MiB output.
        List<ManifestEntry> entries3 =
                Arrays.asList(
                        makeEntry("n1.parquet", 0L, 100L, 100),
                        makeEntry("n2.parquet", 100L, 100L, 100),
                        makeEntry("n3.parquet", 200L, 100L, 100),
                        makeBlobEntry("h1.blob", 0L, 100L, 58L * mb, "pic"),
                        makeBlobEntry("d1.blob", 100L, 100L, 70L * mb, "pic"),
                        makeBlobEntry("h2.blob", 200L, 100L, 58L * mb, "pic"));
        Map<String, DeletionFile> dvs3 =
                Collections.singletonMap("n2.parquet", new DeletionFile("dv-3", 0L, 16L, 100L));
        List<DataEvolutionCompactTask> blobTasks3 =
                blobTasksOnly(
                        blobDvPlanner(target, 2, dvs3, 0.3d, blobRowType).compactPlan(entries3));
        assertThat(blobTasks3).hasSize(1);
        assertThat(blobTasks3.get(0).compactBefore())
                .containsExactly(entries3.get(3).file(), entries3.get(4).file());

        // Case 4: two adjacent shrunk files (42 + 42 MiB) -> both need reclaim, merged in one pass.
        List<ManifestEntry> entries4 =
                Arrays.asList(
                        makeEntry("n1.parquet", 0L, 100L, 100),
                        makeEntry("n2.parquet", 100L, 100L, 100),
                        makeBlobEntry("d1.blob", 0L, 100L, 70L * mb, "pic"),
                        makeBlobEntry("d2.blob", 100L, 100L, 70L * mb, "pic"));
        Map<String, DeletionFile> dvs4 = new HashMap<>();
        dvs4.put("n1.parquet", new DeletionFile("dv-4a", 0L, 16L, 40L));
        dvs4.put("n2.parquet", new DeletionFile("dv-4b", 0L, 16L, 40L));
        List<DataEvolutionCompactTask> blobTasks4 =
                blobTasksOnly(
                        blobDvPlanner(target, 2, dvs4, 0.3d, blobRowType).compactPlan(entries4));
        assertThat(blobTasks4).hasSize(1);
        assertThat(blobTasks4.get(0).compactBefore())
                .containsExactly(entries4.get(2).file(), entries4.get(3).file());
    }

    @Test
    public void testFullyDeletedBlobFilesUseFourMiBEstimatedFloor() {
        RowType blobRowType = rowType(new DataField(1, "pic", DataTypes.BLOB()));
        long mb = 1024L * 1024L;
        List<ManifestEntry> entries = new ArrayList<>();
        Map<String, DeletionFile> dvs = new HashMap<>();
        // 10 adjacent 100%-deleted 64 MiB blob files with 16 MiB target -> 4 MiB floor per file
        // caps each task at 4 files: [4, 4, 2].
        for (int i = 0; i < 10; i++) {
            String normalName = "n" + i + ".parquet";
            entries.add(makeEntry(normalName, i * 100L, 100L, 100));
            entries.add(makeBlobEntry("d" + i + ".blob", i * 100L, 100L, 64L * mb, "pic"));
            dvs.put(normalName, new DeletionFile("dv-" + i, 0L, 16L, 100L));
        }

        List<DataEvolutionCompactTask> blobTasks =
                blobTasksOnly(
                        blobDvPlanner(16L * mb, 2, dvs, 0.3d, blobRowType).compactPlan(entries));
        assertThat(blobTasks).hasSize(3);
        assertThat(blobTasks.get(0).compactBefore()).hasSize(4);
        assertThat(blobTasks.get(1).compactBefore()).hasSize(4);
        assertThat(blobTasks.get(2).compactBefore()).hasSize(2);

        // Run 2: 10 already-purged tiny (1024 B) all-NULL files also respect the 4 MiB floor so
        // coalescing stays bounded at 4 files per task: [4, 4, 2].
        List<ManifestEntry> purgedEntries = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String normalName = "n" + i + ".parquet";
            purgedEntries.add(makeEntry(normalName, i * 100L, 100L, 100));
            ManifestEntry purgedBlob =
                    makeBlobEntry("p" + i + ".blob", i * 100L, 100L, 1024L, "pic");
            purgedEntries.add(
                    ManifestEntry.create(
                            purgedBlob.kind(),
                            purgedBlob.partition(),
                            purgedBlob.bucket(),
                            purgedBlob.totalBuckets(),
                            purgedBlob.file().assignDeleteRowCount(100L)));
        }
        List<DataEvolutionCompactTask> run2Tasks =
                blobTasksOnly(
                        blobDvPlanner(16L * mb, 2, dvs, 0.3d, blobRowType)
                                .compactPlan(purgedEntries));
        assertThat(run2Tasks).hasSize(3);
        assertThat(run2Tasks.get(0).compactBefore()).hasSize(4);
        assertThat(run2Tasks.get(1).compactBefore()).hasSize(4);
        assertThat(run2Tasks.get(2).compactBefore()).hasSize(2);
    }

    @Test
    public void testHighRowCountPurgedBlobFilesRespectIndexMemoryFloor() {
        RowType blobRowType = rowType(new DataField(1, "pic", DataTypes.BLOB()));
        long mb = 1024L * 1024L;
        long target = 32L * mb;
        long rowsPerFile = 2_000_000L; // 2M * 16 B = 32,000,000 B (~30.5 MiB) -> 2 files exceed 32M
        long hugeRowsPerFile = 2_097_152L; // 2^21 * 16 B = exact 32 MiB

        // Run 1: two adjacent 100%-deleted files with 32 MiB BlobFileMeta index footprint each ->
        // kept as two standalone tasks instead of merging into a 4M-row monster file.
        List<ManifestEntry> run1Entries =
                Arrays.asList(
                        makeEntry("n1.parquet", 0L, hugeRowsPerFile, 100),
                        makeEntry("n2.parquet", hugeRowsPerFile, hugeRowsPerFile, 100),
                        makeBlobEntry("d1.blob", 0L, hugeRowsPerFile, 64L * mb, "pic"),
                        makeBlobEntry(
                                "d2.blob", hugeRowsPerFile, hugeRowsPerFile, 64L * mb, "pic"));
        Map<String, DeletionFile> dvs = new HashMap<>();
        dvs.put("n1.parquet", new DeletionFile("dv-1", 0L, 16L, hugeRowsPerFile));
        dvs.put("n2.parquet", new DeletionFile("dv-2", 0L, 16L, hugeRowsPerFile));
        List<DataEvolutionCompactTask> run1Tasks =
                blobTasksOnly(
                        blobDvPlanner(target, 2, dvs, 0.3d, blobRowType).compactPlan(run1Entries));
        assertThat(run1Tasks).hasSize(2);
        assertThat(run1Tasks.get(0).compactBefore()).hasSize(1);
        assertThat(run1Tasks.get(1).compactBefore()).hasSize(1);

        // Run 2: already-purged tiny-on-disk all-NULL files with 32 MiB index footprint each must
        // NOT be merged back together on the next compaction pass.
        ManifestEntry purged1 = makeBlobEntry("p1.blob", 0L, hugeRowsPerFile, 1024L, "pic");
        ManifestEntry purged2 =
                makeBlobEntry("p2.blob", hugeRowsPerFile, hugeRowsPerFile, 1024L, "pic");
        List<ManifestEntry> run2Entries =
                Arrays.asList(
                        makeEntry("n1.parquet", 0L, hugeRowsPerFile, 100),
                        makeEntry("n2.parquet", hugeRowsPerFile, hugeRowsPerFile, 100),
                        ManifestEntry.create(
                                purged1.kind(),
                                purged1.partition(),
                                purged1.bucket(),
                                purged1.totalBuckets(),
                                purged1.file().assignDeleteRowCount(hugeRowsPerFile)),
                        ManifestEntry.create(
                                purged2.kind(),
                                purged2.partition(),
                                purged2.bucket(),
                                purged2.totalBuckets(),
                                purged2.file().assignDeleteRowCount(hugeRowsPerFile)));
        List<DataEvolutionCompactTask> run2Tasks =
                blobTasksOnly(
                        blobDvPlanner(target, 2, dvs, 0.3d, blobRowType).compactPlan(run2Entries));
        assertThat(run2Tasks).isEmpty();

        // Sanity check: slightly smaller row count (rowsPerFile * 16 < target) still allows
        // merging if combined within bounds.
        assertThat(rowsPerFile * 16L).isLessThan(target);
    }

    @Test
    public void testPreloadDeletionVectorsReusesInputStreamPerPhysicalDvFile(
            @TempDir java.nio.file.Path tempDir) throws IOException {
        RowType blobRowType = rowType(new DataField(1, "pic", DataTypes.BLOB()));
        long mb = 1024L * 1024L;
        java.nio.file.Path sharedDvPath = tempDir.resolve("index-shared-dv");
        List<DeletionFile> sharedDvs =
                writeSharedDvFile(
                        sharedDvPath,
                        new long[] {0L, 1L, 2L, 3L},
                        new long[] {0L, 1L, 2L, 3L},
                        new long[] {0L, 1L, 2L, 3L});

        // Case 1: 3 normal files (10 rows each), each contiguously covered by 2 aligned blob files
        // ([0..4] and [5..9]). Anchor-aligned evaluation uses index-manifest cardinality directly
        // without opening the physical DV file at all (openCount == 0).
        List<ManifestEntry> alignedEntries = new ArrayList<>();
        Map<String, DeletionFile> dvs = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            String normalName = "n" + i + ".parquet";
            long base = i * 10L;
            alignedEntries.add(makeEntry(normalName, base, 10L, 100));
            alignedEntries.add(makeBlobEntry("b" + i + "_a.blob", base, 5L, 64L * mb, "pic"));
            alignedEntries.add(makeBlobEntry("b" + i + "_b.blob", base + 5L, 5L, 64L * mb, "pic"));
            dvs.put(normalName, sharedDvs.get(i));
        }

        for (long minFileNum : new long[] {5L, 2L}) {
            AtomicInteger openCount = new AtomicInteger();
            FileIO countingFileIO =
                    new LocalFileIO() {
                        @Override
                        public SeekableInputStream newInputStream(Path path) throws IOException {
                            if (path.toString().equals(sharedDvPath.toString())) {
                                openCount.incrementAndGet();
                            }
                            return super.newInputStream(path);
                        }
                    };
            List<DataEvolutionCompactTask> blobTasks =
                    blobTasksOnly(
                            blobDvPlanner(
                                            64L * mb,
                                            minFileNum,
                                            dvs,
                                            0.3d,
                                            blobRowType,
                                            countingFileIO)
                                    .compactPlan(alignedEntries));
            assertThat(blobTasks).hasSize(3);
            assertThat(openCount.get()).isZero();
        }

        // Case 2: Non-aligned partial coverage (only [0..4] present under each 10-row normal file)
        // falls back to reading the physical DV bitmaps, and still reuses a single input stream per
        // physical DV file (openCount == 1).
        List<ManifestEntry> partialEntries = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String normalName = "n" + i + ".parquet";
            long base = i * 10L;
            partialEntries.add(makeEntry(normalName, base, 10L, 100));
            partialEntries.add(makeBlobEntry("b" + i + "_a.blob", base, 5L, 64L * mb, "pic"));
        }
        for (long minFileNum : new long[] {5L, 2L}) {
            AtomicInteger openCount = new AtomicInteger();
            FileIO countingFileIO =
                    new LocalFileIO() {
                        @Override
                        public SeekableInputStream newInputStream(Path path) throws IOException {
                            if (path.toString().equals(sharedDvPath.toString())) {
                                openCount.incrementAndGet();
                            }
                            return super.newInputStream(path);
                        }
                    };
            List<DataEvolutionCompactTask> blobTasks =
                    blobTasksOnly(
                            blobDvPlanner(
                                            64L * mb,
                                            minFileNum,
                                            dvs,
                                            0.3d,
                                            blobRowType,
                                            countingFileIO)
                                    .compactPlan(partialEntries));
            assertThat(blobTasks).hasSize(3);
            assertThat(openCount.get()).isEqualTo(1);
        }

        // Case 3: Already 100%-purged blob files must not open the physical DV file at all.
        List<ManifestEntry> fullyPurgedEntries = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String normalName = "n" + i + ".parquet";
            long base = i * 10L;
            fullyPurgedEntries.add(makeEntry(normalName, base, 10L, 100));
            ManifestEntry a = makeBlobEntry("b" + i + "_a.blob", base, 5L, 64L * mb, "pic");
            ManifestEntry b = makeBlobEntry("b" + i + "_b.blob", base + 5L, 5L, 64L * mb, "pic");
            fullyPurgedEntries.add(
                    ManifestEntry.create(
                            a.kind(),
                            a.partition(),
                            a.bucket(),
                            a.totalBuckets(),
                            a.file().assignDeleteRowCount(5L)));
            fullyPurgedEntries.add(
                    ManifestEntry.create(
                            b.kind(),
                            b.partition(),
                            b.bucket(),
                            b.totalBuckets(),
                            b.file().assignDeleteRowCount(5L)));
        }
        AtomicInteger purgedOpenCount = new AtomicInteger();
        FileIO purgedCountingFileIO =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.toString().equals(sharedDvPath.toString())) {
                            purgedOpenCount.incrementAndGet();
                        }
                        return super.newInputStream(path);
                    }
                };
        List<DataEvolutionCompactTask> purgedTasks =
                blobTasksOnly(
                        blobDvPlanner(64L * mb, 5L, dvs, 0.3d, blobRowType, purgedCountingFileIO)
                                .compactPlan(fullyPurgedEntries));
        assertThat(purgedTasks).isEmpty();
        assertThat(purgedOpenCount.get()).isZero();
    }

    @Test
    public void testAnchorAlignedGroupReclaimUsesMetadataAndConvergesWithoutPhysicalDvReads() {
        RowType blobRowType = rowType(new DataField(1, "pic", DataTypes.BLOB()));
        long mb = 1024L * 1024L;
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntry("n0.parquet", 0L, 10L, 20_000),
                        makeBlobEntry("b0.blob", 0L, 5L, 64L * mb, "pic"),
                        makeBlobEntry("b1.blob", 5L, 5L, 64L * mb, "pic"));
        // 2/10 = 20% group deletions, with fileIO == null to prove zero physical DV reads.
        Map<String, DeletionFile> dvs =
                Collections.singletonMap("n0.parquet", new DeletionFile("missing-dv", 0L, 16L, 2L));

        // Threshold 30% > 20% group ratio -> no tasks emitted and no physical DV access.
        assertThat(
                        blobTasksOnly(
                                blobDvPlanner(32L * mb, 5L, dvs, 0.3d, blobRowType)
                                        .compactPlan(entries)))
                .isEmpty();

        // Threshold 20% <= 20% group ratio -> both standalone files emitted for worker screening.
        List<DataEvolutionCompactTask> tasks =
                blobTasksOnly(
                        blobDvPlanner(32L * mb, 5L, dvs, 0.2d, blobRowType).compactPlan(entries));
        assertThat(tasks).hasSize(2);

        // Once b0 records deleteRowCount = 2 (sum purged == anchor cardinality 2), unpurged == 0 ->
        // zero tasks emitted on next plan.
        ManifestEntry purgedB0 =
                ManifestEntry.create(
                        entries.get(1).kind(),
                        entries.get(1).partition(),
                        entries.get(1).bucket(),
                        entries.get(1).totalBuckets(),
                        entries.get(1).file().assignDeleteRowCount(2L));
        List<ManifestEntry> afterPurge = Arrays.asList(entries.get(0), purgedB0, entries.get(2));
        assertThat(
                        blobTasksOnly(
                                blobDvPlanner(32L * mb, 5L, dvs, 0.2d, blobRowType)
                                        .compactPlan(afterPurge)))
                .isEmpty();
    }

    @Test
    public void testCompactPlannerBudgetEarlyStopPreservesAtomicBinsAndTracksUnprocessed() {
        RowType blobRowType = rowType(new DataField(1, "pic", DataTypes.BLOB()));
        long mb = 1024L * 1024L;

        // 4 oversized normal files (targetFileSize = 10_000, normal size = 20_000 -> 1 normal file
        // per bin). Normal 0 has 0% deletions (produces no tasks -> consumes 0 budget!). Normals
        // 1, 2, 3 each have 2 x 64 MiB blobs (128 MiB per bin) with 50% deletions.
        List<ManifestEntry> entries = new ArrayList<>();
        Map<String, DeletionFile> dvs = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            String normalName = "n" + i + ".parquet";
            long base = i * 10L;
            entries.add(makeEntry(normalName, base, 10L, 20_000));
            entries.add(makeBlobEntry("b" + i + "_0.blob", base, 5L, 64L * mb, "pic"));
            entries.add(makeBlobEntry("b" + i + "_1.blob", base + 5L, 5L, 64L * mb, "pic"));
            if (i > 0) {
                dvs.put(normalName, new DeletionFile("dv-" + i, 0L, 16L, 5L));
            }
        }

        DataEvolutionCompactCoordinator.CompactPlanner planner =
                blobDvPlanner(16L * mb, 5L, dvs, 0.3d, blobRowType);

        // Budget = 100 MiB: bin 0 produces 0 tasks (must NOT consume budget); bin 1 emits BOTH of
        // its 64 MiB blob tasks atomically (128 MiB >= 100 MiB) and stops before bins 2 & 3.
        DataEvolutionCompactCoordinator.CompactPlanResult partial =
                planner.compactPlanWithBudget(entries, 100L * mb);
        assertThat(partial.tasks).hasSize(2);
        assertThat(partial.tasks.get(0).compactBefore().get(0).fileName()).isEqualTo("b1_0.blob");
        assertThat(partial.tasks.get(1).compactBefore().get(0).fileName()).isEqualTo("b1_1.blob");
        assertThat(partial.hasUnprocessed).isTrue();

        // Budget = 300 MiB: bins 1, 2, 3 emit 384 MiB on the VERY LAST bin -> hasUnprocessed=false!
        DataEvolutionCompactCoordinator.CompactPlanResult exactEnd =
                planner.compactPlanWithBudget(entries, 300L * mb);
        assertThat(exactEnd.tasks).hasSize(6);
        assertThat(exactEnd.hasUnprocessed).isFalse();
    }

    private static List<DeletionFile> writeSharedDvFile(
            java.nio.file.Path path, long[]... deletedPositionsList) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        List<DeletionFile> result = new ArrayList<>();
        for (long[] deletedPositions : deletedPositionsList) {
            long offset = out.size();
            BitmapDeletionVector dv = new BitmapDeletionVector();
            for (long pos : deletedPositions) {
                dv.delete(pos);
            }
            byte[] bytes = DeletionVector.serializeToBytes(dv);
            out.write(bytes);
            result.add(
                    new DeletionFile(
                            path.toString(),
                            offset,
                            bytes.length - 8L,
                            (long) deletedPositions.length));
        }
        java.nio.file.Files.write(path, out.toByteArray());
        return result;
    }

    private DataEvolutionCompactCoordinator.CompactPlanner blobDvPlanner(
            long blobTargetFileSize,
            long compactMinFileNum,
            Map<String, DeletionFile> partitionDeletionFiles,
            double blobDeletionRatio,
            RowType currentRowType) {
        return blobDvPlanner(
                blobTargetFileSize,
                compactMinFileNum,
                partitionDeletionFiles,
                blobDeletionRatio,
                currentRowType,
                null);
    }

    private DataEvolutionCompactCoordinator.CompactPlanner blobDvPlanner(
            long blobTargetFileSize,
            long compactMinFileNum,
            Map<String, DeletionFile> partitionDeletionFiles,
            double blobDeletionRatio,
            RowType currentRowType,
            FileIO fileIO) {
        return new DataEvolutionCompactCoordinator.CompactPlanner(
                true,
                false,
                Long.MAX_VALUE,
                10_000L,
                blobTargetFileSize,
                1L,
                compactMinFileNum,
                schemaId -> currentRowType,
                fieldIds(currentRowType),
                10_000L,
                null,
                null,
                Collections.singletonMap(BinaryRow.EMPTY_ROW, partitionDeletionFiles),
                blobDeletionRatio,
                fileIO);
    }

    @Test
    public void testSpanningBlobSeesDeletionVectorsFromAllSpannedNormalFiles(
            @TempDir java.nio.file.Path tempDir) throws IOException {
        RowType blobRowType = rowType(new DataField(1, "pic", DataTypes.BLOB()));
        FileIO fileIO = LocalFileIO.create();
        DeletionFile dv1 = writeDvFile(tempDir.resolve("dv1"), 6L, 8L);
        DeletionFile dv2 = writeDvFile(tempDir.resolve("dv2"), 0L, 2L, 4L);

        // Two oversized normal files (compactMinFileNum = 5 -> triggerNormalFile == false) with
        // one blob file [5, 14] spanning both normal files.
        List<ManifestEntry> entries =
                Arrays.asList(
                        makeEntry("n1.parquet", 0L, 10L, 20_000),
                        makeEntry("n2.parquet", 10L, 10L, 20_000),
                        makeBlobEntry("span.blob", 5L, 10L, 600, "pic"));

        // Case 1: DVs on BOTH spanned normal files (2 in n1 + 3 in n2 = 5/10 >= 30%).
        Map<String, DeletionFile> bothDvs = new HashMap<>();
        bothDvs.put("n1.parquet", dv1);
        bothDvs.put("n2.parquet", dv2);
        List<DataEvolutionCompactTask> tasks1 =
                blobTasksOnly(
                        blobDvPlanner(512, 5, bothDvs, 0.3d, blobRowType, fileIO)
                                .compactPlan(entries));
        assertThat(tasks1).hasSize(1);
        DataEvolutionBlobCompactTask blobTask1 = (DataEvolutionBlobCompactTask) tasks1.get(0);
        assertThat(blobTask1.compactBefore()).containsExactly(entries.get(2).file());
        assertThat(blobTask1.deletionFiles())
                .containsExactly(
                        new DataEvolutionBlobCompactTask.AnchorDeletionFile(new Range(0L, 9L), dv1),
                        new DataEvolutionBlobCompactTask.AnchorDeletionFile(
                                new Range(10L, 19L), dv2));

        // Case 2: DV ONLY on the second spanned normal file (0 in n1 + 3 in n2 = 3/10 >= 30%).
        Map<String, DeletionFile> secondOnlyDv = Collections.singletonMap("n2.parquet", dv2);
        List<DataEvolutionCompactTask> tasks2 =
                blobTasksOnly(
                        blobDvPlanner(512, 5, secondOnlyDv, 0.3d, blobRowType, fileIO)
                                .compactPlan(entries));
        assertThat(tasks2).hasSize(1);
        DataEvolutionBlobCompactTask blobTask2 = (DataEvolutionBlobCompactTask) tasks2.get(0);
        assertThat(blobTask2.compactBefore()).containsExactly(entries.get(2).file());
        assertThat(blobTask2.deletionFiles())
                .containsExactly(
                        new DataEvolutionBlobCompactTask.AnchorDeletionFile(
                                new Range(10L, 19L), dv2));
    }

    private static DeletionFile writeDvFile(java.nio.file.Path path, long... deletedPositions)
            throws IOException {
        BitmapDeletionVector dv = new BitmapDeletionVector();
        for (long pos : deletedPositions) {
            dv.delete(pos);
        }
        byte[] bytes = DeletionVector.serializeToBytes(dv);
        java.nio.file.Files.write(path, bytes);
        return new DeletionFile(
                path.toString(), 0L, bytes.length - 8L, (long) deletedPositions.length);
    }

    private static List<DataEvolutionCompactTask> blobTasksOnly(
            List<DataEvolutionCompactTask> tasks) {
        return tasks.stream()
                .filter(task -> task.type() == DataEvolutionCompactTask.TaskType.BLOB)
                .collect(Collectors.toList());
    }

    @Test
    public void testSerializerVectorTask() throws IOException {
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();

        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.vector.json", 0L, 100L, 0, 1024),
                        createDataFileMeta("file2.vector.json", 100L, 100L, 0, 1024));

        DataEvolutionCompactTask task =
                new DataEvolutionVectorCompactTask(BinaryRow.EMPTY_ROW, files);

        byte[] bytes = serializer.serialize(task);
        DataEvolutionCompactTask deserialized =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(deserialized).isEqualTo(task);
        assertThat(deserialized.type()).isEqualTo(DataEvolutionCompactTask.TaskType.VECTOR);
    }

    @Test
    public void testVectorCompactTaskRejectsNonVectorFiles() {
        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.vector.json", 0L, 10L, 0, 1024),
                        createDataFileMeta("file2.parquet", 10L, 10L, 0, 1024));

        assertThatThrownBy(() -> new DataEvolutionVectorCompactTask(BinaryRow.EMPTY_ROW, files))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only contain vector-store files");
    }

    @Test
    public void testSerializerWithPartition() throws IOException {
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();

        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.parquet", 0L, 100L, 0, 1024),
                        createDataFileMeta("file2.parquet", 100L, 100L, 0, 1024));

        BinaryRow partition = BinaryRow.singleColumn(42);
        DataEvolutionCompactTask task =
                new DataEvolutionNormalCompactTask(
                        partition, files, Collections.emptyList(), false);

        byte[] bytes = serializer.serialize(task);
        DataEvolutionCompactTask deserialized =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(deserialized).isEqualTo(task);
        assertThat(deserialized.partition()).isEqualTo(partition);
    }

    @Test
    public void testNormalCompactTaskRejectsDisjointRowRanges() {
        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.parquet", 0L, 10L, 0, 1024),
                        createDataFileMeta("file2.parquet", 20L, 10L, 0, 1024));

        assertThatThrownBy(
                        () ->
                                new DataEvolutionNormalCompactTask(
                                        BinaryRow.EMPTY_ROW, files, Collections.emptyList(), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("contiguous row range");
    }

    @Test
    public void testInvalidPlannedOutputRangesAreRejected() {
        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.parquet", 0L, 10L, 0, 1024),
                        createDataFileMeta("file2.parquet", 10L, 20L, 0, 1024));

        // Must cover the whole input range [0, 29].
        assertThatThrownBy(
                        () ->
                                new DataEvolutionNormalCompactTask(
                                        BinaryRow.EMPTY_ROW,
                                        files,
                                        Collections.emptyList(),
                                        false,
                                        Collections.singletonList(new Range(0, 5))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cover");

        // Must be contiguous.
        assertThatThrownBy(
                        () ->
                                new DataEvolutionNormalCompactTask(
                                        BinaryRow.EMPTY_ROW,
                                        files,
                                        Collections.emptyList(),
                                        false,
                                        Arrays.asList(new Range(0, 5), new Range(7, 29))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("contiguous");

        // Must not cut a protected range.
        assertThatThrownBy(
                        () ->
                                new DataEvolutionNormalCompactTask(
                                        BinaryRow.EMPTY_ROW,
                                        files,
                                        Collections.singletonList(new Range(3, 12)),
                                        false,
                                        Arrays.asList(new Range(0, 9), new Range(10, 29))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("protected range");

        // A valid plan is accepted.
        assertThat(
                        new DataEvolutionNormalCompactTask(
                                        BinaryRow.EMPTY_ROW,
                                        files,
                                        Collections.emptyList(),
                                        false,
                                        Arrays.asList(new Range(0, 9), new Range(10, 29)))
                                .plannedOutputRanges())
                .containsExactly(new Range(0, 9), new Range(10, 29));
    }

    @Test
    public void testPlanNormalOutputRangesAtDedicatedBoundaries() {
        List<DataFileMeta> files =
                Collections.singletonList(createDataFileMeta("file.parquet", 100, 10, 0, 1000));
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW, files, Collections.emptyList(), false);
        assertThat(task.planOutputRanges(400))
                .containsExactly(new Range(100, 103), new Range(104, 107), new Range(108, 109));

        task =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW,
                        files,
                        Arrays.asList(
                                new Range(105, 107), new Range(103, 106), new Range(108, 109)),
                        false);
        // A cut after 103 lies inside overlapping dedicated files and moves to 107.
        // The adjacent dedicated file starting at 108 must not prevent this boundary.
        assertThat(task.planOutputRanges(400))
                .containsExactly(new Range(100, 107), new Range(108, 109));
        // A cut immediately before a dedicated file is also safe.
        assertThat(task.planOutputRanges(300))
                .containsExactly(new Range(100, 102), new Range(103, 107), new Range(108, 109));
    }

    @Test
    public void testPlanNormalOutputRangesUsesLogicalRowCountAcrossVersions() {
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW,
                        Arrays.asList(
                                createDataFileMeta("base.parquet", 100, 10, 0, 400),
                                createDataFileMeta("update.parquet", 100, 10, 1, 600)),
                        Collections.emptyList(),
                        false);
        assertThat(task.planOutputRanges(500))
                .containsExactly(new Range(100, 104), new Range(105, 109));
    }

    @Test
    public void testPlanNormalOutputRangesAvoidsSizeAndRowIdOverflow() {
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW,
                        Arrays.asList(
                                createDataFileMeta(
                                        "base.parquet", Long.MAX_VALUE - 10, 10, 0, Long.MAX_VALUE),
                                createDataFileMeta(
                                        "update.parquet",
                                        Long.MAX_VALUE - 10,
                                        10,
                                        1,
                                        Long.MAX_VALUE)),
                        Collections.emptyList(),
                        false);
        assertThat(task.planOutputRanges(Long.MAX_VALUE))
                .containsExactly(
                        new Range(Long.MAX_VALUE - 10, Long.MAX_VALUE - 6),
                        new Range(Long.MAX_VALUE - 5, Long.MAX_VALUE - 1));
        task =
                new DataEvolutionNormalCompactTask(
                        BinaryRow.EMPTY_ROW,
                        Collections.singletonList(
                                createDataFileMeta(
                                        "last.parquet", Long.MAX_VALUE - 9, 10, 0, Long.MAX_VALUE)),
                        Collections.emptyList(),
                        false);
        assertThat(task.planOutputRanges(Long.MAX_VALUE / 2))
                .containsExactly(
                        new Range(Long.MAX_VALUE - 9, Long.MAX_VALUE - 5),
                        new Range(Long.MAX_VALUE - 4, Long.MAX_VALUE));
    }

    @Test
    public void testSerializerMaterializeDeletionTask() throws IOException {
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();

        List<DataFileMeta> files =
                Arrays.asList(
                        createDataFileMeta("file1.parquet", 0L, 100L, 0, 1024),
                        createDataFileMeta("file2.parquet", 100L, 100L, 0, 1024));
        List<DeletionFile> deletionFiles =
                Arrays.asList(new DeletionFile("/tmp/dv", 1, 2, 3L), null);

        DataEvolutionCompactTask task =
                new DataEvolutionMaterializeDeletionCompactTask(
                        BinaryRow.EMPTY_ROW, files, deletionFiles);

        byte[] bytes = serializer.serialize(task);
        DataEvolutionCompactTask deserialized =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(deserialized).isEqualTo(task);
        assertThat(deserialized.type())
                .isEqualTo(DataEvolutionCompactTask.TaskType.MATERIALIZE_DELETION);
        assertThat(((DataEvolutionMaterializeDeletionCompactTask) deserialized).deletionFiles())
                .isEqualTo(deletionFiles);
    }
}
