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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.append.dataevolution.CompactCandidateRangeCollector.IGNORED_DEDICATED_FILE;
import static org.apache.paimon.append.dataevolution.CompactCandidateRangeCollector.NORMAL_FILE;
import static org.apache.paimon.append.dataevolution.CompactCandidateRangeCollector.UNKNOWN_DELETION_COUNT;
import static org.apache.paimon.append.dataevolution.CompactCandidateRangeCollector.VECTOR_FILE;
import static org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator.largeFileThreshold;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link CompactCandidateRangeCollector}. */
class CompactCandidateRangeCollectorTest {

    @Test
    void testSelectsOnlyNormalFileBinsWhichCanCompact() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);
        collector.add(0, NORMAL_FILE, 20L, 10L, 60L);
        collector.add(0, NORMAL_FILE, 30L, 10L, 60L);
        collector.add(0, NORMAL_FILE, 50L, 10L, 200L);

        assertThat(collector.usedWordCount()).isEqualTo(4 * 4);
        assertThat(finish(collector)).containsExactly("20-39:2");
        assertThat(collector.usedWordCount()).isZero();
        assertThat(collector.retainedWordCount()).isZero();
    }

    @Test
    void testSelectsSizeTriggeredBinsBelowMinimumFileCount() {
        CompactCandidateRangeCollector collector = collector(512L, 512L, 1L, 5L);
        for (int i = 0; i < 12; i++) {
            collector.add(0, NORMAL_FILE, i * 10L, 10L, 200L);
        }

        assertThat(finish(collector)).containsExactly("0-29:3", "30-59:3", "60-89:3", "90-119:3");
    }

    @Test
    void testSelectsSizeTriggeredColumnUpdatesBelowMinimumFileCount() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 5L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 80L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 30L);

        assertThat(finish(collector)).containsExactly("0-9:2");
    }

    @Test
    void testSizeTriggerUsesOpenFileCost() {
        CompactCandidateRangeCollector collector = collector(512L, 512L, 200L, 5L);
        for (int i = 0; i < 3; i++) {
            collector.add(0, NORMAL_FILE, i * 10L, 10L, 1L);
        }

        assertThat(finish(collector)).containsExactly("0-29:3");
    }

    @Test
    void testSizeTriggerRequiresMultipleNormalFilesAndExceedsTarget() {
        CompactCandidateRangeCollector collector = collector(512L, 512L, 1L, 5L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 513L);
        collector.add(0, IGNORED_DEDICATED_FILE, 0L, 10L, 1000L);
        collector.add(0, NORMAL_FILE, 10L, 10L, 256L);
        collector.add(0, NORMAL_FILE, 20L, 10L, 256L);

        assertThat(finish(collector)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(longs = {200L, Long.MAX_VALUE})
    void testSplittingDisablesSizeOnlyCandidates(long largeFileThreshold) {
        // An enabled split option can have a saturated threshold. It must still disable size-only
        // candidates, for both adjacent ranges and overlapping column versions.
        CompactCandidateRangeCollector collector =
                new CompactCandidateRangeCollector(
                        16, 100L, 100L, 1L, 5L, largeFileThreshold, true);
        collector.add(0, NORMAL_FILE, 0L, 10L, 60L);
        collector.add(0, NORMAL_FILE, 10L, 10L, 60L);
        collector.add(0, NORMAL_FILE, 30L, 10L, 60L);
        collector.add(0, NORMAL_FILE, 30L, 10L, 60L);

        assertThat(finish(collector)).isEmpty();
    }

    @Test
    void testSplitLargeFilesUsesPhysicalSizeAndIncludesColumnUpdates() {
        for (boolean enabled : new boolean[] {false, true}) {
            CompactCandidateRangeCollector collector =
                    new CompactCandidateRangeCollector(
                            16, 100L, 100L, 1000L, 10L, enabled ? 200L : Long.MAX_VALUE, enabled);
            collector.add(0, NORMAL_FILE, 0L, 10L, 199L);
            collector.add(0, NORMAL_FILE, 10L, 10L, 200L);
            collector.add(0, NORMAL_FILE, 20L, 10L, 201L);
            collector.add(0, NORMAL_FILE, 20L, 10L, 10L);
            collector.add(0, NORMAL_FILE, 30L, 10L, 201L);
            // Dedicated files never trigger normal-file splitting.
            collector.add(0, 3, 0L, 10L, 1000L);
            if (enabled) {
                assertThat(finish(collector)).containsExactly("20-29:2", "30-39:1");
            } else {
                assertThat(finish(collector)).containsExactly("20-29:2");
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"1.0,100", "1.15,115", "1.5,150", "3.0,300"})
    void testCustomLargeFileRatioUsesIndividualPhysicalFileSize(double ratio, long threshold) {
        CompactCandidateRangeCollector collector =
                new CompactCandidateRangeCollector(
                        16, 100L, 100L, 1000L, 10L, largeFileThreshold(100L, ratio), true);
        collector.add(0, NORMAL_FILE, 0L, 10L, threshold - 1);
        collector.add(0, NORMAL_FILE, 10L, 10L, threshold);
        collector.add(0, NORMAL_FILE, 20L, 10L, 10L);
        collector.add(0, NORMAL_FILE, 20L, 10L, threshold + 1);
        // Summed versions below the count threshold do not trigger merging while splitting is
        // enabled.
        collector.add(0, NORMAL_FILE, 30L, 10L, threshold * 3 / 4);
        collector.add(0, NORMAL_FILE, 30L, 10L, threshold * 3 / 4);
        collector.add(0, NORMAL_FILE, 40L, 10L, threshold + 1);
        collector.add(0, IGNORED_DEDICATED_FILE, 0L, 10L, 1000L);

        assertThat(finish(collector)).containsExactly("20-29:2", "40-49:1");
    }

    @Test
    void testSplitThresholdDoesNotOverflow() {
        CompactCandidateRangeCollector collector =
                new CompactCandidateRangeCollector(
                        16,
                        Long.MAX_VALUE,
                        100L,
                        1L,
                        2L,
                        largeFileThreshold(Long.MAX_VALUE, 2.0d),
                        true);
        collector.add(0, NORMAL_FILE, 0L, 10L, Long.MAX_VALUE);
        assertThat(finish(collector)).isEmpty();
    }

    @Test
    void testSelectsUpdatedFilesEvenWhenOneLogicalRangeExceedsTarget() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);

        assertThat(finish(collector)).containsExactly("0-9:2");
    }

    @Test
    void testDoesNotCompactNormalFilesAcrossPartitionsOrRowIdGaps() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 10L);
        collector.add(0, NORMAL_FILE, 20L, 10L, 10L);
        collector.add(1, NORMAL_FILE, 10L, 10L, 10L);

        assertThat(finish(collector)).isEmpty();
    }

    @Test
    void testSelectsContiguousSmallBlobFilesForSameField() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);
        collector.add(0, 3, 0L, 5L, 40L);
        collector.add(0, 3, 5L, 5L, 40L);

        assertThat(finish(collector)).containsExactly("0-9:3");
    }

    @Test
    void testSkipsBlobFilesFromDifferentFieldsOrAtTargetSize() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 20L, 200L);
        collector.add(0, 3, 0L, 10L, 40L);
        collector.add(0, 4, 10L, 10L, 40L);
        collector.add(0, 5, 0L, 10L, 100L);
        collector.add(0, 5, 10L, 10L, 100L);

        assertThat(finish(collector)).isEmpty();
    }

    @Test
    void testSelectsOverlappingBlobVersionsForSameField() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);
        collector.add(0, 3, 0L, 10L, 200L);
        collector.add(0, 3, 0L, 10L, 200L);

        assertThat(finish(collector)).containsExactly("0-9:3");
    }

    @Test
    void testVectorCandidatesAreScopedToOneNormalFileRange() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);
        collector.add(0, VECTOR_FILE, 0L, 10L, 200L);
        collector.add(0, VECTOR_FILE, 0L, 10L, 200L);
        collector.add(0, NORMAL_FILE, 20L, 10L, 200L);
        collector.add(0, VECTOR_FILE, 20L, 10L, 10L);

        assertThat(finish(collector)).containsExactly("0-9:3");
    }

    @Test
    void testSelectsUpdatedBlobFilesSpanningAdjacentNormalRanges() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);
        collector.add(0, NORMAL_FILE, 10L, 10L, 200L);
        collector.add(0, 3, 5L, 10L, 40L);
        collector.add(0, 3, 5L, 10L, 40L);

        assertThat(finish(collector)).containsExactly("0-9:3");
    }

    @Test
    void testAssociatesDedicatedFilesBeforeNormalFileAtSameStart() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, 3, 0L, 5L, 40L);
        collector.add(0, 3, 0L, 5L, 40L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);

        assertThat(finish(collector)).containsExactly("0-9:3");
    }

    @Test
    void testSelectsVectorFilesSpanningAdjacentNormalRanges() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 200L);
        collector.add(0, NORMAL_FILE, 10L, 10L, 200L);
        collector.add(0, VECTOR_FILE, 5L, 10L, 40L);
        collector.add(0, VECTOR_FILE, 5L, 10L, 40L);

        assertThat(finish(collector)).containsExactly("0-9:3");
    }

    @Test
    void testIgnoredDedicatedFileCanSpanAdjacentNormalRanges() {
        CompactCandidateRangeCollector collector = collector(100L, 100L, 1L, 2L);
        collector.add(0, NORMAL_FILE, 0L, 10L, 40L);
        collector.add(0, NORMAL_FILE, 10L, 10L, 40L);
        collector.add(0, IGNORED_DEDICATED_FILE, 5L, 10L, 40L);

        assertThat(finish(collector)).containsExactly("0-19:3");
    }

    @Test
    void testSelectsSingleLargeBlobFileWhenDeletionRatioReached() {
        // Below deletion ratio (29 / 100 < 0.3): skipped.
        CompactCandidateRangeCollector below = dvCollector(0.3d);
        below.add(0, NORMAL_FILE, 0L, 100L, 200L, 29L);
        below.add(0, 3, 0L, 100L, 200L, 0L);
        assertThat(below.usedWordCount()).isEqualTo(2 * 5);
        assertThat(finish(below)).isEmpty();

        // At deletion ratio (30 / 100 >= 0.3): selected even for a single large blob file.
        CompactCandidateRangeCollector reached = dvCollector(0.3d);
        reached.add(0, NORMAL_FILE, 0L, 100L, 200L, 30L);
        reached.add(0, 3, 0L, 100L, 200L, 0L);
        assertThat(finish(reached)).containsExactly("0-99:2");

        // Already purged (deleteRowCount == dvCount == 30): skipped, no loop.
        CompactCandidateRangeCollector purged = dvCollector(0.3d);
        purged.add(0, NORMAL_FILE, 0L, 100L, 200L, 30L);
        purged.add(0, 3, 0L, 100L, 200L, 30L);
        assertThat(finish(purged)).isEmpty();

        // Subsequent deletes evaluated against remaining live rows: (51 - 30) / (100 - 30) = 0.3.
        CompactCandidateRangeCollector rolling = dvCollector(0.3d);
        rolling.add(0, NORMAL_FILE, 0L, 100L, 200L, 51L);
        rolling.add(0, 3, 0L, 100L, 200L, 30L);
        assertThat(finish(rolling)).containsExactly("0-99:2");

        // Fully deleted and purged (liveBefore == 0): skipped.
        CompactCandidateRangeCollector fullyPurged = dvCollector(0.3d);
        fullyPurged.add(0, NORMAL_FILE, 0L, 100L, 200L, 100L);
        fullyPurged.add(0, 3, 0L, 100L, 200L, 100L);
        assertThat(finish(fullyPurged)).isEmpty();

        // Unknown DV cardinality conservatively passes unpurged blob files to phase 2.
        CompactCandidateRangeCollector unknownDv = dvCollector(0.3d);
        unknownDv.add(0, NORMAL_FILE, 0L, 100L, 200L, UNKNOWN_DELETION_COUNT);
        unknownDv.add(0, 3, 0L, 100L, 200L, 0L);
        assertThat(finish(unknownDv)).containsExactly("0-99:2");
    }

    @Test
    void testSpanningBlobWidensCandidateRangeForDvTracking() {
        // Without DV tracking, two large normal files with a single spanning blob emit no range.
        CompactCandidateRangeCollector noDv = collector(100L, 100L, 1L, 5L);
        noDv.add(0, NORMAL_FILE, 0L, 10L, 200L);
        noDv.add(0, 3, 5L, 10L, 200L);
        noDv.add(0, NORMAL_FILE, 10L, 10L, 200L);
        assertThat(finish(noDv)).isEmpty();

        // With DV tracking, the spanning blob widens the candidate range to cover the spanned
        // normal file [10, 19] so Phase 2 loads anchor DVs for both normal files.
        CompactCandidateRangeCollector withDv = dvCollector(0.3d);
        withDv.add(0, NORMAL_FILE, 0L, 10L, 200L, 0L);
        withDv.add(0, 3, 5L, 10L, 200L, 0L);
        withDv.add(0, NORMAL_FILE, 10L, 10L, 200L, 5L);
        assertThat(finish(withDv)).containsExactly("0-14:2");
    }

    @Test
    void testHighRowCountPurgedBlobFilesActAsBarriersInPhaseOne() {
        long target = 32L * 1024L * 1024L;
        long hugeRowsPerFile = 2_097_152L; // 2^21 * 16 B == 32 MiB

        // Two adjacent 1024-byte already-purged files whose BlobFileMeta footprint reaches target
        // must not trigger a false-positive Phase 1 candidate range.
        CompactCandidateRangeCollector purged =
                new CompactCandidateRangeCollector(
                        16, 100L, target, 1L, 5L, Long.MAX_VALUE, false, true, 0.3d);
        purged.add(0, NORMAL_FILE, 0L, hugeRowsPerFile * 2L, 200L, hugeRowsPerFile * 2L);
        purged.add(0, 3, 0L, hugeRowsPerFile, 1024L, hugeRowsPerFile);
        purged.add(0, 3, hugeRowsPerFile, hugeRowsPerFile, 1024L, hugeRowsPerFile);
        assertThat(finish(purged)).isEmpty();

        // Non-purged small files with the same file size still trigger normal small-file merging.
        CompactCandidateRangeCollector unpurged =
                new CompactCandidateRangeCollector(
                        16, 100L, target, 1L, 5L, Long.MAX_VALUE, false, true, 0.3d);
        unpurged.add(0, NORMAL_FILE, 0L, hugeRowsPerFile * 2L, 200L, 0L);
        unpurged.add(0, 3, 0L, hugeRowsPerFile, 1024L, 0L);
        unpurged.add(0, 3, hugeRowsPerFile, hugeRowsPerFile, 1024L, 0L);
        assertThat(finish(unpurged)).containsExactly("0-" + (hugeRowsPerFile * 2L - 1L) + ":3");
    }

    @Test
    void testAlignedMultiBlobFilesUseGroupRatioInPhaseOneWithoutFalsePositives() {
        // 5 aligned 20-row blob files covering normal [0..99] with 10 deleted rows (10% group
        // ratio, 50% of a single blob):
        // - Threshold 15% > 10% group ratio -> rejected cleanly in Phase 1 (no false positive).
        CompactCandidateRangeCollector belowGroupRatio = dvCollector(0.15d);
        belowGroupRatio.add(0, NORMAL_FILE, 0L, 100L, 200L, 10L);
        for (int i = 0; i < 5; i++) {
            belowGroupRatio.add(0, 3, i * 20L, 20L, 200L, 0L);
        }
        assertThat(finish(belowGroupRatio)).isEmpty();

        // - Threshold 10% <= 10% group ratio -> selected.
        CompactCandidateRangeCollector meetsGroupRatio = dvCollector(0.10d);
        meetsGroupRatio.add(0, NORMAL_FILE, 0L, 100L, 200L, 10L);
        for (int i = 0; i < 5; i++) {
            meetsGroupRatio.add(0, 3, i * 20L, 20L, 200L, 0L);
        }
        assertThat(finish(meetsGroupRatio)).containsExactly("0-99:6");

        // Partial/non-aligned coverage (only [0..19] present on [0..99]) conservatively retains
        // the minLiveBefore bound (10 / 20 = 50% >= 15%) for Phase 2 fallback DV evaluation.
        CompactCandidateRangeCollector partialCoverage = dvCollector(0.15d);
        partialCoverage.add(0, NORMAL_FILE, 0L, 100L, 200L, 10L);
        partialCoverage.add(0, 3, 0L, 20L, 200L, 0L);
        assertThat(finish(partialCoverage)).containsExactly("0-99:2");
    }

    private CompactCandidateRangeCollector dvCollector(double deletionRatio) {
        return new CompactCandidateRangeCollector(
                16, 100L, 100L, 1L, 5L, Long.MAX_VALUE, false, true, deletionRatio);
    }

    private CompactCandidateRangeCollector collector(
            long targetFileSize,
            long blobTargetFileSize,
            long openFileCost,
            long compactMinFileNum) {
        return new CompactCandidateRangeCollector(
                16,
                targetFileSize,
                blobTargetFileSize,
                openFileCost,
                compactMinFileNum,
                Long.MAX_VALUE,
                false);
    }

    private List<String> finish(CompactCandidateRangeCollector collector) {
        List<String> candidates = new ArrayList<>();
        collector.finish(
                (start, end, fileCount) -> candidates.add(start + "-" + end + ":" + fileCount));
        return candidates;
    }
}
