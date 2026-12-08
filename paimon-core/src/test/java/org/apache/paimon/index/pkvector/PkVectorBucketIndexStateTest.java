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

package org.apache.paimon.index.pkvector;

import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceFile;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for {@link PkVectorBucketIndexState}. */
class PkVectorBucketIndexStateTest {

    @Test
    void testDerivesAnnCoverage() {
        IndexFileMeta ann = segment("ann", "data-1", "test-vector-ann");

        PkVectorBucketIndexState state =
                new PkVectorBucketIndexState(7, "test-vector-ann", Collections.singletonList(ann));

        assertThat(state.vectorFieldId()).isEqualTo(7);
        assertThat(state.annSegments()).extracting(IndexFileMeta::fileName).containsExactly("ann");
        assertThat(state.sourceFileToAnnSegment()).containsOnlyKeys("data-1");
    }

    @Test
    void testRejectsDuplicateAnnSource() {
        assertThatThrownBy(
                        () ->
                                new PkVectorBucketIndexState(
                                        7,
                                        "test-vector-ann",
                                        java.util.Arrays.asList(
                                                segment("ann-1", "data", "test-vector-ann"),
                                                segment("ann-2", "data", "test-vector-ann"))))
                .hasMessageContaining("both ANN segments");
    }

    @Test
    void testRejectsDifferentIndexType() {
        assertThatThrownBy(
                        () ->
                                new PkVectorBucketIndexState(
                                        7,
                                        "test-vector-ann",
                                        Collections.singletonList(
                                                segment("ann", "data", "other-vector-ann"))))
                .hasMessageContaining("different index type");
    }

    @Test
    void testEmptyPayloadsProduceEmptyState() {
        PkVectorBucketIndexState state =
                new PkVectorBucketIndexState(7, "test-vector-ann", Collections.emptyList());

        assertThat(state.vectorFieldId()).isEqualTo(7);
        assertThat(state.annSegments()).isEmpty();
    }

    @Test
    void testAllowsPrunedSourceSubsetOnlyWhenEnabled() {
        IndexFileMeta ann =
                segment(
                        "ann-l5",
                        5,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-1", 10),
                                new PrimaryKeyIndexSourceFile("data-2", 20)),
                        "test-vector-ann");
        List<DataFileMeta> prunedActive = Collections.singletonList(compactedFile("data-2", 20, 5));

        PkVectorBucketIndexState strictState =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7, "test-vector-ann", prunedActive, Collections.singletonList(ann));
        assertThat(strictState.annSegments()).isEmpty();
        assertThat(strictState.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l5");

        PkVectorBucketIndexState filteredState =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7, "test-vector-ann", prunedActive, Collections.singletonList(ann), true);
        assertThat(filteredState.annSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l5");
        assertThat(filteredState.staleSegments()).isEmpty();
    }

    @Test
    void testPrunedSourceMatchingRejectsMissingFileOrRowCountMismatch() {
        IndexFileMeta ann =
                segment(
                        "ann-l5",
                        5,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-1", 10),
                                new PrimaryKeyIndexSourceFile("data-2", 20)),
                        "test-vector-ann");

        PkVectorBucketIndexState missingFile =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        Arrays.asList(
                                compactedFile("data-2", 20, 5), compactedFile("data-3", 5, 5)),
                        Collections.singletonList(ann),
                        true);
        assertThat(missingFile.annSegments()).isEmpty();
        assertThat(missingFile.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l5");

        PkVectorBucketIndexState wrongRowCount =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        Collections.singletonList(compactedFile("data-2", 21, 5)),
                        Collections.singletonList(ann),
                        true);
        assertThat(wrongRowCount.annSegments()).isEmpty();
        assertThat(wrongRowCount.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l5");

        IndexFileMeta outOfOrderEqual =
                segment(
                        "ann-l5-ba",
                        5,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-2", 20),
                                new PrimaryKeyIndexSourceFile("data-1", 10)),
                        "test-vector-ann");
        PkVectorBucketIndexState reorderedEqual =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        Arrays.asList(
                                compactedFile("data-1", 10, 5), compactedFile("data-2", 20, 5)),
                        Collections.singletonList(outOfOrderEqual),
                        true);
        assertThat(reorderedEqual.annSegments()).isEmpty();
        assertThat(reorderedEqual.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l5-ba");

        IndexFileMeta outOfOrderSuperset =
                segment(
                        "ann-l5-cb",
                        5,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-3", 5),
                                new PrimaryKeyIndexSourceFile("data-2", 20)),
                        "test-vector-ann");
        PkVectorBucketIndexState reorderedSuperset =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        Collections.singletonList(compactedFile("data-2", 20, 5)),
                        Collections.singletonList(outOfOrderSuperset),
                        true);
        assertThat(reorderedSuperset.annSegments()).isEmpty();
        assertThat(reorderedSuperset.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l5-cb");
    }

    @Test
    void testPrunedSourceMatchingPrefersExactMatchAndRejectsAmbiguousSupersets() {
        IndexFileMeta oldSuperset =
                segment(
                        "ann-old",
                        5,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-1", 10),
                                new PrimaryKeyIndexSourceFile("data-2", 20)),
                        "test-vector-ann");
        IndexFileMeta exactMatch =
                segment(
                        "ann-exact",
                        5,
                        Collections.singletonList(new PrimaryKeyIndexSourceFile("data-2", 20)),
                        "test-vector-ann");
        IndexFileMeta secondSuperset =
                segment(
                        "ann-other",
                        5,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-2", 20),
                                new PrimaryKeyIndexSourceFile("data-3", 30)),
                        "test-vector-ann");
        List<DataFileMeta> prunedActive = Collections.singletonList(compactedFile("data-2", 20, 5));

        PkVectorBucketIndexState prefersExact =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        prunedActive,
                        Arrays.asList(oldSuperset, exactMatch),
                        true);
        assertThat(prefersExact.annSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-exact");
        assertThat(prefersExact.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-old");

        PkVectorBucketIndexState ambiguous =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        prunedActive,
                        Arrays.asList(oldSuperset, secondSuperset),
                        true);
        assertThat(ambiguous.annSegments()).isEmpty();
        assertThat(ambiguous.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactlyInAnyOrder("ann-old", "ann-other");
    }

    @Test
    void testCrossLevelUpgradeIsNotTreatedAsPrunedSource() {
        IndexFileMeta oldLevel1 =
                segment(
                        "ann-l1-old",
                        1,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-a", 10),
                                new PrimaryKeyIndexSourceFile("data-b", 20)),
                        "test-vector-ann");
        IndexFileMeta newLevel2 =
                segment(
                        "ann-l2-new",
                        2,
                        Collections.singletonList(new PrimaryKeyIndexSourceFile("data-b", 20)),
                        "test-vector-ann");
        List<DataFileMeta> upgradedActive =
                Arrays.asList(compactedFile("data-a", 10, 1), compactedFile("data-b", 20, 2));

        PkVectorBucketIndexState withNewLevel2 =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        upgradedActive,
                        Arrays.asList(oldLevel1, newLevel2),
                        true);
        assertThat(withNewLevel2.annSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l2-new");
        assertThat(withNewLevel2.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l1-old");

        PkVectorBucketIndexState withoutNewLevel2 =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        upgradedActive,
                        Collections.singletonList(oldLevel1),
                        true);
        assertThat(withoutNewLevel2.annSegments()).isEmpty();
        assertThat(withoutNewLevel2.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l1-old");

        IndexFileMeta prunedOverlapLevel2 =
                segment(
                        "ann-l2-bc",
                        2,
                        Arrays.asList(
                                new PrimaryKeyIndexSourceFile("data-b", 20),
                                new PrimaryKeyIndexSourceFile("data-c", 30)),
                        "test-vector-ann");
        List<DataFileMeta> prunedUpgradedActive =
                Arrays.asList(compactedFile("data-a", 10, 1), compactedFile("data-c", 30, 2));

        PkVectorBucketIndexState prunedOverlap =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        prunedUpgradedActive,
                        Arrays.asList(oldLevel1, prunedOverlapLevel2),
                        true);
        assertThat(prunedOverlap.annSegments()).isEmpty();
        assertThat(prunedOverlap.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactlyInAnyOrder("ann-l1-old", "ann-l2-bc");

        DataFileMeta level0File = mock(DataFileMeta.class);
        when(level0File.fileName()).thenReturn("data-b");
        when(level0File.rowCount()).thenReturn(20L);
        when(level0File.level()).thenReturn(0);
        when(level0File.fileSource()).thenReturn(Optional.of(FileSource.APPEND));
        PkVectorBucketIndexState activeAtLevel0 =
                PkVectorBucketIndexState.fromActiveDataFiles(
                        7,
                        "test-vector-ann",
                        Arrays.asList(compactedFile("data-a", 10, 1), level0File),
                        Collections.singletonList(oldLevel1),
                        true);
        assertThat(activeAtLevel0.annSegments()).isEmpty();
        assertThat(activeAtLevel0.staleSegments())
                .extracting(IndexFileMeta::fileName)
                .containsExactly("ann-l1-old");
    }

    private static DataFileMeta compactedFile(String fileName, long rowCount, int level) {
        DataFileMeta file = mock(DataFileMeta.class);
        when(file.fileName()).thenReturn(fileName);
        when(file.rowCount()).thenReturn(rowCount);
        when(file.level()).thenReturn(level);
        when(file.fileSource()).thenReturn(Optional.of(FileSource.COMPACT));
        return file;
    }

    private static IndexFileMeta segment(
            String segmentFileName, String sourceFileName, String indexType) {
        return segment(
                segmentFileName,
                1,
                Collections.singletonList(new PrimaryKeyIndexSourceFile(sourceFileName, 10)),
                indexType);
    }

    private static IndexFileMeta segment(
            String segmentFileName,
            int level,
            List<PrimaryKeyIndexSourceFile> sourceFiles,
            String indexType) {
        long rowCount = sourceFiles.stream().mapToLong(PrimaryKeyIndexSourceFile::rowCount).sum();
        byte[] sourceMeta = new PrimaryKeyIndexSourceMeta(level, sourceFiles).serialize();
        return new IndexFileMeta(
                indexType,
                segmentFileName,
                100,
                rowCount,
                new GlobalIndexMeta(0, rowCount, 7, null, new byte[] {1}, sourceMeta),
                null);
    }
}
