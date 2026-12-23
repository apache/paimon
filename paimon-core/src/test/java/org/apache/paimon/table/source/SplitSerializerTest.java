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

import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileTestUtils;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.utils.CompatibilityUtils;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link SplitSerializer}. */
public class SplitSerializerTest {

    private static final String GENERATE_GOLDEN_FILES_PROPERTY = "generateSplitGoldenFiles";
    private static final String RESOURCE_PREFIX = "compatibility/";

    @Test
    public void testRoundTrip() throws IOException {
        for (GoldenCase goldenCase : goldenCases()) {
            Split actual = SplitSerializer.deserialize(SplitSerializer.serialize(goldenCase.split));
            assertSplitEquals(goldenCase.split, actual);
        }
    }

    @Test
    public void testGoldenFiles() throws IOException {
        boolean generateGoldenFiles =
                Boolean.parseBoolean(
                        System.getProperties().getProperty(GENERATE_GOLDEN_FILES_PROPERTY));
        for (GoldenCase goldenCase : goldenCases()) {
            byte[] actual = SplitSerializer.serialize(goldenCase.split);
            if (generateGoldenFiles) {
                CompatibilityUtils.writeCompatibilityFile(goldenCase.fileName, actual);
            } else {
                assertThat(actual).isEqualTo(readGoldenFile(goldenCase.fileName));
            }
            assertSplitEquals(goldenCase.split, SplitSerializer.deserialize(actual));
        }
    }

    @Test
    public void testGuardedDataSplitPinsReferencesAcrossSerialization() throws Exception {
        IndexFileMeta guard = guard("guard-data");
        List<IndexFileMeta> guards = new ArrayList<>(Collections.singletonList(guard));
        DataSplit split = dataSplit(guards);
        guards.clear();

        assertThat(split.deleteOrderingGuards()).containsExactly(guard);
        assertThat(split.rawConvertible()).isFalse();
        assertThat(split.mergedRowCount()).isEmpty();
        for (DataSplit restored :
                Arrays.asList(
                        (DataSplit) SplitSerializer.deserialize(SplitSerializer.serialize(split)),
                        InstantiationUtil.clone(split))) {
            assertThat(restored).isEqualTo(split);
            assertThat(restored.deleteOrderingGuards()).containsExactly(guard);
            assertThat(restored.rawConvertible()).isFalse();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "true,false,false",
        "true,false,true",
        "false,true,false",
        "false,true,true",
        "true,true,false",
        "true,true,true"
    })
    public void testGuardedIncrementalSplitPinsBothEndpoints(
            boolean guardedBefore, boolean guardedAfter, boolean streaming) throws Exception {
        IndexFileMeta beforeGuard = guard("guard-before");
        IndexFileMeta afterGuard = guard("guard-after");
        List<IndexFileMeta> expectedBefore =
                guardedBefore ? Collections.singletonList(beforeGuard) : Collections.emptyList();
        List<IndexFileMeta> expectedAfter =
                guardedAfter ? Collections.singletonList(afterGuard) : Collections.emptyList();
        List<IndexFileMeta> beforeGuards = new ArrayList<>(expectedBefore);
        List<IndexFileMeta> afterGuards = new ArrayList<>(expectedAfter);
        IncrementalSplit ordinary = incrementalSplit();
        IncrementalSplit split =
                new IncrementalSplit(
                        ordinary.snapshotId(),
                        ordinary.partition(),
                        ordinary.bucket(),
                        ordinary.totalBuckets(),
                        ordinary.beforeFiles(),
                        ordinary.beforeDeletionFiles(),
                        ordinary.afterFiles(),
                        ordinary.afterDeletionFiles(),
                        streaming,
                        beforeGuards,
                        afterGuards);
        beforeGuards.clear();
        afterGuards.clear();

        for (IncrementalSplit restored :
                Arrays.asList(
                        (IncrementalSplit)
                                SplitSerializer.deserialize(SplitSerializer.serialize(split)),
                        InstantiationUtil.clone(split))) {
            assertThat(restored).isEqualTo(split);
            assertThat(restored.beforeDeleteOrderingGuards()).isEqualTo(expectedBefore);
            assertThat(restored.afterDeleteOrderingGuards()).isEqualTo(expectedAfter);
        }
    }

    @Test
    public void testFallbackSplitImplSerializeAndDeserialize() throws IOException {
        FallbackReadFileStoreTable.FallbackSplitImpl split = fallbackSplit();

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        split.serialize(new DataOutputViewStreamWrapper(out));
        FallbackReadFileStoreTable.FallbackSplitImpl deserialized =
                FallbackReadFileStoreTable.FallbackSplitImpl.deserialize(
                        new DataInputDeserializer(out.toByteArray()));

        assertFallbackSplitEquals(split, deserialized);
    }

    @Test
    public void testFallbackSplitImplJavaSerializeAndDeserialize() throws Exception {
        FallbackReadFileStoreTable.FallbackSplitImpl split = fallbackSplit();

        byte[] bytes = InstantiationUtil.serializeObject(split);
        FallbackReadFileStoreTable.FallbackSplitImpl deserialized =
                InstantiationUtil.deserializeObject(bytes, getClass().getClassLoader());

        assertFallbackSplitEquals(split, deserialized);
    }

    private static byte[] readGoldenFile(String fileName) throws IOException {
        try (InputStream in =
                SplitSerializerTest.class
                        .getClassLoader()
                        .getResourceAsStream(RESOURCE_PREFIX + fileName)) {
            return IOUtils.readFully(in, false);
        }
    }

    private static List<GoldenCase> goldenCases() {
        List<GoldenCase> cases = new ArrayList<>();
        DataSplit dataSplit = dataSplit();
        IncrementalSplit incrementalSplit = incrementalSplit();
        IndexedSplit indexedSplit = indexedSplit(dataSplit);
        ChainSplit chainSplit = chainSplit();
        QueryAuthSplit queryAuthSplit = queryAuthSplit(dataSplit);
        FallbackReadFileStoreTable.FallbackDataSplit fallbackDataSplit =
                (FallbackReadFileStoreTable.FallbackDataSplit)
                        FallbackReadFileStoreTable.toFallbackSplit(dataSplit, true);
        FallbackReadFileStoreTable.FallbackSplitImpl fallbackSplit = fallbackSplit();

        cases.add(new GoldenCase("split-v1-data", dataSplit));
        cases.add(new GoldenCase("split-v1-incremental", incrementalSplit));
        cases.add(new GoldenCase("split-v1-indexed", indexedSplit));
        cases.add(new GoldenCase("split-v1-chain", chainSplit));
        cases.add(new GoldenCase("split-v1-query-auth", queryAuthSplit));
        cases.add(new GoldenCase("split-v1-fallback-data", fallbackDataSplit));
        cases.add(new GoldenCase("split-v1-fallback", fallbackSplit));
        return cases;
    }

    private static DataSplit dataSplit() {
        return dataSplit(Collections.emptyList());
    }

    private static DataSplit dataSplit(List<IndexFileMeta> guards) {
        List<DataFileMeta> files =
                Arrays.asList(
                        dataFile("file-a", 0, 1, 10, 100L), dataFile("file-b", 1, 11, 20, 200L));
        List<DeletionFile> deletionFiles =
                Arrays.asList(null, new DeletionFile("dv/file-b", 2L, 10L, 3L));
        return DataSplit.builder()
                .withSnapshot(42L)
                .withPartition(DataFileTestUtils.row(2026, 7))
                .withBucket(3)
                .withTotalBuckets(8)
                .withBucketPath("dt=20260706/bucket-3")
                .withDataFiles(files)
                .withDataDeletionFiles(deletionFiles)
                .withDeleteOrderingGuards(guards)
                .rawConvertible(true)
                .build();
    }

    private static IndexFileMeta guard(String fileName) {
        return new IndexFileMeta("DELETE_ORDERING_GUARD", fileName, 128L, 2L, null, null, null);
    }

    private static IncrementalSplit incrementalSplit() {
        List<DataFileMeta> before =
                Collections.singletonList(dataFile("before-file", 0, 1, 5, 10L));
        List<DataFileMeta> after = Collections.singletonList(dataFile("after-file", 0, 6, 12, 20L));
        return new IncrementalSplit(
                43L,
                DataFileTestUtils.row(2026, 8),
                4,
                8,
                before,
                Collections.singletonList(new DeletionFile("dv/before", 0L, 7L, null)),
                after,
                Collections.singletonList(new DeletionFile("dv/after", 1L, 9L, 2L)),
                true);
    }

    @Test
    void testRowDiffSplitIdentity() throws IOException {
        IndexedSplit end = indexedSplit(dataSplit());
        List<Split> before = Collections.singletonList(end);
        Set<String> extra = Collections.singleton(end.dataSplit().dataFiles().get(1).fileName());
        RowDiffSplit split = new RowDiffSplit(end, before, 1, new int[] {0}, extra);
        assertThat(SplitSerializer.deserialize(SplitSerializer.serialize(split)))
                .isEqualTo(split)
                .hasSameHashCodeAs(split);
        assertThat(split)
                .isNotEqualTo(
                        new RowDiffSplit(end, before, 1, new int[] {0}, Collections.emptySet()))
                .isNotEqualTo(
                        new RowDiffSplit(end, Collections.emptyList(), 1, new int[] {0}, extra))
                .isNotEqualTo(new RowDiffSplit(end, before, 2, new int[] {0}, extra))
                .isNotEqualTo(new RowDiffSplit(end, before, 1, new int[] {1}, extra));
    }

    private static IndexedSplit indexedSplit(DataSplit dataSplit) {
        return new IndexedSplit(
                dataSplit,
                Arrays.asList(new Range(1L, 4L), new Range(11L, 13L)),
                new float[] {0.5f, 0.25f, 0.125f});
    }

    private static ChainSplit chainSplit() {
        DataSplit left = dataSplit();
        DataSplit right =
                DataSplit.builder()
                        .withSnapshot(44L)
                        .withPartition(DataFileTestUtils.row(2026, 9))
                        .withBucket(5)
                        .withTotalBuckets(8)
                        .withBucketPath("dt=20260707/bucket-5")
                        .withDataFiles(
                                Collections.singletonList(dataFile("chain-file", 0, 21, 30, 300L)))
                        .withDataDeletionFiles(
                                Collections.singletonList(
                                        new DeletionFile("deletion_file", 100, 22, null)))
                        .rawConvertible(false)
                        .build();
        Map<String, String> fileBucketPathMapping = new LinkedHashMap<>();
        Map<String, String> fileBranchMapping = new LinkedHashMap<>();
        List<DeletionFile> deletionFiles = new ArrayList<>();
        List<DataFileMeta> files = new ArrayList<>();
        for (DataSplit split : Arrays.asList(left, right)) {
            Optional<List<DeletionFile>> deletionFilesOpt = split.deletionFiles();
            for (int i = 0; i < split.dataFiles().size(); i++) {
                DataFileMeta file = split.dataFiles().get(i);
                DeletionFile deletionFile =
                        deletionFilesOpt.isPresent() ? deletionFilesOpt.get().get(i) : null;
                files.add(file);
                deletionFiles.add(deletionFile);
                fileBucketPathMapping.put(file.fileName(), split.bucketPath());
                fileBranchMapping.put(file.fileName(), split == left ? "snapshot" : "delta");
            }
        }
        return new ChainSplit(
                DataFileTestUtils.row(2026),
                files,
                fileBranchMapping,
                fileBucketPathMapping,
                deletionFiles);
    }

    private static QueryAuthSplit queryAuthSplit(Split split) {
        Map<String, String> columnMasking = new LinkedHashMap<>();
        columnMasking.put("name", "mask-name-json");
        columnMasking.put("phone", "mask-phone-json");
        return new QueryAuthSplit(
                split,
                new TableQueryAuthResult(
                        Arrays.asList("filter-json-1", "filter-json-2"), columnMasking));
    }

    private static FallbackReadFileStoreTable.FallbackSplitImpl fallbackSplit() {
        return new FallbackReadFileStoreTable.FallbackSplitImpl(chainSplit(), true);
    }

    private static DataFileMeta dataFile(
            String name, int level, int minKey, int maxKey, long maxSequence) {
        return DataFileMeta.create(
                name,
                maxKey - minKey + 1,
                maxKey - minKey + 1,
                DataFileTestUtils.row(minKey),
                DataFileTestUtils.row(maxKey),
                SimpleStats.EMPTY_STATS,
                SimpleStats.EMPTY_STATS,
                0L,
                maxSequence,
                0L,
                level,
                Collections.emptyList(),
                Timestamp.fromEpochMillis(100),
                0L,
                null,
                FileSource.APPEND,
                null,
                null,
                null,
                null,
                null);
    }

    private static void assertSplitEquals(Split expected, Split actual) {
        assertThat(actual.getClass()).isEqualTo(expected.getClass());
        if (expected instanceof QueryAuthSplit) {
            assertQueryAuthSplitEquals((QueryAuthSplit) expected, (QueryAuthSplit) actual);
        } else if (expected instanceof ChainSplit) {
            assertChainSplitEquals((ChainSplit) expected, (ChainSplit) actual);
        } else if (expected instanceof FallbackReadFileStoreTable.FallbackSplitImpl) {
            assertFallbackSplitEquals(
                    (FallbackReadFileStoreTable.FallbackSplitImpl) expected,
                    (FallbackReadFileStoreTable.FallbackSplitImpl) actual);
        } else {
            assertThat(actual).isEqualTo(expected);
        }
    }

    private static void assertQueryAuthSplitEquals(QueryAuthSplit expected, QueryAuthSplit actual) {
        assertSplitEquals(expected.split(), actual.split());
        assertThat(actual.authResult()).isNotNull();
        assertThat(actual.authResult().filter()).isEqualTo(expected.authResult().filter());
        assertThat(actual.authResult().columnMasking())
                .isEqualTo(expected.authResult().columnMasking());
    }

    private static void assertChainSplitEquals(ChainSplit expected, ChainSplit actual) {
        assertThat(actual).isEqualTo(expected);
        assertThat(actual.fileBucketPathMapping()).isEqualTo(expected.fileBucketPathMapping());
        assertThat(actual.fileBranchMapping()).isEqualTo(expected.fileBranchMapping());
        assertThat(actual.deletionFiles()).isEqualTo(expected.deletionFiles());
    }

    private static void assertFallbackSplitEquals(
            FallbackReadFileStoreTable.FallbackSplitImpl expected,
            FallbackReadFileStoreTable.FallbackSplitImpl actual) {
        assertThat(actual.isFallback()).isEqualTo(expected.isFallback());
        assertSplitEquals(expected.wrapped(), actual.wrapped());
    }

    private static class GoldenCase {

        private final String fileName;
        private final Split split;

        private GoldenCase(String fileName, Split split) {
            this.fileName = fileName;
            this.split = split;
        }
    }
}
