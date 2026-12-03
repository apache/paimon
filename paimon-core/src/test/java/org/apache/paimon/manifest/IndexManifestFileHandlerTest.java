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

package org.apache.paimon.manifest;

import org.apache.paimon.TestAppendFileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;

import static org.apache.paimon.index.IndexFileMetaSerializerTest.randomDeletionVectorIndexFile;
import static org.apache.paimon.utils.FileUtils.createFormatReader;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for IndexManifestFileHandler. */
public class IndexManifestFileHandlerTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    void replacesOneSharedCentroidFileWhileKeepingRouterAndCoverage() {
        IndexManifestEntry router =
                sharedEntry(
                        CentroidIndexMeta.sharedRouter(new ResultEntry("router", 0, null), 2),
                        0,
                        0);
        IndexManifestEntry coverage =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("coverage", 10, null), "router"),
                        100,
                        109);
        IndexManifestEntry shard =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("shard", 10, null), 1, "router"),
                        100,
                        109);
        IndexManifestEntry replacement =
                sharedEntry(
                        CentroidIndexMeta.shard(
                                new ResultEntry("replacement", 10, null), 1, "router"),
                        100,
                        109);
        IndexManifestFileHandler.GlobalIndexCombiner combiner =
                new IndexManifestFileHandler.GlobalIndexCombiner();
        List<IndexManifestEntry> previous =
                combiner.combine(Collections.emptyList(), Arrays.asList(router, coverage, shard));
        assertThat(combiner.combine(previous, Arrays.asList(shard.toDeleteEntry(), replacement)))
                .containsExactlyInAnyOrder(router, coverage, replacement);
    }

    private static IndexManifestEntry sharedEntry(ResultEntry file, long from, long to) {
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta(
                        "ivf-pq",
                        file.filePath(),
                        0,
                        file.rowCount(),
                        new GlobalIndexMeta(from, to, 1, null, file.meta()),
                        null));
    }

    @Test
    void sharedCoverageCannotBeMovedToAnotherBatch() {
        IndexManifestEntry router =
                sharedEntry(
                        CentroidIndexMeta.sharedRouter(new ResultEntry("router", 0, null), 2),
                        0,
                        0);
        IndexManifestEntry a =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("a", 2, null), "router"), 1, 2);
        IndexManifestEntry b =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("b", 2, null), "router"), 4, 5);
        IndexManifestEntry sa =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("sa", 2, null), 0, "router"), 1, 2);
        IndexManifestEntry sb =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("sb", 2, null), 0, "router"), 4, 5);
        IndexManifestEntry duplicate =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("duplicate", 2, null), 0, "router"),
                        4,
                        5);
        IndexManifestFileHandler.GlobalIndexCombiner combiner =
                new IndexManifestFileHandler.GlobalIndexCombiner();
        assertThatThrownBy(
                        () ->
                                combiner.combine(
                                        Collections.emptyList(),
                                        Arrays.asList(router, a, b, sb, duplicate)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(
                        () ->
                                combiner.combine(
                                        Arrays.asList(router, a, b, sa, sb),
                                        Arrays.asList(sa.toDeleteEntry(), duplicate)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void compactsSelectedSharedCentroidFilesWithoutReplacingOtherCentroids() {
        IndexManifestEntry router =
                sharedEntry(
                        CentroidIndexMeta.sharedRouter(new ResultEntry("router", 0, null), 2),
                        0,
                        0);
        IndexManifestEntry a =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("a", 10, null), "router"),
                        100,
                        109);
        IndexManifestEntry b =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("b", 10, null), "router"),
                        110,
                        119);
        IndexManifestEntry a0 =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("a0", 5, null), 0, "router"),
                        100,
                        109);
        IndexManifestEntry a1 =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("a1", 5, null), 1, "router"),
                        100,
                        109);
        IndexManifestEntry b0 =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("b0", 5, null), 0, "router"),
                        110,
                        119);
        IndexManifestEntry b1 =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("b1", 5, null), 1, "router"),
                        110,
                        119);
        IndexManifestEntry compacted =
                sharedEntry(
                        CentroidIndexMeta.shard(
                                new ResultEntry("compacted", 10, null), 0, "router"),
                        100,
                        119);
        IndexManifestFileHandler.GlobalIndexCombiner combiner =
                new IndexManifestFileHandler.GlobalIndexCombiner();
        List<IndexManifestEntry> previous =
                combiner.combine(
                        Collections.emptyList(), Arrays.asList(router, a, b, a0, a1, b0, b1));
        List<IndexManifestEntry> next =
                combiner.combine(
                        previous, Arrays.asList(a0.toDeleteEntry(), b0.toDeleteEntry(), compacted));
        assertThat(next).containsExactlyInAnyOrder(router, a, b, a1, b1, compacted);
        // The spanning shard must not mask a lost batch in another centroid.
        IndexManifestEntry moved =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("moved", 5, null), 1, "router"),
                        110,
                        119);
        assertThatThrownBy(() -> combiner.combine(next, Arrays.asList(a1.toDeleteEntry(), moved)))
                .hasMessageContaining("changes its row ranges");
    }

    @Test
    void rejectsSharedRouterAndCoverageConflicts() {
        IndexManifestEntry router =
                sharedEntry(
                        CentroidIndexMeta.sharedRouter(new ResultEntry("router", 0, null), 2),
                        0,
                        0);
        IndexManifestEntry coverage =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("coverage", 2, null), "router"),
                        1,
                        2);
        IndexManifestEntry shard =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("shard", 2, null), 0, "router"),
                        1,
                        2);
        IndexManifestFileHandler.GlobalIndexCombiner combiner =
                new IndexManifestFileHandler.GlobalIndexCombiner();
        List<IndexManifestEntry> previous =
                combiner.combine(Collections.emptyList(), Arrays.asList(router, coverage, shard));
        for (IndexManifestEntry file : previous) {
            assertThatThrownBy(
                            () ->
                                    combiner.combine(
                                            previous,
                                            Collections.singletonList(file.toDeleteEntry())))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> combiner.combine(previous, Collections.singletonList(shard)))
                .hasMessageContaining("already exists");
        IndexManifestEntry secondRouter =
                sharedEntry(
                        CentroidIndexMeta.sharedRouter(
                                new ResultEntry("second-router", 0, null), 2),
                        0,
                        0);
        assertThatThrownBy(
                        () -> combiner.combine(previous, Collections.singletonList(secondRouter)))
                .hasMessageContaining("Multiple shared centroid");
        IndexManifestEntry overlap =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("overlap", 0, null), "router"),
                        2,
                        3);
        assertThatThrownBy(() -> combiner.combine(previous, Collections.singletonList(overlap)))
                .hasMessageContaining("overlapping row range");
        IndexManifestEntry foreign =
                sharedEntry(
                        CentroidIndexMeta.shard(
                                new ResultEntry("foreign", 2, null), 0, "other-router"),
                        1,
                        2);
        assertThatThrownBy(
                        () ->
                                combiner.combine(
                                        previous, Arrays.asList(shard.toDeleteEntry(), foreign)))
                .hasMessageContaining("mismatched shared centroid");

        IndexManifestEntry legacy =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("legacy-shard", 2, null), 0), 1, 2);
        assertThatThrownBy(
                        () ->
                                combiner.combine(
                                        Collections.emptyList(),
                                        Arrays.asList(router, coverage, shard, legacy)))
                .hasMessageContaining("overlapping legacy centroid coverage");
        IndexManifestEntry disjointLegacy =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("legacy-shard", 2, null), 0), 3, 4);
        assertThat(
                        combiner.combine(
                                Collections.emptyList(),
                                Arrays.asList(router, coverage, shard, disjointLegacy)))
                .containsExactlyInAnyOrder(router, coverage, shard, disjointLegacy);
    }

    @Test
    void sharedBitmapCannotBeDroppedIndependentlyOfItsDeclaration() {
        IndexManifestEntry router =
                sharedEntry(
                        CentroidIndexMeta.sharedRouter(new ResultEntry("router", 0, null), 2),
                        0,
                        0);
        IndexManifestEntry coverage =
                sharedEntry(
                        CentroidIndexMeta.coverage(new ResultEntry("coverage", 2, null), "router"),
                        1,
                        2);
        IndexManifestEntry shard =
                sharedEntry(
                        CentroidIndexMeta.shard(new ResultEntry("shard", 2, null), 0, "router"),
                        1,
                        2);
        IndexManifestEntry bitmap =
                sharedEntry(
                        CentroidIndexMeta.scalarIndex(
                                new ResultEntry("bitmap", 2, null), 0, "router"),
                        1,
                        2);
        List<IndexManifestEntry> previous = new ArrayList<>();
        for (IndexManifestEntry entry : Arrays.asList(router, coverage, shard, bitmap)) {
            IndexFileMeta file = entry.indexFile();
            GlobalIndexMeta meta = file.globalIndexMeta();
            previous.add(
                    new IndexManifestEntry(
                            FileKind.ADD,
                            entry.partition(),
                            entry.bucket(),
                            new IndexFileMeta(
                                    file.indexType(),
                                    file.fileName(),
                                    file.fileSize(),
                                    file.rowCount(),
                                    new GlobalIndexMeta(
                                            meta.rowRangeStart(),
                                            meta.rowRangeEnd(),
                                            1,
                                            new int[] {0},
                                            meta.indexMeta()),
                                    null)));
        }
        IndexManifestFileHandler.GlobalIndexCombiner combiner =
                new IndexManifestFileHandler.GlobalIndexCombiner();
        List<IndexManifestEntry> valid = combiner.combine(Collections.emptyList(), previous);
        assertThatThrownBy(
                        () ->
                                combiner.combine(
                                        valid,
                                        Collections.singletonList(previous.get(3).toDeleteEntry())))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testUnawareMode() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());

        IndexManifestFile indexManifestFile =
                new IndexManifestFile.Factory(
                                fileStore.fileIO(),
                                FileFormat.manifestFormat(fileStore.options()),
                                "zstd",
                                fileStore.pathFactory(),
                                null)
                        .create();
        IndexManifestFileHandler indexManifestFileHandler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.BUCKET_UNAWARE);

        IndexManifestEntry entry1 =
                new IndexManifestEntry(
                        FileKind.ADD, BinaryRow.EMPTY_ROW, 0, randomDeletionVectorIndexFile());
        String indexManifestFile1 = indexManifestFileHandler.write(null, Arrays.asList(entry1));

        IndexManifestEntry entry2 = entry1.toDeleteEntry();
        IndexManifestEntry entry3 =
                new IndexManifestEntry(
                        FileKind.ADD, BinaryRow.EMPTY_ROW, 0, randomDeletionVectorIndexFile());
        String indexManifestFile2 =
                indexManifestFileHandler.write(indexManifestFile1, Arrays.asList(entry2, entry3));

        List<IndexManifestEntry> entries = indexManifestFile.read(indexManifestFile2);
        assertThat(entries.size()).isEqualTo(1);
        assertThat(entries.contains(entry1)).isFalse();
        assertThat(entries.contains(entry2)).isFalse();
        assertThat(entries.contains(entry3)).isTrue();
    }

    @Test
    public void testHashFixedBucket() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());

        IndexManifestFile indexManifestFile =
                new IndexManifestFile.Factory(
                                fileStore.fileIO(),
                                FileFormat.manifestFormat(fileStore.options()),
                                "zstd",
                                fileStore.pathFactory(),
                                null)
                        .create();
        IndexManifestFileHandler indexManifestFileHandler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.HASH_FIXED);

        IndexManifestEntry entry1 =
                new IndexManifestEntry(
                        FileKind.ADD, BinaryRow.EMPTY_ROW, 0, randomDeletionVectorIndexFile());
        IndexManifestEntry entry2 =
                new IndexManifestEntry(
                        FileKind.ADD, BinaryRow.EMPTY_ROW, 1, randomDeletionVectorIndexFile());
        String indexManifestFile1 =
                indexManifestFileHandler.write(null, Arrays.asList(entry1, entry2));

        IndexManifestEntry entry3 =
                new IndexManifestEntry(
                        FileKind.ADD, BinaryRow.EMPTY_ROW, 1, randomDeletionVectorIndexFile());
        IndexManifestEntry entry4 =
                new IndexManifestEntry(
                        FileKind.ADD, BinaryRow.EMPTY_ROW, 2, randomDeletionVectorIndexFile());
        String indexManifestFile2 =
                indexManifestFileHandler.write(indexManifestFile1, Arrays.asList(entry3, entry4));

        List<IndexManifestEntry> entries = indexManifestFile.read(indexManifestFile2);
        assertThat(entries.size()).isEqualTo(3);
        assertThat(entries.contains(entry1)).isTrue();
        assertThat(entries.contains(entry2)).isFalse();
        assertThat(entries.contains(entry3)).isTrue();
        assertThat(entries.contains(entry4)).isTrue();
    }

    @Test
    public void testNewIndexManifestReadableWithLegacySchema() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        FileFormat fileFormat = FileFormat.manifestFormat(fileStore.options());
        IndexManifestFile indexManifestFile =
                new IndexManifestFile.Factory(
                                fileStore.fileIO(),
                                fileFormat,
                                "zstd",
                                fileStore.pathFactory(),
                                null)
                        .create();
        IndexManifestFileHandler handler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.HASH_FIXED);

        String manifestFile = handler.write(null, Arrays.asList(pkVectorEntry("btree", "index")));

        RowType legacyGlobalIndexSchema =
                GlobalIndexMeta.SCHEMA.copy(GlobalIndexMeta.SCHEMA.getFields().subList(0, 5));
        List<DataField> legacyEntryFields = new ArrayList<>(IndexManifestEntry.SCHEMA.getFields());
        legacyEntryFields.set(9, legacyEntryFields.get(9).newType(legacyGlobalIndexSchema));
        RowType legacySchema =
                ManifestSchemaUtils.withFormatIdentifier(new RowType(false, legacyEntryFields));
        FormatReaderFactory legacyReaderFactory =
                fileFormat.createReaderFactory(legacySchema, legacySchema, new ArrayList<>());
        Path path = fileStore.pathFactory().indexManifestFileFactory().toPath(manifestFile);

        try (CloseableIterator<InternalRow> iterator =
                createFormatReader(fileStore.fileIO(), legacyReaderFactory, path, null)
                        .toCloseableIterator()) {
            InternalRow row = iterator.next();
            assertThat(row.getInt(0)).isEqualTo(1);
            InternalRow globalIndex = row.getRow(10, 5);
            assertThat(globalIndex.getLong(0)).isEqualTo(0);
            assertThat(globalIndex.getLong(1)).isEqualTo(1);
            assertThat(globalIndex.getInt(2)).isEqualTo(1);
            assertThat(globalIndex.isNullAt(4)).isTrue();
            assertThat(iterator.hasNext()).isFalse();
        }
    }

    @Test
    public void testGlobalIndexOverlappingRangeRejectedWhenPreviousFileKept() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());

        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler indexManifestFileHandler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.BUCKET_UNAWARE);

        IndexManifestEntry previous = globalIndexEntry("prev-index", 0, 99, 1);
        String manifestFileName = indexManifestFileHandler.write(null, Arrays.asList(previous));

        IndexManifestEntry added = globalIndexEntry("new-index", 50, 149, 1);
        assertThatThrownBy(
                        () ->
                                indexManifestFileHandler.write(
                                        manifestFileName, Arrays.asList(added)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("prev-index")
                .hasMessageContaining("new-index")
                .hasMessageContaining("overlapping row range");
    }

    @Test
    public void testGlobalIndexOverlappingRangeAllowedAfterDelete() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());

        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler indexManifestFileHandler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.BUCKET_UNAWARE);

        IndexManifestEntry previous = globalIndexEntry("prev-index", 0, 99, 1);
        String manifestFileName = indexManifestFileHandler.write(null, Arrays.asList(previous));

        IndexManifestEntry added = globalIndexEntry("new-index", 50, 149, 1);
        String newManifestFileName =
                indexManifestFileHandler.write(
                        manifestFileName, Arrays.asList(previous.toDeleteEntry(), added));

        List<IndexManifestEntry> entries = indexManifestFile.read(newManifestFileName);
        assertThat(entries).containsExactly(added);
    }

    @Test
    public void testMissingGlobalIndexDeleteRejected() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);

        IndexManifestEntry previous = globalIndexEntry("prev-index", 0, 99, 1);
        String manifest =
                indexManifestFile.writeIndexFiles(
                        null, Arrays.asList(previous), BucketMode.BUCKET_UNAWARE);
        IndexManifestEntry missing = globalIndexEntry("missing-index", 100, 199, 1);

        assertThatThrownBy(
                        () ->
                                indexManifestFile.writeIndexFiles(
                                        manifest,
                                        Arrays.asList(missing.toDeleteEntry()),
                                        BucketMode.BUCKET_UNAWARE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Trying to delete global index file missing-index which does not exist.");
    }

    @Test
    public void testGlobalIndexDeleteRejectsStaleRowRange() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile manifestFile = createIndexManifestFile(fileStore);
        IndexManifestEntry current = globalIndexEntry("index", 1000, 1099, 1);
        String manifest =
                manifestFile.writeIndexFiles(
                        null, Arrays.asList(current), BucketMode.BUCKET_UNAWARE);

        // The file name and row count match, but the DELETE predates row-id reassignment.
        IndexManifestEntry stale = globalIndexEntry("index", 0, 99, 1).toDeleteEntry();
        IndexManifestEntry replacement = globalIndexEntry("replacement", 0, 99, 1);
        assertThatThrownBy(
                        () ->
                                manifestFile.writeIndexFiles(
                                        manifest,
                                        Arrays.asList(stale, replacement),
                                        BucketMode.BUCKET_UNAWARE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Index file index metadata does not match");
        assertThat(manifestFile.read(manifest)).containsExactly(current);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testIndexDeleteRejectsDifferentPartitionOrBucket(boolean deletionVector)
            throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile manifestFile = createIndexManifestFile(fileStore);
        IndexManifestEntry current =
                deletionVector
                        ? new IndexManifestEntry(
                                FileKind.ADD,
                                BinaryRow.EMPTY_ROW,
                                0,
                                randomDeletionVectorIndexFile())
                        : globalIndexEntry("index", 0, 99, 1);
        String manifest =
                manifestFile.writeIndexFiles(
                        null, Arrays.asList(current), BucketMode.BUCKET_UNAWARE);

        BinaryRow partition = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(partition);
        writer.writeInt(0, 1);
        writer.complete();
        List<IndexManifestEntry> invalidDeletes =
                Arrays.asList(
                        new IndexManifestEntry(FileKind.DELETE, partition, 0, current.indexFile()),
                        new IndexManifestEntry(
                                FileKind.DELETE, current.partition(), 1, current.indexFile()));
        for (IndexManifestEntry deleted : invalidDeletes) {
            assertThatThrownBy(
                            () ->
                                    manifestFile.writeIndexFiles(
                                            manifest,
                                            Arrays.asList(deleted),
                                            BucketMode.BUCKET_UNAWARE))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("metadata does not match the current entry");
        }
        assertThat(manifestFile.read(manifest)).containsExactly(current);
    }

    @Test
    public void testDeletionVectorDeleteRejectsIncompleteRanges() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile manifestFile = createIndexManifestFile(fileStore);
        IndexFileMeta file = randomDeletionVectorIndexFile();
        IndexManifestEntry current =
                new IndexManifestEntry(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, file);
        String manifest =
                manifestFile.writeIndexFiles(
                        null, Arrays.asList(current), BucketMode.BUCKET_UNAWARE);

        LinkedHashMap<String, DeletionVectorMeta> incomplete = new LinkedHashMap<>(file.dvRanges());
        incomplete.remove(incomplete.keySet().iterator().next());
        IndexManifestEntry stale =
                new IndexManifestEntry(
                        FileKind.DELETE,
                        current.partition(),
                        current.bucket(),
                        new IndexFileMeta(
                                file.indexType(),
                                file.fileName(),
                                file.fileSize(),
                                file.rowCount(),
                                incomplete,
                                file.externalPath()));
        assertThatThrownBy(
                        () ->
                                manifestFile.writeIndexFiles(
                                        manifest, Arrays.asList(stale), BucketMode.BUCKET_UNAWARE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("metadata does not match the current entry");
        assertThat(manifestFile.read(manifest)).containsExactly(current);
    }

    @Test
    public void testDataEvolutionSourceMetaDoesNotDisableRangeValidation() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler handler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.BUCKET_UNAWARE);

        IndexManifestEntry previous = dataEvolutionIndexEntry("old-index", 0, 99, 1, 1);
        String manifest = handler.write(null, Arrays.asList(previous));
        IndexManifestEntry replacement = dataEvolutionIndexEntry("new-index", 0, 99, 1, 2);

        assertThatThrownBy(() -> handler.write(manifest, Arrays.asList(replacement)))
                .hasMessageContaining("overlapping row range");

        String replaced =
                handler.write(manifest, Arrays.asList(previous.toDeleteEntry(), replacement));
        assertThat(indexManifestFile.read(replaced)).containsExactly(replacement);
    }

    @Test
    public void testGlobalIndexOverlappingRangeAllowedForDifferentFieldId() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());

        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler indexManifestFileHandler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.BUCKET_UNAWARE);

        IndexManifestEntry previous = globalIndexEntry("prev-index", 0, 99, 1);
        String manifestFileName = indexManifestFileHandler.write(null, Arrays.asList(previous));

        IndexManifestEntry added = globalIndexEntry("new-index", 50, 149, 2);
        String newManifestFileName =
                indexManifestFileHandler.write(manifestFileName, Arrays.asList(added));

        List<IndexManifestEntry> entries = indexManifestFile.read(newManifestFileName);
        assertThat(entries).containsExactlyInAnyOrder(previous, added);
    }

    @Test
    public void testGlobalIndexNonOverlappingRangeAllowedForSameFieldId() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());

        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler indexManifestFileHandler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.BUCKET_UNAWARE);

        IndexManifestEntry previous = globalIndexEntry("prev-index", 0, 99, 1);
        String manifestFileName = indexManifestFileHandler.write(null, Arrays.asList(previous));

        IndexManifestEntry added = globalIndexEntry("new-index", 100, 199, 1);
        String newManifestFileName =
                indexManifestFileHandler.write(manifestFileName, Arrays.asList(added));

        List<IndexManifestEntry> entries = indexManifestFile.read(newManifestFileName);
        assertThat(entries).containsExactlyInAnyOrder(previous, added);
    }

    @Test
    public void testPrimaryKeyVectorSegmentsAllowFileLocalOverlappingRanges() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler handler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.HASH_FIXED);
        IndexManifestEntry first = pkVectorEntry("test-vector-ann", "ann-1");
        String firstManifest = handler.write(null, Arrays.asList(first));
        IndexManifestEntry second = pkVectorEntry("test-vector-ann", "ann-2");

        String secondManifest = handler.write(firstManifest, Arrays.asList(second));

        assertThat(indexManifestFile.read(secondManifest)).containsExactlyInAnyOrder(first, second);

        IndexManifestEntry ann = pkVectorEntry("test-vector-ann", "ann-3");
        String annManifest =
                handler.write(
                        secondManifest,
                        Arrays.asList(first.toDeleteEntry(), second.toDeleteEntry(), ann));
        assertThat(indexManifestFile.read(annManifest)).containsExactly(ann);
    }

    @Test
    public void testNestedAndDuplicateAddedRangesPreserveConflictAtEndpoint() {
        IndexManifestFileHandler.GlobalIndexCombiner combiner =
                new IndexManifestFileHandler.GlobalIndexCombiner();
        IndexManifestEntry retained = globalIndexEntry("retained", 100, 110, 1);
        List<IndexManifestEntry> added =
                Arrays.asList(
                        globalIndexEntry("router", 0, 100, 1),
                        globalIndexEntry("shard", 0, 100, 1),
                        globalIndexEntry("nested", 20, 30, 1));
        assertThatThrownBy(() -> combiner.combine(Collections.singletonList(retained), added))
                .hasMessageContaining("retained")
                .hasMessageContaining("overlapping row range");
        assertThat(
                        combiner.combine(
                                Collections.singletonList(globalIndexEntry("next", 101, 110, 1)),
                                added))
                .hasSize(4);
    }

    @Test
    public void testSourceMetaDoesNotDisableRangeValidationForOtherFields() throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile indexManifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler handler =
                new IndexManifestFileHandler(indexManifestFile, BucketMode.HASH_FIXED);
        IndexManifestEntry sourceBacked = pkVectorEntry("btree", "source-backed");
        IndexManifestEntry previousRange = globalIndexEntry("previous-range", 0, 99, 2);
        String manifest = handler.write(null, Arrays.asList(sourceBacked, previousRange));
        IndexManifestEntry overlappingRange = globalIndexEntry("overlapping-range", 50, 149, 2);

        assertThatThrownBy(() -> handler.write(manifest, Arrays.asList(overlappingRange)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("previous-range")
                .hasMessageContaining("overlapping-range")
                .hasMessageContaining("overlapping row range");
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "test-vector-ann", "test-fulltext"})
    public void testDifferentOrderedFieldDefinitionsCoexist(String indexType) throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile manifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler handler =
                new IndexManifestFileHandler(manifestFile, BucketMode.BUCKET_UNAWARE);
        List<IndexManifestEntry> definitions =
                Arrays.asList(
                        indexEntry(indexType, "single", 0, 99, 1),
                        indexEntry(indexType, "pair", 0, 99, 1, 2),
                        indexEntry(indexType, "triple", 0, 99, 1, 2, 3),
                        indexEntry(indexType, "reordered", 0, 99, 1, 3, 2),
                        indexEntry(indexType, "other-pair", 0, 99, 1, 3));
        String manifest = null;
        for (IndexManifestEntry definition : definitions) {
            manifest = handler.write(manifest, Arrays.asList(definition));
        }
        assertThat(manifestFile.read(manifest)).containsExactlyInAnyOrderElementsOf(definitions);

        String retainedManifest = manifest;
        IndexManifestEntry replacement = indexEntry(indexType, "replacement", 50, 149, 1, 2);
        assertThatThrownBy(() -> handler.write(retainedManifest, Arrays.asList(replacement)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("pair")
                .hasMessageContaining("replacement")
                .hasMessageContaining("overlapping row range");

        String replaced =
                handler.write(
                        manifest, Arrays.asList(definitions.get(1).toDeleteEntry(), replacement));
        List<IndexManifestEntry> expected = new ArrayList<>(definitions);
        expected.set(1, replacement);
        assertThat(manifestFile.read(replaced)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "test-vector-ann", "test-fulltext"})
    public void testNullAndEmptyExtraFieldsIdentifyTheSameDefinition(String indexType)
            throws Exception {
        TestAppendFileStore fileStore =
                TestAppendFileStore.createAppendStore(tempDir, new HashMap<>());
        IndexManifestFile manifestFile = createIndexManifestFile(fileStore);
        IndexManifestFileHandler handler =
                new IndexManifestFileHandler(manifestFile, BucketMode.BUCKET_UNAWARE);
        IndexManifestEntry previous = indexEntry(indexType, "null-extra", 0, 99, 1);
        String manifest = handler.write(null, Arrays.asList(previous));
        IndexManifestEntry tail =
                new IndexManifestEntry(
                        FileKind.ADD,
                        BinaryRow.EMPTY_ROW,
                        0,
                        new IndexFileMeta(
                                indexType,
                                "empty-extra",
                                1L,
                                100L,
                                new GlobalIndexMeta(100, 199, 1, new int[0], null),
                                null));
        String extended = handler.write(manifest, Arrays.asList(tail));
        assertThat(manifestFile.read(extended)).containsExactlyInAnyOrder(previous, tail);
        assertThatThrownBy(
                        () ->
                                handler.write(
                                        extended,
                                        Arrays.asList(
                                                indexEntry(indexType, "overlap", 100, 199, 1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("empty-extra")
                .hasMessageContaining("overlapping row range");
    }

    private IndexManifestEntry indexEntry(
            String indexType, String fileName, long start, long end, int... fieldIds) {
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta(
                        indexType,
                        fileName,
                        1L,
                        end - start + 1,
                        new GlobalIndexMeta(
                                start,
                                end,
                                fieldIds[0],
                                fieldIds.length == 1
                                        ? null
                                        : Arrays.copyOfRange(fieldIds, 1, fieldIds.length),
                                null),
                        null));
    }

    private IndexManifestFile createIndexManifestFile(TestAppendFileStore fileStore) {
        return new IndexManifestFile.Factory(
                        fileStore.fileIO(),
                        FileFormat.manifestFormat(fileStore.options()),
                        "zstd",
                        fileStore.pathFactory(),
                        null)
                .create();
    }

    private IndexManifestEntry globalIndexEntry(
            String fileName, long rowRangeStart, long rowRangeEnd, int indexFieldId) {
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta(
                        "btree",
                        fileName,
                        1L,
                        rowRangeEnd - rowRangeStart + 1,
                        new GlobalIndexMeta(rowRangeStart, rowRangeEnd, indexFieldId, null, null),
                        null));
    }

    private IndexManifestEntry pkVectorEntry(String indexType, String fileName) {
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta(
                        indexType,
                        fileName,
                        1L,
                        1L,
                        new GlobalIndexMeta(0, 1, 1, null, null, new byte[] {1}),
                        null));
    }

    private IndexManifestEntry dataEvolutionIndexEntry(
            String fileName,
            long rowRangeStart,
            long rowRangeEnd,
            int indexFieldId,
            long scanSnapshotId) {
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta(
                        "lumina",
                        fileName,
                        1L,
                        rowRangeEnd - rowRangeStart + 1,
                        new GlobalIndexMeta(
                                rowRangeStart,
                                rowRangeEnd,
                                indexFieldId,
                                null,
                                null,
                                new DataEvolutionIndexSourceMeta(scanSnapshotId).serialize()),
                        null));
    }
}
