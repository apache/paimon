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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link DataEvolutionGlobalIndexRefreshPlanner}. */
class DataEvolutionGlobalIndexRefreshPlannerTest {

    private static final DataField VECTOR_FIELD =
            new DataField(1, "vector", new ArrayType(new FloatType()));
    private static final DataField OTHER_FIELD = new DataField(2, "other", new IntType());
    private static final DataField UNRELATED_FIELD = new DataField(3, "unrelated", new IntType());

    private SchemaManager schemaManager;

    @BeforeEach
    void beforeEach() {
        schemaManager = mock(SchemaManager.class);
        when(schemaManager.schema(0L))
                .thenReturn(
                        new TableSchema(
                                0L,
                                Collections.singletonList(OTHER_FIELD),
                                1,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                new HashMap<>(),
                                ""));
        when(schemaManager.schema(1L))
                .thenReturn(
                        new TableSchema(
                                1L,
                                Arrays.asList(VECTOR_FIELD, OTHER_FIELD, UNRELATED_FIELD),
                                3,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                new HashMap<>(),
                                ""));
        when(schemaManager.schema(2L))
                .thenReturn(
                        new TableSchema(
                                2L,
                                Arrays.asList(
                                        new DataField(
                                                1,
                                                "renamed_vector",
                                                new ArrayType(new FloatType())),
                                        OTHER_FIELD,
                                        UNRELATED_FIELD),
                                3,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                new HashMap<>(),
                                ""));
    }

    @Test
    void testRefreshesOnlyForNewPhysicalIndexColumnFile() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("vector-update", 0, 100, 6, 1, "vector")),
                                index))
                .containsExactly(index);
        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("old-vector", 0, 100, 5, 1, "vector")),
                                index))
                .isEmpty();
        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("other-update", 0, 100, 6, 1, "other")),
                                index))
                .isEmpty();
        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("outside", 100, 100, 6, 1, "vector")),
                                index))
                .isEmpty();
    }

    @Test
    void testLegacyIndexIsNotRefreshedAutomatically() {
        IndexManifestEntry legacy = index("legacy", 0, 99, null, BinaryRow.EMPTY_ROW, 0);

        assertThat(plan(Collections.singletonList(data("base", 0, 100, 0, 1, "vector")), legacy))
                .isEmpty();
    }

    @Test
    void testUsesStableFieldIdAcrossRenameAndFullWrites() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("renamed", 0, 100, 6, 2, "renamed_vector")),
                                index))
                .containsExactly(index);
        assertThat(plan(Collections.singletonList(data("full", 0, 100, 6, 1)), index))
                .containsExactly(index);
    }

    @Test
    void testUsesWriteColsSequencesForCompactedFullFile() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(
                                        dataWithWriteColsSequences(
                                                "unrelated-compact",
                                                0,
                                                100,
                                                10,
                                                new long[] {5L, 10L, 10L})),
                                index))
                .isEmpty();
        assertThat(
                        plan(
                                Collections.singletonList(
                                        dataWithWriteColsSequences(
                                                "index-compact",
                                                0,
                                                100,
                                                10,
                                                new long[] {6L, 10L, 10L})),
                                index))
                .containsExactly(index);

        // Legacy compacted files have no column metadata and remain conservative.
        assertThat(plan(Collections.singletonList(data("legacy", 0, 100, 10, 1)), index))
                .containsExactly(index);
    }

    @Test
    void testWriteColsSequencesFollowWriteColsOrder() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(
                                        dataWithWriteColsSequences(
                                                "reordered-compact",
                                                0,
                                                100,
                                                10,
                                                new long[] {10L, 5L},
                                                "unrelated",
                                                "vector")),
                                index))
                .isEmpty();
    }

    @Test
    void testWriteColsSequencesIgnoreRowTrackingFields() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(
                                        dataWithWriteColsSequences(
                                                "row-tracking-compact",
                                                0,
                                                100,
                                                10,
                                                new long[] {5L, 10L, 10L},
                                                "vector",
                                                "other",
                                                "unrelated",
                                                SpecialFields.ROW_ID.name(),
                                                SpecialFields.SEQUENCE_NUMBER.name())),
                                index))
                .isEmpty();
    }

    @Test
    void testCachesSchemaAcrossWriteColumnLayouts() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        plan(
                Arrays.asList(
                        data("vector-update", 0, 100, 6, 1, "vector"),
                        data("other-update", 0, 100, 6, 1, "other")),
                index);

        verify(schemaManager, times(1)).schema(1L);
    }

    @Test
    void testMalformedWriteColsSequencesFallBackToFileSequence() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(
                                        dataWithWriteColsSequences(
                                                "malformed-compact",
                                                0,
                                                100,
                                                10,
                                                new long[] {5L},
                                                "vector",
                                                "other")),
                                index))
                .containsExactly(index);
    }

    @Test
    void testRefreshesFromUpdateLayerOverBaseSchemaWithoutIndexColumn() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);
        ManifestEntry baseWithoutVector = data("base", 0, 100, 1, 0);
        ManifestEntry vectorUpdate = data("vector-update", 0, 100, 6, 1, "vector");

        assertThat(plan(Arrays.asList(baseWithoutVector, vectorUpdate), index))
                .containsExactly(index);
    }

    @Test
    void testHandlesSystemAndEmptyPhysicalColumns() {
        IndexManifestEntry index = index("index", 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(
                                        data(
                                                "vector-with-system-fields",
                                                0,
                                                100,
                                                6,
                                                1,
                                                SpecialFields.ROW_ID.name(),
                                                "vector",
                                                SpecialFields.SEQUENCE_NUMBER.name())),
                                index))
                .containsExactly(index);
        assertThat(
                        plan(
                                Collections.singletonList(
                                        data(
                                                "system-only",
                                                0,
                                                100,
                                                6,
                                                1,
                                                SpecialFields.ROW_ID.name(),
                                                SpecialFields.SEQUENCE_NUMBER.name())),
                                index))
                .isEmpty();
        assertThat(
                        plan(
                                Collections.singletonList(
                                        dataWithWriteCols(
                                                "empty", 0, 100, 6, 1, Collections.emptyList())),
                                index))
                .isEmpty();
    }

    @Test
    void testMultiColumnIndexRefreshesForEitherIndexedField() {
        List<DataField> indexedFields = Arrays.asList(VECTOR_FIELD, OTHER_FIELD);
        IndexManifestEntry index =
                index(
                        "multi-column",
                        0,
                        99,
                        5L,
                        BinaryRow.EMPTY_ROW,
                        0,
                        new int[] {OTHER_FIELD.id()});

        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("vector-update", 0, 100, 6, 1, "vector")),
                                Collections.singletonList(index),
                                indexedFields))
                .containsExactly(index);
        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("extra-field-update", 0, 100, 6, 1, "other")),
                                Collections.singletonList(index),
                                indexedFields))
                .containsExactly(index);
        assertThat(
                        plan(
                                Collections.singletonList(
                                        data("unrelated-update", 0, 100, 6, 1, "unrelated")),
                                Collections.singletonList(index),
                                indexedFields))
                .isEmpty();
    }

    @Test
    void testIsolatesPartitionAndBucket() {
        BinaryRow partition = BinaryRow.singleColumn(1);
        IndexManifestEntry index = index("index", 0, 99, 5L, partition, 2);

        ManifestEntry wrongPartition =
                data("wrong-partition", 0, 100, 6, 1, BinaryRow.singleColumn(2), 2, "vector");
        ManifestEntry wrongBucket = data("wrong-bucket", 0, 100, 6, 1, partition, 1, "vector");
        assertThat(plan(Arrays.asList(wrongPartition, wrongBucket), index)).isEmpty();

        ManifestEntry matching = data("matching", 0, 100, 6, 1, partition, 2, "vector");
        assertThat(plan(Collections.singletonList(matching), index)).containsExactly(index);
    }

    @Test
    void testSequenceSweepHandlesOverlappingRangesAndPreservesOrder() {
        IndexManifestEntry equalSequence = index("equal", 20, 29, 5L, BinaryRow.EMPTY_ROW, 0);
        IndexManifestEntry boundary = index("boundary", 10, 19, 6L, BinaryRow.EMPTY_ROW, 0);
        IndexManifestEntry first = index("first", 0, 9, 8L, BinaryRow.EMPTY_ROW, 0);

        List<ManifestEntry> dataEntries =
                Arrays.asList(
                        data("wide-equal", 0, 30, 5, 1, "vector"),
                        data("high-outside", 30, 10, 100, 1, "vector"),
                        data("boundary-update", 9, 2, 7, 1, "vector"),
                        data("first-update", 0, 10, 9, 1, "vector"));

        assertThat(plan(dataEntries, Arrays.asList(equalSequence, boundary, first)))
                .containsExactly(boundary, first);
    }

    @Test
    void testRefreshesAllBTreeKeyShardsForOneRowRange() {
        IndexManifestEntry first =
                index("btree-first", "btree", OTHER_FIELD, 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);
        IndexManifestEntry second =
                index("btree-second", "btree", OTHER_FIELD, 0, 99, 5L, BinaryRow.EMPTY_ROW, 0);
        IndexManifestEntry nextRange =
                index("btree-next", "btree", OTHER_FIELD, 100, 199, 5L, BinaryRow.EMPTY_ROW, 0);

        assertThat(
                        plan(
                                Collections.singletonList(data("key-update", 10, 1, 6, 1, "other")),
                                Arrays.asList(first, second, nextRange),
                                Collections.singletonList(OTHER_FIELD)))
                .containsExactly(first, second);
    }

    @Test
    void testSequenceSweepMatchesBruteForceForOverlappingRanges() {
        Random random = new Random(123456L);
        for (int round = 0; round < 10; round++) {
            List<ManifestEntry> dataEntries = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                dataEntries.add(
                        data(
                                "data-" + round + "-" + i,
                                random.nextInt(1000),
                                random.nextInt(100) + 1,
                                random.nextInt(25),
                                1,
                                "vector"));
            }

            List<IndexManifestEntry> indexEntries = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                long from = random.nextInt(1000);
                indexEntries.add(
                        index(
                                "index-" + round + "-" + i,
                                from,
                                from + random.nextInt(100),
                                (long) random.nextInt(24) + 1,
                                BinaryRow.EMPTY_ROW,
                                0));
            }
            Collections.shuffle(dataEntries, random);
            Collections.shuffle(indexEntries, random);

            assertThat(plan(dataEntries, indexEntries))
                    .containsExactlyElementsOf(bruteForcePlan(dataEntries, indexEntries));
        }
    }

    @Test
    void testTableRefreshPrunesUntouchedPartitionsAndRowRangeManifests(
            @TempDir java.nio.file.Path tempDir) throws Exception {
        Path warehouse = new Path(TraceableFileIO.SCHEME + "://" + tempDir.toUri().getPath());
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(warehouse));
        catalog.createDatabase("default", true);
        Identifier identifier = Identifier.create("default", "refresh_pruning_t");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("val", DataTypes.INT())
                        .partitionKeys("pt")
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "1000")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        // Snapshot 1: pt=1 rows [0..9]
        appendPartitionedRows(table, 1, 0, 10);
        Snapshot s1 = table.snapshotManager().latestSnapshot();
        ManifestList manifestList = table.store().manifestListFactory().create();
        Set<String> pt1BaseManifests =
                manifestList.readDataManifests(s1).stream()
                        .map(ManifestFileMeta::fileName)
                        .collect(Collectors.toSet());

        // Snapshot 2 & 3: unrelated partitions pt=2 [10..19], pt=3 [20..29]
        appendPartitionedRows(table, 2, 10, 10);
        Snapshot s2 = table.snapshotManager().latestSnapshot();
        Set<String> pt2Manifests =
                manifestList.readDataManifests(s2).stream()
                        .map(ManifestFileMeta::fileName)
                        .filter(name -> !pt1BaseManifests.contains(name))
                        .collect(Collectors.toSet());

        appendPartitionedRows(table, 3, 20, 10);
        Snapshot s3 = table.snapshotManager().latestSnapshot();
        Set<String> pt3Manifests =
                manifestList.readDataManifests(s3).stream()
                        .map(ManifestFileMeta::fileName)
                        .filter(
                                name ->
                                        !pt1BaseManifests.contains(name)
                                                && !pt2Manifests.contains(name))
                        .collect(Collectors.toSet());

        // Snapshot 4: same partition pt=1, disjoint row range [30..39]
        appendPartitionedRows(table, 1, 30, 10);
        Snapshot s4 = table.snapshotManager().latestSnapshot();
        Set<String> pt1DisjointManifests =
                manifestList.readDataManifests(s4).stream()
                        .map(ManifestFileMeta::fileName)
                        .filter(
                                name ->
                                        !pt1BaseManifests.contains(name)
                                                && !pt2Manifests.contains(name)
                                                && !pt3Manifests.contains(name))
                        .collect(Collectors.toSet());

        // Snapshot 5: partial-column update on pt=1 overlapping [0..9]
        updatePartitionedColumn(table, 1, 0L, "val", 10);
        Snapshot s5 = table.snapshotManager().latestSnapshot();

        DataField valField = table.rowType().getField("val");
        IndexManifestEntry indexPt1 =
                new IndexManifestEntry(
                        FileKind.ADD,
                        BinaryRow.singleColumn(1),
                        0,
                        new IndexFileMeta(
                                "btree",
                                "btree-pt1",
                                1L,
                                10L,
                                new GlobalIndexMeta(
                                        0L,
                                        9L,
                                        valField.id(),
                                        null,
                                        null,
                                        new DataEvolutionIndexSourceMeta(s1.id()).serialize()),
                                null));

        Set<String> opened = ConcurrentHashMap.newKeySet();
        FileStoreTable observed =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                opened.add(path.getName());
                                return super.newInputStream(path);
                            }
                        },
                        table.location());

        List<IndexManifestEntry> toRefresh =
                DataEvolutionGlobalIndexRefreshPlanner.findIndexesToRefresh(
                        observed,
                        s5,
                        null,
                        Collections.singletonList(indexPt1),
                        Collections.singletonList(valField));
        assertThat(toRefresh).containsExactly(indexPt1);
        assertThat(pt2Manifests).isNotEmpty();
        assertThat(pt3Manifests).isNotEmpty();
        assertThat(pt1DisjointManifests).isNotEmpty();
        assertThat(opened).doesNotContainAnyElementsOf(pt2Manifests);
        assertThat(opened).doesNotContainAnyElementsOf(pt3Manifests);
        assertThat(opened).doesNotContainAnyElementsOf(pt1DisjointManifests);
        assertThat(opened).anyMatch(name -> name.startsWith("manifest-"));

        // User partition predicate selecting only pt=2 must intersect to empty and open zero
        // data manifests for indexPt1.
        opened.clear();
        PartitionPredicate onlyPt2 =
                PartitionPredicate.fromMultiple(
                        table.schema().logicalPartitionType(),
                        Collections.singleton(BinaryRow.singleColumn(2)));
        assertThat(
                        DataEvolutionGlobalIndexRefreshPlanner.findIndexesToRefresh(
                                observed,
                                s5,
                                onlyPt2,
                                Collections.singletonList(indexPt1),
                                Collections.singletonList(valField)))
                .isEmpty();
        assertThat(opened)
                .noneMatch(
                        name -> name.startsWith("manifest-") && !name.startsWith("manifest-list-"));
    }

    private static void appendPartitionedRows(FileStoreTable table, int pt, int startId, int count)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < count; i++) {
                write.write(GenericRow.of(pt, startId + i, (startId + i) * 10));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static void updatePartitionedColumn(
            FileStoreTable table, int pt, long firstRowId, String column, int count)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite().withWriteType(table.rowType().project("pt", column));
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < count; i++) {
                write.write(GenericRow.of(pt, i + 1000));
            }
            List<CommitMessage> messages = write.prepareCommit();
            List<DataFileMeta> files =
                    ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles();
            files.set(0, files.get(0).assignFirstRowId(firstRowId));
            commit.commit(messages);
        }
    }

    private List<IndexManifestEntry> plan(
            List<ManifestEntry> dataEntries, IndexManifestEntry indexEntry) {
        return plan(dataEntries, Collections.singletonList(indexEntry));
    }

    private List<IndexManifestEntry> plan(
            List<ManifestEntry> dataEntries, List<IndexManifestEntry> indexEntries) {
        return plan(dataEntries, indexEntries, Collections.singletonList(VECTOR_FIELD));
    }

    private List<IndexManifestEntry> plan(
            List<ManifestEntry> dataEntries,
            List<IndexManifestEntry> indexEntries,
            List<DataField> indexedFields) {
        return DataEvolutionGlobalIndexRefreshPlanner.findIndexesToRefresh(
                schemaManager, dataEntries, indexEntries, indexedFields);
    }

    private List<IndexManifestEntry> bruteForcePlan(
            List<ManifestEntry> dataEntries, List<IndexManifestEntry> indexEntries) {
        List<IndexManifestEntry> result = new ArrayList<>();
        for (IndexManifestEntry indexEntry : indexEntries) {
            GlobalIndexMeta indexMeta = indexEntry.indexFile().globalIndexMeta();
            long scanSnapshotId =
                    DataEvolutionIndexSourceMeta.deserialize(indexMeta.sourceMeta())
                            .scanSnapshotId();
            for (ManifestEntry dataEntry : dataEntries) {
                DataFileMeta file = dataEntry.file();
                if (file.maxSequenceNumber() > scanSnapshotId
                        && file.nonNullRowIdRange().hasIntersection(indexMeta.rowRange())) {
                    result.add(indexEntry);
                    break;
                }
            }
        }
        return result;
    }

    private IndexManifestEntry index(
            String fileName,
            long from,
            long to,
            Long scanSnapshotId,
            BinaryRow partition,
            int bucket) {
        return index(fileName, from, to, scanSnapshotId, partition, bucket, null);
    }

    private IndexManifestEntry index(
            String fileName,
            long from,
            long to,
            Long scanSnapshotId,
            BinaryRow partition,
            int bucket,
            int[] extraFieldIds) {
        byte[] sourceMeta =
                scanSnapshotId == null
                        ? null
                        : new DataEvolutionIndexSourceMeta(scanSnapshotId).serialize();
        return new IndexManifestEntry(
                FileKind.ADD,
                partition,
                bucket,
                new IndexFileMeta(
                        "lumina",
                        fileName,
                        1L,
                        to - from + 1,
                        new GlobalIndexMeta(
                                from, to, VECTOR_FIELD.id(), extraFieldIds, null, sourceMeta),
                        null));
    }

    private IndexManifestEntry index(
            String fileName,
            String indexType,
            DataField indexField,
            long from,
            long to,
            long scanSnapshotId,
            BinaryRow partition,
            int bucket) {
        byte[] sourceMeta = new DataEvolutionIndexSourceMeta(scanSnapshotId).serialize();
        return new IndexManifestEntry(
                FileKind.ADD,
                partition,
                bucket,
                new IndexFileMeta(
                        indexType,
                        fileName,
                        1L,
                        to - from + 1,
                        new GlobalIndexMeta(from, to, indexField.id(), null, null, sourceMeta),
                        null));
    }

    private ManifestEntry data(
            String fileName,
            long firstRowId,
            long rowCount,
            long maxSequenceNumber,
            long schemaId,
            String... writeCols) {
        return data(
                fileName,
                firstRowId,
                rowCount,
                maxSequenceNumber,
                schemaId,
                BinaryRow.EMPTY_ROW,
                0,
                writeCols);
    }

    private ManifestEntry data(
            String fileName,
            long firstRowId,
            long rowCount,
            long maxSequenceNumber,
            long schemaId,
            BinaryRow partition,
            int bucket,
            String... writeCols) {
        List<String> physicalColumns = writeCols.length == 0 ? null : Arrays.asList(writeCols);
        DataFileMeta file =
                DataFileMeta.forAppend(
                        fileName,
                        1L,
                        rowCount,
                        SimpleStats.EMPTY_STATS,
                        maxSequenceNumber,
                        maxSequenceNumber,
                        schemaId,
                        Collections.emptyList(),
                        null,
                        null,
                        null,
                        null,
                        firstRowId,
                        physicalColumns);
        return ManifestEntry.create(FileKind.ADD, partition, bucket, 1, file);
    }

    private ManifestEntry dataWithWriteCols(
            String fileName,
            long firstRowId,
            long rowCount,
            long maxSequenceNumber,
            long schemaId,
            List<String> writeCols) {
        DataFileMeta file =
                DataFileMeta.forAppend(
                        fileName,
                        1L,
                        rowCount,
                        SimpleStats.EMPTY_STATS,
                        maxSequenceNumber,
                        maxSequenceNumber,
                        schemaId,
                        Collections.emptyList(),
                        null,
                        null,
                        null,
                        null,
                        firstRowId,
                        writeCols);
        return ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, 1, file);
    }

    private ManifestEntry dataWithWriteColsSequences(
            String fileName,
            long firstRowId,
            long rowCount,
            long maxSequenceNumber,
            long[] writeColsSequences,
            String... writeCols) {
        DataFileMeta file =
                data(fileName, firstRowId, rowCount, maxSequenceNumber, 1, writeCols)
                        .file()
                        .withWriteColsSequences(writeColsSequences);
        return ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, 1, file);
    }
}
