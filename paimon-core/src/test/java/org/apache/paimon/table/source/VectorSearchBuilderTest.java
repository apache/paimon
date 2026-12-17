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
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexMultiColumnWriter;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.bitmap.MultiValueGlobalIndexerFactory;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.testvector.TestVectorGlobalIndexer;
import org.apache.paimon.globalindex.testvector.TestVectorGlobalIndexerFactory;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FieldTransform;
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.Transform;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils.buildArrayIndex;
import static org.apache.paimon.predicate.VectorDistanceRange.atLeast;
import static org.apache.paimon.predicate.VectorDistanceRange.atMost;
import static org.apache.paimon.predicate.VectorDistanceRange.closed;
import static org.apache.paimon.table.source.DeletionVectorTestUtils.commitDeletionVectors;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link VectorSearchBuilder} using test-only brute-force vector index. */
public class VectorSearchBuilderTest extends TableTestBase {

    private static final String VECTOR_FIELD_NAME = "vec";
    private static final int DIMENSION = 2;

    @ParameterizedTest
    @ValueSource(doubles = {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY})
    public void testRangeRequiresFiniteBounds(double value) {
        assertThatThrownBy(() -> atMost(value))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Maximum vector distance must be finite");
        assertThatThrownBy(() -> atLeast(value))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Minimum vector distance must be finite");
        assertThatThrownBy(() -> closed(0.0, value)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testRangeRejectsInvertedBounds() {
        assertThatThrownBy(() -> closed(0.5, 0.25))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not exceed");
    }

    @Test
    public void testVectorDistanceRangeValueSemantics() throws Exception {
        assertThat(atMost(1)).isEqualTo(atMost(1)).hasSameHashCodeAs(atMost(1));
        assertThat(atLeast(1)).isNotEqualTo(atMost(1));
        assertThat(closed(-0.0, 1)).isEqualTo(closed(0.0, 1)).hasSameHashCodeAs(closed(0.0, 1));
        assertThat(InstantiationUtil.clone(closed(1, 2))).isEqualTo(closed(1, 2));
        assertThat(closed(1, 2).toString()).contains("1.0", "2.0");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1})
    public void testRangeRejectsNonPositiveLimit(int limit) throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        VectorSearchBuilder builder =
                getTableDefault()
                        .newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withLimit(limit);

        assertThatThrownBy(() -> builder.newVectorRangeRead(atMost(1.0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("withLimit");
    }

    @Test
    public void testRangeRejectsBuilderQueryVector() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        assertThatThrownBy(
                        () ->
                                getTableDefault()
                                        .newVectorSearchBuilder()
                                        .withVectorColumn(VECTOR_FIELD_NAME)
                                        .withVector(new float[] {0, 0})
                                        .newVectorRangeRead(atMost(1.0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("searchBatch");
    }

    @ParameterizedTest
    @ValueSource(strings = {"scan.fallback-branch", "scan.primary-branch"})
    public void testRangeRejectsBranchFallback(String option) throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        writeVectors(table, new float[][] {{1, 0}});
        table.createTag("fork_point");
        table.createBranch("alternate", "fork_point");
        FileStoreTable branchRead =
                FileStoreTableFactory.create(
                        table.fileIO(),
                        table.location(),
                        table.schema(),
                        Options.fromMap(Collections.singletonMap(option, "alternate")),
                        CatalogEnvironment.empty());
        assertThat(branchRead).isInstanceOf(FallbackReadFileStoreTable.class);

        VectorSearchBuilder builder =
                branchRead
                        .newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withOption(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "detail");
        assertThatThrownBy(() -> builder.newVectorRangeRead(atMost(0.1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("branch fallback");
        assertThat(
                        builder.withVector(new float[] {1, 0})
                                .withLimit(1)
                                .executeLocal()
                                .results()
                                .getLongCardinality())
                .isOne();
    }

    @Test
    public void testClosedRangeOnUnindexedRows() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        writeVectors(table, new float[][] {{0, 0}, {0.5F, 0}, {1, 0}, {2, 0}});
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder().withVectorColumn(VECTOR_FIELD_NAME);
        VectorRangeRead batch = builder.newVectorRangeRead(closed(0.25, 1.0));
        List<Long> first = new ArrayList<>();
        List<Long> second = new ArrayList<>();
        for (VectorRangeRead.Task task : batch.plan()) {
            batch.searchBatch(
                    task,
                    new float[][] {{0, 0}, {2, 0}},
                    (query, rowIds, scores) -> {
                        for (long rowId : rowIds) {
                            (query == 0 ? first : second).add(rowId);
                        }
                    });
        }
        assertThat(first).containsExactlyInAnyOrder(1L, 2L);
        assertThat(second).containsExactly(2L);

        RowType projection = table.rowType().project(Collections.singletonList("id"));
        VectorRangeRead single = builder.newVectorRangeRead(closed(0.25, 0.25));
        List<Integer> ids = new ArrayList<>();
        for (VectorRangeRead.Task task : single.plan()) {
            single.searchBatch(
                    task,
                    new float[][] {{0, 0}},
                    (query, rowIds, scores) -> {
                        try (RecordReader<InternalRow> reader =
                                single.createBatchReader(task, rowIds, scores, projection)) {
                            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
                        }
                    });
        }
        assertThat(ids).containsExactly(1);
    }

    @Test
    public void testVectorRangeTopKAggregatesTasksAndReadsFromSearchSnapshot() throws Exception {
        catalog.createTable(
                identifier(),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        float[][] indexed = {{0, 0}, {2, 0}, {1, 0}, {3, 0}};
        writeVectors(table, indexed);
        buildAndCommitIndex(table, indexed);
        write(
                table,
                GenericRow.of(4, new GenericArray(new float[] {1, 0})),
                GenericRow.of(5, new GenericArray(new float[] {-1, 0})),
                GenericRow.of(6, new GenericArray(new float[] {4, 0})));

        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withLimit(2)
                        .newVectorRangeRead(closed(1, 4));
        float[][] queries = {{0, 0}, {3, 0}, {6, 0}, {10, 0}};
        List<VectorRangeRead.Task> tasks = read.plan();
        assertThat(tasks).hasSize(2);
        assertThatThrownBy(
                        () -> read.searchBatch(tasks.get(0), queries, (query, ids, scores) -> {}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("searchTopK");

        VectorRangeRead.TopKResult result = read.searchTopK(queries);
        List<ScoredGlobalIndexResult> matches = result.results();
        assertThat(matches).hasSize(queries.length);
        assertThat(matches.get(0).results()).containsExactly(2L, 4L);
        assertThat(matches.get(1).results()).containsExactly(1L, 6L);
        assertThat(matches.get(2).results()).containsExactly(6L);
        assertThat(matches.get(2).scoreGetter().score(6)).isEqualTo(0.2F);
        assertThat(matches.get(3).results()).isEmpty();

        commitDeletionVectors(table, 2L);
        assertThat(read.searchTopK(new float[][] {{0, 0}}).results().get(0).results())
                .containsExactly(4L, 5L);
        RowType projection = table.rowType().project(Collections.singletonList("id"));
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = read.createTopKReader(result, 0, projection)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactlyInAnyOrder(2, 4);
        try (RecordReader<InternalRow> reader = read.createTopKReader(result, 3, projection)) {
            assertThat(reader.readBatch()).isNull();
        }
    }

    @Test
    public void testVectorRangeReadStreamsRawMatchesInChunks() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        float[][] stored = new float[4100][2];
        writeVectors(table, stored);
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorRangeRead(atMost(0.5));
        VectorRangeRead workerRead = InstantiationUtil.clone(read);
        RoaringNavigableMap64 matched = new RoaringNavigableMap64();
        AtomicInteger chunks = new AtomicInteger();
        for (VectorRangeRead.Task task : read.plan()) {
            workerRead.searchBatch(
                    task,
                    new float[][] {{0, 0}, {1, 0}},
                    (query, ids, scores) -> {
                        assertThat(query).isZero();
                        assertThat(ids.length).isBetween(1, 4096);
                        assertThat(scores.length).isEqualTo(ids.length);
                        for (int i = 0; i < ids.length; i++) {
                            assertThat(matched.contains(ids[i])).isFalse();
                            matched.add(ids[i]);
                            assertThat(scores[i]).isEqualTo(1F);
                        }
                        chunks.incrementAndGet();
                    });
        }
        assertThat(matched.getLongCardinality()).isEqualTo(stored.length);
        assertThat(chunks.get()).isGreaterThan(1);
        assertThat(
                        table.newVectorSearchBuilder()
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .withOption(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast")
                                .newVectorRangeRead(atMost(0.5))
                                .plan())
                .isEmpty();
    }

    @Test
    public void testRangeRejectsIncrementalAndNonFullSnapshotScanModes() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(0, new GenericArray(new float[] {0, 0})));
        write(table, GenericRow.of(1, new GenericArray(new float[] {0, 0})));
        write(table, GenericRow.of(2, new GenericArray(new float[] {0, 0})));

        Map<String, String> unsupportedCases = new HashMap<>();
        unsupportedCases.put(CoreOptions.INCREMENTAL_BETWEEN.key(), "1,2");
        unsupportedCases.put(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP.key(), "0,1000");
        unsupportedCases.put(CoreOptions.INCREMENTAL_TO_AUTO_TAG.key(), "tag1");
        unsupportedCases.put(CoreOptions.INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT.key(), "true");
        unsupportedCases.put(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(), "100");
        unsupportedCases.put(CoreOptions.SCAN_CREATION_TIME_MILLIS.key(), "100");
        unsupportedCases.put(CoreOptions.SCAN_BOUNDED_WATERMARK.key(), "100");
        unsupportedCases.put(CoreOptions.SCAN_BUCKET.key(), "0");
        unsupportedCases.put(CoreOptions.SCAN_MODE.key(), "latest-delta");

        for (Map.Entry<String, String> entry : unsupportedCases.entrySet()) {
            Map<String, String> opt = Collections.singletonMap(entry.getKey(), entry.getValue());
            FileStoreTable configured = table.copy(opt);
            VectorSearchBuilder fromTable =
                    configured.newVectorSearchBuilder().withVectorColumn(VECTOR_FIELD_NAME);
            assertThatThrownBy(() -> fromTable.newVectorRangeRead(atMost(1.0)))
                    .isInstanceOf(IllegalArgumentException.class);

            VectorSearchBuilder fromQuery =
                    table.newVectorSearchBuilder()
                            .withVectorColumn(VECTOR_FIELD_NAME)
                            .withOptions(opt);
            assertThatThrownBy(() -> fromQuery.newVectorRangeRead(atMost(1.0)))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        for (String unsupportedMode :
                Arrays.asList(
                        "incremental",
                        "compacted-full",
                        "from-file-creation-time",
                        "from-creation-timestamp")) {
            VectorSearchBuilder builder =
                    table.copy(
                                    Collections.singletonMap(
                                            CoreOptions.SCAN_MODE.key(), unsupportedMode))
                            .newVectorSearchBuilder()
                            .withVectorColumn(VECTOR_FIELD_NAME);
            assertThatThrownBy(() -> builder.newVectorRangeRead(atMost(1.0)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("scan.mode");
        }

        Map<String, String> diffOptions = new HashMap<>();
        diffOptions.put(CoreOptions.INCREMENTAL_BETWEEN.key(), "1,2");
        diffOptions.put(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        FileStoreTable diffTable = table.copy(diffOptions);
        List<Integer> diffIds = new ArrayList<>();
        try (RecordReader<InternalRow> diffReader =
                diffTable
                        .newReadBuilder()
                        .newRead()
                        .createReader(diffTable.newReadBuilder().newScan().plan())) {
            diffReader.forEachRemaining(row -> diffIds.add(row.getInt(0)));
        }
        assertThat(diffIds).containsExactly(1);
        VectorSearchBuilder diffRangeBuilder =
                diffTable.newVectorSearchBuilder().withVectorColumn(VECTOR_FIELD_NAME);
        assertThatThrownBy(() -> diffRangeBuilder.newVectorRangeRead(atMost(1.0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testPlanPacksAdjacentDisjointRawGapsUnderRowBudget() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        float[][] rows = new float[10][2];
        writeVectors(table, rows);
        // Index only odd rows [1..1], [3..3], [5..5], [7..7], leaving 5 small raw gaps.
        for (int odd = 1; odd < 9; odd += 2) {
            buildAndCommitVectorIndex(table, new float[][] {rows[odd]}, new Range(odd, odd));
        }
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorRangeRead(atMost(0.5));
        List<VectorRangeRead.Task> tasks = read.plan();
        // 4 indexed tasks + 1 packed raw task covering all 5 unindexed gaps.
        assertThat(tasks).hasSize(5);
        List<Integer> matchedIds = new ArrayList<>();
        RowType idProjection = table.rowType().project(Collections.singletonList("id"));
        for (VectorRangeRead.Task task : tasks) {
            read.searchBatch(
                    task,
                    new float[][] {{0, 0}},
                    (query, rowIds, scores) -> {
                        try (RecordReader<InternalRow> reader =
                                read.createBatchReader(task, rowIds, scores, idProjection)) {
                            reader.forEachRemaining(row -> matchedIds.add(row.getInt(0)));
                        }
                    });
        }
        assertThat(matchedIds).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    }

    @Test
    public void testRangeSnapshotOptionDoesNotChangeTopKSnapshots() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(10, new GenericArray(new float[] {0, 0})));
        String firstSnapshot = String.valueOf(table.snapshotManager().latestSnapshotId());
        write(table, GenericRow.of(20, new GenericArray(new float[] {0, 0})));
        long latestSnapshot = table.snapshotManager().latestSnapshotId();

        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVector(new float[] {0, 0})
                        .withOption(CoreOptions.SCAN_SNAPSHOT_ID.key(), firstSnapshot);
        assertThat(builder.newVectorScan().scan().snapshot().id()).isEqualTo(latestSnapshot);
        BatchVectorSearchBuilder batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withOption(CoreOptions.SCAN_SNAPSHOT_ID.key(), firstSnapshot);
        assertThat(batch.newVectorScan().scan().snapshot().id()).isEqualTo(latestSnapshot);

        VectorRangeRead range =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withOption(CoreOptions.SCAN_SNAPSHOT_ID.key(), firstSnapshot)
                        .newVectorRangeRead(atMost(0.5));
        RowType projection = table.rowType().project(Collections.singletonList("id"));
        List<Integer> ids = new ArrayList<>();
        for (VectorRangeRead.Task task : range.plan()) {
            range.searchBatch(
                    task,
                    new float[][] {{0, 0}},
                    (query, rowIds, scores) -> {
                        try (RecordReader<InternalRow> reader =
                                range.createBatchReader(task, rowIds, scores, projection)) {
                            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
                        }
                    });
        }
        assertThat(ids).containsExactly(10);
    }

    @Test
    public void testRangeReadsExpiredNumberedSnapshotFromTag() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        float[][] indexed = {{0, 0}, {0, 0}};
        writeVectors(table, indexed);
        buildAndCommitIndex(table, indexed);
        write(table, GenericRow.of(2, new GenericArray(new float[] {0, 0})));
        long taggedSnapshot = table.snapshotManager().latestSnapshotId();
        table.createTag("range_snapshot", taggedSnapshot);
        write(table, GenericRow.of(3, new GenericArray(new float[] {0, 0})));
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(table.snapshotManager().earliestSnapshotId()).isGreaterThan(taggedSnapshot);

        FileStoreTable tagged =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.SCAN_TAG_NAME.key(), "range_snapshot"));
        VectorRangeRead read =
                tagged.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(new PredicateBuilder(table.rowType()).greaterThan(0, 0))
                        .newVectorRangeRead(atMost(0.5));
        List<Integer> ids = new ArrayList<>();
        for (VectorRangeRead.Task task : read.plan()) {
            read.searchBatch(
                    task,
                    new float[][] {{0, 0}},
                    (query, rowIds, scores) -> {
                        try (RecordReader<InternalRow> reader =
                                read.createBatchReader(
                                        task,
                                        rowIds,
                                        scores,
                                        table.rowType().project(Collections.singletonList("id")))) {
                            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
                        }
                    });
        }
        assertThat(ids).containsExactlyInAnyOrder(1, 2);
    }

    @Test
    public void testVectorRangeReadUsesTaskSnapshotAndIncludesDistanceBoundary() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        FileStoreTable table = getTableDefault();
        float[][] indexed = {{0, 0}, {0, 0}};
        writeVectors(table, indexed);
        buildAndCommitIndex(table, indexed);
        write(
                table,
                GenericRow.of(2, new GenericArray(new float[] {0.5f, 0})),
                GenericRow.of(3, new GenericArray(new float[] {1, 0})),
                GenericRow.of(4, null));
        VectorRangeRead range =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(new PredicateBuilder(table.rowType()).greaterThan(0, 0))
                        .newVectorRangeRead(atMost(0.25));
        List<VectorRangeRead.Task> tasks = range.plan();
        assertThat(tasks).hasSize(2);
        write(table, GenericRow.of(5, new GenericArray(new float[] {0, 0})));

        Map<Integer, Float> scores = new HashMap<>();
        RowType projection = table.rowType().project(Collections.singletonList("id"));
        for (VectorRangeRead.Task task : tasks) {
            ByteArrayOutputStream serialized = new ByteArrayOutputStream();
            try (ObjectOutputStream out = new ObjectOutputStream(serialized)) {
                out.writeObject(task);
            }
            VectorRangeRead.Task deserialized;
            try (ObjectInputStream in =
                    new ObjectInputStream(new ByteArrayInputStream(serialized.toByteArray()))) {
                deserialized = (VectorRangeRead.Task) in.readObject();
            }
            range.searchBatch(
                    deserialized,
                    new float[][] {{0, 0}},
                    (query, rowIds, hitScores) -> {
                        try (RecordReader<InternalRow> reader =
                                range.createBatchReader(
                                        deserialized, rowIds, hitScores, projection)) {
                            RecordReader.RecordIterator<InternalRow> batch;
                            while ((batch = reader.readBatch()) != null) {
                                try {
                                    InternalRow row;
                                    while ((row = batch.next()) != null) {
                                        assertThat(
                                                        scores.put(
                                                                row.getInt(0),
                                                                ((ScoreRecordIterator<?>) batch)
                                                                        .returnedScore()))
                                                .isNull();
                                    }
                                } finally {
                                    batch.releaseBatch();
                                }
                            }
                        }
                    });
        }
        assertThat(scores).containsOnlyKeys(1, 2).containsEntry(1, 1F).containsEntry(2, 0.8F);
    }

    @Override
    protected Schema schemaDefault() {
        return vectorSchemaBuilder(VECTOR_FIELD_NAME).build();
    }

    protected Schema.Builder vectorSchemaBuilder(String vectorFieldName) {
        return withVectorSchemaOptions(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(vectorFieldName, new ArrayType(DataTypes.FLOAT())));
    }

    protected Schema.Builder hybridVectorSchemaBuilder() {
        return withVectorSchemaOptions(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("title_vec", new ArrayType(DataTypes.FLOAT()))
                        .column("body_vec", new ArrayType(DataTypes.FLOAT())));
    }

    protected Schema.Builder withVectorSchemaOptions(Schema.Builder builder) {
        return builder.option(CoreOptions.BUCKET.key(), "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option("test.vector.dimension", String.valueOf(DIMENSION))
                .option("test.vector.metric", "l2");
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    public void testVectorSearchRejectsInvalidColumnTypes(String mode) throws Exception {
        catalog.createTable(
                identifier(),
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column("id", DataTypes.BIGINT())
                                        .column(
                                                VECTOR_FIELD_NAME,
                                                DataTypes.ARRAY(DataTypes.FLOAT()))
                                        .column("label", DataTypes.STRING())
                                        .column("int_array", DataTypes.ARRAY(DataTypes.INT())))
                        .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), mode)
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        for (String column : Arrays.asList("id", "label", "int_array")) {
            assertInvalidVectorColumn(table, column);
        }

        float[][] vectors = {{1.0f, 0.0f}, {0.0f, 1.0f}};
        write(
                table,
                GenericRow.of(
                        101L,
                        new GenericArray(vectors[0]),
                        BinaryString.fromString("first"),
                        new GenericArray(new int[] {1, 0})),
                GenericRow.of(
                        102L,
                        new GenericArray(vectors[1]),
                        BinaryString.fromString("second"),
                        new GenericArray(new int[] {0, 1})));
        buildAndCommitIndex(table, vectors);
        assertThat(
                        table.newVectorSearchBuilder()
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .withVector(vectors[0])
                                .withLimit(1)
                                .executeLocal()
                                .results())
                .containsExactly(0L);
        for (String column : Arrays.asList("id", "label", "int_array")) {
            assertInvalidVectorColumn(table, column);
        }
    }

    private void assertInvalidVectorColumn(FileStoreTable table, String column) {
        String message =
                "Unsupported vector column type: "
                        + table.rowType().getField(column).type()
                        + " (column '"
                        + column
                        + "')";
        VectorSearchBuilder single =
                table.newVectorSearchBuilder()
                        .withVectorColumn(column)
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1);
        assertThatThrownBy(single::newVectorScan)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
        assertThatThrownBy(single::executeLocal)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
        BatchVectorSearchBuilder batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn(column)
                        .withVectors(new float[][] {{1.0f, 0.0f}, {0.0f, 1.0f}})
                        .withLimit(1);
        assertThatThrownBy(batch::newVectorScan)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
        assertThatThrownBy(batch::executeBatchLocal)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    @ParameterizedTest
    @MethodSource("supportedVectorColumnTypes")
    public void testVectorSearchAcceptsSupportedColumnTypesOnEmptyTable(DataType type)
            throws Exception {
        catalog.createTable(
                identifier(),
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column(VECTOR_FIELD_NAME, type))
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        assertThat(
                        table.newVectorSearchBuilder()
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .withVector(new float[] {1.0f, 0.0f})
                                .withLimit(1)
                                .executeLocal()
                                .results())
                .isEmpty();
        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVectors(new float[][] {{1.0f, 0.0f}, {0.0f, 1.0f}})
                        .withLimit(1)
                        .executeBatchLocal();
        assertThat(batch).hasSize(2);
        assertThat(batch).allSatisfy(result -> assertThat(result.results()).isEmpty());
    }

    private static Stream<DataType> supportedVectorColumnTypes() {
        return Stream.of(
                DataTypes.ARRAY(DataTypes.FLOAT()),
                DataTypes.VECTOR(DIMENSION, DataTypes.FLOAT()),
                DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.FLOAT())),
                DataTypes.ARRAY(DataTypes.VECTOR(DIMENSION, DataTypes.FLOAT())));
    }

    @Test
    public void testHybridSearchBuilderExposesRouteBuilders() throws Exception {
        catalog.createTable(
                identifier("hybrid_vector_builder_table"),
                hybridVectorSchemaBuilder().build(),
                false);
        FileStoreTable table = getTable(identifier("hybrid_vector_builder_table"));

        float[][] titleVectors = {{1.0f, 0.0f}, {0.9f, 0.1f}, {0.0f, 1.0f}};
        float[][] bodyVectors = {{0.0f, 1.0f}, {0.1f, 0.9f}, {1.0f, 0.0f}};
        writeTwoVectorColumns(table, titleVectors, bodyVectors);
        buildAndCommitIndex(table, "title_vec", titleVectors);
        buildAndCommitIndex(table, "body_vec", bodyVectors);

        HybridSearchBuilder builder =
                table.newHybridSearchBuilder()
                        .addVectorRoute("title_vec", new float[] {1.0f, 0.0f}, 2)
                        .addVectorRoute("body_vec", new float[] {0.0f, 1.0f}, 2, 2.0f)
                        .withLimit(2)
                        .withWeightedScoreRanker();
        List<HybridSearchBuilder.Route> routes = builder.routeBuilders();

        assertThat(routes).hasSize(2);

        List<HybridSearchBuilder.RouteResult> routeResults = new ArrayList<>();
        for (HybridSearchBuilder.Route route : routes) {
            routeResults.add(
                    builder.toRouteResult(route, route.vectorSearchBuilder().executeLocal()));
        }
        ScoredGlobalIndexResult ranked = builder.rank(routeResults);

        assertThat(ranked.results().getIntCardinality()).isEqualTo(2);
        assertThat(ranked.results()).contains(1L);
    }

    @Test
    public void testVectorSearchEndToEnd() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = {
            {1.0f, 0.0f},
            {0.95f, 0.1f},
            {0.1f, 0.95f},
            {0.98f, 0.05f},
            {0.0f, 1.0f},
            {0.05f, 0.98f}
        };

        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        // Query vector close to (1.0, 0.0) - should return rows 0,1,3
        float[] queryVector = {0.85f, 0.15f};
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(queryVector)
                        .withLimit(3)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result.results().isEmpty()).isFalse();

        // Read using the search result
        ReadBuilder readBuilder = table.newReadBuilder();
        List<Integer> ids = new ArrayList<>();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).isNotEmpty();
        assertThat(ids.size()).isLessThanOrEqualTo(3);
        // Row 0 (1.0, 0.0) should be the closest to query (0.85, 0.15)
        assertThat(ids).contains(0);
    }

    @Test
    public void testVectorSearchExcludesDeletedIndexedRows() throws Exception {
        catalog.createTable(
                identifier("vector_search_deleted_indexed_rows"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("vector_search_deleted_indexed_rows"));

        float[][] vectors = {{0.0f, 0.0f}, {1.0f, 0.0f}, {2.0f, 0.0f}, {3.0f, 0.0f}};
        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);
        commitDeletionVectors(table, 0L, 1L);

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result.results().getLongCardinality()).isEqualTo(2);
        assertThat(result.results()).contains(2L, 3L);
        assertThat(result.results()).doesNotContain(0L, 1L);
        assertThat(readIds(table, result)).containsExactly(2, 3);
    }

    @Test
    public void testVectorSearchExcludesDeletedRowsAcrossOverlappingPartialColumnFiles()
            throws Exception {
        catalog.createTable(
                identifier("vector_search_overlapping_partial_column"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("vector_search_overlapping_partial_column"));

        float[][] vectors = {{0.0f, 0.0f}, {1.0f, 0.0f}, {2.0f, 0.0f}, {3.0f, 0.0f}};
        writeVectors(table, vectors);
        // A partial-column file over the same [0,3] row-id range that carries no
        // deletion vector; its range must not re-add the deleted rows.
        writeOverlappingIdColumn(table, vectors.length);
        buildAndCommitIndex(table, vectors);
        commitDeletionVectors(table, 0L, 1L);

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(4)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result.results()).contains(2L, 3L);
        assertThat(result.results()).doesNotContain(0L, 1L);
        assertThat(readIds(table, result)).containsExactly(2, 3);
    }

    @Test
    public void testVectorSearchPinsLiveRowFilterToPlanSnapshot() throws Exception {
        catalog.createTable(
                identifier("vector_search_pinned_snapshot"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("vector_search_pinned_snapshot"));

        float[][] vectors = {{0.0f, 0.0f}, {1.0f, 0.0f}, {2.0f, 0.0f}, {3.0f, 0.0f}};
        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(4)
                        .withVectorColumn(VECTOR_FIELD_NAME);
        VectorScan.Plan plan = builder.newVectorScan().scan();

        // Delete row 0 after planning. The read stays pinned to the plan's
        // snapshot, so row 0 (live when planned) is still returned.
        commitDeletionVectors(table, 0L);

        GlobalIndexResult result = builder.newVectorRead().read(plan);
        assertThat(result.results()).contains(0L);
    }

    @Test
    public void testRawFallbackPinsDataReadToPlanSnapshot() throws Exception {
        catalog.createTable(
                identifier("vector_raw_search_pinned_snapshot"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("vector_raw_search_pinned_snapshot"));

        writeVectors(table, new float[][] {{0.0f, 0.0f}, {1.0f, 0.0f}});
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME);
        VectorScan.Plan plan = builder.newVectorScan().scan();

        // A deletion vector committed after planning must not affect the snapshot pinned by the
        // plan, including its raw fallback side.
        commitDeletionVectors(table, 0L);

        GlobalIndexResult result = builder.newVectorRead().read(plan);
        assertThat(result.results()).containsExactlyInAnyOrder(0L, 1L);
    }

    @Test
    public void testVectorLiveRowPlanningSkipsUnindexedDeletionVectors() throws Exception {
        catalog.createTable(
                identifier("vector_search_unindexed_deletion_vector"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("vector_search_unindexed_deletion_vector"));

        float[][] indexedVectors = {{0.0f, 0.0f}, {1.0f, 0.0f}};
        writeVectors(table, indexedVectors);
        writeVectors(table, new float[][] {{2.0f, 0.0f}, {3.0f, 0.0f}});
        buildAndCommitVectorIndex(table, indexedVectors, new Range(0, 1));
        commitDeletionVectors(table, 3L);

        DeletionFile unindexedDeletionFile = null;
        for (Split split : table.newSnapshotReader().read().splits()) {
            if (!(split instanceof DataSplit)) {
                continue;
            }
            DataSplit dataSplit = (DataSplit) split;
            List<DeletionFile> deletionFiles = dataSplit.deletionFiles().orElse(null);
            if (deletionFiles == null) {
                continue;
            }
            for (int i = 0; i < dataSplit.dataFiles().size(); i++) {
                if (dataSplit
                        .dataFiles()
                        .get(i)
                        .nonNullRowIdRange()
                        .hasIntersection(new Range(3, 3))) {
                    unindexedDeletionFile = deletionFiles.get(i);
                }
            }
        }
        assertThat(unindexedDeletionFile).isNotNull();
        assertThat(table.fileIO().delete(new Path(unindexedDeletionFile.path()), false)).isTrue();

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result.results()).containsExactly(0L, 1L);
    }

    @Test
    public void testBatchVectorSearchExcludesDeletedIndexedRows() throws Exception {
        catalog.createTable(
                identifier("batch_vector_search_deleted_indexed_rows"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("batch_vector_search_deleted_indexed_rows"));

        float[][] vectors = {{0.0f, 0.0f}, {1.0f, 0.0f}, {2.0f, 0.0f}, {3.0f, 0.0f}};
        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);
        commitDeletionVectors(table, 0L, 3L);

        List<GlobalIndexResult> results =
                table.newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {{0.0f, 0.0f}, {3.0f, 0.0f}})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeBatchLocal();

        assertThat(results).hasSize(2);
        assertThat(results.get(0).results()).contains(1L);
        assertThat(results.get(0).results()).doesNotContain(0L);
        assertThat(results.get(1).results()).contains(2L);
        assertThat(results.get(1).results()).doesNotContain(3L);
    }

    @Test
    public void testVectorSearchWithCosineMetric() throws Exception {
        // Create a table with cosine metric
        catalog.createTable(
                identifier("cosine_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option("test.vector.metric", "cosine")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("cosine_table"));

        float[][] vectors = {
            {1.0f, 0.0f},
            {0.707f, 0.707f},
            {0.0f, 1.0f},
        };

        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        // Query along x-axis: closest should be (1,0), then (0.707,0.707), then (0,1)
        float[] queryVector = {1.0f, 0.0f};
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(queryVector)
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).hasSize(2);
        // Row 0 (1,0) has cosine similarity = 1.0, row 1 (0.707,0.707) ~ 0.707
        assertThat(ids).contains(0, 1);
    }

    @Test
    public void testVectorSearchEmptyResult() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        // Write data but no index - should return empty result
        float[][] vectors = {{1.0f, 0.0f}, {0.0f, 1.0f}};
        writeVectors(table, vectors);

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result.results().isEmpty()).isTrue();
    }

    @Test
    public void testFullModeRawOnlyUsesConfiguredMetric() throws Exception {
        catalog.createTable(
                identifier("full_search_raw_only_cosine_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "full")
                        .option("test.vector.metric", "cosine")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("full_search_raw_only_cosine_table"));

        float[][] vectors = {{100.0f, 0.0f}, {0.9f, 0.1f}};
        writeVectors(table, vectors);

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result.results()).containsExactly(0L);
    }

    @Test
    public void testVectorSearchFullModeScansUnindexedData() throws Exception {
        catalog.createTable(
                identifier("full_search_cosine_table"),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(VECTOR_FIELD_NAME, new ArrayType(DataTypes.FLOAT()))
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .option("test.vector.dimension", String.valueOf(DIMENSION))
                        .option("test.vector.metric", "cosine")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("full_search_cosine_table"));

        float[][] vectors = {
            {0.0f, 1.0f},
            {0.1f, 0.9f},
            {0.5f, 0.0f},
            {0.99f, 0.01f}
        };
        writeVectors(table, vectors);

        buildAndCommitVectorIndex(table, new float[][] {vectors[0], vectors[1]}, new Range(0, 1));

        TestVectorGlobalIndexer.resetMetricCalls();
        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorScan()
                        .scan();
        assertThat(indexVectorSearchSplits(plan.splits())).hasSize(1);
        assertThat(rawVectorSearchSplits(plan.splits())).hasSize(1);
        assertThat(rawVectorSearchSplits(plan.splits()).get(0).rowRanges())
                .containsExactly(new Range(2, 3));

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result.results()).containsExactlyInAnyOrder(2L, 3L);
        assertThat(TestVectorGlobalIndexer.metricCalls()).isGreaterThan(0);
    }

    @ParameterizedTest
    @ValueSource(floats = {1.0e20f, 1.0e-23f})
    public void testRawCosineTopKIsInvariantToVectorScale(float scale) throws Exception {
        Identifier id = identifier("scaled_raw_cosine");
        catalog.createTable(
                id,
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "full")
                        .option("test.vector.metric", "cosine")
                        .build(),
                false);
        FileStoreTable table = getTable(id);
        writeVectors(table, new float[][] {{-scale, 0f}, {scale, 0f}, {0f, scale}});

        ScoredGlobalIndexResult result =
                (ScoredGlobalIndexResult)
                        table.newVectorSearchBuilder()
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .withVector(new float[] {scale, 0f})
                                .withLimit(1)
                                .executeLocal();

        assertThat(result.results()).containsExactly(1L);
        assertThat(result.scoreGetter().score(1L)).isEqualTo(1f);
    }

    @ParameterizedTest
    @CsvSource({
        "global-index.test-vector-ann.index-columns,true",
        "global-index.test-vector-ann.index-columns,false",
        "global-index.test-vector-ann.index-column,true",
        "global-index.test-vector-ann.index-column,false",
        "fields.vec.pk-vector.index.type,true",
        "fields.vec.pk-vector.index.type,false"
    })
    public void testConfiguredTypesReachRawSingleAndBatchQueries(String key, boolean tableOption)
            throws Exception {
        Identifier identifier = identifier("raw_type_hint_" + key.replace('.', '_') + tableOption);
        Schema.Builder schema =
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full");
        String value =
                key.startsWith("global-index.")
                        ? VECTOR_FIELD_NAME
                        : TestVectorGlobalIndexerFactory.IDENTIFIER;
        if (tableOption) {
            schema.option(key, value);
        }
        catalog.createTable(identifier, schema.build(), false);
        FileStoreTable table = getTable(identifier);
        writeVectors(table, new float[][] {{1.0f, 0.0f}, {0.0f, 1.0f}});
        Map<String, String> queryOptions =
                tableOption ? Collections.emptyMap() : Collections.singletonMap(key, value);
        VectorSearchBuilder single =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1)
                        .withOptions(queryOptions);
        RawVectorSearchSplit raw =
                rawVectorSearchSplits(single.newVectorScan().scan().splits()).get(0);
        assertThat(raw.indexType()).isEqualTo(TestVectorGlobalIndexerFactory.IDENTIFIER);
        assertThat(single.executeLocal().results()).containsExactly(0L);
        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVectors(new float[][] {{1.0f, 0.0f}, {0.0f, 1.0f}})
                        .withLimit(1)
                        .withOptions(queryOptions)
                        .executeBatchLocal();
        assertThat(batch).hasSize(2);
        assertThat(batch.get(0).results()).containsExactly(0L);
        assertThat(batch.get(1).results()).containsExactly(1L);
    }

    @Test
    public void testVectorSearchFastModeSkipsUnindexedDataByDefault() throws Exception {
        catalog.createTable(
                identifier("fast_search_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME).build(),
                false);
        FileStoreTable table = getTable(identifier("fast_search_table"));

        float[][] vectors = {
            {0.0f, 1.0f},
            {0.1f, 0.9f},
            {1.0f, 0.0f},
            {0.95f, 0.05f}
        };
        writeVectors(table, vectors);

        buildAndCommitVectorIndex(table, new float[][] {vectors[0], vectors[1]}, new Range(0, 1));

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result.results()).doesNotContain(2L, 3L);
    }

    @Test
    public void testVectorSearchFullModeScansFilteredUnindexedData() throws Exception {
        catalog.createTable(
                identifier("full_search_filtered_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("full_search_filtered_table"));

        float[][] vectors = {
            {0.0f, 1.0f},
            {0.1f, 0.9f},
            {1.0f, 0.0f},
            {0.95f, 0.05f}
        };
        writeVectors(table, vectors);

        Range indexedRange = new Range(0, 1);
        buildAndCommitVectorIndex(table, new float[][] {vectors[0], vectors[1]}, indexedRange);
        buildAndCommitBTreeIndex(table, new int[] {0, 1}, indexedRange);

        Predicate filter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2);
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(filter)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result.results()).containsExactlyInAnyOrder(2L, 3L);
    }

    @Test
    void testPartialOrPostFilterRecall() throws Exception {
        Identifier id = identifier("partial_or_recall");
        catalog.createTable(
                id,
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("tags", new ArrayType(DataTypes.STRING()))
                                        .column(
                                                VECTOR_FIELD_NAME,
                                                new ArrayType(DataTypes.FLOAT())))
                        .option(CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(), "1")
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "fast")
                        .build(),
                false);
        FileStoreTable table = getTable(id);
        float[][] vectors = {{0f, 1f}, {0.2f, 0.8f}, {1f, 0f}};
        writeVectorsWithTags(table, vectors, -1);
        buildAndCommitVectorIndex(table, new float[][] {vectors[0]}, new Range(0, 0));
        buildAndCommitVectorIndex(table, new float[][] {vectors[1], vectors[2]}, new Range(1, 2));
        buildAndCommitBTreeIndex(table, new int[] {0, 1, 2}, new Range(0, 2));

        // The only match is outside the first ANN candidate on the second shard.
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate indexed = builder.equal(0, 2);
        Predicate filter = PredicateBuilder.or(indexed, builder.isNull(1));
        Supplier<VectorSearchBuilder> topOne =
                () ->
                        table.newVectorSearchBuilder()
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .withVector(vectors[0])
                                .withLimit(1);
        VectorSearchBuilder search = topOne.get().withFilter(filter);
        VectorScan.Plan plan = search.newVectorScan().scan();
        DataEvolutionVectorRead driver = (DataEvolutionVectorRead) search.newVectorRead();
        assertThat(driver.read(plan).results()).containsExactly(2L);

        List<IndexVectorSearchSplit> splits = indexVectorSearchSplits(plan.splits());
        assertThat(splits).hasSize(2);
        DataEvolutionVectorRead worker = InstantiationUtil.clone(driver);
        RoaringNavigableMap64 hits = new RoaringNavigableMap64();
        for (IndexVectorSearchSplit original : splits) {
            IndexVectorSearchSplit split = InstantiationUtil.clone(original);
            RoaringNavigableMap64 exactMatches = driver.postFilterMatches(original);
            if (original.rowRangeStart() == 0) {
                assertThat(exactMatches).isNull();
            } else {
                assertThat(exactMatches).containsExactly(2L);
            }
            hits.or(
                    worker.eval(
                                    worker.createGlobalIndexer(Collections.singletonList(split)),
                                    table.store().pathFactory().globalIndexFileFactory(),
                                    split.rowRangeStart(),
                                    split.rowRangeEnd(),
                                    split.vectorIndexFiles(),
                                    vectors[0],
                                    1,
                                    null,
                                    exactMatches == null
                                            ? null
                                            : InstantiationUtil.clone(exactMatches),
                                    java.util.concurrent.ForkJoinPool.commonPool())
                            .join()
                            .get()
                            .results());
        }
        assertThat(hits).containsExactly(2L);

        // An indexed conjunct supplies candidates, but cannot prove that tags is null.
        Predicate partial = PredicateBuilder.and(builder.equal(0, 1), builder.isNull(1));
        Predicate either = PredicateBuilder.or(indexed, partial);
        Predicate guard = builder.isNotNull(0);
        for (Predicate condition :
                Arrays.asList(
                        either,
                        PredicateBuilder.or(
                                indexed, PredicateBuilder.and(indexed, builder.isNull(1))),
                        PredicateBuilder.and(guard, either),
                        PredicateBuilder.and(filter, either),
                        PredicateBuilder.or(
                                PredicateBuilder.and(guard, indexed),
                                PredicateBuilder.and(guard, partial)))) {
            assertThat(topOne.get().withFilter(condition).executeLocal().results())
                    .as("%s", condition)
                    .containsExactly(2L);
        }
        // A non-redundant outer condition must still restrict the proven rows.
        assertThat(
                        topOne.get()
                                .withFilter(PredicateBuilder.and(builder.equal(0, 1), either))
                                .executeLocal()
                                .results())
                .isEmpty();

        // When the other arm also matches, keep the closer post-filter candidate.
        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVectors(new float[][] {vectors[0], vectors[2]})
                        .withFilter(PredicateBuilder.or(indexed, builder.isNotNull(1)))
                        .withLimit(1)
                        .executeBatchLocal();
        assertThat(batch.get(0).results()).containsExactly(0L);
        assertThat(batch.get(1).results()).containsExactly(2L);
    }

    @Test
    public void testVectorSearchFilterIndexCannotEvaluate() throws Exception {
        FileStoreTable table = createVectorTableWithTags();

        // IS NOT NULL on the multivalue-indexed array column is a function the reader
        // cannot evaluate; the scalar pre-filter must step aside and let the exact
        // final-read filter decide instead of answering "no rows match"
        Predicate filter =
                new PredicateBuilder(table.rowType())
                        .isNotNull(table.rowType().getFieldIndex("tags"));
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(filter)
                        .executeLocal();

        assertThat(result.results()).containsExactly(1L, 2L);
        assertThat(readIds(table, result)).containsExactly(1, 2);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testArrayGuardRecall(String mode) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode);
        options.put(CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(), "1");
        FileStoreTable table = createVectorTableWithTags().copy(options);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate contains = builder.arrayContains(1, BinaryString.fromString("t2"));
        Predicate guard = builder.isNotNull(1);
        Predicate either = PredicateBuilder.or(contains, builder.equal(0, 999));
        // Row 0 is the nearest but has null tags. Only the index can recover row 2.
        for (Predicate condition :
                Arrays.asList(
                        either,
                        PredicateBuilder.and(guard, either),
                        PredicateBuilder.and(
                                PredicateBuilder.or(contains, builder.equal(0, 0)), guard))) {
            assertThat(
                            table.newVectorSearchBuilder()
                                    .withVector(new float[] {0f, 0f})
                                    .withVectorColumn(VECTOR_FIELD_NAME)
                                    .withLimit(1)
                                    .withFilter(condition)
                                    .executeLocal()
                                    .results())
                    .as("%s", condition)
                    .containsExactly(2L);
        }
    }

    private FileStoreTable createVectorTableWithTags() throws Exception {
        catalog.createTable(
                identifier("vector_search_unsupported_scalar_predicate"),
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("tags", new ArrayType(DataTypes.STRING()))
                                        .column(
                                                VECTOR_FIELD_NAME,
                                                new ArrayType(DataTypes.FLOAT())))
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("vector_search_unsupported_scalar_predicate"));

        // Row 0 is nearest to the query but has null tags.
        float[][] vectors = {{0.0f, 0.0f}, {1.0f, 0.0f}, {2.0f, 0.0f}, {3.0f, 0.0f}};
        writeVectorsWithTags(table, vectors, 0);
        buildAndCommitIndex(table, vectors);
        buildAndCommitMultiValueIndex(table, vectors.length);

        return table;
    }

    private Schema.Builder arraySchema() {
        return withVectorSchemaOptions(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(VECTOR_FIELD_NAME, DataTypes.ARRAY(DataTypes.FLOAT()))
                        .column(
                                "tags",
                                DataTypes.ARRAY(
                                        RowType.of(
                                                new DataField(10, "key", DataTypes.INT()),
                                                new DataField(11, "value", DataTypes.INT())))));
    }

    private RoaringNavigableMap64 searchWithFilter(
            FileStoreTable table, float[] vector, Predicate filter, int limit) throws Exception {
        return table.newVectorSearchBuilder()
                .withVectorColumn(VECTOR_FIELD_NAME)
                .withVector(vector)
                .withFilter(filter)
                .withLimit(limit)
                .executeLocal()
                .results();
    }

    private void writeTaggedVectors(FileStoreTable table, float[][] vectors, GenericArray... tags)
            throws Exception {
        GenericRow[] rows = new GenericRow[vectors.length];
        for (int i = 0; i < vectors.length; i++) {
            rows[i] = GenericRow.of(i, new GenericArray(vectors[i]), tags[i]);
        }
        write(table, rows);
    }

    private FileStoreTable createArrayTable(String mode) throws Exception {
        Identifier identifier = identifier("mixed_array_coverage");
        catalog.createTable(
                identifier,
                arraySchema()
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                        .option(CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), "false")
                        .build(),
                false);
        return getTable(identifier);
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false",
        "fast,true",
        "full,false",
        "full,true",
        "detail,false",
        "detail,true"
    })
    void testPartialArrayOrPreservesPostFilterCandidates(String mode, boolean refine)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(), "1");
        options.put(
                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), Boolean.toString(refine));
        FileStoreTable table = createArrayTable(mode).copy(options);
        float[][] vectors = {{0f, 1f}, {1f, 0f}};
        GenericArray[] tags = {
            new GenericArray(new Object[] {GenericRow.of(2, 7)}),
            new GenericArray(new Object[] {GenericRow.of(1, 8)})
        };
        writeTaggedVectors(table, vectors, tags);
        buildAndCommitIndex(table, vectors);
        buildArrayIndex(table, tags, "key", 0);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate missing = builder.arrayContains("tags.value", 99);
        assertThat(searchWithFilter(table, vectors[0], key, 1)).containsExactly(1L);
        // The indexed match lies outside the first ANN candidate.
        assertThat(searchWithFilter(table, vectors[0], PredicateBuilder.or(key, missing), 1))
                .containsExactly(1L);

        // The nearest row matches only the unindexed arm. Both arms compete for Top-K.
        Predicate both = PredicateBuilder.or(key, builder.arrayContains("tags.value", 7));
        VectorSearchBuilder single =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVector(vectors[0])
                        .withFilter(both);
        assertThat(single.withLimit(1).executeLocal().results()).containsExactly(0L);
        assertThat(single.withLimit(2).executeLocal().results()).containsExactly(0L, 1L);
        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVectors(vectors)
                        .withFilter(both)
                        .withLimit(1)
                        .executeBatchLocal();
        assertThat(batch.get(0).results()).containsExactly(0L);
        assertThat(batch.get(1).results()).containsExactly(1L);

        // The unindexed arm alone can match the nearest candidate.
        Predicate unindexed =
                PredicateBuilder.or(
                        builder.arrayContains("tags.key", 3),
                        builder.arrayContains("tags.value", 7));
        assertThat(searchWithFilter(table, vectors[0], unindexed, 1)).containsExactly(0L);
    }

    @Test
    void testPartialVectorArrayDisjunction() throws Exception {
        FileStoreTable table =
                createArrayTable("fast")
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast"));
        GenericArray tags =
                new GenericArray(new Object[] {GenericRow.of(1, 7), GenericRow.of(2, 8)});
        float[] vector = {0f, 1f};
        write(table, GenericRow.of(0, new GenericArray(vector), tags));
        buildAndCommitIndex(table, new float[][] {vector});
        buildArrayIndex(table, new GenericArray[] {tags}, "key", 0);
        write(table, GenericRow.of(1, new GenericArray(vector), tags));
        buildArrayIndex(table, new GenericArray[] {tags}, "key,value", 1);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate second = builder.arrayContains("tags.key", 2);
        Predicate other = builder.arrayContains("tags.key", 3);
        Predicate missing = builder.arrayContains("tags.value", 99);
        Predicate partial = PredicateBuilder.and(key, missing);
        for (Predicate predicate :
                Arrays.asList(
                        key,
                        PredicateBuilder.or(key, missing),
                        PredicateBuilder.or(key, partial),
                        PredicateBuilder.or(partial, key),
                        PredicateBuilder.and(second, key),
                        PredicateBuilder.or(
                                PredicateBuilder.and(second, key),
                                PredicateBuilder.and(second, missing)),
                        PredicateBuilder.and(second, PredicateBuilder.or(key, missing)),
                        PredicateBuilder.and(PredicateBuilder.or(missing, key), second),
                        PredicateBuilder.or(
                                other,
                                PredicateBuilder.and(second, PredicateBuilder.or(key, missing))))) {
            assertThat(searchWithFilter(table, vector, predicate, 1)).containsExactly(0L);
        }
        assertThat(searchWithFilter(table, vector, PredicateBuilder.or(other, partial), 1))
                .isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testRawRangesExcludedFromPostFilter(String mode) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(TestVectorGlobalIndexer.OPT_REVERSE_SCORE, "true");
        options.put(CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(), "1");
        FileStoreTable table = createArrayTable(mode).copy(options);
        float[][] vectors = {{0f, 0f}, {10f, 0f}, {1f, 0f}, {2f, 0f}};
        GenericArray hit = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        GenericArray miss = new GenericArray(new Object[] {GenericRow.of(2, 8)});
        writeTaggedVectors(table, vectors, hit, miss, hit, miss);
        buildAndCommitVectorIndex(table, new float[][] {vectors[0], vectors[1]}, new Range(0, 1));
        buildAndCommitVectorIndex(table, new float[][] {vectors[2]}, new Range(2, 2));
        buildArrayIndex(table, new GenericArray[] {hit, miss, hit}, "key", 0);
        buildArrayIndex(table, new GenericArray[] {miss}, "value", 3);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.or(
                        builder.arrayContains("tags.key", 1),
                        builder.arrayContains("tags.value", 99));
        RoaringNavigableMap64 single = searchWithFilter(table, vectors[0], filter, 1);
        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVectors(new float[][] {vectors[0], vectors[2]})
                        .withFilter(filter)
                        .withLimit(1)
                        .executeBatchLocal();
        assertThat(single).containsExactly(0L);
        assertThat(batch.get(0).results()).containsExactly(0L);
        assertThat(batch.get(1).results()).containsExactly(2L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testArrayIndexReadOnce(String mode) throws Exception {
        FileStoreTable table = createArrayTable(mode);
        float[][] vectors = {{0f, 1f}, {1f, 0f}};
        GenericArray[] tags = {new GenericArray(new Object[] {GenericRow.of(1, 7)}), null};
        writeTaggedVectors(table, vectors, tags);
        buildAndCommitIndex(table, vectors);
        buildArrayIndex(table, tags, "key", 0);

        Map<Path, Integer> reads = new ConcurrentHashMap<>();
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        reads.merge(path, 1, Integer::sum);
                        return super.newInputStream(path);
                    }
                };
        table = FileStoreTableFactory.create(io, table.location());
        VectorSearchBuilder search =
                table.newVectorSearchBuilder()
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withVector(vectors[0])
                        .withLimit(1)
                        .withFilter(
                                new PredicateBuilder(table.rowType()).arrayContains("tags.key", 1));
        VectorScan.Plan plan = search.newVectorScan().scan();
        assertThat(rawVectorSearchSplits(plan.splits())).isEmpty();
        IndexFileMeta file =
                indexVectorSearchSplits(plan.splits()).get(0).scalarIndexFiles().get(0);
        Path path = table.store().pathFactory().globalIndexFileFactory().toPath(file);
        assertThat(reads).doesNotContainKey(path);
        assertThat(search.newVectorRead().read(plan).results()).containsExactly(0L);
        assertThat(reads).containsEntry(path, 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testConfirmedArrayMatches(String mode) throws Exception {
        FileStoreTable table = createArrayTable(mode);
        GenericArray first = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        GenericArray second = new GenericArray(new Object[] {GenericRow.of(2, 8)});
        float[][] vectors = {{0f, 1f}, {1f, 0f}, {1f, 1f}};
        writeTaggedVectors(table, vectors, first, second, null);
        buildAndCommitIndex(table, vectors);
        buildAndCommitBTreeIndex(table, new int[] {0, 1, 2}, new Range(0, 2));
        buildArrayIndex(table, new GenericArray[] {first, second, null}, "key", 0);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate partial =
                PredicateBuilder.and(
                        builder.arrayContains("tags.key", 2),
                        builder.arrayContains("tags.value", 99));
        Predicate guard = builder.isNotNull(2);
        Predicate either = PredicateBuilder.or(key, builder.arrayContains("tags.key", 2));
        Predicate guarded = PredicateBuilder.and(guard, either);
        assertThat(searchWithFilter(table, vectors[1], guarded, 2)).containsExactly(0L, 1L);

        Predicate nullRow = builder.equal(0, 2);
        Predicate projectedGuard = builder.isNotNull(builder.arrayField(2, "key"));
        Predicate keyOrNullRow = PredicateBuilder.or(key, nullRow);
        Predicate guardOrSecond = PredicateBuilder.or(guard, builder.equal(0, 1));
        Predicate both = PredicateBuilder.and(keyOrNullRow, PredicateBuilder.or(guard, nullRow));
        assertThat(searchWithFilter(table, vectors[1], both, 2)).containsExactly(0L, 2L);

        Predicate disjunction = PredicateBuilder.or(builder.equal(0, 0), partial);
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.and(projectedGuard, key),
                        PredicateBuilder.and(guard, keyOrNullRow),
                        PredicateBuilder.and(keyOrNullRow, guardOrSecond),
                        PredicateBuilder.and(guardOrSecond, keyOrNullRow),
                        PredicateBuilder.and(
                                key,
                                PredicateBuilder.or(
                                        PredicateBuilder.and(guard, builder.equal(0, 0)), nullRow)),
                        PredicateBuilder.and(PredicateBuilder.or(projectedGuard, nullRow), key),
                        PredicateBuilder.or(
                                PredicateBuilder.and(guard, key),
                                PredicateBuilder.and(guard, nullRow)),
                        PredicateBuilder.and(disjunction, guard, key),
                        PredicateBuilder.and(guard, key, disjunction),
                        PredicateBuilder.or(
                                PredicateBuilder.and(guard, key, builder.equal(0, 0)), partial),
                        PredicateBuilder.or(key, partial),
                        PredicateBuilder.or(partial, key),
                        PredicateBuilder.and(guard, key),
                        PredicateBuilder.and(
                                guard, builder.arraysOverlap("tags.key", Arrays.asList(1, 3))),
                        PredicateBuilder.and(
                                guard,
                                builder.arrayContainsAll(
                                        "tags.key", Collections.singletonList(1))))) {
            assertThat(searchWithFilter(table, vectors[1], filter, 2))
                    .as("%s", filter)
                    .containsExactly(0L);
        }
    }

    @ParameterizedTest
    @CsvSource({"full,false", "detail,false", "full,true", "detail,true"})
    void testPartialVectorCoverageOrder(String mode, boolean refine) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast");
        options.put(
                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), Boolean.toString(refine));
        FileStoreTable table = createArrayTable(mode).copy(options);
        float[][] vectors = {{0f, 1f}, {1f, 0f}};
        GenericArray[] tags = {
            new GenericArray(new Object[] {GenericRow.of(2, 0)}),
            new GenericArray(new Object[] {GenericRow.of(2, 7)}),
            new GenericArray(new Object[] {GenericRow.of(1, 0)})
        };
        write(
                table,
                GenericRow.of(0, new GenericArray(vectors[0]), tags[0]),
                GenericRow.of(1, new GenericArray(vectors[1]), tags[1]),
                GenericRow.of(2, new GenericArray(vectors[0]), tags[2]));
        buildAndCommitVectorIndex(table, vectors, new Range(0, 1));
        for (int i = 0; i < tags.length; i++) {
            buildArrayIndex(table, new GenericArray[] {tags[i]}, i == 1 ? "value" : "key", i);
        }
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate missing = builder.arrayContains("tags.value", 8);
        Predicate value = builder.arrayContains("tags.value", 7);
        for (Predicate branch :
                Arrays.asList(
                        PredicateBuilder.and(key, missing), PredicateBuilder.and(missing, key))) {
            assertThat(searchWithFilter(table, vectors[0], PredicateBuilder.or(branch, value), 1))
                    .containsExactly(1L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testMixedArrayChildCoverage(String mode) throws Exception {
        FileStoreTable table = createArrayTable(mode);
        float[][] vectors = {{0.0f, 1.0f}, {1.0f, 0.0f}};
        GenericArray tags = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        writeTaggedVectors(table, vectors, tags, tags);
        buildAndCommitIndex(table, vectors);
        buildArrayIndex(table, new GenericArray[] {tags}, "key", 0);
        buildArrayIndex(table, new GenericArray[] {tags}, "key,value", 1);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate value = builder.arrayContains("tags.value", 7);
        for (Predicate filter :
                new Predicate[] {
                    value, PredicateBuilder.and(builder.arrayContains("tags.key", 1), value)
                }) {
            assertThat(searchWithFilter(table, vectors[1], filter, 10))
                    .containsExactly(mode.equals("fast") ? new Long[] {1L} : new Long[] {0L, 1L});
        }

        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate missingKey = builder.arrayContains("tags.key", 99);
        Predicate missingValue = builder.arrayContains("tags.value", 99);
        for (Predicate filter :
                new Predicate[] {
                    PredicateBuilder.or(key, missingValue),
                    PredicateBuilder.or(missingValue, key),
                    PredicateBuilder.or(key, PredicateBuilder.and(missingKey, missingValue)),
                    PredicateBuilder.or(key, PredicateBuilder.and(missingValue, missingKey))
                }) {
            assertThat(searchWithFilter(table, vectors[1], filter, 10)).containsExactly(0L, 1L);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false,false",
        "full,false,false",
        "detail,false,false",
        "fast,true,false",
        "full,true,false",
        "detail,true,false",
        "fast,false,true",
        "full,false,true",
        "detail,false,true",
        "fast,true,true",
        "full,true,true",
        "detail,true,true"
    })
    void testEmptyAndPreservesOrMatches(String mode, boolean partial, boolean crossColumn)
            throws Exception {
        FileStoreTable table = createArrayTable(mode);
        float[][] vectors = {{0.0f, 1.0f}, {1.0f, 0.0f}};
        GenericArray tags = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        writeTaggedVectors(table, vectors, tags, tags);
        buildAndCommitIndex(table, vectors);
        buildArrayIndex(table, new GenericArray[] {tags}, partial ? "key" : "value", 0);
        buildArrayIndex(table, new GenericArray[] {tags}, "value", 1);
        if (crossColumn) {
            buildAndCommitBTreeIndex(table, new int[] {0, 1}, new Range(0, 1));
        }
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate value = builder.arrayContains("tags.value", 7);
        Predicate empty = builder.arrayContains("tags.value", 8);
        Predicate sibling =
                crossColumn ? builder.equal(0, 0) : builder.arrayContains("tags.key", 1);
        for (Predicate left :
                new Predicate[] {
                    PredicateBuilder.and(empty, sibling), PredicateBuilder.and(sibling, empty)
                }) {
            for (Predicate filter :
                    new Predicate[] {
                        PredicateBuilder.or(left, value), PredicateBuilder.or(value, left)
                    }) {
                assertThat(searchWithFilter(table, vectors[1], filter, 10))
                        .containsExactly(
                                partial && mode.equals("fast")
                                        ? new Long[] {1L}
                                        : new Long[] {0L, 1L});
                assertThat(searchWithFilter(table, vectors[1], filter, 1))
                        .isEqualTo(searchWithFilter(table, vectors[1], value, 1));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testRawArrayChildPreFilterRespectsSearchMode(String mode) throws Exception {
        Identifier identifier = identifier("raw_array_child_coverage");
        catalog.createTable(
                identifier,
                arraySchema()
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .option(CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(), mode)
                        .build(),
                false);
        FileStoreTable table = getTable(identifier);
        GenericArray tags = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(0, new GenericArray(new float[] {0, 0}), tags));
            write.write(GenericRow.of(1, new GenericArray(new float[] {1, 0}), tags));
            commit.commit(write.prepareCommit());
        }
        buildArrayIndex(table, new GenericArray[] {tags}, "key", 0);
        buildArrayIndex(table, new GenericArray[] {tags}, "value", 1);
        Predicate filter = new PredicateBuilder(table.rowType()).arrayContains("tags.value", 7);
        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0, 0})
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withLimit(1)
                        .withFilter(filter)
                        .newVectorScan()
                        .scan();
        List<RawVectorSearchSplit> planned = rawVectorSearchSplits(plan.splits());
        assertThat(planned).isNotEmpty();
        RawVectorSearchSplit raw =
                new RawVectorSearchSplit(
                        Collections.singletonList(new Range(0, 1)),
                        planned.get(0).scalarIndexFiles(),
                        planned.get(0).indexType());
        DataEvolutionVectorRead read =
                new DataEvolutionVectorRead(
                        table,
                        null,
                        filter,
                        1,
                        table.rowType().getField(VECTOR_FIELD_NAME),
                        new float[] {0, 0},
                        null);
        assertThat(read.rawPreFilter(Collections.singletonList(raw)))
                .containsExactly(mode.equals("fast") ? new Long[] {1L} : new Long[] {0L, 1L});
        assertThat(read.readSplits(Collections.singletonList(raw)).results())
                .containsExactly(mode.equals("fast") ? 1L : 0L);
    }

    private void writeVectorsWithTags(FileStoreTable table, float[][] vectors, int nullTagsRow)
            throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < vectors.length; i++) {
                GenericArray tags =
                        i == nullTagsRow
                                ? null
                                : new GenericArray(
                                        new BinaryString[] {BinaryString.fromString("t" + i)});
                write.write(GenericRow.of(i, tags, new GenericArray(vectors[i])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void buildAndCommitMultiValueIndex(FileStoreTable table, int rowCount)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField tagsField = table.rowType().getField("tags");

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                MultiValueGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(tagsField),
                                options);
        // Row 0 has null tags.
        for (int row = 1; row < rowCount; row++) {
            writer.write(BinaryString.fromString("t" + row), row);
        }
        List<ResultEntry> entries = writer.finish(rowCount);

        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(0, rowCount - 1),
                        tagsField.id(),
                        MultiValueGlobalIndexerFactory.IDENTIFIER,
                        entries);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    @Test
    public void testVectorSearchRawSearchUsesScalarPreFilter() throws Exception {
        catalog.createTable(
                identifier("raw_search_scalar_prefilter_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("raw_search_scalar_prefilter_table"));

        float[][] vectors = {
            {100.0f, 0.0f},
            {200.0f, 0.0f},
            {1.0f, 0.0f},
            {2.0f, 0.0f}
        };
        writeVectors(table, vectors);

        buildAndCommitVectorIndex(table, new float[][] {vectors[0], vectors[1]}, new Range(0, 1));
        buildAndCommitBTreeIndex(table, new int[] {2, 3}, new Range(2, 3));

        // Let scalar global index evaluate id >= 3, but let the final raw row filter pass through.
        // Without raw pre-filtering, raw topK would pick row 2 because it is closer to the query.
        Predicate filter = globalIndexOnlyIdGreaterOrEqual(table, 3);
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(filter);
        VectorScan.Plan plan = builder.newVectorScan().scan();
        assertThat(rawVectorSearchSplits(plan.splits()).get(0).scalarIndexFiles()).isNotEmpty();

        GlobalIndexResult result = builder.newVectorRead().read(plan);
        assertThat(result.results()).containsExactly(3L);
    }

    @Test
    public void testVectorSearchTopKLimit() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = new float[20][];
        for (int i = 0; i < 20; i++) {
            vectors[i] = new float[] {(float) Math.cos(i * 0.3), (float) Math.sin(i * 0.3)};
        }

        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        // Search with limit=5
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(5)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids.size()).isLessThanOrEqualTo(5);
    }

    @Test
    public void testVectorSearchThreadsOptions() throws Exception {
        catalog.createTable(
                identifier("options_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option("test.vector.required-option.key", "ivf.nprobe")
                        .option("test.vector.required-option.value", "16")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("options_table"));

        float[][] vectors = {{1.0f, 0.0f}, {0.0f, 1.0f}};
        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withOption("ivf.nprobe", "16")
                        .executeLocal();

        assertThat(result.results().isEmpty()).isFalse();
    }

    @Test
    public void testVectorSearchRefineFactorReranksIndexCandidates() throws Exception {
        catalog.createTable(
                identifier("refine_factor_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(TestVectorGlobalIndexer.OPT_REVERSE_SCORE, "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("refine_factor_table"));

        float[][] vectors = {{0.0f, 0.0f}, {10.0f, 0.0f}, {20.0f, 0.0f}};
        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        GlobalIndexResult approximate =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();
        assertThat(approximate.results()).containsExactly(2L);

        GlobalIndexResult refined =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withOption(
                                TestVectorGlobalIndexerFactory.IDENTIFIER + ".refine_factor", "3")
                        .executeLocal();
        assertThat(refined.results()).containsExactly(0L);
        assertThat(readIds(table, refined)).containsExactly(0);

        List<GlobalIndexResult> batchRefined =
                table.newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {{0.0f, 0.0f}, {20.0f, 0.0f}})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withOption(
                                TestVectorGlobalIndexerFactory.IDENTIFIER + ".refine_factor", "3")
                        .executeBatchLocal();
        assertThat(batchRefined).hasSize(2);
        assertThat(batchRefined.get(0).results()).containsExactly(0L);
        assertThat(batchRefined.get(1).results()).containsExactly(2L);

        FileStoreTable fieldConfigured =
                table.copy(
                        Collections.singletonMap(
                                "fields." + VECTOR_FIELD_NAME + ".index-options",
                                "{\"refine_factor\":3}"));
        assertThat(
                        fieldConfigured
                                .newVectorSearchBuilder()
                                .withVector(new float[] {0.0f, 0.0f})
                                .withLimit(1)
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .executeLocal()
                                .results())
                .containsExactly(0L);
        List<GlobalIndexResult> fieldBatch =
                fieldConfigured
                        .newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {{0.0f, 0.0f}, {20.0f, 0.0f}})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeBatchLocal();
        assertThat(fieldBatch.get(0).results()).containsExactly(0L);
        assertThat(fieldBatch.get(1).results()).containsExactly(2L);
    }

    @Test
    public void testMultiVectorReaderKeepsQueryWhenInputIsReused() throws Exception {
        Identifier id = identifier("reused_multi_vector_query");
        catalog.createTable(
                id,
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column(
                                                "chunks",
                                                DataTypes.ARRAY(
                                                        DataTypes.ARRAY(DataTypes.FLOAT()))))
                        .option("vector-index.search-mode", "detail")
                        .build(),
                false);
        FileStoreTable table = getTable(id);
        write(
                table,
                GenericRow.of(
                        new GenericArray(new Object[] {new GenericArray(new float[] {1, 0})})),
                GenericRow.of(
                        new GenericArray(new Object[] {new GenericArray(new float[] {0, 1})})));
        float[][] input = {{1, 0}, {1, 0}};
        VectorSearchBuilder search =
                table.newVectorSearchBuilder()
                        .withVectorColumn("chunks")
                        .withLimit(1)
                        .withMultiVector(input);
        VectorRead original = search.newVectorRead();
        VectorScan.Plan plan = search.newVectorScan().scan();
        input[0][0] = 0;
        input[0][1] = 1;
        input[1] = new float[] {0, 1};
        assertThat(search.withMultiVector(input).newVectorRead().read(plan).results())
                .containsExactly(1L);
        ScoredGlobalIndexResult first = (ScoredGlobalIndexResult) original.read(plan);
        assertThat(first.results()).containsExactly(0L);
        assertThat(first.scoreGetter().score(0)).isEqualTo(2f);
    }

    @Test
    public void testTypedMultiVectorValidatesQueryDimensionsOnEmptyTable() throws Exception {
        Identifier id = identifier("empty_multi_vector");
        catalog.createTable(
                id,
                Schema.newBuilder()
                        .column("chunks", DataTypes.ARRAY(DataTypes.VECTOR(3, DataTypes.FLOAT())))
                        .option("bucket", "-1")
                        .option("row-tracking.enabled", "true")
                        .option("data-evolution.enabled", "true")
                        .build(),
                false);
        FileStoreTable table = getTable(id);
        float[][] wrong = {{1, 0}, {0, 1}};
        VectorSearchBuilder search =
                table.newVectorSearchBuilder().withVectorColumn("chunks").withLimit(1);
        assertThatThrownBy(() -> search.withMultiVector(wrong).executeLocal())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected 3, got 2");
        assertThatThrownBy(() -> search.withVector(wrong[0]).executeLocal())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected 3, got 2");
        assertThatThrownBy(
                        () ->
                                table.newBatchVectorSearchBuilder()
                                        .withVectorColumn("chunks")
                                        .withLimit(1)
                                        .withVectors(wrong)
                                        .executeBatchLocal())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected 3, got 2");
    }

    @Test
    public void testSharedVectorDeclarationKeepsDataEvolutionReads() throws Exception {
        catalog.createTable(
                identifier("declared_vector"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(
                                "global-index."
                                        + TestVectorGlobalIndexerFactory.IDENTIFIER
                                        + ".index-columns",
                                VECTOR_FIELD_NAME)
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("declared_vector"));
        float[][] vectors = {{1.0f, 0.0f}, {0.0f, 1.0f}};
        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        assertThat(
                        table.newVectorSearchBuilder()
                                .withVector(new float[] {1.0f, 0.0f})
                                .withLimit(1)
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .executeLocal()
                                .results())
                .containsExactly(0L);
        assertThat(
                        table.newBatchVectorSearchBuilder()
                                .withVectors(new float[][] {{0.0f, 1.0f}})
                                .withLimit(1)
                                .withVectorColumn(VECTOR_FIELD_NAME)
                                .executeBatchLocal()
                                .get(0)
                                .results())
                .containsExactly(1L);
    }

    @Test
    public void testRawRefineReadTypeContainsOnlyVectorAndRowId() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 1);

        ExposingDataEvolutionVectorRead read = new ExposingDataEvolutionVectorRead(table, idFilter);

        assertThat(read.rawReadType(false).getFieldNames())
                .containsExactly(VECTOR_FIELD_NAME, SpecialFields.ROW_ID.name());
        assertThat(read.rawReadType(true).getFieldNames())
                .containsExactly(VECTOR_FIELD_NAME, "id", SpecialFields.ROW_ID.name());
    }

    @Test
    public void testRawCandidateSearchScoresOnlyCandidateBitmap() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeVectors(table, new float[][] {{0.0f, 0.0f}, {10.0f, 0.0f}, {20.0f, 0.0f}});

        RoaringNavigableMap64 candidates = new RoaringNavigableMap64();
        candidates.add(1L);

        ExposingDataEvolutionVectorRead read = new ExposingDataEvolutionVectorRead(table, null);
        ScoredGlobalIndexResult result =
                read.rawCandidateSearch(
                        Collections.singletonList(new Range(0, 2)),
                        candidates,
                        new float[] {0.0f, 0.0f});

        assertThat(result.results()).containsExactly(1L);
    }

    @Test
    public void testBatchRefineReadsUnionCandidatesOnceAndScoresPerQuery() {
        RecordingBatchVectorRead read = new RecordingBatchVectorRead();

        ScoredGlobalIndexResult[] reranked =
                read.rerank(
                        new ScoredGlobalIndexResult[] {
                            scoredResult(1.0f, 0L, 2L), scoredResult(1.0f, 1L, 2L)
                        });

        assertThat(read.rawReadCount).isEqualTo(1);
        assertThat(read.rawReadRanges).containsExactly(new Range(0, 2));
        assertThat(read.rawCandidates).containsExactly(0L, 1L, 2L);
        assertThat(reranked[0].results()).containsExactly(2L);
        assertThat(reranked[1].results()).containsExactly(2L);
    }

    @Test
    public void testBatchReranksMultiVectorCandidatesInOneRawReadByDefault() throws Exception {
        Identifier id = identifier("multi_vector_refine");
        catalog.createTable(
                id,
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column(
                                                "chunks",
                                                DataTypes.ARRAY(
                                                        DataTypes.ARRAY(DataTypes.FLOAT()))))
                        .build(),
                false);
        FileStoreTable table = getTable(id);
        GenericArray x = new GenericArray(new float[] {1, 0});
        GenericArray y = new GenericArray(new float[] {0, 1});
        write(
                table,
                GenericRow.of(new GenericArray(new Object[] {x})),
                GenericRow.of(new GenericArray(new Object[] {y})),
                GenericRow.of(new GenericArray(new Object[] {x, y})));

        AtomicInteger rawReads = new AtomicInteger();
        DataEvolutionBatchVectorRead read =
                new DataEvolutionBatchVectorRead(
                        table,
                        null,
                        null,
                        2,
                        table.rowType().getField("chunks"),
                        new float[][] {{1, 0}, {0, 1}},
                        null) {
                    @Override
                    protected GlobalIndexer createGlobalIndexer(
                            List<IndexVectorSearchSplit> splits) {
                        return null;
                    }

                    @Override
                    protected CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> evalBatch(
                            GlobalIndexer indexer,
                            IndexPathFactory paths,
                            long from,
                            long to,
                            List<IndexFileMeta> files,
                            float[][] queries,
                            int k,
                            RoaringNavigableMap64 included,
                            RoaringNavigableMap64 exactMatches,
                            ExecutorService executor) {
                        // Row 2 is shared. Each other row is a candidate for only its *opposite*
                        // query.
                        return CompletableFuture.completedFuture(
                                Arrays.asList(
                                        Optional.of(
                                                VectorSearchBuilderTest.scoredResult(0.5f, 1L, 2L)),
                                        Optional.of(
                                                VectorSearchBuilderTest.scoredResult(
                                                        0.5f, 0L, 2L))));
                    }

                    @Override
                    void readRawVectorRows(
                            List<Range> ranges,
                            RoaringNavigableMap64 candidates,
                            boolean includeFilter,
                            RawVectorConsumer consumer) {
                        rawReads.incrementAndGet();
                        assertThat(candidates).containsExactly(0L, 1L, 2L);
                        super.readRawVectorRows(ranges, candidates, includeFilter, consumer);
                    }
                };
        IndexFileMeta file =
                new IndexFileMeta(
                        "ivf-pq",
                        "part",
                        0,
                        3,
                        null,
                        null,
                        new GlobalIndexMeta(0, 2, 0, null, null));
        IndexVectorSearchSplit split =
                new IndexVectorSearchSplit(
                        0, 2, Collections.singletonList(file), Collections.emptyList());
        List<GlobalIndexResult> results = read.readBatch(() -> Collections.singletonList(split));
        assertThat(rawReads.get()).isEqualTo(1);
        for (int i = 0; i < results.size(); i++) {
            ScoredGlobalIndexResult result = (ScoredGlobalIndexResult) results.get(i);
            long opposite = 1 - i;
            assertThat(result.results()).containsExactly(opposite, 2L);
            assertThat(result.scoreGetter().score(opposite)).isZero();
            assertThat(result.scoreGetter().score(2L)).isEqualTo(1f);
        }
    }

    @Test
    public void testVectorSearchRefineFactorValidation() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = {{0.0f, 0.0f}, {1.0f, 0.0f}};
        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        assertThatThrownBy(
                        () ->
                                table.newVectorSearchBuilder()
                                        .withVector(new float[] {0.0f, 0.0f})
                                        .withLimit(1)
                                        .withVectorColumn(VECTOR_FIELD_NAME)
                                        .withOption("refine_factor", "0")
                                        .executeLocal())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("refine factor must be positive");
    }

    @Test
    public void testVectorSearchWithMultipleIndexFiles() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] allVectors = {
            {1.0f, 0.0f}, // row 0 - close to (1,0)
            {0.95f, 0.1f}, // row 1 - close to (1,0)
            {0.1f, 0.95f}, // row 2 - far from (1,0)
            {0.98f, 0.05f}, // row 3 - close to (1,0)
            {0.0f, 1.0f}, // row 4 - far from (1,0)
            {0.05f, 0.98f} // row 5 - far from (1,0)
        };

        writeVectors(table, allVectors);

        // Build two separate index files covering different row ranges
        buildAndCommitMultipleIndexFiles(table, allVectors);

        // Query vector close to (1.0, 0.0) - results should span across both index files
        float[] queryVector = {0.85f, 0.15f};
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(queryVector)
                        .withLimit(3)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result.results().isEmpty()).isFalse();

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).isNotEmpty();
        assertThat(ids.size()).isLessThanOrEqualTo(3);
        // Row 0 (1.0,0.0), Row 1 (0.95,0.1), Row 3 (0.98,0.05) are closest to query
        // Row 0 is in the first index file, Row 3 is in the second index file
        assertThat(ids).contains(0);
        assertThat(ids).containsAnyOf(1, 3);
    }

    @Test
    public void testVectorSearchWithPartitionFilter() throws Exception {
        // Create a partitioned table
        catalog.createTable(
                identifier("partitioned_table"),
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column("pt", DataTypes.INT())
                                        .column("id", DataTypes.INT())
                                        .column(VECTOR_FIELD_NAME, new ArrayType(DataTypes.FLOAT()))
                                        .partitionKeys("pt"))
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("partitioned_table"));

        // Partition 1: vectors close to (1,0)
        float[][] pt1Vectors = {{1.0f, 0.0f}, {0.95f, 0.1f}, {0.98f, 0.05f}};
        // Partition 2: vectors close to (0,1)
        float[][] pt2Vectors = {{0.0f, 1.0f}, {0.1f, 0.95f}, {0.05f, 0.98f}};

        writePartitionedVectors(table, 1, pt1Vectors);
        writePartitionedVectors(table, 2, pt2Vectors);

        RowType partitionType = RowType.of(DataTypes.INT());
        InternalRowSerializer serializer = new InternalRowSerializer(partitionType);
        BinaryRow partition1 = serializer.toBinaryRow(GenericRow.of(1)).copy();
        BinaryRow partition2 = serializer.toBinaryRow(GenericRow.of(2)).copy();

        // Build and commit indexes with non-overlapping row ranges
        buildAndCommitPartitionedIndex(table, pt1Vectors, partition1, new Range(0, 2));
        buildAndCommitPartitionedIndex(table, pt2Vectors, partition2, new Range(3, 5));

        float[] queryVector = {0.9f, 0.1f};

        // Search with partition filter for partition 1 only
        PartitionPredicate partFilter1 =
                PartitionPredicate.fromMultiple(
                        partitionType, Collections.singletonList(partition1));
        GlobalIndexResult result1 =
                table.newVectorSearchBuilder()
                        .withPartitionFilter(partFilter1)
                        .withVector(queryVector)
                        .withLimit(3)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result1).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result1.results().isEmpty()).isFalse();
        // Row IDs should be within partition 1's row range [0, 2]
        for (long rowId : result1.results()) {
            assertThat(rowId).isBetween(0L, 2L);
        }

        // Search with partition filter for partition 2 only
        PartitionPredicate partFilter2 =
                PartitionPredicate.fromMultiple(
                        partitionType, Collections.singletonList(partition2));
        GlobalIndexResult result2 =
                table.newVectorSearchBuilder()
                        .withPartitionFilter(partFilter2)
                        .withVector(queryVector)
                        .withLimit(3)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(result2).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result2.results().isEmpty()).isFalse();
        // Row IDs should be within partition 2's row range [3, 5]
        for (long rowId : result2.results()) {
            assertThat(rowId).isBetween(3L, 5L);
        }

        // Search without partition filter - returns results from both partitions
        GlobalIndexResult resultAll =
                table.newVectorSearchBuilder()
                        .withVector(queryVector)
                        .withLimit(6)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        assertThat(resultAll.results().getIntCardinality())
                .isEqualTo(
                        result1.results().getIntCardinality()
                                + result2.results().getIntCardinality());
    }

    @Test
    public void testVectorSearchPartitionFilterAndExtractedFilterAreConjunctive() throws Exception {
        catalog.createTable(
                identifier("partitioned_filter_table"),
                withVectorSchemaOptions(
                                Schema.newBuilder()
                                        .column("pt", DataTypes.INT())
                                        .column("id", DataTypes.INT())
                                        .column(VECTOR_FIELD_NAME, new ArrayType(DataTypes.FLOAT()))
                                        .partitionKeys("pt"))
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("partitioned_filter_table"));

        float[][] pt1Vectors = {{1.0f, 0.0f}, {0.95f, 0.1f}};
        float[][] pt2Vectors = {{0.0f, 1.0f}, {0.1f, 0.95f}};

        writePartitionedVectors(table, 1, pt1Vectors);
        writePartitionedVectors(table, 2, pt2Vectors);

        RowType partitionType = RowType.of(DataTypes.INT());
        InternalRowSerializer serializer = new InternalRowSerializer(partitionType);
        BinaryRow partition1 = serializer.toBinaryRow(GenericRow.of(1)).copy();
        BinaryRow partition2 = serializer.toBinaryRow(GenericRow.of(2)).copy();

        buildAndCommitPartitionedIndex(table, pt1Vectors, partition1, new Range(0, 1));
        buildAndCommitPartitionedIndex(table, pt2Vectors, partition2, new Range(2, 3));

        PartitionPredicate partitionFilter =
                PartitionPredicate.fromMultiple(
                        partitionType, Collections.singletonList(partition1));
        Predicate matchingPartitionFilter = new PredicateBuilder(table.rowType()).equal(0, 1);
        Predicate extractedPartitionFilter = new PredicateBuilder(table.rowType()).equal(0, 2);

        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withPartitionFilter(partitionFilter)
                        .withFilter(extractedPartitionFilter)
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorScan()
                        .scan();

        assertThat(plan.splits()).isEmpty();

        VectorScan.Plan reverseOrderPlan =
                table.newVectorSearchBuilder()
                        .withFilter(extractedPartitionFilter)
                        .withPartitionFilter(partitionFilter)
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorScan()
                        .scan();

        assertThat(reverseOrderPlan.splits()).isEmpty();

        VectorScan.Plan batchPlan =
                table.newBatchVectorSearchBuilder()
                        .withPartitionFilter(partitionFilter)
                        .withFilter(extractedPartitionFilter)
                        .withVectors(new float[][] {new float[] {1.0f, 0.0f}})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorScan()
                        .scan();

        assertThat(batchPlan.splits()).isEmpty();

        VectorScan.Plan reverseOrderBatchPlan =
                table.newBatchVectorSearchBuilder()
                        .withFilter(extractedPartitionFilter)
                        .withPartitionFilter(partitionFilter)
                        .withVectors(new float[][] {new float[] {1.0f, 0.0f}})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorScan()
                        .scan();

        assertThat(reverseOrderBatchPlan.splits()).isEmpty();

        GlobalIndexResult matchingResult =
                table.newVectorSearchBuilder()
                        .withFilter(matchingPartitionFilter)
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();
        assertResultRowsBetween(matchingResult, 0, 1);

        GlobalIndexResult matchingResultWithPartitionFilter =
                table.newVectorSearchBuilder()
                        .withPartitionFilter(partitionFilter)
                        .withFilter(matchingPartitionFilter)
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();
        assertResultRowsBetween(matchingResultWithPartitionFilter, 0, 1);

        List<GlobalIndexResult> matchingBatchResults =
                table.newBatchVectorSearchBuilder()
                        .withFilter(matchingPartitionFilter)
                        .withVectors(new float[][] {new float[] {1.0f, 0.0f}})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeBatchLocal();
        assertThat(matchingBatchResults).hasSize(1);
        assertResultRowsBetween(matchingBatchResults.get(0), 0, 1);

        List<GlobalIndexResult> matchingBatchResultsWithPartitionFilter =
                table.newBatchVectorSearchBuilder()
                        .withPartitionFilter(partitionFilter)
                        .withFilter(matchingPartitionFilter)
                        .withVectors(new float[][] {new float[] {1.0f, 0.0f}})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeBatchLocal();
        assertThat(matchingBatchResultsWithPartitionFilter).hasSize(1);
        assertResultRowsBetween(matchingBatchResultsWithPartitionFilter.get(0), 0, 1);
    }

    @Test
    public void testScanPartialRangeIntersection() throws Exception {
        catalog.createTable(
                identifier("full_search_partial_scalar_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("full_search_partial_scalar_table"));

        // Write 10 rows
        float[][] allVectors = new float[10][];
        for (int i = 0; i < 10; i++) {
            allVectors[i] = new float[] {(float) Math.cos(i * 0.3), (float) Math.sin(i * 0.3)};
        }
        writeVectors(table, allVectors);

        // Build ONE vector index covering full range [0,9]
        buildAndCommitVectorIndex(table, allVectors, new Range(0, 9));

        // Build ONE btree index covering partial range [3,7]
        buildAndCommitBTreeIndex(table, new int[] {3, 4, 5, 6, 7}, new Range(3, 7));

        // DataEvolutionVectorScan should attach scalar index because [3,7] intersects [0,9]
        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 5);
        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(5)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter)
                        .newVectorScan()
                        .scan();

        assertThat(indexVectorSearchSplits(plan.splits())).hasSize(1);
        assertThat(rawVectorSearchSplits(plan.splits())).hasSize(1);
        IndexVectorSearchSplit split = indexVectorSearchSplits(plan.splits()).get(0);
        assertThat(split.rowRangeStart()).isEqualTo(0);
        assertThat(split.rowRangeEnd()).isEqualTo(9);
        assertThat(split.vectorIndexFiles()).isNotEmpty();
        // Scalar index [3,7] intersects vector range [0,9], so it is attached.
        assertThat(split.scalarIndexFiles()).isNotEmpty();
        assertThat(rawVectorSearchSplits(plan.splits()).get(0).rowRanges())
                .containsExactly(new Range(0, 2), new Range(8, 9));

        // Read with pre-filter: btree covers [3,7], while rows outside that scalar index coverage
        // are searched through raw splits and filtered by the raw table read.
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(5)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter)
                        .newVectorRead()
                        .read(plan);

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result.results().isEmpty()).isFalse();

        assertThat(result.results()).containsAnyOf(5L, 6L, 7L);
        assertThat(result.results()).doesNotContain(0L, 1L, 2L);
    }

    @Test
    public void testPreFilterMatchesZeroRows() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = {
            {1.0f, 0.0f},
            {0.95f, 0.1f},
            {0.0f, 1.0f},
            {0.1f, 0.95f}
        };
        writeVectors(table, vectors);

        Range range = new Range(0, 3);
        buildAndCommitVectorIndex(table, vectors, range);
        buildAndCommitBTreeIndex(table, new int[] {0, 1, 2, 3}, range);

        // Filter id > 100: btree covers ids 0-3, so preFilter matches zero rows
        Predicate impossibleFilter = new PredicateBuilder(table.rowType()).greaterThan(0, 100);
        VectorSearchBuilder searchBuilder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(4)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(impossibleFilter);

        VectorScan.Plan plan = searchBuilder.newVectorScan().scan();
        assertThat(plan.splits()).hasSize(1);
        // Scalar index is attached since field matches filter
        assertThat(((IndexVectorSearchSplit) plan.splits().get(0)).scalarIndexFiles()).isNotEmpty();

        // Read: preFilter returns empty bitmap, so vector search returns no results.
        GlobalIndexResult result = searchBuilder.newVectorRead().read(plan);
        assertThat(result.results().isEmpty()).isTrue();
    }

    @Test
    public void testPartialScalarPreFilterDropsUnindexedRowsInFastMode() throws Exception {
        // Default fast scalar mode drops unindexed rows: the btree covers ids
        // 3-7, so id>=8 (rows 8,9 unindexed) yields an empty pre-filter.
        catalog.createTable(
                identifier("default_scalar_fast_partial_index_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME).build(),
                false);
        FileStoreTable table = getTable(identifier("default_scalar_fast_partial_index_table"));

        float[][] vectors = new float[10][];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = new float[] {Math.abs(i - 8), 0.0f};
        }
        writeVectors(table, vectors);

        buildAndCommitVectorIndex(table, vectors, new Range(0, 9));
        buildAndCommitBTreeIndex(table, new int[] {3, 4, 5, 6, 7}, new Range(3, 7));

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 8);
        VectorSearchBuilder searchBuilder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter);

        VectorScan.Plan vectorPlan = searchBuilder.newVectorScan().scan();
        GlobalIndexResult result = searchBuilder.newVectorRead().read(vectorPlan);
        assertThat(result.results().isEmpty()).isTrue();

        ReadBuilder readBuilder = table.newReadBuilder().withFilter(idFilter);
        TableScan.Plan readPlan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(readPlan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).isEmpty();

        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "fast");
        options.put(CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(), "full");
        searchBuilder.withOptions(options);
        vectorPlan = searchBuilder.newVectorScan().scan();
        assertThat(searchBuilder.newVectorRead().read(vectorPlan).results()).containsExactly(8L);
    }

    @Test
    public void testFastVectorModeLimitsScalarFallbackToVectorCoverage() throws Exception {
        catalog.createTable(
                identifier("fast_vector_partial_coverage_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast")
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("fast_vector_partial_coverage_table"));

        float[][] vectors = new float[10][];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = new float[] {Math.abs(i - 8), 0.0f};
        }
        writeVectors(table, vectors);

        buildAndCommitVectorIndex(table, Arrays.copyOf(vectors, 5), new Range(0, 4));
        buildAndCommitBTreeIndex(table, new int[] {2, 3, 4}, new Range(2, 4));

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 5);
        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter)
                        .newVectorScan()
                        .scan();

        assertThat(rawVectorSearchSplits(plan.splits())).hasSize(1);
        assertThat(rawVectorSearchSplits(plan.splits()).get(0).rowRanges())
                .containsExactly(new Range(0, 1));
    }

    @Test
    public void testFullModeFilterWithoutScalarIndexMustNotLetVectorIndexPolluteTopK()
            throws Exception {
        catalog.createTable(
                identifier("full_search_no_scalar_index_filter_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("full_search_no_scalar_index_filter_table"));

        float[][] vectors = new float[10][];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = new float[] {Math.abs(i), 0.0f};
        }
        writeVectors(table, vectors);

        buildAndCommitVectorIndex(table, vectors, new Range(0, 9));

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 8);
        VectorSearchBuilder searchBuilder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter);

        GlobalIndexResult result =
                searchBuilder.newVectorRead().read(searchBuilder.newVectorScan().scan());

        ReadBuilder readBuilder = table.newReadBuilder().withFilter(idFilter);
        TableScan.Plan readPlan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(readPlan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactly(8);
    }

    @Test
    public void testFastScalarModePartialPreFilterOnlyUsesIndexedRows() throws Exception {
        catalog.createTable(
                identifier("fast_scalar_partial_index_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "fast")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("fast_scalar_partial_index_table"));

        float[][] vectors = new float[10][];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = new float[] {Math.abs(i - 8), 0.0f};
        }
        writeVectors(table, vectors);

        buildAndCommitVectorIndex(table, vectors, new Range(0, 9));
        buildAndCommitBTreeIndex(table, new int[] {3, 4, 5, 6, 7}, new Range(3, 7));

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 8);
        VectorSearchBuilder searchBuilder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter);

        GlobalIndexResult result =
                searchBuilder.newVectorRead().read(searchBuilder.newVectorScan().scan());
        assertThat(result.results().isEmpty()).isTrue();

        VectorSearchBuilder fullFallback =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter)
                        .withOption(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full");
        GlobalIndexResult fallbackResult =
                fullFallback.newVectorRead().read(fullFallback.newVectorScan().scan());
        assertThat(fallbackResult.results()).containsExactly(8L);
    }

    @Test
    public void testVectorSearchRequiresVectorColumnAsPrimaryField() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = {{1.0f, 0.0f}, {0.0f, 1.0f}};
        writeVectors(table, vectors);
        buildAndCommitVectorIndexWithFields(
                table,
                vectors,
                new Range(0, 1),
                Arrays.asList(table.rowType().getField("id"), table.rowType().getField("vec")));

        VectorSearchBuilder searchBuilder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME);

        VectorScan.Plan plan = searchBuilder.newVectorScan().scan();
        assertThat(plan.splits()).isEmpty();
        assertThat(searchBuilder.executeLocal().results().isEmpty()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    public void testMultiFieldIndexDoesNotProvideSingleFieldCoverage(String mode) throws Exception {
        catalog.createTable(
                identifier("vector_primary_scalar_extra_field_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), mode)
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("vector_primary_scalar_extra_field_table"));

        float[][] vectors = {{1.0f, 0.0f}, {0.0f, 1.0f}};
        writeVectors(table, vectors);

        DataField vectorField = table.rowType().getField(VECTOR_FIELD_NAME);
        DataField idField = table.rowType().getField("id");
        buildAndCommitVectorIndexWithFields(
                table, vectors, new Range(0, 1), Arrays.asList(vectorField, idField));

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 1);
        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter)
                        .newVectorScan()
                        .scan();

        // The reader can serve both roles, but a multi-field definition does not supply
        // single-field coverage. Full/detail mode must retain a data fallback for these rows.
        assertThat(indexVectorSearchSplits(plan.splits())).hasSize(1);
        if ("fast".equals(mode)) {
            assertThat(rawVectorSearchSplits(plan.splits())).isEmpty();
        } else {
            assertThat(rawVectorSearchSplits(plan.splits())).hasSize(1);
            assertThat(rawVectorSearchSplits(plan.splits()).get(0).rowRanges())
                    .containsExactly(new Range(0, 1));
        }

        IndexVectorSearchSplit split = indexVectorSearchSplits(plan.splits()).get(0);
        assertThat(split.vectorIndexFiles()).hasSize(2);
        assertThat(split.scalarIndexFiles()).containsExactlyElementsOf(split.vectorIndexFiles());

        for (IndexFileMeta indexFile : split.vectorIndexFiles()) {
            assertThat(indexFile.globalIndexMeta().indexFieldId()).isEqualTo(vectorField.id());
            assertThat(indexFile.globalIndexMeta().extraFieldIds()).containsExactly(idField.id());
        }

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter)
                        .executeLocal();
        assertThat(result.results()).containsExactly(1L);
        assertThat(readIds(table, result)).containsExactly(1);
    }

    @Test
    public void testScalarExtraFieldComplementsPartialDedicatedIndex() throws Exception {
        catalog.createTable(
                identifier("vector_extra_complements_dedicated_index_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table =
                getTable(identifier("vector_extra_complements_dedicated_index_table"));

        float[][] vectors = {{0.0f, 1.0f}, {0.1f, 0.9f}, {1.0f, 0.0f}, {0.9f, 0.1f}};
        writeVectors(table, vectors);

        DataField vectorField = table.rowType().getField(VECTOR_FIELD_NAME);
        DataField idField = table.rowType().getField("id");
        buildAndCommitVectorIndexWithFields(
                table, vectors, new Range(0, 3), Arrays.asList(vectorField, idField));
        // The dedicated scalar index covers only the head. The multi-field index's scalar extra
        // field does not extend that coverage, so the tail remains eligible for a data fallback.
        buildAndCommitBTreeIndex(table, new int[] {0, 1}, new Range(0, 1));

        VectorScan.Plan unfiltered =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .newVectorScan()
                        .scan();
        assertThat(indexVectorSearchSplits(unfiltered.splits()))
                .singleElement()
                .satisfies(
                        split -> {
                            assertThat(split.vectorIndexFiles()).hasSize(2);
                            assertThat(split.scalarIndexFiles()).isEmpty();
                        });

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2);
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter)
                        .executeLocal();

        assertThat(result.results()).containsExactly(2L);
        assertThat(readIds(table, result)).containsExactly(2);
    }

    @Test
    public void testVectorSearchSplitSerialization() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = {{1.0f, 0.0f}, {0.0f, 1.0f}};
        writeVectors(table, vectors);

        Range range = new Range(0, 1);
        buildAndCommitVectorIndex(table, vectors, range);
        buildAndCommitBTreeIndex(table, new int[] {0, 1}, range);

        Predicate filter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 0);
        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(filter)
                        .newVectorScan()
                        .scan();

        assertThat(plan.splits()).hasSize(1);
        IndexVectorSearchSplit original = (IndexVectorSearchSplit) plan.splits().get(0);

        // Serialize
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bos)) {
            out.writeObject(original);
        }

        // Deserialize
        IndexVectorSearchSplit deserialized;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            deserialized = (IndexVectorSearchSplit) in.readObject();
        }

        // Verify all fields match
        assertThat(deserialized.rowRangeStart()).isEqualTo(original.rowRangeStart());
        assertThat(deserialized.rowRangeEnd()).isEqualTo(original.rowRangeEnd());
        assertThat(deserialized.vectorIndexFiles()).hasSize(original.vectorIndexFiles().size());
        assertThat(deserialized.scalarIndexFiles()).hasSize(original.scalarIndexFiles().size());
        for (int i = 0; i < original.vectorIndexFiles().size(); i++) {
            assertThat(deserialized.vectorIndexFiles().get(i).fileName())
                    .isEqualTo(original.vectorIndexFiles().get(i).fileName());
        }
        for (int i = 0; i < original.scalarIndexFiles().size(); i++) {
            assertThat(deserialized.scalarIndexFiles().get(i).fileName())
                    .isEqualTo(original.scalarIndexFiles().get(i).fileName());
        }
    }

    @Test
    public void testBatchVectorSearch() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = {
            {1.0f, 0.0f},
            {0.95f, 0.1f},
            {0.1f, 0.95f},
            {0.98f, 0.05f},
            {0.0f, 1.0f},
            {0.05f, 0.98f}
        };

        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        float[][] queryVectors = {
            {1.0f, 0.0f},
            {0.0f, 1.0f},
            {0.7f, 0.7f}
        };

        BatchVectorSearchBuilder searchBuilder =
                table.newBatchVectorSearchBuilder()
                        .withVectors(queryVectors)
                        .withLimit(2)
                        .withVectorColumn(VECTOR_FIELD_NAME);

        List<GlobalIndexResult> results =
                searchBuilder.newBatchVectorRead().readBatch(searchBuilder.newVectorScan().scan());

        assertThat(results).hasSize(3);

        // Query 0 near (1,0): should find rows 0 (1,0) and 3 (0.98,0.05)
        assertThat(results.get(0).results().isEmpty()).isFalse();
        ReadBuilder rb0 = table.newReadBuilder();
        List<Integer> ids0 = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                rb0.newRead()
                        .createReader(rb0.newScan().withGlobalIndexResult(results.get(0)).plan())) {
            reader.forEachRemaining(row -> ids0.add(row.getInt(0)));
        }
        assertThat(ids0).contains(0);

        // Query 1 near (0,1): should find rows 4 (0,1) and 5 (0.05,0.98)
        assertThat(results.get(1).results().isEmpty()).isFalse();
        ReadBuilder rb1 = table.newReadBuilder();
        List<Integer> ids1 = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                rb1.newRead()
                        .createReader(rb1.newScan().withGlobalIndexResult(results.get(1)).plan())) {
            reader.forEachRemaining(row -> ids1.add(row.getInt(0)));
        }
        assertThat(ids1).contains(4);
    }

    @Test
    public void testBatchVectorSearchFullModeScansUnindexedData() throws Exception {
        catalog.createTable(
                identifier("batch_full_search_table"),
                vectorSchemaBuilder(VECTOR_FIELD_NAME)
                        .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier("batch_full_search_table"));

        float[][] vectors = {
            {0.0f, 1.0f},
            {0.1f, 0.9f},
            {1.0f, 0.0f},
            {0.95f, 0.05f}
        };
        writeVectors(table, vectors);
        buildAndCommitVectorIndex(table, new float[][] {vectors[0], vectors[1]}, new Range(0, 1));

        List<GlobalIndexResult> results =
                table.newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {{1.0f, 0.0f}, {0.0f, 1.0f}})
                        .withLimit(1)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeBatchLocal();

        assertThat(results).hasSize(2);
        assertThat(results.get(0).results()).containsExactly(2L);
        assertThat(results.get(1).results()).containsExactly(0L);
    }

    @Test
    public void testBatchVectorSearchWithMultipleIndexFiles() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] allVectors = {
            {1.0f, 0.0f},
            {0.95f, 0.1f},
            {0.1f, 0.95f},
            {0.98f, 0.05f},
            {0.0f, 1.0f},
            {0.05f, 0.98f}
        };

        writeVectors(table, allVectors);
        buildAndCommitMultipleIndexFiles(table, allVectors);

        List<GlobalIndexResult> results =
                table.newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {{0.85f, 0.15f}, {0.0f, 1.0f}})
                        .withLimit(3)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeBatchLocal();

        assertThat(results).hasSize(2);

        List<Integer> ids0 = readIds(table, results.get(0));
        assertThat(ids0.size()).isLessThanOrEqualTo(3);
        assertThat(ids0).contains(0, 3);

        List<Integer> ids1 = readIds(table, results.get(1));
        assertThat(ids1.size()).isLessThanOrEqualTo(3);
        assertThat(ids1).contains(4, 5);
    }

    @Test
    public void testBatchConsumesSplitsIncrementallyAndPreservesFirstScore() throws Exception {
        createTableDefault();
        FileStoreTable table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_THREAD_NUM.key(), "1"));
        AtomicInteger scored = new AtomicInteger();
        DataEvolutionBatchVectorRead read =
                new DataEvolutionBatchVectorRead(
                        table,
                        null,
                        null,
                        1,
                        table.rowType().getField(VECTOR_FIELD_NAME),
                        new float[][] {{0, 0}},
                        null) {
                    @Override
                    protected GlobalIndexer createGlobalIndexer(
                            List<IndexVectorSearchSplit> splits) {
                        return null;
                    }

                    @Override
                    protected String vectorIndexType(List<IndexVectorSearchSplit> splits) {
                        return "ivf-flat";
                    }

                    @Override
                    protected CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> evalBatch(
                            GlobalIndexer indexer,
                            IndexPathFactory paths,
                            long from,
                            long to,
                            List<IndexFileMeta> files,
                            float[][] queries,
                            int k,
                            RoaringNavigableMap64 included,
                            RoaringNavigableMap64 exactMatches,
                            ExecutorService executor) {
                        if (from == 1) {
                            assertThat(scored.get()).isEqualTo(1);
                        }
                        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
                        rows.add(from);
                        float score = from == 1 ? 10 : (to == 0 ? 5 : 100);
                        return CompletableFuture.completedFuture(
                                Collections.singletonList(
                                        Optional.of(
                                                ScoredGlobalIndexResult.create(
                                                        rows,
                                                        row -> {
                                                            scored.incrementAndGet();
                                                            return score;
                                                        }))));
                    }

                    @Override
                    protected ScoredGlobalIndexResult readRawSearch(
                            List<Range> ranges,
                            RoaringNavigableMap64 filter,
                            GlobalIndexer indexer,
                            float[] query) {
                        return VectorSearchBuilderTest.scoredResult(200, 0L);
                    }
                };

        List<VectorSearchSplit> splits = new ArrayList<>();
        for (Range range : Arrays.asList(new Range(0, 0), new Range(1, 1), new Range(0, 2))) {
            splits.add(
                    new IndexVectorSearchSplit(
                            range.from,
                            range.to,
                            Collections.singletonList(
                                    new IndexFileMeta(
                                            "ivf-flat",
                                            "part",
                                            0,
                                            1,
                                            null,
                                            null,
                                            new GlobalIndexMeta(
                                                    range.from, range.to, 0, null, null))),
                            Collections.emptyList()));
        }
        splits.add(
                new RawVectorSearchSplit(
                        Collections.singletonList(new Range(0, 0)), Collections.emptyList(), null));
        ScoredGlobalIndexResult result =
                (ScoredGlobalIndexResult) read.readBatch(() -> splits).get(0);
        assertThat(result.results()).containsExactly(1L);
        assertThat(result.scoreGetter().score(1L)).isEqualTo(10f);
    }

    @Test
    public void testBatchSingleVector() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        float[][] vectors = {
            {1.0f, 0.0f},
            {0.95f, 0.1f},
            {0.0f, 1.0f},
            {0.98f, 0.05f}
        };

        writeVectors(table, vectors);
        buildAndCommitIndex(table, vectors);

        float[] queryVector = {0.9f, 0.1f};

        GlobalIndexResult singleResult =
                table.newVectorSearchBuilder()
                        .withVector(queryVector)
                        .withLimit(3)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();

        List<GlobalIndexResult> batchResults =
                table.newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {queryVector})
                        .withLimit(3)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeBatchLocal();

        assertThat(batchResults).hasSize(1);
        assertThat(batchResults.get(0).results().getIntCardinality())
                .isEqualTo(singleResult.results().getIntCardinality());

        for (long rowId : singleResult.results()) {
            assertThat(batchResults.get(0).results().contains(rowId)).isTrue();
        }
    }

    // ====================== Helper methods ======================

    private void writeOverlappingIdColumn(FileStoreTable table, int count) throws Exception {
        long firstRowId = table.snapshotManager().latestSnapshot().nextRowId() - count;
        RowType idType = table.rowType().project(Collections.singletonList("id"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(idType)) {
            for (int i = 0; i < count; i++) {
                write.write(GenericRow.of(i));
            }
            BatchTableCommit commit = builder.newCommit();
            List<CommitMessage> messages = write.prepareCommit();
            assignFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private void assignFirstRowId(List<CommitMessage> messages, long firstRowId) {
        for (CommitMessage message : messages) {
            CommitMessageImpl impl = (CommitMessageImpl) message;
            List<DataFileMeta> newFiles = new ArrayList<>(impl.newFilesIncrement().newFiles());
            impl.newFilesIncrement().newFiles().clear();
            for (DataFileMeta file : newFiles) {
                impl.newFilesIncrement().newFiles().add(file.assignFirstRowId(firstRowId));
            }
        }
    }

    private void writeVectors(FileStoreTable table, float[][] vectors) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < vectors.length; i++) {
                write.write(GenericRow.of(i, new GenericArray(vectors[i])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void writeTwoVectorColumns(
            FileStoreTable table, float[][] titleVectors, float[][] bodyVectors) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < titleVectors.length; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                new GenericArray(titleVectors[i]),
                                new GenericArray(bodyVectors[i])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private List<Integer> readIds(FileStoreTable table, GlobalIndexResult result) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    private void assertResultRowsBetween(GlobalIndexResult result, long start, long end) {
        assertThat(result.results().isEmpty()).isFalse();
        for (long rowId : result.results()) {
            assertThat(rowId).isBetween(start, end);
        }
    }

    private void buildAndCommitIndex(FileStoreTable table, float[][] vectors) throws Exception {
        buildAndCommitIndex(table, VECTOR_FIELD_NAME, vectors);
    }

    private static class ExposingDataEvolutionVectorRead extends DataEvolutionVectorRead {

        private ExposingDataEvolutionVectorRead(FileStoreTable table, Predicate filter) {
            super(
                    table,
                    null,
                    filter,
                    1,
                    table.rowType().getField(VECTOR_FIELD_NAME),
                    new float[] {0.0f, 0.0f},
                    null);
        }

        private RowType rawReadType(boolean includeFilter) {
            return rawSearchReadType(includeFilter);
        }

        private ScoredGlobalIndexResult rawCandidateSearch(
                List<Range> rawRowRanges, RoaringNavigableMap64 candidates, float[] queryVector) {
            return readRawCandidateSearch(rawRowRanges, candidates, "l2", queryVector, false);
        }
    }

    private static class RecordingBatchVectorRead extends DataEvolutionBatchVectorRead {

        private int rawReadCount;
        private List<Range> rawReadRanges;
        private RoaringNavigableMap64 rawCandidates;
        private final Map<Long, float[]> rawVectors = new HashMap<>();

        private RecordingBatchVectorRead() {
            super(
                    null,
                    null,
                    null,
                    1,
                    new DataField(0, "vec", new ArrayType(DataTypes.FLOAT())),
                    new float[][] {{0.0f}, {10.0f}},
                    refineOptions());
            rawVectors.put(0L, new float[] {10.0f});
            rawVectors.put(1L, new float[] {0.0f});
            rawVectors.put(2L, new float[] {5.0f});
        }

        private ScoredGlobalIndexResult[] rerank(ScoredGlobalIndexResult[] results) {
            return maybeRerankIndexedBatchResults(results, "ivf-pq", null);
        }

        @Override
        protected Map<Long, float[]> readRawVectors(
                List<Range> rawRowRanges, RoaringNavigableMap64 candidates, boolean includeFilter) {
            rawReadCount++;
            rawReadRanges = rawRowRanges;
            rawCandidates = candidates;
            assertThat(includeFilter).isFalse();

            Map<Long, float[]> result = new HashMap<>();
            for (long rowId : candidates) {
                result.put(rowId, rawVectors.get(rowId));
            }
            return result;
        }
    }

    private static Map<String, String> refineOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("refine_factor", "2");
        options.put("test.vector.metric", "l2");
        return options;
    }

    private static ScoredGlobalIndexResult scoredResult(float score, long... rowIds) {
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        for (long rowId : rowIds) {
            rows.add(rowId);
        }
        return ScoredGlobalIndexResult.create(rows, rowId -> score);
    }

    private void buildAndCommitIndex(FileStoreTable table, String fieldName, float[][] vectors)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField vectorField = table.rowType().getField(fieldName);

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestVectorGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(vectorField),
                                options);
        for (int i = 0; i < vectors.length; i++) {
            writer.write(vectors[i], i);
        }
        List<ResultEntry> entries = writer.finish();

        Range rowRange = new Range(0, vectors.length - 1);
        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        vectorField.id(),
                        TestVectorGlobalIndexerFactory.IDENTIFIER,
                        entries);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private void buildAndCommitMultipleIndexFiles(FileStoreTable table, float[][] vectors)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField vectorField = table.rowType().getField(VECTOR_FIELD_NAME);
        int mid = vectors.length / 2;

        // Build first index file covering rows [0, mid)
        GlobalIndexSingleColumnWriter writer1 =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestVectorGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(vectorField),
                                options);
        for (int i = 0; i < mid; i++) {
            writer1.write(vectors[i], i);
        }
        List<ResultEntry> entries1 = writer1.finish();
        Range rowRange1 = new Range(0, mid - 1);
        List<IndexFileMeta> indexFiles1 =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange1,
                        vectorField.id(),
                        TestVectorGlobalIndexerFactory.IDENTIFIER,
                        entries1);

        // Build second index file covering rows [mid, end)
        GlobalIndexSingleColumnWriter writer2 =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestVectorGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(vectorField),
                                options);
        for (int i = mid; i < vectors.length; i++) {
            writer2.write(vectors[i], i - mid);
        }
        List<ResultEntry> entries2 = writer2.finish();
        Range rowRange2 = new Range(mid, vectors.length - 1);
        List<IndexFileMeta> indexFiles2 =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange2,
                        vectorField.id(),
                        TestVectorGlobalIndexerFactory.IDENTIFIER,
                        entries2);

        // Combine all index files and commit together
        List<IndexFileMeta> allIndexFiles = new ArrayList<>();
        allIndexFiles.addAll(indexFiles1);
        allIndexFiles.addAll(indexFiles2);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(allIndexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private void writePartitionedVectors(FileStoreTable table, int partition, float[][] vectors)
            throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < vectors.length; i++) {
                write.write(GenericRow.of(partition, i, new GenericArray(vectors[i])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    @Test
    public void testVectorSearchWithBTreePreFilter() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        // Write 10 rows: ids 0-9 with vectors
        // Rows 0-4: vectors near (1,0)
        // Rows 5-9: vectors near (0,1)
        float[][] allVectors = {
            {1.0f, 0.0f}, // row 0
            {0.95f, 0.1f}, // row 1
            {0.98f, 0.05f}, // row 2
            {0.9f, 0.15f}, // row 3
            {0.85f, 0.2f}, // row 4
            {0.0f, 1.0f}, // row 5
            {0.1f, 0.95f}, // row 6
            {0.05f, 0.98f}, // row 7
            {0.15f, 0.9f}, // row 8
            {0.2f, 0.85f} // row 9
        };
        writeVectors(table, allVectors);

        Range range1 = new Range(0, 4);
        Range range2 = new Range(5, 9);

        // Build two vector index files for each range
        buildAndCommitVectorIndex(
                table,
                new float[][] {
                    allVectors[0], allVectors[1], allVectors[2], allVectors[3], allVectors[4]
                },
                range1);
        buildAndCommitVectorIndex(
                table,
                new float[][] {
                    allVectors[5], allVectors[6], allVectors[7], allVectors[8], allVectors[9]
                },
                range2);

        // Build two btree indexes on 'id' field for each range
        buildAndCommitBTreeIndex(table, new int[] {0, 1, 2, 3, 4}, range1);
        buildAndCommitBTreeIndex(table, new int[] {5, 6, 7, 8, 9}, range2);

        // --- Test DataEvolutionVectorScan: verify splits contain scalar index files ---
        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 5);
        VectorSearchBuilder searchBuilder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.1f, 0.9f})
                        .withLimit(5)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .withFilter(idFilter);

        VectorScan.Plan plan = searchBuilder.newVectorScan().scan();
        assertThat(plan.splits()).isNotEmpty();
        // Every split should have vector index files
        for (IndexVectorSearchSplit split : indexVectorSearchSplits(plan.splits())) {
            assertThat(split.vectorIndexFiles()).isNotEmpty();
        }
        // At least one split should have scalar (btree) index files
        long scalarCount =
                indexVectorSearchSplits(plan.splits()).stream()
                        .filter(s -> !s.scalarIndexFiles().isEmpty())
                        .count();
        assertThat(scalarCount).isGreaterThan(0);

        // --- Test DataEvolutionVectorRead: pre-filter should narrow results ---
        // Query vector near (0,1) with filter id >= 5
        // Without filter: rows 5,6,7,8,9 are closest
        // With filter id >= 5: btree pre-filter restricts to rows 5-9
        GlobalIndexResult resultWithFilter = searchBuilder.newVectorRead().read(plan);
        assertThat(resultWithFilter).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(resultWithFilter.results().isEmpty()).isFalse();
        for (long rowId : resultWithFilter.results()) {
            assertThat(rowId).isBetween(5L, 9L);
        }

        // Compare with no-filter search (should include results from both ranges)
        GlobalIndexResult resultNoFilter =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0.1f, 0.9f})
                        .withLimit(10)
                        .withVectorColumn(VECTOR_FIELD_NAME)
                        .executeLocal();
        assertThat(resultNoFilter.results().getIntCardinality())
                .isGreaterThan(resultWithFilter.results().getIntCardinality());
    }

    private void buildAndCommitVectorIndex(FileStoreTable table, float[][] vectors, Range rowRange)
            throws Exception {
        buildAndCommitVectorIndexWithFields(
                table,
                vectors,
                rowRange,
                Collections.singletonList(table.rowType().getField(VECTOR_FIELD_NAME)));
    }

    private void buildAndCommitVectorIndexWithFields(
            FileStoreTable table, float[][] vectors, Range rowRange, List<DataField> indexFields)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField vectorField = table.rowType().getField(VECTOR_FIELD_NAME);

        List<ResultEntry> entries;
        if (indexFields.size() > 1 && indexFields.get(0).id() == vectorField.id()) {
            GlobalIndexMultiColumnWriter writer =
                    (GlobalIndexMultiColumnWriter)
                            GlobalIndexBuilderUtils.createIndexWriter(
                                    table,
                                    TestVectorGlobalIndexerFactory.IDENTIFIER,
                                    indexFields,
                                    options);
            for (int i = 0; i < vectors.length; i++) {
                writer.write(
                        i, GenericRow.of(new GenericArray(vectors[i]), (int) (rowRange.from + i)));
            }
            entries = writer.finish();
        } else {
            // This path is used by the malformed-metadata test where the vector is deliberately
            // not the primary field. The scan rejects it before constructing a reader.
            GlobalIndexSingleColumnWriter writer =
                    (GlobalIndexSingleColumnWriter)
                            GlobalIndexBuilderUtils.createIndexWriter(
                                    table,
                                    TestVectorGlobalIndexerFactory.IDENTIFIER,
                                    Collections.singletonList(vectorField),
                                    options);
            for (int i = 0; i < vectors.length; i++) {
                writer.write(vectors[i], i);
            }
            entries = writer.finish();
        }

        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        indexFields,
                        TestVectorGlobalIndexerFactory.IDENTIFIER,
                        entries,
                        null);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private void buildAndCommitBTreeIndex(FileStoreTable table, int[] ids, Range rowRange)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField idField = table.rowType().getField("id");

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                BTreeGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(idField),
                                options);
        for (int id : ids) {
            long relativeRowId = id - rowRange.from;
            writer.write(id, relativeRowId);
        }
        List<ResultEntry> entries = writer.finish();

        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        idField.id(),
                        BTreeGlobalIndexerFactory.IDENTIFIER,
                        entries);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private void buildAndCommitPartitionedIndex(
            FileStoreTable table, float[][] vectors, BinaryRow partition, Range rowRange)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField vectorField = table.rowType().getField(VECTOR_FIELD_NAME);

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestVectorGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(vectorField),
                                options);
        for (int i = 0; i < vectors.length; i++) {
            writer.write(vectors[i], i);
        }
        List<ResultEntry> entries = writer.finish();

        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        vectorField.id(),
                        TestVectorGlobalIndexerFactory.IDENTIFIER,
                        entries);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        partition, 0, null, dataIncrement, CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private List<IndexVectorSearchSplit> indexVectorSearchSplits(List<VectorSearchSplit> splits) {
        List<IndexVectorSearchSplit> indexSplits = new ArrayList<>();
        for (VectorSearchSplit split : splits) {
            if (split instanceof IndexVectorSearchSplit) {
                indexSplits.add((IndexVectorSearchSplit) split);
            }
        }
        return indexSplits;
    }

    private List<RawVectorSearchSplit> rawVectorSearchSplits(List<VectorSearchSplit> splits) {
        List<RawVectorSearchSplit> rawSplits = new ArrayList<>();
        for (VectorSearchSplit split : splits) {
            if (split instanceof RawVectorSearchSplit) {
                rawSplits.add((RawVectorSearchSplit) split);
            }
        }
        return rawSplits;
    }

    private Predicate globalIndexOnlyIdGreaterOrEqual(FileStoreTable table, int literal) {
        DataField idField = table.rowType().getField("id");
        return new GlobalIndexOnlyLeafPredicate(
                new FieldTransform(new FieldRef(0, idField.name(), idField.type())),
                GreaterOrEqual.INSTANCE,
                Collections.singletonList(literal));
    }

    private static class GlobalIndexOnlyLeafPredicate extends LeafPredicate {

        private static final long serialVersionUID = 1L;

        private GlobalIndexOnlyLeafPredicate(
                Transform transform, LeafFunction function, List<Object> literals) {
            super(transform, function, literals);
        }

        @Override
        public boolean test(InternalRow row) {
            return true;
        }

        @Override
        public LeafPredicate copyWithNewInputs(List<Object> newInputs) {
            return new GlobalIndexOnlyLeafPredicate(
                    transform().copyWithNewInputs(newInputs), function(), literals());
        }
    }
}
