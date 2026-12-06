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

package org.apache.paimon.vector.index;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.append.dataevolution.DataEvolutionRowIdReassigner;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.CentroidVectorGlobalIndexer.TrainingBatch;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexCoverage;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexFileReadWrite;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.VectorTrainingModel;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexWriter;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexer;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.ExpireSnapshotsImpl;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.IndexVectorSearchSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.VectorScan;
import org.apache.paimon.table.source.VectorSearchBuilder;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Shared router append, query coverage, and snapshot isolation with real native files. */
class SharedCentroidTableTest extends TableTestBase {

    private FileStoreTable table;
    private NativeCentroidVectorGlobalIndexer indexer;
    private GlobalIndexFileReadWrite files;

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("v", DataTypes.ARRAY(DataTypes.FLOAT()))
                .option("bucket", "-1")
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build();
    }

    @BeforeEach
    void createTableAndIndexer() throws Exception {
        createTableDefault();
        table = getTableDefault();
        Map<String, String> options = new HashMap<>();
        options.put("index.type", "ivf_flat");
        options.put("dimension", "2");
        options.put("metric", "l2");
        options.put("centroid.nlist", "1");
        options.put("nlist", "1");
        indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(DataTypes.FLOAT()), options, "ivf-flat", 1);
        files = GlobalIndexBuilderUtils.createGlobalIndexFileReadWrite(table);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void appendsDisjointBatchesAndKeepsUnindexedGapsAndOldSnapshots(boolean withBitmaps)
            throws Exception {
        write(table, GenericRow.of(0, null));
        String emptyRouter = files.newFilePath("empty-router");
        files.newOutputStream(emptyRouter).close();
        commit(
                indexFiles(
                        0,
                        0,
                        withBitmaps,
                        Collections.singletonList(
                                CentroidIndexMeta.router(
                                        new ResultEntry(
                                                emptyRouter,
                                                0,
                                                "l2".getBytes(StandardCharsets.UTF_8)),
                                        0)),
                        null),
                Collections.emptyList());
        assertThat(query("fast").newVectorScan().scan().splits()).isEmpty();

        write(table, row(1), row(2));
        List<IndexFileMeta> first = firstBatch(1, 2, withBitmaps);
        commit(first, Collections.emptyList());
        VectorSearchBuilder query = query("fast");
        VectorScan.Plan oldPlan = query.newVectorScan().scan();
        assertThat(query.newVectorRead().read(oldPlan).results()).containsExactly(1L, 2L);

        write(table, row(3)); // Deliberately leave a non-null gap unindexed.
        write(table, row(4), row(5));
        List<IndexFileMeta> second = batch(4, 5, 3, withBitmaps);
        commit(second, Collections.emptyList());
        VectorScan.Plan plan = query.newVectorScan().scan();
        assertThat(plan.splits()).hasSize(1).allMatch(IndexVectorSearchSplit.class::isInstance);
        assertThat(query.newVectorRead().read(plan).results()).containsExactly(1L, 2L, 4L, 5L);
        assertThat(query.newVectorRead().read(oldPlan).results()).containsExactly(1L, 2L);
        assertThat(query("detail").executeLocal().results()).containsExactly(1L, 2L, 3L, 4L, 5L);
        assertThat(
                        query("detail")
                                .withFilter(new PredicateBuilder(table.rowType()).equal(0, 3))
                                .executeLocal()
                                .results())
                .containsExactly(3L);
        ReadBuilder scalarRead =
                table.newReadBuilder().withFilter(new PredicateBuilder(table.rowType()).isNull(1));
        List<Integer> nullRows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                scalarRead.newRead().createReader(scalarRead.newScan().plan())) {
            // Read filters may prune candidates; engines still evaluate the predicate on rows.
            reader.forEachRemaining(
                    row -> {
                        if (row.isNullAt(1)) {
                            nullRows.add(row.getInt(0));
                        }
                    });
        }
        assertThat(nullRows).containsExactly(0);
        assertThat(
                        query("fast")
                                .withLimit(1)
                                .withOption(
                                        "vector-index.post-filter.candidates-factor",
                                        withBitmaps ? "1" : "10")
                                .withFilter(new PredicateBuilder(table.rowType()).equal(0, 5))
                                .executeLocal()
                                .results())
                .containsExactly(5L);

        // Replacing a complete appended batch retains the shared router and pinned plans.
        commit(batch(4, 5, 3, withBitmaps), second);
        assertThat(query("fast").executeLocal().results()).containsExactly(1L, 2L, 4L, 5L);
        assertThat(query.newVectorRead().read(plan).results()).containsExactly(1L, 2L, 4L, 5L);
        assertThat(query.newVectorRead().read(oldPlan).results()).containsExactly(1L, 2L);

        long latest = table.snapshotManager().latestSnapshotId();
        ((ExpireSnapshotsImpl) table.newExpireSnapshots()).expireUntil(1, latest);
        Path oldShardPath =
                table.store().pathFactory().globalIndexFileFactory().toPath(second.get(0));
        Path routerPath = table.store().pathFactory().globalIndexFileFactory().toPath(first.get(0));
        assertThat(table.fileIO().exists(oldShardPath)).isFalse();
        assertThat(table.fileIO().exists(routerPath)).isTrue();
        assertThat(query("fast").executeLocal().results()).containsExactly(1L, 2L, 4L, 5L);

        commit(Collections.emptyList(), activeIndexes());
        assertThat(query("fast").newVectorScan().scan().splits()).isEmpty();
        assertThat(table.fileIO().exists(routerPath)).isTrue();
        ((ExpireSnapshotsImpl) table.newExpireSnapshots())
                .expireUntil(latest, table.snapshotManager().latestSnapshotId());
        assertThat(table.fileIO().exists(routerPath)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsChangingFirstBatchWhileLaterBatchesRemain(boolean replace) throws Exception {
        write(table, row(0), row(1), row(2), row(3));
        List<IndexFileMeta> first = firstBatch(0, 1, false);
        commit(first, Collections.emptyList());
        commit(batch(2, 3, 2, false), Collections.emptyList());

        List<IndexFileMeta> replacement =
                replace ? firstBatch(0, 1, false) : Collections.emptyList();
        assertThatThrownBy(() -> commit(replacement, first))
                .hasStackTraceContaining("Cannot remove centroid routing model");
        assertThat(query("fast").executeLocal().results()).containsExactly(0L, 1L, 2L, 3L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full"})
    void deferredScalarReadFallsBackForAppendedCentroidBatches(String mode) throws Exception {
        write(table, row(0), row(1));
        commit(firstBatch(0, 1, false), Collections.emptyList());
        write(table, row(2), row(3));
        commit(batch(2, 3, 2, false), Collections.emptyList());

        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(), "true");
        options.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode);
        ReadBuilder read =
                table.copy(options)
                        .newReadBuilder()
                        .withFilter(new PredicateBuilder(table.rowType()).isNotNull(1));
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactlyInAnyOrder(0, 1, 2, 3);

        List<IndexFileMeta> files = activeIndexes();
        assertThat(DataEvolutionGlobalIndexScanner.create(table, files)).isEmpty();
        DataEvolutionGlobalIndexCoverage coverage =
                new DataEvolutionGlobalIndexCoverage(
                        table,
                        table.snapshotManager().latestSnapshot(),
                        null,
                        files,
                        CoreOptions.GlobalIndexSearchMode.FULL);
        assertThat(coverage.unindexedRanges(1)).containsExactly(new Range(0, 3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsOldAppendCommittedTogetherWithNewRouter(boolean explicitRouter) throws Exception {
        write(table, row(0), row(1), row(2), row(3));
        List<IndexFileMeta> original = firstBatch(0, 1, false);
        commit(original, Collections.emptyList());
        long before = table.snapshotManager().latestSnapshotId();
        IndexFileMeta oldShard = shardInBatch(2, 3, 2, explicitRouter ? original.get(0) : null);

        // The replacement uses a different model with the same origin and centroid count.
        List<IndexFileMeta> replacement =
                firstBatch(0, 1, false, new float[] {0, 0, 1, 0, 2, 0, 3, 0});
        IndexFileMeta rebuiltShard = shardInBatch(2, 3, 3, replacement.get(0));
        for (List<IndexFileMeta> siblings :
                Arrays.asList(
                        Arrays.asList(oldShard, rebuiltShard),
                        Arrays.asList(rebuiltShard, oldShard))) {
            List<IndexFileMeta> mixed = new ArrayList<>(replacement);
            mixed.addAll(siblings);
            assertThatThrownBy(() -> commit(mixed, original))
                    .hasStackTraceContaining(
                            "Centroid routing model changed since the source snapshot");
        }
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before);
        assertThat(query("fast").executeLocal().results()).containsExactly(0L, 1L);
        commit(
                Arrays.asList(oldShard, shardInBatch(2, 3, 3, original.get(0))),
                Collections.emptyList());
        assertThat(query("fast").executeLocal().results()).containsExactly(0L, 1L, 2L, 3L);
    }

    @Test
    void checksBaseShardSourceWhenCommittingWithNewerRouterAndBitmap() throws Exception {
        write(table, row(0), row(1));
        IndexFileMeta oldShard = batch(0, 1, 0, true).get(0);

        update(
                0,
                Collections.singletonList("v"),
                GenericRow.of(new GenericArray(new float[] {2, 0})),
                GenericRow.of(new GenericArray(new float[] {3, 0})));
        long before = table.snapshotManager().latestSnapshotId();
        List<IndexFileMeta> rebuilt = firstBatch(0, 1, true);
        rebuilt.set(1, oldShard);
        assertThatThrownBy(() -> commit(rebuilt, Collections.emptyList()))
                .hasStackTraceContaining("Centroid index source rows changed");
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before);

        rebuilt.set(
                1,
                indexFiles(0, 1, true, Collections.singletonList(writeShard(2, 3, 2, 0)), null)
                        .get(0));
        commit(rebuilt, Collections.emptyList());
        assertThat(
                        query("fast")
                                .withVector(new float[] {2, 0})
                                .withLimit(1)
                                .executeLocal()
                                .results())
                .containsExactly(0L);

        List<IndexFileMeta> replacement = firstBatch(0, 1, true);
        replacement.set(1, oldShard);
        long afterRebuild = table.snapshotManager().latestSnapshotId();
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.emptyIncrement(),
                        new CompactIncrement(
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                replacement,
                                activeIndexes()));
        try (TableCommitImpl commit = table.newCommit(UUID.randomUUID().toString())) {
            assertThatThrownBy(() -> commit.commit(Collections.singletonList(message)))
                    .hasStackTraceContaining("Centroid index source rows changed");
        }
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(afterRebuild);
    }

    @Test
    void rejectsOldBitmapCommittedTogetherWithRebuiltShards() throws Exception {
        write(table, row(0), row(1), row(2), row(3));
        List<IndexFileMeta> original = firstBatch(0, 1, true);
        commit(original, Collections.emptyList());
        IndexFileMeta oldBitmap = batch(2, 3, 2, true).get(1);

        List<IndexFileMeta> replacement =
                firstBatch(0, 1, true, new float[] {0, 0, 1, 0, 2, 0, 3, 0});
        List<IndexFileMeta> rebuilt = batch(2, 3, 2, true, replacement.get(0));
        List<IndexFileMeta> mixed = new ArrayList<>(replacement);
        mixed.add(rebuilt.get(0));
        mixed.add(oldBitmap);
        assertThatThrownBy(() -> commit(mixed, original))
                .hasStackTraceContaining(
                        "Centroid routing model changed since the source snapshot");

        replacement.addAll(rebuilt);
        commit(replacement, original);
        assertThat(
                        query("fast")
                                .withFilter(new PredicateBuilder(table.rowType()).equal(0, 3))
                                .executeLocal()
                                .results())
                .containsExactly(3L);
    }

    @Test
    void rejectsStaleAppendAfterAtomicRouterRebuildAtSameOrigin() throws Exception {
        write(table, row(0), row(1), row(2), row(3));
        commit(firstBatch(0, 1, true), Collections.emptyList());
        commit(batch(2, 3, 2, true), Collections.emptyList());
        write(table, row(4), row(5));
        List<IndexFileMeta> staleAppend = batch(4, 5, 4, true);

        List<IndexFileMeta> rebuilt = firstBatch(0, 1, true);
        byte[] source = rebuilt.get(0).globalIndexMeta().sourceMeta();
        rebuilt.addAll(batch(2, 3, 2, true, rebuilt.get(0)));
        commit(rebuilt, activeIndexes());
        assertThat(activeIndexes())
                .allSatisfy(
                        file -> assertThat(file.globalIndexMeta().sourceMeta()).isEqualTo(source));
        assertThat(query("fast").executeLocal().results()).containsExactly(0L, 1L, 2L, 3L);
        assertThatThrownBy(() -> commit(staleAppend, Collections.emptyList()))
                .hasStackTraceContaining(
                        "Centroid routing model changed since the source snapshot");

        commit(batch(4, 5, 4, true), Collections.emptyList());
        assertThat(query("fast").executeLocal().results()).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void searchesAndDropsReassignedBatchesInAnInterleavedPartition(boolean builtBeforeReassignment)
            throws Exception {
        createPartitionedTable();
        BinaryRow partition = BinaryRow.singleColumn(1);
        write(table, GenericRow.of(0, new GenericArray(new float[] {0, 0}), 1));
        List<IndexFileMeta> first = firstBatch(0, 0, true);
        if (builtBeforeReassignment) {
            commit(partition, first, Collections.emptyList());
        }
        write(table, GenericRow.of(1, null, 2));
        write(table, GenericRow.of(2, new GenericArray(new float[] {2, 0}), 1));
        if (builtBeforeReassignment) {
            commit(partition, batch(2, 2, 2, true), Collections.emptyList());
        } else {
            first.addAll(batch(2, 2, 2, true, first.get(0)));
        }

        VectorSearchBuilder query = query("fast");
        VectorScan.Plan before = query.newVectorScan().scan();
        long scanSnapshot = table.snapshotManager().latestSnapshotId();
        new DataEvolutionRowIdReassigner(table).reassign("reassign");
        if (!builtBeforeReassignment) {
            table =
                    table.copy(
                            Collections.singletonMap(
                                    CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                                    String.valueOf(scanSnapshot)));
            commit(partition, first, Collections.emptyList());
        }
        assertThat(query.executeLocal().results()).containsExactly(3L, 4L);
        if (builtBeforeReassignment) {
            assertThat(query.newVectorRead().read(before).results()).containsExactly(0L, 2L);
        }
        commit(partition, Collections.emptyList(), activeIndexes());
        assertThat(activeIndexes()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 1, 2})
    void validatesStagedAppendInEachReassignedRowSpace(int updateAfterReassignments)
            throws Exception {
        createPartitionedTable();
        BinaryRow partition = BinaryRow.singleColumn(1);
        write(table, GenericRow.of(0, new GenericArray(new float[] {0, 0}), 1));
        commit(partition, firstBatch(0, 0, true), Collections.emptyList());
        write(table, GenericRow.of(1, null, 2));
        write(table, GenericRow.of(2, new GenericArray(new float[] {2, 0}), 1));
        long scanSnapshot = table.snapshotManager().latestSnapshotId();
        List<IndexFileMeta> staged;
        List<IndexFileMeta> removed;
        if (updateAfterReassignments >= 0) {
            staged = firstBatch(0, 0, true);
            List<IndexFileMeta> siblings = batch(2, 2, 2, true, staged.get(0));
            if (updateAfterReassignments == 0) {
                updateId(2);
                // Only the Bitmap still uses the older build snapshot.
                siblings.set(0, batch(2, 2, 2, false, staged.get(0)).get(0));
            }
            staged.addAll(siblings);
            removed = activeIndexes();
        } else {
            staged = batch(2, 2, 2, true);
            removed = Collections.emptyList();
        }
        new DataEvolutionRowIdReassigner(table).reassign("first");
        if (updateAfterReassignments == 1) {
            updateId(4);
        }
        // Interleave the target partition once more to trigger a second reassignment.
        write(table, GenericRow.of(5, null, 2));
        write(table, GenericRow.of(6, null, 1));
        new DataEvolutionRowIdReassigner(table).reassign("second");
        long finalRow =
                activeIndexes().stream()
                                .filter(CentroidIndexMeta::isRoutingModel)
                                .findFirst()
                                .get()
                                .globalIndexMeta()
                                .rowRangeStart()
                        + 1;
        assertThat(finalRow).isGreaterThan(4);
        if (updateAfterReassignments == 2) {
            updateId(finalRow);
        }
        table =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                                String.valueOf(scanSnapshot)));
        if (updateAfterReassignments >= 0) {
            long before = table.snapshotManager().latestSnapshotId();
            assertThatThrownBy(() -> commit(partition, staged, removed))
                    .hasStackTraceContaining("Centroid index source rows changed");
            assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(before);
        } else {
            commit(partition, staged, removed);
            assertThat(
                            query("fast")
                                    .withFilter(new PredicateBuilder(table.rowType()).equal(0, 2))
                                    .executeLocal()
                                    .results())
                    .containsExactly(finalRow);
        }
    }

    private void updateId(long rowId) throws Exception {
        update(rowId, Arrays.asList("id", "pt"), GenericRow.of(99, 1));
    }

    private void update(long rowId, List<String> columns, GenericRow... rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite().withWriteType(table.rowType().project(columns));
                BatchTableCommit commit = builder.newCommit()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = write.prepareCommit();
            ((CommitMessageImpl) messages.get(0))
                    .newFilesIncrement()
                    .newFiles()
                    .replaceAll(file -> file.assignFirstRowId(rowId));
            commit.commit(messages);
        }
    }

    private void createPartitionedTable() throws Exception {
        catalog.createTable(
                identifier("partitioned"),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.ARRAY(DataTypes.FLOAT()))
                        .column("pt", DataTypes.INT())
                        .partitionKeys("pt")
                        .options(schemaDefault().options())
                        .build(),
                false);
        table = getTable(identifier("partitioned"));
        files = GlobalIndexBuilderUtils.createGlobalIndexFileReadWrite(table);
    }

    @Test
    void searchesMultipleFilesForOneCentroidInAnAppendedBatch() throws Exception {
        write(table, GenericRow.of(0, null), row(1), row(2));
        commit(firstBatch(1, 2, true), Collections.emptyList());
        write(table, row(3));
        write(table, row(4), GenericRow.of(5, null), row(6));

        // Separate workers write batch-local labels 0 and 2 for the same centroid.
        List<IndexFileMeta> appended =
                new ArrayList<>(
                        indexFiles(
                                4,
                                6,
                                true,
                                Collections.singletonList(writeShard(4, 4, 4, 3)),
                                null));
        // A later snapshot adds an unrelated row before the second worker builds its files.
        write(table, GenericRow.of(7, null));
        List<ResultEntry> later = new ArrayList<>();
        later.add(writeShard(6, 6, 4, 3));
        try (BitmapGlobalIndexWriter bitmap =
                new BitmapGlobalIndexer(table.rowType().getField("id"), new Options())
                        .createWriter(files)) {
            bitmap.write(4, 0);
            bitmap.write(6, 2);
            later.add(CentroidIndexMeta.scalarIndex(bitmap.finish().get(0), 0));
        }
        appended.addAll(indexFiles(4, 6, true, later, null));
        commit(appended, Collections.emptyList());
        assertThat(query("fast").executeLocal().results()).containsExactly(1L, 2L, 4L, 6L);
        assertThat(query("detail").executeLocal().results()).containsExactly(1L, 2L, 3L, 4L, 6L);
        assertThat(
                        query("fast")
                                .withFilter(new PredicateBuilder(table.rowType()).equal(0, 6))
                                .executeLocal()
                                .results())
                .containsExactly(6L);

        String export = System.getenv("PAIMON_JAVA_CENTROID_FIXTURE");
        if (export != null) {
            FileUtils.copyDirectory(
                    Paths.get(table.location().toUri().getPath()).toFile(),
                    Paths.get(export, "default.db", DEFAULT_TABLE_NAME).toFile());
        }
    }

    private static GenericRow row(int id) {
        return GenericRow.of(id, new GenericArray(new float[] {id, 0}));
    }

    private VectorSearchBuilder query(String mode) {
        return table.newVectorSearchBuilder()
                .withVectorColumn("v")
                .withVector(new float[] {0, 0})
                .withLimit(10)
                .withOption("vector-index.search-mode", mode)
                .withOption("centroid.nprobe", "1")
                .withOption("ivf.nprobe", "1");
    }

    private List<IndexFileMeta> firstBatch(int from, int to, boolean withBitmaps) throws Exception {
        return firstBatch(from, to, withBitmaps, new float[] {1, 0, 2, 0, 4, 0, 5, 0});
    }

    private List<IndexFileMeta> firstBatch(
            int from, int to, boolean withBitmaps, float[] trainingVectors) throws Exception {
        List<ResultEntry> entries = batchEntries(from, to, 0, withBitmaps);
        try (VectorTrainingModel model =
                indexer.trainGlobalModel(
                        4,
                        Collections.singletonList(new TrainingBatch(trainingVectors, 4))
                                .iterator())) {
            ResultEntry router =
                    indexer.writeRoutingModel(
                            files, files.newFilePath("router"), model.serialize());
            entries.add(0, CentroidIndexMeta.router(router, model.nlist()));
        }
        return indexFiles(from, to, withBitmaps, entries, null);
    }

    private List<IndexFileMeta> batch(int from, int to, long rowIdOffset, boolean withBitmaps)
            throws Exception {
        return batch(from, to, rowIdOffset, withBitmaps, null);
    }

    private List<IndexFileMeta> batch(
            int from, int to, long rowIdOffset, boolean withBitmaps, @Nullable IndexFileMeta router)
            throws Exception {
        return indexFiles(
                from, to, withBitmaps, batchEntries(from, to, rowIdOffset, withBitmaps), router);
    }

    private List<ResultEntry> batchEntries(int from, int to, long rowIdOffset, boolean withBitmaps)
            throws Exception {
        List<ResultEntry> entries = new ArrayList<>();
        entries.add(writeShard(from, to, from, rowIdOffset));
        if (withBitmaps) {
            try (BitmapGlobalIndexWriter bitmap =
                    new BitmapGlobalIndexer(table.rowType().getField("id"), new Options())
                            .createWriter(files)) {
                for (int i = from; i <= to; i++) {
                    bitmap.write(i, i - from);
                }
                entries.add(CentroidIndexMeta.scalarIndex(bitmap.finish().get(0), 0));
            }
        }
        return entries;
    }

    // Two workers can produce separate shards for one batch routed from row 0.
    private IndexFileMeta shardInBatch(int from, int to, int row, @Nullable IndexFileMeta router)
            throws Exception {
        return indexFiles(
                        from,
                        to,
                        false,
                        Collections.singletonList(writeShard(row, row, from, from)),
                        router)
                .get(0);
    }

    private ResultEntry writeShard(int from, int to, int batchStart, long rowIdOffset)
            throws Exception {
        GlobalIndexSingleColumnWriter writer = indexer.createCentroidWriter(files);
        try {
            for (int i = from; i <= to; i++) {
                writer.write(new float[] {i, 0}, i - batchStart);
            }
            return CentroidIndexMeta.shard(writer.finish().get(0), 0, rowIdOffset);
        } finally {
            ((Closeable) writer).close();
        }
    }

    private List<IndexFileMeta> indexFiles(
            int from,
            int to,
            boolean withBitmaps,
            List<ResultEntry> entries,
            @Nullable IndexFileMeta router)
            throws Exception {
        DataEvolutionIndexSourceMeta source =
                new DataEvolutionIndexSourceMeta(
                        table.snapshotManager().latestSnapshotId(), table.schema().id());
        return GlobalIndexBuilderUtils.toIndexFileMetas(
                table.fileIO(),
                table.coreOptions(),
                new Range(from, to),
                withBitmaps
                        ? Arrays.asList(
                                table.rowType().getField("v"), table.rowType().getField("id"))
                        : Collections.singletonList(table.rowType().getField("v")),
                "ivf-flat",
                entries,
                source.serializeWithRouter(router));
    }

    private List<IndexFileMeta> activeIndexes() {
        return table.store().newIndexFileHandler()
                .scan(table.snapshotManager().latestSnapshot(), "ivf-flat").stream()
                .map(IndexManifestEntry::indexFile)
                .collect(Collectors.toList());
    }

    private void commit(List<IndexFileMeta> added, List<IndexFileMeta> removed) throws Exception {
        commit(BinaryRow.EMPTY_ROW, added, removed);
    }

    private void commit(BinaryRow partition, List<IndexFileMeta> added, List<IndexFileMeta> removed)
            throws Exception {
        CommitMessageSerializer serializer = new CommitMessageSerializer();
        byte[] staged =
                serializer.serialize(
                        new CommitMessageImpl(
                                partition,
                                0,
                                null,
                                new DataIncrement(
                                        Collections.emptyList(),
                                        Collections.emptyList(),
                                        Collections.emptyList(),
                                        added,
                                        removed),
                                CompactIncrement.emptyIncrement()));
        try (TableCommitImpl commit = table.newCommit(UUID.randomUUID().toString())) {
            commit.commit(
                    Collections.singletonList(
                            serializer.deserialize(serializer.getVersion(), staged)));
        }
    }
}
