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
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.IndexVectorSearchSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.VectorScan;
import org.apache.paimon.table.source.VectorSearchBuilder;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.nio.charset.StandardCharsets;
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
                                        0))),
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

    @Test
    void deferredScalarReadFallsBackForAppendedCentroidBatches() throws Exception {
        write(table, row(0), row(1));
        commit(firstBatch(0, 1, false), Collections.emptyList());
        write(table, row(2), row(3));
        commit(batch(2, 3, 2, false), Collections.emptyList());

        ReadBuilder read =
                table.copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                                        "true"))
                        .newReadBuilder()
                        .withFilter(new PredicateBuilder(table.rowType()).isNotNull(1));
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactlyInAnyOrder(0, 1, 2, 3);
    }

    @Test
    void rejectsStaleAppendAfterAtomicRouterRebuildAtSameOrigin() throws Exception {
        write(table, row(0), row(1), row(2), row(3));
        commit(firstBatch(0, 1, true), Collections.emptyList());
        commit(batch(2, 3, 2, true), Collections.emptyList());
        write(table, row(4), row(5));
        List<IndexFileMeta> staleAppend = batch(4, 5, 4, true);

        List<IndexFileMeta> rebuilt = firstBatch(0, 1, true);
        rebuilt.addAll(batch(2, 3, 2, true));
        commit(rebuilt, activeIndexes());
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
        BinaryRow partition = BinaryRow.singleColumn(1);
        write(table, GenericRow.of(0, new GenericArray(new float[] {0, 0}), 1));
        List<IndexFileMeta> first = firstBatch(0, 0, true);
        if (builtBeforeReassignment) {
            commit(partition, first, Collections.emptyList());
        }
        write(table, GenericRow.of(1, null, 2));
        write(table, GenericRow.of(2, new GenericArray(new float[] {2, 0}), 1));
        List<IndexFileMeta> appended = batch(2, 2, 2, true);
        if (builtBeforeReassignment) {
            commit(partition, appended, Collections.emptyList());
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
            first.addAll(appended);
            commit(partition, first, Collections.emptyList());
        }
        assertThat(query.executeLocal().results()).containsExactly(3L, 4L);
        if (builtBeforeReassignment) {
            assertThat(query.newVectorRead().read(before).results()).containsExactly(0L, 2L);
        }
        commit(partition, Collections.emptyList(), activeIndexes());
        assertThat(activeIndexes()).isEmpty();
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
        List<ResultEntry> entries = batchEntries(from, to, 0, withBitmaps);
        try (VectorTrainingModel model =
                indexer.trainGlobalModel(
                        4,
                        Collections.singletonList(
                                        new TrainingBatch(new float[] {1, 0, 2, 0, 4, 0, 5, 0}, 4))
                                .iterator())) {
            ResultEntry router =
                    indexer.writeRoutingModel(
                            files, files.newFilePath("router"), model.serialize());
            entries.add(0, CentroidIndexMeta.router(router, model.nlist()));
        }
        return indexFiles(from, to, withBitmaps, entries);
    }

    private List<IndexFileMeta> batch(int from, int to, long rowIdOffset, boolean withBitmaps)
            throws Exception {
        return indexFiles(from, to, withBitmaps, batchEntries(from, to, rowIdOffset, withBitmaps));
    }

    private List<ResultEntry> batchEntries(int from, int to, long rowIdOffset, boolean withBitmaps)
            throws Exception {
        List<ResultEntry> entries = new ArrayList<>();
        GlobalIndexSingleColumnWriter writer = indexer.createCentroidWriter(files);
        try {
            for (int i = from; i <= to; i++) {
                writer.write(new float[] {i, 0}, i - from);
            }
            entries.add(CentroidIndexMeta.shard(writer.finish().get(0), 0, rowIdOffset));
        } finally {
            ((Closeable) writer).close();
        }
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

    private List<IndexFileMeta> indexFiles(
            int from, int to, boolean withBitmaps, List<ResultEntry> entries) throws Exception {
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
                new DataEvolutionIndexSourceMeta(
                                table.snapshotManager().latestSnapshotId(), table.schema().id())
                        .serialize());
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
        try (TableCommitImpl commit = table.newCommit(UUID.randomUUID().toString())) {
            commit.commit(
                    Collections.singletonList(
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
                                    CompactIncrement.emptyIncrement())));
        }
    }
}
