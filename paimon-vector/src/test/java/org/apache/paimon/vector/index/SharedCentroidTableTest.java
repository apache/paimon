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
import org.apache.paimon.index.GlobalIndexMeta;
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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Shared router append, query coverage, and snapshot isolation with real native files. */
class SharedCentroidTableTest extends TableTestBase {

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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void appendsDisjointBatchesAndKeepsUnindexedGapsAndOldSnapshots(boolean withBitmaps)
            throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(0, null));
        commit(table, Collections.singletonList(coverage(0, 0, 0, null)), Collections.emptyList());
        assertThat(query(table, "fast").newVectorScan().scan().splits()).isEmpty();

        Map<String, String> options = new HashMap<>();
        options.put("index.type", "ivf_flat");
        options.put("dimension", "2");
        options.put("metric", "l2");
        options.put("centroid.nlist", "1");
        options.put("nlist", "1");
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(DataTypes.FLOAT()), options, "ivf-flat", 1);
        GlobalIndexFileReadWrite files =
                new GlobalIndexFileReadWrite(
                        table.fileIO(), table.store().pathFactory().globalIndexFileFactory());
        List<IndexFileMeta> first = new ArrayList<>();
        String routerName;
        try (VectorTrainingModel model =
                indexer.trainGlobalModel(
                        2,
                        Collections.singletonList(new TrainingBatch(new float[] {1, 0, 2, 0}, 2))
                                .iterator())) {
            ResultEntry router =
                    indexer.writeRoutingModel(
                            files, files.newFilePath("router"), model.serialize());
            routerName = new Path(router.filePath()).getName();
            first.addAll(
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            new Range(0, 0),
                            1,
                            "ivf-flat",
                            Collections.singletonList(
                                    CentroidIndexMeta.sharedRouter(router, model.nlist()))));
        }
        write(table, row(1), row(2));
        IndexFileMeta firstShard = shard(table, indexer, files, routerName, 1, 2);
        first.add(firstShard);
        first.add(coverage(1, 2, 2, routerName));
        if (withBitmaps) {
            first.add(bitmap(table, files, routerName, 1, 2));
            first = bitmapFields(first);
        }
        firstShard = commit(table, first, Collections.emptyList()).get(1);
        VectorSearchBuilder query = query(table, "fast");
        VectorScan.Plan oldPlan = query.newVectorScan().scan();
        assertThat(query.newVectorRead().read(oldPlan).results()).containsExactly(1L, 2L);

        write(table, row(3)); // Deliberately leave a non-null gap unindexed.
        write(table, row(4), row(5));
        List<IndexFileMeta> second =
                new ArrayList<>(
                        Arrays.asList(
                                shard(table, indexer, files, routerName, 4, 5),
                                coverage(4, 5, 2, routerName)));
        if (withBitmaps) {
            second.add(bitmap(table, files, routerName, 4, 5));
            second = bitmapFields(second);
        }
        commit(table, second, Collections.emptyList());
        VectorScan.Plan plan = query.newVectorScan().scan();
        assertThat(plan.splits()).hasSize(1).allMatch(IndexVectorSearchSplit.class::isInstance);
        assertThat(query.newVectorRead().read(plan).results()).containsExactly(1L, 2L, 4L, 5L);
        assertThat(query.newVectorRead().read(oldPlan).results()).containsExactly(1L, 2L);
        assertThat(query(table, "detail").executeLocal().results())
                .containsExactly(1L, 2L, 3L, 4L, 5L);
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
                        query(table, "fast")
                                .withLimit(1)
                                .withOption(
                                        "vector-index.post-filter.candidates-factor",
                                        withBitmaps ? "1" : "10")
                                .withFilter(new PredicateBuilder(table.rowType()).equal(0, 5))
                                .executeLocal()
                                .results())
                .containsExactly(5L);

        IndexFileMeta replacement = shard(table, indexer, files, routerName, 1, 2);
        commit(
                table,
                Collections.singletonList(replacement),
                Collections.singletonList(firstShard));
        assertThat(query(table, "fast").executeLocal().results()).containsExactly(1L, 2L, 4L, 5L);
        assertThat(query.newVectorRead().read(oldPlan).results()).containsExactly(1L, 2L);
        assertThat(
                        table.fileIO()
                                .exists(
                                        table.store()
                                                .pathFactory()
                                                .globalIndexFileFactory()
                                                .toPath(first.get(0))))
                .isTrue();

        long latest = table.snapshotManager().latestSnapshotId();
        ((ExpireSnapshotsImpl) table.newExpireSnapshots()).expireUntil(1, latest);
        Path oldShardPath = table.store().pathFactory().globalIndexFileFactory().toPath(firstShard);
        Path routerPath = table.store().pathFactory().globalIndexFileFactory().toPath(first.get(0));
        assertThat(table.fileIO().exists(oldShardPath)).isFalse();
        assertThat(table.fileIO().exists(routerPath)).isTrue();
        List<IndexFileMeta> active =
                table.store().newIndexFileHandler()
                        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat").stream()
                        .map(IndexManifestEntry::indexFile)
                        .collect(Collectors.toList());
        commit(table, Collections.emptyList(), active);
        assertThat(query(table, "fast").newVectorScan().scan().splits()).isEmpty();
        assertThat(table.fileIO().exists(routerPath)).isTrue();
        ((ExpireSnapshotsImpl) table.newExpireSnapshots())
                .expireUntil(latest, table.snapshotManager().latestSnapshotId());
        assertThat(table.fileIO().exists(routerPath)).isFalse();
    }

    private static GenericRow row(int id) {
        return GenericRow.of(id, new GenericArray(new float[] {id, 0}));
    }

    private static List<IndexFileMeta> bitmapFields(List<IndexFileMeta> files) {
        return files.stream()
                .map(
                        file -> {
                            GlobalIndexMeta meta = file.globalIndexMeta();
                            return new IndexFileMeta(
                                    file.indexType(),
                                    file.fileName(),
                                    file.fileSize(),
                                    file.rowCount(),
                                    new GlobalIndexMeta(
                                            meta.rowRangeStart(),
                                            meta.rowRangeEnd(),
                                            meta.indexFieldId(),
                                            new int[] {0},
                                            meta.indexMeta(),
                                            meta.sourceMeta()),
                                    file.externalPath());
                        })
                .collect(Collectors.toList());
    }

    private static IndexFileMeta bitmap(
            FileStoreTable table, GlobalIndexFileReadWrite files, String router, int from, int to)
            throws Exception {
        try (BitmapGlobalIndexWriter writer =
                new BitmapGlobalIndexer(table.rowType().getField("id"), new Options())
                        .createWriter(files)) {
            for (int i = from; i <= to; i++) {
                writer.write(i, i - from);
            }
            return GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            new Range(from, to),
                            1,
                            "ivf-flat",
                            Collections.singletonList(
                                    CentroidIndexMeta.scalarIndex(
                                            writer.finish().get(0), 0, router)))
                    .get(0);
        }
    }

    private static VectorSearchBuilder query(FileStoreTable table, String mode) {
        return table.newVectorSearchBuilder()
                .withVectorColumn("v")
                .withVector(new float[] {0, 0})
                .withLimit(10)
                .withOption("vector-index.search-mode", mode)
                .withOption("centroid.nprobe", "1")
                .withOption("ivf.nprobe", "1");
    }

    private static IndexFileMeta coverage(long from, long to, long rows, String router) {
        ResultEntry coverage =
                CentroidIndexMeta.coverage(
                        new ResultEntry("coverage-" + UUID.randomUUID(), rows, null), router);
        return new IndexFileMeta(
                "ivf-flat",
                coverage.filePath(),
                0,
                rows,
                new GlobalIndexMeta(from, to, 1, null, coverage.meta()),
                null);
    }

    private static IndexFileMeta shard(
            FileStoreTable table,
            NativeCentroidVectorGlobalIndexer indexer,
            GlobalIndexFileReadWrite files,
            String router,
            int from,
            int to)
            throws Exception {
        GlobalIndexSingleColumnWriter writer = indexer.createCentroidWriter(files);
        try {
            for (int i = from; i <= to; i++) {
                writer.write(new float[] {i, 0}, i - from);
            }
            return GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            new Range(from, to),
                            1,
                            "ivf-flat",
                            Collections.singletonList(
                                    CentroidIndexMeta.shard(writer.finish().get(0), 0, router)))
                    .get(0);
        } finally {
            ((Closeable) writer).close();
        }
    }

    private static List<IndexFileMeta> commit(
            FileStoreTable table, List<IndexFileMeta> added, List<IndexFileMeta> removed)
            throws Exception {
        List<IndexFileMeta> sourced = new ArrayList<>();
        for (IndexFileMeta file : added) {
            GlobalIndexMeta meta = file.globalIndexMeta();
            sourced.add(
                    new IndexFileMeta(
                            file.indexType(),
                            file.fileName(),
                            file.fileSize(),
                            file.rowCount(),
                            new GlobalIndexMeta(
                                    meta.rowRangeStart(),
                                    meta.rowRangeEnd(),
                                    meta.indexFieldId(),
                                    meta.extraFieldIds(),
                                    meta.indexMeta(),
                                    new DataEvolutionIndexSourceMeta(
                                                    table.snapshotManager().latestSnapshotId(),
                                                    table.schema().id())
                                            .serialize()),
                            file.externalPath()));
        }
        try (TableCommitImpl commit = table.newCommit(UUID.randomUUID().toString())) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    new DataIncrement(
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            sourced,
                                            removed),
                                    CompactIncrement.emptyIncrement())));
        }
        return sourced;
    }
}
