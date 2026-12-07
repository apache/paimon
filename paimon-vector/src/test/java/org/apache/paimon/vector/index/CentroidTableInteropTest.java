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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.RawVectorSearchSplit;
import org.apache.paimon.table.source.VectorRangeRead;
import org.apache.paimon.table.source.VectorScan;
import org.apache.paimon.table.source.VectorSearchBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.CompatibilityTestUtils;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.paimon.predicate.VectorDistanceRange.atLeast;
import static org.apache.paimon.predicate.VectorDistanceRange.atMost;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Opens Rust-written Data Evolution tables and index payloads with batch descriptors. */
class CentroidTableInteropTest {

    @TempDir java.nio.file.Path warehouse;
    private final CountingFileIO fileIO = new CountingFileIO();

    @BeforeEach
    void copyWarehouse() throws IOException {
        CompatibilityTestUtils.unzip("centroid-rust-warehouse.zip", warehouse.toString());
    }

    @Test
    void readsRustManifestAndSingleBitmapAcrossSchemaEvolution() throws Exception {
        Path location = tablePath("centroid_bitmap");
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        List<IndexFileMeta> files = indexFiles(table, "v", "ivf-flat");
        assertThat(files).hasSize(4);

        IndexFileMeta emptyRouter =
                files.stream().filter(CentroidIndexMeta::isEmptyRouter).findFirst().get();
        assertThat(ByteBuffer.wrap(descriptor(emptyRouter)).getInt(10)).isZero();
        assertThat(metric(emptyRouter)).isEqualTo("l2");
        assertThat(fileIO.getFileSize(indexPath(table, emptyRouter))).isZero();
        assertThat(files)
                .filteredOn(file -> CentroidIndexMeta.isRoutingModel(file) && file.fileSize() > 0)
                .singleElement()
                .satisfies(
                        file ->
                                assertThat(ByteBuffer.wrap(descriptor(file)).getInt(10))
                                        .isEqualTo(2));
        assertThat(files)
                .filteredOn(file -> descriptor(file)[9] == 'S')
                .singleElement()
                .satisfies(file -> assertThat(file.rowCount()).isEqualTo(4));
        IndexFileMeta bitmap =
                files.stream().filter(CentroidIndexMeta::isScalarIndex).findFirst().get();
        CentroidIndexFile bitmapFile =
                (CentroidIndexFile)
                        CentroidIndexMeta.file(
                                bitmap, table.store().pathFactory().globalIndexFileFactory());
        assertThat(bitmapFile.fieldId()).isEqualTo(2);
        assertThat(bitmapFile.metadata()).isNotEmpty();
        assertThat(bitmap.globalIndexMeta().extraFieldIds()).containsExactly(2);
        assertThat(DataEvolutionIndexSourceMeta.fromIndexFile(bitmap).sourceSchemaId())
                .isEqualTo(1)
                .isEqualTo(table.schema().id());

        int status = table.rowType().getFieldIndex("status");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        // With one candidate, post-filtering the unfiltered hit cannot pass either predicate.
        assertThat(search(table, "v", null, 1)).containsExactly(0);
        assertThat(search(table, "v", predicates.equal(status, 9), 1)).containsExactly(1);
        assertThat(search(table, "v", predicates.isNull(status), 1)).containsExactly(2);
        assertThat(rangeMatches(table, predicates.equal(status, 9), false))
                .isNotEmpty()
                .contains(1L)
                .doesNotContain(0L, 2L);
        assertThat(rangeMatches(table, predicates.isNull(status), false)).containsExactly(2L);

        new FileSystemSchemaManager(fileIO, location)
                .commitChanges(SchemaChange.updateColumnType("status", DataTypes.BIGINT()));
        FileStoreTable evolved = FileStoreTableFactory.create(fileIO, location);
        assertThat(evolved.schema().id()).isGreaterThan(table.schema().id());
        // A compatible result after removing the old Bitmap proves the reader fell back.
        fileIO.delete(indexPath(table, bitmap), false);
        Predicate filter = new PredicateBuilder(evolved.rowType()).equal(status, 9L);
        assertThat(search(evolved, "v", filter, 8)).containsExactly(1);
        assertThat(rangeMatches(evolved, filter, true)).containsExactly(1L);
    }

    @ParameterizedTest
    @CsvSource({"pq,ivf-pq,l2,0,0", "cos,ivf-flat,cosine,2,0", "ip,ivf-flat,inner_product,1,1"})
    void readsRustRouterMetricsAndIvfPqGeometry(
            String column, String type, String distance, int metricCode, long expected)
            throws IOException {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        List<IndexFileMeta> files = indexFiles(table, column, type);
        IndexFileMeta router =
                files.stream().filter(CentroidIndexMeta::isRoutingModel).findFirst().get();
        assertThat(metric(router)).isEqualTo(distance);
        byte[] nativeRouter = payload(table, router);
        assertThat(new String(nativeRouter, 0, 8, StandardCharsets.US_ASCII)).isEqualTo("PVROUT01");
        assertThat(ByteBuffer.wrap(nativeRouter).order(ByteOrder.LITTLE_ENDIAN).getInt(16))
                .isEqualTo(metricCode);
        List<IndexFileMeta> populated =
                files.stream()
                        .filter(file -> descriptor(file)[9] == 'S' && file.rowCount() > 0)
                        .collect(Collectors.toList());
        assertThat(populated)
                .isNotEmpty()
                .allSatisfy(
                        shard -> {
                            if ("ivf-pq".equals(type)) {
                                assertThat(descriptor(shard)).hasSize(34);
                                assertThat(ByteBuffer.wrap(descriptor(shard)).getInt(30))
                                        .isEqualTo(64);
                            } else {
                                assertThat(descriptor(shard)).hasSize(30);
                            }
                        });
        assertThat(search(table, column, null, 8)).containsExactly(expected);
    }

    @Test
    void cosineRangePrescalesExtremeQueriesBeforeRouting() throws IOException {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        IndexFileMeta router =
                indexFiles(table, "cos", "ivf-flat").stream()
                        .filter(CentroidIndexMeta::isRoutingModel)
                        .findFirst()
                        .get();
        assertThat(ByteBuffer.wrap(descriptor(router)).getInt(10)).isGreaterThan(1);
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn("cos")
                        .withOption("centroid.nprobe", "1")
                        .newBatchVectorRangeRead(atMost(0.1));
        Map<Integer, List<Long>> hits = new HashMap<>();
        for (VectorRangeRead.Task task : read.plan()) {
            read.searchBatch(
                    task,
                    new float[][] {{1, 0}, {1e-25F, 0}, {1e20F, 0}},
                    (query, ids, scores) -> {
                        List<Long> rows = hits.computeIfAbsent(query, ignored -> new ArrayList<>());
                        for (long id : ids) {
                            rows.add(id);
                        }
                    });
        }
        assertThat(hits).containsOnlyKeys(0, 1, 2);
        assertThat(hits.get(0)).contains(0L);
        assertThat(hits.get(1)).containsExactlyInAnyOrderElementsOf(hits.get(0));
        assertThat(hits.get(2)).containsExactlyInAnyOrderElementsOf(hits.get(0));
    }

    @Test
    void plansLegacyNativeRangesWithoutOpeningTheIndex() throws Exception {
        Path location = tablePath("legacy");
        Schema schema =
                Schema.newBuilder()
                        .column("vec", DataTypes.ARRAY(DataTypes.FLOAT()))
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option("ivf-flat.metric", "l2")
                        .build();
        FileStoreTable table =
                FileStoreTableFactory.create(
                        fileIO,
                        location,
                        new FileSystemSchemaManager(fileIO, location).createTable(schema));
        float[] stored = {2, 0};
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(new GenericArray(stored)));
            write.write(GenericRow.of(new GenericArray(stored)));
            commit.commit(write.prepareCommit());
        }
        IndexFileMeta legacy = commitLegacyIndex(table, stored, 0, "cosine");
        assertThat(VectorIndexMeta.read(descriptor(legacy)).metric()).isNull();
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn("vec")
                        .newBatchVectorRangeRead(atMost(0.1));
        fileIO.forbiddenOpen = legacy.fileName();
        List<VectorRangeRead.Task> tasks = read.plan();
        assertThat(tasks).hasSize(2);
        fileIO.forbiddenOpen = null;
        List<Long> hits = new ArrayList<>();
        // An independently scheduled raw task can run before the reference index task.
        Collections.reverse(tasks);
        for (VectorRangeRead.Task task : tasks) {
            read.searchBatch(
                    InstantiationUtil.clone(task),
                    new float[][] {{1, 0}},
                    (query, ids, scores) -> {
                        for (long id : ids) {
                            hits.add(id);
                        }
                    });
        }
        assertThat(hits).containsExactlyInAnyOrder(0L, 1L);

        commitLegacyIndex(table, stored, 1, "l2");
        List<VectorRangeRead.Task> mixed = read.plan();
        assertThat(mixed).hasSize(2);
        assertThatThrownBy(
                        () ->
                                read.searchBatch(
                                        mixed.get(1),
                                        new float[][] {{1, 0}},
                                        (query, ids, scores) -> {
                                            throw new AssertionError("Mixed metrics emitted hits.");
                                        }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("conflicting index metrics");
    }

    @Test
    void alignsNonFiniteDistanceOverflowBetweenRawAndIndexedRangeReads() throws Exception {
        for (String metric : Arrays.asList("l2", "inner_product")) {
            Path location = tablePath("overflow_" + metric);
            Schema schema =
                    Schema.newBuilder()
                            .column("vec", DataTypes.ARRAY(DataTypes.FLOAT()))
                            .option(CoreOptions.BUCKET.key(), "-1")
                            .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                            .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                            .option("ivf-flat.metric", metric)
                            .build();
            FileStoreTable table =
                    FileStoreTableFactory.create(
                            fileIO,
                            location,
                            new FileSystemSchemaManager(fileIO, location).createTable(schema));
            float[] row0 = "l2".equals(metric) ? new float[] {0, 0} : new float[] {1e20F, 0};
            float[] row1 = "l2".equals(metric) ? new float[] {1, 0} : new float[] {-1e20F, 0};
            BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                write.write(GenericRow.of(new GenericArray(row0)));
                write.write(GenericRow.of(new GenericArray(row1)));
                commit.commit(write.prepareCommit());
            }

            // Before indexing: raw scan must apply the same overflow policy as after indexing.
            assertRangeOverflowPolicy(table, metric);

            // Index both rows in one unquantized IVF-flat list and verify identical behavior.
            DataField field = table.rowType().getField("vec");
            Options options = new Options();
            options.setInteger("ivf-flat.dimension", 2);
            options.setInteger("ivf-flat.nlist", 1);
            options.setString("ivf-flat.metric", metric);
            List<ResultEntry> entries;
            try (NativeVectorGlobalIndexWriter writer =
                    new NativeVectorGlobalIndexWriter(
                            GlobalIndexBuilderUtils.createGlobalIndexFileReadWrite(table),
                            field.type(),
                            NativeVectorGlobalIndexerFactory.nativeOptions(
                                    field.type(), options, "ivf-flat", field.name()),
                            "ivf-flat")) {
                writer.write(row0, 0);
                writer.write(row1, 1);
                entries = writer.finish();
            }
            List<IndexFileMeta> files =
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            fileIO,
                            table.coreOptions(),
                            new Range(0, 1),
                            field.id(),
                            "ivf-flat",
                            entries);
            try (TableCommitImpl commit = table.newCommit("overflow-index-" + metric)) {
                commit.commit(
                        Collections.singletonList(
                                new CommitMessageImpl(
                                        BinaryRow.EMPTY_ROW,
                                        0,
                                        null,
                                        DataIncrement.indexIncrement(files),
                                        CompactIncrement.emptyIncrement())));
            }

            assertRangeOverflowPolicy(table, metric);
        }
    }

    private static void assertRangeOverflowPolicy(FileStoreTable table, String metric)
            throws IOException {
        float[][] extreme = {{1e20F, 0}};
        VectorRangeRead unboundedAbove =
                table.newVectorSearchBuilder()
                        .withVectorColumn("vec")
                        .newBatchVectorRangeRead(atLeast(0));
        List<VectorRangeRead.Task> unboundedTasks = unboundedAbove.plan();
        assertThat(unboundedTasks).hasSize(1);
        assertThatThrownBy(
                        () ->
                                unboundedAbove.searchBatch(
                                        unboundedTasks.get(0),
                                        extreme,
                                        (q, ids, scores) -> {
                                            throw new AssertionError("Overflow emitted hits.");
                                        }))
                .isInstanceOf(IOException.class)
                .hasMessageFindingMatch("(?i)non-finite");

        VectorRangeRead finiteUpper =
                table.newVectorSearchBuilder()
                        .withVectorColumn("vec")
                        .newBatchVectorRangeRead(atMost(10.0));
        List<VectorRangeRead.Task> finiteTasks = finiteUpper.plan();
        assertThat(finiteTasks).hasSize(1);
        if ("l2".equals(metric)) {
            List<Long> matched = new ArrayList<>();
            finiteUpper.searchBatch(
                    finiteTasks.get(0),
                    extreme,
                    (q, ids, scores) -> {
                        for (long id : ids) {
                            matched.add(id);
                        }
                    });
            assertThat(matched).isEmpty();
        } else {
            assertThatThrownBy(
                            () ->
                                    finiteUpper.searchBatch(
                                            finiteTasks.get(0),
                                            extreme,
                                            (q, ids, scores) -> {
                                                throw new AssertionError("Overflow emitted hits.");
                                            }))
                    .isInstanceOf(IOException.class)
                    .hasMessageFindingMatch("(?i)non-finite");
        }
    }

    private IndexFileMeta commitLegacyIndex(
            FileStoreTable table, float[] stored, long rowId, String metric) throws Exception {
        DataField field = table.rowType().getField("vec");
        Options options = new Options();
        options.setInteger("ivf-flat.dimension", stored.length);
        options.setInteger("ivf-flat.nlist", 1);
        options.setString("ivf-flat.metric", metric);
        List<ResultEntry> entries;
        try (NativeVectorGlobalIndexWriter writer =
                new NativeVectorGlobalIndexWriter(
                        GlobalIndexBuilderUtils.createGlobalIndexFileReadWrite(table),
                        field.type(),
                        NativeVectorGlobalIndexerFactory.nativeOptions(
                                field.type(), options, "ivf-flat", field.name()),
                        "ivf-flat")) {
            writer.write(stored, 0);
            entries = writer.finish();
        }
        List<IndexFileMeta> files =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        fileIO,
                        table.coreOptions(),
                        new Range(rowId, rowId),
                        field.id(),
                        "ivf-flat",
                        entries);
        assertThat(files).hasSize(1);
        try (TableCommitImpl commit = table.newCommit("legacy-native-vector-" + rowId)) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.indexIncrement(files),
                                    CompactIncrement.emptyIncrement())));
        }
        return files.get(0);
    }

    private Path tablePath(String table) {
        return new Path(warehouse.resolve("test.db").resolve(table).toUri());
    }

    @Test
    void rejectsCommitsThatOnlyDeleteCentroidShards() throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        List<IndexFileMeta> shards =
                indexFiles(table, "cos", "ivf-flat").stream()
                        .filter(file -> !CentroidIndexMeta.isRoutingModel(file))
                        .collect(Collectors.toList());
        assertThat(shards).isNotEmpty();
        CommitMessageImpl delete =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.deleteIndexIncrement(
                                Collections.singletonList(shards.get(0))),
                        CompactIncrement.emptyIncrement());
        try (TableCommitImpl commit = table.newCommit("delete-centroid-shards")) {
            assertThatThrownBy(() -> commit.commit(Collections.singletonList(delete)))
                    .hasStackTraceContaining("Cannot partially delete a centroid index generation");
        }
        assertThat(search(table, "cos", null, 1)).containsExactly(0);
    }

    private static List<IndexFileMeta> indexFiles(
            FileStoreTable table, String column, String type) {
        int id = table.rowType().getField(column).id();
        return table.store().newIndexFileHandler()
                .scan(table.snapshotManager().latestSnapshot(), type).stream()
                .map(IndexManifestEntry::indexFile)
                .filter(file -> file.globalIndexMeta().indexFieldId() == id)
                .collect(Collectors.toList());
    }

    private static byte[] descriptor(IndexFileMeta file) {
        return file.globalIndexMeta().indexMeta();
    }

    private static String metric(IndexFileMeta router) {
        byte[] bytes = descriptor(router);
        return new String(bytes, 30, bytes.length - 30, StandardCharsets.UTF_8);
    }

    private static Path indexPath(FileStoreTable table, IndexFileMeta file) {
        return table.store().pathFactory().globalIndexFileFactory().toPath(file);
    }

    private byte[] payload(FileStoreTable table, IndexFileMeta file) throws IOException {
        byte[] bytes = new byte[Math.toIntExact(file.fileSize())];
        try (DataInputStream input =
                new DataInputStream(fileIO.newInputStream(indexPath(table, file)))) {
            input.readFully(bytes);
        }
        return bytes;
    }

    private List<Long> rangeMatches(FileStoreTable table, Predicate filter, boolean readsData)
            throws IOException {
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn("v")
                        .withFilter(filter)
                        .newBatchVectorRangeRead(atMost(Float.MAX_VALUE));
        List<Long> first = new ArrayList<>();
        List<Long> second = new ArrayList<>();
        int initialOpens = fileIO.dataFileOpens.get();
        for (VectorRangeRead.Task task : read.plan()) {
            for (List<Long> results : Arrays.asList(first, second)) {
                int opensBeforeSearch = fileIO.dataFileOpens.get();
                read.searchBatch(
                        task,
                        new float[][] {{1, 0}},
                        (query, ids, scores) -> {
                            for (long id : ids) {
                                results.add(id);
                            }
                        });
                if (results == second || !readsData) {
                    assertThat(fileIO.dataFileOpens.get()).isEqualTo(opensBeforeSearch);
                }
            }
        }
        if (readsData) {
            assertThat(fileIO.dataFileOpens.get()).isGreaterThan(initialOpens);
        }
        assertThat(first).containsExactlyInAnyOrderElementsOf(second).doesNotHaveDuplicates();
        return first;
    }

    private static long[] search(
            FileStoreTable table, String column, Predicate filter, int candidatesFactor) {
        VectorSearchBuilder query =
                table.newVectorSearchBuilder()
                        .withVectorColumn(column)
                        .withVector(new float[] {1, 0})
                        .withLimit(1)
                        .withOption("centroid.nprobe", "2")
                        .withOption("ivf.nprobe", "64")
                        .withOption(
                                "vector-index.post-filter.candidates-factor",
                                String.valueOf(candidatesFactor));
        if (filter != null) {
            query.withFilter(filter);
        }
        VectorScan.Plan plan = query.newVectorScan().scan();
        assertThat(plan.splits()).noneMatch(RawVectorSearchSplit.class::isInstance);
        return query.newVectorRead().read(plan).results().toArray(1);
    }

    private static final class CountingFileIO extends LocalFileIO {
        private final AtomicInteger dataFileOpens = new AtomicInteger();
        private String forbiddenOpen;

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (path.getName().equals(forbiddenOpen)) {
                throw new AssertionError("Planning opened " + path);
            }
            if (path.getName().endsWith(".parquet")) {
                dataFileOpens.incrementAndGet();
            }
            return super.newInputStream(path);
        }
    }
}
