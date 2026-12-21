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

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.SeekableInputStreamWrapper;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.CentroidShardFilterReader;
import org.apache.paimon.globalindex.CentroidVectorGlobalIndexer.TrainingBatch;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorGlobalModelTrainer;
import org.apache.paimon.globalindex.VectorTrainingModel;
import org.apache.paimon.globalindex.bitmap.CentroidBitmapIndex;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.vector.CentroidRouter;
import org.apache.paimon.index.vector.VectorIndexReader;
import org.apache.paimon.index.vector.VectorIndexTrainer;
import org.apache.paimon.index.vector.VectorIndexTraining;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.BatchVectorSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CompatibilityTestUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.SemaphoredDelegatingExecutor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.predicate.VectorDistanceRange.atMost;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real native routing, file pruning, absolute row-ID filters and batch dispatch. */
class CentroidVectorGlobalIndexTest {
    @TempDir java.nio.file.Path temp;
    private static final long BASE = 1L << 35;

    @Test
    void testBoundedTopKAcrossShards() throws Exception {
        int limit = 7;
        NativeCentroidRoutedIndexReader.ShardTopK matches =
                new NativeCentroidRoutedIndexReader.ShardTopK(limit);
        assertThat(matches.finish()).isEmpty();

        List<ScoredGlobalIndexResult> shards = new ArrayList<>();
        List<CompletableFuture<Void>> merges = new ArrayList<>();
        ExecutorService workers = Executors.newFixedThreadPool(4);
        try {
            for (int shard = 31; shard >= 0; shard--) {
                RoaringNavigableMap64 rows = new RoaringNavigableMap64();
                long first = BASE + shard * 16L;
                rows.addRange(new Range(first, first + 15));
                // Every shard contributes ties at the cutoff, regardless of completion order.
                ScoredGlobalIndexResult result =
                        ScoredGlobalIndexResult.create(rows, row -> row % 5);
                shards.add(result);
                merges.add(CompletableFuture.runAsync(() -> matches.add(result, 0), workers));
            }
            CompletableFuture.allOf(merges.toArray(new CompletableFuture[0]))
                    .get(30, TimeUnit.SECONDS);
            assertThat(matches.size()).isEqualTo(limit);
            assertSameScores(
                    ScoredGlobalIndexResult.merge(shards).topK(limit),
                    matches.finish().get(),
                    limit);
            assertThat(matches.size()).isZero();
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void distributedSampleBudgetUsesCorpusSizeAndConfiguredRatio() {
        Map<String, String> options = new HashMap<>();
        options.put("index.type", "ivf_flat");
        options.put("metric", "l2");
        options.put("dimension", "2");
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), options, "ivf-flat", 0.25);
        assertThat(indexer.planGlobalTrainingSample(5)).containsExactly(0L, 2L);
        assertThat(indexer.planGlobalTrainingSample(1000000)).hasSize(65536);
        assertThatThrownBy(() -> indexer.planGlobalTrainingSample(0))
                .hasMessageContaining("without non-null vectors");
        // Explicit expected size still controls automatic nlist on a sampled build.
        options.put("expected-vector-count", "16000000");
        assertThat(indexer.planGlobalTrainingSample(2000000)).hasSize(4096 * 64);
        options.put("centroid.nlist", "2048");
        assertThat(indexer.planGlobalTrainingSample(1000000)).hasSize(2048 * 64);
    }

    @Test
    void diskAnnLocalSettingsDoNotChangeTheOuterSampleOrCenters() throws Exception {
        Map<String, String> coarse = new HashMap<>();
        coarse.put("index.type", "ivf_flat");
        coarse.put("dimension", "128");
        coarse.put("metric", "l2");
        coarse.put("nlist", "auto");
        coarse.put("expected-vector-count", "4000000");
        long[] expected;
        try (VectorIndexTrainer trainer = VectorIndexTrainer.create(coarse)) {
            expected = trainer.planTrainingSample(4000000);
        }
        assertThat(expected).hasSize(131072);
        float[] vectors = new float[256 * 128];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = (i * 19) % 401;
        }
        Map<String, String> disk = new HashMap<>(coarse);
        disk.put("index.type", "diskann");
        disk.put("nlist", "auto");
        try (VectorIndexTraining training = VectorIndexTrainer.train(coarse, vectors, 256);
                CentroidRouter reference = CentroidRouter.fromTraining(training)) {
            for (int seed : new int[] {42, 93}) {
                disk.put("diskann.seed", Integer.toString(seed));
                disk.put("diskann.memory-budget-bytes", seed == 42 ? "8388608" : "4194304");
                NativeCentroidVectorGlobalIndexer indexer =
                        new NativeCentroidVectorGlobalIndexer(
                                new ArrayType(new FloatType()), disk, "diskann", 1.0);
                assertThat(indexer.planGlobalTrainingSample(4000000)).isEqualTo(expected);
                try (VectorTrainingModel model =
                        indexer.trainGlobalModel(
                                4000000,
                                Collections.singletonList(new TrainingBatch(vectors, 256))
                                        .iterator())) {
                    assertThat(model.serialize()).isEqualTo(reference.serialize());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ivf-flat", "ivf-pq", "ivf-sq", "ivf-rq", "diskann"})
    void plannedRowsReproduceStreamingModel(String type) throws Exception {
        int rows = 142003;
        Map<String, String> options = new HashMap<>();
        options.put("index.type", type.replace('-', '_'));
        options.put("dimension", "2");
        options.put("centroid.nlist", "4");
        options.put("metric", "l2");
        if (type.equals("diskann") || type.equals("ivf-pq")) {
            options.put("pq.m", "1");
        }
        if (type.equals("diskann")) {
            options.put("diskann.seed", "93");
        }
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), options, type, 0.5);
        long[] positions = indexer.planGlobalTrainingSample(rows);
        assertThat(positions.length).isLessThan((rows + 1) / 2);
        float[] selected = new float[2 * positions.length];
        for (int i = 0; i < positions.length; i++) {
            System.arraycopy(testVector((int) positions[i]), 0, selected, 2 * i, 2);
        }
        try (VectorGlobalModelTrainer streaming = indexer.createGlobalModelTrainer()) {
            for (int i = 0; i < rows; i++) {
                streaming.write(testVector(i), BASE + i);
            }
            try (VectorTrainingModel expected = streaming.finishTraining();
                    VectorTrainingModel actual =
                            indexer.trainGlobalModel(
                                    rows,
                                    Collections.singletonList(
                                                    new TrainingBatch(selected, positions.length))
                                            .iterator())) {
                assertThat(actual.serialize()).isEqualTo(expected.serialize());
                try (CentroidRouter routing = CentroidRouter.deserialize(actual.serialize())) {
                    assertThat(routing.nlist()).isEqualTo(4);
                }
            }
        }
    }

    private static float[] testVector(int i) {
        return new float[] {(i * 47) % 4001, (i * 31) % 1471};
    }

    @Test
    void distributedBatchesTrainOnceUsingTheFullCorpusShape() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("index.type", "ivf_flat");
        options.put("metric", "l2");
        options.put("dimension", "2");
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), options, "ivf-flat", 0.0625);
        float[] samples = new float[128];
        for (int i = 0; i < samples.length; i++) {
            samples[i] = (i * 19) % 73;
        }
        Map<String, String> reference = new HashMap<>(options);
        reference.put("expected-vector-count", "1024");
        List<TrainingBatch> batches =
                Arrays.asList(
                        new TrainingBatch(Arrays.copyOfRange(samples, 0, 50), 25),
                        new TrainingBatch(Arrays.copyOfRange(samples, 50, samples.length), 39));
        try (VectorTrainingModel actual = indexer.trainGlobalModel(1024, batches.iterator());
                VectorIndexTraining coarse = VectorIndexTrainer.train(reference, samples, 64);
                CentroidRouter expected = CentroidRouter.fromTraining(coarse)) {
            assertThat(actual.nlist()).isEqualTo(16);
            assertThat(actual.serialize()).isEqualTo(expected.serialize());
        }
    }

    @Test
    void testRangeFallbackRequiresNoPublishedHits() throws IOException {
        AtomicInteger chunks = new AtomicInteger();
        BatchVectorRangeSearch.Consumer count = (query, ids, scores) -> chunks.incrementAndGet();
        NativeCentroidRoutedIndexReader.RangeDelivery noHits =
                new NativeCentroidRoutedIndexReader.RangeDelivery(count);
        assertThat(noHits.unsupportedShard()).isFalse();
        assertThat(chunks.get()).isZero();

        NativeCentroidRoutedIndexReader.RangeDelivery published =
                new NativeCentroidRoutedIndexReader.RangeDelivery(count);
        published.accept(0, new long[] {1}, new float[] {1F});
        assertThatThrownBy(published::unsupportedShard)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("after results were emitted");
        assertThat(chunks.get()).isOne();
    }

    @Test
    void reusesTheRowIdFilterAcrossCentroidsInTheSameBatch() throws Exception {
        FileIO io = new LocalFileIO();
        Path directory = new Path(temp.toString());
        GlobalIndexFileWriter files = fileWriter(io, directory);
        Map<String, String> options = new HashMap<>();
        options.put("dimension", "2");
        options.put("index.type", "ivf_flat");
        options.put("metric", "l2");
        options.put("centroid.nlist", "2");
        options.put("nlist", "1");
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), options, "ivf-flat", 1);
        List<GlobalIndexIOMeta> metas = new ArrayList<>();
        float[][] vectors = {{0, 0}, {100, 0}};
        try (VectorTrainingModel model =
                indexer.trainGlobalModel(
                        2,
                        Collections.singletonList(new TrainingBatch(new float[] {0, 0, 100, 0}, 2))
                                .iterator())) {
            ResultEntry routing =
                    indexer.writeRoutingModel(
                            files, files.newFilePath("router"), model.serialize());
            metas.add(toIOMeta(io, directory, CentroidIndexMeta.router(routing, model.nlist())));
            assertThat(model.assignCentroid(vectors[0]))
                    .isNotEqualTo(model.assignCentroid(vectors[1]));
            for (int i = 0; i < vectors.length; i++) {
                GlobalIndexSingleColumnWriter writer = indexer.createCentroidWriter(files);
                try (Closeable ignored = (Closeable) writer) {
                    writer.write(vectors[i], i);
                    ResultEntry shard =
                            CentroidIndexMeta.shard(
                                    writer.finish().get(0),
                                    model.assignCentroid(vectors[i]),
                                    BASE,
                                    2);
                    metas.add(toIOMeta(io, directory, shard));
                }
            }
        }

        AtomicInteger clips = new AtomicInteger();
        AtomicInteger serializations = new AtomicInteger();
        RoaringNavigableMap64 include = countFilterWork(clips, serializations);
        include.addRange(new Range(BASE, BASE + 1));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader reader =
                indexer.createReader(
                        file -> io.newInputStream(file.filePath()),
                        metas,
                        BASE + 2,
                        null,
                        executor)) {
            BatchVectorSearch query =
                    new BatchVectorSearch(
                                    vectors,
                                    1,
                                    "v",
                                    Collections.singletonMap("centroid.nprobe", "2"))
                            .withIncludeRowIds(include);
            List<Optional<ScoredGlobalIndexResult>> found =
                    reader.visitBatchVectorSearch(query).get(30, TimeUnit.SECONDS);
            assertThat(found.get(0).get().results()).containsExactly(BASE);
            assertThat(found.get(1).get().results()).containsExactly(BASE + 1);
            assertThat(clips.get()).isEqualTo(1);
            assertThat(serializations.get()).isEqualTo(1);

            clips.set(0);
            serializations.set(0);
            List<RoaringNavigableMap64> rangeHits =
                    Arrays.asList(new RoaringNavigableMap64(), new RoaringNavigableMap64());
            assertThat(
                            reader.visitBatchVectorRangeSearch(
                                    new BatchVectorRangeSearch(
                                            vectors,
                                            atMost(1.0),
                                            Collections.singletonMap("centroid.nprobe", "2"),
                                            include),
                                    (queryIndex, ids, scores) -> {
                                        for (long id : ids) {
                                            rangeHits.get(queryIndex).add(id);
                                        }
                                    }))
                    .isTrue();
            assertThat(rangeHits.get(0)).containsExactly(BASE);
            assertThat(rangeHits.get(1)).containsExactly(BASE + 1);
            assertThat(clips.get()).isEqualTo(1);
            assertThat(serializations.get()).isEqualTo(1);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void routedBatchSkipsFilesOutsideItsLiveRowsBeforeOpening() throws Exception {
        AtomicInteger clips = new AtomicInteger();
        AtomicInteger serializations = new AtomicInteger();
        AtomicInteger fileFilters = new AtomicInteger();
        RoaringNavigableMap64 include = countFilterWork(clips, serializations);
        include.add(BASE);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (NativeCentroidRoutedIndexReader index =
                        new NativeCentroidRoutedIndexReader(
                                file -> {
                                    throw new AssertionError("Unexpected open: " + file.filePath());
                                },
                                Arrays.asList(
                                        routedBatchRouter(),
                                        new CentroidIndexFile(
                                                new Path("filtered"),
                                                1,
                                                1,
                                                null,
                                                false,
                                                false,
                                                0,
                                                BASE,
                                                1),
                                        new CentroidIndexFile(
                                                new Path("excluded"),
                                                1,
                                                1,
                                                null,
                                                false,
                                                false,
                                                0,
                                                BASE + 1,
                                                1)),
                                new ArrayType(new FloatType()),
                                executor,
                                "ivf-rq");
                GlobalIndexReader shard = index.openCentroidShard(0)) {
            index.withShardFileFilter(
                    file -> {
                        fileFilters.incrementAndGet();
                        return new RoaringNavigableMap64();
                    });
            for (int i = 0; i < 2; i++) {
                assertThat(routedBatch(shard, include, 1))
                        .containsExactly(Optional.empty(), Optional.empty());
            }
            assertThat(clips.get()).isEqualTo(2);
            assertThat(serializations.get()).isZero();
            assertThat(fileFilters.get()).isOne();
            assertThat(routedBatch(shard, include, 2))
                    .containsExactly(Optional.empty(), Optional.empty());
            assertThat(fileFilters.get()).isEqualTo(2);
            index.withShardFileFilter(
                    file -> {
                        fileFilters.incrementAndGet();
                        return new RoaringNavigableMap64();
                    });
            assertThat(routedBatch(shard, include, 2))
                    .containsExactly(Optional.empty(), Optional.empty());
            assertThat(fileFilters.get()).isEqualTo(3);
            assertThat(routedBatch(shard, new RoaringNavigableMap64(), 2))
                    .containsExactly(Optional.empty(), Optional.empty());
            assertThat(fileFilters.get()).isEqualTo(3);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void closingRoutedShardWaitsForParallelReadsAfterBatchCancellation() throws Exception {
        CountDownLatch reading = new CountDownLatch(2);
        CountDownLatch unblock = new CountDownLatch(1);
        CentroidIndexFile first =
                new CentroidIndexFile(new Path("first"), 1, 1, null, false, false, 0, 0, 1);
        CentroidIndexFile second =
                new CentroidIndexFile(new Path("second"), 1, 1, null, false, false, 0, 1, 1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        ExecutorService closer = Executors.newSingleThreadExecutor();
        try (NativeCentroidRoutedIndexReader index =
                        new NativeCentroidRoutedIndexReader(
                                file -> {
                                    reading.countDown();
                                    try {
                                        if (!unblock.await(30, TimeUnit.SECONDS)) {
                                            throw new AssertionError("Close did not start.");
                                        }
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        throw new InterruptedIOException();
                                    }
                                    throw new IOException("Test read failed: " + file.filePath());
                                },
                                Arrays.asList(routedBatchRouter(), first, second),
                                new ArrayType(new FloatType()),
                                executor,
                                "ivf-rq");
                GlobalIndexReader shard = index.openCentroidShard(0)) {
            BatchVectorSearch query =
                    new BatchVectorSearch(
                            new float[][] {{0, 0}},
                            1,
                            "v",
                            Collections.singletonMap("centroid.nprobe", "1"));
            CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> batch =
                    shard.visitBatchVectorSearch(query);
            try {
                assertThat(reading.await(30, TimeUnit.SECONDS)).isTrue();
                assertThat(batch.cancel(true)).isTrue();
                CountDownLatch closeStarted = new CountDownLatch(1);
                Future<?> closing =
                        closer.submit(
                                () -> {
                                    closeStarted.countDown();
                                    shard.close();
                                    return null;
                                });
                assertThat(closeStarted.await(30, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> closing.get(100, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                unblock.countDown();
                closing.get(30, TimeUnit.SECONDS);
                assertThatThrownBy(() -> shard.visitBatchVectorSearch(query))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("closed");
            } finally {
                unblock.countDown();
            }
        } finally {
            executor.shutdownNow();
            closer.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({"1, 1", "2, 2", "5, 5", "17, 18"})
    void routedBatchReusesPhysicalShardsAndLiveRowFilters(int fileCount, int expectedFilters)
            throws Exception {
        FileIO io = new LocalFileIO();
        Path directory = new Path(temp.toString());
        GlobalIndexFileWriter files = fileWriter(io, directory);
        Map<String, String> options = new HashMap<>();
        options.put("dimension", "2");
        options.put("index.type", "ivf_flat");
        options.put("metric", "l2");
        options.put("nlist", "1");
        ArrayType fieldType = new ArrayType(new FloatType());
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(fieldType, options, "ivf-flat", 1);
        List<GlobalIndexIOMeta> metas = new ArrayList<>();
        metas.add(routedBatchRouter());
        AtomicInteger clips = new AtomicInteger();
        AtomicInteger serializations = new AtomicInteger();
        RoaringNavigableMap64 liveRows = countFilterWork(clips, serializations);
        for (int i = 0; i < fileCount; i++) {
            long offset = BASE + 3L * i;
            GlobalIndexSingleColumnWriter writer = indexer.createCentroidWriter(files);
            try (Closeable ignored = (Closeable) writer) {
                writer.write(new float[] {i * 20 + 1, 0}, 0);
                writer.write(new float[] {i * 20 + 2, 0}, 1);
                writer.write(new float[] {i * 20, 0}, 2);
                metas.add(
                        toIOMeta(
                                io,
                                directory,
                                CentroidIndexMeta.shard(writer.finish().get(0), 0, offset, 3)));
            }
            liveRows.addRange(new Range(offset, offset + 1));
        }
        Map<Path, Integer> opened = new ConcurrentHashMap<>();
        Map<Path, Integer> closed = new ConcurrentHashMap<>();
        GlobalIndexFileReader input =
                meta -> {
                    Path path = meta.filePath();
                    opened.merge(path, 1, Integer::sum);
                    return new SeekableInputStreamWrapper(io.newInputStream(path)) {
                        @Override
                        public void close() throws IOException {
                            super.close();
                            closed.merge(path, 1, Integer::sum);
                        }
                    };
                };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (NativeCentroidRoutedIndexReader index =
                new NativeCentroidRoutedIndexReader(
                        input, metas, fieldType, executor, "ivf-flat")) {
            try (GlobalIndexReader shard = index.openCentroidShard(0)) {
                for (int batch = 0; batch < 2; batch++) {
                    assertThat(routedBatch(shard, liveRows, 1))
                            .allSatisfy(
                                    hit -> assertThat(hit.get().results()).containsExactly(BASE));
                }
                // Only files beyond the 16 cached filters need a second clip and serialization.
                assertThat(clips.get()).isEqualTo(expectedFilters);
                assertThat(serializations.get()).isEqualTo(expectedFilters);
                assertThat(opened).hasSize(fileCount);
                for (int i = 1; i <= fileCount; i++) {
                    Path path = metas.get(i).filePath();
                    assertThat(opened.get(path)).isEqualTo(i <= 4 ? 1 : 2);
                    assertThat(closed.getOrDefault(path, 0)).isEqualTo(i <= 4 ? 0 : 2);
                }

                assertThat(routedBatch(shard, liveRows, 2))
                        .allSatisfy(
                                hit ->
                                        assertThat(hit.get().results())
                                                .containsExactly(BASE, BASE + 1));
                RoaringNavigableMap64 otherRows = new RoaringNavigableMap64();
                long otherRow = BASE + 3L * (fileCount - 1) + 2;
                otherRows.add(otherRow);
                assertThat(routedBatch(shard, otherRows, 2))
                        .allSatisfy(
                                hit -> assertThat(hit.get().results()).containsExactly(otherRow));
                assertThat(routedBatch(shard, new RoaringNavigableMap64(), 2))
                        .containsExactly(Optional.empty(), Optional.empty());
                if (fileCount == 1) {
                    assertSingleFileSearches(shard);
                    assertThat(opened.get(metas.get(1).filePath())).isOne();
                }
            }
            assertThat(closed).isEqualTo(opened);
        } finally {
            executor.shutdownNow();
        }
    }

    private static void assertSingleFileSearches(GlobalIndexReader shard) throws Exception {
        float[] query = {0, 0};
        assertThat(shard.visitVectorSearch(new VectorSearch(query, 1, "v")).get().get().results())
                .containsExactly(BASE + 2);
        RoaringNavigableMap64 hits = new RoaringNavigableMap64();
        assertThat(
                        shard.visitBatchVectorRangeSearch(
                                new BatchVectorRangeSearch(
                                        new float[][] {query},
                                        atMost(0.5),
                                        Collections.emptyMap(),
                                        null),
                                (index, ids, scores) -> {
                                    for (long id : ids) {
                                        hits.add(id);
                                    }
                                }))
                .isTrue();
        assertThat(hits).containsExactly(BASE + 2);
    }

    private static CentroidIndexFile routedBatchRouter() {
        return new CentroidIndexFile(
                new Path("router"),
                1,
                0,
                "l2".getBytes(StandardCharsets.UTF_8),
                true,
                false,
                1,
                0,
                0);
    }

    private static List<Optional<ScoredGlobalIndexResult>> routedBatch(
            GlobalIndexReader shard, RoaringNavigableMap64 liveRows, int limit) throws Exception {
        return shard.visitBatchVectorSearch(
                        new BatchVectorSearch(
                                        new float[][] {{0, 0}, {1, 0}},
                                        limit,
                                        "v",
                                        Collections.singletonMap("centroid.nprobe", "1"))
                                .withIncludeRowIds(liveRows))
                .get(30, TimeUnit.SECONDS);
    }

    @Test
    void rangeSearchMergesAppendedCentroidShardBatches() throws Exception {
        FileIO io = new LocalFileIO();
        Path directory = new Path(temp.toString());
        GlobalIndexFileWriter files = fileWriter(io, directory);
        Map<String, String> options = new HashMap<>();
        options.put("dimension", "2");
        options.put("index.type", "ivf_flat");
        options.put("metric", "l2");
        options.put("centroid.nlist", "2");
        options.put("nlist", "1");
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), options, "ivf-flat", 1);
        List<GlobalIndexIOMeta> metas = new ArrayList<>();
        float[][] centers = {{0, 0}, {100, 0}};
        GlobalIndexIOMeta secondBatchNearShard;
        try (VectorTrainingModel model =
                indexer.trainGlobalModel(
                        2,
                        Collections.singletonList(new TrainingBatch(new float[] {0, 0, 100, 0}, 2))
                                .iterator())) {
            ResultEntry routing =
                    indexer.writeRoutingModel(
                            files, files.newFilePath("router"), model.serialize());
            metas.add(toIOMeta(io, directory, CentroidIndexMeta.router(routing, model.nlist())));
            int nearCentroid = model.assignCentroid(centers[0]);
            int farCentroid = model.assignCentroid(centers[1]);
            assertThat(nearCentroid).isNotEqualTo(farCentroid);

            // Batch 1 at offset 0 (size 2): local row 0 -> near, local row 1 -> far.
            GlobalIndexSingleColumnWriter near = indexer.createCentroidWriter(files);
            GlobalIndexSingleColumnWriter far = indexer.createCentroidWriter(files);
            try (Closeable closeNear = (Closeable) near;
                    Closeable closeFar = (Closeable) far) {
                near.write(new float[] {0.5f, 0}, 0);
                far.write(new float[] {100, 0}, 1);
                metas.add(
                        toIOMeta(
                                io,
                                directory,
                                CentroidIndexMeta.shard(near.finish().get(0), nearCentroid, 0, 2)));
                metas.add(
                        toIOMeta(
                                io,
                                directory,
                                CentroidIndexMeta.shard(far.finish().get(0), farCentroid, 0, 2)));
            }

            // Appended batch 2 at offset 2 (size 3): local row 1 -> global relative row 3.
            GlobalIndexSingleColumnWriter nearAppended = indexer.createCentroidWriter(files);
            try (Closeable closeAppended = (Closeable) nearAppended) {
                nearAppended.write(new float[] {0.25f, 0}, 1);
                secondBatchNearShard =
                        toIOMeta(
                                io,
                                directory,
                                CentroidIndexMeta.shard(
                                        nearAppended.finish().get(0), nearCentroid, 2, 3));
                metas.add(secondBatchNearShard);
            }
        }

        List<Path> opened = new ArrayList<>();
        GlobalIndexFileReader trackingReader =
                file -> {
                    opened.add(file.filePath());
                    return io.newInputStream(file.filePath());
                };
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GlobalIndexReader reader =
                new OffsetGlobalIndexReader(
                        indexer.createReader(trackingReader, metas, 5, null, executor),
                        BASE,
                        BASE + 4)) {
            for (Map<String, String> searchOptions :
                    Arrays.asList(
                            Collections.<String, String>emptyMap(),
                            Collections.singletonMap("centroid.nprobe", "1"))) {
                RoaringNavigableMap64 matched = new RoaringNavigableMap64();
                assertThat(
                                reader.visitBatchVectorRangeSearch(
                                        new BatchVectorRangeSearch(
                                                new float[][] {{0, 0}},
                                                atMost(1.0),
                                                searchOptions,
                                                null),
                                        (queryIndex, ids, scores) -> {
                                            for (long id : ids) {
                                                matched.add(id);
                                            }
                                        }))
                        .isTrue();
                assertThat(matched).containsExactly(BASE, BASE + 3);
            }

            // Include filter restricted to batch 1 must skip opening batch 2's appended shard.
            RoaringNavigableMap64 firstBatchOnly = new RoaringNavigableMap64();
            firstBatchOnly.addRange(new Range(BASE, BASE + 1));
            opened.clear();
            RoaringNavigableMap64 filtered = new RoaringNavigableMap64();
            assertThat(
                            reader.visitBatchVectorRangeSearch(
                                    new BatchVectorRangeSearch(
                                            new float[][] {{0, 0}},
                                            atMost(1.0),
                                            Collections.singletonMap("centroid.nprobe", "1"),
                                            firstBatchOnly),
                                    (queryIndex, ids, scores) -> {
                                        for (long id : ids) {
                                            filtered.add(id);
                                        }
                                    }))
                    .isTrue();
            assertThat(filtered).containsExactly(BASE);
            assertThat(opened).doesNotContain(secondBatchNearShard.filePath());
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ivf-flat", "ivf-pq", "ivf-sq", "ivf-rq", "diskann"})
    void testRoutingPrunesFilesAndAppliesRangeOffset(String type) throws Exception {
        FileIO io = new LocalFileIO();
        Path directory = new Path(temp.toString());
        boolean diskann = "diskann".equals(type);
        Map<String, String> options = new HashMap<>();
        options.put("dimension", "2");
        options.put("index.type", type.replace('-', '_'));
        options.put("metric", "l2");
        options.put("centroid.nlist", "4");
        if (diskann) {
            options.put("ivf.train.max-points-per-centroid", "32");
        } else {
            options.put("nlist", "8");
        }
        if ("ivf-pq".equals(type) || diskann) {
            options.put("pq.m", "1");
        }
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), options, type, 1.0);
        GlobalIndexFileWriter files = fileWriter(io, directory);
        float[][] vectors = new float[256][];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = new float[] {(i / 64) * 100f + (i % 64) * 0.1f, i % 11};
        }
        long rowCount = 101L * (vectors.length - 1) + 1;
        List<GlobalIndexIOMeta> metas = new ArrayList<>();
        int[] centroidByRow = new int[256];
        try (VectorGlobalModelTrainer trainer = indexer.createGlobalModelTrainer()) {
            for (int i = 0; i < vectors.length; i++) {
                trainer.write(vectors[i], BASE + 101L * i);
            }
            try (VectorTrainingModel model = trainer.finishTraining()) {
                assertThatThrownBy(() -> trainer.write(vectors[0], BASE))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("finished");
                assertThatThrownBy(trainer::finishTraining)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("finished");
                String filePath = files.newFilePath("routing");
                byte[] payload = model.serialize();
                ResultEntry router = indexer.writeRoutingModel(files, filePath, payload);
                Path modelPath = new Path(filePath);
                try (SeekableInputStream in = io.newInputStream(modelPath)) {
                    assertThat(VectorTrainingModelIO.read(in, io.getFileSize(modelPath)))
                            .containsExactly(payload);
                }
                metas.add(toIOMeta(io, directory, CentroidIndexMeta.router(router, model.nlist())));
                GlobalIndexSingleColumnWriter empty = indexer.createCentroidWriter(files);
                try {
                    empty.write(null, 0);
                    assertThat(empty)
                            .extracting("tempVectorFile", "spillBuffer")
                            .containsOnlyNulls();
                    assertThat(empty.finish()).isEmpty();
                    assertThat(io.listStatus(directory)).hasSize(1);
                } finally {
                    ((Closeable) empty).close();
                }
                for (int c = 0; c < model.nlist(); c++) {
                    GlobalIndexSingleColumnWriter writer = indexer.createCentroidWriter(files);
                    try {
                        assertThatThrownBy(() -> writer.write(vectors[0], -1L))
                                .isInstanceOf(IllegalArgumentException.class);
                        for (int i = 0; i < vectors.length; i++) {
                            centroidByRow[i] = model.assignCentroid(vectors[i]);
                            if (centroidByRow[i] == c) {
                                writer.write(vectors[i], 101L * i);
                            }
                        }
                        ResultEntry result = writer.finish().get(0);
                        Path path = new Path(result.filePath());
                        if (result.rowCount() > 0) {
                            try (SeekableInputStream in = io.newInputStream(path);
                                    VectorIndexReader local =
                                            new VectorIndexReader(
                                                    new NativeVectorGlobalIndexReader
                                                            .SeekableStreamVectorIndexInput(in))) {
                                assertThat(local.metadata().indexType())
                                        .isEqualTo(type.replace('-', '_'));
                                if (!diskann) {
                                    assertThat(local.metadata().nlist()).isEqualTo(8);
                                }
                            }
                        }
                        metas.add(
                                toIOMeta(
                                        io,
                                        directory,
                                        CentroidIndexMeta.shard(result, c, 0, rowCount)));
                    } finally {
                        ((Closeable) writer).close();
                    }
                }
            }
        }
        GlobalIndexIOMeta router = metas.get(0);
        Map<String, String> otherMetric = new HashMap<>(options);
        otherMetric.put("metric", "cosine");
        NativeCentroidVectorGlobalIndexer fromTable =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), otherMetric, type, 1);
        assertThat(
                        fromTable
                                .forRead(
                                        file -> {
                                            throw new AssertionError(
                                                    "Reading the stored metric opened a file.");
                                        },
                                        metas)
                                .metric())
                .isEqualTo("l2");
        ExecutorService executor =
                new SemaphoredDelegatingExecutor(Executors.newSingleThreadExecutor(), 1, false);
        CountDownLatch releaseRouter = new CountDownLatch(1);
        AtomicInteger liveStreams = new AtomicInteger();
        AtomicInteger peakStreams = new AtomicInteger();
        Map<Path, AtomicInteger> opened = new ConcurrentHashMap<>();
        GlobalIndexFileReader fileReader =
                meta -> {
                    opened.computeIfAbsent(meta.filePath(), p -> new AtomicInteger())
                            .incrementAndGet();
                    if (meta.filePath().equals(router.filePath())) {
                        try {
                            if (!releaseRouter.await(30, TimeUnit.SECONDS)) {
                                throw new IOException(
                                        "Timed out waiting for the query to submit its continuations.");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                    }
                    SeekableInputStream in = io.newInputStream(meta.filePath());
                    peakStreams.accumulateAndGet(liveStreams.incrementAndGet(), Math::max);
                    return new SeekableInputStreamWrapper(in) {
                        @Override
                        public void close() throws IOException {
                            try {
                                super.close();
                            } finally {
                                liveStreams.decrementAndGet();
                            }
                        }
                    };
                };
        ResultEntry emptyRouterEntry =
                CentroidIndexMeta.router(
                        indexer.writeRoutingModel(files, files.newFilePath("routing"), new byte[0]),
                        0);
        GlobalIndexIOMeta emptyRouter = toIOMeta(io, directory, emptyRouterEntry);
        try (GlobalIndexReader reader =
                new OffsetGlobalIndexReader(
                        indexer.createReader(fileReader, metas, rowCount, null, executor),
                        BASE,
                        BASE + rowCount - 1)) {
            try (GlobalIndexReader empty =
                    indexer.createReader(
                            fileReader,
                            Collections.singletonList(emptyRouter),
                            rowCount,
                            null,
                            executor)) {
                assertThat(empty.visitVectorSearch(new VectorSearch(vectors[0], 1, "v")).get())
                        .isEmpty();
                assertThat(
                                empty.visitBatchVectorSearch(
                                                new BatchVectorSearch(
                                                        new float[][] {vectors[0], vectors[1]},
                                                        1,
                                                        "v"))
                                        .get())
                        .allSatisfy(result -> assertThat(result).isEmpty());
                assertThat(opened).isEmpty();
            }
            Map<String, String> search = new HashMap<>();
            search.put("centroid.nprobe", "1");
            if (diskann) {
                search.put("diskann.l_search", "256");
            } else {
                search.put("ivf.nprobe", "2");
            }
            List<Optional<ScoredGlobalIndexResult>> empty =
                    reader.visitBatchVectorSearch(
                                    new BatchVectorSearch(
                                                    new float[][] {vectors[0], vectors[200]},
                                                    1,
                                                    "v",
                                                    search)
                                            .withIncludeRowIds(new RoaringNavigableMap64()))
                            .get(30, TimeUnit.SECONDS);
            assertThat(empty).allSatisfy(result -> assertThat(result).isEmpty());
            assertThat(opened).isEmpty();
            CompletableFuture<Optional<ScoredGlobalIndexResult>> pending =
                    reader.visitVectorSearch(new VectorSearch(vectors[0], 1, "v", search));
            releaseRouter.countDown();
            ScoredGlobalIndexResult one = pending.get(30, TimeUnit.SECONDS).get();
            assertThat(liveStreams.get()).isZero();
            assertThat(one.results().contains(BASE)).isTrue();
            assertThat(opened).hasSize(2); // routing model and the selected centroid only
            for (GlobalIndexIOMeta file : metas.subList(1, metas.size())) {
                boolean selected = ((CentroidIndexFile) file).centroid() == centroidByRow[0];
                assertThat(opened.containsKey(file.filePath())).isEqualTo(selected);
            }
            opened.clear();
            float[][] queries = {vectors[0], vectors[200], vectors[0]};
            List<Optional<ScoredGlobalIndexResult>> batch =
                    reader.visitBatchVectorSearch(new BatchVectorSearch(queries, 1, "v", search))
                            .get(30, TimeUnit.SECONDS);
            assertThat(liveStreams.get()).isZero();
            assertThat(peakStreams.get()).isOne();
            assertThat(batch).hasSize(3);
            assertThat(batch.get(0).get().results().contains(BASE)).isTrue();
            assertThat(batch.get(1).get().results().contains(BASE + 101L * 200)).isTrue();
            assertThat(batch.get(2).get().results().contains(BASE)).isTrue();
            assertThat(opened.values()).allSatisfy(count -> assertThat(count.get()).isEqualTo(1));

            RoaringNavigableMap64 allowed = new RoaringNavigableMap64();
            allowed.add(BASE);
            allowed.add(BASE + 101L * 200);
            opened.clear();
            List<RoaringNavigableMap64> rangeRows =
                    Arrays.asList(
                            new RoaringNavigableMap64(),
                            new RoaringNavigableMap64(),
                            new RoaringNavigableMap64());
            assertThat(
                            reader.visitBatchVectorRangeSearch(
                                    new BatchVectorRangeSearch(
                                            queries,
                                            atMost(Float.MAX_VALUE),
                                            Collections.singletonMap("centroid.nprobe", "1"),
                                            allowed),
                                    (queryIndex, ids, scores) -> {
                                        for (long id : ids) {
                                            rangeRows.get(queryIndex).add(id);
                                        }
                                    }))
                    .isTrue();
            assertThat(rangeRows.get(0)).containsExactly(BASE);
            assertThat(rangeRows.get(1)).containsExactly(BASE + 101L * 200);
            assertThat(rangeRows.get(2)).containsExactly(BASE);
            assertThat(opened).hasSize(2);
            assertThat(opened.values()).allSatisfy(count -> assertThat(count.get()).isOne());

            if ("ivf-flat".equals(type)) {
                ExecutorService shared = Executors.newSingleThreadExecutor();
                Thread caller = Thread.currentThread();
                AtomicInteger openedShards = new AtomicInteger();
                AtomicBoolean probedExecutor = new AtomicBoolean();
                try (GlobalIndexReader full =
                        indexer.createReader(
                                file -> {
                                    assertThat(file.filePath()).isNotEqualTo(router.filePath());
                                    openedShards.incrementAndGet();
                                    return io.newInputStream(file.filePath());
                                },
                                metas,
                                rowCount,
                                null,
                                shared)) {
                    List<RoaringNavigableMap64> fullRows =
                            Arrays.asList(
                                    new RoaringNavigableMap64(),
                                    new RoaringNavigableMap64(),
                                    new RoaringNavigableMap64());
                    assertThat(
                                    full.visitBatchVectorRangeSearch(
                                            new BatchVectorRangeSearch(
                                                    queries,
                                                    atMost(Float.MAX_VALUE),
                                                    Collections.emptyMap(),
                                                    null),
                                            (queryIndex, ids, scores) -> {
                                                assertThat(Thread.currentThread()).isSameAs(caller);
                                                if (probedExecutor.compareAndSet(false, true)) {
                                                    try {
                                                        shared.submit(() -> {})
                                                                .get(5, TimeUnit.SECONDS);
                                                    } catch (InterruptedException e) {
                                                        Thread.currentThread().interrupt();
                                                        throw new IOException(e);
                                                    } catch (ExecutionException
                                                            | TimeoutException e) {
                                                        throw new IOException(e);
                                                    }
                                                }
                                                for (long id : ids) {
                                                    fullRows.get(queryIndex).add(id);
                                                }
                                            }))
                            .isTrue();
                    assertThat(fullRows)
                            .allSatisfy(rows -> assertThat(rows).hasSize(vectors.length));
                    assertThat(probedExecutor).isTrue();
                    BatchVectorRangeSearch singleQuery =
                            new BatchVectorRangeSearch(
                                    new float[][] {vectors[0]},
                                    atMost(Float.MAX_VALUE),
                                    Collections.emptyMap(),
                                    null);
                    openedShards.set(0);
                    IOException consumerFailure = new IOException("Range consumer failed.");
                    assertThatThrownBy(
                                    () ->
                                            full.visitBatchVectorRangeSearch(
                                                    singleQuery,
                                                    (queryIndex, ids, scores) -> {
                                                        throw consumerFailure;
                                                    }))
                            .isSameAs(consumerFailure);
                    assertThat(openedShards.get()).isOne();

                    openedShards.set(0);
                    try {
                        assertThatThrownBy(
                                        () ->
                                                full.visitBatchVectorRangeSearch(
                                                        singleQuery,
                                                        (queryIndex, ids, scores) ->
                                                                caller.interrupt()))
                                .isInstanceOf(InterruptedIOException.class);
                        assertThat(caller.isInterrupted()).isTrue();
                        assertThat(openedShards.get()).isOne();
                    } finally {
                        Thread.interrupted();
                    }
                } finally {
                    shared.shutdownNow();
                }
            }

            // The first batch may already have opened shards near either query. Count fresh opens.
            GlobalIndexReader closedFresh;
            try (GlobalIndexReader fresh =
                    indexer.createReader(fileReader, metas, rowCount, null, executor)) {
                opened.clear();
                assertThat(fresh.visitVectorSearch(new VectorSearch(vectors[0], 1, "v")).get())
                        .isPresent();
                assertThat(opened).hasSize(4); // router and three of four shards
                VectorSearch all =
                        new VectorSearch(
                                vectors[0],
                                1,
                                "v",
                                Collections.singletonMap("centroid.nprobe", "100"));
                assertThat(fresh.visitVectorSearch(all).get()).isPresent();
                assertThat(opened).hasSize(5);
                opened.clear();
                List<Optional<ScoredGlobalIndexResult>> exhaustive =
                        fresh.visitBatchVectorSearch(
                                        new BatchVectorSearch(queries, 1, "v", all.options()))
                                .get(30, TimeUnit.SECONDS);
                assertThat(opened)
                        .hasSize(4)
                        .allSatisfy((path, count) -> assertThat(count.get()).isOne());
                assertThat(exhaustive.get(0).get().results()).containsExactly(0L);
                assertThat(exhaustive.get(1).get().results()).containsExactly(101L * 200);
                assertSameScores(exhaustive.get(0).get(), exhaustive.get(2).get(), 1);

                opened.clear();
                BatchVectorSearch invalidBatch =
                        new BatchVectorSearch(
                                new float[][] {vectors[0], new float[] {Float.NaN, 0f}},
                                1,
                                "v",
                                all.options());
                assertThatThrownBy(() -> fresh.visitBatchVectorSearch(invalidBatch).get())
                        .hasMessageContaining("non-finite");
                assertThat(opened).isEmpty();

                VectorSearch invalid =
                        new VectorSearch(
                                vectors[0],
                                1,
                                "v",
                                Collections.singletonMap("centroid.nprobe", "0"));
                assertThatThrownBy(() -> fresh.visitVectorSearch(invalid).get())
                        .hasRootCauseInstanceOf(IllegalArgumentException.class);
                if (diskann) {
                    assertThatThrownBy(
                                    () ->
                                            fresh.visitBatchVectorRangeSearch(
                                                    new BatchVectorRangeSearch(
                                                            queries,
                                                            atMost(1.0),
                                                            Collections.singletonMap(
                                                                    "ivf.nprobe", "1"),
                                                            new RoaringNavigableMap64()),
                                                    (q, ids, scores) -> {}))
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("centroid.nprobe");
                }
                closedFresh = fresh;
            }
            GlobalIndexReader closedReader = closedFresh;
            assertThatThrownBy(
                            () ->
                                    closedReader.visitBatchVectorRangeSearch(
                                            new BatchVectorRangeSearch(
                                                    queries,
                                                    atMost(1.0),
                                                    Collections.emptyMap(),
                                                    null),
                                            (q, ids, scores) -> {}))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("closed");

            try (GlobalIndexReader pruning =
                    indexer.createReader(fileReader, metas, rowCount, null, executor)) {
                int expectedCentroid = centroidByRow[200];
                ((CentroidShardFilterReader) pruning)
                        .withShardFilter(
                                centroid -> {
                                    RoaringNavigableMap64 matches = new RoaringNavigableMap64();
                                    if (centroid == expectedCentroid) {
                                        matches.add(101L * 200);
                                    }
                                    return matches;
                                });
                opened.clear();
                BatchVectorSearch query =
                        new BatchVectorSearch(
                                queries, 1, "v", Collections.singletonMap("centroid.nprobe", "4"));
                assertThat(pruning.visitBatchVectorSearch(query).get(30, TimeUnit.SECONDS))
                        .allSatisfy(
                                result ->
                                        assertThat(result.get().results())
                                                .containsExactly(101L * 200));
                assertThat(opened).hasSize(2);
                for (GlobalIndexIOMeta file : metas.subList(1, metas.size())) {
                    assertThat(opened.containsKey(file.filePath()))
                            .isEqualTo(((CentroidIndexFile) file).centroid() == expectedCentroid);
                }
            }

            GlobalIndexIOMeta farShard = metas.get(1 + centroidByRow[200]);
            try (GlobalIndexReader sparse =
                    indexer.createReader(
                            fileReader,
                            Arrays.asList(router, farShard),
                            rowCount,
                            null,
                            executor)) {
                opened.clear();
                assertThat(
                                sparse.visitVectorSearch(
                                                new VectorSearch(vectors[0], 1, "v", search))
                                        .get(30, TimeUnit.SECONDS))
                        .isEmpty();
                assertThat(opened.keySet()).containsExactly(router.filePath());
                assertThat(
                                sparse.visitVectorSearch(new VectorSearch(vectors[0], 1, "v"))
                                        .get(30, TimeUnit.SECONDS))
                        .isPresent();
                assertThat(opened.keySet())
                        .containsExactlyInAnyOrder(router.filePath(), farShard.filePath());
            }

            RoaringNavigableMap64 include = new RoaringNavigableMap64();
            include.add(BASE - 1);
            include.add(BASE + 101L * 200);
            include.add(BASE + rowCount);
            ScoredGlobalIndexResult filtered =
                    reader.visitVectorSearch(
                                    new VectorSearch(vectors[0], 1, "v").withIncludeRowIds(include))
                            .get(30, TimeUnit.SECONDS)
                            .get();
            assertThat(filtered.results().getLongCardinality()).isEqualTo(1);
            assertThat(filtered.results().contains(BASE + 101L * 200)).isTrue();
            List<Optional<ScoredGlobalIndexResult>> filteredBatch =
                    reader.visitBatchVectorSearch(
                                    new BatchVectorSearch(queries, 1, "v")
                                            .withIncludeRowIds(include))
                            .get(30, TimeUnit.SECONDS);
            assertThat(filteredBatch).hasSize(queries.length);
            for (Optional<ScoredGlobalIndexResult> result : filteredBatch) {
                assertThat(result.get().results().toArray(1)).containsExactly(BASE + 101L * 200);
            }

            assertThat(
                            reader.visitVectorSearch(
                                            new VectorSearch(vectors[0], 1, "v", search)
                                                    .withIncludeRowIds(new RoaringNavigableMap64()))
                                    .get(30, TimeUnit.SECONDS))
                    .isEmpty();
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({"l2,l2", "inner_product,inner_product", "cosine,cosine", "'\u00a0l2\u00a0',l2"})
    void routerAndShardWriteOnlyTheMetadataUsedForProbing(String option, String metric)
            throws IOException {
        FileIO io = new LocalFileIO();
        Path directory = new Path(temp.toString());
        Map<String, String> options = new HashMap<>();
        options.put("dimension", "2");
        options.put("index.type", "ivf_flat");
        options.put("nlist", "1");
        options.put("metric", option);
        NativeCentroidVectorGlobalIndexer indexer =
                new NativeCentroidVectorGlobalIndexer(
                        new ArrayType(new FloatType()), options, "ivf-flat", 1.0);
        GlobalIndexFileWriter files = fileWriter(io, directory);
        ResultEntry model =
                indexer.writeRoutingModel(files, files.newFilePath("router"), new byte[0]);
        assertThat(model.meta()).isEqualTo(metric.getBytes(StandardCharsets.UTF_8));
        GlobalIndexIOMeta router = toIOMeta(io, directory, CentroidIndexMeta.router(model, 0));
        assertThat(router.fileSize()).isZero();
        assertThat(
                        NativeCentroidVectorGlobalIndexer.storedMetric(
                                Collections.singletonList(router)))
                .isEqualTo(metric);
        GlobalIndexSingleColumnWriter shard =
                indexer.createCentroidWriter(fileWriter(io, directory));
        try {
            shard.write(new float[] {1f, 2f}, 0);
            byte[] descriptor = shard.finish().get(0).meta();
            if ("l2".equals(metric)) {
                assertThat(descriptor).containsExactly(0, 0, 0, 1);
            } else {
                assertThat(descriptor).isNull();
            }
        } finally {
            ((Closeable) shard).close();
        }
    }

    @Test
    void readsRustCentroidIndexWithBitmapFilters() throws Exception {
        CompatibilityTestUtils.unzip("centroid-rust.zip", temp.toString());
        Properties rows = new Properties();
        try (InputStream input = Files.newInputStream(temp.resolve("rows.properties"))) {
            rows.load(input);
        }
        DataEvolutionIndexSourceMeta source =
                DataEvolutionIndexSourceMeta.deserialize(
                        Files.readAllBytes(temp.resolve("source.meta")));
        assertThat(source.scanSnapshotId()).isEqualTo(1);
        assertThat(source.sourceSchemaId()).isZero();

        CentroidIndexFile router = rustFixtureFile("router", rows);
        assertThat(router.routingModel()).isTrue();
        assertThat(router.nlist()).isEqualTo(2);
        List<GlobalIndexIOMeta> files = new ArrayList<>();
        files.add(router);
        Map<Integer, CentroidIndexFile> bitmaps = new HashMap<>();
        for (int id = 0; id < router.nlist(); id++) {
            CentroidIndexFile shard = rustFixtureFile("shard-" + id, rows);
            assertThat(shard.centroid()).isEqualTo(id);
            assertThat(ByteBuffer.wrap(shard.metadata()).getInt()).isEqualTo(1);
            files.add(shard);
        }

        RowType fields =
                RowType.of(
                        new DataField(2, "status", DataTypes.INT()),
                        new DataField(0, "id", DataTypes.INT()));
        int[] extraFieldIds = {0, 2};
        for (int fieldId : extraFieldIds) {
            CentroidIndexFile bitmap = rustFixtureFile("bitmap-" + fieldId, rows);
            assertThat(bitmap.scalarIndex()).isTrue();
            assertThat(bitmap.fieldId()).isEqualTo(fieldId);
            assertThat(bitmap.rowCount()).isEqualTo(5);
            bitmaps.put(fieldId, bitmap);
            files.add(bitmap);
        }
        PredicateBuilder predicates = new PredicateBuilder(fields);
        Predicate filter = PredicateBuilder.or(predicates.equal(1, 2), predicates.isNull(0));
        FileIO io = new LocalFileIO();
        GlobalIndexFileReader input = meta -> io.newInputStream(meta.filePath());
        NativeVectorGlobalIndexer indexer =
                new NativeVectorGlobalIndexer(
                        new ArrayType(new FloatType()), Collections.emptyMap(), "ivf-flat");
        assertThat(indexer.forRead(input, files).metric()).isEqualTo("l2");
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GlobalIndexReader reader = indexer.createReader(input, files, 5, null, executor)) {
            ((CentroidShardFilterReader) reader)
                    .withShardFilter(
                            CentroidBitmapIndex.filter(
                                    input, bitmaps, fields, fields, filter, 5, router.nlist()));
            OffsetGlobalIndexReader offset = new OffsetGlobalIndexReader(reader, BASE, BASE + 4);
            ScoredGlobalIndexResult result =
                    offset.visitVectorSearch(
                                    new VectorSearch(
                                            new float[] {0f, 0f},
                                            2,
                                            "embedding",
                                            Collections.singletonMap("centroid.nprobe", "1")))
                            .get(30, TimeUnit.SECONDS)
                            .get();
            assertThat(result.results()).containsExactly(BASE + 1, BASE + 2);
        } finally {
            executor.shutdownNow();
        }
    }

    private CentroidIndexFile rustFixtureFile(String name, Properties rows) throws IOException {
        java.nio.file.Path file = temp.resolve(name + ".index");
        return (CentroidIndexFile)
                CentroidIndexMeta.decode(
                        new Path(file.toUri()),
                        Files.size(file),
                        Long.parseLong(rows.getProperty(name)),
                        Files.readAllBytes(temp.resolve(name + ".meta")));
    }

    @Test
    void rejectsIncompleteCentroidGroupsBeforeOpeningFiles() {
        CentroidIndexFile router =
                new CentroidIndexFile(
                        new Path("router"),
                        100,
                        0,
                        "l2".getBytes(StandardCharsets.UTF_8),
                        true,
                        false,
                        2,
                        0,
                        0);
        CentroidIndexFile shard =
                new CentroidIndexFile(new Path("shard"), 100, 1, null, false, false, 2, 0, 1);
        GlobalIndexFileReader input =
                file -> {
                    throw new AssertionError("Opened an invalid group.");
                };
        assertThatThrownBy(
                        () ->
                                new NativeCentroidRoutedIndexReader(
                                        input,
                                        Arrays.asList(router, shard),
                                        new ArrayType(new FloatType()),
                                        null,
                                        "diskann"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid shard centroid 2");
        assertThatThrownBy(
                        () ->
                                new NativeCentroidRoutedIndexReader(
                                        input,
                                        Collections.singletonList(router),
                                        new ArrayType(new FloatType()),
                                        null,
                                        "diskann"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Centroid routing model has no vector shards.");
    }

    @ParameterizedTest
    @CsvSource({
        // nlist, indexed vectors in the range, top-K, eligible row IDs (-1 for no filter), probes
        "3, 25000, 100, -1, 3",
        "4, 25000, 100, -1, 3",
        "5, 25000, 100, -1, 5",
        "7, 25000, 100, -1, 7",
        "8, 25000, 100, -1, 4",
        "9, 25000, 100, -1, 8",
        "64, 1000000, 100, -1, 8",
        "129, 1000000, 100, -1, 9",
        "8, 25000, 5000, -1, 7",
        "8, 25000, 2147483647, -1, 8",
        "8, 25000, 100, 20000, 5",
        "8, 25000, 100, 12500, 8",
        "8, 25000, 100, 0, 1",
        "4, 25000, 100, 26000, 3",
        "8, 9223372036854775807, 100, 9223372036854775806, 5"
    })
    void sizesInitialOuterProbes(int nlist, long rows, int topK, long matching, int probes) {
        assertThat(NativeCentroidRoutedIndexReader.automaticWidth(nlist, rows, topK, matching))
                .isEqualTo(probes);
    }

    @ParameterizedTest
    @ValueSource(strings = {"ivf-flat", "ivf-pq"})
    void joinProbesUsingTheNearestShardLayoutsForSingleAndBatchSearch(String type)
            throws Exception {
        FileIO io = new LocalFileIO();
        NativeCentroidVectorGlobalIndexer indexer = jointIndexer(type, 64);
        float[][] landmarks = new float[64][8];
        List<GlobalIndexIOMeta> metas = buildMixedShards(io, indexer, landmarks, type);
        Map<Path, Integer> opened = new ConcurrentHashMap<>();
        AtomicInteger active = new AtomicInteger();
        GlobalIndexFileReader input =
                meta -> {
                    opened.merge(meta.filePath(), 1, Integer::sum);
                    assertThat(active.incrementAndGet())
                            .as("open streams with one I/O permit")
                            .isOne();
                    return new SeekableInputStreamWrapper(io.newInputStream(meta.filePath())) {
                        @Override
                        public void close() throws IOException {
                            try {
                                super.close();
                            } finally {
                                active.decrementAndGet();
                            }
                        }
                    };
                };
        NativeVectorGlobalIndexer readerIndexer = indexer.forRead(input, metas);
        assertThat(opened).isEmpty();
        // No dependency on a spare executor thread to open a shard or complete a planned search.
        java.util.concurrent.ThreadPoolExecutor worker =
                (java.util.concurrent.ThreadPoolExecutor) Executors.newFixedThreadPool(1);
        ExecutorService executor = new SemaphoredDelegatingExecutor(worker, 1, false);
        try {
            int k = 10;
            Map<String, String> fixed = new HashMap<>();
            fixed.put("centroid.nprobe", "4");
            fixed.put("ivf.nprobe", "16");
            VectorSearch near = new VectorSearch(landmarks[59], k, "v");
            VectorSearch far = new VectorSearch(landmarks[63], k, "v");
            ScoredGlobalIndexResult joint;
            try (GlobalIndexReader reader =
                    readerIndexer.createReader(input, metas, 32768, null, executor)) {
                joint = reader.visitVectorSearch(near).get(30, TimeUnit.SECONDS).get();
                assertThat(opened)
                        .hasSize(5)
                        .allSatisfy((file, count) -> assertThat(count).isOne());
                assertThat(active.get()).isZero();
                assertSameScores(
                        joint,
                        reader.visitVectorSearch(new VectorSearch(landmarks[59], k, "v", fixed))
                                .get()
                                .get(),
                        k);
            }
            opened.clear();
            try (GlobalIndexReader reader =
                    readerIndexer.createReader(input, metas, 32768, null, executor)) {
                ScoredGlobalIndexResult independent =
                        reader.visitVectorSearch(far).get(30, TimeUnit.SECONDS).get();
                assertThat(opened)
                        .hasSize(9)
                        .allSatisfy((file, count) -> assertThat(count).isOne());
                assertSameScores(
                        independent,
                        reader.visitVectorSearch(
                                        new VectorSearch(
                                                landmarks[63],
                                                k,
                                                "v",
                                                Collections.singletonMap("centroid.nprobe", "8")))
                                .get()
                                .get(),
                        k);
                opened.clear();
                List<Optional<ScoredGlobalIndexResult>> batch =
                        reader.visitBatchVectorSearch(
                                        new BatchVectorSearch(
                                                new float[][] {
                                                    landmarks[63], landmarks[59], landmarks[59]
                                                },
                                                k,
                                                "v"))
                                .get(30, TimeUnit.SECONDS);
                assertThat(opened)
                        .isNotEmpty()
                        .allSatisfy((file, count) -> assertThat(count).isOne());
                assertThat(active.get()).isZero();
                assertSameScores(independent, batch.get(0).get(), k);
                assertSameScores(joint, batch.get(1).get(), k);
                assertSameScores(joint, batch.get(2).get(), k);
            }
            AtomicInteger clips = new AtomicInteger();
            AtomicInteger serializations = new AtomicInteger();
            RoaringNavigableMap64 single = countFilterWork(clips, serializations);
            single.add(0);
            try (GlobalIndexReader reader =
                    readerIndexer.createReader(input, metas, 32768, null, executor)) {
                long before = worker.getTaskCount();
                List<Optional<ScoredGlobalIndexResult>> hits =
                        reader.visitBatchVectorSearch(
                                        new BatchVectorSearch(
                                                        new float[][] {
                                                            landmarks[0],
                                                            landmarks[1],
                                                            landmarks[2],
                                                            landmarks[3]
                                                        },
                                                        k,
                                                        "v")
                                                .withIncludeRowIds(single))
                                .get(30, TimeUnit.SECONDS);
                assertThat(hits)
                        .allSatisfy(
                                hit ->
                                        assertThat(hit.get().results().toArray(k))
                                                .containsExactly(0L));
                // One routing task plus a single batch task for each of the 64 shards.
                assertThat(worker.getTaskCount() - before).isEqualTo(65);
                assertThat(clips.get()).isZero();
                assertThat(serializations.getAndSet(0)).isOne();
            }
            // Qualifying row IDs can include null vectors. With this dense filter, automatic
            // routing starts at eight shards and widens until it finds the only indexed match.
            single.addRange(new Range(32768, 65535));
            try (GlobalIndexReader reader =
                    readerIndexer.createReader(input, metas, 65536, null, executor)) {
                long before = worker.getTaskCount();
                List<Optional<ScoredGlobalIndexResult>> hits =
                        reader.visitBatchVectorSearch(
                                        new BatchVectorSearch(
                                                        new float[][] {
                                                            landmarks[63], landmarks[63]
                                                        },
                                                        1,
                                                        "v")
                                                .withIncludeRowIds(single))
                                .get(30, TimeUnit.SECONDS);
                assertThat(hits)
                        .allSatisfy(
                                hit ->
                                        assertThat(hit.get().results().toArray(1))
                                                .containsExactly(0L));
                assertThat(worker.getTaskCount() - before).isEqualTo(65);
                assertThat(clips.get()).isOne();
                assertThat(serializations.getAndSet(0)).isOne();
            }
            RoaringNavigableMap64 include = new RoaringNavigableMap64();
            include.addRange(new Range(0, 32767));
            for (VectorSearch other :
                    Arrays.asList(
                            new VectorSearch(
                                    landmarks[59],
                                    k,
                                    "v",
                                    Collections.singletonMap("ivf.nprobe", "8")),
                            new VectorSearch(
                                    landmarks[59],
                                    k,
                                    "v",
                                    Collections.singletonMap("centroid.nprobe", "8")),
                            new VectorSearch(
                                    landmarks[59],
                                    k,
                                    "v",
                                    Collections.singletonMap(
                                            "ivf.max_initial_filter_expansion_factor", "2")),
                            new VectorSearch(landmarks[59], k, "v").withIncludeRowIds(include),
                            new VectorSearch(landmarks[59], 1, "v"),
                            new VectorSearch(landmarks[59], 101, "v"))) {
                opened.clear();
                try (GlobalIndexReader reader =
                        readerIndexer.createReader(input, metas, 32768, null, executor)) {
                    assertThat(
                                    reader.visitVectorSearch(other)
                                            .get()
                                            .get()
                                            .results()
                                            .getLongCardinality())
                            .isEqualTo(other.limit());
                    assertThat(opened).hasSize(9);
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static NativeCentroidVectorGlobalIndexer jointIndexer(String type, int localLists) {
        Map<String, String> options = new HashMap<>();
        options.put("dimension", "8");
        options.put("index.type", type.replace('-', '_'));
        if ("ivf-pq".equals(type)) {
            options.put("pq.m", "2");
        }
        options.put("metric", "l2");
        options.put("centroid.nlist", "64");
        options.put("nlist", localLists == 0 ? "auto" : String.valueOf(localLists));
        return new NativeCentroidVectorGlobalIndexer(
                new ArrayType(new FloatType()), options, type, 1.0);
    }

    private List<GlobalIndexIOMeta> buildMixedShards(
            FileIO io, NativeCentroidVectorGlobalIndexer indexer, float[][] landmarks, String type)
            throws Exception {
        Path directory = new Path(temp.toString());
        GlobalIndexFileWriter files = fileWriter(io, directory);
        float[] sample = new float[64 * 8];
        for (int i = 0; i < 64; i++) {
            landmarks[i][0] = i * 100;
            sample[8 * i] = i * 100;
        }
        List<GlobalIndexIOMeta> metas = new ArrayList<>();
        try (VectorTrainingModel model =
                indexer.trainGlobalModel(
                        64, Collections.singletonList(new TrainingBatch(sample, 64)).iterator())) {
            ResultEntry routing =
                    indexer.writeRoutingModel(
                            files, files.newFilePath("router"), model.serialize());
            metas.add(toIOMeta(io, directory, CentroidIndexMeta.router(routing, model.nlist())));
            NativeCentroidVectorGlobalIndexer smallIndexer = jointIndexer(type, 0);
            Random random = new Random(42);
            for (int i = 0; i < landmarks.length; i++) {
                int centroid = model.assignCentroid(landmarks[i]);
                // Neighbours of the last landmark encounter one small shard.
                GlobalIndexSingleColumnWriter writer =
                        (i == 63 ? smallIndexer : indexer).createCentroidWriter(files);
                try {
                    for (int j = 0; j < 512; j++) {
                        float[] row = landmarks[i].clone();
                        for (int dim = 0; dim < row.length; dim++) {
                            row[dim] += random.nextFloat() - 0.5f;
                        }
                        writer.write(row, 512L * i + j);
                    }
                    GlobalIndexIOMeta shard =
                            toIOMeta(
                                    io,
                                    directory,
                                    CentroidIndexMeta.shard(
                                            writer.finish().get(0),
                                            centroid,
                                            0,
                                            512L * landmarks.length));
                    assertThat(shard.metadata()).hasSize(Integer.BYTES);
                    assertThat(ByteBuffer.wrap(shard.metadata()).getInt())
                            .isEqualTo(i == 63 ? 8 : 64);
                    metas.add(shard);
                } finally {
                    ((Closeable) writer).close();
                }
            }
        }
        return metas;
    }

    private static RoaringNavigableMap64 countFilterWork(
            AtomicInteger clips, AtomicInteger serializations) {
        return new RoaringNavigableMap64() {
            @Override
            public RoaringNavigableMap64 relativeRange(Range range) {
                clips.incrementAndGet();
                RoaringNavigableMap64 clipped = countFilterWork(clips, serializations);
                clipped.or(super.relativeRange(range));
                return clipped;
            }

            @Override
            public byte[] serialize() throws IOException {
                serializations.incrementAndGet();
                return super.serialize();
            }
        };
    }

    private static void assertSameScores(
            ScoredGlobalIndexResult expected, ScoredGlobalIndexResult actual, int k) {
        assertThat(actual.results().toArray(k)).containsExactly(expected.results().toArray(k));
        for (long row : expected.results()) {
            assertThat(actual.scoreGetter().score(row))
                    .isEqualTo(expected.scoreGetter().score(row));
        }
    }

    private static GlobalIndexIOMeta toIOMeta(FileIO io, Path directory, ResultEntry entry)
            throws java.io.IOException {
        Path path = new Path(entry.filePath());
        return CentroidIndexMeta.decode(path, io.getFileSize(path), entry.rowCount(), entry.meta());
    }

    private static GlobalIndexFileWriter fileWriter(FileIO io, Path directory) {
        return new GlobalIndexFileWriter() {
            @Override
            public String newFilePath(String prefix) {
                return new Path(directory, prefix + "-" + UUID.randomUUID() + ".index").toString();
            }

            @Override
            public PositionOutputStream newOutputStream(String filePath)
                    throws java.io.IOException {
                return io.newOutputStream(new Path(filePath), false);
            }
        };
    }
}
