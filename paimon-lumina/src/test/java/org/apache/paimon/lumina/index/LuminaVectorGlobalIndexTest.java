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

package org.apache.paimon.lumina.index;

import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.BatchVectorSearch;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.aliyun.lumina.Lumina;
import org.aliyun.lumina.LuminaException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link LuminaVectorGlobalIndexWriter} and {@link LuminaVectorGlobalIndexReader}. */
public class LuminaVectorGlobalIndexTest {

    @TempDir java.nio.file.Path tempDir;

    private FileIO fileIO;
    private Path indexPath;
    private DataType vectorType;
    private final String fieldName = "vec";
    private ExecutorService executor;

    @BeforeEach
    public void setup() {
        if (!Lumina.isLibraryLoaded()) {
            try {
                Lumina.loadLibrary();
            } catch (LuminaException e) {
                StringBuilder errorMsg = new StringBuilder("Lumina native library not available.");
                errorMsg.append("\nError: ").append(e.getMessage());
                if (e.getCause() != null) {
                    errorMsg.append("\nCause: ").append(e.getCause().getMessage());
                }
                errorMsg.append(
                        "\n\nTo run Lumina tests, ensure the paimon-lumina-jni JAR"
                                + " with native libraries is available in the classpath.");
                Assumptions.assumeTrue(false, errorMsg.toString());
            }
        }

        fileIO = new LocalFileIO();
        indexPath = new Path(tempDir.toString());
        vectorType = new ArrayType(new FloatType());
        executor = Executors.newCachedThreadPool();
    }

    @AfterEach
    public void cleanup() throws IOException {
        if (executor != null) {
            executor.shutdownNow();
        }
        if (fileIO != null) {
            fileIO.delete(indexPath, true);
        }
    }

    private GlobalIndexFileWriter createFileWriter(Path path) {
        return new GlobalIndexFileWriter() {
            @Override
            public String newFilePath(String prefix) {
                return new Path(path, prefix + "-" + UUID.randomUUID()).toString();
            }

            @Override
            public PositionOutputStream newOutputStream(String filePath) throws IOException {
                return fileIO.newOutputStream(new Path(filePath), false);
            }
        };
    }

    private GlobalIndexFileReader createFileReader() {
        return meta -> fileIO.newInputStream(meta.filePath());
    }

    private List<GlobalIndexIOMeta> toIOMetas(List<ResultEntry> results) throws IOException {
        assertThat(results).hasSize(1);
        ResultEntry result = results.get(0);
        Path filePath = new Path(result.filePath());
        return Collections.singletonList(
                new GlobalIndexIOMeta(filePath, fileIO.getFileSize(filePath), result.meta()));
    }

    @Test
    public void testDifferentMetrics() throws IOException {
        int dimension = 32;
        int numVectors = 20;

        String[] metrics = {"l2", "cosine", "inner_product"};

        for (String metric : metrics) {
            Options options = createDefaultOptions(dimension);
            options.setString("lumina.distance.metric", metric);
            if ("cosine".equals(metric)) {
                // Lumina v0.1.0 does not support PQ + cosine combination
                options.setString(LuminaVectorIndexOptions.ENCODING_TYPE.key(), "rawf32");
            }
            LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
            Path metricIndexPath = new Path(indexPath, metric.toLowerCase());
            GlobalIndexFileWriter fileWriter = createFileWriter(metricIndexPath);
            LuminaVectorGlobalIndexWriter writer =
                    new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

            List<float[]> testVectors = generateRandomVectors(numVectors, dimension);
            writeVectors(writer, testVectors);

            List<ResultEntry> results = writer.finish();
            List<GlobalIndexIOMeta> metas = toIOMetas(results);

            GlobalIndexFileReader fileReader = createFileReader();
            try (LuminaVectorGlobalIndexReader reader =
                    new LuminaVectorGlobalIndexReader(
                            fileReader, metas, vectorType, indexOptions, executor)) {
                VectorSearch vectorSearch = new VectorSearch(testVectors.get(0), 3, fieldName);
                LuminaScoredGlobalIndexResult searchResult =
                        (LuminaScoredGlobalIndexResult)
                                reader.visitVectorSearch(vectorSearch).join().get();
                assertThat(searchResult.results().getLongCardinality()).isEqualTo(3);
                assertThat(searchResult.results().contains(0L)).isTrue();
                float score = searchResult.scoreGetter().score(0L);
                assertThat(score).isNotNaN();
            }
        }
    }

    @Test
    public void testDifferentDimensions() throws IOException {
        int[] dimensions = {8, 32, 128, 256};

        for (int dimension : dimensions) {
            Options options = createDefaultOptions(dimension);
            LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
            Path dimIndexPath = new Path(indexPath, "dim_" + dimension);
            GlobalIndexFileWriter fileWriter = createFileWriter(dimIndexPath);
            LuminaVectorGlobalIndexWriter writer =
                    new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

            int numVectors = 10;
            List<float[]> testVectors = generateRandomVectors(numVectors, dimension);
            writeVectors(writer, testVectors);

            List<ResultEntry> results = writer.finish();
            List<GlobalIndexIOMeta> metas = toIOMetas(results);

            GlobalIndexFileReader fileReader = createFileReader();
            try (LuminaVectorGlobalIndexReader reader =
                    new LuminaVectorGlobalIndexReader(
                            fileReader, metas, vectorType, indexOptions, executor)) {
                VectorSearch vectorSearch = new VectorSearch(testVectors.get(0), 5, fieldName);
                LuminaScoredGlobalIndexResult searchResult =
                        (LuminaScoredGlobalIndexResult)
                                reader.visitVectorSearch(vectorSearch).join().get();
                assertThat(searchResult.results().getLongCardinality()).isEqualTo(5);
                assertThat(searchResult.results().contains(0L)).isTrue();
                float score = searchResult.scoreGetter().score(0L);
                assertThat(score).isNotNaN();
            }
        }
    }

    @Test
    public void testDimensionMismatch() {
        Options options = createDefaultOptions(64);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        float[] wrongDimVector = new float[32];
        assertThatThrownBy(() -> writer.write(wrongDimVector, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dimension mismatch");
    }

    @Test
    public void testFloatVectorIndexEndToEnd() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f}, new float[] {0.95f, 0.1f}, new float[] {0.1f, 0.95f},
                    new float[] {0.98f, 0.05f}, new float[] {0.0f, 1.0f}, new float[] {0.05f, 0.98f}
                };

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);
        writeVectors(writer, vectors);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            // Query vector[0] = (1.0, 0.0); nearest neighbors by L2 should be
            // row 0 (1.0, 0.0), row 3 (0.98, 0.05), row 1 (0.95, 0.1).
            VectorSearch vectorSearch = new VectorSearch(vectors[0], 3, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult)
                            reader.visitVectorSearch(vectorSearch).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(3);
            assertThat(result.results().contains(0L)).isTrue();
            assertThat(result.results().contains(3L)).isTrue();
            float scoreRow0 = result.scoreGetter().score(0L);
            float scoreRow3 = result.scoreGetter().score(3L);
            assertThat(scoreRow0).isGreaterThanOrEqualTo(scoreRow3);

            // Test with filter: only row 1
            long expectedRowId = 1;
            RoaringNavigableMap64 filterResults = new RoaringNavigableMap64();
            filterResults.add(expectedRowId);
            vectorSearch =
                    new VectorSearch(vectors[0], 3, fieldName).withIncludeRowIds(filterResults);
            result =
                    (LuminaScoredGlobalIndexResult)
                            reader.visitVectorSearch(vectorSearch).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(1);
            assertThat(result.results().contains(expectedRowId)).isTrue();

            // Test with multiple results
            float[] queryVector = new float[] {0.85f, 0.15f};
            vectorSearch = new VectorSearch(queryVector, 2, fieldName);
            result =
                    (LuminaScoredGlobalIndexResult)
                            reader.visitVectorSearch(vectorSearch).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(2);
        }
    }

    @Test
    public void testSearchWithFilter() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.95f, 0.1f},
                    new float[] {0.9f, 0.2f},
                    new float[] {-1.0f, 0.0f},
                    new float[] {-0.95f, 0.1f},
                    new float[] {-0.9f, 0.2f}
                };

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);
        writeVectors(writer, vectors);
        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {

            // Unfiltered: query (1,0) top-3 should come from the first cluster (rows 0,1,2).
            VectorSearch search = new VectorSearch(vectors[0], 3, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult) reader.visitVectorSearch(search).join().get();
            assertThat(result.results().contains(0L)).isTrue();
            assertThat(result.results().contains(1L)).isTrue();
            assertThat(result.results().contains(2L)).isTrue();

            // Filter to row 3 only.
            RoaringNavigableMap64 filter = new RoaringNavigableMap64();
            filter.add(3L);
            search = new VectorSearch(vectors[0], 3, fieldName).withIncludeRowIds(filter);
            result = (LuminaScoredGlobalIndexResult) reader.visitVectorSearch(search).join().get();
            assertThat(result.results().contains(3L)).isTrue();
            assertThat(result.results().getLongCardinality()).isEqualTo(1);

            // Filter spanning multiple rows: {1, 4}.
            RoaringNavigableMap64 crossFilter = new RoaringNavigableMap64();
            crossFilter.add(1L);
            crossFilter.add(4L);
            search = new VectorSearch(vectors[0], 6, fieldName).withIncludeRowIds(crossFilter);
            result = (LuminaScoredGlobalIndexResult) reader.visitVectorSearch(search).join().get();
            assertThat(result.results().contains(1L)).isTrue();
            assertThat(result.results().contains(4L)).isTrue();
            assertThat(result.results().getLongCardinality()).isEqualTo(2);
        }
    }

    @ParameterizedTest
    @CsvSource({"false, 0", "true, 0", "false, 2", "true, 2", "false,", "true,"})
    public void testShardRowIdFilter(boolean batch, Long includedRowId) throws IOException {
        float[] vector = {1.0f, 0.0f};
        LuminaVectorIndexOptions options = new LuminaVectorIndexOptions(createDefaultOptions(2));
        List<GlobalIndexIOMeta> metas;
        try (LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(
                        createFileWriter(indexPath), vectorType, options)) {
            writer.write(vector, 0);
            metas = toIOMetas(writer.finish());
        }

        AtomicInteger fileOpens = new AtomicInteger();
        GlobalIndexFileReader files =
                meta -> {
                    fileOpens.incrementAndGet();
                    return fileIO.newInputStream(meta.filePath());
                };
        try (OffsetGlobalIndexReader reader =
                new OffsetGlobalIndexReader(
                        new LuminaVectorGlobalIndexReader(
                                files, metas, vectorType, options, executor),
                        2L,
                        2L)) {
            RoaringNavigableMap64 filter = null;
            if (includedRowId != null) {
                filter = new RoaringNavigableMap64();
                filter.add(includedRowId);
            }
            List<Optional<ScoredGlobalIndexResult>> results;
            if (batch) {
                BatchVectorSearch search =
                        new BatchVectorSearch(new float[][] {vector, vector}, 1, fieldName);
                results = reader.visitBatchVectorSearch(search.withIncludeRowIds(filter)).join();
            } else {
                VectorSearch search = new VectorSearch(vector, 1, fieldName);
                results =
                        Collections.singletonList(
                                reader.visitVectorSearch(search.withIncludeRowIds(filter)).join());
            }
            assertThat(results).hasSize(batch ? 2 : 1);
            if (Long.valueOf(0).equals(includedRowId)) {
                assertThat(results).containsOnly(Optional.empty());
                assertThat(fileOpens.get()).isZero();
                assertThat(((ThreadPoolExecutor) executor).getTaskCount()).isZero();
            } else {
                for (Optional<ScoredGlobalIndexResult> result : results) {
                    assertThat(result.get().results()).containsExactly(2L);
                }
                assertThat(fileOpens.get()).isOne();
            }
        }
    }

    @Test
    public void testPQWithCosineRejected() {
        Options options = new Options();
        options.setInteger(LuminaVectorIndexOptions.DIMENSION.key(), 32);
        options.setString(LuminaVectorIndexOptions.DISTANCE_METRIC.key(), "cosine");
        options.setString(LuminaVectorIndexOptions.ENCODING_TYPE.key(), "pq");
        assertThatThrownBy(() -> new LuminaVectorIndexOptions(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("PQ encoding with cosine metric");
    }

    @Test
    public void testInvalidTopK() {
        assertThatThrownBy(() -> new VectorSearch(new float[] {0.1f}, 0, fieldName))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Limit must be positive");
    }

    @Test
    public void testLargeVectorSet() throws IOException {
        int dimension = 32;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        int numVectors = 350;
        List<float[]> testVectors = generateRandomVectors(numVectors, dimension);
        writeVectors(writer, testVectors);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        Path filePath = new Path(results.get(0).filePath());
        assertThat(fileIO.exists(filePath)).isTrue();
        assertThat(fileIO.getFileSize(filePath)).isGreaterThan(0);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            for (int queryIdx : new int[] {50, 150, 320}) {
                VectorSearch vectorSearch =
                        new VectorSearch(testVectors.get(queryIdx), 3, fieldName);
                LuminaScoredGlobalIndexResult searchResult =
                        (LuminaScoredGlobalIndexResult)
                                reader.visitVectorSearch(vectorSearch).join().get();
                assertThat(searchResult.results().getLongCardinality()).isEqualTo(3);
                assertThat(searchResult.results().contains((long) queryIdx)).isTrue();
                assertThat(searchResult.scoreGetter().score((long) queryIdx)).isNotNaN();
            }

            VectorSearch vectorSearch = new VectorSearch(testVectors.get(200), 5, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult)
                            reader.visitVectorSearch(vectorSearch).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(5);
            assertThat(result.results().contains(200L)).isTrue();
        }
    }

    @Test
    public void testReaderMetaOptionsOverrideDefaultOptions() throws IOException {
        // Write index with dimension=2
        int dimension = 2;
        Options writeOptions = createDefaultOptions(dimension);
        LuminaVectorIndexOptions writeIndexOptions = new LuminaVectorIndexOptions(writeOptions);

        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.95f, 0.1f},
                    new float[] {0.1f, 0.95f},
                    new float[] {0.0f, 1.0f}
                };

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, writeIndexOptions);
        writeVectors(writer, vectors);
        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        // Read with default options (dimension=128, the default) — simulates
        // the case where table options do not contain lumina.index.dimension.
        // The reader should still work because meta options written at build time
        // override the stale default dimension.
        Options readOptions = new Options();
        readOptions.setString(LuminaVectorIndexOptions.DISTANCE_METRIC.key(), "l2");
        // Do NOT set dimension — it defaults to 128
        LuminaVectorIndexOptions readIndexOptions = new LuminaVectorIndexOptions(readOptions);
        assertThat(readIndexOptions.dimension()).isEqualTo(128);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, readIndexOptions, executor)) {
            VectorSearch vectorSearch = new VectorSearch(vectors[0], 3, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult)
                            reader.visitVectorSearch(vectorSearch).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(3);
            assertThat(result.results().contains(0L)).isTrue();
        }
    }

    @Test
    public void testVectorTypeEndToEnd() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);
        DataType vecFieldType = new VectorType(dimension, new FloatType());

        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.95f, 0.1f},
                    new float[] {0.1f, 0.95f},
                    new float[] {0.98f, 0.05f},
                    new float[] {0.0f, 1.0f},
                    new float[] {0.05f, 0.98f}
                };

        Path vecIndexPath = new Path(indexPath, "vector_type");
        GlobalIndexFileWriter fileWriter = createFileWriter(vecIndexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vecFieldType, indexOptions);

        // Write using BinaryVector (InternalVector)
        for (int i = 0; i < vectors.length; i++) {
            writer.write(BinaryVector.fromPrimitiveArray(vectors[i]), i);
        }

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vecFieldType, indexOptions, executor)) {
            VectorSearch vectorSearch = new VectorSearch(vectors[0], 3, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult)
                            reader.visitVectorSearch(vectorSearch).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(3);
            assertThat(result.results().contains(0L)).isTrue();
            assertThat(result.results().contains(3L)).isTrue();
        }
    }

    @Test
    public void testVectorTypeWithFloatArrayWrite() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);
        DataType vecFieldType = new VectorType(dimension, new FloatType());

        Path vecIndexPath = new Path(indexPath, "vector_type_float");
        GlobalIndexFileWriter fileWriter = createFileWriter(vecIndexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vecFieldType, indexOptions);

        // Write using raw float[] with VectorType field type
        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.0f, 1.0f},
                    new float[] {0.7f, 0.7f}
                };
        for (int i = 0; i < vectors.length; i++) {
            writer.write(vectors[i], i);
        }

        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);
    }

    @Test
    public void testVectorTypeRejectsNonFloatElement() {
        DataType intVecType = new VectorType(2, new IntType());
        Options options = createDefaultOptions(2);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);

        assertThatThrownBy(
                        () ->
                                new LuminaVectorGlobalIndexWriter(
                                        fileWriter, intVecType, indexOptions))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("float vector");
    }

    @Test
    public void testNullVectorSkipWithCorrectIds() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        // [vec0, null, vec2, null, null, vec5]
        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.1f, 0.95f},
                    new float[] {0.0f, 1.0f}
                };

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        writer.write(vectors[0], 0); // row 0
        writer.write(null, 1); // row 1 - null
        writer.write(vectors[1], 2); // row 2
        writer.write(null, 3); // row 3 - null
        writer.write(null, 4); // row 4 - null
        writer.write(vectors[2], 5); // row 5

        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);
        assertThat(results.get(0).rowCount()).isEqualTo(6);

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            // Search for vec0=(1,0), should find ID=0
            VectorSearch vectorSearch = new VectorSearch(vectors[0], 3, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult)
                            reader.visitVectorSearch(vectorSearch).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(3);
            // IDs should be {0, 2, 5} - shard-relative with null gaps
            assertThat(result.results().contains(0L)).isTrue();
            assertThat(result.results().contains(2L)).isTrue();
            assertThat(result.results().contains(5L)).isTrue();
            // IDs at null positions must NOT appear
            assertThat(result.results().contains(1L)).isFalse();
            assertThat(result.results().contains(3L)).isFalse();
            assertThat(result.results().contains(4L)).isFalse();
        }
    }

    @Test
    public void testAllNullReturnsEmpty() {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        writer.write(null, 0);
        writer.write(null, 1);
        writer.write(null, 2);

        List<ResultEntry> results = writer.finish();
        assertThat(results).isEmpty();
    }

    @Test
    public void testNullGapWithPreFilter() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        // [vec0, null, vec2, vec3, null, vec5]
        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.95f, 0.1f},
                    new float[] {0.9f, 0.2f},
                    new float[] {0.0f, 1.0f}
                };

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        writer.write(vectors[0], 0); // row 0
        writer.write(null, 1); // row 1 - null
        writer.write(vectors[1], 2); // row 2
        writer.write(vectors[2], 3); // row 3
        writer.write(null, 4); // row 4 - null
        writer.write(vectors[3], 5); // row 5

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            // Pre-filter includes null gap IDs {1, 4} and valid ID {2}
            RoaringNavigableMap64 filter = new RoaringNavigableMap64();
            filter.add(1L); // null position - should not match
            filter.add(2L); // valid vector
            filter.add(4L); // null position - should not match
            VectorSearch search =
                    new VectorSearch(vectors[0], 3, fieldName).withIncludeRowIds(filter);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult) reader.visitVectorSearch(search).join().get();
            // Only row 2 should be in results (rows 1 and 4 are null gaps)
            assertThat(result.results().getLongCardinality()).isEqualTo(1);
            assertThat(result.results().contains(2L)).isTrue();
            assertThat(result.results().contains(1L)).isFalse();
            assertThat(result.results().contains(4L)).isFalse();
        }
    }

    @Test
    public void testBuildDoesNotChangeExecutorThreadCountEnv() throws IOException {
        String envName = "LUMINA_EXECUTOR_THREAD_COUNT";
        String before = System.getenv(envName);
        Options options = createDefaultOptions(2);
        options.setInteger(
                LuminaVectorIndexOptions.DISKANN_BUILD_THREAD_COUNT.key(),
                "7".equals(before) ? 8 : 7);

        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(
                        createFileWriter(indexPath),
                        vectorType,
                        new LuminaVectorIndexOptions(options));
        writer.write(new float[] {1.0f, 0.0f}, 0);
        assertThat(writer.finish()).hasSize(1);

        assertThat(System.getenv(envName)).isEqualTo(before);
    }

    @Test
    public void testNullAtStart() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        writer.write(null, 0); // row 0 - null
        writer.write(new float[] {1.0f, 0.0f}, 1); // row 1

        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);
        assertThat(results.get(0).rowCount()).isEqualTo(2);

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            VectorSearch search = new VectorSearch(new float[] {1.0f, 0.0f}, 1, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult) reader.visitVectorSearch(search).join().get();
            assertThat(result.results().contains(1L)).isTrue();
            assertThat(result.results().contains(0L)).isFalse();
        }
    }

    @Test
    public void testNullAtEnd() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        writer.write(new float[] {1.0f, 0.0f}, 0); // row 0
        writer.write(null, 1); // row 1 - null

        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);
        assertThat(results.get(0).rowCount()).isEqualTo(2);

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            VectorSearch search = new VectorSearch(new float[] {1.0f, 0.0f}, 1, fieldName);
            LuminaScoredGlobalIndexResult result =
                    (LuminaScoredGlobalIndexResult) reader.visitVectorSearch(search).join().get();
            assertThat(result.results().contains(0L)).isTrue();
            assertThat(result.results().contains(1L)).isFalse();
        }
    }

    @Test
    public void testNanInVectorRejected() {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        assertThatThrownBy(() -> writer.write(new float[] {1.0f, Float.NaN}, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rowId=0")
                .hasMessageContaining("index=1")
                .hasMessageContaining("NaN");
    }

    @Test
    public void testInfinityInVectorRejected() {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        writer.write(null, 0); // row 0 - null
        assertThatThrownBy(() -> writer.write(new float[] {Float.POSITIVE_INFINITY, 0.0f}, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rowId=1")
                .hasMessageContaining("index=0")
                .hasMessageContaining("Infinity");

        assertThatThrownBy(() -> writer.write(new float[] {0.0f, Float.NEGATIVE_INFINITY}, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rowId=1")
                .hasMessageContaining("index=1")
                .hasMessageContaining("-Infinity");
    }

    @Test
    public void testBatchVectorSearch() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.95f, 0.1f},
                    new float[] {0.1f, 0.95f},
                    new float[] {0.98f, 0.05f},
                    new float[] {0.0f, 1.0f},
                    new float[] {0.05f, 0.98f}
                };

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);
        writeVectors(writer, vectors);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            float[][] queryVectors =
                    new float[][] {
                        new float[] {1.0f, 0.0f},
                        new float[] {0.0f, 1.0f},
                        new float[] {0.7f, 0.7f}
                    };
            BatchVectorSearch batchSearch = new BatchVectorSearch(queryVectors, 2, fieldName);
            List<Optional<ScoredGlobalIndexResult>> batchResults =
                    reader.visitBatchVectorSearch(batchSearch).join();

            assertThat(batchResults).hasSize(3);

            assertThat(batchResults.get(0)).isPresent();
            assertThat(batchResults.get(0).get().results().contains(0L)).isTrue();
            assertThat(batchResults.get(0).get().results().contains(3L)).isTrue();

            assertThat(batchResults.get(1)).isPresent();
            assertThat(batchResults.get(1).get().results().contains(4L)).isTrue();
            assertThat(batchResults.get(1).get().results().contains(5L)).isTrue();

            assertThat(batchResults.get(2)).isPresent();
            assertThat(batchResults.get(2).get().results().getLongCardinality()).isEqualTo(2);
        }
    }

    @Test
    public void testBatchVectorSearchWithFilter() throws IOException {
        int dimension = 2;
        Options options = createDefaultOptions(dimension);

        float[][] vectors =
                new float[][] {
                    new float[] {1.0f, 0.0f},
                    new float[] {0.95f, 0.1f},
                    new float[] {0.1f, 0.95f},
                    new float[] {0.0f, 1.0f},
                };

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);
        writeVectors(writer, vectors);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            float[][] queryVectors =
                    new float[][] {new float[] {1.0f, 0.0f}, new float[] {0.0f, 1.0f}};

            RoaringNavigableMap64 filter = new RoaringNavigableMap64();
            filter.add(1L);
            filter.add(2L);

            BatchVectorSearch batchSearch =
                    new BatchVectorSearch(queryVectors, 2, fieldName).withIncludeRowIds(filter);
            List<Optional<ScoredGlobalIndexResult>> batchResults =
                    reader.visitBatchVectorSearch(batchSearch).join();

            assertThat(batchResults).hasSize(2);

            assertThat(batchResults.get(0)).isPresent();
            assertThat(batchResults.get(0).get().results().contains(1L)).isTrue();

            assertThat(batchResults.get(1)).isPresent();
            assertThat(batchResults.get(1).get().results().contains(2L)).isTrue();
        }
    }

    @Test
    public void testBatchConsistentWithSingle() throws IOException {
        int dimension = 32;
        int numVectors = 100;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        List<float[]> testVectors = generateRandomVectors(numVectors, dimension);
        writeVectors(writer, testVectors);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            float[][] queryVectors =
                    new float[][] {testVectors.get(10), testVectors.get(50), testVectors.get(90)};
            int limit = 5;

            BatchVectorSearch batchSearch = new BatchVectorSearch(queryVectors, limit, fieldName);
            List<Optional<ScoredGlobalIndexResult>> batchResults =
                    reader.visitBatchVectorSearch(batchSearch).join();

            for (int i = 0; i < queryVectors.length; i++) {
                VectorSearch singleSearch = new VectorSearch(queryVectors[i], limit, fieldName);
                Optional<ScoredGlobalIndexResult> singleResult =
                        reader.visitVectorSearch(singleSearch).join();

                assertThat(batchResults.get(i).isPresent()).isEqualTo(singleResult.isPresent());
                if (singleResult.isPresent()) {
                    assertThat(batchResults.get(i).get().results().getIntCardinality())
                            .isEqualTo(singleResult.get().results().getIntCardinality());
                    for (long rowId : singleResult.get().results()) {
                        assertThat(batchResults.get(i).get().results().contains(rowId)).isTrue();
                    }
                }
            }
        }
    }

    @Test
    public void testBatchVectorSearchAppliesQueryOptions() throws IOException {
        int dimension = 32;
        int numVectors = 100;
        Options options = createDefaultOptions(dimension);

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        LuminaVectorIndexOptions indexOptions = new LuminaVectorIndexOptions(options);
        LuminaVectorGlobalIndexWriter writer =
                new LuminaVectorGlobalIndexWriter(fileWriter, vectorType, indexOptions);

        List<float[]> testVectors = generateRandomVectors(numVectors, dimension);
        writeVectors(writer, testVectors);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);

        GlobalIndexFileReader fileReader = createFileReader();
        try (LuminaVectorGlobalIndexReader reader =
                new LuminaVectorGlobalIndexReader(
                        fileReader, metas, vectorType, indexOptions, executor)) {
            float[][] queryVectors =
                    new float[][] {testVectors.get(10), testVectors.get(50), testVectors.get(90)};
            int limit = 20;

            // A query option must reach the native batch call as it does for single search;
            // if the batch path dropped it, this batch-vs-single equality would break.
            Map<String, String> queryOptions =
                    Collections.singletonMap("diskann.search.list_size", "1");

            BatchVectorSearch batchSearch =
                    new BatchVectorSearch(queryVectors, limit, fieldName, queryOptions);
            List<Optional<ScoredGlobalIndexResult>> batchResults =
                    reader.visitBatchVectorSearch(batchSearch).join();

            for (int i = 0; i < queryVectors.length; i++) {
                VectorSearch singleSearch =
                        new VectorSearch(queryVectors[i], limit, fieldName, queryOptions);
                Optional<ScoredGlobalIndexResult> singleResult =
                        reader.visitVectorSearch(singleSearch).join();

                assertThat(batchResults.get(i).isPresent()).isEqualTo(singleResult.isPresent());
                if (singleResult.isPresent()) {
                    assertThat(batchResults.get(i).get().results().getIntCardinality())
                            .isEqualTo(singleResult.get().results().getIntCardinality());
                    for (long rowId : singleResult.get().results()) {
                        assertThat(batchResults.get(i).get().results().contains(rowId)).isTrue();
                    }
                }
            }
        }
    }

    private Options createDefaultOptions(int dimension) {
        Options options = new Options();
        options.setInteger(LuminaVectorIndexOptions.DIMENSION.key(), dimension);
        options.setString(LuminaVectorIndexOptions.DISTANCE_METRIC.key(), "l2");
        return options;
    }

    private void writeVectors(LuminaVectorGlobalIndexWriter writer, List<float[]> vectors) {
        for (int i = 0; i < vectors.size(); i++) {
            writer.write(vectors.get(i), i);
        }
    }

    private void writeVectors(LuminaVectorGlobalIndexWriter writer, float[][] vectors) {
        for (int i = 0; i < vectors.length; i++) {
            writer.write(vectors[i], i);
        }
    }

    private List<float[]> generateRandomVectors(int count, int dimension) {
        Random random = new Random(42);
        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            float[] vector = new float[dimension];
            for (int j = 0; j < dimension; j++) {
                vector[j] = random.nextFloat() * 2 - 1;
            }
            float norm = 0;
            for (float v : vector) {
                norm += v * v;
            }
            norm = (float) Math.sqrt(norm);
            if (norm > 0) {
                for (int m = 0; m < vector.length; m++) {
                    vector[m] /= norm;
                }
            }
            vectors.add(vector);
        }
        return vectors;
    }
}
