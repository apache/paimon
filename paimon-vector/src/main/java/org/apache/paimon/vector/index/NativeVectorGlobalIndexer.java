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

import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexWriter;
import org.apache.paimon.globalindex.VectorGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.index.vector.VectorIndexReader;
import org.apache.paimon.types.DataType;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;

/** Native vector global indexer backed by paimon-vector-index-java. */
public class NativeVectorGlobalIndexer implements VectorGlobalIndexer {

    static final String DEFAULT_METRIC = "inner_product";

    final DataType fieldType;
    final Map<String, String> options;
    final String identifier;
    final double trainSampleRatio;

    public NativeVectorGlobalIndexer(
            DataType fieldType, Map<String, String> options, String identifier) {
        this(
                fieldType,
                options,
                identifier,
                NativeVectorGlobalIndexerFactory.DEFAULT_TRAIN_SAMPLE_RATIO);
    }

    public NativeVectorGlobalIndexer(
            DataType fieldType,
            Map<String, String> options,
            String identifier,
            double trainSampleRatio) {
        this.fieldType = fieldType;
        this.options = Objects.requireNonNull(options, "options must not be null");
        this.identifier = Objects.requireNonNull(identifier, "identifier must not be null");
        if (Double.isNaN(trainSampleRatio)
                || Double.isInfinite(trainSampleRatio)
                || trainSampleRatio <= 0
                || trainSampleRatio > 1) {
            throw new IllegalArgumentException(
                    "trainSampleRatio must be greater than 0 and less than or equal to 1: "
                            + trainSampleRatio);
        }
        this.trainSampleRatio = trainSampleRatio;
    }

    /** Normalize nonzero vectors before native cosine computes their squared norm in float. */
    static void normalizeCosine(float[] source, float[] target) {
        double squared = 0;
        for (float coordinate : source) {
            squared += (double) coordinate * coordinate;
        }
        double scale = squared == 0 ? 1 : 1 / Math.sqrt(squared);
        for (int i = 0; i < source.length; i++) {
            target[i] = (float) (source[i] * scale);
        }
    }

    static float[][] prescaleCosineQueries(float[][] vectors) {
        float[][] prepared = new float[vectors.length][];
        for (int i = 0; i < vectors.length; i++) {
            prepared[i] = prescaleCosineQuery(vectors[i]);
        }
        return prepared;
    }

    static float[] prescaleCosineQuery(float[] vector) {
        double squaredNorm = 0;
        for (float coordinate : vector) {
            squaredNorm += (double) coordinate * coordinate;
        }
        if (squaredNorm == 0 || !Double.isFinite(squaredNorm)) {
            return vector;
        }

        // Leave room for rounding when the SDK accumulates the squared norm in float.
        double maxSafeSquaredNorm =
                Float.MAX_VALUE / (1.0 + (vector.length + 1.0) * Math.ulp(1.0F));
        if (squaredNorm >= Float.MIN_NORMAL && squaredNorm <= maxSafeSquaredNorm) {
            return vector;
        }

        // A power-of-two scale puts the squared norm in [1, 4). The SDK normalizes the result.
        int shift = -Math.floorDiv(Math.getExponent(squaredNorm), 2);
        float[] scaled = new float[vector.length];
        for (int i = 0; i < vector.length; i++) {
            scaled[i] = Math.scalb(vector[i], shift);
        }
        return scaled;
    }

    @Override
    public GlobalIndexWriter createWriter(GlobalIndexFileWriter fileWriter) {
        return new NativeVectorGlobalIndexWriter(
                fileWriter, fieldType, options, identifier, trainSampleRatio);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            List<Range> rowRanges,
            ExecutorService executor) {
        if (!files.isEmpty() && files.get(0) instanceof CentroidIndexFile) {
            return new NativeCentroidRoutedIndexReader(
                    fileReader, files, fieldType, executor, identifier);
        }
        return new NativeVectorGlobalIndexReader(
                fileReader, files, fieldType, executor, identifier, totalRowCount);
    }

    @Override
    @Nullable
    public String metadataMetric(List<GlobalIndexIOMeta> files) {
        if (files.isEmpty()) {
            return null;
        }
        GlobalIndexIOMeta first = files.get(0);
        if (first instanceof CentroidIndexFile) {
            return NativeCentroidVectorGlobalIndexer.storedMetric(files);
        }
        return VectorIndexMeta.read(first.metadata()).metric();
    }

    @Override
    public NativeVectorGlobalIndexer forRead(
            GlobalIndexFileReader reader, List<GlobalIndexIOMeta> files) {
        if (files.isEmpty()) {
            return this;
        }
        String metric = metadataMetric(files);
        if (metric == null) {
            GlobalIndexIOMeta first = files.get(0);
            try (SeekableInputStream in = reader.getInputStream(first);
                    VectorIndexReader nativeReader =
                            new VectorIndexReader(
                                    new NativeVectorGlobalIndexReader
                                            .SeekableStreamVectorIndexInput(in))) {
                metric = nativeReader.metadata().metric();
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to read metric from " + first.filePath(), e);
            }
        }
        Map<String, String> bound = new LinkedHashMap<>(options);
        bound.put("metric", metric);
        return new NativeVectorGlobalIndexer(fieldType, bound, identifier, trainSampleRatio);
    }

    @Override
    public String metric() {
        return options.getOrDefault("metric", DEFAULT_METRIC);
    }
}
