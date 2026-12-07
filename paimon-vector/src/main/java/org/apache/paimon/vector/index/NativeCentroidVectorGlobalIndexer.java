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
import org.apache.paimon.globalindex.CentroidVectorGlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.GlobalIndexWriter;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.VectorGlobalModelTrainer;
import org.apache.paimon.globalindex.VectorTrainingModel;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.index.vector.CentroidRouter;
import org.apache.paimon.index.vector.VectorIndexTrainer;
import org.apache.paimon.index.vector.VectorIndexTraining;
import org.apache.paimon.types.DataType;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Outer centroid routing with an independently trained native index in each populated shard. */
final class NativeCentroidVectorGlobalIndexer extends NativeVectorGlobalIndexer
        implements CentroidVectorGlobalIndexer {

    private static final Pattern METRIC_WHITESPACE = Pattern.compile("(?U)\\A\\s+|\\s+\\z");

    private final String buildMetric;

    NativeCentroidVectorGlobalIndexer(
            DataType fieldType,
            Map<String, String> options,
            String identifier,
            double trainSampleRatio) {
        super(fieldType, options, identifier, trainSampleRatio);
        // Native metric parsing trims Unicode whitespace, including non-breaking spaces.
        this.buildMetric = METRIC_WHITESPACE.matcher(super.metric()).replaceAll("");
    }

    @Override
    public String metric() {
        return buildMetric;
    }

    private Map<String, String> buildOptions() {
        Map<String, String> build = new LinkedHashMap<>(options);
        build.put("metric", buildMetric);
        return build;
    }

    @Override
    public GlobalIndexWriter createWriter(GlobalIndexFileWriter fileWriter) {
        throw new UnsupportedOperationException(
                "Centroid indexes require a routed, distributed build.");
    }

    @Override
    public ResultEntry writeRoutingModel(GlobalIndexFileWriter io, String filePath, byte[] payload)
            throws IOException {
        checkArgument(
                "l2".equals(buildMetric)
                        || "cosine".equals(buildMetric)
                        || "inner_product".equals(buildMetric),
                "Unsupported distance metric: %s",
                buildMetric);
        try (OutputStream out = io.newOutputStream(filePath)) {
            out.write(payload);
        }
        return new ResultEntry(filePath, 0, metric().getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public byte[] readRoutingModel(GlobalIndexFileReader io, CentroidIndexFile file)
            throws IOException {
        if (file.nlist() == 0) {
            return new byte[0];
        }
        try (SeekableInputStream input = io.getInputStream(file)) {
            return VectorTrainingModelIO.read(input, file.fileSize());
        }
    }

    @Override
    public CentroidVectorGlobalIndexer forRoutingModel(byte[] payload, byte[] modelMetadata) {
        Map<String, String> bound = new LinkedHashMap<>(options);
        bound.put("metric", new String(modelMetadata, StandardCharsets.UTF_8));
        if (payload.length > 0) {
            // The native header stores the dimension directly after the eight-byte magic.
            int dimension = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN).getInt(8);
            bound.put("dimension", Integer.toString(dimension));
        }
        return new NativeCentroidVectorGlobalIndexer(
                fieldType, bound, identifier, trainSampleRatio);
    }

    static String storedMetric(List<GlobalIndexIOMeta> files) {
        for (GlobalIndexIOMeta file : files) {
            if (file instanceof CentroidIndexFile && ((CentroidIndexFile) file).routingModel()) {
                return routingMetric((CentroidIndexFile) file);
            }
        }
        throw new IllegalArgumentException("Missing centroid routing model.");
    }

    static String routingMetric(CentroidIndexFile router) {
        byte[] metric = router.metadata();
        checkArgument(metric != null && metric.length > 0, "Missing centroid routing metric.");
        return new String(metric, StandardCharsets.UTF_8);
    }

    @Override
    public long[] planGlobalTrainingSample(long vectorCount) {
        long candidates =
                NativeVectorGlobalIndexWriter.trainingCandidateCount(vectorCount, trainSampleRatio);
        if (candidates == 0) {
            throw new IllegalArgumentException(
                    "Cannot train a centroid model without non-null vectors.");
        }
        try (VectorIndexTrainer trainer = createCoarseTrainer(vectorCount)) {
            long[] positions = trainer.planTrainingSample(candidates);
            for (int i = 0; i < positions.length; i++) {
                positions[i] =
                        NativeVectorGlobalIndexWriter.sampleIndex(
                                positions[i], vectorCount, candidates);
            }
            return positions;
        }
    }

    VectorIndexTrainer createCoarseTrainer(long vectorCount) {
        Map<String, String> coarse = new LinkedHashMap<>();
        coarse.put("index.type", "ivf_flat");
        coarse.put("dimension", options.get("dimension"));
        coarse.put("metric", buildMetric);
        coarse.put("ivf.coarse-assignment", "exact");
        coarse.put("nlist", options.getOrDefault("centroid.nlist", "auto"));
        coarse.put(
                "expected-vector-count",
                options.getOrDefault("expected-vector-count", Long.toString(vectorCount)));
        if (options.containsKey("ivf.train.max-points-per-centroid")) {
            coarse.put(
                    "ivf.train.max-points-per-centroid",
                    options.get("ivf.train.max-points-per-centroid"));
        }
        return VectorIndexTrainer.create(coarse);
    }

    @Override
    public GlobalIndexSingleColumnWriter createCentroidWriter(GlobalIndexFileWriter fileWriter) {
        Map<String, String> local = buildOptions();
        if ("diskann".equals(identifier)) {
            local.remove("nlist");
            local.remove("ivf.train.max-points-per-centroid");
        }
        local.remove("centroid.nlist");
        local.remove("expected-vector-count");
        return new NativeVectorGlobalIndexWriter(
                fileWriter, fieldType, local, identifier, trainSampleRatio, true);
    }

    @Override
    public VectorTrainingModel trainGlobalModel(long vectorCount, Iterator<TrainingBatch> batches) {
        try (VectorIndexTrainer trainer = createCoarseTrainer(vectorCount)) {
            while (batches.hasNext()) {
                TrainingBatch batch = batches.next();
                trainer.addTrainingVectors(batch.vectors, batch.count);
            }
            try (VectorIndexTraining coarse = trainer.finishTraining()) {
                return new NativeVectorTrainingModel(CentroidRouter.fromTraining(coarse));
            }
        }
    }

    @Override
    public VectorGlobalModelTrainer createGlobalModelTrainer() {
        return new NativeVectorGlobalModelTrainer(
                fieldType, buildOptions(), trainSampleRatio, identifier, this);
    }

    @Override
    public VectorTrainingModel restoreTrainingModel(byte[] payload) {
        return new NativeVectorTrainingModel(CentroidRouter.deserialize(payload));
    }
}
