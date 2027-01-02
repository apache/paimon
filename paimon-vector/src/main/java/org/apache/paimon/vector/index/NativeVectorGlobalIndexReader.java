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

import org.apache.paimon.fs.FileRange;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.VectoredReadUtils;
import org.apache.paimon.fs.VectoredReadable;
import org.apache.paimon.globalindex.AbstractVectorGlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.index.vector.VectorDistanceBand;
import org.apache.paimon.index.vector.VectorIndexInput;
import org.apache.paimon.index.vector.VectorIndexMetadata;
import org.apache.paimon.index.vector.VectorIndexReader;
import org.apache.paimon.index.vector.VectorRangeSearchParams;
import org.apache.paimon.index.vector.VectorSearchBatchResult;
import org.apache.paimon.index.vector.VectorSearchParams;
import org.apache.paimon.index.vector.VectorSearchResult;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.BatchVectorSearch;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Vector global index reader using paimon-vector-index-java.
 *
 * <p>Each shard has exactly one vector index file. The reader lazily opens the index and performs
 * vector similarity search.
 */
public class NativeVectorGlobalIndexReader extends AbstractVectorGlobalIndexReader {

    static final int JOINT_INNER_PROBES = 16;
    // 64K native hits occupy 768 KiB of row IDs and distances before JNI copies.
    private static final int MAX_RETRY_HITS = 64 * 1024;
    private static final String NPROBE_PARAMETER = "ivf.nprobe";
    private static final String L_SEARCH_PARAMETER = "diskann.l_search";
    private static final String MAX_INITIAL_FILTER_EXPANSION_FACTOR_PARAMETER =
            "ivf.max_initial_filter_expansion_factor";
    private static final String IVF_PQ_BATCH_TABLE_REUSE_PARAMETER = "ivf_pq.batch_table_reuse";
    private static final String IVF_PQ_BATCH_TABLE_REUSE_MAX_BYTES_PARAMETER =
            "ivf_pq.batch_table_reuse.max_bytes";
    private static final int VECTOR_INDEX_MIN_SEEK_FOR_VECTOR_READS = 16 * 1024;
    private static final int VECTOR_INDEX_PARALLELISM_FOR_VECTOR_READS = 32;

    private final GlobalIndexIOMeta ioMeta;
    private final GlobalIndexFileReader fileReader;
    private final DataType fieldType;
    private final ExecutorService executor;
    private final String expectedIndexType;
    private final boolean multiVector;
    private final long totalRowCount;

    private volatile VectorIndexMetadata nativeMeta;
    private volatile VectorIndexReader vectorReader;
    private volatile SeekableInputStream openStream;

    public NativeVectorGlobalIndexReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> ioMetas,
            DataType fieldType,
            ExecutorService executor) {
        this(fileReader, ioMetas, fieldType, executor, null, -1);
    }

    NativeVectorGlobalIndexReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> ioMetas,
            DataType fieldType,
            ExecutorService executor,
            String expectedIndexType) {
        this(fileReader, ioMetas, fieldType, executor, expectedIndexType, -1);
    }

    NativeVectorGlobalIndexReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> ioMetas,
            DataType fieldType,
            ExecutorService executor,
            String expectedIndexType,
            long totalRowCount) {
        checkArgument(ioMetas.size() == 1, "Expected exactly one index file per shard");
        this.executor = executor;
        this.fileReader = fileReader;
        this.ioMeta = ioMetas.get(0);
        this.fieldType = fieldType;
        this.expectedIndexType = expectedIndexType;
        this.multiVector = VectorIndexUtils.isMultiVector(fieldType);
        this.totalRowCount = totalRowCount;
    }

    @Override
    public boolean visitBatchVectorRangeSearch(
            BatchVectorRangeSearch search, BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        return visitBatchVectorRangeSearch(
                search, new RangeQueries(search.vectors()), null, consumer);
    }

    boolean visitBatchVectorRangeSearch(
            BatchVectorRangeSearch search,
            RangeQueries queries,
            @Nullable byte[] filterBytes,
            BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        return searchRange(search, queries, filterBytes, null, consumer::accept);
    }

    @Override
    public boolean visitBatchVectorRangeSearchWithDistances(
            BatchVectorRangeSearch search,
            String metric,
            BatchVectorRangeSearch.DistanceConsumer consumer)
            throws IOException {
        checkArgument(metric != null, "Distance metric must be set.");
        return searchRange(search, new RangeQueries(search.vectors()), null, metric, consumer);
    }

    // A null distance metric requests the original scored results, including for routed shards.
    private boolean searchRange(
            BatchVectorRangeSearch search,
            RangeQueries queries,
            @Nullable byte[] filterBytes,
            @Nullable String distanceMetric,
            BatchVectorRangeSearch.DistanceConsumer consumer)
            throws IOException {
        if (multiVector) {
            return false;
        }
        RoaringNavigableMap64 filter = search.includeRowIds();
        if (ioMeta.rowCount() == 0 || (filter != null && filter.isEmpty())) {
            return true;
        }
        ensureLoaded();
        if (!vectorReader.supportsRangeSearch()) {
            return false;
        }
        String metric = nativeMeta.metric();
        checkArgument(
                distanceMetric == null || metric.equals(distanceMetric),
                "Index metric %s differs from requested distance metric %s.",
                metric,
                distanceMetric);
        VectorDistanceRange distanceRange = search.distanceRange();
        VectorDistanceBand band = rawDistanceBand(metric, distanceRange);
        if (band == null) {
            return true;
        }
        float[] packed = queries.pack(this);
        Integer nprobe = intParameter(search.options(), NPROBE_PARAMETER);
        Integer lSearch = intParameter(search.options(), L_SEARCH_PARAMETER);
        VectorRangeSearchParams params;
        if ("diskann".equals(nativeMeta.indexType())) {
            checkArgument(nprobe == null, "ivf.nprobe cannot be used for DiskANN range search.");
            params =
                    lSearch == null
                            ? VectorRangeSearchParams.diskAnn(band, 1).withExhaustive(true)
                            : VectorRangeSearchParams.diskAnn(band, lSearch);
        } else {
            checkArgument(lSearch == null, "diskann.l_search cannot be used for IVF range search.");
            params =
                    VectorRangeSearchParams.ivf(band, nprobe == null ? nativeMeta.nlist() : nprobe);
        }
        try {
            vectorReader.rangeSearchBatchConsume(
                    packed,
                    queries.vectors.length,
                    params,
                    BatchVectorRangeSearch.CHUNK_SIZE,
                    filterBytes != null ? filterBytes : filter == null ? null : filter.serialize(),
                    (query, labels, distances) -> {
                        int size = 0;
                        for (int i = 0; i < labels.length; i++) {
                            long id = labels[i];
                            checkArgument(id >= 0, "Negative vector range result row ID: %s.", id);
                            float rawDistance = distances[i];
                            if (!Float.isFinite(rawDistance)) {
                                throw new UncheckedIOException(
                                        new IOException(
                                                "Non-finite vector distance "
                                                        + rawDistance
                                                        + " computed for row "
                                                        + id));
                            }
                            float distance = rangeDistance(metric, rawDistance);
                            if (distanceRange.contains(distance)) {
                                labels[size] = id;
                                distances[size++] =
                                        distanceMetric == null
                                                ? convertDistanceToScore(rawDistance, metric)
                                                : distance;
                            }
                        }
                        if (size > 0) {
                            try {
                                consumer.accept(
                                        query,
                                        size == labels.length
                                                ? labels
                                                : Arrays.copyOf(labels, size),
                                        size == distances.length
                                                ? distances
                                                : Arrays.copyOf(distances, size));
                            } catch (IOException e) {
                                throw new UncheckedIOException(e);
                            }
                        }
                    });
        } catch (UncheckedIOException e) {
            throw e.getCause();
        } catch (RuntimeException e) {
            if (e.getClass() == RuntimeException.class
                    && e.getMessage() != null
                    && e.getMessage().startsWith("range search: ")) {
                throw new IOException(e.getMessage(), e);
            }
            throw e;
        }
        return true;
    }

    /** Converts the range to Native's half-open float band, or returns null for an empty band. */
    @Nullable
    static VectorDistanceBand rawDistanceBand(String metric, VectorDistanceRange distanceRange) {
        float domainMin = rangeDistance(metric, -Float.MAX_VALUE);
        float domainMax = rangeDistance(metric, Float.MAX_VALUE);
        Double min = distanceRange.minDistance();
        Double max = distanceRange.maxDistance();
        if ((min != null && min > domainMax) || (max != null && max < domainMin)) {
            return null;
        }
        // Omit a cut at a clamped endpoint to keep raw estimates that map to that endpoint.
        Float lower = null;
        if (min != null && min > domainMin) {
            float cut = min.floatValue();
            lower = cut >= min ? cut : Math.nextUp(cut);
        }
        Float upper = null;
        if (max != null && max < domainMax) {
            float cut = max.floatValue();
            upper = cut > max ? cut : Math.nextUp(cut);
        }
        if (lower != null && upper != null && lower >= upper) {
            return null;
        }
        return VectorDistanceBand.fromRaw(metric, lower, upper);
    }

    private static float rangeDistance(String metric, float rawDistance) {
        if ("l2".equals(metric)) {
            return Math.max(0F, rawDistance);
        }
        if ("cosine".equals(metric)) {
            return Math.max(0F, Math.min(2F, rawDistance));
        }
        return rawDistance;
    }

    @Override
    public CompletableFuture<Optional<ScoredGlobalIndexResult>> visitVectorSearch(
            VectorSearch vectorSearch) {
        RoaringNavigableMap64 filter = vectorSearch.includeRowIds();
        // An empty shard-local filter rules out every row before we open the index file.
        if (ioMeta.rowCount() == 0 || (filter != null && filter.isEmpty())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return CompletableFuture.supplyAsync(() -> searchShard(vectorSearch), executor);
    }

    private Optional<ScoredGlobalIndexResult> searchShard(VectorSearch query) {
        try {
            ensureLoaded();
            SearchScope scope = SearchScope.of(query.includeRowIds(), query.limit());
            return Optional.ofNullable(
                    multiVector ? searchRows(query, scope) : search(query, false, scope));
        } catch (IOException e) {
            throw new RuntimeException(
                    String.format(
                            "Failed vector index search: field=%s, limit=%d",
                            query.fieldName(), query.limit()),
                    e);
        }
    }

    @Override
    public CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> visitBatchVectorSearch(
            BatchVectorSearch batch) {
        RoaringNavigableMap64 filter = batch.includeRowIds();
        // All queries share this shard-local filter, so the whole batch can skip the file.
        if (ioMeta.rowCount() == 0 || (filter != null && filter.isEmpty())) {
            return CompletableFuture.completedFuture(
                    Collections.nCopies(batch.vectorCount(), Optional.empty()));
        }
        return CompletableFuture.supplyAsync(
                () ->
                        searchShardBatch(
                                batch, false, SearchScope.of(batch.includeRowIds(), batch.limit())),
                executor);
    }

    List<Optional<ScoredGlobalIndexResult>> searchShardBatch(
            BatchVectorSearch batch, boolean joint, SearchScope scope) {
        if (ioMeta.rowCount() == 0) {
            return Collections.nCopies(batch.vectorCount(), Optional.empty());
        }
        try {
            ensureLoaded();
            if (multiVector) {
                List<Optional<ScoredGlobalIndexResult>> results =
                        new ArrayList<>(batch.vectorCount());
                for (int i = 0; i < batch.vectorCount(); i++) {
                    results.add(Optional.ofNullable(searchRows(batch.forIndex(i), scope)));
                }
                return results;
            }
            return searchBatch(batch, joint, scope);
        } catch (IOException e) {
            throw new RuntimeException(
                    String.format(
                            "Failed batch vector index search: field=%s, limit=%d, vectorCount=%d",
                            batch.fieldName(), batch.limit(), batch.vectorCount()),
                    e);
        }
    }

    private List<Optional<ScoredGlobalIndexResult>> searchBatch(
            BatchVectorSearch batchVectorSearch, boolean joint, SearchScope scope)
            throws IOException {
        int n = batchVectorSearch.vectorCount();
        // Single vector: reuse the scalar path; no batching benefit.
        if (n == 1) {
            List<Optional<ScoredGlobalIndexResult>> results = new ArrayList<>(1);
            results.add(Optional.ofNullable(search(batchVectorSearch.forIndex(0), joint, scope)));
            return results;
        }

        float[][] vectors = batchVectorSearch.vectors();
        for (float[] vector : vectors) {
            validateSearchVector(vector);
        }
        int dim = nativeMeta.dimension();
        String metric = nativeMeta.metric();

        if (scope.effectiveK == 0) {
            return emptyResults(n);
        }
        VectorSearchParams searchParams =
                batchSearchParams(
                        shardOptions(batchVectorSearch.options(), joint), scope.effectiveK);

        // Flatten query vectors into one contiguous array for a single native call.
        float[] queries = new float[n * dim];
        for (int i = 0; i < n; i++) {
            System.arraycopy(vectors[i], 0, queries, i * dim, dim);
        }

        VectorSearchBatchResult batchResult =
                scope.filterBytes != null
                        ? vectorReader.searchBatch(queries, n, searchParams, scope.filterBytes)
                        : vectorReader.searchBatch(queries, n, searchParams);

        // result i corresponds to vectors[i], matching input order.
        List<Optional<ScoredGlobalIndexResult>> results = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            Optional<ScoredGlobalIndexResult> found =
                    buildScoredResult(
                            batchResult.idsForQuery(i),
                            topKDistances(batchResult.distancesForQuery(i)),
                            metric);
            if (joint && incomplete(found, batchVectorSearch.limit())) {
                found = Optional.ofNullable(search(batchVectorSearch.forIndex(i), false, scope));
            }
            results.add(found);
        }
        return results;
    }

    private ScoredGlobalIndexResult search(
            VectorSearch vectorSearch, boolean joint, SearchScope scope) throws IOException {
        validateSearchVector(vectorSearch.vector());
        float[] queryVector = vectorSearch.vector().clone();
        int limit = vectorSearch.limit();
        String metric = nativeMeta.metric();

        if (scope.effectiveK == 0) {
            return null;
        }
        Map<String, String> options =
                shardOptions(vectorSearch.options(), joint && scope.filterBytes == null);
        VectorSearchResult result =
                searchVector(
                        queryVector, searchParams(options, scope.effectiveK), scope.filterBytes);

        Optional<ScoredGlobalIndexResult> found =
                buildScoredResult(result.ids(), topKDistances(result.distances()), metric);
        return joint && incomplete(found, limit)
                ? search(vectorSearch, false, scope)
                : found.orElse(null);
    }

    private ScoredGlobalIndexResult searchRows(VectorSearch query, SearchScope scope)
            throws IOException {
        validateSearchVector(query.vector());

        RoaringNavigableMap64 remaining = query.includeRowIds();
        long vectors = nativeMeta.totalVectors();
        int requested = (int) Math.min(scope.effectiveK, vectors);
        if (requested == 0) {
            return null;
        }
        float[] normalized = new float[query.vector().length];
        NativeVectorGlobalIndexer.normalizeCosine(query.vector(), normalized);
        byte[] filter = scope.filterBytes;
        Map<Long, Float> scores = new HashMap<>();
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        while (requested > 0) {
            VectorSearchParams params = searchParams(query.options(), requested);
            VectorSearchResult found = searchVector(normalized, params, filter);
            long[] ids = found.ids();
            float[] distances = found.distances();
            int previousRows = scores.size();
            int hits = 0;
            for (int i = 0; i < ids.length; i++) {
                if (ids[i] >= 0) {
                    rows.add(ids[i]);
                    scores.merge(ids[i], 1.0f - distances[i], Math::max);
                    hits++;
                }
            }
            // Automatic IVF may stop probing once it has as many hits as allowed row IDs.
            // Those hits can still include several embeddings from the same row.
            long expected =
                    remaining == null
                            ? requested
                            : Math.min(requested, remaining.getLongCardinality());
            if (scores.size() >= query.limit() || hits < expected || hits == vectors) {
                break;
            }
            // A full Roaring range needs a container per 65536 row IDs. For an unknown range
            // or one with fewer vectors than containers, widen the unfiltered search instead.
            if (remaining == null && (totalRowCount < 0 || (totalRowCount >>> 16) > vectors)) {
                int next = (int) Math.min(Math.min(vectors, Integer.MAX_VALUE), 2L * requested);
                if (next == requested) {
                    break;
                }
                requested = next;
                continue;
            }
            // Excluding a matching row skips all its vectors in the next search.
            if (remaining == query.includeRowIds()) {
                remaining = new RoaringNavigableMap64();
                if (query.includeRowIds() == null) {
                    remaining.addRange(new Range(0, totalRowCount - 1));
                } else {
                    remaining.or(query.includeRowIds());
                }
            }
            remaining.andNot(rows);
            long missing = Math.min(query.limit() - scores.size(), remaining.getLongCardinality());
            int added = scores.size() - previousRows;
            if (missing == 0 || added == 0) {
                break;
            }
            // Native top-K counts embeddings. Estimate the next page from the distinct rows
            // in this one, growing at most twofold and bounding temporary result arrays.
            long estimate = missing == 1 ? 1 : (missing * hits + added - 1) / added;
            long cap = Math.min(vectors, Math.max(query.limit(), MAX_RETRY_HITS));
            requested = (int) Math.min(estimate, Math.min(2L * requested, cap));
            filter = remaining.serialize();
        }
        if (scores.isEmpty()) {
            return null;
        }
        return ScoredGlobalIndexResult.create(rows, scores::get).topK(query.limit());
    }

    VectorSearchResult searchVector(
            float[] vector, VectorSearchParams params, @Nullable byte[] filter) {
        return filter == null
                ? vectorReader.search(vector, params)
                : vectorReader.search(vector, params, filter);
    }

    private static boolean incomplete(Optional<ScoredGlobalIndexResult> found, int limit) {
        return !found.isPresent() || found.get().results().getLongCardinality() < limit;
    }

    private static Map<String, String> shardOptions(Map<String, String> options, boolean joint) {
        if (!joint) {
            return options;
        }
        Map<String, String> widened = new HashMap<>(options);
        widened.put(NPROBE_PARAMETER, String.valueOf(JOINT_INNER_PROBES));
        return widened;
    }

    // Native IVF-PQ top-K search returns the squared L2 distance of normalized vectors for
    // cosine, which is twice the cosine distance returned by range search and other index types.
    private float[] topKDistances(float[] distances) {
        if (!"cosine".equals(nativeMeta.metric()) || !"ivf_pq".equals(nativeMeta.indexType())) {
            return distances;
        }
        float[] cosineDistances = new float[distances.length];
        for (int i = 0; i < distances.length; i++) {
            cosineDistances[i] = 0.5f * distances[i];
        }
        return cosineDistances;
    }

    static Optional<ScoredGlobalIndexResult> buildScoredResult(
            long[] ids, float[] distances, String metric) {
        if (ids.length == 0) {
            return Optional.empty();
        }

        RoaringNavigableMap64 resultBitmap = new RoaringNavigableMap64();
        HashMap<Long, Float> id2scores = new HashMap<>(ids.length);

        for (int i = 0; i < ids.length; i++) {
            long rowId = ids[i];
            if (rowId < 0) {
                continue;
            }
            float score = convertDistanceToScore(distances[i], metric);
            resultBitmap.add(rowId);
            id2scores.put(rowId, score);
        }

        if (resultBitmap.isEmpty()) {
            return Optional.empty();
        }

        return Optional.of(
                ScoredGlobalIndexResult.create(
                        resultBitmap,
                        rowId -> {
                            Float score = id2scores.get(rowId);
                            if (score == null) {
                                throw new IllegalArgumentException(
                                        "No score found for rowId: "
                                                + rowId
                                                + ". Only rowIds present in results() are valid.");
                            }
                            return score;
                        }));
    }

    private static List<Optional<ScoredGlobalIndexResult>> emptyResults(int n) {
        List<Optional<ScoredGlobalIndexResult>> results = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            results.add(Optional.empty());
        }
        return results;
    }

    /** Batch input shared by all shards that use the same queries. */
    static final class RangeQueries {
        private final float[][] vectors;
        private float[] packed;
        private int dimension;

        RangeQueries(float[][] vectors) {
            this.vectors = vectors;
        }

        float[][] vectors() {
            return vectors;
        }

        private float[] pack(NativeVectorGlobalIndexReader reader) {
            int shardDimension = reader.nativeMeta.dimension();
            if (packed == null) {
                float[] buffer = new float[Math.multiplyExact(vectors.length, shardDimension)];
                for (int i = 0; i < vectors.length; i++) {
                    float[] vector = vectors[i];
                    reader.validateSearchVector(vector);
                    System.arraycopy(vector, 0, buffer, i * shardDimension, shardDimension);
                }
                dimension = shardDimension;
                packed = buffer;
            } else {
                checkArgument(
                        dimension == shardDimension,
                        "Query dimension %s differs from shard dimension %s.",
                        dimension,
                        shardDimension);
            }
            return packed;
        }
    }

    /** The serialized filter and effective top-K for one search, shared by its shard reads. */
    static final class SearchScope {
        private final byte[] filterBytes;
        final int effectiveK;

        private SearchScope(byte[] filterBytes, int effectiveK) {
            this.filterBytes = filterBytes;
            this.effectiveK = effectiveK;
        }

        static SearchScope of(RoaringNavigableMap64 includeRowIds, int limit) {
            if (includeRowIds == null) {
                return new SearchScope(null, limit);
            }
            long cardinality = includeRowIds.getLongCardinality();
            if (cardinality == 0) {
                return new SearchScope(null, 0);
            }
            try {
                return new SearchScope(
                        includeRowIds.serialize(), (int) Math.min(limit, cardinality));
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot serialize the vector row-ID filter.", e);
            }
        }
    }

    private static float convertDistanceToScore(float distance, String metric) {
        if ("l2".equals(metric)) {
            float squaredDistance = distance < 0.0f && Float.isFinite(distance) ? 0.0f : distance;
            return 1.0f / (1.0f + squaredDistance);
        } else if ("cosine".equals(metric)) {
            return 1.0f - distance;
        } else if ("inner_product".equals(metric)) {
            return -distance;
        }
        throw new IllegalArgumentException("Unknown metric: " + metric);
    }

    static VectorSearchParams searchParams(Map<String, String> parameters, int topK) {
        Integer nprobe = intParameter(parameters, NPROBE_PARAMETER);
        Integer lSearch = intParameter(parameters, L_SEARCH_PARAMETER);
        Integer maxInitialFilterExpansionFactor =
                intParameter(parameters, MAX_INITIAL_FILTER_EXPANSION_FACTOR_PARAMETER);
        if (nprobe != null && lSearch != null) {
            throw new IllegalArgumentException(
                    "Cannot set both '" + NPROBE_PARAMETER + "' and '" + L_SEARCH_PARAMETER + "'.");
        }
        VectorSearchParams searchParams;
        if (nprobe != null) {
            searchParams = VectorSearchParams.ivf(topK, nprobe);
        } else if (lSearch != null) {
            searchParams = VectorSearchParams.diskAnn(topK, lSearch);
        } else {
            searchParams = VectorSearchParams.automatic(topK);
        }
        return maxInitialFilterExpansionFactor == null
                ? searchParams
                : searchParams.withMaxInitialFilterExpansionFactor(maxInitialFilterExpansionFactor);
    }

    static VectorSearchParams batchSearchParams(Map<String, String> parameters, int topK) {
        VectorSearchParams searchParams = searchParams(parameters, topK);
        String reuseMode = parameters.get(IVF_PQ_BATCH_TABLE_REUSE_PARAMETER);
        if (reuseMode != null) {
            searchParams = searchParams.withIvfPqBatchTableReuse(reuseMode);
        }
        Long reuseMaxBytes =
                longParameter(parameters, IVF_PQ_BATCH_TABLE_REUSE_MAX_BYTES_PARAMETER);
        return reuseMaxBytes == null
                ? searchParams
                : searchParams.withIvfPqBatchTableReuseMaxBytes(reuseMaxBytes);
    }

    private static Integer intParameter(Map<String, String> parameters, String key) {
        String value = parameters.get(key);
        if (value == null) {
            return null;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Invalid value for '" + key + "': " + value + ". Must be an integer.", e);
        }
    }

    private static Long longParameter(Map<String, String> parameters, String key) {
        String value = parameters.get(key);
        if (value == null) {
            return null;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Invalid value for '" + key + "': " + value + ". Must be a long integer.", e);
        }
    }

    private void validateSearchVector(Object vector) {
        if (!(vector instanceof float[])) {
            throw new IllegalArgumentException(
                    "Expected float[] vector but got: " + vector.getClass());
        }
        boolean validFieldType = false;
        if (fieldType instanceof VectorType) {
            validFieldType = ((VectorType) fieldType).getElementType() instanceof FloatType;
        } else if (fieldType instanceof ArrayType) {
            validFieldType = ((ArrayType) fieldType).getElementType() instanceof FloatType;
        }
        if (!validFieldType && !multiVector) {
            throw new IllegalArgumentException(
                    "Vector index requires VectorType<FLOAT> or ArrayType<FLOAT>, but field type is: "
                            + fieldType);
        }
        int queryDim = ((float[]) vector).length;
        int dimension = nativeMeta.dimension();
        if (multiVector) {
            VectorIndexUtils.validateQuery(new float[][] {(float[]) vector});
        }
        if (queryDim != dimension) {
            throw new IllegalArgumentException(
                    String.format(
                            "Query vector dimension mismatch: index expects %d, but got %d",
                            dimension, queryDim));
        }
    }

    private void ensureLoaded() throws IOException {
        if (openStream == null) {
            synchronized (this) {
                if (openStream == null) {
                    SeekableInputStream in = fileReader.getInputStream(ioMeta);
                    VectorIndexReader reader = null;
                    try {
                        reader = new VectorIndexReader(new SeekableStreamVectorIndexInput(in));
                        nativeMeta = reader.metadata();
                        if (multiVector && !"cosine".equals(nativeMeta.metric())) {
                            throw new IOException("Multivector index requires cosine similarity.");
                        }
                        if (expectedIndexType != null
                                && !expectedIndexType.equals(
                                        nativeMeta.indexType().replace('_', '-'))) {
                            throw new IOException(
                                    "Index file type differs from manifest index type: "
                                            + ioMeta.filePath());
                        }
                        reader.optimizeForSearch();
                        vectorReader = reader;
                        openStream = in;
                    } catch (Exception e) {
                        if (reader != null) {
                            try {
                                reader.close();
                            } catch (Exception closeException) {
                                e.addSuppressed(closeException);
                            }
                        }
                        IOUtils.closeQuietly(in);
                        throw e;
                    }
                }
            }
        }
    }

    @Override
    public void close() throws IOException {
        Throwable firstException = null;

        if (vectorReader != null) {
            try {
                vectorReader.close();
            } catch (Throwable t) {
                firstException = t;
            }
            vectorReader = null;
        }

        if (openStream != null) {
            try {
                openStream.close();
            } catch (Throwable t) {
                if (firstException == null) {
                    firstException = t;
                } else {
                    firstException.addSuppressed(t);
                }
            }
            openStream = null;
        }

        if (firstException != null) {
            if (firstException instanceof IOException) {
                throw (IOException) firstException;
            } else if (firstException instanceof RuntimeException) {
                throw (RuntimeException) firstException;
            } else {
                throw new RuntimeException(
                        "Failed to close vector global index reader", firstException);
            }
        }
    }

    static class SeekableStreamVectorIndexInput implements VectorIndexInput {

        private final SeekableInputStream input;

        SeekableStreamVectorIndexInput(SeekableInputStream input) {
            this.input = input;
        }

        @Override
        public void pread(long[] positions, byte[][] buffers) {
            if (positions.length != buffers.length) {
                throw new IllegalArgumentException(
                        "positions length "
                                + positions.length
                                + " != buffers length "
                                + buffers.length);
            }
            try {
                if (input instanceof VectoredReadable
                        && areRangesNonOverlapping(positions, buffers)) {
                    preadVectored((VectoredReadable) input, positions, buffers);
                } else {
                    synchronized (this) {
                        preadSequential(positions, buffers);
                    }
                }
            } catch (IOException e) {
                throw new RuntimeException("Failed to read vector index", e);
            }
        }

        private void preadVectored(VectoredReadable readable, long[] positions, byte[][] buffers)
                throws IOException {
            List<FileRange> ranges = new ArrayList<>(positions.length);
            for (int i = 0; i < positions.length; i++) {
                ranges.add(FileRange.createFileRange(positions[i], buffers[i]));
            }

            VectoredReadUtils.ReadOptions options =
                    VectoredReadUtils.ReadOptions.from(readable)
                            .withMinSeekForVectorReads(VECTOR_INDEX_MIN_SEEK_FOR_VECTOR_READS)
                            .withParallelismForVectorReads(
                                    VECTOR_INDEX_PARALLELISM_FOR_VECTOR_READS)
                            .withSequentialReadFallback(false);
            VectoredReadUtils.readVectored(readable, ranges, options);

            for (FileRange range : ranges) {
                range.getData().join();
            }
        }

        private void preadSequential(long[] positions, byte[][] buffers) throws IOException {
            for (int i = 0; i < positions.length; i++) {
                input.seek(positions[i]);
                readFully(input, buffers[i]);
            }
        }

        private static void readFully(SeekableInputStream input, byte[] buffer) throws IOException {
            int offset = 0;
            while (offset < buffer.length) {
                int read = input.read(buffer, offset, buffer.length - offset);
                if (read < 0) {
                    throw new IOException("Unexpected end of vector index file");
                }
                offset += read;
            }
        }

        private static boolean areRangesNonOverlapping(long[] positions, byte[][] buffers) {
            if (positions.length < 2) {
                return true;
            }

            List<Integer> indexes = new ArrayList<>(positions.length);
            for (int i = 0; i < positions.length; i++) {
                indexes.add(i);
            }
            indexes.sort(Comparator.comparingLong(index -> positions[index]));

            boolean hasPrevious = false;
            long previousEnd = 0;
            for (int index : indexes) {
                long offset = positions[index];
                long end = offset + buffers[index].length;
                if (end < offset || (hasPrevious && offset < previousEnd)) {
                    return false;
                }
                previousEnd = end;
                hasPrevious = true;
            }
            return true;
        }
    }
}
