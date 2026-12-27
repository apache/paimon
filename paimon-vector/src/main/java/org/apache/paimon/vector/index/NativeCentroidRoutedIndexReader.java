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
import org.apache.paimon.globalindex.AbstractVectorGlobalIndexReader;
import org.apache.paimon.globalindex.CentroidBatchIndexReader;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidShardFilterReader;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.ScoreGetter;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.index.vector.CentroidRouter;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.BatchVectorSearch;
import org.apache.paimon.predicate.VectorSearch;
import org.apache.paimon.types.DataType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.vector.index.NativeVectorGlobalIndexReader.RangeQueries;
import org.apache.paimon.vector.index.NativeVectorGlobalIndexReader.SearchScope;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Routes queries to shard files using row IDs relative to their shared range. */
final class NativeCentroidRoutedIndexReader extends AbstractVectorGlobalIndexReader
        implements CentroidShardFilterReader, CentroidBatchIndexReader {
    private static final int JOINT_OUTER_PROBES = 4;
    private static final int[] NO_CENTERS = new int[0];
    // Keep a bounded prefix to avoid evicting and reopening every file in a sequential scan.
    private static final int MAX_CACHED_SHARD_READERS = 4;
    private static final int MAX_CACHED_SHARD_FILTERS = 16;

    private final GlobalIndexFileReader files;
    private final CentroidIndexFile routing;
    private final String metric;
    private final Map<Integer, List<CentroidIndexFile>> shards = new HashMap<>();
    private final Set<Integer> jointLayout = new HashSet<>();
    private final DataType fieldType;
    private final ExecutorService executor;
    private final long vectorCount;
    private final String indexType;
    private CentroidRouter model;
    private volatile IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter;
    private volatile boolean closed;

    NativeCentroidRoutedIndexReader(
            GlobalIndexFileReader files,
            List<GlobalIndexIOMeta> entries,
            DataType fieldType,
            ExecutorService executor,
            String indexType) {
        this.files = files;
        this.fieldType = fieldType;
        this.executor = executor;
        this.indexType = indexType;
        CentroidIndexFile modelMeta = null;
        long count = 0;
        Set<Pair<Integer, Long>> shardIds = new HashSet<>();
        checkArgument(
                !entries.isEmpty() && entries.get(0) instanceof CentroidIndexFile,
                "Missing centroid index metadata.");
        for (GlobalIndexIOMeta file : entries) {
            checkArgument(
                    file instanceof CentroidIndexFile, "Mixed centroid and range index files.");
            CentroidIndexFile meta = (CentroidIndexFile) file;
            if (meta.scalarIndex()) {
                continue;
            }
            if (meta.routingModel()) {
                checkArgument(modelMeta == null, "Multiple routing models.");
                modelMeta = meta;
            } else {
                checkArgument(file.rowCount() > 0, "Centroid shards must contain vectors.");
                checkArgument(
                        shardIds.add(Pair.of(meta.centroid(), meta.rowIdOffset())),
                        "Duplicate centroid shard %s at offset %s.",
                        meta.centroid(),
                        meta.rowIdOffset());
                shards.computeIfAbsent(meta.centroid(), ignored -> new ArrayList<>()).add(meta);
                count = Math.addExact(count, file.rowCount());
            }
        }
        checkArgument(modelMeta != null, "Missing routing model.");
        this.routing = modelMeta;
        this.metric = NativeCentroidVectorGlobalIndexer.routingMetric(modelMeta);
        this.vectorCount = count;
        int nlist = routing.nlist();
        checkArgument(nlist == 0 || count > 0, "Centroid routing model has no vector shards.");
        boolean storesLocalNlist = storesLocalNlist(indexType, metric);
        for (Map.Entry<Integer, List<CentroidIndexFile>> entry : shards.entrySet()) {
            int centroid = entry.getKey();
            checkArgument(
                    centroid >= 0 && centroid < nlist, "Invalid shard centroid %s.", centroid);
            List<CentroidIndexFile> filesForCentroid = entry.getValue();
            for (CentroidIndexFile shard : filesForCentroid) {
                byte[] local = shard.metadata();
                if (storesLocalNlist) {
                    checkArgument(
                            local != null && local.length == Integer.BYTES,
                            "Invalid centroid shard metadata.");
                    int localNlist = ByteBuffer.wrap(local).getInt();
                    checkArgument(localNlist > 0, "Invalid centroid shard nlist.");
                    if (localNlist == 64 && filesForCentroid.size() == 1) {
                        jointLayout.add(centroid);
                    }
                } else {
                    checkArgument(local == null, "Unexpected centroid shard metadata.");
                }
            }
        }
    }

    static boolean storesLocalNlist(String indexType, String metric) {
        return "l2".equals(metric) && ("ivf-flat".equals(indexType) || "ivf-pq".equals(indexType));
    }

    @Override
    public void withShardFileFilter(IOFunction<CentroidIndexFile, RoaringNavigableMap64> filter) {
        this.shardFilter = filter;
    }

    private synchronized CentroidRouter model() {
        checkArgument(!closed, "Centroid reader is closed.");
        if (model == null) {
            try (SeekableInputStream in = files.getInputStream(routing)) {
                byte[] payload = VectorTrainingModelIO.read(in, routing.fileSize());
                CentroidRouter loaded = CentroidRouter.deserialize(payload);
                if (loaded.nlist() != routing.nlist()) {
                    loaded.close();
                    throw new IOException("Routing nlist differs from manifest metadata.");
                }
                model = loaded;
            } catch (IOException e) {
                throw new RuntimeException("Cannot read centroid routing model.", e);
            }
        }
        return model;
    }

    private NativeVectorGlobalIndexReader openShard(GlobalIndexIOMeta shard) {
        return new NativeVectorGlobalIndexReader(
                files, Collections.singletonList(shard), fieldType, executor, indexType);
    }

    @Override
    public int[] route(float[] vector, int nprobe) {
        if (vectorCount == 0) {
            return NO_CENTERS;
        }
        int width = Math.min(nprobe, routing.nlist());
        return Arrays.stream(model().findNearestCentroids(vector, width))
                .filter(shards::containsKey)
                .toArray();
    }

    @Override
    public GlobalIndexReader openCentroidShard(int centroidId) {
        List<CentroidIndexFile> filesForCentroid = shards.get(centroidId);
        if (filesForCentroid == null) {
            return null;
        }
        RoutedShardReader routed = new RoutedShardReader(filesForCentroid);
        if (filesForCentroid.size() == 1 && shardFilter == null) {
            // Preserve scalar and range searches on the same lazily loaded file. Batch Top-K
            // handles its own offsets so that it can reuse the file-local filter.
            CentroidIndexFile file = filesForCentroid.get(0);
            NativeVectorGlobalIndexReader reader = openShard(file);
            routed.readers.put(file, reader);
            long offset = file.rowIdOffset();
            return new OffsetGlobalIndexReader(reader, offset, offset + file.rowRangeSize() - 1) {
                @Override
                public CompletableFuture<List<Optional<ScoredGlobalIndexResult>>>
                        visitBatchVectorSearch(BatchVectorSearch batch) {
                    return routed.visitBatchVectorSearch(batch);
                }

                @Override
                public void close() throws IOException {
                    routed.close();
                }
            };
        }
        return routed;
    }

    private final class RoutedShardReader extends AbstractVectorGlobalIndexReader {
        private final List<CentroidIndexFile> shardFiles;
        private final Map<CentroidIndexFile, NativeVectorGlobalIndexReader> readers =
                new HashMap<>();
        private final Map<CentroidIndexFile, RoutedShardFilter> filters = new HashMap<>();
        // Native searches on different files can run concurrently. Close waits for active reads.
        private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
        private volatile boolean shardClosed;
        @Nullable private RoaringNavigableMap64 filterInput;
        @Nullable private IOFunction<CentroidIndexFile, RoaringNavigableMap64> fileFilter;
        private int filterLimit;

        private RoutedShardReader(List<CentroidIndexFile> shardFiles) {
            this.shardFiles = shardFiles;
        }

        @Override
        public synchronized CompletableFuture<List<Optional<ScoredGlobalIndexResult>>>
                visitBatchVectorSearch(BatchVectorSearch batch) {
            checkArgument(!shardClosed, "Centroid shard reader is closed.");
            IOFunction<CentroidIndexFile, RoaringNavigableMap64> currentFileFilter = shardFilter;
            if (shardFiles.size() > 1 || currentFileFilter != null) {
                checkArgument(
                        batch.options().containsKey(CENTROID_NPROBE),
                        "Explicit centroid.nprobe required.");
            }
            // Shuffle batches share the plan's read-only, range-relative bitmap by reference.
            RoaringNavigableMap64 include = batch.includeRowIds();
            if (filterInput != include
                    || filterLimit != batch.limit()
                    || fileFilter != currentFileFilter) {
                filters.clear();
                filterInput = include;
                filterLimit = batch.limit();
                fileFilter = currentFileFilter;
            }
            if (shardFiles.size() == 1) {
                CentroidIndexFile file = shardFiles.get(0);
                long offset = file.rowIdOffset();
                CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> result =
                        searchFile(file, batch);
                return offset == 0
                        ? result
                        : result.thenApply(
                                hits -> {
                                    List<Optional<ScoredGlobalIndexResult>> results =
                                            new ArrayList<>(hits.size());
                                    hits.forEach(
                                            hit -> results.add(hit.map(r -> r.offset(offset))));
                                    return results;
                                });
            }

            List<ShardTopK> topK = new ArrayList<>(batch.vectorCount());
            for (int i = 0; i < batch.vectorCount(); i++) {
                topK.add(new ShardTopK(batch.limit()));
            }
            CompletableFuture<?>[] pending = new CompletableFuture<?>[shardFiles.size()];
            for (int i = 0; i < shardFiles.size(); i++) {
                CentroidIndexFile file = shardFiles.get(i);
                pending[i] =
                        searchFile(file, batch)
                                .thenAccept(
                                        hits -> {
                                            for (int q = 0; q < hits.size(); q++) {
                                                Optional<ScoredGlobalIndexResult> hit = hits.get(q);
                                                if (hit.isPresent()) {
                                                    topK.get(q).add(hit.get(), file.rowIdOffset());
                                                }
                                            }
                                        });
            }
            return CompletableFuture.allOf(pending)
                    .thenApply(
                            done -> {
                                List<Optional<ScoredGlobalIndexResult>> results =
                                        new ArrayList<>(topK.size());
                                topK.forEach(hits -> results.add(hits.finish()));
                                return results;
                            });
        }

        private CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> searchFile(
                CentroidIndexFile file, BatchVectorSearch batch) {
            RoutedShardFilter filter = filters.get(file);
            if (filter == null) {
                RoaringNavigableMap64 rows =
                        filterInput == null ? null : file.localRowIds(filterInput);
                if (fileFilter != null && (rows == null || !rows.isEmpty())) {
                    try {
                        RoaringNavigableMap64 matching = fileFilter.apply(file);
                        rows = rows == null ? matching : RoaringNavigableMap64.and(rows, matching);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
                filter = new RoutedShardFilter(rows, batch.limit());
                if (filters.size() < MAX_CACHED_SHARD_FILTERS) {
                    filters.put(file, filter);
                }
            }
            if (filter.scope.effectiveK == 0) {
                return CompletableFuture.completedFuture(
                        Collections.nCopies(batch.vectorCount(), Optional.empty()));
            }
            NativeVectorGlobalIndexReader reader = readers.get(file);
            if (reader == null && readers.size() < MAX_CACHED_SHARD_READERS) {
                reader = openShard(file);
                readers.put(file, reader);
            }
            NativeVectorGlobalIndexReader cached = reader;
            SearchScope scope = filter.scope;
            BatchVectorSearch query =
                    VectorIndexUtils.isMultiVector(fieldType)
                            ? new BatchVectorSearch(
                                            batch.vectors(),
                                            batch.limit(),
                                            batch.fieldName(),
                                            batch.options())
                                    .withIncludeRowIds(filter.rows)
                            : batch;
            return CompletableFuture.supplyAsync(
                    () -> searchFile(file, cached, query, scope), executor);
        }

        private List<Optional<ScoredGlobalIndexResult>> searchFile(
                CentroidIndexFile file,
                @Nullable NativeVectorGlobalIndexReader cached,
                BatchVectorSearch batch,
                SearchScope scope) {
            lifecycle.readLock().lock();
            try {
                checkArgument(!shardClosed, "Centroid shard reader is closed.");
                if (cached != null) {
                    synchronized (cached) {
                        checkArgument(!shardClosed, "Centroid shard reader is closed.");
                        return cached.searchShardBatch(batch, false, scope);
                    }
                }
                try (NativeVectorGlobalIndexReader reader = openShard(file)) {
                    return reader.searchShardBatch(batch, false, scope);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            } finally {
                lifecycle.readLock().unlock();
            }
        }

        @Override
        public void close() throws IOException {
            synchronized (this) {
                shardClosed = true;
                filterInput = null;
                fileFilter = null;
                filters.clear();
            }
            lifecycle.writeLock().lock();
            try {
                IOUtils.closeAll(readers.values());
            } catch (IOException | RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new IOException(e);
            } finally {
                readers.clear();
                lifecycle.writeLock().unlock();
            }
        }
    }

    private final class RoutedShardFilter {
        private final SearchScope scope;
        @Nullable private final RoaringNavigableMap64 rows;

        private RoutedShardFilter(@Nullable RoaringNavigableMap64 rows, int limit) {
            this.scope = SearchScope.of(rows, limit);
            this.rows = VectorIndexUtils.isMultiVector(fieldType) ? rows : null;
        }
    }

    private int initialWidth(VectorSearch query) {
        String width = query.options().get(CENTROID_NPROBE);
        if ("diskann".equals(indexType) && query.options().containsKey("ivf.nprobe")) {
            throw new IllegalArgumentException(
                    "Use centroid.nprobe for DiskANN outer routing and diskann.l_search for graph search");
        }
        int nlist = routing.nlist();
        if (width != null) {
            int probes = Integer.parseInt(width);
            checkArgument(probes > 0, "centroid.nprobe must be greater than 0");
            return Math.min(probes, nlist);
        }
        // The coarse router orders Euclidean distances. A distant, high-norm shard can
        // contain every maximum inner product, even when nearer shards fill top-K.
        if ("inner_product".equals(metric)) {
            return nlist;
        }
        return automaticWidth(
                nlist,
                vectorCount,
                query.limit(),
                query.includeRowIds() == null ? -1 : query.includeRowIds().getLongCardinality());
    }

    static int automaticWidth(int nlist, long vectorCount, int topK, long matchingCount) {
        checkArgument(vectorCount > 0, "Centroid routing requires a positive vector count.");
        int floor = 8;
        if (nlist == 4) {
            floor = 3;
        } else if (nlist == 8) {
            floor = 4;
        }
        // Probe at least 1/16 of the shards and budget four candidates per requested result.
        long rowsPerShard = divideRoundingUp(vectorCount, nlist);
        long candidateShards = divideRoundingUp(4L * topK, rowsPerShard);
        long minimumShards = Math.max(floor, divideRoundingUp(nlist, 16));
        long width = Math.min(nlist, Math.max(minimumShards, candidateShards));
        if (matchingCount == 0) {
            return 1;
        }
        if (matchingCount < 0 || matchingCount >= vectorCount || width == nlist) {
            return (int) width;
        }
        // Scale by inverse selectivity. The product may exceed a long for large row-ID ranges.
        return BigDecimal.valueOf(vectorCount)
                .multiply(BigDecimal.valueOf(width))
                .divide(BigDecimal.valueOf(matchingCount), 0, RoundingMode.CEILING)
                .min(BigDecimal.valueOf(nlist))
                .intValueExact();
    }

    private static long divideRoundingUp(long count, long divisor) {
        return 1 + (count - 1) / divisor;
    }

    private CompletableFuture<List<int[]>> routes(BatchVectorSearch batch) {
        VectorSearch query = batch.forIndex(0);
        float[][] vectors = batch.vectors();
        // Submitting to the bounded I/O executor acquires a permit. Dispatch subsequent
        // stages asynchronously so they never submit child work while holding that permit.
        return CompletableFuture.supplyAsync(
                () -> {
                    checkArgument(!closed, "Centroid reader is closed.");
                    int width = initialWidth(query);
                    if (automatic(query)
                            && width == routing.nlist()
                            && "inner_product".equals(metric)) {
                        int[] all = new int[width];
                        for (int i = 0; i < width; i++) {
                            all[i] = i;
                        }
                        return Collections.nCopies(vectors.length, all);
                    }
                    if (width == routing.nlist()) {
                        CentroidRouter router = model();
                        int[] all = router.findNearestCentroids(vectors[0], width);
                        // Validate each query against the coarse model before opening any shard.
                        // All queries visit the same files, so only one complete probe order is
                        // needed.
                        for (int i = 1; i < vectors.length; i++) {
                            router.findNearestCentroids(vectors[i], 1);
                        }
                        return Collections.nCopies(vectors.length, all);
                    }
                    List<int[]> centers = new ArrayList<>(vectors.length);
                    for (float[] vector : vectors) {
                        centers.add(model().findNearestCentroids(vector, width));
                    }
                    return centers;
                },
                executor);
    }

    private CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> search(
            List<int[]> centers, BatchVectorSearch batch) {
        VectorSearch query = batch.forIndex(0);
        SearchFilters filters = new SearchFilters(batch, shardFilter);
        boolean considerJoint =
                filters.shardFilter == null
                        && centers.get(0).length == 8
                        && routing.nlist() == 64
                        && query.limit() >= 10
                        && query.limit() <= 100
                        && query.includeRowIds() == null
                        && automatic(query)
                        && !query.options().containsKey("ivf.nprobe")
                        && !query.options().containsKey("diskann.l_search")
                        && !query.options().containsKey("ivf.max_initial_filter_expansion_factor")
                        && storesLocalNlist(indexType, metric);
        List<Route> plans = new ArrayList<>(centers.size());
        for (int[] nearest : centers) {
            boolean joint = considerJoint;
            for (int i = 0; joint && i < JOINT_OUTER_PROBES; i++) {
                int centroid = nearest[i];
                joint =
                        jointLayout.contains(centroid)
                                && shards.get(centroid).get(0).rowCount()
                                        >= (long) NativeVectorGlobalIndexReader.JOINT_INNER_PROBES
                                                * query.limit();
            }
            plans.add(
                    new Route(
                            joint ? Arrays.copyOf(nearest, JOINT_OUTER_PROBES) : nearest,
                            joint,
                            filters.effectiveK));
        }
        return searchRound(batch, plans, filters);
    }

    /** Prepares each batch's shared filter on the search coordinator before dispatching shards. */
    private static final class SearchFilters {
        @Nullable private final RoaringNavigableMap64 includeRowIds;
        @Nullable private final IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter;
        private final int limit;
        private final int effectiveK;
        private final Map<Pair<Long, Long>, BatchFilter> batches = new HashMap<>();

        private SearchFilters(
                BatchVectorSearch batch,
                @Nullable IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter) {
            this.includeRowIds = batch.includeRowIds();
            this.shardFilter = shardFilter;
            this.limit = batch.limit();
            this.effectiveK =
                    includeRowIds == null
                            ? limit
                            : (int) Math.min(limit, includeRowIds.getLongCardinality());
        }

        private BatchFilter forShard(CentroidIndexFile file) {
            if (includeRowIds == null) {
                return batches.computeIfAbsent(
                        Pair.of(0L, 0L), key -> new BatchFilter(null, limit, shardFilter != null));
            }
            return batches.computeIfAbsent(
                    Pair.of(file.rowIdOffset(), file.rowRangeSize()),
                    key ->
                            new BatchFilter(
                                    file.localRowIds(includeRowIds), limit, shardFilter != null));
        }
    }

    private static final class BatchFilter {
        @Nullable private final RoaringNavigableMap64 rows;
        @Nullable private final SearchScope scope;
        private final boolean empty;

        private BatchFilter(@Nullable RoaringNavigableMap64 rows, int limit, boolean needsBitmap) {
            this.empty = rows != null && rows.isEmpty();
            this.rows = needsBitmap ? rows : null;
            this.scope = needsBitmap ? null : SearchScope.of(rows, limit);
        }
    }

    private static final class Route {
        int[] centers;
        boolean joint;
        final Set<Integer> visited = new HashSet<>();
        final ShardTopK matches;

        Route(int[] centers, boolean joint, int limit) {
            this.centers = centers;
            this.joint = joint;
            this.matches = new ShardTopK(limit);
        }
    }

    /** Each row belongs to one centroid and each shard is visited once per route. */
    static final class ShardTopK {
        private final int limit;
        private final PriorityQueue<Hit> hits = new PriorityQueue<>();

        ShardTopK(int limit) {
            this.limit = limit;
        }

        synchronized void add(ScoredGlobalIndexResult result, long offset) {
            ScoreGetter scores = result.scoreGetter();
            for (long localRowId : result.results()) {
                float score = scores.score(localRowId);
                long rowId = Math.addExact(localRowId, offset);
                if (hits.size() == limit) {
                    if (hits.element().compareTo(score, rowId) >= 0) {
                        continue;
                    }
                    hits.remove();
                }
                hits.add(new Hit(score, rowId));
            }
        }

        int size() {
            return hits.size();
        }

        Optional<ScoredGlobalIndexResult> finish() {
            if (hits.isEmpty()) {
                return Optional.empty();
            }
            RoaringNavigableMap64 rows = new RoaringNavigableMap64();
            Map<Long, Float> scores = new HashMap<>();
            for (Hit hit : hits) {
                rows.add(hit.rowId);
                scores.put(hit.rowId, hit.score);
            }
            hits.clear();
            return Optional.of(ScoredGlobalIndexResult.create(rows, scores::get));
        }
    }

    /** Weakest score first, breaking ties by evicting the largest row ID. */
    private static final class Hit implements Comparable<Hit> {
        final float score;
        final long rowId;

        Hit(float score, long rowId) {
            this.score = score;
            this.rowId = rowId;
        }

        @Override
        public int compareTo(Hit other) {
            return compareTo(other.score, other.rowId);
        }

        int compareTo(float otherScore, long otherRowId) {
            int cmp = Float.compare(score, otherScore);
            return cmp != 0 ? cmp : Long.compare(otherRowId, rowId);
        }
    }

    private boolean automatic(VectorSearch query) {
        return !query.options().containsKey(CENTROID_NPROBE);
    }

    @Override
    public boolean visitBatchVectorRangeSearch(
            BatchVectorRangeSearch search, BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        if (VectorIndexUtils.isMultiVector(fieldType)) {
            return false;
        }
        checkArgument(!closed, "Centroid reader is closed.");
        int probes = rangeProbes(search.options());
        RoaringNavigableMap64 include = search.includeRowIds();
        if (vectorCount == 0 || (include != null && include.isEmpty())) {
            return true;
        }
        RangeDelivery delivery = new RangeDelivery(consumer);
        RangeFilters filters = new RangeFilters(include, shardFilter != null);
        float[][] vectors = search.vectors();
        // Search shards synchronously so callbacks do not occupy the shared index pool.
        if (probes == routing.nlist()) {
            RangeQueries queries = new RangeQueries(vectors);
            for (List<CentroidIndexFile> centerShards : shards.values()) {
                for (CentroidIndexFile shard : centerShards) {
                    if (!visitRangeShard(shard, search, queries, filters, delivery)) {
                        return delivery.unsupportedShard();
                    }
                }
            }
        } else {
            Map<Integer, List<Integer>> queriesByCenter = new LinkedHashMap<>();
            for (int i = 0; i < vectors.length; i++) {
                checkRangeInterrupted();
                for (int center : model().findNearestCentroids(vectors[i], probes)) {
                    if (shards.containsKey(center)) {
                        queriesByCenter
                                .computeIfAbsent(center, ignored -> new ArrayList<>())
                                .add(i);
                    }
                }
            }
            for (Map.Entry<Integer, List<Integer>> group : queriesByCenter.entrySet()) {
                int center = group.getKey();
                List<Integer> queryIndices = group.getValue();
                float[][] batch = new float[queryIndices.size()][];
                for (int i = 0; i < batch.length; i++) {
                    batch[i] = vectors[queryIndices.get(i)];
                }
                RangeQueries queries = new RangeQueries(batch);
                BatchVectorRangeSearch.Consumer mapped =
                        (i, rows, scores) -> delivery.accept(queryIndices.get(i), rows, scores);
                for (CentroidIndexFile shard : shards.get(center)) {
                    if (!visitRangeShard(shard, search, queries, filters, mapped)) {
                        return delivery.unsupportedShard();
                    }
                }
            }
        }
        checkRangeInterrupted();
        return true;
    }

    private boolean visitRangeShard(
            CentroidIndexFile shard,
            BatchVectorRangeSearch search,
            RangeQueries queries,
            RangeFilters filters,
            BatchVectorRangeSearch.Consumer consumer)
            throws IOException {
        checkRangeInterrupted();
        RangeBatchFilter batchFilter = filters.forShard(shard);
        if (batchFilter.empty) {
            return true;
        }
        RoaringNavigableMap64 rows = batchFilter.rows;
        byte[] sharedFilter = batchFilter.serialized;
        if (shardFilter != null) {
            rows = shardFilter.apply(shard);
            if (batchFilter.rows != null) {
                rows = RoaringNavigableMap64.and(rows, batchFilter.rows);
            }
            if (rows.isEmpty()) {
                return true;
            }
            sharedFilter = null;
        }
        long offset = shard.rowIdOffset();
        BatchVectorRangeSearch.Consumer shardConsumer =
                offset == 0
                        ? consumer
                        : (query, ids, scores) -> {
                            for (int i = 0; i < ids.length; i++) {
                                ids[i] = Math.addExact(ids[i], offset);
                            }
                            consumer.accept(query, ids, scores);
                        };
        try (NativeVectorGlobalIndexReader reader = openShard(shard)) {
            return reader.visitBatchVectorRangeSearch(
                    new BatchVectorRangeSearch(
                            queries.vectors(), search.distanceRange(), search.options(), rows),
                    queries,
                    sharedFilter,
                    shardConsumer);
        }
    }

    private static final class RangeFilters {
        @Nullable private final RoaringNavigableMap64 includeRowIds;
        private final boolean hasShardFilter;
        private final Map<Pair<Long, Long>, RangeBatchFilter> batches = new HashMap<>();

        private RangeFilters(
                @Nullable RoaringNavigableMap64 includeRowIds, boolean hasShardFilter) {
            this.includeRowIds = includeRowIds;
            this.hasShardFilter = hasShardFilter;
        }

        private RangeBatchFilter forShard(CentroidIndexFile file) throws IOException {
            if (includeRowIds == null) {
                return RangeBatchFilter.ALL;
            }
            Pair<Long, Long> key = Pair.of(file.rowIdOffset(), file.rowRangeSize());
            RangeBatchFilter cached = batches.get(key);
            if (cached == null) {
                RoaringNavigableMap64 local = file.localRowIds(includeRowIds);
                if (local.isEmpty()) {
                    cached = RangeBatchFilter.EMPTY;
                } else {
                    cached =
                            new RangeBatchFilter(
                                    false, local, hasShardFilter ? null : local.serialize());
                }
                batches.put(key, cached);
            }
            return cached;
        }
    }

    private static final class RangeBatchFilter {
        private static final RangeBatchFilter ALL = new RangeBatchFilter(false, null, null);
        private static final RangeBatchFilter EMPTY = new RangeBatchFilter(true, null, null);

        private final boolean empty;
        @Nullable private final RoaringNavigableMap64 rows;
        @Nullable private final byte[] serialized;

        private RangeBatchFilter(
                boolean empty, @Nullable RoaringNavigableMap64 rows, @Nullable byte[] serialized) {
            this.empty = empty;
            this.rows = rows;
            this.serialized = serialized;
        }
    }

    private static void checkRangeInterrupted() throws InterruptedIOException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Centroid range search interrupted.");
        }
    }

    static final class RangeDelivery implements BatchVectorRangeSearch.Consumer {
        private final BatchVectorRangeSearch.Consumer consumer;
        // The SDK serializes callbacks and may invoke them on native worker threads.
        private volatile boolean emitted;

        RangeDelivery(BatchVectorRangeSearch.Consumer consumer) {
            this.consumer = consumer;
        }

        @Override
        public void accept(int query, long[] rows, float[] scores) throws IOException {
            checkRangeInterrupted();
            emitted = true;
            consumer.accept(query, rows, scores);
        }

        boolean unsupportedShard() throws IOException {
            checkRangeInterrupted();
            if (emitted) {
                throw new IOException(
                        "Centroid shard does not support batch vector range search after results were emitted.");
            }
            return false;
        }
    }

    private int rangeProbes(Map<String, String> options) {
        if ("diskann".equals(indexType) && options.containsKey("ivf.nprobe")) {
            throw new IllegalArgumentException(
                    "Use centroid.nprobe for DiskANN outer routing and diskann.l_search for graph search");
        }
        String width = options.get("centroid.nprobe");
        int probes = width == null ? routing.nlist() : Integer.parseInt(width);
        checkArgument(probes > 0, "centroid.nprobe must be greater than 0");
        return Math.min(probes, routing.nlist());
    }

    @Override
    public CompletableFuture<Optional<ScoredGlobalIndexResult>> visitVectorSearch(
            VectorSearch query) {
        BatchVectorSearch batch =
                new BatchVectorSearch(
                                new float[][] {query.vector()},
                                query.limit(),
                                query.fieldName(),
                                query.options())
                        .withIncludeRowIds(query.includeRowIds());
        return visitBatchVectorSearch(batch).thenApply(results -> results.get(0));
    }

    @Override
    public CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> visitBatchVectorSearch(
            BatchVectorSearch batch) {
        int count = batch.vectorCount();
        checkArgument(count > 0, "Batch vector count must be positive.");
        if (vectorCount == 0
                || (batch.includeRowIds() != null && batch.includeRowIds().isEmpty())) {
            return CompletableFuture.completedFuture(Collections.nCopies(count, Optional.empty()));
        }
        return routes(batch).thenComposeAsync(centers -> search(centers, batch));
    }

    private CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> searchRound(
            BatchVectorSearch batch, List<Route> plans, SearchFilters filters) {
        Map<CentroidIndexFile, Map<Boolean, List<Integer>>> groups = shardsForRound(plans);
        List<CompletableFuture<Void>> pending = new ArrayList<>(groups.size());
        groups.forEach(
                (file, policies) -> {
                    BatchFilter filter = filters.forShard(file);
                    if (filter.empty) {
                        return;
                    }
                    pending.add(
                            CompletableFuture.runAsync(
                                    () ->
                                            searchShard(
                                                    file,
                                                    policies,
                                                    batch,
                                                    plans,
                                                    filter,
                                                    filters.shardFilter),
                                    executor));
                });
        return CompletableFuture.allOf(pending.toArray(new CompletableFuture[0]))
                .thenComposeAsync(done -> finishRound(batch, plans, filters));
    }

    private void searchShard(
            CentroidIndexFile file,
            Map<Boolean, List<Integer>> policies,
            BatchVectorSearch batch,
            List<Route> plans,
            BatchFilter filter,
            @Nullable IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter) {
        try {
            SearchScope scope = filter.scope;
            if (shardFilter != null) {
                RoaringNavigableMap64 matching = shardFilter.apply(file);
                if (filter.rows != null) {
                    matching.and(filter.rows);
                }
                scope = SearchScope.of(matching, batch.limit());
            }
            if (scope.effectiveK == 0) {
                return;
            }
            try (NativeVectorGlobalIndexReader reader = openShard(file)) {
                // A mixed batch may select this shard with both probe policies.
                for (Map.Entry<Boolean, List<Integer>> policy : policies.entrySet()) {
                    searchSubset(
                            reader,
                            batch,
                            scope,
                            policy.getValue(),
                            policy.getKey(),
                            (index, result) ->
                                    plans.get(index).matches.add(result, file.rowIdOffset()));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Map<CentroidIndexFile, Map<Boolean, List<Integer>>> shardsForRound(List<Route> plans) {
        Map<CentroidIndexFile, Map<Boolean, List<Integer>>> groups = new LinkedHashMap<>();
        if (plans.stream()
                .allMatch(
                        route ->
                                route.centers.length == routing.nlist()
                                        && route.visited.isEmpty())) {
            // Share the full batch across all shards instead of building a query/shard cross
            // product.
            List<Integer> indices = new ArrayList<>(plans.size());
            for (int i = 0; i < plans.size(); i++) {
                indices.add(i);
            }
            Map<Boolean, List<Integer>> policy = Collections.singletonMap(false, indices);
            for (int centroid : plans.get(0).centers) {
                for (CentroidIndexFile file :
                        shards.getOrDefault(centroid, Collections.emptyList())) {
                    groups.put(file, policy);
                }
            }
            for (Route plan : plans) {
                plan.centers = NO_CENTERS;
            }
            return groups;
        }
        for (int i = 0; i < plans.size(); i++) {
            Route route = plans.get(i);
            for (int centroid : route.centers) {
                if (route.visited.add(centroid)) {
                    for (CentroidIndexFile file :
                            shards.getOrDefault(centroid, Collections.emptyList())) {
                        groups.computeIfAbsent(file, ignored -> new LinkedHashMap<>())
                                .computeIfAbsent(route.joint, ignored -> new ArrayList<>())
                                .add(i);
                    }
                }
            }
        }
        return groups;
    }

    private static void searchSubset(
            NativeVectorGlobalIndexReader reader,
            BatchVectorSearch batch,
            SearchScope scope,
            List<Integer> indices,
            boolean joint,
            BiConsumer<Integer, ScoredGlobalIndexResult> consumer) {
        if (indices.isEmpty()) {
            return;
        }
        BatchVectorSearch subset = batch;
        if (indices.size() != batch.vectorCount()) {
            float[][] queries = new float[indices.size()][];
            for (int i = 0; i < queries.length; i++) {
                queries[i] = batch.vectors()[indices.get(i)];
            }
            subset =
                    new BatchVectorSearch(
                            queries, batch.limit(), batch.fieldName(), batch.options());
        }
        List<Optional<ScoredGlobalIndexResult>> found =
                reader.searchShardBatch(subset, joint, scope);
        for (int i = 0; i < found.size(); i++) {
            Optional<ScoredGlobalIndexResult> result = found.get(i);
            if (result.isPresent()) {
                consumer.accept(indices.get(i), result.get());
            }
        }
    }

    private CompletableFuture<List<Optional<ScoredGlobalIndexResult>>> finishRound(
            BatchVectorSearch batch, List<Route> plans, SearchFilters filters) {
        long required = Math.min(vectorCount, filters.effectiveK);
        boolean widen = false;
        for (int i = 0; i < plans.size(); i++) {
            Route route = plans.get(i);
            if (route.centers.length > 0) {
                int visited = route.visited.size();
                if (!batch.options().containsKey(CENTROID_NPROBE)
                        && visited < routing.nlist()
                        && route.matches.size() < required) {
                    int width = (int) Math.min(routing.nlist(), (long) visited * 2);
                    route.centers = model().findNearestCentroids(batch.vectors()[i], width);
                    route.joint = false;
                    widen = true;
                } else {
                    route.centers = NO_CENTERS;
                }
            }
        }
        if (widen) {
            return searchRound(batch, plans, filters);
        }
        List<Optional<ScoredGlobalIndexResult>> output = new ArrayList<>(plans.size());
        for (Route route : plans) {
            output.add(route.matches.finish());
        }
        return CompletableFuture.completedFuture(output);
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (model != null) {
            model.close();
            model = null;
        }
    }
}
