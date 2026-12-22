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

package org.apache.paimon.table.source;

import org.apache.paimon.Snapshot;
import org.apache.paimon.globalindex.CentroidBatchIndexReader;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.VectorGlobalIndexer;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.BatchVectorSearch;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.globalindex.CentroidBatchIndexReader.CENTROID_NPROBE;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Snapshot-pinned index ranges for distributing fixed-probe centroid vector queries. */
public final class CentroidVectorSearchPlan implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final int MAX_OPEN_ROUTERS = 16;
    private static final int[] NO_CENTROIDS = new int[0];

    private final FileStoreTable table;
    private final String columnName;
    private final int limit;
    private final int centroidNprobe;
    private final Map<String, String> options;
    @Nullable private final String indexType;
    private final List<IndexVectorSearchSplit> splits;
    private final List<RoaringNavigableMap64> includeRowIds;

    public static CentroidVectorSearchPlan create(
            FileStoreTable table,
            String columnName,
            int limit,
            Map<String, String> options,
            VectorScan.Plan plan) {
        Snapshot snapshot = plan.snapshot();
        checkArgument(snapshot != null, "Centroid shuffle requires a table snapshot.");
        checkArgument(limit > 0, "Centroid shuffle requires a positive search limit.");
        DataField field = table.rowType().getField(columnName);
        checkArgument(
                !VectorIndexUtils.isMultiVector(field.type()),
                "Centroid shuffle requires a single-vector column, got '%s'.",
                columnName);
        int centroidNprobe = requiredCentroidNprobe(options);
        PartitionPredicate partitionFilter =
                plan instanceof DataEvolutionVectorScan.PartitionedPlan
                        ? ((DataEvolutionVectorScan.PartitionedPlan) plan).partitionFilter()
                        : null;
        List<IndexVectorSearchSplit> splits = new ArrayList<>();
        String indexType = null;
        for (VectorSearchSplit source : plan.splits()) {
            // FULL covers the allocated row-ID space, including dropped or pruned partitions.
            // Skip a gap only if the selected snapshot has no data splits in it.
            if (source instanceof RawVectorSearchSplit
                    && table.newSnapshotReader()
                            .withSnapshot(snapshot)
                            .withMode(ScanMode.ALL)
                            .withPartitionFilter(partitionFilter)
                            .withRowRanges(((RawVectorSearchSplit) source).rowRanges())
                            .read()
                            .splits()
                            .isEmpty()) {
                continue;
            }
            checkArgument(
                    source instanceof IndexVectorSearchSplit,
                    "Centroid shuffle requires index-only search for column '%s', found %s.",
                    columnName,
                    source.getClass().getSimpleName());
            IndexVectorSearchSplit split = (IndexVectorSearchSplit) source;
            List<IndexFileMeta> files = split.vectorIndexFiles();
            checkArgument(
                    !files.isEmpty(),
                    "Centroid shuffle found no index files for row range [%s, %s].",
                    split.rowRangeStart(),
                    split.rowRangeEnd());
            checkArgument(
                    files.stream()
                            .allMatch(
                                    file ->
                                            file.globalIndexMeta() != null
                                                    && CentroidIndexMeta.isWrapped(
                                                            file.globalIndexMeta().indexMeta())),
                    "Centroid shuffle requires centroid-sharded index files in row range [%s, %s].",
                    split.rowRangeStart(),
                    split.rowRangeEnd());
            indexType = checkIndexType(indexType, files.get(0).indexType());
            splits.add(split);
        }
        if (splits.isEmpty()) {
            indexType = emptyPlanIndexType(table, snapshot, field, partitionFilter);
        }
        checkArgument(
                !"diskann".equals(indexType) || !options.containsKey("ivf.nprobe"),
                "Use centroid.nprobe for DiskANN outer routing and diskann.l_search for graph search.");
        VectorIndexOptions resolved =
                VectorIndexOptions.resolve(
                        new Options(table.options(), options), indexType, columnName);
        checkArgument(
                VectorSearchRefineOptions.resolve(
                                options, resolved.options().toMap(), columnName, resolved.type())
                        == 0,
                "Centroid shuffle does not support vector refinement.");
        splits.sort(Comparator.comparingLong(IndexVectorSearchSplit::rowRangeStart));
        List<Range> ranges = new ArrayList<>(splits.size());
        for (IndexVectorSearchSplit split : splits) {
            Range range = new Range(split.rowRangeStart(), split.rowRangeEnd());
            // The bounded top-K heap assumes that a row ID cannot occur in multiple splits.
            if (!ranges.isEmpty()) {
                Range previous = ranges.get(ranges.size() - 1);
                checkArgument(
                        previous.isBefore(range),
                        "Centroid shuffle requires non-overlapping row-ID ranges, found %s and %s.",
                        previous,
                        range);
            }
            ranges.add(range);
        }
        RoaringNavigableMap64 liveRows =
                ranges.isEmpty()
                        ? null
                        : GlobalIndexLiveRowFilter.liveRows(
                                table, snapshot, partitionFilter, ranges);
        List<RoaringNavigableMap64> includeRows = new ArrayList<>(ranges.size());
        for (Range range : ranges) {
            // All batches sharing this range use the same read-only, range-relative bitmap.
            RoaringNavigableMap64 include = liveRows == null ? null : liveRows.relativeRange(range);
            if (include != null && include.getLongCardinality() == range.count()) {
                include = null;
            } else if (include != null && !include.isEmpty()) {
                include.runOptimize();
            }
            includeRows.add(include);
        }
        return new CentroidVectorSearchPlan(
                table, columnName, limit, centroidNprobe, options, indexType, splits, includeRows);
    }

    private static String checkIndexType(@Nullable String current, String next) {
        checkArgument(
                current == null || current.equals(next),
                "Centroid shuffle requires one index type, found %s and %s.",
                current,
                next);
        return next;
    }

    // Pruned partitions and all-null ranges have no probes. Check the index exists at the
    // planned snapshot, but never apply options from another partition to an empty selection.
    @Nullable
    private static String emptyPlanIndexType(
            FileStoreTable table,
            Snapshot snapshot,
            DataField field,
            @Nullable PartitionPredicate partitionFilter) {
        List<IndexManifestEntry> routers =
                table.store()
                        .newIndexFileHandler()
                        .scan(
                                snapshot,
                                entry -> {
                                    IndexFileMeta file = entry.indexFile();
                                    return CentroidIndexMeta.isRoutingModel(file)
                                            && file.globalIndexMeta().indexFieldId() == field.id();
                                });
        checkArgument(
                !routers.isEmpty(),
                "Centroid shuffle found no searchable centroid index ranges for column '%s'.",
                field.name());
        String type = null;
        for (IndexManifestEntry router : routers) {
            if (partitionFilter == null || partitionFilter.test(router.partition())) {
                type = checkIndexType(type, router.indexFile().indexType());
            }
        }
        return type;
    }

    private static int requiredCentroidNprobe(Map<String, String> options) {
        String configured = options.get(CENTROID_NPROBE);
        checkArgument(configured != null, "Centroid shuffle requires '%s'.", CENTROID_NPROBE);
        String message =
                "Centroid shuffle requires '" + CENTROID_NPROBE + "' to be a positive integer.";
        final int nprobe;
        try {
            nprobe = Integer.parseInt(configured);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(message, e);
        }
        checkArgument(nprobe > 0, message);
        return nprobe;
    }

    private CentroidVectorSearchPlan(
            FileStoreTable table,
            String columnName,
            int limit,
            int centroidNprobe,
            Map<String, String> options,
            @Nullable String indexType,
            List<IndexVectorSearchSplit> splits,
            List<RoaringNavigableMap64> includeRowIds) {
        this.table = table;
        this.columnName = columnName;
        this.limit = limit;
        this.centroidNprobe = centroidNprobe;
        this.options = new HashMap<>(options);
        this.indexType = indexType;
        this.splits = splits;
        this.includeRowIds = includeRowIds;
    }

    public int rangeCount() {
        return splits.size();
    }

    public Worker newRoutingWorker() {
        return new Worker(MAX_OPEN_ROUTERS);
    }

    public Worker newSearchWorker() {
        // Search visits each range contiguously in the sorted shuffle input.
        return new Worker(1);
    }

    /** Task-local owners for router readers. Shard reader lifetimes remain with the caller. */
    public final class Worker implements AutoCloseable {

        private final int maxOpenReaders;
        private final Map<Integer, CentroidBatchIndexReader> readers =
                new LinkedHashMap<>(16, 0.75f, true);

        private Worker(int maxOpenReaders) {
            this.maxOpenReaders = maxOpenReaders;
        }

        private final GlobalIndexer indexer =
                GlobalIndexer.createForRead(
                        indexType,
                        Collections.singletonList(table.rowType().getField(columnName)),
                        table.coreOptions().toConfiguration());

        private CentroidBatchIndexReader reader(int rangeId) {
            CentroidBatchIndexReader reader = readers.get(rangeId);
            if (reader == null) {
                if (readers.size() == maxOpenReaders) {
                    Iterator<CentroidBatchIndexReader> eldest = readers.values().iterator();
                    IOUtils.closeQuietly(eldest.next());
                    eldest.remove();
                }
                reader = openRange(rangeId);
                readers.put(rangeId, reader);
            }
            return reader;
        }

        private CentroidBatchIndexReader openRange(int rangeId) {
            IndexVectorSearchSplit split = splits.get(rangeId);
            IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
            List<GlobalIndexIOMeta> files = new ArrayList<>();
            for (IndexFileMeta indexFile : split.vectorIndexFiles()) {
                files.add(CentroidIndexMeta.file(indexFile, paths));
            }
            GlobalIndexFileReader fileReader =
                    file -> table.fileIO().newInputStream(file.filePath());
            GlobalIndexer rangeIndexer =
                    indexer instanceof VectorGlobalIndexer
                            ? ((VectorGlobalIndexer) indexer).forRead(fileReader, files)
                            : indexer;
            GlobalIndexReader reader =
                    rangeIndexer.createReader(
                            fileReader,
                            files,
                            split.rowRangeEnd() - split.rowRangeStart() + 1,
                            null,
                            GlobalIndexReadThreadPool.getExecutorService(
                                    table.coreOptions()
                                            .toConfiguration()
                                            .get(GLOBAL_INDEX_THREAD_NUM)));
            return (CentroidBatchIndexReader) reader;
        }

        public int[] route(int rangeId, float[] vector) {
            RoaringNavigableMap64 include = includeRowIds.get(rangeId);
            if (include != null && include.isEmpty()) {
                return NO_CENTROIDS;
            }
            return reader(rangeId).route(vector, centroidNprobe);
        }

        public GlobalIndexReader openShard(int rangeId, int centroidId) {
            GlobalIndexReader shard = reader(rangeId).openCentroidShard(centroidId);
            if (shard == null) {
                throw new IllegalStateException("Missing routed centroid shard " + centroidId);
            }
            return shard;
        }

        public List<Optional<ScoredGlobalIndexResult>> search(
                int rangeId, GlobalIndexReader shard, float[][] vectors) {
            BatchVectorSearch batch =
                    new BatchVectorSearch(vectors, limit, columnName, options)
                            .withIncludeRowIds(includeRowIds.get(rangeId));
            List<Optional<ScoredGlobalIndexResult>> results =
                    shard.visitBatchVectorSearch(batch).join();
            long offset = splits.get(rangeId).rowRangeStart();
            if (offset == 0) {
                return results;
            }
            // Only hits cross back into table row-ID space. The filter stays range-relative.
            List<Optional<ScoredGlobalIndexResult>> shifted = new ArrayList<>(results.size());
            for (Optional<ScoredGlobalIndexResult> result : results) {
                shifted.add(result.map(hit -> hit.offset(offset)));
            }
            return shifted;
        }

        @Override
        public void close() {
            readers.values().forEach(IOUtils::closeQuietly);
            readers.clear();
        }
    }
}
