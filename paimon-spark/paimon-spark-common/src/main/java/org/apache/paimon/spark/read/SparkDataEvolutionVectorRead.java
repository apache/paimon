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

package org.apache.paimon.spark.read;

import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.GlobalIndexResultSerializer;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataEvolutionVectorRead;
import org.apache.paimon.table.source.IndexVectorSearchSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.SerializableFunction;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;

/**
 * Spark-aware {@link DataEvolutionVectorRead} that distributes grouped vector index evaluation
 * across the Spark cluster instead of evaluating them with the local thread pool.
 */
public class SparkDataEvolutionVectorRead extends DataEvolutionVectorRead {

    private static final long serialVersionUID = 1L;

    public SparkDataEvolutionVectorRead(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            int limit,
            DataField vectorColumn,
            float[] vector,
            @Nullable Map<String, String> options) {
        this(table, partitionFilter, filter, limit, vectorColumn, vector, options, null);
    }

    public SparkDataEvolutionVectorRead(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionFilter,
            @Nullable Predicate filter,
            int limit,
            DataField vectorColumn,
            float[] vector,
            @Nullable Map<String, String> options,
            @Nullable float[][] queryMatrix) {
        super(table, partitionFilter, filter, limit, vectorColumn, vector, options, queryMatrix);
    }

    @Override
    protected ScoredGlobalIndexResult readIndexed(
            List<IndexVectorSearchSplit> splits, GlobalIndexer globalIndexer) {
        if (splits.isEmpty()) {
            return ScoredGlobalIndexResult.createEmpty();
        }

        int parallelism = sparkParallelism();
        if (splits.size() < parallelism * 2) {
            return super.readIndexed(splits, globalIndexer);
        }

        List<RoaringNavigableMap64> preFilters = preFilters(splits);
        String indexType = vectorIndexType(splits);
        int searchLimit = indexedSearchLimit(indexType);
        List<SerializedSplit> serializedSplits = new ArrayList<>(splits.size());
        for (int i = 0; i < splits.size(); i++) {
            try {
                IndexVectorSearchSplit split = splits.get(i);
                RoaringNavigableMap64 preFilter = preFilters.isEmpty() ? null : preFilters.get(i);
                RoaringNavigableMap64 exactMatches = postFilterMatches(split);
                serializedSplits.add(
                        new SerializedSplit(
                                InstantiationUtil.serializeObject(split),
                                preFilter == null
                                        ? null
                                        : InstantiationUtil.serializeObject(preFilter),
                                exactMatches == null
                                        ? null
                                        : InstantiationUtil.serializeObject(exactMatches)));
            } catch (IOException e) {
                throw new RuntimeException("Failed to serialize VectorSearchSplit", e);
            }
        }
        List<List<SerializedSplit>> splitGroups = splitGroups(serializedSplits, parallelism);
        SerializableFunction<List<SerializedSplit>, byte[]> task =
                group -> {
                    if (group.isEmpty()) {
                        return null;
                    }
                    List<IndexVectorSearchSplit> groupSplits = new ArrayList<>(group.size());
                    for (SerializedSplit serializedSplit : group) {
                        groupSplits.add(deserializeSplit(serializedSplit.split));
                    }

                    GlobalIndexer taskGlobalIndexer = createGlobalIndexer(groupSplits);
                    IndexPathFactory indexPathFactory =
                            table.store().pathFactory().globalIndexFileFactory();

                    ExecutorService executor =
                            GlobalIndexReadThreadPool.getExecutorService(
                                    Math.min(parallelism, group.size()));
                    List<CompletableFuture<Optional<ScoredGlobalIndexResult>>> futures =
                            new ArrayList<>(group.size());
                    for (int i = 0; i < groupSplits.size(); i++) {
                        IndexVectorSearchSplit split = groupSplits.get(i);
                        futures.add(
                                eval(
                                        taskGlobalIndexer,
                                        indexPathFactory,
                                        split.rowRangeStart(),
                                        split.rowRangeEnd(),
                                        split.vectorIndexFiles(),
                                        vector,
                                        searchLimit,
                                        deserializePreFilter(group.get(i).preFilter),
                                        deserializePreFilter(group.get(i).exactMatches),
                                        executor));
                    }
                    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
                    List<ScoredGlobalIndexResult> results = new ArrayList<>(futures.size());
                    for (CompletableFuture<Optional<ScoredGlobalIndexResult>> f : futures) {
                        Optional<ScoredGlobalIndexResult> next = f.join();
                        if (next.isPresent()) {
                            results.add(next.get());
                        }
                    }
                    ScoredGlobalIndexResult merged = mergeIndexedCandidates(results);
                    ScoredGlobalIndexResult result =
                            queryMatrix == null
                                    ? merged.topK(searchLimit)
                                    : maybeRerankIndexedResult(
                                            merged, indexType, taskGlobalIndexer, vector);
                    if (result.results().isEmpty()) {
                        return null;
                    }
                    try {
                        return new GlobalIndexResultSerializer().serialize(result);
                    } catch (IOException e) {
                        throw new RuntimeException(
                                "Failed to serialize ScoredGlobalIndexResult", e);
                    }
                };

        List<byte[]> remoteResults = mapInSpark(splitGroups, task, splitGroups.size());

        if (queryMatrix != null) {
            return mergeRemoteResults(remoteResults);
        }
        return maybeRerankIndexedResult(
                mergeRemoteResults(remoteResults, searchLimit), indexType, globalIndexer, vector);
    }

    @Override
    protected ScoredGlobalIndexResult readRawSearch(
            List<Range> rawRowRanges,
            @Nullable RoaringNavigableMap64 preFilter,
            @Nullable GlobalIndexer globalIndexer,
            float[] queryVector) {
        if (rawRowRanges.isEmpty()) {
            return ScoredGlobalIndexResult.createEmpty();
        }

        int parallelism = sparkParallelism();
        if (rawRowCount(rawRowRanges) < parallelism * 2L) {
            return super.readRawSearch(rawRowRanges, preFilter, globalIndexer, queryVector);
        }

        String metric = rawSearchMetric(globalIndexer);
        List<List<Range>> rangeGroups = rangeGroups(rawRowRanges, parallelism);
        List<SerializedSplit> serializedSplits = new ArrayList<>(rangeGroups.size());
        for (List<Range> rangeGroup : rangeGroups) {
            try {
                serializedSplits.add(
                        new SerializedSplit(
                                InstantiationUtil.serializeObject(rangeGroup),
                                preFilter == null
                                        ? null
                                        : InstantiationUtil.serializeObject(preFilter),
                                null));
            } catch (IOException e) {
                throw new RuntimeException("Failed to serialize raw vector row ranges", e);
            }
        }
        List<List<SerializedSplit>> splitGroups = splitGroups(serializedSplits, parallelism);

        SerializableFunction<List<SerializedSplit>, byte[]> task =
                group -> {
                    List<ScoredGlobalIndexResult> results = new ArrayList<>(group.size());
                    for (SerializedSplit serializedSplit : group) {
                        List<Range> rowRanges = deserializeRanges(serializedSplit.split);
                        ScoredGlobalIndexResult splitResult =
                                readRawSearch(
                                        rowRanges,
                                        deserializePreFilter(serializedSplit.preFilter),
                                        metric,
                                        queryVector);
                        results.add(splitResult);
                    }
                    ScoredGlobalIndexResult result =
                            ScoredGlobalIndexResult.merge(results).topK(limit);
                    if (result.results().isEmpty()) {
                        return null;
                    }
                    try {
                        return new GlobalIndexResultSerializer().serialize(result);
                    } catch (IOException e) {
                        throw new RuntimeException(
                                "Failed to serialize ScoredGlobalIndexResult", e);
                    }
                };

        List<byte[]> remoteResults = mapInSpark(splitGroups, task, splitGroups.size());
        return mergeRemoteResults(remoteResults);
    }

    protected int sparkParallelism() {
        return Math.max(1, table.coreOptions().toConfiguration().get(GLOBAL_INDEX_THREAD_NUM));
    }

    protected SparkEngineContext createEngineContext() {
        return new SparkEngineContext();
    }

    protected <I, O> List<O> mapInSpark(
            List<I> data, SerializableFunction<I, O> func, int parallelism) {
        return createEngineContext().map(data, func, parallelism);
    }

    private IndexVectorSearchSplit deserializeSplit(byte[] bytes) {
        try {
            return InstantiationUtil.deserializeObject(
                    bytes, Thread.currentThread().getContextClassLoader());
        } catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException("Failed to deserialize VectorSearchSplit", e);
        }
    }

    private List<Range> deserializeRanges(byte[] bytes) {
        try {
            return InstantiationUtil.deserializeObject(
                    bytes, Thread.currentThread().getContextClassLoader());
        } catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException("Failed to deserialize raw vector row ranges", e);
        }
    }

    @Nullable
    private RoaringNavigableMap64 deserializePreFilter(@Nullable byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        try {
            return InstantiationUtil.deserializeObject(
                    bytes, Thread.currentThread().getContextClassLoader());
        } catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException("Failed to deserialize vector pre-filter", e);
        }
    }

    private List<List<SerializedSplit>> splitGroups(
            List<SerializedSplit> serializedSplits, int parallelism) {
        List<List<SerializedSplit>> groups = new ArrayList<>(parallelism);
        int groupSize = (serializedSplits.size() + parallelism - 1) / parallelism;
        for (int start = 0; start < serializedSplits.size(); start += groupSize) {
            groups.add(
                    new ArrayList<>(
                            serializedSplits.subList(
                                    start, Math.min(start + groupSize, serializedSplits.size()))));
        }
        return groups;
    }

    private ScoredGlobalIndexResult mergeRemoteResults(List<byte[]> remoteResults) {
        return mergeRemoteResults(remoteResults, limit);
    }

    private ScoredGlobalIndexResult mergeRemoteResults(List<byte[]> remoteResults, int topK) {
        List<ScoredGlobalIndexResult> results = new ArrayList<>(remoteResults.size());
        GlobalIndexResultSerializer serializer = new GlobalIndexResultSerializer();
        for (byte[] bytes : remoteResults) {
            if (bytes != null) {
                try {
                    results.add(serializer.deserialize(bytes));
                } catch (IOException e) {
                    throw new RuntimeException("Failed to deserialize ScoredGlobalIndexResult", e);
                }
            }
        }
        return ScoredGlobalIndexResult.merge(results).topK(topK);
    }

    private List<List<Range>> rangeGroups(List<Range> ranges, int parallelism) {
        long rowCount = rawRowCount(ranges);
        int groupCount = (int) Math.min(parallelism, rowCount);
        long targetRowsPerGroup = (rowCount - 1) / groupCount + 1;

        List<List<Range>> groups = new ArrayList<>(groupCount);
        List<Range> currentGroup = new ArrayList<>();
        long currentRows = 0;
        for (Range range : ranges) {
            long from = range.from;
            while (from <= range.to) {
                if (currentRows == targetRowsPerGroup) {
                    groups.add(currentGroup);
                    currentGroup = new ArrayList<>();
                    currentRows = 0;
                }
                long remainingGroupRows = targetRowsPerGroup - currentRows;
                long to = Math.min(range.to, from + remainingGroupRows - 1);
                Range next = new Range(from, to);
                currentGroup.add(next);
                currentRows += next.count();
                from = to + 1;
            }
        }
        if (!currentGroup.isEmpty()) {
            groups.add(currentGroup);
        }
        return groups;
    }

    private long rawRowCount(List<Range> ranges) {
        long rowCount = 0;
        for (Range range : ranges) {
            long count = range.count();
            if (Long.MAX_VALUE - rowCount < count) {
                return Long.MAX_VALUE;
            }
            rowCount += count;
        }
        return rowCount;
    }

    private static class SerializedSplit implements java.io.Serializable {

        private static final long serialVersionUID = 1L;

        private final byte[] split;
        @Nullable private final byte[] preFilter;
        @Nullable private final byte[] exactMatches;

        private SerializedSplit(
                byte[] split, @Nullable byte[] preFilter, @Nullable byte[] exactMatches) {
            this.split = split;
            this.preFilter = preFilter;
            this.exactMatches = exactMatches;
        }
    }
}
