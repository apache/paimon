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

package org.apache.paimon.spark.globalindex;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.GlobalIndexColumnUpdateAction;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.CentroidVectorGlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexFileReadWrite;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.VectorTrainingModel;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexWriter;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexer;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.globalindex.bitmap.CentroidScalarIndex;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.sort.BinaryExternalSortBuffer;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.MutableObjectIteratorAdapter;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.ThreadPoolUtils;

import org.apache.paimon.shade.guava30.com.google.common.collect.Iterators;
import org.apache.paimon.shade.guava30.com.google.common.collect.PeekingIterator;

import org.apache.spark.HashPartitioner;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.util.TaskCompletionListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;
import java.util.stream.Collectors;

import scala.Tuple2;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Build a router and its shards for each contiguous range, then commit all files together. */
public class CentroidGlobalIndexTopoBuilder implements GlobalIndexTopologyBuilder {
    private static final Logger LOG = LoggerFactory.getLogger(CentroidGlobalIndexTopoBuilder.class);

    @Override
    public List<CommitMessage> buildIndex(
            SparkSession spark,
            DataSourceV2Relation relation,
            PartitionPredicate partitionPredicate,
            FileStoreTable table,
            String indexType,
            RowType readType,
            DataField indexField,
            Options options)
            throws IOException {
        return buildIndex(
                spark,
                relation,
                partitionPredicate,
                table,
                indexType,
                readType,
                indexField,
                Collections.emptyList(),
                options);
    }

    @Override
    public List<CommitMessage> buildIndex(
            SparkSession spark,
            DataSourceV2Relation relation,
            PartitionPredicate partitionPredicate,
            FileStoreTable table,
            String indexType,
            RowType readType,
            DataField indexField,
            List<DataField> extraFields,
            Options options)
            throws IOException {
        return buildIndex(
                spark,
                partitionPredicate,
                table,
                indexType,
                readType,
                indexField,
                CentroidIndexFields.bitmapFields(extraFields),
                options);
    }

    public List<CommitMessage> buildIndex(
            SparkSession spark,
            PartitionPredicate partitionPredicate,
            FileStoreTable table,
            String indexType,
            RowType readType,
            DataField indexField,
            Map<DataField, String> scalarFields,
            Options options)
            throws IOException {
        CentroidVectorGlobalIndexer indexer = createIndexer(indexType, indexField, options);
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(),
                "Centroid sharding requires a Data Evolution table.");
        checkArgument(
                scalarFields.isEmpty()
                        || table.coreOptions().globalIndexColumnUpdateAction()
                                != GlobalIndexColumnUpdateAction.IGNORE,
                "Centroid scalar fields require THROW_ERROR or DROP_PARTITION_INDEX.");
        validateScalarFields(scalarFields);
        Map<Integer, String> extraFieldIndexTypes =
                CentroidIndexFields.extraFieldIndexTypes(scalarFields);
        List<DataField> extraFields = new ArrayList<>(scalarFields.keySet());
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            return Collections.emptyList();
        }
        Map<BinaryRow, Map<Range, List<IndexedSplit>>> groups =
                groupSplits(table, scanData(table, snapshot, partitionPredicate), options, null);
        List<RangeBuild> ranges = new ArrayList<>();
        for (Map.Entry<BinaryRow, Map<Range, List<IndexedSplit>>> partition : groups.entrySet()) {
            for (Map.Entry<Range, List<IndexedSplit>> group : partition.getValue().entrySet()) {
                BuildContext context =
                        new BuildContext(
                                table,
                                readType,
                                indexField,
                                extraFields,
                                extraFieldIndexTypes,
                                options,
                                partition.getKey(),
                                snapshot.id(),
                                table.schema().id(),
                                group.getKey(),
                                group.getKey(),
                                indexType);
                ranges.add(
                        new RangeBuild(context, group.getValue(), null, Collections.emptyList()));
            }
        }
        List<CommitMessage> messages = buildRanges(spark, ranges, indexer, options);
        for (Map.Entry<BinaryRow, List<IndexFileMeta>> entry :
                scanIndexes(table, snapshot, indexType, indexField, partitionPredicate)
                        .entrySet()) {
            messages.add(
                    CentroidIndexFields.commitMessage(
                            entry.getKey(),
                            0,
                            Collections.emptyList(),
                            entry.getValue(),
                            snapshot.id()));
        }
        return messages;
    }

    public static List<CommitMessage> appendShards(
            SparkSession spark,
            FileStoreTable table,
            String indexType,
            DataField indexField,
            @Nullable PartitionPredicate partitionPredicate,
            Options options)
            throws IOException {
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(),
                "Centroid sharding requires a Data Evolution table.");
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        Map<BinaryRow, List<IndexFileMeta>> indexes =
                snapshot == null
                        ? Collections.emptyMap()
                        : scanIndexes(table, snapshot, indexType, indexField, partitionPredicate);
        Map<BinaryRow, NavigableMap<Long, List<IndexFileMeta>>> centroidGroups = new HashMap<>();
        Map<BinaryRow, RowRangeIndex> coverage = new HashMap<>();
        indexes.forEach(
                (partition, files) -> {
                    List<Range> ranges = new ArrayList<>();
                    for (IndexFileMeta file : files) {
                        GlobalIndexMeta meta = file.globalIndexMeta();
                        ranges.add(meta.rowRange());
                        if (CentroidIndexMeta.isWrapped(meta.indexMeta())) {
                            centroidGroups
                                    .computeIfAbsent(partition, key -> new TreeMap<>())
                                    .computeIfAbsent(meta.rowRangeEnd(), key -> new ArrayList<>())
                                    .add(file);
                        }
                    }
                    coverage.put(partition, RowRangeIndex.create(ranges));
                });
        checkArgument(
                !centroidGroups.isEmpty(),
                "No centroid %s index on column '%s' in the selected partitions.",
                indexType,
                indexField.name());
        Options centroidOptions = new Options(options.toMap(), options);
        centroidOptions.setString(indexType + ".sharding", "centroid");

        List<ManifestEntry> entries = new ArrayList<>();
        List<Range> unindexed = new ArrayList<>();
        for (ManifestEntry entry : scanData(table, snapshot, partitionPredicate)) {
            if (!centroidGroups.containsKey(entry.partition())
                    || entry.file().firstRowId() == null) {
                continue;
            }
            Range source = entry.file().nonNullRowIdRange();
            RowRangeIndex indexed = coverage.get(entry.partition());
            if (!indexed.contains(source)) {
                entries.add(entry);
                unindexed.addAll(source.exclude(indexed.intersectedRanges(source.from, source.to)));
            }
        }
        Map<BinaryRow, Map<Range, List<IndexedSplit>>> groups =
                groupSplits(table, entries, options, unindexed);
        List<RangeBuild> ranges = new ArrayList<>();
        RowType rowType = table.rowType();
        for (Map.Entry<BinaryRow, Map<Range, List<IndexedSplit>>> partition : groups.entrySet()) {
            NavigableMap<Long, List<IndexFileMeta>> existing =
                    centroidGroups.get(partition.getKey());
            for (Map.Entry<Range, List<IndexedSplit>> group : partition.getValue().entrySet()) {
                Range source = group.getKey();
                Map.Entry<Long, List<IndexFileMeta>> preceding =
                        existing.floorEntry(source.from - 1);
                List<IndexFileMeta> template =
                        preceding == null ? existing.firstEntry().getValue() : preceding.getValue();
                IndexFileMeta router =
                        template.stream()
                                .filter(CentroidIndexMeta::isRoutingModel)
                                .findFirst()
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "Missing centroid router."));
                GlobalIndexMeta meta = router.globalIndexMeta();
                List<DataField> extras = meta.getExtraFields(rowType);
                Map<Integer, String> extraFieldIndexTypes =
                        CentroidIndexMeta.extraFieldIndexTypes(template);
                validateScalarFields(
                        CentroidIndexFields.scalarFields(extras, extraFieldIndexTypes));
                checkArgument(
                        extras.isEmpty()
                                || table.coreOptions().globalIndexColumnUpdateAction()
                                        != GlobalIndexColumnUpdateAction.IGNORE,
                        "Centroid scalar fields require THROW_ERROR or DROP_PARTITION_INDEX.");
                List<IndexFileMeta> replaced =
                        meta.rowRangeEnd() == source.from - 1 ? template : Collections.emptyList();
                Range indexRange =
                        replaced.isEmpty() ? source : new Range(meta.rowRangeStart(), source.to);
                RowType readType =
                        SpecialFields.rowTypeWithRowId(new RowType(meta.getIndexedFields(rowType)));
                BuildContext context =
                        new BuildContext(
                                table,
                                readType,
                                indexField,
                                extras,
                                extraFieldIndexTypes,
                                centroidOptions,
                                partition.getKey(),
                                snapshot.id(),
                                table.schema().id(),
                                source,
                                indexRange,
                                indexType);
                ranges.add(new RangeBuild(context, group.getValue(), router, replaced));
            }
        }
        return buildRanges(
                spark,
                ranges,
                createIndexer(indexType, indexField, centroidOptions),
                centroidOptions);
    }

    private static List<ManifestEntry> scanData(
            FileStoreTable table, Snapshot snapshot, @Nullable PartitionPredicate partitionFilter) {
        return table.store()
                .newScan()
                .withSnapshot(snapshot)
                .withPartitionFilter(partitionFilter)
                .plan()
                .files();
    }

    private static Map<BinaryRow, Map<Range, List<IndexedSplit>>> groupSplits(
            FileStoreTable table,
            List<ManifestEntry> entries,
            Options options,
            @Nullable List<Range> ranges) {
        List<IndexedSplit> splits =
                GlobalIndexBuilderUtils.createShardIndexedSplits(
                        table,
                        entries,
                        DefaultGlobalIndexTopoBuilder.rowsPerShard(options),
                        ranges);
        Map<BinaryRow, List<Pair<Range, IndexedSplit>>> partitionSplits = new HashMap<>();
        for (IndexedSplit split : splits) {
            partitionSplits
                    .computeIfAbsent(split.dataSplit().partition(), key -> new ArrayList<>())
                    .add(Pair.of(split.rowRanges().get(0), split));
        }
        return GlobalIndexBuilderUtils.groupSplitsByRange(partitionSplits);
    }

    private static List<CommitMessage> buildRanges(
            SparkSession spark,
            List<RangeBuild> ranges,
            CentroidVectorGlobalIndexer indexer,
            Options options)
            throws IOException {
        JavaSparkContext sc = new JavaSparkContext(spark.sparkContext());
        List<CommitMessage> messages = new ArrayList<>();
        if (!ranges.isEmpty()) {
            int budget = DefaultGlobalIndexTopoBuilder.parallelism(Integer.MAX_VALUE, options);
            // Bound both the number of driver-side training plans and concurrent Spark tasks.
            int driverSlots =
                    Math.min(sc.defaultParallelism(), Runtime.getRuntime().availableProcessors());
            int workers = Math.min(ranges.size(), Math.min(driverSlots, budget));
            // Give larger input ranges their share of the slots before scheduling tiny ones.
            ranges.sort((a, b) -> Integer.compare(b.splits.size(), a.splits.size()));
            ExecutorService pool =
                    ThreadPoolUtils.createCachedThreadPool(workers, "centroid-build");
            try {
                for (int start = 0; start < ranges.size(); ) {
                    long splitsInBatch = 0;
                    int end = start;
                    while (end < ranges.size() && end - start < workers) {
                        int splitCount = ranges.get(end).splits.size();
                        if ((long) budget * splitCount < splitsInBatch + splitCount) {
                            // This range would get less than one slot. Start it in the next batch.
                            break;
                        }
                        splitsInBatch += splitCount;
                        end++;
                    }
                    final long totalSplits = splitsInBatch;
                    try (ThreadPoolUtils.CloseableBatchIterator<CommitMessage> built =
                            ThreadPoolUtils.sequentialBatchedExecuteCloseable(
                                    pool,
                                    range -> {
                                        int slots =
                                                (int)
                                                        ((long) budget
                                                                * range.splits.size()
                                                                / totalSplits);
                                        try {
                                            return buildRange(sc, range, indexer, slots);
                                        } catch (IOException e) {
                                            throw new UncheckedIOException(e);
                                        }
                                    },
                                    ranges.subList(start, end),
                                    workers)) {
                        built.forEachRemaining(messages::add);
                    }
                    start = end;
                }
            } catch (UncheckedIOException e) {
                throw e.getCause();
            } finally {
                pool.shutdown();
            }
        }
        return messages;
    }

    private static Map<BinaryRow, List<IndexFileMeta>> scanIndexes(
            FileStoreTable table,
            Snapshot snapshot,
            String indexType,
            DataField indexField,
            @Nullable PartitionPredicate partitionPredicate) {
        return table.store().newIndexFileHandler().scan(snapshot, indexType).stream()
                .filter(
                        entry ->
                                partitionPredicate == null
                                        || partitionPredicate.test(entry.partition()))
                .filter(
                        entry ->
                                entry.indexFile().globalIndexMeta() != null
                                        && entry.indexFile().globalIndexMeta().indexFieldId()
                                                == indexField.id())
                .collect(
                        Collectors.groupingBy(
                                IndexManifestEntry::partition,
                                Collectors.mapping(
                                        IndexManifestEntry::indexFile, Collectors.toList())));
    }

    private static List<CommitMessage> buildRange(
            JavaSparkContext sc, RangeBuild build, CentroidVectorGlobalIndexer indexer, int slots)
            throws IOException {
        BuildContext context = build.context;
        List<IndexedSplit> splits = build.splits;
        byte[] modelMetadata = null;
        byte[] existingPayload = null;
        int existingNlist = -1;
        if (build.router != null) {
            CentroidIndexFile router =
                    (CentroidIndexFile)
                            CentroidIndexMeta.file(
                                    build.router,
                                    context.table.store().pathFactory().globalIndexFileFactory());
            byte[] model = indexer.readRoutingModel(context.io(), router);
            modelMetadata = router.metadata();
            indexer = indexer.forRoutingModel(model, modelMetadata);
            if (model.length > 0) {
                existingPayload = model;
                existingNlist = router.nlist();
            }
        }
        List<byte[]> serializedSplits = new ArrayList<>(splits.size());
        for (IndexedSplit split : splits) {
            serializedSplits.add(InstantiationUtil.serializeObject(split));
        }
        byte[] contextBytes = InstantiationUtil.serializeObject(context);
        JavaRDD<byte[]> inputSplits =
                sc.parallelize(serializedSplits, Math.min(splits.size(), slots));
        JavaRDD<InternalRow> trainingRows =
                inputSplits.mapPartitions(
                        input -> {
                            BuildContext restored = BuildContext.restore(contextBytes);
                            return new VectorRows(restored, input, restored.trainingReadType());
                        });
        byte[] payload =
                existingPayload == null
                        ? train(
                                sc,
                                contextBytes,
                                trainingRows,
                                indexer,
                                context.getter(context.trainingReadType()),
                                modelMetadata)
                        : existingPayload;
        boolean reuseRouter =
                !build.replaced.isEmpty() && (existingPayload != null || payload == null);
        List<CommitMessage> messages = new ArrayList<>();
        // Replacing an empty router must also carry the scan that established the old null range.
        byte[] routerSourceMeta =
                build.replaced.isEmpty()
                        ? context.sourceMeta()
                        : build.router.globalIndexMeta().sourceMeta();
        if (payload == null) {
            extendRange(build, messages, reuseRouter, false);
            // Record coverage so an all-null interval also satisfies index visibility checks.
            if (!reuseRouter) {
                messages.add(writeRouter(context, indexer, new byte[0], 0, routerSourceMeta, true));
            }
            return messages;
        }
        int nlist;
        try (VectorTrainingModel model = indexer.restoreTrainingModel(payload)) {
            nlist = model.nlist();
        }
        if (existingPayload != null) {
            checkState(nlist == existingNlist, "Routing nlist differs from manifest metadata.");
        }
        byte[] routingMetadata = modelMetadata;
        Broadcast<byte[]> broadcast = sc.broadcast(payload);
        try {
            int parallelism = (int) Math.min((long) nlist + context.extraFields().size(), slots);
            JavaRDD<InternalRow> routedRows =
                    context.hasScalarFields()
                            ? inputSplits.mapPartitions(
                                    input -> {
                                        BuildContext restored = BuildContext.restore(contextBytes);
                                        return new VectorRows(restored, input, restored.readType);
                                    })
                            : trainingRows;
            // Keep the shuffle payload compatible with strict Spark Kryo registration.
            JavaPairRDD<Integer, Tuple2<Long, Tuple2<float[], byte[]>>> assigned =
                    routedRows.mapPartitionsToPair(
                            input ->
                                    route(
                                            BuildContext.restore(contextBytes),
                                            input,
                                            broadcast.value()));
            List<byte[]> results =
                    assigned.repartitionAndSortWithinPartitions(new HashPartitioner(parallelism))
                            .mapPartitions(
                                    input ->
                                            writeFiles(
                                                    BuildContext.restore(contextBytes),
                                                    input,
                                                    broadcast.value(),
                                                    routingMetadata))
                            .collect();
            extendRange(build, messages, reuseRouter, !results.isEmpty());
            messages.addAll(CommitMessageSerializer.deserializeAll(results));
            if (!reuseRouter) {
                messages.add(
                        writeRouter(
                                context,
                                indexer,
                                payload,
                                nlist,
                                routerSourceMeta,
                                results.isEmpty()));
            }
            return messages;
        } finally {
            broadcast.destroy();
        }
    }

    private static void extendRange(
            RangeBuild build,
            List<CommitMessage> messages,
            boolean reuseRouter,
            boolean populated) {
        if (build.replaced.isEmpty()) {
            return;
        }
        BuildContext context = build.context;
        List<IndexFileMeta> retained = new ArrayList<>();
        for (IndexFileMeta file : build.replaced) {
            if (CentroidIndexMeta.isRoutingModel(file)) {
                if (!reuseRouter) {
                    continue;
                }
                // The first scalar files now describe the fields of a previously empty range.
                if (populated
                        && build.replaced.size() == 1
                        && !context.extraFieldIndexTypes.isEmpty()) {
                    GlobalIndexMeta meta = file.globalIndexMeta();
                    file =
                            CentroidIndexFields.withExtraFields(
                                    file,
                                    meta.extraFieldIds(),
                                    meta.sourceMeta(),
                                    Collections.emptyMap());
                }
            }
            retained.add(CentroidIndexMeta.extendRange(file, context.indexRange.to));
        }
        messages.add(
                CentroidIndexFields.commitMessage(
                        context.partition, 0, retained, build.replaced, context.snapshotId));
    }

    private static CommitMessage writeRouter(
            BuildContext context,
            CentroidVectorGlobalIndexer indexer,
            byte[] payload,
            int nlist,
            @Nullable byte[] sourceMeta,
            boolean emptyRange)
            throws IOException {
        GlobalIndexFileReadWrite io = context.io();
        String modelFileName =
                "vector-"
                        + context.indexType
                        + "-global-index-training-model-"
                        + UUID.randomUUID()
                        + ".index";
        String modelFilePath =
                context.table
                        .store()
                        .pathFactory()
                        .globalIndexFileFactory()
                        .newPathFromName(modelFileName)
                        .toString();
        IndexFileMeta modelMeta =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                                context.table.fileIO(),
                                context.table.coreOptions(),
                                context.indexRange,
                                context.indexFields,
                                context.indexType,
                                Collections.singletonList(
                                        CentroidIndexMeta.router(
                                                indexer.writeRoutingModel(
                                                        io, modelFilePath, payload),
                                                nlist)),
                                sourceMeta)
                        .get(0);
        if (emptyRange && !context.extraFieldIndexTypes.isEmpty()) {
            modelMeta =
                    CentroidIndexFields.withExtraFields(
                            modelMeta,
                            modelMeta.globalIndexMeta().extraFieldIds(),
                            sourceMeta,
                            context.extraFieldIndexTypes);
        }
        return context.message(Collections.singletonList(modelMeta));
    }

    @Nullable
    private static byte[] train(
            JavaSparkContext sc,
            byte[] contextBytes,
            JavaRDD<InternalRow> rows,
            CentroidVectorGlobalIndexer indexer,
            InternalRow.FieldGetter getter,
            @Nullable byte[] modelMetadata) {
        // Count actual non-null rows at the pinned snapshot. Row-ID spans can contain
        // gaps, nulls and deletions, so a split's planned row count is insufficient.
        List<Long> counts =
                rows.mapPartitions(
                                input -> {
                                    long count = 0;
                                    while (input.hasNext()) {
                                        input.next();
                                        count++;
                                    }
                                    return Collections.singletonList(count).iterator();
                                })
                        .collect();
        long[] offsets = new long[counts.size() + 1];
        for (int i = 0; i < counts.size(); i++) {
            offsets[i + 1] = Math.addExact(offsets[i], counts.get(i));
        }
        long total = offsets[counts.size()];
        if (total == 0) {
            return null;
        }
        long[] positions = indexer.planGlobalTrainingSample(total);
        int sampleSize = positions.length;
        LOG.info(
                "Sampling {} of {} non-null vectors across {} Spark input partitions for centroid training",
                sampleSize,
                total,
                counts.size());
        Broadcast<Tuple2<long[], int[]>> plan =
                sc.broadcast(CentroidTrainingSample.plan(positions));
        try {
            JavaRDD<Tuple2<Integer, float[]>> samples =
                    rows.mapPartitionsWithIndex(
                            (partition, input) ->
                                    CentroidTrainingSample.select(
                                            plan.value(),
                                            input,
                                            getter,
                                            offsets[partition],
                                            offsets[partition + 1]),
                            false);
            return JavaPairRDD.fromJavaRDD(samples)
                    .repartitionAndSortWithinPartitions(new HashPartitioner(1))
                    .values()
                    .mapPartitions(
                            input -> {
                                CentroidVectorGlobalIndexer trainer =
                                        BuildContext.restore(contextBytes).indexer();
                                if (modelMetadata != null) {
                                    trainer = trainer.forRoutingModel(new byte[0], modelMetadata);
                                }
                                try (VectorTrainingModel model =
                                        trainer.trainGlobalModel(
                                                total,
                                                CentroidTrainingSample.batches(
                                                        input, sampleSize))) {
                                    return Collections.singletonList(model.serialize()).iterator();
                                }
                            })
                    .collect()
                    .get(0);
        } finally {
            plan.destroy();
        }
    }

    private static Iterator<Tuple2<Integer, Tuple2<Long, Tuple2<float[], byte[]>>>> route(
            BuildContext context, Iterator<InternalRow> input, byte[] payload) {
        VectorTrainingModel model = context.indexer().restoreTrainingModel(payload);
        closeOnTaskCompletion(model);
        InternalRow.FieldGetter getter = context.getter(context.readType);
        int idPosition = context.readType.getFieldIndex(SpecialFields.ROW_ID.name());
        List<InternalRow.FieldGetter> extraGetters = new ArrayList<>();
        List<KeySerializer> serializers = new ArrayList<>();
        for (DataField field : context.extraFields()) {
            extraGetters.add(
                    InternalRow.createFieldGetter(
                            field.type(), context.readType.getFieldIndex(field.name())));
            serializers.add(KeySerializer.create(field.type()));
        }
        long rowRangeSize = context.rowRange.count();
        return Iterators.concat(
                Iterators.transform(
                        input,
                        row -> {
                            float[] vector =
                                    VectorIndexUtils.toFloatArray(getter.getFieldOrNull(row));
                            int centroid = model.assignCentroid(vector);
                            long rowId = row.getLong(idPosition) - context.rowRange.from;
                            Tuple2<Integer, Tuple2<Long, Tuple2<float[], byte[]>>> vectorRow =
                                    new Tuple2<>(
                                            centroid,
                                            new Tuple2<>(rowId, new Tuple2<>(vector, null)));
                            if (extraGetters.isEmpty()) {
                                return Iterators.singletonIterator(vectorRow);
                            }
                            // Each negative key owns a scalar index file for the whole batch.
                            long indexedRowId =
                                    CentroidScalarIndex.encodeRowId(centroid, rowRangeSize, rowId);
                            List<Tuple2<Integer, Tuple2<Long, Tuple2<float[], byte[]>>>> entries =
                                    new ArrayList<>(1 + extraGetters.size());
                            for (int i = 0; i < extraGetters.size(); i++) {
                                Object value = extraGetters.get(i).getFieldOrNull(row);
                                byte[] key =
                                        value == null ? null : serializers.get(i).serialize(value);
                                entries.add(
                                        new Tuple2<>(
                                                -1 - i,
                                                new Tuple2<>(
                                                        indexedRowId, new Tuple2<>(null, key))));
                            }
                            entries.add(vectorRow);
                            return entries.iterator();
                        }));
    }

    static void closeOnTaskCompletion(AutoCloseable resource) {
        TaskContext.get()
                .addTaskCompletionListener(
                        (TaskCompletionListener)
                                ignored -> {
                                    try {
                                        resource.close();
                                    } catch (Exception e) {
                                        throw new RuntimeException(
                                                "Could not close centroid build resource", e);
                                    }
                                });
    }

    private static Iterator<byte[]> writeFiles(
            BuildContext context,
            Iterator<Tuple2<Integer, Tuple2<Long, Tuple2<float[], byte[]>>>> rows,
            byte[] payload,
            @Nullable byte[] modelMetadata)
            throws Exception {
        List<byte[]> commits = new ArrayList<>();
        PeekingIterator<Tuple2<Integer, Tuple2<Long, Tuple2<float[], byte[]>>>> input =
                Iterators.peekingIterator(rows);
        CentroidVectorGlobalIndexer indexer = context.indexer();
        if (modelMetadata != null) {
            indexer = indexer.forRoutingModel(payload, modelMetadata);
        }
        GlobalIndexFileReadWrite io = context.io();
        while (input.hasNext() && input.peek()._1() < 0) {
            int key = input.peek()._1();
            DataField field = context.extraFields().get(-1 - key);
            commits.add(
                    context.finish(
                            writeScalarIndex(
                                    context.options,
                                    io,
                                    input,
                                    key,
                                    field,
                                    TextMatch.INDEX_TYPE.equals(
                                            context.extraFieldIndexTypes.get(field.id())),
                                    context.rowIdOffset(),
                                    context.rowRange.count(),
                                    Tuple2::_2)));
        }
        while (input.hasNext()) {
            int centroid = input.peek()._1();
            GlobalIndexSingleColumnWriter writer = indexer.createCentroidWriter(io);
            try {
                while (input.hasNext() && input.peek()._1() == centroid) {
                    Tuple2<Long, Tuple2<float[], byte[]>> row = input.next()._2();
                    writer.write(row._2()._1(), row._1());
                }
                List<ResultEntry> files = new ArrayList<>();
                for (ResultEntry file : writer.finish()) {
                    files.add(
                            CentroidIndexMeta.shard(
                                    file,
                                    centroid,
                                    context.rowIdOffset(),
                                    context.rowRange.count()));
                }
                commits.add(context.finish(files));
            } finally {
                close(writer);
            }
        }
        return commits.iterator();
    }

    static void validateScalarFields(Map<DataField, String> scalarFields) {
        for (Map.Entry<DataField, String> entry : scalarFields.entrySet()) {
            DataField field = entry.getKey();
            if (TextMatch.INDEX_TYPE.equals(entry.getValue())) {
                checkArgument(
                        field.type().is(DataTypeFamily.CHARACTER_STRING),
                        "Centroid full-text field '%s' must be a character string.",
                        field.name());
                GlobalIndexerFactoryUtils.load(TextMatch.INDEX_TYPE);
            } else {
                checkArgument(
                        BitmapGlobalIndexerFactory.IDENTIFIER.equals(entry.getValue()),
                        "Unsupported centroid scalar index type '%s'.",
                        entry.getValue());
                KeySerializer.create(field.type());
            }
        }
    }

    static <T> List<ResultEntry> writeScalarIndex(
            Options options,
            GlobalIndexFileReadWrite files,
            PeekingIterator<Tuple2<Integer, Tuple2<Long, T>>> input,
            int key,
            DataField field,
            boolean fullText,
            long rowIdOffset,
            long rowRangeSize,
            Function<T, byte[]> encodedValue)
            throws Exception {
        if (!fullText) {
            return writeBitmap(
                    new CoreOptions(options),
                    files,
                    input,
                    key,
                    field,
                    rowIdOffset,
                    rowRangeSize,
                    encodedValue);
        }
        GlobalIndexer indexer =
                GlobalIndexer.create(
                        TextMatch.INDEX_TYPE, Collections.singletonList(field), options);
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter) indexer.createWriter(files);
        KeySerializer serializer = KeySerializer.create(field.type());
        try {
            while (input.hasNext() && input.peek()._1() == key) {
                Tuple2<Long, T> row = input.next()._2();
                byte[] bytes = encodedValue.apply(row._2());
                Object value =
                        bytes == null ? null : serializer.deserialize(MemorySlice.wrap(bytes));
                writer.write(value, row._1());
            }
            List<ResultEntry> entries = writer.finish();
            checkState(
                    entries.size() == 1,
                    "Expected one centroid full-text file for field '%s'.",
                    field.name());
            return Collections.singletonList(
                    CentroidIndexMeta.fullTextIndex(
                            entries.get(0), field.id(), rowIdOffset, rowRangeSize));
        } finally {
            close(writer);
        }
    }

    private static <T> List<ResultEntry> writeBitmap(
            CoreOptions options,
            GlobalIndexFileReadWrite files,
            PeekingIterator<Tuple2<Integer, Tuple2<Long, T>>> input,
            int key,
            DataField field,
            long rowIdOffset,
            long rowRangeSize,
            Function<T, byte[]> encodedValue)
            throws Exception {
        KeySerializer serializer = KeySerializer.create(field.type());
        try (IOManager ioManager = IOManager.create(System.getProperty("java.io.tmpdir"))) {
            BinaryExternalSortBuffer buffer =
                    BinaryExternalSortBuffer.create(
                            ioManager,
                            RowType.of(field, SpecialFields.ROW_ID),
                            new int[] {0},
                            Math.max(3L * options.pageSize(), options.writeBufferSize()),
                            options.pageSize(),
                            options.localSortMaxNumFileHandles(),
                            options.spillCompressOptions(),
                            options.writeBufferSpillDiskSize());
            try {
                while (input.hasNext() && input.peek()._1() == key) {
                    Tuple2<Long, T> row = input.next()._2();
                    byte[] bytes = encodedValue.apply(row._2());
                    Object value =
                            bytes == null ? null : serializer.deserialize(MemorySlice.wrap(bytes));
                    checkArgument(
                            buffer.write(GenericRow.of(value, row._1())),
                            "Centroid bitmap sort buffer could not accept a row.");
                }
                BitmapGlobalIndexer indexer =
                        new BitmapGlobalIndexer(
                                field, options.globalIndexOptions("bitmap", field.name()));
                try (BitmapGlobalIndexWriter bitmap = indexer.createWriter(files)) {
                    Iterator<InternalRow> rows =
                            new MutableObjectIteratorAdapter<>(
                                    buffer.sortedIterator(), new BinaryRow(2));
                    InternalRow.FieldGetter getter = InternalRow.createFieldGetter(field.type(), 0);
                    while (rows.hasNext()) {
                        InternalRow row = rows.next();
                        Object value = getter.getFieldOrNull(row);
                        bitmap.write(
                                value instanceof BinaryString
                                        ? ((BinaryString) value).copy()
                                        : value,
                                row.getLong(1));
                    }
                    return bitmap.finish().stream()
                            .map(
                                    file ->
                                            CentroidIndexMeta.scalarIndex(
                                                    file, field.id(), rowIdOffset, rowRangeSize))
                            .collect(Collectors.toList());
                }
            } finally {
                buffer.clear();
            }
        }
    }

    private static void close(Object resource) throws IOException {
        if (resource instanceof Closeable) {
            ((Closeable) resource).close();
        }
    }

    static CentroidVectorGlobalIndexer createIndexer(
            String indexType, DataField field, Options options) {
        GlobalIndexer indexer =
                GlobalIndexer.create(indexType, Collections.singletonList(field), options);
        checkArgument(
                indexer instanceof CentroidVectorGlobalIndexer,
                "Index '%s' does not support centroid sharding.",
                indexType);
        return (CentroidVectorGlobalIndexer) indexer;
    }

    private static final class RangeBuild {
        final BuildContext context;
        final List<IndexedSplit> splits;
        @Nullable final IndexFileMeta router;
        final List<IndexFileMeta> replaced;

        RangeBuild(
                BuildContext context,
                List<IndexedSplit> splits,
                @Nullable IndexFileMeta router,
                List<IndexFileMeta> replaced) {
            this.context = context;
            this.splits = splits;
            this.router = router;
            this.replaced = replaced;
        }
    }

    private static final class BuildContext implements Serializable {
        private static final long serialVersionUID = 1L;
        private final FileStoreTable table;
        private final RowType readType;
        private final DataField field;
        private final List<DataField> indexFields;
        private final Map<Integer, String> extraFieldIndexTypes;
        private final Options options;
        private final BinaryRow partition;
        private final long snapshotId;
        private final long schemaId;
        private final Range rowRange;
        private final Range indexRange;
        private final String indexType;

        BuildContext(
                FileStoreTable table,
                RowType readType,
                DataField field,
                List<DataField> extraFields,
                Map<Integer, String> extraFieldIndexTypes,
                Options options,
                BinaryRow partition,
                long snapshotId,
                long schemaId,
                Range rowRange,
                Range indexRange,
                String indexType) {
            this.table = table;
            this.readType = readType;
            this.field = field;
            this.indexFields = new ArrayList<>(1 + extraFields.size());
            this.indexFields.add(field);
            this.indexFields.addAll(extraFields);
            this.extraFieldIndexTypes = extraFieldIndexTypes;
            this.options = options;
            this.partition = partition;
            this.snapshotId = snapshotId;
            this.schemaId = schemaId;
            this.rowRange = rowRange;
            this.indexRange = indexRange;
            this.indexType = indexType;
        }

        long rowIdOffset() {
            return rowRange.from - indexRange.from;
        }

        List<DataField> extraFields() {
            return indexFields.subList(1, indexFields.size());
        }

        boolean hasScalarFields() {
            return indexFields.size() > 1;
        }

        static BuildContext restore(byte[] bytes) throws IOException, ClassNotFoundException {
            return InstantiationUtil.deserializeObject(
                    bytes, CentroidGlobalIndexTopoBuilder.class.getClassLoader());
        }

        CentroidVectorGlobalIndexer indexer() {
            return createIndexer(indexType, field, options);
        }

        GlobalIndexFileReadWrite io() {
            return new GlobalIndexFileReadWrite(
                    table.fileIO(), table.store().pathFactory().globalIndexFileFactory());
        }

        RowType trainingReadType() {
            return hasScalarFields() ? RowType.of(field, SpecialFields.ROW_ID) : readType;
        }

        InternalRow.FieldGetter getter(RowType projection) {
            return InternalRow.createFieldGetter(
                    field.type(), projection.getFieldIndex(field.name()));
        }

        boolean contains(IndexedSplit split, long id) {
            for (Range range : split.rowRanges()) {
                if (id >= range.from && id <= range.to) {
                    return true;
                }
            }
            return false;
        }

        CloseableIterator<InternalRow> rows(IndexedSplit split, RowType projection)
                throws IOException {
            return table.newReadBuilder()
                    .withReadType(projection)
                    .newRead()
                    .createReader(split)
                    .toCloseableIterator();
        }

        byte[] sourceMeta() {
            return new DataEvolutionIndexSourceMeta(snapshotId, schemaId).serialize();
        }

        CommitMessageImpl message(List<IndexFileMeta> files) {
            return new CommitMessageImpl(
                            partition,
                            0,
                            null,
                            DataIncrement.indexIncrement(files),
                            CompactIncrement.emptyIncrement())
                    .withCheckFromSnapshot(snapshotId);
        }

        byte[] finish(List<ResultEntry> entries) throws IOException {
            List<IndexFileMeta> files =
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            indexRange,
                            indexFields,
                            indexType,
                            entries,
                            sourceMeta());
            return new CommitMessageSerializer().serialize(message(files));
        }
    }

    private static final class VectorRows implements Iterator<InternalRow>, Closeable {
        private final BuildContext context;
        private final Iterator<byte[]> splits;
        private final RowType projection;
        private final int vectorPosition;
        private final int idPosition;
        private CloseableIterator<InternalRow> rows;
        private IndexedSplit split;
        private InternalRow next;
        private boolean closed;

        VectorRows(BuildContext context, Iterator<byte[]> splits, RowType projection) {
            this.context = context;
            this.splits = splits;
            this.projection = projection;
            this.vectorPosition = projection.getFieldIndex(context.field.name());
            this.idPosition = projection.getFieldIndex(SpecialFields.ROW_ID.name());
            closeOnTaskCompletion(this);
        }

        @Override
        public boolean hasNext() {
            if (next != null) {
                return true;
            }
            if (closed) {
                return false;
            }
            try {
                while (true) {
                    if (rows == null || !rows.hasNext()) {
                        if (rows != null) {
                            rows.close();
                            rows = null;
                        }
                        if (!splits.hasNext()) {
                            close();
                            return false;
                        }
                        split =
                                InstantiationUtil.deserializeObject(
                                        splits.next(),
                                        CentroidGlobalIndexTopoBuilder.class.getClassLoader());
                        rows = context.rows(split, projection);
                        continue;
                    }
                    InternalRow row = rows.next();
                    long id = row.getLong(idPosition);
                    if (!context.contains(split, id)) {
                        continue;
                    }
                    if (row.isNullAt(vectorPosition)) {
                        continue;
                    }
                    next = row;
                    return true;
                }
            } catch (Exception e) {
                try {
                    close();
                } catch (IOException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw new RuntimeException("Cannot read centroid build input.", e);
            }
        }

        @Override
        public InternalRow next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            InternalRow result = next;
            next = null;
            return result;
        }

        @Override
        public void close() throws IOException {
            if (!closed) {
                closed = true;
                try {
                    if (rows != null) {
                        rows.close();
                    }
                } catch (Exception e) {
                    throw new IOException(e);
                }
            }
        }
    }
}
