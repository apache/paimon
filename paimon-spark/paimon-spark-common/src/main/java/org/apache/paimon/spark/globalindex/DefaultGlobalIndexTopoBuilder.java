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

import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexRefreshPlanner;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexCompaction;
import org.apache.paimon.globalindex.GlobalIndexFileReadWrite;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.generic.GenericGlobalIndexScanner;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_BUILD_MAX_PARALLELISM;
import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION;
import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_ROW_COUNT_PER_SHARD;
import static org.apache.paimon.CoreOptions.GlobalIndexColumnUpdateAction.IGNORE;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.createGlobalIndexFileReadWrite;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Default topology builder. */
public class DefaultGlobalIndexTopoBuilder implements GlobalIndexTopologyBuilder {

    private final boolean compact;

    public DefaultGlobalIndexTopoBuilder() {
        this(false);
    }

    public DefaultGlobalIndexTopoBuilder(boolean compact) {
        this.compact = compact;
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
        long rowsPerShard = rowsPerShard(options);

        List<DataField> indexFields = new ArrayList<>();
        indexFields.add(indexField);
        indexFields.addAll(extraFields);
        Optional<ScanResult<ManifestEntry>> result =
                compact
                        ? new GenericGlobalIndexScanner(table)
                                .withPartitionPredicate(partitionPredicate)
                                .withIndex(
                                        indexType,
                                        indexFields.stream()
                                                .map(DataField::name)
                                                .collect(Collectors.toList()),
                                        options)
                                .compactionScan()
                        : incrementalScan(
                                table, indexType, indexFields, partitionPredicate, options);
        if (!result.isPresent()) {
            return Collections.emptyList();
        }
        ScanResult<ManifestEntry> scan = result.get();
        byte[] sourceMeta =
                new DataEvolutionIndexSourceMeta(scan.scanSnapshotId(), table.schema().id())
                        .serialize();
        // generate splits for each partition && shard
        List<IndexedSplit> splits =
                GlobalIndexBuilderUtils.createShardIndexedSplits(
                        table, scan.entries(), rowsPerShard, scan.rowRangeIndex().ranges());

        List<byte[]> serializedSplits = new ArrayList<>(splits.size());
        for (IndexedSplit split : splits) {
            checkArgument(
                    split.rowRanges().size() == 1,
                    "Each IndexedSplit should contain exactly one row range.");
            serializedSplits.add(InstantiationUtil.serializeObject(split));
        }

        List<CommitMessage> commitMessages = new ArrayList<>();
        if (!serializedSplits.isEmpty()) {
            int parallelism = parallelism(serializedSplits.size(), options);
            FileStoreTable readTable =
                    compact ? GlobalIndexCompaction.strictReadTable(table) : table;
            // Keep the table and its Hadoop configuration out of the per-shard payload.
            byte[] contextBytes =
                    InstantiationUtil.serializeObject(
                            new BuildContext(
                                    readTable,
                                    readType,
                                    indexFields,
                                    indexType,
                                    options,
                                    sourceMeta));
            List<byte[]> commitMessageBytes =
                    new JavaSparkContext(spark.sparkContext())
                            .parallelize(serializedSplits, parallelism)
                            .mapPartitions(input -> buildIndexes(contextBytes, input))
                            .collect();
            commitMessages.addAll(CommitMessageSerializer.deserializeAll(commitMessageBytes));
        }
        for (IndexManifestEntry index : scan.deletedIndexEntries()) {
            commitMessages.add(
                    new CommitMessageImpl(
                            index.partition(),
                            index.bucket(),
                            null,
                            DataIncrement.deleteIndexIncrement(
                                    Collections.singletonList(index.indexFile())),
                            CompactIncrement.emptyIncrement()));
        }
        return commitMessages;
    }

    private static Optional<ScanResult<ManifestEntry>> incrementalScan(
            FileStoreTable table,
            String indexType,
            List<DataField> indexFields,
            PartitionPredicate partitionPredicate,
            Options options) {
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            return Optional.empty();
        }
        List<IndexManifestEntry> currentIndexes =
                GlobalIndexBuilderUtils.currentIndexEntries(
                        table, snapshot, indexType, indexFields, partitionPredicate);
        Set<IndexManifestEntry> indexesToRefresh =
                GlobalIndexBuilderUtils.indexesWithIncompatibleSchema(table, currentIndexes);
        List<Range> rowRangesToBuild =
                GlobalIndexBuilderUtils.rowRangesToBuild(
                        snapshot, currentIndexes, indexesToRefresh);
        boolean detectDataFileChange =
                new Options(table.options(), options.toMap()).get(GLOBAL_INDEX_COLUMN_UPDATE_ACTION)
                        == IGNORE;
        if (rowRangesToBuild.isEmpty() && !detectDataFileChange) {
            return Optional.empty();
        }
        List<ManifestEntry> entries =
                table.store()
                        .newScan()
                        .withSnapshot(snapshot)
                        .withPartitionFilter(partitionPredicate)
                        .plan()
                        .files();
        if (detectDataFileChange) {
            indexesToRefresh.addAll(
                    DataEvolutionGlobalIndexRefreshPlanner.findIndexesToRefresh(
                            table.schemaManager(), entries, currentIndexes, indexFields));
            rowRangesToBuild =
                    GlobalIndexBuilderUtils.rowRangesToBuild(
                            snapshot, currentIndexes, indexesToRefresh);
        }
        if (rowRangesToBuild.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(
                new ScanResult<>(
                        snapshot.id(),
                        RowRangeIndex.create(rowRangesToBuild),
                        entries,
                        new ArrayList<>(indexesToRefresh)));
    }

    static long rowsPerShard(Options options) {
        long rowsPerShard = options.get(GLOBAL_INDEX_ROW_COUNT_PER_SHARD);
        checkArgument(
                rowsPerShard > 0,
                "Option 'global-index.row-count-per-shard' must be greater than 0.");
        return rowsPerShard;
    }

    static int parallelism(int taskCount, Options options) {
        int maxParallelism = options.get(GLOBAL_INDEX_BUILD_MAX_PARALLELISM);
        checkArgument(
                maxParallelism > 0,
                "Option 'global-index.build.max-parallelism' must be greater than 0.");
        return Math.min(taskCount, maxParallelism);
    }

    @VisibleForTesting
    static Iterator<byte[]> buildIndexes(byte[] contextBytes, Iterator<byte[]> splits)
            throws Exception {
        ClassLoader classLoader = DefaultGlobalIndexBuilder.class.getClassLoader();
        BuildContext context = InstantiationUtil.deserializeObject(contextBytes, classLoader);
        ReadBuilder readBuilder = context.table.newReadBuilder().withReadType(context.readType);
        GlobalIndexFileReadWrite fileReadWrite = createGlobalIndexFileReadWrite(context.table);
        List<byte[]> messages = new ArrayList<>();
        CommitMessageSerializer serializer = new CommitMessageSerializer();
        boolean dataEvolution = context.table.coreOptions().dataEvolutionEnabled();
        while (splits.hasNext()) {
            IndexedSplit split = InstantiationUtil.deserializeObject(splits.next(), classLoader);
            DefaultGlobalIndexBuilder indexBuilder = context.createBuilder(split);
            Split readSplit = dataEvolution ? split : split.dataSplit();
            try (RecordReader<InternalRow> recordReader =
                            readBuilder.newRead().createReader(readSplit);
                    CloseableIterator<InternalRow> data = recordReader.toCloseableIterator()) {
                messages.add(serializer.serialize(indexBuilder.build(data, fileReadWrite)));
            }
        }
        return messages.iterator();
    }

    @VisibleForTesting
    static final class BuildContext implements Serializable {
        private static final long serialVersionUID = 1L;

        private final FileStoreTable table;
        private final RowType readType;
        private final List<DataField> indexFields;
        private final String indexType;
        private final Options options;
        private final byte[] sourceMeta;

        BuildContext(
                FileStoreTable table,
                RowType readType,
                List<DataField> indexFields,
                String indexType,
                Options options,
                byte[] sourceMeta) {
            this.table = table;
            this.readType = readType;
            this.indexFields = indexFields;
            this.indexType = indexType;
            this.options = options;
            this.sourceMeta = sourceMeta;
        }

        private DefaultGlobalIndexBuilder createBuilder(IndexedSplit split) {
            return new DefaultGlobalIndexBuilder(
                    table,
                    split.dataSplit().partition(),
                    readType,
                    indexFields.get(0),
                    indexFields.subList(1, indexFields.size()),
                    indexType,
                    split.rowRanges().get(0),
                    options,
                    sourceMeta);
        }
    }

    /**
     * Groups files into shards by partition. This method delegates to the generic global index
     * build planner and keeps the previous test surface stable.
     *
     * @param entriesByPartition manifest entries grouped by partition
     * @param rowsPerShard number of rows per shard
     * @param pathFactory path factory for creating bucket paths
     * @return map of partition to shard splits
     */
    public static Map<BinaryRow, List<IndexedSplit>> groupFilesIntoShardsByPartition(
            Map<BinaryRow, List<ManifestEntry>> entriesByPartition,
            long rowsPerShard,
            BiFunction<BinaryRow, Integer, Path> pathFactory) {
        return groupFilesIntoShardsByPartition(entriesByPartition, rowsPerShard, pathFactory, null);
    }

    public static Map<BinaryRow, List<IndexedSplit>> groupFilesIntoShardsByPartition(
            Map<BinaryRow, List<ManifestEntry>> entriesByPartition,
            long rowsPerShard,
            BiFunction<BinaryRow, Integer, Path> pathFactory,
            @Nullable List<Range> rowRangesToBuild) {
        List<ManifestEntry> entries =
                entriesByPartition.values().stream()
                        .flatMap(List::stream)
                        .collect(Collectors.toList());
        return GlobalIndexBuilderUtils.createShardIndexedSplits(
                        entries,
                        rowsPerShard,
                        (partition, bucket) -> pathFactory.apply(partition, bucket).toString(),
                        rowRangesToBuild)
                .stream()
                .collect(Collectors.groupingBy(split -> split.dataSplit().partition()));
    }
}
