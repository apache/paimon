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

package org.apache.paimon.spark.globalindex.sorted;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.BinaryRowSerializer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.globalindex.GlobalIndexCompaction;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.globalindex.bitmap.MultiValueGlobalIndexerFactory;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.sorted.RTreeIndexBuildTask;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter;
import org.apache.paimon.globalindex.sorted.SortedIndexOptions;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.spark.SparkRow;
import org.apache.paimon.spark.SparkTable;
import org.apache.paimon.spark.SparkTypeUtils;
import org.apache.paimon.spark.SparkUtils;
import org.apache.paimon.spark.globalindex.GlobalIndexTopologyBuilder;
import org.apache.paimon.spark.util.ScanPlanHelper$;
import org.apache.paimon.spark.util.shim.TypeUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.Range;

import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.PaimonUtils;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.api.java.UDF2;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.paimon.shims.SparkShimLoader;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.TaskCompletionListener;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import scala.Function2;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_ROW_COUNT_PER_SHARD;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.groupSplitsByRange;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.shardPartitionSplitsByRowRange;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.shardSplitsByRowRange;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.splitByContiguousRowRange;
import static org.apache.paimon.utils.EncodingUtils.escapeIdentifier;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** The {@link GlobalIndexTopologyBuilder} for sorted indexes. */
public class SortedIndexTopoBuilder implements GlobalIndexTopologyBuilder {

    private static final String BUILD_TASK_ID_FIELD = "_SORTED_INDEX_BUILD_TASK_ID";
    private static final int BUILD_TASK_ID_FIELD_ID = -1;

    private static final HashSet<String> SUPPORTED_INDEX_TYPES =
            new HashSet<>(
                    Arrays.asList(
                            "btree",
                            "bitmap",
                            MultiValueGlobalIndexerFactory.IDENTIFIER,
                            RTreeGlobalIndexerFactory.IDENTIFIER));

    public static boolean supports(String indexType) {
        return SUPPORTED_INDEX_TYPES.contains(indexType);
    }

    private static boolean canCompact(DataType keyType) {
        if (keyType instanceof RowType) {
            return ((RowType) keyType)
                    .getFieldTypes().stream().allMatch(SortedIndexTopoBuilder::canCompact);
        }
        // Spark can pad CHAR, sort Decimal256 as strings and shift dates or legacy timestamps
        // through the local time zone. Timestamp precision is limited to microseconds.
        return !DataTypeChecks.isDecimal256(keyType)
                && !keyType.isAnyOf(DataTypeRoot.CHAR, DataTypeRoot.DATE)
                && (!keyType.is(DataTypeFamily.TIMESTAMP)
                        || (DataTypeChecks.getPrecision(keyType) <= 6
                                && !TypeUtils.treatPaimonTimestampTypeAsSparkTimestampType()));
    }

    private final boolean compact;

    public SortedIndexTopoBuilder() {
        this(false);
    }

    public SortedIndexTopoBuilder(boolean compact) {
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
        FileStoreTable readTable = compact ? GlobalIndexCompaction.strictReadTable(table) : table;
        if (readTable != table) {
            relation =
                    SparkShimLoader.shim()
                            .copyDataSourceV2Relation(
                                    relation, SparkTable.of(readTable), relation.output());
        }
        return buildIndex(
                spark,
                relation,
                partitionPredicate,
                readTable,
                indexType,
                readType,
                indexField,
                extraFields,
                options,
                () -> new SortedGlobalIndexScanner(table, indexType, options));
    }

    @VisibleForTesting
    List<CommitMessage> buildIndex(
            SparkSession spark,
            DataSourceV2Relation relation,
            PartitionPredicate partitionPredicate,
            FileStoreTable table,
            String indexType,
            RowType readType,
            DataField indexField,
            List<DataField> extraFields,
            Options options,
            Supplier<SortedGlobalIndexScanner> indexScannerSupplier)
            throws IOException {
        extraFields = extraFields == null ? Collections.emptyList() : extraFields;
        List<DataField> indexFields = new ArrayList<>();
        indexFields.add(indexField);
        indexFields.addAll(extraFields);
        List<String> indexNames =
                indexFields.stream().map(DataField::name).collect(Collectors.toList());
        Options indexOptions =
                new CoreOptions(options).globalIndexOptions(indexType, indexField.name());
        boolean shardBitmap = BitmapGlobalIndexerFactory.IDENTIFIER.equals(indexType);
        long rowsPerShard = shardBitmap ? indexOptions.get(GLOBAL_INDEX_ROW_COUNT_PER_SHARD) : 0;
        if (shardBitmap) {
            checkArgument(rowsPerShard > 0, "global-index.row-count-per-shard must be positive.");
        }
        int maxParallelism =
                indexOptions.get(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM);
        checkArgument(maxParallelism > 0, "sorted-index.build.max-parallelism must be positive.");
        SortedGlobalIndexScanner indexScanner =
                indexScannerSupplier.get().withIndexFields(indexNames);
        if (partitionPredicate != null) {
            indexScanner = indexScanner.withPartitionPredicate(partitionPredicate);
        }

        LazyField<SortedGlobalIndexWriter> writer =
                new LazyField<>(
                        () ->
                                new SortedGlobalIndexWriter(table, indexType, options, shardBitmap)
                                        .withIndexFields(indexNames));
        Optional<ScanResult<DataSplit>> optionalScanResult =
                compact
                        ? indexScanner.compactionScan(writer, rowsPerShard)
                        : indexScanner.incrementalScan();
        if (!optionalScanResult.isPresent()) {
            return Collections.emptyList();
        }
        if (compact && !canCompact(writer.get().keyExtractor().keyType())) {
            return Collections.emptyList();
        }

        ScanResult<DataSplit> scanResult = optionalScanResult.get();
        long scanSnapshotId = scanResult.scanSnapshotId();
        List<DataSplit> splits = splitByContiguousRowRange(scanResult.entries());
        if (splits.isEmpty()) {
            return deletedIndexMessages(scanResult.deletedIndexEntries());
        }

        Map<BinaryRow, Map<Range, List<Split>>> partitionRangeSplits =
                groupSplitsByRange(scanResult.rowRangeIndex(), splits);
        if (partitionRangeSplits.isEmpty()) {
            return deletedIndexMessages(scanResult.deletedIndexEntries());
        }

        SortedGlobalIndexWriter indexWriter = writer.get();
        long rowsPerFile = shardBitmap ? rowsPerShard : indexWriter.targetRecordsPerFile();

        final int partitionKeyNum = table.partitionKeys().size();
        final byte[] serializedWriter = InstantiationUtil.serializeObject(indexWriter);
        if (RTreeGlobalIndexerFactory.IDENTIFIER.equals(indexType)) {
            List<RTreeIndexBuildTask> shards =
                    RTreeIndexBuildTask.fromShards(
                            shardPartitionSplitsByRowRange(partitionRangeSplits, rowsPerFile),
                            partitionKeyNum);
            List<CommitMessage> messages = new ArrayList<>();
            if (!shards.isEmpty()) {
                ReadBuilder readBuilder = table.newReadBuilder().withReadType(readType);
                CoreOptions coreOptions = table.coreOptions();
                List<byte[]> serializedShards = new ArrayList<>();
                for (RTreeIndexBuildTask shard : shards) {
                    serializedShards.add(InstantiationUtil.serializeObject(shard));
                }
                List<byte[]> written =
                        new JavaSparkContext(spark.sparkContext())
                                .parallelize(
                                        serializedShards, Math.min(shards.size(), maxParallelism))
                                .mapPartitions(
                                        tasks ->
                                                buildRTreeShards(
                                                        tasks,
                                                        readBuilder,
                                                        serializedWriter,
                                                        coreOptions,
                                                        partitionKeyNum,
                                                        scanSnapshotId))
                                .collect();
                messages.addAll(CommitMessageSerializer.deserializeAll(written));
            }
            addDeletedIndexMessages(messages, scanResult.deletedIndexEntries());
            return messages;
        }

        List<CommitMessage> allMessages = new ArrayList<>();
        GlobalIndexKeyExtractor keyExtractor = indexWriter.keyExtractor();
        String taskIdField = buildTaskIdFieldName(spark, readType);
        RowType normalizedReadType =
                normalizedReadType(readType, taskIdField, indexField, keyExtractor.keyType());
        BinaryRowSerializer binaryRowSerializer = new BinaryRowSerializer(partitionKeyNum);
        if (keyExtractor.isIdentity()) {
            // Bitmap already partitions by shard. Keep other compaction tasks on one writer.
            boolean localSort = keyExtractor.localSort() || (compact && !shardBitmap);
            Map<BinaryRow, Map<Range, List<Split>>> buildRanges =
                    localSort
                            ? shardPartitionSplitsByRowRange(
                                    partitionRangeSplits, rowsPerFile, keyExtractor.localSort())
                            : partitionRangeSplits;
            List<SortedBuildTask> buildTasks = new ArrayList<>();
            List<List<Split>> taskSplits = new ArrayList<>();
            for (Map.Entry<BinaryRow, Map<Range, List<Split>>> partitionEntry :
                    buildRanges.entrySet()) {
                byte[] partitionBytes =
                        binaryRowSerializer.serializeToBytes(partitionEntry.getKey());
                for (Map.Entry<Range, List<Split>> entry : partitionEntry.getValue().entrySet()) {
                    Range range = entry.getKey();
                    List<Split> rangeSplits = entry.getValue();
                    if (rangeSplits.isEmpty()) {
                        continue;
                    }

                    long taskId = buildTasks.size();
                    buildTasks.add(new SortedBuildTask(taskId, range, partitionBytes));
                    taskSplits.add(rangeSplits);
                }
            }

            if (!buildTasks.isEmpty()) {
                BitmapShardTasks shards =
                        shardBitmap ? new BitmapShardTasks(buildTasks, rowsPerShard) : null;
                int partitionNum =
                        shards == null
                                ? calculateParallelism(buildTasks, rowsPerFile, maxParallelism)
                                : (int) Math.min(shards.taskCount, maxParallelism);
                boolean compressNulls =
                        !localSort
                                && extraFields.isEmpty()
                                && indexOptions.get(
                                        SortedIndexOptions
                                                .SORTED_INDEX_NULL_BITMAP_SHUFFLE_ENABLED);
                Dataset<Row> input =
                        createBuildInput(
                                spark,
                                relation,
                                table,
                                indexNames,
                                taskIdField,
                                buildTasks,
                                taskSplits);
                Dataset<Row> partitioned;
                if (shards != null) {
                    boolean compressShardedNulls =
                            compressNulls
                                    && NullBitmapShuffle.shouldCompress(
                                            input.select(quotedColumn(indexField.name())));
                    Dataset<Row> shardedInput =
                            input.withColumn(
                                    taskIdField,
                                    functions
                                            .udf(
                                                    (UDF2<Long, Long, Long>) shards::taskId,
                                                    org.apache.spark.sql.types.DataTypes.LongType)
                                            .asNonNullable()
                                            .apply(
                                                    functions.col(taskIdField),
                                                    functions.col(SpecialFields.ROW_ID.name())));
                    partitioned =
                            NullBitmapShuffle.sortByTaskId(
                                    shardedInput, partitionNum, compressShardedNulls);
                } else if (localSort) {
                    partitioned =
                            sortWithinBuildTasks(
                                    input, partitionNum, taskIdField, indexField.name());
                } else {
                    partitioned =
                            sortBuildTaskInput(
                                    input,
                                    partitionNum,
                                    taskIdField,
                                    indexField.name(),
                                    compressNulls);
                }
                JavaRDD<Row> sortedRows = partitioned.javaRDD();
                JavaRDD<byte[]> written =
                        sortedRows
                                .map(row -> (InternalRow) (new SparkRow(normalizedReadType, row)))
                                .mapPartitions(
                                        (FlatMapFunction<Iterator<InternalRow>, byte[]>)
                                                iter ->
                                                        buildSortedIndexes(
                                                                iter,
                                                                serializedWriter,
                                                                buildTasks,
                                                                shards,
                                                                partitionKeyNum,
                                                                scanSnapshotId));
                allMessages.addAll(CommitMessageSerializer.deserializeAll(written.collect()));
            }
            addDeletedIndexMessages(allMessages, scanResult.deletedIndexEntries());
            return allMessages;
        }

        for (Map.Entry<BinaryRow, Map<Range, List<Split>>> partitionEntry :
                partitionRangeSplits.entrySet()) {
            for (Map.Entry<Range, List<Split>> entry : partitionEntry.getValue().entrySet()) {
                Range range = entry.getKey();
                List<Split> rangeSplits = entry.getValue();
                if (rangeSplits.isEmpty()) {
                    continue;
                }

                final byte[] partitionBytes =
                        binaryRowSerializer.serializeToBytes(partitionEntry.getKey());

                // Multivalue writes one index file per shard, so rowsPerFile sets the shard size.
                Map<Range, List<Split>> shardedSplits =
                        shardSplitsByRowRange(
                                Collections.singletonMap(range, rangeSplits), rowsPerFile);
                if (shardedSplits.isEmpty()) {
                    continue;
                }
                int partitionNum = Math.min(shardedSplits.size(), maxParallelism);
                List<Split> splitsToRead = new ArrayList<>();
                Map<Long, Range> taskRanges = new HashMap<>();
                for (Map.Entry<Range, List<Split>> shard : shardedSplits.entrySet()) {
                    splitsToRead.addAll(shard.getValue());
                    taskRanges.put(shard.getKey().from / rowsPerFile, shard.getKey());
                }

                Dataset<Row> normalized;
                if (indexField.type() instanceof org.apache.paimon.types.ArrayType
                        && ((org.apache.paimon.types.ArrayType) indexField.type()).getElementType()
                                instanceof RowType) {
                    normalized =
                            extractRowArrayDataset(
                                    spark,
                                    table,
                                    splitsToRead,
                                    readType,
                                    normalizedReadType,
                                    indexField,
                                    rowsPerFile,
                                    maxParallelism,
                                    keyExtractor);
                } else {
                    Dataset<Row> source =
                            PaimonUtils.createDataset(
                                    spark,
                                    ScanPlanHelper$.MODULE$.createNewScanPlan(
                                            splitsToRead.toArray(new Split[0]), relation));

                    Dataset<Row> selected =
                            source.select(
                                            quotedColumn(indexField.name()),
                                            functions.col(SpecialFields.ROW_ID.name()))
                                    .withColumn(
                                            taskIdField,
                                            functions
                                                    .expr(
                                                            "`"
                                                                    + SpecialFields.ROW_ID.name()
                                                                    + "` DIV "
                                                                    + rowsPerFile)
                                                    .cast("long"));
                    normalized =
                            selected.select(
                                    functions.col(taskIdField),
                                    functions
                                            .explode_outer(quotedColumn(indexField.name()))
                                            .alias(indexField.name()),
                                    functions.col(SpecialFields.ROW_ID.name()));
                }

                Dataset<Row> partitioned =
                        sortWithinBuildTasks(
                                normalized, partitionNum, taskIdField, indexField.name());

                JavaRDD<byte[]> written =
                        partitioned
                                .javaRDD()
                                .map(row -> (InternalRow) (new SparkRow(normalizedReadType, row)))
                                .mapPartitions(
                                        (FlatMapFunction<Iterator<InternalRow>, byte[]>)
                                                iter ->
                                                        buildShardedSortedIndexes(
                                                                iter,
                                                                serializedWriter,
                                                                taskRanges,
                                                                partitionKeyNum,
                                                                partitionBytes,
                                                                scanSnapshotId));
                List<byte[]> commitBytes = written.collect();
                allMessages.addAll(CommitMessageSerializer.deserializeAll(commitBytes));
            }
        }
        addDeletedIndexMessages(allMessages, scanResult.deletedIndexEntries());
        return allMessages;
    }

    private static Iterator<byte[]> buildRTreeShards(
            Iterator<byte[]> tasks,
            ReadBuilder readBuilder,
            byte[] serializedWriter,
            CoreOptions coreOptions,
            int partitionKeyNum,
            long scanSnapshotId)
            throws Exception {
        ClassLoader loader = SortedIndexTopoBuilder.class.getClassLoader();
        SortedGlobalIndexWriter writer =
                InstantiationUtil.deserializeObject(serializedWriter, loader);
        CommitMessageSerializer serializer = new CommitMessageSerializer();
        List<byte[]> written = new ArrayList<>();
        try (IOManager ioManager = SparkUtils.createIOManager()) {
            while (tasks.hasNext()) {
                RTreeIndexBuildTask shard =
                        InstantiationUtil.deserializeObject(tasks.next(), loader);
                for (CommitMessage message :
                        shard.build(
                                readBuilder,
                                writer,
                                coreOptions,
                                ioManager,
                                partitionKeyNum,
                                scanSnapshotId)) {
                    written.add(serializer.serialize(message));
                }
            }
        }
        return written.iterator();
    }

    static Column quotedColumn(String name) {
        return functions.col(escapeIdentifier(name));
    }

    private static Dataset<Row> createBuildInput(
            SparkSession spark,
            DataSourceV2Relation relation,
            FileStoreTable table,
            List<String> indexNames,
            String taskIdField,
            List<SortedBuildTask> tasks,
            List<List<Split>> taskSplits) {
        Column rowId = functions.col(SpecialFields.ROW_ID.name());
        Column key =
                indexNames.size() == 1
                        ? quotedColumn(indexNames.get(0))
                        : functions
                                .struct(
                                        indexNames.stream()
                                                .map(SortedIndexTopoBuilder::quotedColumn)
                                                .toArray(Column[]::new))
                                .alias(indexNames.get(0));
        if (table.coreOptions().dataEvolutionEnabled()
                && !table.coreOptions().queryAuthEnabled()
                && taskSplits.stream()
                        .flatMap(List::stream)
                        .allMatch(IndexedSplit.class::isInstance)) {
            BuildTaskLookup lookup = BuildTaskLookup.create(tasks);
            if (lookup != null) {
                List<Split> splits =
                        taskSplits.stream().flatMap(List::stream).collect(Collectors.toList());
                Column taskId =
                        tasks.size() == 1
                                ? functions.lit(tasks.get(0).taskId)
                                : functions
                                        .udf(lookup, org.apache.spark.sql.types.DataTypes.LongType)
                                        .asNonNullable()
                                        .apply(rowId);
                return readSplits(spark, relation, splits)
                        .select(taskId.alias(taskIdField), key, rowId);
            }
        }

        // When ranges cannot identify a task uniquely, keep the task id attached to its scan.
        Dataset<Row> combined = null;
        for (int i = 0; i < tasks.size(); i++) {
            Dataset<Row> input =
                    readSplits(spark, relation, taskSplits.get(i))
                            .select(
                                    functions.lit(tasks.get(i).taskId).alias(taskIdField),
                                    key,
                                    rowId);
            combined = combined == null ? input : combined.union(input);
        }
        return combined;
    }

    private static Dataset<Row> readSplits(
            SparkSession spark, DataSourceV2Relation relation, List<Split> splits) {
        return PaimonUtils.createDataset(
                spark,
                ScanPlanHelper$.MODULE$.createNewScanPlan(splits.toArray(new Split[0]), relation));
    }

    static Dataset<Row> sortBuildTaskInput(
            Dataset<Row> input,
            int partitionNum,
            String taskIdField,
            String indexField,
            boolean compressNulls) {
        if (compressNulls) {
            return NullBitmapShuffle.sort(input, partitionNum, true);
        }

        Column[] sortFields =
                new Column[] {
                    functions.col(taskIdField),
                    quotedColumn(indexField),
                    functions.col(SpecialFields.ROW_ID.name())
                };
        return input.repartitionByRange(partitionNum, sortFields).sortWithinPartitions(sortFields);
    }

    private static Dataset<Row> sortWithinBuildTasks(
            Dataset<Row> input, int partitionNum, String taskIdField, String indexField) {
        return input.repartition(partitionNum, functions.col(taskIdField))
                .sortWithinPartitions(
                        functions.col(taskIdField),
                        quotedColumn(indexField),
                        functions.col(SpecialFields.ROW_ID.name()));
    }

    private static List<CommitMessage> deletedIndexMessages(
            List<IndexManifestEntry> deletedIndexEntries) {
        if (deletedIndexEntries.isEmpty()) {
            return Collections.emptyList();
        }
        List<CommitMessage> messages = new ArrayList<>(deletedIndexEntries.size());
        addDeletedIndexMessages(messages, deletedIndexEntries);
        return messages;
    }

    private static void addDeletedIndexMessages(
            List<CommitMessage> messages, List<IndexManifestEntry> deletedIndexEntries) {
        for (IndexManifestEntry entry : deletedIndexEntries) {
            messages.add(
                    new CommitMessageImpl(
                            entry.partition(),
                            entry.bucket(),
                            null,
                            DataIncrement.deleteIndexIncrement(
                                    Collections.singletonList(entry.indexFile())),
                            CompactIncrement.emptyIncrement()));
        }
    }

    private static Iterator<byte[]> buildSortedIndexes(
            Iterator<InternalRow> input,
            byte[] serializedWriter,
            List<SortedBuildTask> buildTasks,
            @Nullable BitmapShardTasks shards,
            int partitionKeyNum,
            long scanSnapshotId)
            throws IOException, ClassNotFoundException {
        final BinaryRowSerializer binaryRowSerializer = new BinaryRowSerializer(partitionKeyNum);
        SortedGlobalIndexWriter writer =
                InstantiationUtil.deserializeObject(
                        serializedWriter, SortedGlobalIndexWriter.class.getClassLoader());
        SortedTaskInput taskInput = new SortedTaskInput(input, writer.keyExtractor().keyType());
        List<byte[]> results = new ArrayList<>();
        while (taskInput.hasTask()) {
            long taskId = taskInput.taskId();
            SortedBuildTask task =
                    shards == null ? buildTasks.get(Math.toIntExact(taskId)) : shards.task(taskId);
            BinaryRow partition = binaryRowSerializer.deserializeFromBytes(task.partition);
            results.addAll(
                    CommitMessageSerializer.serializeAll(
                            writer.buildForSinglePartition(
                                    task.rowRange,
                                    partition,
                                    taskInput.consumeTask(taskId),
                                    scanSnapshotId)));
        }
        return results.iterator();
    }

    private static Iterator<byte[]> buildShardedSortedIndexes(
            Iterator<InternalRow> input,
            byte[] serializedWriter,
            Map<Long, Range> taskRanges,
            int partitionKeyNum,
            byte[] partitionBytes,
            long scanSnapshotId)
            throws IOException, ClassNotFoundException {
        final BinaryRowSerializer binaryRowSerializer = new BinaryRowSerializer(partitionKeyNum);
        BinaryRow partition = binaryRowSerializer.deserializeFromBytes(partitionBytes);
        SortedGlobalIndexWriter writer =
                InstantiationUtil.deserializeObject(
                        serializedWriter, SortedGlobalIndexWriter.class.getClassLoader());
        SortedTaskInput taskInput = new SortedTaskInput(input, writer.keyExtractor().keyType());
        List<byte[]> results = new ArrayList<>();
        while (taskInput.hasTask()) {
            long taskId = taskInput.taskId();
            Range range = taskRanges.get(taskId);
            if (range == null) {
                throw new IllegalArgumentException("Unknown sorted index build task id: " + taskId);
            }
            results.addAll(
                    CommitMessageSerializer.serializeAll(
                            writer.buildForSinglePartition(
                                    range,
                                    partition,
                                    taskInput.consumeTask(taskId),
                                    scanSnapshotId)));
        }
        return results.iterator();
    }

    static int calculateParallelism(
            List<SortedBuildTask> buildTasks, long rowsPerFile, int maxParallelism) {
        long totalRecords = 0;
        for (SortedBuildTask task : buildTasks) {
            long count = task.rowRange.count();
            if (Long.MAX_VALUE - totalRecords < count) {
                totalRecords = Long.MAX_VALUE;
            } else {
                totalRecords += count;
            }
        }

        long parallelism = Math.max(totalRecords / rowsPerFile, 1);
        return (int) Math.min(parallelism, maxParallelism);
    }

    private static String buildTaskIdFieldName(SparkSession spark, RowType readType) {
        Function2<String, String, Object> resolver = spark.sessionState().conf().resolver();
        String fieldName = BUILD_TASK_ID_FIELD;
        while (true) {
            String candidate = fieldName;
            if (readType.getFieldNames().stream()
                    .noneMatch(name -> (boolean) resolver.apply(name, candidate))) {
                return fieldName;
            }
            fieldName = "_" + fieldName;
        }
    }

    private static RowType normalizedReadType(
            RowType readType, String taskIdField, DataField sourceField, DataType keyType) {
        return RowType.of(
                new DataField(BUILD_TASK_ID_FIELD_ID, taskIdField, DataTypes.BIGINT().notNull()),
                new DataField(sourceField.id(), sourceField.name(), keyType),
                readType.getField(SpecialFields.ROW_ID.name()));
    }

    private static Dataset<Row> extractRowArrayDataset(
            SparkSession spark,
            FileStoreTable table,
            List<Split> splitsToRead,
            RowType readType,
            RowType normalizedReadType,
            DataField indexField,
            long rowsPerFile,
            int maxParallelism,
            GlobalIndexKeyExtractor keyExtractor)
            throws IOException {
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(readType);
        List<byte[]> serializedSplits = new ArrayList<>(splitsToRead.size());
        for (Split split : splitsToRead) {
            serializedSplits.add(InstantiationUtil.serializeObject(split));
        }
        int readParallelism = Math.max(1, Math.min(serializedSplits.size(), maxParallelism));
        JavaRDD<Row> extracted =
                new JavaSparkContext(spark.sparkContext())
                        .parallelize(serializedSplits, readParallelism)
                        .mapPartitions(
                                (FlatMapFunction<Iterator<byte[]>, Row>)
                                        splitIter ->
                                                extractKeysFromSplits(
                                                        splitIter,
                                                        readBuilder,
                                                        readType,
                                                        indexField,
                                                        rowsPerFile,
                                                        keyExtractor));
        StructType normalizedSchema = SparkTypeUtils.fromPaimonRowType(normalizedReadType);
        return spark.createDataFrame(extracted, normalizedSchema);
    }

    private static Iterator<Row> extractKeysFromSplits(
            Iterator<byte[]> serializedSplits,
            ReadBuilder readBuilder,
            RowType readType,
            DataField indexField,
            long rowsPerFile,
            GlobalIndexKeyExtractor keyExtractor) {
        TableRead tableRead = readBuilder.newRead();
        ClassLoader classLoader = SortedIndexTopoBuilder.class.getClassLoader();
        SplitRowIterator splitRows = new SplitRowIterator(serializedSplits, tableRead, classLoader);
        TaskContext context = TaskContext.get();
        if (context != null) {
            context.addTaskCompletionListener(
                    (TaskCompletionListener)
                            ignored -> {
                                try {
                                    splitRows.close();
                                } catch (Exception e) {
                                    throw new RuntimeException(
                                            "Failed to close split reader during multivalue index build.",
                                            e);
                                }
                            });
        }
        return extractInternalRowKeys(splitRows, readType, indexField, rowsPerFile, keyExtractor);
    }

    static Iterator<Row> extractInternalRowKeys(
            Iterator<InternalRow> input,
            RowType readType,
            DataField indexField,
            long rowsPerFile,
            GlobalIndexKeyExtractor keyExtractor) {
        int indexFieldPos = readType.getFieldIndex(indexField.name());
        int rowIdPos = readType.getFieldIndex(SpecialFields.ROW_ID.name());
        int elementFieldCount =
                ((RowType) ((org.apache.paimon.types.ArrayType) indexField.type()).getElementType())
                        .getFieldCount();
        return new Iterator<Row>() {
            private final List<Row> buffered = new ArrayList<>();
            private final Object[] singleElement = new Object[1];
            private final GenericArray singleElementArray = new GenericArray(singleElement);
            private int bufferPos = 0;
            private boolean hasCurrentRow = false;
            private InternalArray currentArray = null;
            private int nextElementIndex = 0;
            private long currentRowId = -1L;
            private long currentTaskId = -1L;
            private boolean emittedForCurrentRow = false;

            @Override
            public boolean hasNext() {
                while (bufferPos >= buffered.size()) {
                    buffered.clear();
                    bufferPos = 0;
                    if (!hasCurrentRow) {
                        if (!input.hasNext()) {
                            return false;
                        }
                        InternalRow row = input.next();
                        currentRowId = row.getLong(rowIdPos);
                        currentTaskId = currentRowId / rowsPerFile;
                        currentArray =
                                row.isNullAt(indexFieldPos) ? null : row.getArray(indexFieldPos);
                        nextElementIndex = 0;
                        emittedForCurrentRow = false;
                        hasCurrentRow = true;
                    }
                    if (currentArray != null) {
                        while (nextElementIndex < currentArray.size() && buffered.isEmpty()) {
                            int idx = nextElementIndex++;
                            if (currentArray.isNullAt(idx)) {
                                continue;
                            }
                            singleElement[0] = currentArray.getRow(idx, elementFieldCount);
                            try {
                                keyExtractor.extract(
                                        singleElementArray,
                                        key -> {
                                            emittedForCurrentRow = true;
                                            buffered.add(
                                                    RowFactory.create(
                                                            currentTaskId, key, currentRowId));
                                        });
                            } catch (IOException e) {
                                throw new RuntimeException(
                                        "Failed to extract global index keys.", e);
                            }
                        }
                    }
                    if (buffered.isEmpty()) {
                        hasCurrentRow = false;
                        currentArray = null;
                        singleElement[0] = null;
                        if (!emittedForCurrentRow) {
                            buffered.add(RowFactory.create(currentTaskId, null, currentRowId));
                        }
                    }
                }
                return true;
            }

            @Override
            public Row next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return buffered.get(bufferPos++);
            }
        };
    }

    private static class SplitRowIterator implements Iterator<InternalRow>, AutoCloseable {

        private final Iterator<byte[]> serializedSplits;
        private final TableRead tableRead;
        private final ClassLoader classLoader;
        private RecordReaderIterator<InternalRow> currentReader;

        private SplitRowIterator(
                Iterator<byte[]> serializedSplits, TableRead tableRead, ClassLoader classLoader) {
            this.serializedSplits = serializedSplits;
            this.tableRead = tableRead;
            this.classLoader = classLoader;
        }

        @Override
        public boolean hasNext() {
            while (currentReader == null || !currentReader.hasNext()) {
                closeCurrentReader();
                if (!serializedSplits.hasNext()) {
                    return false;
                }
                try {
                    Split split =
                            InstantiationUtil.deserializeObject(
                                    serializedSplits.next(), classLoader);
                    currentReader = new RecordReaderIterator<>(tableRead.createReader(split));
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to read split during multivalue index build.", e);
                }
            }
            return true;
        }

        @Override
        public InternalRow next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return currentReader.next();
        }

        @Override
        public void close() {
            closeCurrentReader();
        }

        private void closeCurrentReader() {
            if (currentReader != null) {
                try {
                    currentReader.close();
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to close split reader during multivalue index build.", e);
                } finally {
                    currentReader = null;
                }
            }
        }
    }

    /** Map global RowIDs to the original non-overlapping build ranges. */
    static class BuildTaskLookup implements UDF1<Long, Long> {

        private static final long serialVersionUID = 1L;

        private final long[] starts;
        private final long[] ends;
        private final long[] taskIds;

        @Nullable
        static BuildTaskLookup create(List<SortedBuildTask> tasks) {
            List<SortedBuildTask> ordered = new ArrayList<>(tasks);
            ordered.sort(Comparator.comparingLong(task -> task.rowRange.from));
            for (int i = 1; i < ordered.size(); i++) {
                if (ordered.get(i).rowRange.from <= ordered.get(i - 1).rowRange.to) {
                    return null;
                }
            }
            return new BuildTaskLookup(ordered);
        }

        private BuildTaskLookup(List<SortedBuildTask> ordered) {
            starts = new long[ordered.size()];
            ends = new long[ordered.size()];
            taskIds = new long[ordered.size()];
            for (int i = 0; i < ordered.size(); i++) {
                SortedBuildTask task = ordered.get(i);
                starts[i] = task.rowRange.from;
                ends[i] = task.rowRange.to;
                taskIds[i] = task.taskId;
            }
        }

        @Override
        public Long call(Long rowId) {
            int index = Arrays.binarySearch(starts, rowId);
            if (index < 0) {
                index = -index - 2;
            }
            if (index < 0 || rowId > ends[index]) {
                throw new IllegalStateException("No sorted index build task for RowID " + rowId);
            }
            return taskIds[index];
        }
    }

    /** Numbers shard fragments densely without subdividing the scan splits. */
    private static class BitmapShardTasks implements Serializable {

        private static final long serialVersionUID = 1L;

        private final List<SortedBuildTask> ranges;
        private final long rowsPerShard;
        private final long[] firstTaskIds;
        private final long taskCount;

        private BitmapShardTasks(List<SortedBuildTask> ranges, long rowsPerShard) {
            this.ranges = ranges;
            this.rowsPerShard = rowsPerShard;
            this.firstTaskIds = new long[ranges.size()];
            long nextTaskId = 0;
            for (int i = 0; i < ranges.size(); i++) {
                Range range = ranges.get(i).rowRange;
                firstTaskIds[i] = nextTaskId;
                long shardDistance = range.to / rowsPerShard - range.from / rowsPerShard;
                nextTaskId = Math.addExact(nextTaskId, Math.addExact(shardDistance, 1));
            }
            this.taskCount = nextTaskId;
        }

        private long taskId(long rangeTaskId, long rowId) {
            int rangeIndex = Math.toIntExact(rangeTaskId);
            Range range = ranges.get(rangeIndex).rowRange;
            return firstTaskIds[rangeIndex] + (rowId / rowsPerShard - range.from / rowsPerShard);
        }

        private SortedBuildTask task(long taskId) {
            int index = Arrays.binarySearch(firstTaskIds, taskId);
            int rangeIndex = index >= 0 ? index : -index - 2;
            SortedBuildTask original = ranges.get(rangeIndex);
            Range range = original.rowRange;
            long shard = range.from / rowsPerShard + (taskId - firstTaskIds[rangeIndex]);
            long start = shard * rowsPerShard;
            long end = start + Math.min(rowsPerShard - 1, range.to - start);
            return new SortedBuildTask(
                    taskId, new Range(Math.max(range.from, start), end), original.partition);
        }
    }

    /** Metadata for one sorted index build range. */
    static class SortedBuildTask implements Serializable {

        private static final long serialVersionUID = 1L;

        private final long taskId;
        private final Range rowRange;
        private final byte[] partition;

        SortedBuildTask(long taskId, Range rowRange, byte[] partition) {
            this.taskId = taskId;
            this.rowRange = rowRange;
            this.partition = partition;
        }
    }

    /** Groups a partition already sorted by task id, normalized key and row id. */
    private static class SortedTaskInput {

        private final Iterator<InternalRow> input;
        private final InternalRow.FieldGetter keyGetter;

        private InternalRow next;

        private SortedTaskInput(Iterator<InternalRow> input, DataType keyType) {
            this.input = input;
            this.keyGetter = InternalRow.createFieldGetter(keyType, 1);
            advance();
        }

        private boolean hasTask() {
            return next != null;
        }

        private long taskId() {
            if (next == null) {
                throw new NoSuchElementException();
            }
            return next.getLong(0);
        }

        private Iterator<InternalRow> consumeTask(long taskId) {
            return new Iterator<InternalRow>() {
                @Override
                public boolean hasNext() {
                    return next != null && next.getLong(0) == taskId;
                }

                @Override
                public InternalRow next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    InternalRow row = next;
                    InternalRow result =
                            GenericRow.of(keyGetter.getFieldOrNull(row), row.getLong(2));
                    advance();
                    return result;
                }
            };
        }

        private void advance() {
            next = input.hasNext() ? input.next() : null;
        }
    }
}
