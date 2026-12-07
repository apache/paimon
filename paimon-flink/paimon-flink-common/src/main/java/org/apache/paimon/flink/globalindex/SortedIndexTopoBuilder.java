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

package org.apache.paimon.flink.globalindex;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.BinaryRowSerializer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.flink.FlinkRowData;
import org.apache.paimon.flink.FlinkRowWrapper;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.flink.sink.CommitterOperatorFactory;
import org.apache.paimon.flink.sink.NoopCommittableStateManager;
import org.apache.paimon.flink.sink.StoreCommitter;
import org.apache.paimon.flink.sorter.OrderSorter;
import org.apache.paimon.flink.sorter.SortOperator;
import org.apache.paimon.flink.sorter.TableSortInfo;
import org.apache.paimon.flink.utils.BoundedOneInputOperator;
import org.apache.paimon.flink.utils.InternalTypeInfo;
import org.apache.paimon.flink.utils.JavaTypeInfo;
import org.apache.paimon.flink.utils.StreamExecutionEnvironmentUtils;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.sorted.RTreeIndexBuildTask;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter;
import org.apache.paimon.globalindex.sorted.SortedIndexOptions;
import org.apache.paimon.globalindex.sorted.SortedSingleColumnIndexWriter;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.apache.flink.api.common.functions.Partitioner;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.StreamExchangeMode;
import org.apache.flink.streaming.runtime.partitioner.CustomPartitionerWrapper;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.groupSplitsByRange;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.shardSplitsByRowRange;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.splitByContiguousRowRange;
import static org.apache.paimon.io.CompactIncrement.emptyIncrement;
import static org.apache.paimon.io.DataIncrement.deleteIndexIncrement;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** The topology builder for sorted indexes in Flink. */
public class SortedIndexTopoBuilder {

    private static final String BUILD_TASK_ID_FIELD = "_SORTED_INDEX_BUILD_TASK_ID";
    private static final int BUILD_TASK_ID_FIELD_ID = -1;
    static final Partitioner<Integer> BUILD_TASK_PARTITIONER =
            (taskId, numPartitions) -> Math.floorMod(taskId, numPartitions);
    private static final HashSet<String> SUPPORTED_INDEX_TYPES =
            new HashSet<>(
                    Arrays.asList(
                            "btree", "bitmap", "multivalue", RTreeGlobalIndexerFactory.IDENTIFIER));

    public static boolean supports(String indexType) {
        return SUPPORTED_INDEX_TYPES.contains(indexType);
    }

    /** Builds independent indexes, each defined by its ordered columns. */
    public static boolean buildIndex(
            StreamExecutionEnvironment env,
            Supplier<SortedGlobalIndexScanner> indexScannerSupplier,
            FileStoreTable table,
            List<List<String>> definitions,
            String indexType,
            PartitionPredicate partitionPredicate,
            Options userOptions)
            throws Exception {
        Optional<DataStream<Committable>> written =
                buildIndexStream(
                        env,
                        indexScannerSupplier,
                        table,
                        definitions,
                        indexType,
                        partitionPredicate,
                        userOptions);
        if (!written.isPresent()) {
            return false;
        }

        commit(table, written.get(), CoreOptions.createCommitUser(userOptions));
        return true;
    }

    /**
     * Builds sorted indexes and returns their committables without attaching a committer.
     *
     * <p>This allows callers which combine multiple maintenance topologies to send all committables
     * to one shared committer.
     */
    public static Optional<DataStream<Committable>> buildIndexStream(
            StreamExecutionEnvironment env,
            Supplier<SortedGlobalIndexScanner> indexScannerSupplier,
            FileStoreTable table,
            List<List<String>> definitions,
            String indexType,
            PartitionPredicate partitionPredicate,
            Options userOptions)
            throws Exception {
        List<DataStream<Committable>> allStreams = new ArrayList<>();
        for (List<String> indexColumns : definitions) {
            if (indexColumns.isEmpty()) {
                throw new IllegalArgumentException("At least one index column is required.");
            }
            String indexColumn = indexColumns.get(0);
            SortedGlobalIndexScanner indexScanner =
                    indexScannerSupplier.get().withIndexFields(indexColumns);
            if (partitionPredicate != null) {
                indexScanner = indexScanner.withPartitionPredicate(partitionPredicate);
            }

            Optional<ScanResult<DataSplit>> optionalScanResult = indexScanner.incrementalScan();
            if (!optionalScanResult.isPresent()) {
                continue;
            }

            ScanResult<DataSplit> scanResult = optionalScanResult.get();
            List<DataSplit> splits = splitByContiguousRowRange(scanResult.entries());
            if (splits.isEmpty()) {
                continue;
            }
            Map<BinaryRow, Map<Range, List<Split>>> partitionRangeSplits =
                    groupSplitsByRange(scanResult.rowRangeIndex(), splits);
            if (partitionRangeSplits.isEmpty()) {
                continue;
            }

            // 2. Select the ordered index fields and ROW_ID.
            RowType sourceReadType = table.rowType().project(indexColumns);
            RowType dataReadType = SpecialFields.rowTypeWithRowId(sourceReadType);
            SortedGlobalIndexWriter indexWriter =
                    new SortedGlobalIndexWriter(table, indexType, userOptions)
                            .withIndexFields(indexColumns);
            Options indexOptions = indexWriter.indexOptions();
            // 3. Calculate maximum parallelism bound
            long rowsPerFile = indexWriter.targetRecordsPerFile();
            int maxParallelism =
                    indexOptions.get(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM);

            // 4. Build one topology for all contiguous row ranges
            CoreOptions coreOptions = table.coreOptions();
            ReadBuilder readBuilder = table.newReadBuilder().withReadType(dataReadType);
            int partitionFieldSize = table.partitionKeys().size();
            DataStream<Committable> commitMessages;
            if (RTreeGlobalIndexerFactory.IDENTIFIER.equals(indexType)) {
                List<RTreeIndexBuildTask> shards =
                        RTreeIndexBuildTask.plan(
                                partitionRangeSplits, partitionFieldSize, rowsPerFile);
                if (shards.isEmpty()) {
                    continue;
                }
                commitMessages =
                        StreamExecutionEnvironmentUtils.fromData(
                                        env, shards, new JavaTypeInfo<>(RTreeIndexBuildTask.class))
                                .name("R-tree Shard Source")
                                .setParallelism(1)
                                .rebalance()
                                .transform(
                                        "Build R-tree Shard",
                                        new CommittableTypeInfo(),
                                        new BuildRTreeShardOperator(
                                                readBuilder,
                                                indexWriter,
                                                coreOptions,
                                                partitionFieldSize,
                                                scanResult.scanSnapshotId()))
                                .setParallelism(Math.min(shards.size(), maxParallelism));
            } else {
                String buildTaskIdField = buildTaskIdFieldName(dataReadType);
                GlobalIndexKeyExtractor keyExtractor = indexWriter.keyExtractor();
                RowType sortReadType =
                        normalizedReadType(
                                dataReadType,
                                buildTaskIdField,
                                indexColumn,
                                keyExtractor.keyType());
                int taskIdPos = sortReadType.getFieldIndex(buildTaskIdField);
                int indexFieldPos = sortReadType.getFieldIndex(indexColumn);
                int rowIdPos = sortReadType.getFieldIndex(SpecialFields.ROW_ID.name());
                DataType indexFieldType = sortReadType.getTypeAt(indexFieldPos);
                BinaryRowSerializer binaryRowSerializer =
                        new BinaryRowSerializer(partitionFieldSize);
                List<SortedBuildTask> buildTasks = new ArrayList<>();
                List<SortedSplitTask> splitTasks = new ArrayList<>();
                for (Map.Entry<BinaryRow, Map<Range, List<Split>>> partitionEntry :
                        partitionRangeSplits.entrySet()) {
                    BinaryRow partition = partitionEntry.getKey();
                    byte[] partitionBytes = binaryRowSerializer.serializeToBytes(partition);
                    // With one key per source row, range-sort each contiguous row-ID range,
                    // including composite BTree keys. Files rolled by the writer share that range.
                    Map<Range, List<Split>> ranges =
                            keyExtractor.oneKeyPerRow()
                                    ? partitionEntry.getValue()
                                    // Multivalue sorts each shard locally and writes one file per
                                    // shard, so rowsPerFile sets the shard size.
                                    : shardSplitsByRowRange(partitionEntry.getValue(), rowsPerFile);
                    for (Map.Entry<Range, List<Split>> entry : ranges.entrySet()) {
                        Range range = entry.getKey();
                        List<Split> rangeSplits = entry.getValue();
                        if (rangeSplits.isEmpty()) {
                            continue;
                        }

                        int taskId = buildTasks.size();
                        buildTasks.add(new SortedBuildTask(taskId, range, partitionBytes));
                        for (Split split : rangeSplits) {
                            splitTasks.add(new SortedSplitTask(taskId, split));
                        }
                    }
                }

                if (buildTasks.isEmpty()) {
                    return Optional.empty();
                }

                commitMessages =
                        executeForBuildTasks(
                                env,
                                buildTasks,
                                splitTasks,
                                readBuilder,
                                indexWriter,
                                scanResult.scanSnapshotId(),
                                partitionFieldSize,
                                taskIdPos,
                                indexFieldPos,
                                rowIdPos,
                                indexFieldType,
                                sourceReadType,
                                keyExtractor,
                                coreOptions,
                                sortReadType,
                                rowsPerFile,
                                maxParallelism);
            }

            List<IndexManifestEntry> deletedIndexEntries = scanResult.deletedIndexEntries();
            if (!deletedIndexEntries.isEmpty()) {
                DataStream<Committable> deletes =
                        StreamExecutionEnvironmentUtils.fromData(
                                        env,
                                        new CommittableTypeInfo(),
                                        createDeleteCommittables(deletedIndexEntries)
                                                .toArray(new Committable[0]))
                                .name("Index Delete Source")
                                .setParallelism(1);
                commitMessages = commitMessages.union(deletes);
            }

            allStreams.add(commitMessages);
        }
        if (allStreams.isEmpty()) {
            return Optional.empty();
        }
        @SuppressWarnings("unchecked")
        DataStream<Committable>[] rest =
                allStreams.subList(1, allStreams.size()).toArray(new DataStream[0]);
        return Optional.of(allStreams.get(0).union(rest));
    }

    private static final class BuildRTreeShardOperator
            extends BoundedOneInputOperator<RTreeIndexBuildTask, Committable> {
        private final ReadBuilder readBuilder;
        private final SortedGlobalIndexWriter indexWriter;
        private final CoreOptions coreOptions;
        private final int partitionFieldCount;
        private final long scanSnapshotId;

        private BuildRTreeShardOperator(
                ReadBuilder readBuilder,
                SortedGlobalIndexWriter indexWriter,
                CoreOptions coreOptions,
                int partitionFieldCount,
                long scanSnapshotId) {
            this.readBuilder = readBuilder;
            this.indexWriter = indexWriter;
            this.coreOptions = coreOptions;
            this.partitionFieldCount = partitionFieldCount;
            this.scanSnapshotId = scanSnapshotId;
        }

        @Override
        public void processElement(StreamRecord<RTreeIndexBuildTask> element) throws Exception {
            try (IOManager ioManager =
                    IOManager.create(
                            getContainingTask()
                                    .getEnvironment()
                                    .getIOManager()
                                    .getSpillingDirectoriesPaths())) {
                for (CommitMessage message :
                        element.getValue()
                                .build(
                                        readBuilder,
                                        indexWriter,
                                        coreOptions,
                                        ioManager,
                                        partitionFieldCount,
                                        scanSnapshotId)) {
                    output.collect(
                            new StreamRecord<>(
                                    new Committable(BatchWriteBuilder.COMMIT_IDENTIFIER, message)));
                }
            }
        }

        @Override
        public void endInput() {}
    }

    private static List<Committable> createDeleteCommittables(
            List<IndexManifestEntry> deletedEntries) {
        List<Committable> committables = new ArrayList<>();
        for (IndexManifestEntry entry : deletedEntries) {
            CommitMessage message =
                    new CommitMessageImpl(
                            entry.partition(),
                            entry.bucket(),
                            null,
                            deleteIndexIncrement(Collections.singletonList(entry.indexFile())),
                            emptyIncrement());
            committables.add(new Committable(BatchWriteBuilder.COMMIT_IDENTIFIER, message));
        }
        return committables;
    }

    public static void buildIndexAndExecute(
            StreamExecutionEnvironment env,
            FileStoreTable table,
            List<List<String>> definitions,
            String indexType,
            PartitionPredicate partitionPredicate,
            Options userOptions)
            throws Exception {
        Snapshot snapshot = null;
        FileStoreTable commitTable = table;
        if (RTreeGlobalIndexerFactory.IDENTIFIER.equals(indexType)) {
            checkArgument(
                    table.coreOptions().dataEvolutionEnabled(), "R-tree requires Data Evolution.");
            snapshot = table.snapshotManager().latestSnapshot();
            if (snapshot == null || snapshot.nextRowId() == null || snapshot.nextRowId() <= 0) {
                return;
            }
            commitTable =
                    table.copy(
                            Collections.singletonMap(
                                    CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                                    Long.toString(snapshot.id())));
        }
        Snapshot buildSnapshot = snapshot;
        if (buildIndex(
                env,
                () -> {
                    SortedGlobalIndexScanner scanner =
                            new SortedGlobalIndexScanner(table, indexType, userOptions);
                    return buildSnapshot == null ? scanner : scanner.withSnapshot(buildSnapshot);
                },
                commitTable,
                definitions,
                indexType,
                partitionPredicate,
                userOptions)) {
            env.execute("Create " + indexType + " global index for table: " + table.name());
        }
    }

    protected static DataStream<Committable> executeForBuildTasks(
            StreamExecutionEnvironment env,
            List<SortedBuildTask> buildTasks,
            List<SortedSplitTask> splitTasks,
            ReadBuilder readBuilder,
            SortedGlobalIndexWriter indexWriter,
            long scanSnapshotId,
            int partitionFieldSize,
            int taskIdPos,
            int indexFieldPos,
            int rowIdPos,
            DataType indexFieldType,
            RowType sourceReadType,
            GlobalIndexKeyExtractor keyExtractor,
            CoreOptions coreOptions,
            RowType readType,
            long rowsPerFile,
            int maxParallelism) {
        int parallelism = calculateParallelism(buildTasks, rowsPerFile, maxParallelism);

        DataStream<SortedSplitTask> sourceStream =
                StreamExecutionEnvironmentUtils.fromData(
                                env, splitTasks, new JavaTypeInfo<>(SortedSplitTask.class))
                        .name("Global Index Source")
                        .setParallelism(1);

        DataStream<InternalRow> rowDataStream =
                sourceStream
                        .transform(
                                "Read Data",
                                InternalTypeInfo.fromRowType(readType),
                                new ReadDataOperator(readBuilder, keyExtractor, sourceReadType))
                        .setParallelism(parallelism);

        DataStream<InternalRow> sortedStream =
                sortRows(
                        env,
                        rowDataStream,
                        keyExtractor.oneKeyPerRow(),
                        taskIdPos,
                        indexFieldPos,
                        coreOptions,
                        readType,
                        indexWriter
                                .indexOptions()
                                .get(SortedIndexOptions.SORTED_INDEX_NULL_BITMAP_SHUFFLE_ENABLED),
                        parallelism);

        return sortedStream
                .transform(
                        "write-sorted-index",
                        new CommittableTypeInfo(),
                        new WriteIndexOperator(
                                buildTasks,
                                partitionFieldSize,
                                indexWriter,
                                scanSnapshotId,
                                taskIdPos,
                                indexFieldPos,
                                rowIdPos,
                                indexFieldType))
                .setParallelism(parallelism);
    }

    private static DataStream<InternalRow> sortRows(
            StreamExecutionEnvironment env,
            DataStream<InternalRow> input,
            boolean rangeSort,
            int taskIdPos,
            int indexFieldPos,
            CoreOptions coreOptions,
            RowType readType,
            boolean compressNulls,
            int parallelism) {
        if (!rangeSort) {
            // Only co-location by build task is required here. Using keyBy in batch mode makes
            // Flink insert another managed-memory sorter before Paimon's heap-and-spill sorter.
            // Materialize the repartition result so batch scheduling can reuse slots between the
            // reader and sorter stages. A pipelined exchange can deadlock when maxSlot is smaller
            // than their combined parallelism.
            return partitionByBuildTask(input, taskIdPos)
                    .transform(
                            "Sort Normalized Index Keys",
                            InternalTypeInfo.fromRowType(readType),
                            new SortOperator(
                                    readType,
                                    readType,
                                    coreOptions.writeBufferSize(),
                                    coreOptions.pageSize(),
                                    coreOptions.localSortMaxNumFileHandles(),
                                    coreOptions.spillCompressOptions(),
                                    parallelism,
                                    coreOptions.writeBufferSpillDiskSize()))
                    .setParallelism(parallelism);
        }

        DataStream<RowData> rowData =
                input.map(
                                row -> (RowData) new FlinkRowData(row),
                                org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(
                                        LogicalTypeConversion.toLogicalType(readType)))
                        .setParallelism(parallelism);
        TableSortInfo sortInfo =
                new TableSortInfo.Builder()
                        .setSortColumns(
                                createSortColumns(
                                        readType.getFieldNames().get(taskIdPos),
                                        readType.getFieldNames().get(indexFieldPos)))
                        .setSortStrategy(CoreOptions.OrderType.ORDER)
                        .setSinkParallelism(parallelism)
                        .setLocalSampleSize(parallelism * coreOptions.getLocalSampleMagnification())
                        .setGlobalSampleSize(parallelism * 1000)
                        .setRangeNumber(parallelism * 10)
                        .build();
        return new OrderSorter(env, rowData, coreOptions, readType, sortInfo)
                .sort(
                        compressNulls
                                ? new NullBitmapShuffleOperator(
                                        readType.project(
                                                createSortColumns(
                                                        readType.getFieldNames().get(taskIdPos),
                                                        readType.getFieldNames()
                                                                .get(indexFieldPos))))
                                : null,
                        compressNulls ? new NullBitmapExpandOperator() : null)
                .map(FlinkRowWrapper::new, InternalTypeInfo.fromRowType(readType))
                .setParallelism(parallelism);
    }

    static DataStream<InternalRow> partitionByBuildTask(
            DataStream<InternalRow> input, int taskIdPos) {
        KeySelector<InternalRow, Integer> keySelector = row -> row.getInt(taskIdPos);
        return new DataStream<>(
                input.getExecutionEnvironment(),
                new PartitionTransformation<>(
                        input.getTransformation(),
                        new CustomPartitionerWrapper<>(BUILD_TASK_PARTITIONER, keySelector),
                        StreamExchangeMode.BATCH));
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

    static List<String> createSortColumns(String buildTaskIdField, String indexColumn) {
        return Arrays.asList(buildTaskIdField, indexColumn, SpecialFields.ROW_ID.name());
    }

    private static String buildTaskIdFieldName(RowType readType) {
        String fieldName = BUILD_TASK_ID_FIELD;
        while (readType.containsField(fieldName)) {
            fieldName = "_" + fieldName;
        }
        return fieldName;
    }

    private static RowType normalizedReadType(
            RowType readType, String buildTaskIdField, String indexColumn, DataType keyType) {
        List<DataField> fields = new ArrayList<>();
        fields.add(
                new DataField(BUILD_TASK_ID_FIELD_ID, buildTaskIdField, DataTypes.INT().notNull()));
        DataField sourceField = readType.getField(indexColumn);
        fields.add(new DataField(sourceField.id(), sourceField.name(), keyType));
        fields.add(readType.getField(SpecialFields.ROW_ID.name()));
        return new RowType(readType.isNullable(), fields);
    }

    private static void commit(
            FileStoreTable table, DataStream<Committable> written, String commitUser) {
        OneInputStreamOperatorFactory<Committable, Committable> committerOperator =
                new CommitterOperatorFactory<>(
                        false,
                        true,
                        commitUser,
                        context ->
                                new StoreCommitter(
                                        table, table.newCommit(context.commitUser()), context),
                        new NoopCommittableStateManager());

        written.transform("COMMIT OPERATOR", new CommittableTypeInfo(), committerOperator)
                .setParallelism(1)
                .setMaxParallelism(1);
    }

    /** Operator to read data from splits. */
    private static class ReadDataOperator
            extends org.apache.flink.table.runtime.operators.TableStreamOperator<InternalRow>
            implements org.apache.flink.streaming.api.operators.OneInputStreamOperator<
                    SortedSplitTask, InternalRow> {

        private static final long serialVersionUID = 1L;

        private final ReadBuilder readBuilder;
        private final GlobalIndexKeyExtractor keyExtractor;
        private final RowType sourceReadType;

        private transient TableRead tableRead;
        private transient InternalRow.FieldGetter sourceFieldGetter;
        private transient InternalRow.FieldGetter[] compositeGetters;

        public ReadDataOperator(
                ReadBuilder readBuilder,
                GlobalIndexKeyExtractor keyExtractor,
                RowType sourceReadType) {
            this.readBuilder = readBuilder;
            this.keyExtractor = keyExtractor;
            this.sourceReadType = sourceReadType;
        }

        @Override
        public void open() throws Exception {
            super.open();
            this.tableRead = readBuilder.newRead();
            if (sourceReadType.getFieldCount() > 1) {
                compositeGetters = new InternalRow.FieldGetter[sourceReadType.getFieldCount()];
                for (int i = 0; i < compositeGetters.length; i++) {
                    compositeGetters[i] =
                            InternalRow.createFieldGetter(sourceReadType.getTypeAt(i), i);
                }
            } else {
                sourceFieldGetter = InternalRow.createFieldGetter(sourceReadType.getTypeAt(0), 0);
            }
        }

        @Override
        public void processElement(StreamRecord<SortedSplitTask> element) throws Exception {
            SortedSplitTask buildTask = element.getValue();
            try (RecordReader<InternalRow> reader = tableRead.createReader(buildTask.split)) {
                RecordReader.RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    try {
                        InternalRow row;
                        while ((row = batch.next()) != null) {
                            long rowId = row.getLong(sourceReadType.getFieldCount());
                            Object sourceValue;
                            if (compositeGetters == null) {
                                sourceValue = sourceFieldGetter.getFieldOrNull(row);
                            } else {
                                GenericRow tuple = new GenericRow(compositeGetters.length);
                                for (int i = 0; i < compositeGetters.length; i++) {
                                    tuple.setField(i, compositeGetters[i].getFieldOrNull(row));
                                }
                                sourceValue = InternalRowUtils.copy(tuple, sourceReadType);
                            }
                            if (keyExtractor.isIdentity() && sourceReadType.getFieldCount() == 1) {
                                // Sampling must see every original row before transport
                                // compression.
                                output.collect(
                                        new StreamRecord<>(
                                                GenericRow.of(
                                                        buildTask.taskId, sourceValue, rowId)));
                                continue;
                            }
                            boolean[] emitted = new boolean[1];
                            keyExtractor.extract(
                                    sourceValue,
                                    key -> {
                                        emitted[0] = true;
                                        output.collect(
                                                new StreamRecord<>(
                                                        GenericRow.of(
                                                                buildTask.taskId, key, rowId)));
                                    });
                            if (!emitted[0]) {
                                output.collect(
                                        new StreamRecord<>(
                                                GenericRow.of(buildTask.taskId, null, rowId)));
                            }
                        }
                    } finally {
                        batch.releaseBatch();
                    }
                }
            }
        }
    }

    private static class WriteIndexOperator
            extends BoundedOneInputOperator<InternalRow, Committable> {

        private final List<SortedBuildTask> buildTasks;
        private final int partitionFieldSize;
        private final SortedGlobalIndexWriter writer;
        private final long scanSnapshotId;
        private final int taskIdPos;
        private final int indexFieldPos;
        private final int rowIdPos;
        private final DataType indexFieldType;

        private transient SortedBuildTask currentTask;
        private transient BinaryRow currentPartition;
        private transient SortedSingleColumnIndexWriter currentWriter;
        private transient List<CommitMessage> commitMessages;
        private transient Map<Integer, SortedBuildTask> buildTasksById;
        private transient InternalRow.FieldGetter indexFieldGetter;
        private transient BinaryRowSerializer binaryRowSerializer;

        public WriteIndexOperator(
                List<SortedBuildTask> buildTasks,
                int partitionFieldSize,
                SortedGlobalIndexWriter writer,
                long scanSnapshotId,
                int taskIdPos,
                int indexFieldPos,
                int rowIdPos,
                DataType indexFieldType) {
            this.buildTasks = buildTasks;
            this.partitionFieldSize = partitionFieldSize;
            this.writer = writer;
            this.scanSnapshotId = scanSnapshotId;
            this.taskIdPos = taskIdPos;
            this.indexFieldPos = indexFieldPos;
            this.rowIdPos = rowIdPos;
            this.indexFieldType = indexFieldType;
        }

        @Override
        public void open() throws Exception {
            super.open();
            commitMessages = new ArrayList<>();
            buildTasksById = new HashMap<>();
            for (SortedBuildTask task : buildTasks) {
                buildTasksById.put(task.taskId, task);
            }
            indexFieldGetter = InternalRow.createFieldGetter(indexFieldType, indexFieldPos);
            this.binaryRowSerializer = new BinaryRowSerializer(partitionFieldSize);
        }

        @Override
        public void processElement(StreamRecord<InternalRow> element) throws IOException {
            InternalRow row = element.getValue();
            int taskId = row.getInt(taskIdPos);
            SortedBuildTask task = buildTasksById.get(taskId);
            if (task == null) {
                throw new IllegalArgumentException("Unknown sorted index build task id: " + taskId);
            }

            if (currentTask == null || currentTask.taskId != taskId) {
                flushCurrentWriter();
                currentTask = task;
                currentPartition = binaryRowSerializer.deserializeFromBytes(task.partition);
            }

            if (currentWriter == null) {
                currentWriter = writer.createTaskWriter(currentTask.rowRange);
            }

            if (row.getFieldCount() > 3 && !row.isNullAt(3)) {
                RoaringNavigableMap64 nullRows = new RoaringNavigableMap64();
                nullRows.deserialize(row.getBinary(3));
                for (long rowId : nullRows) {
                    currentWriter.write(null, rowId - currentTask.rowRange.from);
                }
            } else {
                long localRowId = row.getLong(rowIdPos) - currentTask.rowRange.from;
                currentWriter.write(indexFieldGetter.getFieldOrNull(row), localRowId);
            }
        }

        @Override
        public void endInput() throws IOException {
            flushCurrentWriter();
            for (CommitMessage message : commitMessages) {
                output.collect(
                        new StreamRecord<>(
                                new Committable(BatchWriteBuilder.COMMIT_IDENTIFIER, message)));
            }
            commitMessages.clear();
        }

        @Override
        public void close() throws Exception {
            try {
                SortedSingleColumnIndexWriter writer = currentWriter;
                currentWriter = null;
                if (writer != null) {
                    writer.close();
                }
            } finally {
                super.close();
            }
        }

        private void flushCurrentWriter() throws IOException {
            if (currentWriter != null) {
                for (List<ResultEntry> resultEntries : currentWriter.finish()) {
                    commitMessages.add(
                            writer.flushIndex(
                                    currentTask.rowRange,
                                    resultEntries,
                                    currentPartition,
                                    scanSnapshotId));
                }
            }
            currentWriter = null;
        }
    }

    /** Metadata for one sorted index build range. */
    public static class SortedBuildTask implements Serializable {

        private static final long serialVersionUID = 1L;

        private int taskId;
        private Range rowRange;
        private byte[] partition;

        public SortedBuildTask() {}

        public SortedBuildTask(int taskId, Range rowRange, byte[] partition) {
            this.taskId = taskId;
            this.rowRange = rowRange;
            this.partition = partition;
        }
    }

    /** Split assigned to one sorted index build task. */
    public static class SortedSplitTask implements Serializable {

        private static final long serialVersionUID = 1L;

        private int taskId;
        private Split split;

        public SortedSplitTask() {}

        public SortedSplitTask(int taskId, Split split) {
            this.taskId = taskId;
            this.split = split;
        }
    }
}
