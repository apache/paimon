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
import org.apache.paimon.flink.FlinkRowData;
import org.apache.paimon.flink.FlinkRowWrapper;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.flink.sorter.OrderSorter;
import org.apache.paimon.flink.sorter.TableSortInfo;
import org.apache.paimon.flink.utils.BoundedOneInputOperator;
import org.apache.paimon.flink.utils.InternalTypeInfo;
import org.apache.paimon.flink.utils.JavaTypeInfo;
import org.apache.paimon.flink.utils.RuntimeContextUtils;
import org.apache.paimon.flink.utils.StreamExecutionEnvironmentUtils;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexWriter;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexer;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.rtree.RTreeNumericPredicate;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.paimon.io.CompactIncrement.emptyIncrement;
import static org.apache.paimon.io.DataIncrement.indexIncrement;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Globally orders a numeric R-tree build by Hilbert key before assigning rows to files. */
public final class RTreeIndexTopoBuilder {

    private static final String TYPE = RTreeGlobalIndexerFactory.IDENTIFIER;
    private static final RowType SORT_ROW =
            RowType.of(
                    new DataType[] {
                        DataTypes.INT(),
                        DataTypes.BIGINT(),
                        DataTypes.BIGINT(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE()
                    },
                    new String[] {"partition_id", "hilbert", "row_id", "x", "y"});

    private RTreeIndexTopoBuilder() {}

    public static void buildIndexAndExecute(
            StreamExecutionEnvironment env,
            FileStoreTable table,
            List<DataField> fields,
            @Nullable PartitionPredicate partitionPredicate,
            Options options)
            throws Exception {
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(),
                "Numeric R-tree requires Data Evolution.");
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null || snapshot.nextRowId() == null || snapshot.nextRowId() <= 0) {
            return;
        }
        List<IndexManifestEntry> previous =
                GlobalIndexBuilderUtils.currentIndexEntries(
                        table, snapshot, TYPE, fields, partitionPredicate);
        List<DataSplit> splits =
                table.newSnapshotReader()
                        .withSnapshot(snapshot)
                        .withPartitionFilter(partitionPredicate)
                        .read()
                        .dataSplits();
        FileStoreTable commitTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                                Long.toString(snapshot.id())));
        List<Committable> deletes = GenericIndexTopoBuilder.createDeleteCommittables(previous);
        if (splits.isEmpty()) {
            if (!deletes.isEmpty()) {
                GenericIndexTopoBuilder.commit(commitTable, TYPE, deleteStream(env, deletes));
                env.execute("Drop empty numeric R-tree for " + table.name());
            }
            return;
        }

        List<String> projection = fields.stream().map(DataField::name).collect(Collectors.toList());
        projection.add(SpecialFields.ROW_ID.name());
        ReadBuilder read =
                table.newReadBuilder()
                        .withReadType(
                                SpecialFields.rowTypeWithRowId(table.rowType())
                                        .project(projection));
        BinaryRowSerializer serializer = new BinaryRowSerializer(table.partitionKeys().size());
        Map<BinaryRow, Integer> partitionIds = new HashMap<>();
        List<byte[]> partitions = new ArrayList<>();
        List<List<DataSplit>> partitionSplits = new ArrayList<>();
        List<BuildSplit> inputs = new ArrayList<>();
        for (DataSplit split : splits) {
            BinaryRow partitionKey = split.partition();
            Integer partition = partitionIds.get(partitionKey);
            if (partition == null) {
                partition = partitions.size();
                partitions.add(serializer.serializeToBytes(partitionKey));
                partitionSplits.add(new ArrayList<>());
                partitionIds.put(partitionKey.copy(), partition);
            }
            partitionSplits.get(partition).add(split);
            inputs.add(new BuildSplit(partition, split));
        }
        int maxParallelism = options.get(CoreOptions.GLOBAL_INDEX_BUILD_MAX_PARALLELISM);
        checkArgument(maxParallelism > 0, "R-tree max parallelism must be positive.");
        int parallelism = Math.min(maxParallelism, splits.size());
        BoundingBox bounds = BoundingBox.empty();
        Map<Integer, Long> firstRows = new HashMap<>();
        DataStream<BuildStats> summaries =
                source(env, inputs)
                        .transform(
                                "R-tree bounds",
                                new JavaTypeInfo<>(BuildStats.class),
                                new BoundsOperator(read))
                        .setParallelism(parallelism);
        try (org.apache.flink.util.CloseableIterator<BuildStats> stats =
                summaries.executeAndCollect("Collect R-tree bounds for " + table.name())) {
            while (stats.hasNext()) {
                BuildStats summary = stats.next();
                bounds = bounds.union(summary.bounds);
                summary.firstRows.forEach(
                        (partition, rowId) -> firstRows.merge(partition, rowId, Math::min));
            }
        }
        List<BuildPartition> buildPartitions = new ArrayList<>();
        for (int partition = 0; partition < partitions.size(); partition++) {
            List<Range> ranges =
                    GlobalIndexBuilderUtils.calcRowRanges(partitionSplits.get(partition));
            buildPartitions.add(
                    new BuildPartition(
                            partitions.get(partition),
                            ranges,
                            firstRows.getOrDefault(partition, -1L),
                            snapshot.id(),
                            table.schema().id()));
        }

        DataStream<InternalRow> keys =
                source(env, inputs)
                        .transform(
                                "R-tree Hilbert keys",
                                InternalTypeInfo.fromRowType(SORT_ROW),
                                new KeyOperator(read, bounds))
                        .setParallelism(parallelism);
        DataStream<RowData> sortable =
                keys.map(
                                row -> (RowData) new FlinkRowData(row),
                                org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(
                                        LogicalTypeConversion.toLogicalType(SORT_ROW)))
                        .setParallelism(parallelism);
        CoreOptions core = new CoreOptions(options);
        TableSortInfo order =
                new TableSortInfo.Builder()
                        .setSortColumns(Arrays.asList("partition_id", "hilbert", "row_id"))
                        .setSortStrategy(CoreOptions.OrderType.ORDER)
                        .setSinkParallelism(parallelism)
                        .setLocalSampleSize(parallelism * core.getLocalSampleMagnification())
                        .setGlobalSampleSize(parallelism * 1000)
                        .setRangeNumber(parallelism * 10)
                        .build();
        DataStream<Committable> written =
                new OrderSorter(env, sortable, core, SORT_ROW, order)
                        .sort()
                        .map(FlinkRowWrapper::new, InternalTypeInfo.fromRowType(SORT_ROW))
                        .setParallelism(parallelism)
                        .transform(
                                "Write spatially ordered R-tree",
                                new CommittableTypeInfo(),
                                new WriteOperator(table, options, fields, buildPartitions))
                        .setParallelism(parallelism);
        if (!deletes.isEmpty()) {
            written = written.union(deleteStream(env, deletes));
        }
        GenericIndexTopoBuilder.commit(commitTable, TYPE, written);
        env.execute("Build numeric R-tree for " + table.name());
    }

    private static DataStream<BuildSplit> source(
            StreamExecutionEnvironment env, List<BuildSplit> splits) {
        return StreamExecutionEnvironmentUtils.fromData(
                        env, splits, new JavaTypeInfo<>(BuildSplit.class))
                .name("R-tree source splits")
                .setParallelism(1);
    }

    private static DataStream<Committable> deleteStream(
            StreamExecutionEnvironment env, List<Committable> deletes) {
        return StreamExecutionEnvironmentUtils.fromData(env, deletes, new CommittableTypeInfo())
                .name("Old R-tree files")
                .setParallelism(1);
    }

    private static final class BuildSplit implements Serializable {
        private static final long serialVersionUID = 1L;
        private final int partition;
        private final DataSplit split;

        private BuildSplit(int partition, DataSplit split) {
            this.partition = partition;
            this.split = split;
        }
    }

    private abstract static class ReadOperator<T> extends BoundedOneInputOperator<BuildSplit, T> {
        private final ReadBuilder builder;
        private transient TableRead read;
        private transient InternalRow.FieldGetter xGetter;
        private transient InternalRow.FieldGetter yGetter;

        private ReadOperator(ReadBuilder builder) {
            this.builder = builder;
        }

        @Override
        public void open() throws Exception {
            super.open();
            read = builder.newRead();
            RowType type = builder.readType();
            xGetter = InternalRow.createFieldGetter(type.getTypeAt(0), 0);
            yGetter = InternalRow.createFieldGetter(type.getTypeAt(1), 1);
        }

        @Override
        public void processElement(StreamRecord<BuildSplit> record) throws Exception {
            BuildSplit split = record.getValue();
            try (RecordReader<InternalRow> reader = read.createReader(split.split)) {
                reader.forEachRemaining(
                        row -> {
                            Object x = xGetter.getFieldOrNull(row);
                            Object y = yGetter.getFieldOrNull(row);
                            boolean hasPoint = x != null && y != null;
                            if (!hasPoint) {
                                accept(split.partition, row.getLong(2), null, null);
                                return;
                            }
                            double xValue = RTreeNumericPredicate.coordinate(x);
                            double yValue = RTreeNumericPredicate.coordinate(y);
                            checkArgument(
                                    Double.isFinite(xValue) && Double.isFinite(yValue),
                                    "Numeric R-tree requires finite coordinates.");
                            accept(split.partition, row.getLong(2), xValue, yValue);
                        });
            }
        }

        abstract void accept(int partition, long rowId, @Nullable Double x, @Nullable Double y);
    }

    private static final class BuildStats implements Serializable {
        private final BoundingBox bounds;
        private final Map<Integer, Long> firstRows;

        private BuildStats(BoundingBox bounds, Map<Integer, Long> firstRows) {
            this.bounds = bounds;
            this.firstRows = firstRows;
        }
    }

    private static final class BuildPartition implements Serializable {
        private final byte[] partition;
        private final Range rowRange;
        private final long coverageRowId;
        private final byte[] source;
        private final byte[] coverageSource;

        private BuildPartition(
                byte[] partition,
                List<Range> ranges,
                long firstRowId,
                long snapshotId,
                long schemaId) {
            this.partition = partition;
            this.rowRange = new Range(ranges.get(0).from, ranges.get(ranges.size() - 1).to);
            this.coverageRowId = firstRowId;
            if (ranges.size() == 1) {
                this.source = new DataEvolutionIndexSourceMeta(snapshotId, schemaId).serialize();
                this.coverageSource = source;
            } else {
                List<Range> relativeRanges =
                        ranges.stream()
                                .map(range -> range.addOffset(-rowRange.from))
                                .collect(Collectors.toList());
                this.source =
                        new DataEvolutionIndexSourceMeta(
                                        snapshotId, schemaId, Collections.emptyList())
                                .serialize();
                this.coverageSource =
                        new DataEvolutionIndexSourceMeta(snapshotId, schemaId, relativeRanges)
                                .serialize();
            }
        }
    }

    private static final class BoundsOperator extends ReadOperator<BuildStats> {
        private transient BoundingBox bounds;
        private transient Map<Integer, Long> firstRows;

        private BoundsOperator(ReadBuilder builder) {
            super(builder);
        }

        @Override
        public void open() throws Exception {
            super.open();
            bounds = BoundingBox.empty();
            firstRows = new HashMap<>();
        }

        @Override
        void accept(int partition, long rowId, @Nullable Double x, @Nullable Double y) {
            firstRows.merge(partition, rowId, Math::min);
            if (x != null && y != null) {
                bounds = bounds.union(BoundingBox.of(x, y, x, y));
            }
        }

        @Override
        public void endInput() {
            output.collect(new StreamRecord<>(new BuildStats(bounds, firstRows)));
        }
    }

    private static final class KeyOperator extends ReadOperator<InternalRow> {
        private final BoundingBox bounds;

        private KeyOperator(ReadBuilder builder, BoundingBox bounds) {
            super(builder);
            this.bounds = bounds;
        }

        @Override
        void accept(int partition, long rowId, @Nullable Double x, @Nullable Double y) {
            long key =
                    x == null || y == null
                            ? Long.MAX_VALUE
                            : RTreeGlobalIndexWriter.hilbertKey(x, y, bounds);
            output.collect(new StreamRecord<>(GenericRow.of(partition, key, rowId, x, y)));
        }

        @Override
        public void endInput() {}
    }

    private static final class WriteOperator
            extends BoundedOneInputOperator<InternalRow, Committable> {
        private final FileStoreTable table;
        private final Options options;
        private final List<DataField> fields;
        private final List<BuildPartition> partitions;

        private transient RTreeGlobalIndexer indexer;
        private transient BinaryRowSerializer serializer;
        private transient RTreeGlobalIndexWriter writer;
        private transient int partitionId;
        private transient boolean ownsCoverage;
        private transient @Nullable Path spillDirectory;
        private transient long spillLimit;

        private WriteOperator(
                FileStoreTable table,
                Options options,
                List<DataField> fields,
                List<BuildPartition> partitions) {
            this.table = table;
            this.options = options;
            this.fields = fields;
            this.partitions = partitions;
        }

        @Override
        public void open() throws Exception {
            super.open();
            indexer = new RTreeGlobalIndexer(fields, options);
            serializer = new BinaryRowSerializer(table.partitionKeys().size());
            String[] directories =
                    getContainingTask()
                            .getEnvironment()
                            .getIOManager()
                            .getSpillingDirectoriesPaths();
            if (directories.length > 0) {
                int subtask = RuntimeContextUtils.getIndexOfThisSubtask(getRuntimeContext());
                spillDirectory = Paths.get(directories[subtask % directories.length]);
            }
            spillLimit = new CoreOptions(options).writeBufferSpillDiskSize().getBytes();
        }

        @Override
        public void processElement(StreamRecord<InternalRow> record) throws IOException {
            InternalRow row = record.getValue();
            int id = row.getInt(0);
            if (writer == null || id != partitionId) {
                flush();
                partitionId = id;
                ownsCoverage = false;
                writer =
                        indexer.createPresortedWriter(
                                GlobalIndexBuilderUtils.createGlobalIndexFileReadWrite(table),
                                spillDirectory,
                                spillLimit);
            }
            BoundingBox point =
                    row.isNullAt(3)
                            ? null
                            : BoundingBox.of(
                                    row.getDouble(3),
                                    row.getDouble(4),
                                    row.getDouble(3),
                                    row.getDouble(4));
            BuildPartition partition = partitions.get(id);
            long rowId = row.getLong(2);
            ownsCoverage |= rowId == partition.coverageRowId;
            writer.writeSortedBounds(point, rowId - partition.rowRange.from);
        }

        @Override
        public void endInput() throws IOException {
            flush();
        }

        private void flush() throws IOException {
            if (writer == null) {
                return;
            }
            try (RTreeGlobalIndexWriter current = writer) {
                List<ResultEntry> entries = current.finish();
                BuildPartition partition = partitions.get(partitionId);
                List<IndexFileMeta> files = new ArrayList<>(entries.size());
                for (int i = 0; i < entries.size(); i++) {
                    files.addAll(
                            GlobalIndexBuilderUtils.toIndexFileMetas(
                                    table.fileIO(),
                                    table.coreOptions(),
                                    partition.rowRange,
                                    fields,
                                    TYPE,
                                    Collections.singletonList(entries.get(i)),
                                    ownsCoverage && i == 0
                                            ? partition.coverageSource
                                            : partition.source));
                }
                output.collect(
                        new StreamRecord<>(
                                new Committable(
                                        BatchWriteBuilder.COMMIT_IDENTIFIER,
                                        new CommitMessageImpl(
                                                serializer.deserializeFromBytes(
                                                        partition.partition),
                                                0,
                                                null,
                                                indexIncrement(files),
                                                emptyIncrement()))));
            } finally {
                writer = null;
            }
        }

        @Override
        public void close() throws Exception {
            try {
                if (writer != null) {
                    writer.close();
                }
            } finally {
                super.close();
            }
        }
    }
}
