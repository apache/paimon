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
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.flink.utils.BoundedOneInputOperator;
import org.apache.paimon.flink.utils.InternalTypeInfo;
import org.apache.paimon.flink.utils.JavaTypeInfo;
import org.apache.paimon.flink.utils.RuntimeContextUtils;
import org.apache.paimon.flink.utils.StreamExecutionEnvironmentUtils;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexer;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.rtree.RTreeIndexOptions;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedIndexOptions;
import org.apache.paimon.globalindex.sorted.SortedSingleColumnIndexWriter;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.sort.hilbert.HilbertIndexer;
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

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.paimon.io.CompactIncrement.emptyIncrement;
import static org.apache.paimon.io.DataIncrement.indexIncrement;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Builds one Hilbert order per table partition using the sorted index pipeline. */
public final class RTreeIndexTopoBuilder {

    private static final String TYPE = RTreeGlobalIndexerFactory.IDENTIFIER;
    private static final RowType POINT_ROW =
            RowType.of(
                    new DataType[] {DataTypes.DOUBLE(), DataTypes.DOUBLE()},
                    new String[] {"x", "y"});
    private static final RowType SORT_ROW =
            RowType.of(
                    new DataType[] {
                        DataTypes.INT(),
                        DataTypes.BYTES(),
                        DataTypes.BIGINT(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE()
                    },
                    new String[] {
                        "partition_id",
                        "hilbert",
                        SpecialFields.ROW_ID.name(),
                        "min_x",
                        "min_y",
                        "max_x",
                        "max_y"
                    });

    private RTreeIndexTopoBuilder() {}

    public static void buildIndexAndExecute(
            StreamExecutionEnvironment env,
            FileStoreTable table,
            DataField field,
            @Nullable PartitionPredicate partitionPredicate,
            Options options)
            throws Exception {
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(), "R-tree requires Data Evolution.");
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            return;
        }

        SortedGlobalIndexScanner indexScanner =
                new SortedGlobalIndexScanner(table, TYPE, options)
                        .withSnapshot(snapshot)
                        .withIndexFields(Collections.singletonList(field.name()))
                        .withPartitionPredicate(partitionPredicate);
        Optional<ScanResult<DataSplit>> planned = indexScanner.scanPartitionsToRebuild();
        if (!planned.isPresent()) {
            return;
        }

        ScanResult<DataSplit> plan = planned.get();
        List<IndexManifestEntry> deleted = plan.deletedIndexEntries();
        DataStream<Committable> written;
        if (plan.entries().isEmpty()) {
            if (deleted.isEmpty()) {
                return;
            }
            written = SortedIndexTopoBuilder.deleteStream(env, deleted);
        } else {
            written = buildIndexStream(env, table, field, plan, options);
            if (!deleted.isEmpty()) {
                written = written.union(SortedIndexTopoBuilder.deleteStream(env, deleted));
            }
        }

        FileStoreTable commitTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                                Long.toString(plan.scanSnapshotId())));
        SortedIndexTopoBuilder.commit(commitTable, written, CoreOptions.createCommitUser(options));
        env.execute("Create " + TYPE + " global index for table: " + table.name());
    }

    private static DataStream<Committable> buildIndexStream(
            StreamExecutionEnvironment env,
            FileStoreTable table,
            DataField field,
            ScanResult<DataSplit> scanResult,
            Options options)
            throws IOException {
        List<String> projection = Arrays.asList(field.name(), SpecialFields.ROW_ID.name());
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(
                                SpecialFields.rowTypeWithRowId(table.rowType())
                                        .project(projection));
        Map<BinaryRow, List<DataSplit>> byPartition =
                scanResult.entries().stream()
                        .collect(
                                Collectors.groupingBy(
                                        DataSplit::partition,
                                        LinkedHashMap::new,
                                        Collectors.toList()));
        BinaryRowSerializer serializer = new BinaryRowSerializer(table.partitionKeys().size());
        List<BuildPartition> partitions = new ArrayList<>();
        List<BuildSplit> splits = new ArrayList<>();
        Map<BinaryRow, byte[]> disjointCoverage = new HashMap<>();
        long totalRecords = 0;
        for (Map.Entry<BinaryRow, List<DataSplit>> entry : byPartition.entrySet()) {
            int partitionId = partitions.size();
            List<Range> ranges = GlobalIndexBuilderUtils.calcRowRanges(entry.getValue());
            Range rowRange = new Range(ranges.get(0).from, ranges.get(ranges.size() - 1).to);
            // The range supplies the row-ID offset. Disjoint coverage is attached once below.
            byte[] source =
                    new DataEvolutionIndexSourceMeta(
                                    scanResult.scanSnapshotId(),
                                    table.schema().id(),
                                    ranges.size() == 1 ? null : Collections.emptyList())
                            .serialize();
            partitions.add(
                    new BuildPartition(
                            serializer.serializeToBytes(entry.getKey()), rowRange, source));
            for (Range range : ranges) {
                totalRecords += range.count();
            }
            for (DataSplit split : entry.getValue()) {
                splits.add(new BuildSplit(partitionId, split));
            }
            if (ranges.size() > 1) {
                List<Range> relativeRanges =
                        ranges.stream()
                                .map(range -> range.addOffset(-rowRange.from))
                                .collect(Collectors.toList());
                disjointCoverage.put(
                        entry.getKey(),
                        new DataEvolutionIndexSourceMeta(
                                        scanResult.scanSnapshotId(),
                                        table.schema().id(),
                                        relativeRanges)
                                .serialize());
            }
        }

        CoreOptions coreOptions = new CoreOptions(options);
        Options indexOptions = coreOptions.globalIndexOptions(TYPE, field.name());
        int rowsPerFile = indexOptions.get(RTreeIndexOptions.PARTITION_ROW_COUNT);
        int maxParallelism =
                Math.min(
                        indexOptions.get(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM),
                        options.get(CoreOptions.GLOBAL_INDEX_BUILD_MAX_PARALLELISM));
        checkArgument(rowsPerFile > 0, "R-tree file row count must be positive.");
        checkArgument(maxParallelism > 0, "R-tree max parallelism must be positive.");
        int parallelism =
                SortedIndexTopoBuilder.calculateParallelism(
                        totalRecords, rowsPerFile, maxParallelism);

        DataStream<InternalRow> rows =
                StreamExecutionEnvironmentUtils.fromData(
                                env, splits, new JavaTypeInfo<>(BuildSplit.class))
                        .name("R-tree source splits")
                        .setParallelism(1)
                        .transform(
                                "Read R-tree keys",
                                InternalTypeInfo.fromRowType(SORT_ROW),
                                new ReadDataOperator(readBuilder))
                        .setParallelism(parallelism);
        DataStream<Committable> written =
                SortedIndexTopoBuilder.rangeSort(
                                env,
                                rows,
                                coreOptions,
                                SORT_ROW,
                                SortedIndexTopoBuilder.createSortColumns("partition_id", "hilbert"),
                                false,
                                parallelism)
                        .transform(
                                "write-sorted-rtree-index",
                                new CommittableTypeInfo(),
                                new WriteIndexOperator(
                                        table,
                                        options,
                                        indexOptions,
                                        field,
                                        partitions,
                                        rowsPerFile))
                        .setParallelism(parallelism);
        if (!disjointCoverage.isEmpty()) {
            written =
                    written.map(new AttachCoverage(disjointCoverage), new CommittableTypeInfo())
                            .name("Attach R-tree row-ID coverage")
                            .setParallelism(1);
        }
        return written;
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

    private static final class BuildPartition implements Serializable {
        private static final long serialVersionUID = 1L;
        private final byte[] partition;
        private final Range rowRange;
        private final byte[] source;

        private BuildPartition(byte[] partition, Range rowRange, byte[] source) {
            this.partition = partition;
            this.rowRange = rowRange;
            this.source = source;
        }
    }

    private static final class ReadDataOperator
            extends BoundedOneInputOperator<BuildSplit, InternalRow> {
        private final ReadBuilder builder;
        private transient TableRead read;
        private transient HilbertIndexer hilbert;

        private ReadDataOperator(ReadBuilder builder) {
            this.builder = builder;
        }

        @Override
        public void open() throws Exception {
            super.open();
            read = builder.newRead();
            hilbert = new HilbertIndexer(POINT_ROW, POINT_ROW.getFieldNames());
            hilbert.open();
        }

        @Override
        public void processElement(StreamRecord<BuildSplit> record) throws Exception {
            BuildSplit split = record.getValue();
            try (RecordReader<InternalRow> reader = read.createReader(split.split)) {
                reader.forEachRemaining(
                        row -> {
                            long rowId = row.getLong(1);
                            if (row.isNullAt(0)) {
                                output.collect(
                                        new StreamRecord<>(
                                                GenericRow.of(
                                                        split.partition,
                                                        null,
                                                        rowId,
                                                        null,
                                                        null,
                                                        null,
                                                        null)));
                                return;
                            }
                            BoundingBox box = BoundingBox.fromWkb(row.getBinary(0));
                            byte[] hilbertKey =
                                    box.isEmpty()
                                            ? null
                                            : hilbert.index(
                                                    GenericRow.of(
                                                            box.minX() / 2 + box.maxX() / 2,
                                                            box.minY() / 2 + box.maxY() / 2));
                            output.collect(
                                    new StreamRecord<>(
                                            GenericRow.of(
                                                    split.partition,
                                                    hilbertKey,
                                                    rowId,
                                                    box.minX(),
                                                    box.minY(),
                                                    box.maxX(),
                                                    box.maxY())));
                        });
            }
        }

        @Override
        public void endInput() {}
    }

    private static final class WriteIndexOperator
            extends BoundedOneInputOperator<InternalRow, Committable> {
        private final FileStoreTable table;
        private final Options options;
        private final Options indexOptions;
        private final DataField field;
        private final List<BuildPartition> partitions;
        private final int rowsPerFile;

        private transient BinaryRowSerializer serializer;
        private transient RTreeGlobalIndexer indexer;
        private transient GlobalIndexFileWriter fileWriter;
        private transient SortedSingleColumnIndexWriter writer;
        private transient int partitionId;
        private transient @Nullable Path spillDirectory;
        private transient long spillLimit;

        private WriteIndexOperator(
                FileStoreTable table,
                Options options,
                Options indexOptions,
                DataField field,
                List<BuildPartition> partitions,
                int rowsPerFile) {
            this.table = table;
            this.options = options;
            this.indexOptions = indexOptions;
            this.field = field;
            this.partitions = partitions;
            this.rowsPerFile = rowsPerFile;
        }

        @Override
        public void open() throws Exception {
            super.open();
            indexer = new RTreeGlobalIndexer(field, indexOptions);
            fileWriter = GlobalIndexBuilderUtils.createGlobalIndexFileReadWrite(table);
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
                flushCurrentWriter();
                partitionId = id;
                writer =
                        new SortedSingleColumnIndexWriter(
                                rowsPerFile,
                                () ->
                                        indexer.createPresortedWriter(
                                                fileWriter, spillDirectory, spillLimit));
            }
            BoundingBox box = null;
            if (!row.isNullAt(3)) {
                box =
                        row.getDouble(3) > row.getDouble(5)
                                ? BoundingBox.empty()
                                : BoundingBox.of(
                                        row.getDouble(3),
                                        row.getDouble(4),
                                        row.getDouble(5),
                                        row.getDouble(6));
            }
            writer.write(box, row.getLong(2) - partitions.get(id).rowRange.from);
        }

        @Override
        public void endInput() throws IOException {
            flushCurrentWriter();
        }

        private void flushCurrentWriter() throws IOException {
            if (writer == null) {
                return;
            }
            try (SortedSingleColumnIndexWriter current = writer) {
                BuildPartition partition = partitions.get(partitionId);
                List<ResultEntry> results =
                        current.finish().stream()
                                .flatMap(List::stream)
                                .collect(Collectors.toList());
                List<IndexFileMeta> files =
                        GlobalIndexBuilderUtils.toIndexFileMetas(
                                table.fileIO(),
                                table.coreOptions(),
                                partition.rowRange,
                                Collections.singletonList(field),
                                TYPE,
                                results,
                                partition.source);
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

    /** Each partition's exact coverage travels with one file, even when many writers roll files. */
    private static final class AttachCoverage implements MapFunction<Committable, Committable> {

        private final Map<BinaryRow, byte[]> coverage;

        private AttachCoverage(Map<BinaryRow, byte[]> coverage) {
            this.coverage = coverage;
        }

        @Override
        public Committable map(Committable committable) {
            CommitMessageImpl message = (CommitMessageImpl) committable.commitMessage();
            byte[] source = coverage.remove(message.partition());
            if (source == null) {
                return committable;
            }
            List<IndexFileMeta> files =
                    new ArrayList<>(message.newFilesIncrement().newIndexFiles());
            IndexFileMeta first = files.get(0);
            GlobalIndexMeta index = first.globalIndexMeta();
            files.set(
                    0,
                    new IndexFileMeta(
                            first.indexType(),
                            first.fileName(),
                            first.fileSize(),
                            first.rowCount(),
                            first.dvRanges(),
                            first.externalPath(),
                            new GlobalIndexMeta(
                                    index.rowRangeStart(),
                                    index.rowRangeEnd(),
                                    index.indexFieldId(),
                                    index.extraFieldIds(),
                                    index.indexMeta(),
                                    source)));
            return new Committable(
                    committable.checkpointId(),
                    new CommitMessageImpl(
                            message.partition(),
                            message.bucket(),
                            message.totalBuckets(),
                            indexIncrement(files),
                            message.compactIncrement()));
        }
    }
}
