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

package org.apache.paimon.flink.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.PartitionSinkStrategy;
import org.apache.paimon.annotation.Public;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.FlinkRowWrapper;
import org.apache.paimon.flink.sink.index.GlobalDynamicBucketSink;
import org.apache.paimon.flink.sink.partition.DataStatisticsOperatorFactory;
import org.apache.paimon.flink.sink.partition.StatisticsOrRecord;
import org.apache.paimon.flink.sink.partition.StatisticsOrRecordChannelComputer;
import org.apache.paimon.flink.sink.partition.StatisticsOrRecordTypeInfo;
import org.apache.paimon.flink.sorter.TableSortInfo;
import org.apache.paimon.flink.sorter.TableSorter;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.BlobDescriptorReaderFactory;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PostponeUtils;
import org.apache.paimon.table.SchemaBucketFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.ChannelComputer;
import org.apache.paimon.table.sink.FixedBucketRowKeyExtractor;
import org.apache.paimon.table.sink.PartitionBucketMapping;
import org.apache.paimon.utils.UriReaderFactory;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.util.DataFormatConverters;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.CoreOptions.clusteringStrategy;
import static org.apache.paimon.flink.FlinkConnectorOptions.CLUSTERING_SAMPLE_FACTOR;
import static org.apache.paimon.flink.FlinkConnectorOptions.MIN_CLUSTERING_SAMPLE_FACTOR;
import static org.apache.paimon.flink.sink.FlinkSink.isStreaming;
import static org.apache.paimon.flink.sink.FlinkStreamPartitioner.partition;
import static org.apache.paimon.flink.utils.ParallelismUtils.forwardParallelism;
import static org.apache.paimon.flink.utils.ParallelismUtils.setParallelism;
import static org.apache.paimon.table.BucketMode.BUCKET_UNAWARE;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;

/**
 * DataStream API for building Flink Sink.
 *
 * @since 0.8
 */
@Public
public class FlinkSinkBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkSinkBuilder.class);

    protected final FileStoreTable table;

    private DataStream<RowData> input;
    @Nullable protected Map<String, String> overwritePartition;
    @Nullable private Integer parallelism;
    @Nullable private TableSortInfo tableSortInfo;
    @Nullable private UriReaderFactory blobDescriptorReaderFactory;

    // ============== for extension ==============

    protected boolean compactSink = false;

    public FlinkSinkBuilder(Table table) {
        if (!(table instanceof FileStoreTable)) {
            throw new UnsupportedOperationException("Unsupported table type: " + table);
        }
        this.table = (FileStoreTable) table;
    }

    /**
     * From {@link DataStream} with {@link Row}, need to provide a {@link DataType} for builder to
     * convert those {@link Row}s to a {@link RowData} DataStream.
     */
    public FlinkSinkBuilder forRow(DataStream<Row> input, DataType rowDataType) {
        RowType rowType = (RowType) rowDataType.getLogicalType();
        DataType[] fieldDataTypes = rowDataType.getChildren().toArray(new DataType[0]);

        DataFormatConverters.RowConverter converter =
                new DataFormatConverters.RowConverter(fieldDataTypes);
        SingleOutputStreamOperator<RowData> newInput =
                input.map((MapFunction<Row, RowData>) converter::toInternal)
                        .returns(InternalTypeInfo.of(rowType));
        setParallelism(newInput, input.getParallelism(), false);
        this.input = newInput;
        return this;
    }

    /** From {@link DataStream} with {@link RowData}. */
    public FlinkSinkBuilder forRowData(DataStream<RowData> input) {
        this.input = input;
        return this;
    }

    /** INSERT OVERWRITE. */
    public FlinkSinkBuilder overwrite() {
        return overwrite(new HashMap<>());
    }

    /** INSERT OVERWRITE PARTITION (...). */
    public FlinkSinkBuilder overwrite(Map<String, String> overwritePartition) {
        this.overwritePartition = overwritePartition;
        return this;
    }

    /** Set sink parallelism. */
    public FlinkSinkBuilder parallelism(@Nullable Integer parallelism) {
        this.parallelism = parallelism;
        return this;
    }

    /** Clustering the input data if possible. */
    public FlinkSinkBuilder clusteringIfPossible(
            String clusteringColumns,
            String clusteringStrategy,
            boolean sortInCluster,
            int sampleFactor) {
        // The clustering will be skipped if the clustering columns are empty or the execution
        // mode is STREAMING or the table type is illegal.
        List<String> columns = CoreOptions.clusteringColumns(clusteringColumns);
        if (columns.isEmpty()) {
            return this;
        }
        checkState(input != null, "The input stream should be specified earlier.");
        if (isStreaming(input) || !table.bucketMode().equals(BUCKET_UNAWARE)) {
            LOG.warn(
                    "Clustering is enabled; however, it has been skipped as "
                            + "it only supports the bucket unaware table without primary keys and "
                            + "BATCH execution mode.");
            return this;
        }
        // If the clustering is not skipped, check the clustering column names and sample
        // factor value.
        List<String> fieldNames = table.schema().fieldNames();
        checkState(
                new HashSet<>(fieldNames).containsAll(new HashSet<>(columns)),
                String.format(
                        "Field names %s should contains all clustering column names %s.",
                        fieldNames, columns));
        checkState(
                sampleFactor >= MIN_CLUSTERING_SAMPLE_FACTOR,
                "The minimum allowed "
                        + CLUSTERING_SAMPLE_FACTOR.key()
                        + " is "
                        + MIN_CLUSTERING_SAMPLE_FACTOR
                        + ".");
        TableSortInfo.Builder sortInfoBuilder = new TableSortInfo.Builder();
        sortInfoBuilder.setSortStrategy(clusteringStrategy(clusteringStrategy, columns.size()));
        int upstreamParallelism = input.getParallelism();
        String sinkParallelismValue =
                table.options().get(FlinkConnectorOptions.SINK_PARALLELISM.key());
        int sinkParallelism =
                sinkParallelismValue == null
                        ? upstreamParallelism
                        : Integer.parseInt(sinkParallelismValue);
        sortInfoBuilder
                .setSortColumns(columns)
                .setSortInCluster(sortInCluster)
                .setSinkParallelism(sinkParallelism);
        int globalSampleSize = sinkParallelism * sampleFactor;
        // If the adaptive scheduler is not enabled, the local sample size is determined by the
        // division of global sample size by the upstream parallelism, which limits total
        // received data of global sample node. If the adaptive scheduler is enabled, the
        // local sample size will equal to sinkParallelism * minimum sample factor.
        int localSampleSize =
                upstreamParallelism > 0
                        ? Math.max(sampleFactor, globalSampleSize / upstreamParallelism)
                        : sinkParallelism * MIN_CLUSTERING_SAMPLE_FACTOR;
        this.tableSortInfo =
                sortInfoBuilder
                        .setRangeNumber(sinkParallelism)
                        .setGlobalSampleSize(globalSampleSize)
                        .setLocalSampleSize(localSampleSize)
                        .build();
        return this;
    }

    /** Build {@link DataStreamSink}. */
    public DataStreamSink<?> build() {
        setParallelismIfAdaptiveConflict();
        input = trySortInput(input);
        UriReaderFactory readerFactoryForDescriptor = BlobDescriptorReaderFactory.create(table);
        blobDescriptorReaderFactory = readerFactoryForDescriptor;

        // Primary-key tables externalize BLOBs after merging records, and that path does not apply
        // the write-null fallback while fetching descriptors. Retain the existence preflight there.
        Set<Integer> materializedBlobFields =
                table.schema().primaryKeys().isEmpty()
                        ? materializedBlobFieldIndexes(
                                table.rowType(), table.coreOptions().blobInlineField())
                        : Collections.emptySet();
        DataStream<InternalRow> input =
                mapToInternalRowWithUriReaderFactory(
                        this.input,
                        table.rowType(),
                        readerFactoryForDescriptor,
                        table.coreOptions().blobWriteNullOnMissingFile(),
                        table.coreOptions().blobWriteNullOnFetchFailure(),
                        materializedBlobFields);
        if (table.coreOptions().localMergeEnabled() && table.schema().primaryKeys().size() > 0) {
            SingleOutputStreamOperator<InternalRow> newInput =
                    input.forward()
                            .transform(
                                    "local merge",
                                    input.getType(),
                                    new LocalMergeOperator.Factory(table.schema()));
            forwardParallelism(newInput, input);
            input = newInput;
        }

        BucketMode bucketMode = table.bucketMode();
        switch (bucketMode) {
            case POSTPONE_MODE:
                return buildPostponeBucketSink(input);
            case HASH_FIXED:
                return buildForFixedBucket(input);
            case HASH_DYNAMIC:
                return buildDynamicBucketSink(input, false);
            case KEY_DYNAMIC:
                return buildDynamicBucketSink(input, true);
            case BUCKET_UNAWARE:
                return buildUnawareBucketSink(input);
            default:
                throw new UnsupportedOperationException("Unsupported bucket mode: " + bucketMode);
        }
    }

    public static DataStream<InternalRow> mapToInternalRow(
            DataStream<RowData> input,
            org.apache.paimon.types.RowType rowType,
            CatalogContext catalogContext) {
        return mapToInternalRow(input, rowType, catalogContext, false, false);
    }

    public static DataStream<InternalRow> mapToInternalRow(
            DataStream<RowData> input,
            org.apache.paimon.types.RowType rowType,
            CatalogContext catalogContext,
            boolean checkBlobDescriptorExists) {
        return mapToInternalRow(input, rowType, catalogContext, checkBlobDescriptorExists, false);
    }

    public static DataStream<InternalRow> mapToInternalRow(
            DataStream<RowData> input,
            org.apache.paimon.types.RowType rowType,
            CatalogContext catalogContext,
            boolean checkBlobDescriptorExists,
            boolean writeNullOnFetchFailure) {
        return mapToInternalRowWithUriReaderFactory(
                input,
                rowType,
                new UriReaderFactory(catalogContext),
                checkBlobDescriptorExists,
                writeNullOnFetchFailure,
                Collections.emptySet());
    }

    private static DataStream<InternalRow> mapToInternalRowWithUriReaderFactory(
            DataStream<RowData> input,
            org.apache.paimon.types.RowType rowType,
            UriReaderFactory uriReaderFactory,
            boolean checkBlobDescriptorExists,
            boolean writeNullOnFetchFailure,
            Set<Integer> materializedBlobFields) {
        Set<Integer> blobFields =
                checkBlobDescriptorExists
                        ? FlinkRowWrapper.blobFieldIndexes(rowType)
                        : Collections.emptySet();
        SingleOutputStreamOperator<InternalRow> result =
                input.map(
                                (MapFunction<RowData, InternalRow>)
                                        r ->
                                                FlinkRowWrapper.fromUriReaderFactory(
                                                        r,
                                                        uriReaderFactory,
                                                        checkBlobDescriptorExists,
                                                        writeNullOnFetchFailure,
                                                        blobFields,
                                                        materializedBlobFields))
                        .returns(
                                org.apache.paimon.flink.utils.InternalTypeInfo.fromRowType(
                                        rowType));
        forwardParallelism(result, input);
        return result;
    }

    private static Set<Integer> materializedBlobFieldIndexes(
            org.apache.paimon.types.RowType rowType, Set<String> inlineBlobFields) {
        Set<Integer> materializedBlobFields = FlinkRowWrapper.blobFieldIndexes(rowType);
        materializedBlobFields.removeIf(
                pos -> inlineBlobFields.contains(rowType.getFields().get(pos).name()));
        return materializedBlobFields;
    }

    protected DataStreamSink<?> buildDynamicBucketSink(
            DataStream<InternalRow> input, boolean globalIndex) {
        if (compactSink && !globalIndex) {
            // todo support global index sort compact
            return configureBlobDescriptorReaderFactory(
                            new DynamicBucketCompactSink(table, overwritePartition))
                    .build(input, parallelism);
        }

        if (globalIndex) {
            return configureBlobDescriptorReaderFactory(
                            new GlobalDynamicBucketSink(table, overwritePartition))
                    .build(input, parallelism);
        }

        return configureBlobDescriptorReaderFactory(
                        new RowDynamicBucketSink(table, overwritePartition))
                .build(input, parallelism);
    }

    protected DataStreamSink<?> buildForFixedBucket(DataStream<InternalRow> input) {
        int bucketNums = table.bucketSpec().getNumBuckets();
        Options options = Options.fromMap(table.options());
        // sink.striped-bucket-write.enabled is the sole switch; writers-per-bucket only applies
        // when it is
        // on
        if (options.get(FlinkConnectorOptions.SINK_STRIPED_BUCKET_WRITE_ENABLED)) {
            checkArgument(
                    !table.coreOptions().deletionVectorsEnabled(),
                    "Striped bucket write does not support deletion-vectors.enabled: multiple writers "
                            + "per bucket would maintain conflicting deletion-vector indexes and corrupt "
                            + "reads. Disable deletion vectors or striped bucket write.");
            checkArgument(
                    table.coreOptions().writeOnly(),
                    "Striped bucket write requires write-only=true: multiple writers per bucket cannot "
                            + "run inline compaction without conflicts. Set write-only=true and run a "
                            + "dedicated compaction job.");
            checkArgument(
                    !table.schema().primaryKeys().isEmpty()
                            || !table.coreOptions().bucketAppendOrdered(),
                    "Striped bucket write requires bucket-append-ordered=false for an append-only "
                            + "table: striping spreads successive rows across independent writers, "
                            + "breaking the append order that ordered reads rely on. Set "
                            + "bucket-append-ordered=false or disable striped bucket write.");
            // Mirrors the primary-key index enablement in KeyValueFileStore#newFixedBucketWrite:
            // all of these are maintained per bucket by a single publisher, so multiple writers
            // per bucket would each publish a conflicting index for the same bucket.
            checkArgument(
                    !table.coreOptions().primaryKeyIndexEnabled(),
                    "Striped bucket write does not support primary-key indexes (vector, full-text, "
                            + "FM, BTree, bitmap, multivalue): each writer would maintain and publish "
                            + "a conflicting index for the same bucket. Remove the primary-key "
                            + "indexes or disable striped bucket write.");
            Optional<Integer> configuredWritersPerBucket =
                    options.getOptional(
                            FlinkConnectorOptions.SINK_STRIPED_BUCKET_WRITE_WRITERS_PER_BUCKET);
            checkArgument(
                    !configuredWritersPerBucket.isPresent()
                            || configuredWritersPerBucket.get()
                                    == StripedBucketWriteChannelComputer.MATCH_PARALLELISM
                            || configuredWritersPerBucket.get() >= 1,
                    "sink.striped-bucket-write.writers-per-bucket must be a positive integer or -1.");
            int writersPerBucket =
                    configuredWritersPerBucket.orElse(StripedBucketWriteChannelComputer.AUTO);
            if (writersPerBucket > 0) {
                // An explicit writers-per-bucket derives the writer parallelism instead of capping
                // it
                // to bucketNums
                long derivedParallelism = (long) writersPerBucket * bucketNums;
                checkArgument(
                        derivedParallelism <= Integer.MAX_VALUE,
                        "sink.striped-bucket-write.writers-per-bucket %s * bucket count %s overflowed.",
                        writersPerBucket,
                        bucketNums);
                parallelism = (int) derivedParallelism;
            }
            DataStream<InternalRow> partitioned =
                    partition(
                            input,
                            new StripedBucketWriteChannelComputer(table.schema(), writersPerBucket),
                            parallelism);
            return configureBlobDescriptorReaderFactory(
                            new FixedBucketSink(table, overwritePartition))
                    .sinkFrom(partitioned);
        }

        if (parallelism == null
                && bucketNums < input.getParallelism()
                && table.partitionKeys().isEmpty()) {
            // For non-partitioned table, if the bucketNums is less than job parallelism.
            LOG.warn(
                    "For non-partitioned table, if bucketNums is less than the parallelism of inputOperator,"
                            + " then the parallelism of writerOperator will be set to bucketNums.");
            parallelism = bucketNums;
        }
        // Overwrite routing must use the target schema bucket count instead of the existing
        // per-partition mapping from manifests.
        FileStoreTable sinkTable =
                overwritePartition != null ? new SchemaBucketFileStoreTable(table) : table;
        PartitionBucketMapping partitionBucketMapping =
                overwritePartition != null
                        ? PartitionBucketMapping.defaultBuckets(sinkTable.schema().numBuckets())
                        : PartitionBucketMapping.loadFromTable(sinkTable);
        DataStream<InternalRow> partitioned =
                partition(
                        input,
                        new RowDataChannelComputer(
                                new FixedBucketRowKeyExtractor(
                                        sinkTable.schema(), partitionBucketMapping)),
                        parallelism);
        return configureBlobDescriptorReaderFactory(
                        new FixedBucketSink(sinkTable, overwritePartition, partitionBucketMapping))
                .sinkFrom(partitioned);
    }

    private DataStreamSink<?> buildPostponeBucketSink(DataStream<InternalRow> input) {
        if (isStreaming(input) || !table.coreOptions().postponeBatchWriteFixedBucket()) {
            ChannelComputer<InternalRow> channelComputer;
            if (!table.partitionKeys().isEmpty()
                    && table.coreOptions().partitionSinkStrategy() == PartitionSinkStrategy.HASH) {
                channelComputer = new RowDataHashPartitionChannelComputer(table.schema());
            } else {
                channelComputer = new PostponeBucketChannelComputer(table.schema());
            }
            DataStream<InternalRow> partitioned = partition(input, channelComputer, parallelism);
            return configureBlobDescriptorReaderFactory(
                            new PostponeBucketSink(table, overwritePartition))
                    .sinkFrom(partitioned);
        } else {
            Map<BinaryRow, Integer> knownNumBuckets = PostponeUtils.getKnownNumBuckets(table);
            DataStream<InternalRow> partitioned =
                    partition(
                            input,
                            new PostponeFixedBucketChannelComputer(table.schema(), knownNumBuckets),
                            parallelism);

            return configureBlobDescriptorReaderFactory(
                            new PostponeFixedBucketSink(table, overwritePartition, knownNumBuckets))
                    .sinkFrom(partitioned);
        }
    }

    private DataStreamSink<?> buildUnawareBucketSink(DataStream<InternalRow> input) {
        checkArgument(
                table.primaryKeys().isEmpty(),
                "Unaware bucket mode only works with append-only table for now.");

        if (!table.partitionKeys().isEmpty()) {
            PartitionSinkStrategy strategy = table.coreOptions().partitionSinkStrategy();
            if (strategy == PartitionSinkStrategy.HASH) {
                input =
                        partition(
                                input,
                                new RowDataHashPartitionChannelComputer(table.schema()),
                                parallelism);
            } else if (strategy == PartitionSinkStrategy.PARTITION_DYNAMIC) {
                input = applyDynamicPartitionShuffle(input);
            }
        }

        return configureBlobDescriptorReaderFactory(
                        new RowAppendTableSink(table, overwritePartition, parallelism))
                .sinkFrom(input);
    }

    private <T extends FlinkSink<?>> T configureBlobDescriptorReaderFactory(T sink) {
        sink.setBlobDescriptorReaderFactory(
                checkNotNull(blobDescriptorReaderFactory, "BLOB descriptor reader is not set."));
        return sink;
    }

    private DataStream<InternalRow> applyDynamicPartitionShuffle(DataStream<InternalRow> input) {
        StatisticsOrRecordTypeInfo typeInfo =
                new StatisticsOrRecordTypeInfo(table.schema().logicalRowType());
        SingleOutputStreamOperator<StatisticsOrRecord> statsStream =
                input.transform(
                                "Collect Statistics: " + table.name(),
                                typeInfo,
                                new DataStatisticsOperatorFactory(table.schema()))
                        .setParallelism(input.getParallelism());

        DataStream<StatisticsOrRecord> partitioned =
                partition(
                        statsStream,
                        new StatisticsOrRecordChannelComputer(table.schema()),
                        parallelism);

        return partitioned
                .flatMap(
                        (org.apache.flink.api.common.functions.FlatMapFunction<
                                        StatisticsOrRecord, InternalRow>)
                                (statisticsOrRecord, out) -> {
                                    if (statisticsOrRecord.isRecord()) {
                                        out.collect(statisticsOrRecord.record());
                                    }
                                })
                .name("Strip Statistics")
                .setParallelism(parallelism != null ? parallelism : input.getParallelism())
                .returns(input.getType());
    }

    private DataStream<RowData> trySortInput(DataStream<RowData> input) {
        if (tableSortInfo != null) {
            TableSorter sorter =
                    TableSorter.getSorter(
                            input.getExecutionEnvironment(),
                            input,
                            table.coreOptions(),
                            table.rowType(),
                            tableSortInfo);
            return sorter.sort();
        }
        return input;
    }

    private void setParallelismIfAdaptiveConflict() {
        try {
            boolean parallelismUndefined = parallelism == null || parallelism == -1;
            boolean isStreaming = isStreaming(input);
            boolean isAdaptiveParallelismEnabled =
                    AdaptiveParallelism.isEnabled(input.getExecutionEnvironment());
            boolean hashDynamicMode = table.bucketMode() == BucketMode.HASH_DYNAMIC;
            if (parallelismUndefined
                    && !isStreaming
                    && isAdaptiveParallelismEnabled
                    && hashDynamicMode) {
                List<String> messages = new ArrayList<>();
                messages.add("Dynamic Bucket Mode");

                String parallelismSource;
                if (input.getParallelism() > 0) {
                    parallelismSource = "input parallelism";
                    parallelism = input.getParallelism();
                } else {
                    parallelismSource = "AdaptiveBatchScheduler's default max parallelism";
                    parallelism =
                            AdaptiveParallelism.getDefaultMaxParallelism(
                                    input.getExecutionEnvironment().getConfiguration(),
                                    input.getExecutionConfig());
                }
                String msg =
                        String.format(
                                "Paimon Sink with %s does not support Flink's Adaptive Parallelism mode. "
                                        + "Configuring sink parallelism to `%s` instead. You can also set Paimon "
                                        + "`sink.parallelism` manually to override this configuration.",
                                messages, parallelismSource);
                LOG.warn(msg);
            }
        } catch (NoClassDefFoundError ignored) {
            // before 1.17, there is no adaptive parallelism
        }
    }
}
