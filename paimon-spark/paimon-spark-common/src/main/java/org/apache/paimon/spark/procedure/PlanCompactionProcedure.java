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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionNormalCompactTask;
import org.apache.paimon.casting.CastExecutor;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.InternalRow.FieldGetter;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.spark.DataConverter;
import org.apache.paimon.spark.SparkTable;
import org.apache.paimon.spark.procedure.CompactProcedure.UnawareBucketCompactionPlan;
import org.apache.paimon.spark.utils.SparkProcedureUtils;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.TimeUtils;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.util.ArrayBasedMapData;
import org.apache.spark.sql.catalyst.util.GenericArrayData;
import org.apache.spark.sql.catalyst.util.MapData;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.spark.procedure.CompactProcedure.blank;
import static org.apache.paimon.spark.procedure.CompactProcedure.compactOptions;
import static org.apache.paimon.spark.procedure.CompactProcedure.newDataEvolutionCompactCoordinator;
import static org.apache.paimon.spark.procedure.CompactProcedure.planDataEvolutionCompactionBatch;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.spark.sql.types.DataTypes.LongType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/** Previews one batch of unaware-bucket append compaction. */
public class PlanCompactionProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS = {
        ProcedureParameter.required("table", StringType),
        ProcedureParameter.optional("partitions", StringType),
        ProcedureParameter.optional("where", StringType),
        ProcedureParameter.optional("partition_idle_time", StringType),
        ProcedureParameter.optional("options_map", DataTypes.createMapType(StringType, StringType))
    };

    private static final StructType OUTPUT_TYPE =
            new StructType()
                    .add("snapshot_id", LongType, false)
                    .add("partition", StringType, false)
                    .add("task_count", LongType, false)
                    .add("input_file_count", LongType, false)
                    .add("input_bytes", LongType, false)
                    .add("estimated_output_file_count", LongType, false)
                    .add("estimated_output_bytes", LongType, true)
                    .add(
                            "partition_spec",
                            DataTypes.createMapType(StringType, StringType, true),
                            false);

    private PlanCompactionProcedure(TableCatalog tableCatalog) {
        super(tableCatalog);
    }

    @Override
    public ProcedureParameter[] parameters() {
        return PARAMETERS;
    }

    @Override
    public StructType outputType() {
        return OUTPUT_TYPE;
    }

    @Override
    public InternalRow[] call(InternalRow args) {
        Identifier tableIdent = toIdentifier(args.getString(0), PARAMETERS[0].name());
        String partitions = blank(args, 1) ? null : args.getString(1);
        String where = blank(args, 2) ? null : args.getString(2);
        Duration partitionIdleTime =
                blank(args, 3) ? null : TimeUtils.parseDuration(args.getString(3));
        MapData optionsMap = args.isNullAt(4) ? null : args.getMap(4);
        checkArgument(
                partitions == null || where == null,
                "partitions and where cannot be used together.");

        Map<String, String> dynamicOptions = compactOptions(null, optionsMap);
        // The catalog must load the target branch's schema and authorization settings.
        // Switching branches in table.copy would retain the source branch's settings.
        if (dynamicOptions.containsKey(CoreOptions.BRANCH.key())) {
            throw new UnsupportedOperationException(
                    "plan_compaction does not support 'branch' in options_map. "
                            + "Use a branch-qualified table name such as `orders$branch_dev`.");
        }
        SparkTable sparkTable = loadSparkTable(tableIdent);
        FileStoreTable table = supportedTable(sparkTable.getTable());
        boolean dataEvolution = table.coreOptions().dataEvolutionEnabled();
        if (dataEvolution) {
            checkArgument(
                    !TimeTravelUtil.hasTimeTravelOptions(table.coreOptions().toConfiguration())
                            && !TimeTravelUtil.hasTimeTravelOptions(
                                    Options.fromMap(dynamicOptions)),
                    "plan_compaction requires the current branch head for Data Evolution tables.");
        }
        FileStoreTable effectiveTable = supportedTable(table.copy(dynamicOptions));
        CoreOptions options = effectiveTable.coreOptions();
        if (dataEvolution) {
            validateDataEvolutionOptions(options);
        }
        SnapshotManager manager = effectiveTable.snapshotManager();
        Snapshot snapshot;
        if (dataEvolution) {
            snapshot = manager.latestSnapshot();
        } else {
            Long snapshotId = manager.latestSnapshotId();
            snapshot =
                    snapshotId != null && manager.snapshotExists(snapshotId)
                            ? manager.snapshot(snapshotId)
                            : null;
        }

        PartitionPredicate partitionPredicate = null;
        if (partitions != null) {
            partitionPredicate =
                    SparkProcedureUtils.convertPartitionsToPartitionPredicate(
                            partitions, table, spark());
        } else if (where != null) {
            partitionPredicate =
                    SparkProcedureUtils.convertToPartitionPredicate(
                            where,
                            table.schema().logicalPartitionType(),
                            spark(),
                            createRelation(tableIdent, sparkTable));
        }
        if (snapshot == null) {
            return new InternalRow[0];
        }

        Map<BinaryRow, PartitionSummary> summaries;
        if (dataEvolution) {
            DataEvolutionCompactCoordinator coordinator =
                    newDataEvolutionCompactCoordinator(
                            effectiveTable, partitionPredicate, snapshot, null);
            List<DataEvolutionCompactTask> tasks =
                    planDataEvolutionCompactionBatch(
                            coordinator, effectiveTable, partitionIdleTime, snapshot);
            summaries = summarizeDataEvolution(tasks, options);
        } else {
            UnawareBucketCompactionPlan plan =
                    new UnawareBucketCompactionPlan(
                            effectiveTable, snapshot, partitionPredicate, partitionIdleTime);
            summaries = summarizeAppend(plan, options.targetFileSize(false));
        }
        return toRows(effectiveTable, snapshot.id(), summaries, !dataEvolution);
    }

    @Override
    public String description() {
        return "Preview one batch of compaction and estimate its output by partition.";
    }

    private static FileStoreTable supportedTable(Table table) {
        if (table instanceof AppendOnlyFileStoreTable) {
            FileStoreTable fileStoreTable = (FileStoreTable) table;
            CoreOptions options = fileStoreTable.coreOptions();
            if (fileStoreTable.bucketMode() == BucketMode.BUCKET_UNAWARE
                    && !options.clusteringIncrementalEnabled()) {
                if (options.queryAuthEnabled()) {
                    throw new UnsupportedOperationException(
                            "plan_compaction requires query-auth.enabled=false because it reports "
                                    + "raw partition values and file statistics.");
                }
                return fileStoreTable;
            }
        }
        throw new UnsupportedOperationException(
                "plan_compaction only supports bucket-unaware append tables (bucket=-1) "
                        + "with incremental clustering disabled.");
    }

    private static void validateDataEvolutionOptions(CoreOptions options) {
        if (options.blobCompactionEnabled() || options.vectorCompactionEnabled()) {
            throw new UnsupportedOperationException(
                    String.format(
                            "plan_compaction only supports normal-column compaction for Data Evolution tables. "
                                    + "Set %s=false and %s=false to preview normal compaction.",
                            CoreOptions.BLOB_COMPACTION_ENABLED.key(),
                            CoreOptions.VECTOR_COMPACTION_ENABLED.key()));
        }
        DataEvolutionCompactCoordinator.validateOptions(options);
    }

    private static Map<BinaryRow, PartitionSummary> summarizeAppend(
            UnawareBucketCompactionPlan plan, long targetFileSize) {
        checkArgument(targetFileSize > 0, "target-file-size must be greater than zero.");
        Map<BinaryRow, PartitionSummary> summaries = new HashMap<>();
        for (AppendCompactTask task : plan.tasks()) {
            summaries
                    .computeIfAbsent(task.partition(), ignored -> new PartitionSummary())
                    .addTask(task, plan, targetFileSize);
        }

        return summaries;
    }

    private static Map<BinaryRow, PartitionSummary> summarizeDataEvolution(
            List<DataEvolutionCompactTask> tasks, CoreOptions options) {
        Map<BinaryRow, PartitionSummary> summaries = new HashMap<>();
        for (DataEvolutionCompactTask task : tasks) {
            PartitionSummary summary =
                    summaries.computeIfAbsent(task.partition(), ignored -> new PartitionSummary());
            summary.addInputs(task.compactBefore());
            summary.estimatedOutputFileCount +=
                    ((DataEvolutionNormalCompactTask) task).plannedOutputFileCount(options);
        }
        return summaries;
    }

    private InternalRow[] toRows(
            FileStoreTable table,
            long snapshotId,
            Map<BinaryRow, PartitionSummary> summaries,
            boolean estimateOutputBytes) {
        RowType partitionType = table.schema().logicalPartitionType();
        @SuppressWarnings("unchecked")
        CastExecutor<org.apache.paimon.data.InternalRow, BinaryString> partitionCastExecutor =
                (CastExecutor<org.apache.paimon.data.InternalRow, BinaryString>)
                        CastExecutors.resolveToString(partitionType);
        Function<BinaryRow, MapData> partitionSpec = partitionSpecConverter(partitionType);
        return summaries.entrySet().stream()
                .map(
                        entry -> {
                            PartitionSummary summary = entry.getValue();
                            return newInternalRow(
                                    snapshotId,
                                    UTF8String.fromString(
                                            partitionCastExecutor.cast(entry.getKey()).toString()),
                                    summary.taskCount,
                                    summary.inputFileCount,
                                    summary.inputBytes,
                                    summary.estimatedOutputFileCount,
                                    estimateOutputBytes
                                            ? Math.round(summary.estimatedOutputBytes)
                                            : null,
                                    partitionSpec.apply(entry.getKey()));
                        })
                .toArray(InternalRow[]::new);
    }

    private static Function<BinaryRow, MapData> partitionSpecConverter(RowType partitionType) {
        GenericArrayData keys =
                new GenericArrayData(
                        partitionType.getFieldNames().stream()
                                .map(UTF8String::fromString)
                                .toArray());
        List<DataType> fieldTypes = partitionType.getFieldTypes();
        FieldGetter[] getters = InternalRowUtils.createFieldGetters(fieldTypes);
        List<Function<Object, UTF8String>> converters =
                fieldTypes.stream()
                        .map(PlanCompactionProcedure::partitionValueConverter)
                        .collect(Collectors.toList());
        return partition -> {
            UTF8String[] values = new UTF8String[getters.length];
            for (int i = 0; i < getters.length; i++) {
                Object value = getters[i].getFieldOrNull(partition);
                if (value != null) {
                    values[i] = converters.get(i).apply(value);
                }
            }
            return new ArrayBasedMapData(keys, new GenericArrayData(values));
        };
    }

    private static Function<Object, UTF8String> partitionValueConverter(DataType type) {
        switch (type.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
                return value -> UTF8String.fromString(StringUtils.byteToHexString((byte[]) value));
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return value -> {
                    Timestamp timestamp = (Timestamp) value;
                    Instant instant =
                            Instant.ofEpochMilli(timestamp.getMillisecond())
                                    .plusNanos(timestamp.getNanoOfMillisecond());
                    return UTF8String.fromString(instant.toString());
                };
            default:
                @SuppressWarnings("unchecked")
                CastExecutor<Object, BinaryString> cast =
                        (CastExecutor<Object, BinaryString>) CastExecutors.resolveToString(type);
                return value -> DataConverter.fromPaimon(cast.cast(value));
        }
    }

    private static class PartitionSummary {
        private long taskCount;
        private long inputFileCount;
        private long inputBytes;
        private long estimatedOutputFileCount;
        private double estimatedOutputBytes;

        private void addInputs(List<DataFileMeta> files) {
            taskCount++;
            inputFileCount += files.size();
            for (DataFileMeta file : files) {
                inputBytes += file.fileSize();
            }
        }

        private void addTask(
                AppendCompactTask task, UnawareBucketCompactionPlan plan, long targetFileSize) {
            addInputs(task.compactBefore());
            double taskOutputBytes = 0;
            boolean hasRemainingRows = false;
            for (DataFileMeta file : task.compactBefore()) {
                long rowCount = file.rowCount();
                if (rowCount == 0) {
                    continue;
                }
                long remainingRows =
                        rowCount - plan.deletedRowCount(task.partition(), file.fileName());
                if (remainingRows > 0) {
                    hasRemainingRows = true;
                    taskOutputBytes += file.fileSize() * (double) remainingRows / rowCount;
                }
            }
            estimatedOutputBytes += taskOutputBytes;
            if (hasRemainingRows) {
                estimatedOutputFileCount +=
                        Math.max(1L, (long) Math.ceil(taskOutputBytes / targetFileSize));
            }
        }
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<PlanCompactionProcedure>() {
            @Override
            public PlanCompactionProcedure doBuild() {
                return new PlanCompactionProcedure(tableCatalog());
            }
        };
    }
}
