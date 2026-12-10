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
import org.apache.paimon.CoreOptions.OrderType;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.append.AppendCompactCoordinator;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.append.cluster.IncrementalClusterManager;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTask;
import org.apache.paimon.compact.CompactUnit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.partition.PartitionValuesTimeExpireStrategy;
import org.apache.paimon.spark.SparkUtils;
import org.apache.paimon.spark.commands.DataEvolutionCompactMergeConflictRewriter;
import org.apache.paimon.spark.commands.PaimonSparkWriter;
import org.apache.paimon.spark.sort.TableSorter;
import org.apache.paimon.spark.util.ScanPlanHelper$;
import org.apache.paimon.spark.utils.SparkProcedureUtils;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.AppendCompactTaskSerializer;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.ParameterUtils;
import org.apache.paimon.utils.ProcedureUtils;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.TimeUtils;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.PaimonUtils;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.util.MapData;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import scala.collection.JavaConverters;
import scala.collection.Seq;

import static org.apache.paimon.CoreOptions.createCommitUser;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.spark.utils.SparkProcedureUtils.readParallelism;
import static org.apache.paimon.table.sink.BatchWriteBuilder.COMMIT_IDENTIFIER;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.ExceptionUtils.rethrow;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.spark.sql.types.DataTypes.StringType;

/**
 * Compact procedure. Usage:
 *
 * <pre><code>
 *  CALL sys.compact(
 *      table => 'tableId',
 *      [partitions => 'p1=0,p2=0;p1=0,p2=1'],
 *      [order_strategy => 'xxx'],
 *      [order_by => 'xxx'],
 *      [where => 'p1>0'],
 *      [buckets => '0-99,200-299'])
 *
 *  -- Buckets support a single id, comma-separated ids, and closed ranges.
 *  CALL sys.compact(table => 'tableId', compact_strategy => 'full', buckets => '0-99,200-299')
 * </code></pre>
 */
public class CompactProcedure extends BaseProcedure {

    private static final Logger LOG = LoggerFactory.getLogger(CompactProcedure.class);

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("table", StringType),
                ProcedureParameter.optional("partitions", StringType),
                ProcedureParameter.optional("compact_strategy", StringType),
                ProcedureParameter.optional("order_strategy", StringType),
                ProcedureParameter.optional("order_by", StringType),
                ProcedureParameter.optional("where", StringType),
                ProcedureParameter.optional("options", StringType),
                ProcedureParameter.optional("partition_idle_time", StringType),
                ProcedureParameter.optional("buckets", StringType),
                ProcedureParameter.optional(
                        "options_map", DataTypes.createMapType(StringType, StringType)),
            };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("result", DataTypes.BooleanType, true, Metadata.empty())
                    });

    private static final String MINOR = "minor";
    private static final String FULL = "full";

    protected CompactProcedure(TableCatalog tableCatalog) {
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
        String compactStrategy = blank(args, 2) ? null : args.getString(2);
        String sortType = blank(args, 3) ? OrderType.NONE.name() : args.getString(3);
        List<String> sortColumns =
                blank(args, 4)
                        ? Collections.emptyList()
                        : Arrays.asList(args.getString(4).split(","));
        String where = blank(args, 5) ? null : args.getString(5);
        String options = args.isNullAt(6) ? null : args.getString(6);
        Duration partitionIdleTime =
                blank(args, 7) ? null : TimeUtils.parseDuration(args.getString(7));
        String buckets = blank(args, 8) ? null : args.getString(8);
        MapData optionsMap = args.isNullAt(9) ? null : args.getMap(9);
        if (OrderType.NONE.name().equals(sortType) && !sortColumns.isEmpty()) {
            throw new IllegalArgumentException(
                    "order_strategy \"none\" cannot work with order_by columns.");
        }
        if (partitionIdleTime != null && (!OrderType.NONE.name().equals(sortType))) {
            throw new IllegalArgumentException(
                    "sort compact do not support 'partition_idle_time'.");
        }

        if (!(compactStrategy == null
                || compactStrategy.equalsIgnoreCase(FULL)
                || compactStrategy.equalsIgnoreCase(MINOR))) {
            throw new IllegalArgumentException(
                    String.format(
                            "The compact strategy only supports 'full' or 'minor', but '%s' is configured.",
                            compactStrategy));
        }

        checkArgument(
                partitions == null || where == null,
                "partitions and where cannot be used together.");
        return modifySparkTable(
                tableIdent,
                sparkTable -> {
                    org.apache.paimon.table.Table t = sparkTable.getTable();
                    checkArgument(t instanceof FileStoreTable);
                    FileStoreTable table = (FileStoreTable) t;
                    CoreOptions coreOptions = table.coreOptions();
                    checkArgument(
                            sortColumns.stream().noneMatch(table.partitionKeys()::contains),
                            "order_by should not contain partition cols, because it is meaningless, your order_by cols are %s, and partition cols are %s",
                            sortColumns,
                            table.partitionKeys());
                    DataSourceV2Relation relation = createRelation(tableIdent, sparkTable);
                    PartitionPredicate partitionPredicate;
                    if (partitions != null) {
                        partitionPredicate =
                                SparkProcedureUtils.convertPartitionsToPartitionPredicate(
                                        partitions, table, spark());
                    } else {
                        partitionPredicate =
                                SparkProcedureUtils.convertToPartitionPredicate(
                                        where,
                                        table.schema().logicalPartitionType(),
                                        spark(),
                                        relation);
                    }
                    table = table.copy(compactOptions(options, optionsMap));
                    if (coreOptions.clusteringIncrementalEnabled()
                            && (!OrderType.NONE.name().equals(sortType))) {
                        throw new IllegalArgumentException(
                                "The table has enabled incremental clustering, do not support sort compact.");
                    }

                    InternalRow internalRow =
                            newInternalRow(
                                    execute(
                                            table,
                                            compactStrategy,
                                            sortType,
                                            sortColumns,
                                            relation,
                                            partitionPredicate,
                                            partitionIdleTime,
                                            buckets));
                    return new InternalRow[] {internalRow};
                });
    }

    @Override
    public String description() {
        return "This procedure execute compact action on paimon table.";
    }

    static Map<String, String> compactOptions(
            @Nullable String options, @Nullable MapData optionsMap) {
        HashMap<String, String> dynamicOptions = new HashMap<>();
        ProcedureUtils.putIfNotEmpty(dynamicOptions, CoreOptions.WRITE_ONLY.key(), "false");
        ProcedureUtils.putAllOptions(dynamicOptions, options);
        if (optionsMap != null) {
            for (int i = 0; i < optionsMap.numElements(); i++) {
                dynamicOptions.put(
                        optionsMap.keyArray().getUTF8String(i).toString(),
                        optionsMap.valueArray().getUTF8String(i).toString());
            }
        }
        return dynamicOptions;
    }

    static boolean blank(InternalRow args, int index) {
        return args.isNullAt(index) || StringUtils.isNullOrWhitespaceOnly(args.getString(index));
    }

    private boolean execute(
            FileStoreTable table,
            String compactStrategy,
            String sortType,
            List<String> sortColumns,
            DataSourceV2Relation relation,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            @Nullable String buckets) {
        BucketMode bucketMode = table.bucketMode();
        OrderType orderType = OrderType.of(sortType);
        final Set<Integer> bucketSet;
        if (buckets == null) {
            bucketSet = null;
        } else {
            checkArgument(
                    bucketMode == BucketMode.HASH_FIXED,
                    "Specifying buckets is only supported for fixed-bucket tables, but the table bucket mode is %s.",
                    bucketMode);
            checkArgument(
                    orderType == OrderType.NONE,
                    "Specifying buckets is not supported for sort compact.");
            bucketSet =
                    new HashSet<>(
                            ParameterUtils.parseIntegerRanges(
                                    buckets, table.coreOptions().bucket()));
        }

        boolean clusterIncrementalEnabled = table.coreOptions().clusteringIncrementalEnabled();
        if (compactStrategy == null) {
            // make full compact strategy as default for compact.
            // make non-full compact strategy as default for incremental clustering.
            compactStrategy = clusterIncrementalEnabled ? MINOR : FULL;
        }
        boolean fullCompact = compactStrategy.equalsIgnoreCase(FULL);

        long startMillis = System.currentTimeMillis();
        LOG.info(
                "Starting compact on table {}, bucket mode {}, compact strategy {}, order type {}, "
                        + "order by {}, partition filtered {}, partition idle time {}.",
                table.fullName(),
                bucketMode,
                compactStrategy,
                orderType,
                sortColumns.isEmpty() ? "none" : sortColumns,
                partitionPredicate != null,
                partitionIdleTime == null ? "none" : partitionIdleTime);

        if (orderType.equals(OrderType.NONE)) {
            JavaSparkContext javaSparkContext = new JavaSparkContext(spark().sparkContext());
            switch (bucketMode) {
                case HASH_FIXED:
                case HASH_DYNAMIC:
                    compactAwareBucketTable(
                            table,
                            fullCompact,
                            partitionPredicate,
                            partitionIdleTime,
                            bucketSet,
                            javaSparkContext);
                    break;
                case BUCKET_UNAWARE:
                    if (table.coreOptions().dataEvolutionEnabled()) {
                        compactDataEvolutionTable(
                                table,
                                relation,
                                partitionPredicate,
                                partitionIdleTime,
                                javaSparkContext);
                    } else if (clusterIncrementalEnabled) {
                        clusterIncrementalUnAwareBucketTable(
                                table, partitionPredicate, fullCompact, relation);
                    } else {
                        compactUnAwareBucketTable(
                                table, partitionPredicate, partitionIdleTime, javaSparkContext);
                    }
                    break;
                case POSTPONE_MODE:
                    SparkPostponeCompactProcedure.apply(
                                    table, spark(), partitionPredicate, relation)
                            .execute();
                    break;
                default:
                    throw new UnsupportedOperationException(
                            "Spark compact with " + bucketMode + " is not support yet.");
            }
        } else {
            switch (bucketMode) {
                case BUCKET_UNAWARE:
                    sortCompactUnAwareBucketTable(
                            table, orderType, sortColumns, relation, partitionPredicate);
                    break;
                default:
                    throw new UnsupportedOperationException(
                            "Spark compact with sort_type "
                                    + sortType
                                    + " only support unaware-bucket append-only table yet.");
            }
        }

        LOG.info(
                "Finished compact on table {}, cost {} ms.",
                table.fullName(),
                System.currentTimeMillis() - startMillis);
        return true;
    }

    private void compactAwareBucketTable(
            FileStoreTable table,
            boolean fullCompact,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            @Nullable Set<Integer> bucketSet,
            JavaSparkContext javaSparkContext) {
        SnapshotReader snapshotReader = table.newSnapshotReader();
        if (partitionPredicate != null) {
            snapshotReader.withPartitionFilter(partitionPredicate);
        }
        boolean filterByPartitionIdleTime = partitionIdleTime != null;
        Set<BinaryRow> partitionToBeCompacted =
                getPartitionsToCompact(snapshotReader, partitionIdleTime);
        Predicate<BinaryRow> shouldCompactPartition = nonExpiredPartitionPredicate(table);
        List<Pair<byte[], Integer>> partitionBuckets =
                snapshotReader.bucketEntries().stream()
                        .map(entry -> Pair.of(entry.partition(), entry.bucket()))
                        .distinct()
                        .filter(pair -> bucketSet == null || bucketSet.contains(pair.getRight()))
                        .filter(
                                pair ->
                                        !filterByPartitionIdleTime
                                                || partitionToBeCompacted.contains(pair.getKey()))
                        .filter(pair -> shouldCompactPartition.test(pair.getKey()))
                        .map(
                                p ->
                                        Pair.of(
                                                SerializationUtils.serializeBinaryRow(p.getLeft()),
                                                p.getRight()))
                        .collect(Collectors.toList());

        if (partitionBuckets.isEmpty()) {
            LOG.info(
                    "No partition bucket to compact for table {}, skip this compact job.",
                    table.fullName());
            return;
        }

        int readParallelism = readParallelism(partitionBuckets, spark());
        LOG.info(
                "Starting to compact {} partition buckets of table {} with read parallelism {}.",
                partitionBuckets.size(),
                table.fullName(),
                readParallelism);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        JavaRDD<byte[]> commitMessageJavaRDD =
                javaSparkContext
                        .parallelize(partitionBuckets, readParallelism)
                        .mapPartitions(
                                (FlatMapFunction<Iterator<Pair<byte[], Integer>>, byte[]>)
                                        pairIterator -> {
                                            IOManager ioManager = SparkUtils.createIOManager();
                                            BatchTableWrite write = writeBuilder.newWrite();
                                            write.withIOManager(ioManager);
                                            try {
                                                while (pairIterator.hasNext()) {
                                                    Pair<byte[], Integer> pair =
                                                            pairIterator.next();
                                                    write.compact(
                                                            SerializationUtils.deserializeBinaryRow(
                                                                    pair.getLeft()),
                                                            pair.getRight(),
                                                            fullCompact);
                                                }
                                                CommitMessageSerializer serializer =
                                                        new CommitMessageSerializer();
                                                List<CommitMessage> messages =
                                                        write.prepareCommit();
                                                List<byte[]> serializedMessages =
                                                        new ArrayList<>(messages.size());
                                                for (CommitMessage commitMessage : messages) {
                                                    serializedMessages.add(
                                                            serializer.serialize(commitMessage));
                                                }
                                                return serializedMessages.iterator();
                                            } finally {
                                                write.close();
                                                ioManager.close();
                                            }
                                        });

        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            CommitMessageSerializer serializer = new CommitMessageSerializer();
            List<byte[]> serializedMessages = new ArrayList<>(commitMessageJavaRDD.collect());
            List<CommitMessage> messages =
                    deserializeCommitMessagesAndReleaseSerializedBytes(
                            serializer, serializedMessages);
            commit.commit(messages);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static Predicate<BinaryRow> nonExpiredPartitionPredicate(FileStoreTable table) {
        CoreOptions options = table.coreOptions();
        if (!options.compactionSkipExpiredPartitions()
                || options.partitionExpireTime() == null
                || !CoreOptions.PartitionExpireStrategy.VALUES_TIME
                        .toString()
                        .equals(options.partitionExpireStrategy())) {
            return partition -> true;
        }

        LocalDateTime expireDateTime = LocalDateTime.now().minus(options.partitionExpireTime());
        PartitionValuesTimeExpireStrategy expireStrategy =
                new PartitionValuesTimeExpireStrategy(
                        options, table.schema().logicalPartitionType());
        return partition -> !expireStrategy.isExpired(expireDateTime, partition);
    }

    private void compactUnAwareBucketTable(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext) {
        CoreOptions options = table.coreOptions();
        if (options.compactionMultiBatchEnabled()) {
            if (table.catalogEnvironment().supportsVersionManagement()) {
                // A version-managed catalog can acknowledge a snapshot before its file
                // is readable, and can publish a batch's snapshot file after later ones.
                // Deferred expiration skips unreadable snapshot ids and only guards the
                // last retained one, so a gap in the middle would let EARLIEST move past
                // it and strand the files deleted by the gap snapshot. Single-batch
                // commits once, so its own snapshot is the latest and that guard applies.
                LOG.warn(
                        "Multi-batch compaction requires filesystem-managed snapshots. Falling "
                                + "back to single-batch compaction for table {}.",
                        table.fullName());
            } else {
                compactUnAwareBucketTableInBatches(
                        table, partitionPredicate, partitionIdleTime, javaSparkContext);
                return;
            }
        }

        List<AppendCompactTask> compactionTasks =
                new UnawareBucketCompactionPlan(table, null, partitionPredicate, partitionIdleTime)
                        .tasks();
        if (compactionTasks.isEmpty()) {
            LOG.info(
                    "No append compact task to execute for table {}, skip this compact job.",
                    table.fullName());
            return;
        }
        executeAppendCompactTasks(table, compactionTasks, javaSparkContext, null);
    }

    private void compactUnAwareBucketTableInBatches(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext) {
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            return;
        }

        SnapshotReader snapshotReader = table.newSnapshotReader().withSnapshot(snapshot);
        if (partitionPredicate != null) {
            snapshotReader.withPartitionFilter(partitionPredicate);
        }
        Set<BinaryRow> partitionsToCompact =
                getPartitionsToCompact(snapshotReader, partitionIdleTime);
        AppendCompactCoordinator coordinator =
                AppendCompactCoordinator.forSnapshot(table, snapshot, partitionPredicate);
        AppendCompactCommitState commitState =
                new AppendCompactCommitState(
                        createCommitUser(table.coreOptions().toConfiguration()));
        Throwable failure = null;
        try {
            do {
                List<AppendCompactTask> compactionTasks;
                try {
                    compactionTasks = coordinator.run();
                } catch (EndOfScanException e) {
                    break;
                }
                if (partitionIdleTime != null) {
                    compactionTasks =
                            compactionTasks.stream()
                                    .filter(task -> partitionsToCompact.contains(task.partition()))
                                    .collect(Collectors.toList());
                }
                if (!compactionTasks.isEmpty()) {
                    executeAppendCompactTasks(
                            table, compactionTasks, javaSparkContext, commitState);
                }
            } while (coordinator.batchRemainFiles());

            if (!commitState.snapshotPublished) {
                LOG.info(
                        "No append compaction snapshot was published for table {}, skip deferred expiration.",
                        table.fullName());
            }
        } catch (RuntimeException | Error e) {
            failure = e;
            throw e;
        } finally {
            // Defer expiration until all scanning and rewriting in this invocation has ended.
            // Skip it when any batch's commit did not return normally: the outcome is unknown in
            // both directions, and the last published version may still reference the input files,
            // so expiring them would corrupt external readers.
            if (commitState.snapshotPublished && !commitState.publicationIncomplete) {
                try (TableCommitImpl commit = table.newCommit(commitState.commitUser)) {
                    commit.expire(COMMIT_IDENTIFIER);
                } catch (Throwable cleanupFailure) {
                    if (failure == null) {
                        rethrow(cleanupFailure);
                    } else if (failure != cleanupFailure) {
                        failure.addSuppressed(cleanupFailure);
                    }
                }
            } else if (commitState.publicationIncomplete) {
                // Logged here rather than after the batch loop: publicationIncomplete is only set
                // when a batch's commit throws, which always unwinds past the batch loop.
                LOG.info(
                        "Skipping deferred expiration for table {} because a batch commit did not "
                                + "complete normally; files referenced by the last published version "
                                + "are retained.",
                        table.fullName());
            }
        }
    }

    private void executeAppendCompactTasks(
            FileStoreTable table,
            List<AppendCompactTask> compactionTasks,
            JavaSparkContext javaSparkContext,
            @Nullable AppendCompactCommitState commitState) {
        AppendCompactTaskSerializer serializer = new AppendCompactTaskSerializer();
        List<byte[]> serializedTasks = new ArrayList<>();
        try {
            for (AppendCompactTask compactionTask : compactionTasks) {
                serializedTasks.add(serializer.serialize(compactionTask));
            }
        } catch (IOException e) {
            throw new RuntimeException("serialize compaction task failed");
        }

        int readParallelism = readParallelism(serializedTasks, spark());
        LOG.info(
                "Starting to execute {} append compact tasks of table {} with read parallelism {}.",
                serializedTasks.size(),
                table.fullName(),
                readParallelism);
        String commitUser =
                commitState == null
                        ? createCommitUser(table.coreOptions().toConfiguration())
                        : commitState.commitUser;
        // Allocate once per batch; retries inside the committer must reuse this identifier.
        long commitIdentifier =
                commitState == null ? COMMIT_IDENTIFIER : commitState.nextCommitIdentifier++;
        JavaRDD<byte[]> commitMessageJavaRDD =
                javaSparkContext
                        .parallelize(serializedTasks, readParallelism)
                        .mapPartitions(
                                (FlatMapFunction<Iterator<byte[]>, byte[]>)
                                        taskIterator -> {
                                            BaseAppendFileStoreWrite write =
                                                    (BaseAppendFileStoreWrite)
                                                            table.store().newWrite(commitUser);
                                            CoreOptions coreOptions = table.coreOptions();
                                            if (coreOptions.rowTrackingEnabled()) {
                                                write.withWriteType(
                                                        SpecialFields.rowTypeWithRowTracking(
                                                                table.rowType()));
                                            }
                                            AppendCompactTaskSerializer ser =
                                                    new AppendCompactTaskSerializer();
                                            List<byte[]> messages = new ArrayList<>();
                                            try {
                                                CommitMessageSerializer messageSer =
                                                        new CommitMessageSerializer();
                                                while (taskIterator.hasNext()) {
                                                    AppendCompactTask task =
                                                            ser.deserialize(
                                                                    ser.getVersion(),
                                                                    taskIterator.next());
                                                    messages.add(
                                                            messageSer.serialize(
                                                                    task.doCompact(table, write)));
                                                }
                                                return messages.iterator();
                                            } finally {
                                                write.close();
                                            }
                                        });

        try (TableCommitImpl commit =
                table.newCommit(commitUser).expireOnCommit(commitState == null)) {
            CommitMessageSerializer messageSerializerser = new CommitMessageSerializer();
            List<byte[]> serializedMessages = new ArrayList<>(commitMessageJavaRDD.collect());
            List<CommitMessage> messages =
                    deserializeCommitMessagesAndReleaseSerializedBytes(
                            messageSerializerser, serializedMessages);
            if (commitState == null) {
                commit.commit(messages);
            } else {
                boolean committed = false;
                try {
                    commit.commitBatch(commitIdentifier, messages);
                    committed = true;
                } finally {
                    // A batch that does not return normally leaves the outcome unknown in both
                    // directions: the snapshot can be durable even when a post-commit callback
                    // (e.g. external catalog publication) fails, and the publisher can fail after
                    // the snapshot file is already written (RenamingSnapshotCommit updates the
                    // LATEST hint only after writing the file) while lastCommittedSnapshotId()
                    // still reports nothing. Neither a recorded id nor its absence proves the
                    // external publication completed, so any failed batch must block expiration.
                    boolean published =
                            commit.lastCommittedSnapshotId() >= Snapshot.FIRST_SNAPSHOT_ID;
                    commitState.snapshotPublished |= published;
                    if (!committed) {
                        commitState.publicationIncomplete = true;
                    }
                }
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static class AppendCompactCommitState {

        private final String commitUser;
        private long nextCommitIdentifier;
        private boolean snapshotPublished;
        private boolean publicationIncomplete;

        private AppendCompactCommitState(String commitUser) {
            this.commitUser = commitUser;
        }
    }

    private void compactDataEvolutionTable(
            FileStoreTable table,
            DataSourceV2Relation relation,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext) {
        executeDataEvolutionCompaction(
                table, relation, partitionPredicate, partitionIdleTime, javaSparkContext, spark());
    }

    static void executeDataEvolutionCompaction(
            FileStoreTable table,
            DataSourceV2Relation relation,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext,
            SparkSession sparkSession) {
        executeDataEvolutionCompaction(
                table,
                relation,
                partitionPredicate,
                partitionIdleTime,
                javaSparkContext,
                sparkSession,
                null,
                commit -> {});
    }

    static void executeDataEvolutionCompaction(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext,
            SparkSession sparkSession) {
        executeDataEvolutionCompaction(
                table,
                null,
                partitionPredicate,
                partitionIdleTime,
                javaSparkContext,
                sparkSession,
                null,
                commit -> {});
    }

    static void executeDataEvolutionCompaction(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext,
            SparkSession sparkSession,
            @Nullable Integer candidateFilesPerBatch) {
        executeDataEvolutionCompaction(
                table,
                null,
                partitionPredicate,
                partitionIdleTime,
                javaSparkContext,
                sparkSession,
                candidateFilesPerBatch,
                commit -> {});
    }

    static void executeDataEvolutionCompaction(
            FileStoreTable table,
            @Nullable DataSourceV2Relation relation,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime,
            JavaSparkContext javaSparkContext,
            SparkSession sparkSession,
            @Nullable Integer candidateFilesPerBatch,
            DataEvolutionRewriteExecutor.CommitConfigurer commitConfigurer) {
        DataEvolutionCompactCoordinator.validateOptions(table.coreOptions());
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            LOG.info("Table {} has no snapshot yet, skip this compact job.", table.fullName());
            return;
        }
        AtomicReference<DataEvolutionCompactCoordinator> coordinatorRef = new AtomicReference<>();
        Set<String> completedNormalFiles = new HashSet<>();
        Set<String> completedVectorFiles = new HashSet<>();
        Function<Snapshot, DataEvolutionRewriteExecutor.PlanResult> taskPlanner =
                planningSnapshot -> {
                    DataEvolutionCompactCoordinator coordinator = coordinatorRef.get();
                    if (coordinator == null
                            || coordinator.snapshot().id() != planningSnapshot.id()) {
                        coordinator =
                                candidateFilesPerBatch == null
                                        ? new DataEvolutionCompactCoordinator(
                                                table,
                                                partitionPredicate,
                                                table.coreOptions().blobCompactionEnabled(),
                                                table.coreOptions().vectorCompactionEnabled(),
                                                planningSnapshot)
                                        : new DataEvolutionCompactCoordinator(
                                                table,
                                                partitionPredicate,
                                                table.coreOptions().blobCompactionEnabled(),
                                                table.coreOptions().vectorCompactionEnabled(),
                                                planningSnapshot,
                                                candidateFilesPerBatch);
                        coordinator
                                .withCompletedNormalFiles(completedNormalFiles)
                                .withCompletedVectorFiles(completedVectorFiles);
                        coordinatorRef.set(coordinator);
                    }
                    List<DataEvolutionCompactTask> tasks =
                            filterIdlePartitions(
                                    coordinator.plan(),
                                    table,
                                    partitionPredicate,
                                    partitionIdleTime);
                    return new DataEvolutionRewriteExecutor.PlanResult(
                            tasks, coordinator.isScanFinished());
                };
        boolean trackNormalFiles = table.coreOptions().dataEvolutionCompactionSplitLargeFiles();
        boolean trackVectorFiles = table.coreOptions().vectorCompactionEnabled();
        Consumer<List<CommitMessage>> commitObserver = null;
        if (trackNormalFiles || trackVectorFiles) {
            commitObserver =
                    messages -> {
                        // Output sizes can still trigger splitting or small-file merging.
                        // Skip bins and vector groups containing only this invocation's outputs.
                        for (CommitMessage message : messages) {
                            for (DataFileMeta file :
                                    ((CommitMessageImpl) message)
                                            .compactIncrement()
                                            .compactAfter()) {
                                if (isVectorStoreFile(file.fileName())) {
                                    if (trackVectorFiles) {
                                        completedVectorFiles.add(file.fileName());
                                    }
                                } else if (trackNormalFiles && !isBlobFile(file.fileName())) {
                                    completedNormalFiles.add(file.fileName());
                                }
                            }
                        }
                    };
        }
        DataEvolutionRewriteExecutor.execute(
                table,
                snapshot,
                taskPlanner,
                javaSparkContext,
                sparkSession,
                commitConfigurer,
                relation == null
                        ? null
                        : new DataEvolutionCompactMergeConflictRewriter(table, relation)::rewrite,
                commitObserver);
    }

    private static List<DataEvolutionCompactTask> filterIdlePartitions(
            List<DataEvolutionCompactTask> tasks,
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            @Nullable Duration partitionIdleTime) {
        if (partitionIdleTime == null) {
            return tasks;
        }
        SnapshotReader snapshotReader = table.newSnapshotReader();
        if (partitionPredicate != null) {
            snapshotReader.withPartitionFilter(partitionPredicate);
        }
        Map<BinaryRow, Long> partitionInfo =
                snapshotReader.partitionEntries().stream()
                        .collect(
                                Collectors.toMap(
                                        PartitionEntry::partition,
                                        PartitionEntry::lastFileCreationTime));
        long historyMilli =
                LocalDateTime.now()
                        .minus(partitionIdleTime)
                        .atZone(ZoneId.systemDefault())
                        .toInstant()
                        .toEpochMilli();
        return tasks.stream()
                .filter(task -> partitionInfo.get(task.partition()) <= historyMilli)
                .collect(Collectors.toList());
    }

    private static List<CommitMessage> deserializeCommitMessagesAndReleaseSerializedBytes(
            CommitMessageSerializer serializer, List<byte[]> serializedMessages)
            throws IOException {
        List<CommitMessage> messages = new ArrayList<>(serializedMessages.size());
        for (int i = 0; i < serializedMessages.size(); i++) {
            byte[] serializedMessage = serializedMessages.set(i, null);
            messages.add(serializer.deserialize(serializer.getVersion(), serializedMessage));
        }
        return messages;
    }

    /** Plans one batch, pinning metadata reads to a snapshot only for previews. */
    static class UnawareBucketCompactionPlan {

        private final AppendCompactCoordinator coordinator;
        private final List<AppendCompactTask> tasks;

        UnawareBucketCompactionPlan(
                FileStoreTable table,
                @Nullable Snapshot previewSnapshot,
                @Nullable PartitionPredicate partitionPredicate,
                @Nullable Duration partitionIdleTime) {
            coordinator =
                    previewSnapshot == null
                            ? new AppendCompactCoordinator(table, false, partitionPredicate)
                            : AppendCompactCoordinator.forSnapshot(
                                    table, previewSnapshot, partitionPredicate);
            List<AppendCompactTask> plannedTasks;
            try {
                plannedTasks = coordinator.run();
            } catch (EndOfScanException e) {
                plannedTasks = Collections.emptyList();
            }
            if (partitionIdleTime != null && !plannedTasks.isEmpty()) {
                // Execution must see writes that arrived while the coordinator was planning.
                SnapshotReader reader = table.newSnapshotReader();
                if (previewSnapshot != null) {
                    reader.withSnapshot(previewSnapshot);
                }
                if (partitionPredicate != null) {
                    reader.withPartitionFilter(partitionPredicate);
                }
                List<PartitionEntry> partitionEntries = reader.partitionEntries();
                long cutoff = partitionIdleCutoff(partitionIdleTime);
                Set<BinaryRow> idlePartitions = filterIdlePartitions(partitionEntries, cutoff);
                plannedTasks =
                        plannedTasks.stream()
                                .filter(task -> idlePartitions.contains(task.partition()))
                                .collect(Collectors.toList());
            }
            tasks = plannedTasks;
        }

        List<AppendCompactTask> tasks() {
            return tasks;
        }

        long deletedRowCount(BinaryRow partition, String fileName) {
            return coordinator.deletedRowCount(partition, fileName);
        }
    }

    static Set<BinaryRow> getPartitionsToCompact(
            SnapshotReader snapshotReader, @Nullable Duration partitionIdleTime) {
        if (partitionIdleTime == null) {
            return Collections.emptySet();
        }
        long cutoff = partitionIdleCutoff(partitionIdleTime);
        return filterIdlePartitions(snapshotReader.partitionEntries(), cutoff);
    }

    private static long partitionIdleCutoff(Duration idleTime) {
        return LocalDateTime.now()
                .minus(idleTime)
                .atZone(ZoneId.systemDefault())
                .toInstant()
                .toEpochMilli();
    }

    private static Set<BinaryRow> filterIdlePartitions(
            List<PartitionEntry> partitionEntries, long cutoff) {
        return partitionEntries.stream()
                .filter(partition -> partition.lastFileCreationTime() <= cutoff)
                .map(PartitionEntry::partition)
                .collect(Collectors.toSet());
    }

    private void sortCompactUnAwareBucketTable(
            FileStoreTable table,
            OrderType orderType,
            List<String> sortColumns,
            DataSourceV2Relation relation,
            @Nullable PartitionPredicate partitionPredicate) {
        if (table.coreOptions().dataEvolutionEnabled()) {
            throw new UnsupportedOperationException("Data Evolution table cannot be sorted!");
        }
        SnapshotReader snapshotReader = table.newSnapshotReader();
        if (partitionPredicate != null) {
            snapshotReader.withPartitionFilter(partitionPredicate);
        }
        sortAndOverwrite(table, orderType, sortColumns, relation, snapshotReader.read());
    }

    @VisibleForTesting
    void sortAndOverwrite(
            FileStoreTable table,
            OrderType orderType,
            List<String> sortColumns,
            DataSourceV2Relation relation,
            SnapshotReader.Plan plan) {
        Map<BinaryRow, DataSplit[]> packedSplits = packForSort(plan.dataSplits());
        // Build the sorter before the emptiness check on purpose: its constructor validates the
        // order columns, and that validation must keep failing fast even for an empty table.
        TableSorter sorter = TableSorter.getSorter(table, orderType, sortColumns);
        if (packedSplits.isEmpty()) {
            LOG.info(
                    "No data split to sort compact for table {}, skip this compact job.",
                    table.fullName());
            return;
        }
        LOG.info(
                "Starting to sort compact {} partitions of table {}, order type {}, order by {}.",
                packedSplits.size(),
                table.fullName(),
                orderType,
                sortColumns);
        Dataset<Row> datasetForWrite =
                packedSplits.values().stream()
                        .map(
                                split -> {
                                    Dataset<Row> dataset =
                                            PaimonUtils.createDataset(
                                                    spark(),
                                                    ScanPlanHelper$.MODULE$.createNewScanPlan(
                                                            split, relation));
                                    return sorter.sort(dataset);
                                })
                        .reduce(Dataset::union)
                        .orElse(null);
        if (datasetForWrite != null) {
            // The dynamic partition overwrite below replaces every file of the touched partitions
            // in the snapshot it commits on. Files appended by others after the scanned snapshot
            // are not in the rewritten data and would be silently dropped, so use strict mode to
            // fail the commit instead. Strict mode is forced because the check is skipped when it
            // is disabled.
            Map<String, String> commitOptions = new HashMap<>();
            commitOptions.put(
                    CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(), String.valueOf(plan.snapshotId()));
            commitOptions.put(CoreOptions.COMMIT_STRICT_MODE_ENABLED.key(), "true");
            FileStoreTable writeTable = table.copyWithoutTimeTravel(commitOptions);
            PaimonSparkWriter writer = PaimonSparkWriter.apply(writeTable);
            // Use dynamic partition overwrite
            writer.withOverwrite();
            writer.commit(writer.write(datasetForWrite));
        }
    }

    private void clusterIncrementalUnAwareBucketTable(
            FileStoreTable table,
            @Nullable PartitionPredicate partitionPredicate,
            boolean fullCompaction,
            DataSourceV2Relation relation) {
        IncrementalClusterManager incrementalClusterManager =
                new IncrementalClusterManager(table, partitionPredicate);
        Map<BinaryRow, CompactUnit> compactUnits =
                incrementalClusterManager.createCompactUnits(fullCompaction);
        LOG.info(
                "Planned {} compact units to incrementally cluster for table {}, full compaction {}.",
                compactUnits.size(),
                table.fullName(),
                fullCompaction);

        Map<BinaryRow, Pair<List<DataSplit>, CommitMessage>> partitionSplits =
                incrementalClusterManager.toSplitsAndRewriteDvFiles(compactUnits);

        // sort in partition
        TableSorter sorter =
                TableSorter.getSorter(
                        table,
                        incrementalClusterManager.clusterCurve(),
                        incrementalClusterManager.clusterKeys());
        CoreOptions.ClusteringIncrementalMode mode =
                incrementalClusterManager.clusteringIncrementalMode();
        LOG.info(
                "Start to sort in partition for table {}, cluster curve is {}, cluster keys is {}, "
                        + "incremental mode is {}",
                table.fullName(),
                incrementalClusterManager.clusterCurve(),
                incrementalClusterManager.clusterKeys(),
                mode);

        Dataset<Row> datasetForWrite =
                partitionSplits.values().stream()
                        .map(Pair::getKey)
                        .map(
                                splits -> {
                                    Dataset<Row> dataset =
                                            PaimonUtils.createDataset(
                                                    spark(),
                                                    ScanPlanHelper$.MODULE$.createNewScanPlan(
                                                            splits.toArray(new DataSplit[0]),
                                                            relation));
                                    // Use sortLocal() for LOCAL_SORT, sort() for GLOBAL_SORT
                                    if (mode == CoreOptions.ClusteringIncrementalMode.LOCAL_SORT) {
                                        return sorter.sortLocal(dataset);
                                    } else {
                                        return sorter.sort(dataset);
                                    }
                                })
                        .reduce(Dataset::union)
                        .orElse(null);
        if (datasetForWrite != null) {
            // set to write only to prevent invoking compaction
            // do not use overwrite, we don't need to overwrite the whole partition
            PaimonSparkWriter writer = PaimonSparkWriter.apply(table).writeOnly();
            Seq<CommitMessage> commitMessages = writer.write(datasetForWrite);
            if (LOG.isDebugEnabled()) {
                LOG.debug("Commit messages after writing:{}", commitMessages);
            }

            // re-organize the commit messages to generate the compact messages
            Map<BinaryRow, List<DataFileMeta>> partitionClustered = new HashMap<>();
            for (CommitMessage commitMessage : JavaConverters.seqAsJavaList(commitMessages)) {
                checkArgument(commitMessage.bucket() == 0);
                partitionClustered
                        .computeIfAbsent(commitMessage.partition(), k -> new ArrayList<>())
                        .addAll(((CommitMessageImpl) commitMessage).newFilesIncrement().newFiles());
            }

            List<CommitMessage> clusterMessages = new ArrayList<>();
            for (Map.Entry<BinaryRow, List<DataFileMeta>> entry : partitionClustered.entrySet()) {
                BinaryRow partition = entry.getKey();
                CommitMessageImpl dvCommitMessage =
                        (CommitMessageImpl) partitionSplits.get(partition).getValue();
                List<DataFileMeta> clusterBefore = compactUnits.get(partition).files();
                // upgrade the clustered file to outputLevel
                List<DataFileMeta> clusterAfter =
                        IncrementalClusterManager.upgrade(
                                entry.getValue(), compactUnits.get(partition).outputLevel());
                LOG.info(
                        "Partition {}: upgrade file level to {}",
                        partition,
                        compactUnits.get(partition).outputLevel());

                List<IndexFileMeta> newIndexFiles = new ArrayList<>();
                List<IndexFileMeta> deletedIndexFiles = new ArrayList<>();
                if (dvCommitMessage != null) {
                    newIndexFiles = dvCommitMessage.compactIncrement().newIndexFiles();
                    deletedIndexFiles = dvCommitMessage.compactIncrement().deletedIndexFiles();
                }

                // get the dv index messages
                CompactIncrement compactIncrement =
                        new CompactIncrement(
                                clusterBefore,
                                clusterAfter,
                                Collections.emptyList(),
                                newIndexFiles,
                                deletedIndexFiles);
                clusterMessages.add(
                        new CommitMessageImpl(
                                partition,
                                // bucket 0 is bucket for unaware-bucket table
                                // for compatibility with the old design
                                0,
                                table.coreOptions().bucket(),
                                DataIncrement.emptyIncrement(),
                                compactIncrement));
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("Commit messages after reorganizing:{}", clusterMessages);
            }

            writer.commit(JavaConverters.asScalaBuffer(clusterMessages).toSeq());
        } else {
            LOG.info(
                    "No data split to incrementally cluster for table {}, skip this compact job.",
                    table.fullName());
        }
    }

    private Map<BinaryRow, DataSplit[]> packForSort(List<DataSplit> dataSplits) {
        // Make a single partition as a compact group
        return dataSplits.stream()
                .collect(
                        Collectors.groupingBy(
                                DataSplit::partition,
                                Collectors.collectingAndThen(
                                        Collectors.toList(),
                                        list -> list.toArray(new DataSplit[0]))));
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<CompactProcedure>() {
            @Override
            public CompactProcedure doBuild() {
                return new CompactProcedure(tableCatalog());
            }
        };
    }
}
