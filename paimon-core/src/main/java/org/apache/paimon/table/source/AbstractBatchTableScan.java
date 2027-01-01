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

package org.apache.paimon.table.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.SortValue;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.source.snapshot.FullStartingScanner;
import org.apache.paimon.table.source.snapshot.IncrementalDeltaStartingScanner;
import org.apache.paimon.table.source.snapshot.IncrementalDiffStartingScanner;
import org.apache.paimon.table.source.snapshot.ReadPlanStartingScanner;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.StartingScanner;
import org.apache.paimon.table.source.snapshot.StartingScanner.ScannedResult;
import org.apache.paimon.table.source.snapshot.StaticFromSnapshotStartingScanner;
import org.apache.paimon.tag.BatchReadTagCreator;
import org.apache.paimon.types.DataType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static org.apache.paimon.table.source.PushDownUtils.minmaxAvailable;

/** Base {@link TableScan} implementation for batch planning. */
public abstract class AbstractBatchTableScan extends AbstractDataTableScan {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractBatchTableScan.class);

    private StartingScanner startingScanner;
    private boolean hasNext;

    private Long pushDownLimit;
    private TopN topN;

    /** Shard index and count which are not pushed down yet. */
    @Nullable private Pair<Integer, Integer> pendingShard;

    @Nullable private String readProtectionTagName;
    @Nullable private String startReadProtectionTag;

    protected AbstractBatchTableScan(
            TableSchema schema,
            SchemaManager schemaManager,
            CoreOptions options,
            SnapshotReader snapshotReader,
            TableQueryAuth queryAuth) {
        super(schema, schemaManager, options, snapshotReader, queryAuth);

        this.hasNext = true;
        if (!schema.primaryKeys().isEmpty() && options.batchScanSkipLevel0()) {
            // Incremental scans read the delta or changelog files of historical snapshots, which
            // are always recorded at level 0. Skipping level 0 would drop all of their input.
            if (options.toConfiguration()
                            .get(CoreOptions.BATCH_SCAN_MODE)
                            .equals(CoreOptions.BatchScanMode.NONE)
                    && options.startupMode() != CoreOptions.StartupMode.INCREMENTAL
                    && options.startupMode() != CoreOptions.StartupMode.LATEST_DELTA) {
                snapshotReader.withLevelFilter(level -> level > 0).enableValueFilter();
            }
        }
        if (options.bucket() == BucketMode.POSTPONE_BUCKET) {
            snapshotReader.onlyReadRealBuckets();
        }
        Integer scanBucket = options.scanBucket();
        if (scanBucket != null) {
            snapshotReader.withBucket(scanBucket);
        }
    }

    @Override
    public InnerTableScan withFilter(Predicate predicate) {
        super.withFilter(predicate);
        return this;
    }

    @Override
    public InnerTableScan withLimit(long limit) {
        // Record it; applyPushDownLimit pushes the file-store limit only when safe.
        this.pushDownLimit = limit;
        return this;
    }

    @Override
    public InnerTableScan withTopN(TopN topN) {
        this.topN = topN;
        return this;
    }

    /** Selects the snapshot for a single-snapshot scan before planning its data splits. */
    @Nullable
    public Snapshot prepareSnapshot() {
        StartingScanner scanner = startingScanner();
        if (!(scanner instanceof ReadPlanStartingScanner)) {
            return null;
        }

        SnapshotReader configured = ((ReadPlanStartingScanner) scanner).prepareRead(snapshotReader);
        return configured == null ? null : configured.specifiedSnapshot();
    }

    /** Uses an already resolved snapshot for a full batch read. */
    public void withStartingSnapshot(Snapshot snapshot) {
        startingScanner = new FullStartingScanner(snapshotReader.snapshotManager(), snapshot);
    }

    @Override
    protected final TableScan.Plan planWithoutAuth() {
        if (!hasNext) {
            throw new EndOfScanException();
        }
        hasNext = false;

        Plan preProcessedPlan = preProcessPlan();
        if (preProcessedPlan != null) {
            return preProcessedPlan;
        }

        StartingScanner scanner = startingScanner();

        StartingScanner.Result result;
        // A DE comparison can discard whole candidate splits, even with no user filter.
        if (options().dataEvolutionEnabled() && scanner instanceof IncrementalDiffStartingScanner) {
            result = scanner.scan(snapshotReader);
            return postProcessPlan(DataFilePlan.fromResult(result));
        }

        Optional<StartingScanner.Result> pushed = applyPushDownLimit();
        if (pushed.isPresent()) {
            result = pushed.get();
        } else {
            pushed = applyPushDownTopN();
            result = pushed.orElseGet(() -> scanner.scan(snapshotReader));
        }

        if (result instanceof ScannedResult) {
            maybeCreateReadProtectionTag(((ScannedResult) result).currentSnapshotId());
        }

        return postProcessPlan(DataFilePlan.fromResult(result));
    }

    @Override
    protected void protectDiffSnapshots(Plan plan) {
        if (!(startingScanner instanceof IncrementalDiffStartingScanner)
                || !options().dataEvolutionEnabled()
                || !(plan instanceof SnapshotReader.Plan)) {
            return;
        }
        Duration retention = options().scanPlanAutoTagTimeRetained();
        if (retention != null) {
            IncrementalDiffStartingScanner diff = (IncrementalDiffStartingScanner) startingScanner;
            SnapshotManager sm = snapshotReader.snapshotManager();
            BatchReadTagCreator creator =
                    new BatchReadTagCreator(
                            new TagManager(sm.fileIO(), sm.tablePath(), sm.branch()),
                            sm,
                            retention);
            readProtectionTagName = creator.createReadTag(diff.end());
            if (plan.splits().stream().anyMatch(RowDiffSplit.class::isInstance)) {
                startReadProtectionTag = creator.createReadTag(diff.start());
            }
        }
    }

    @Nullable
    protected Plan preProcessPlan() {
        return null;
    }

    protected Plan postProcessPlan(Plan plan) {
        return plan;
    }

    @Override
    public List<PartitionEntry> listPartitionEntries() {
        // partition listing bypasses plan(), so apply the rules here too: without the row filter
        // it would report partitions the caller cannot read, and pushing a filter on a masked
        // column against raw partition values would drop partitions the query matches
        applyAuthRules();
        return startingScanner().scanPartitions(snapshotReader);
    }

    @Override
    public List<BinaryRow> topNPartitions(int num, int partitionFieldCount) {
        return PartitionTopNUtils.topNFileStorePartitions(
                listPartitionEntries(), schema.logicalPartitionType(), num, partitionFieldCount);
    }

    /** Whether the resolved starting scanner implements an incremental DIFF. */
    public boolean usesSnapshotDiff() {
        StartingScanner scanner = startingScanner();
        return scanner instanceof IncrementalDiffStartingScanner
                // A timestamp DIFF starting before snapshot 1 reads the end snapshot directly.
                || (scanner instanceof StaticFromSnapshotStartingScanner
                        && options().startupMode() == CoreOptions.StartupMode.INCREMENTAL);
    }

    private StartingScanner startingScanner() {
        if (startingScanner == null) {
            startingScanner = createStartingScanner(false);
        }
        if (pendingShard != null) {
            applyShard(pendingShard.getLeft(), pendingShard.getRight());
            pendingShard = null;
        }
        return startingScanner;
    }

    private void applyShard(int shard, int numShards) {
        if (needsAllVersions(startingScanner)) {
            // all versions of a key are in the same bucket
            snapshotReader.withBucketFilter(bucket -> Math.floorMod(bucket, numShards) == shard);
        } else {
            snapshotReader.withShard(shard, numShards);
        }
    }

    /** Whether the reader has to merge or compare the versions of a key in different files. */
    private boolean needsAllVersions(StartingScanner scanner) {
        if (scanner instanceof IncrementalDiffStartingScanner) {
            return true;
        }
        // records in delta and changelog files are returned as they are
        return options().deletionVectorsEnabled()
                && options().deletionVectorsMergeOnRead()
                && !(scanner instanceof IncrementalDeltaStartingScanner);
    }

    private Optional<StartingScanner.Result> applyPushDownLimit() {
        // A read-time filter (WHERE or auth) drops rows after scanning, so only push the limit down
        // when neither is present.
        if (pushDownLimit == null
                || snapshotReader.hasNonPartitionFilter()
                || authHasNonPartitionFilter) {
            return Optional.empty();
        }
        snapshotReader.withLimit(pushDownLimit);

        StartingScanner.Result result = startingScanner.scan(snapshotReader);
        if (!(result instanceof ScannedResult)) {
            return Optional.of(result);
        }

        long scannedRowCount = 0;
        SnapshotReader.Plan plan = ((ScannedResult) result).plan();
        List<Split> splits = plan.splits();
        if (splits.isEmpty()) {
            return Optional.of(result);
        }

        LOG.info("Applying limit pushdown. Original splits count: {}", splits.size());
        List<Split> limitedSplits = new ArrayList<>();
        for (Split split : splits) {
            OptionalLong mergedRowCount = split.mergedRowCount();
            if (mergedRowCount.isPresent()) {
                limitedSplits.add(split);
                long splitRowCount = mergedRowCount.getAsLong();
                if (scannedRowCount >= pushDownLimit - splitRowCount) {
                    SnapshotReader.Plan newPlan =
                            new PlanImpl(
                                    plan.watermark(),
                                    plan.snapshotId(),
                                    plan.snapshot(),
                                    limitedSplits);
                    LOG.info(
                            "Limit pushdown applied successfully. Original splits: {}, Limited splits: {}, Pushdown limit: {}",
                            splits.size(),
                            limitedSplits.size(),
                            pushDownLimit);
                    return Optional.of(new ScannedResult(newPlan));
                }
                scannedRowCount += splitRowCount;
            }
        }
        return Optional.of(result);
    }

    private Optional<StartingScanner.Result> applyPushDownTopN() {
        // A read-time filter (WHERE or auth) drops rows after split pruning, so split-level TopN
        // pruning could keep too few splits. Skip it when either is present.
        if (topN == null
                || pushDownLimit != null
                || snapshotReader.hasNonPartitionFilter()
                || authHasNonPartitionFilter
                || !schema.primaryKeys().isEmpty()) {
            return Optional.empty();
        }

        List<SortValue> orders = topN.orders();
        if (orders.size() != 1) {
            return Optional.empty();
        }

        if (topN.limit() > 100) {
            return Optional.empty();
        }

        SortValue order = orders.get(0);
        if (authMaskedFields.contains(order.field().name())) {
            // the pruning below reads raw statistics; a mask may alter the ordering column
            return Optional.empty();
        }
        DataType type = order.field().type();
        if (!minmaxAvailable(type)) {
            return Optional.empty();
        }

        StartingScanner.Result result = startingScanner.scan(snapshotReader.keepStats());
        if (!(result instanceof ScannedResult)) {
            return Optional.of(result);
        }

        SnapshotReader.Plan plan = ((ScannedResult) result).plan();
        List<Split> splits = plan.splits();
        if (splits.isEmpty()) {
            return Optional.of(result);
        }

        TopNDataSplitEvaluator evaluator = new TopNDataSplitEvaluator(schema, schemaManager);
        List<Split> topNSplits = new ArrayList<>(evaluator.evaluate(order, topN.limit(), splits));
        SnapshotReader.Plan newPlan =
                new PlanImpl(plan.watermark(), plan.snapshotId(), plan.snapshot(), topNSplits);
        return Optional.of(new ScannedResult(newPlan));
    }

    @Override
    public DataTableScan withShard(int indexOfThisSubtask, int numberOfParallelSubtasks) {
        if (!schema.primaryKeys().isEmpty()) {
            // how to assign files depends on the starting scanner
            pendingShard = Pair.of(indexOfThisSubtask, numberOfParallelSubtasks);
            return this;
        }
        return withStreamingShard(indexOfThisSubtask, numberOfParallelSubtasks);
    }

    @Override
    public DataTableScan withStreamingShard(int indexOfThisSubtask, int numberOfParallelSubtasks) {
        snapshotReader.withShard(indexOfThisSubtask, numberOfParallelSubtasks);
        return this;
    }

    @Override
    @Nullable
    public String readProtectionTagName() {
        return readProtectionTagName;
    }

    @Override
    public List<String> readProtectionTagNames() {
        List<String> tags = new ArrayList<>(2);
        if (readProtectionTagName != null) {
            tags.add(readProtectionTagName);
        }
        if (startReadProtectionTag != null) {
            tags.add(startReadProtectionTag);
        }
        return tags;
    }

    protected final void maybeCreateReadProtectionTag(long snapshotId) {
        Duration timeRetained = options().scanPlanAutoTagTimeRetained();
        if (timeRetained == null) {
            return;
        }
        SnapshotManager sm = snapshotReader.snapshotManager();
        TagManager tagMgr = new TagManager(sm.fileIO(), sm.tablePath(), sm.branch());
        BatchReadTagCreator creator = new BatchReadTagCreator(tagMgr, sm, timeRetained);
        this.readProtectionTagName = creator.createReadTag(snapshotId);
    }
}
