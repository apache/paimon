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
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.consumer.Consumer;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateRemapper;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.source.snapshot.CompactedStartingScanner;
import org.apache.paimon.table.source.snapshot.ContinuousCompactorStartingScanner;
import org.apache.paimon.table.source.snapshot.ContinuousFromSnapshotFullStartingScanner;
import org.apache.paimon.table.source.snapshot.ContinuousFromSnapshotStartingScanner;
import org.apache.paimon.table.source.snapshot.ContinuousFromTimestampStartingScanner;
import org.apache.paimon.table.source.snapshot.ContinuousLatestStartingScanner;
import org.apache.paimon.table.source.snapshot.EmptyResultStartingScanner;
import org.apache.paimon.table.source.snapshot.FileCreationTimeStartingScanner;
import org.apache.paimon.table.source.snapshot.FullCompactedStartingScanner;
import org.apache.paimon.table.source.snapshot.FullStartingScanner;
import org.apache.paimon.table.source.snapshot.IncrementalDeltaStartingScanner;
import org.apache.paimon.table.source.snapshot.IncrementalDiffStartingScanner;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.StartingScanner;
import org.apache.paimon.table.source.snapshot.StaticFromSnapshotStartingScanner;
import org.apache.paimon.table.source.snapshot.StaticFromTagStartingScanner;
import org.apache.paimon.table.source.snapshot.StaticFromTimestampStartingScanner;
import org.apache.paimon.table.source.snapshot.StaticFromWatermarkStartingScanner;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.DateTimeUtils;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;
import org.apache.paimon.utils.TypeUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;

import static org.apache.paimon.CoreOptions.FULL_COMPACTION_DELTA_COMMITS;
import static org.apache.paimon.CoreOptions.IncrementalBetweenScanMode.DIFF;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** An abstraction layer above {@link FileStoreScan} to provide input split generation. */
abstract class AbstractDataTableScan implements DataTableScan {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractDataTableScan.class);

    protected final TableSchema schema;
    protected final SchemaManager schemaManager;
    private final CoreOptions options;
    protected final SnapshotReader snapshotReader;
    private final TableQueryAuth queryAuth;

    @Nullable private RowType readType;
    // Last applied auth predicate; guards redundant re-application across plan()s.
    @Nullable private Predicate appliedAuthPredicate;
    // Whether the auth predicate has a non-partition part (enforced only at read time). Used by
    // AbstractBatchTableScan to disable limit push down; not pushed through withFilter.
    protected boolean authHasNonPartitionFilter;
    private boolean authPartitionPushdown = true;
    // Turning the pushdown off after a filter was pushed has to rebuild it, rules unchanged.
    private boolean appliedAuthPartitionPushdown = true;
    // auth state, refreshed each plan(). The filter is pushed once, without the conjuncts on
    // masked columns, whose raw statistics a mask invalidates; the partition fields are
    // replaced on each push, as ManifestsReader#withPartitionFilter overwrites rather than ands.
    protected Set<String> authMaskedFields = Collections.emptySet();
    @Nullable private RowType appliedScanReadType;
    @Nullable private Predicate userFilter;
    private boolean filterPushed = false;
    private Set<String> pushedMaskedFields = Collections.emptySet();
    private Set<String> partitionFilterFields = Collections.emptySet();
    // re-applied after the deferred filter push, which writes the same slot
    @Nullable private Runnable reapplyPartitionFilter;

    protected AbstractDataTableScan(
            TableSchema schema,
            SchemaManager schemaManager,
            CoreOptions options,
            SnapshotReader snapshotReader,
            TableQueryAuth queryAuth) {
        this.schema = schema;
        this.schemaManager = schemaManager;
        this.options = options;
        this.snapshotReader = snapshotReader;
        this.queryAuth = queryAuth;
    }

    /**
     * Refreshes the auth state and pushes what can be pushed. Every path that reaches the files
     * must run this, so it stays the one place the order of these steps is defined.
     */
    @Nullable
    protected final TableQueryAuthResult applyAuthRules() {
        TableQueryAuthResult queryAuthResult = authQuery();
        // Always apply/clear the auth filter so removing auth leaves no stale partition pruning.
        applyAuthFilter(queryAuthResult == null ? null : queryAuthResult.extractPredicate());
        this.authMaskedFields =
                queryAuthResult == null
                        ? Collections.emptySet()
                        : queryAuthResult.extractColumnMasking().keySet();
        rejectMaskedPartitionFilter();
        ensureFilterPushdown();
        return queryAuthResult;
    }

    @Override
    public final TableScan.Plan plan() {
        TableQueryAuthResult queryAuthResult = applyAuthRules();
        applyAuthReadType(queryAuthResult);
        Plan plan = planWithoutAuth();
        if (options.queryAuthEnabled()
                && options.dataEvolutionEnabled()
                && options.startupMode() == CoreOptions.StartupMode.INCREMENTAL) {
            queryAuthResult = authorizeComparison(plan, queryAuthResult);
        }
        protectDiffSnapshots(plan);
        if (queryAuthResult != null) {
            plan = queryAuthResult.convertPlan(plan);
        }
        return plan;
    }

    @Nullable
    private TableQueryAuthResult authorizeComparison(
            Plan plan, @Nullable TableQueryAuthResult initial) {
        // All paired splits share one comparison projection, known only after manifest planning.
        for (Split split : plan.splits()) {
            if (!(split instanceof RowDiffSplit)) {
                continue;
            }
            List<String> columns = ((RowDiffSplit) split).comparisonFields(schema, schemaManager);
            if (readType == null || readType.getFieldNames().containsAll(columns)) {
                break;
            }
            TableQueryAuthResult expanded = authQuery(columns);
            // Pruning has already used the original filter and masks.
            TableQueryAuthResult empty = new TableQueryAuthResult(null, null);
            TableQueryAuthResult previous = initial == null ? empty : initial;
            TableQueryAuthResult current = expanded == null ? empty : expanded;
            Set<String> added = new HashSet<>(current.extractColumnMasking().keySet());
            added.removeAll(previous.extractColumnMasking().keySet());
            checkArgument(
                    previous.hasSameRowFilter(current)
                            && current.extractColumnMasking()
                                    .entrySet()
                                    .containsAll(previous.extractColumnMasking().entrySet())
                            && columns.containsAll(added)
                            && Collections.disjoint(added, readType.getFieldNames())
                            && Collections.disjoint(
                                    added, PredicateVisitor.collectFieldNames(userFilter))
                            && Collections.disjoint(added, partitionFilterFields),
                    "Authorization rules changed while planning DIFF.");
            return expanded;
        }
        return initial;
    }

    protected abstract TableScan.Plan planWithoutAuth();

    /** Create read protection only after all comparison columns have been authorized. */
    protected void protectDiffSnapshots(Plan plan) {}

    private void applyAuthFilter(@Nullable Predicate authPredicate) {
        if (Objects.equals(authPredicate, appliedAuthPredicate)
                && authPartitionPushdown == appliedAuthPartitionPushdown) {
            return;
        }
        appliedAuthPredicate = authPredicate;
        appliedAuthPartitionPushdown = authPartitionPushdown;

        PartitionPredicate authPartitionFilter = null;
        boolean hasNonPartitionPart = false;
        if (authPredicate != null) {
            // Remap field-id FieldRefs to positional indices by name (as doAuth does on read), so
            // pruning stays correct across schema evolution.
            Predicate remappedAuth =
                    PredicateRemapper.remap(authPredicate, schema.logicalRowType());
            if (remappedAuth != null) {
                Pair<Optional<PartitionPredicate>, List<Predicate>> split =
                        PartitionPredicate.splitPartitionPredicatesAndDataPredicates(
                                remappedAuth, schema.logicalRowType(), schema.partitionKeys());
                authPartitionFilter = split.getLeft().orElse(null);
                hasNonPartitionPart = !split.getRight().isEmpty();
            }
        }

        // Push only the partition part, to a dedicated slot overwritten/cleared each plan() so a
        // changed/removed auth leaves no stale pruning. The full filter is enforced at read time.
        snapshotReader
                .manifestsReader()
                .withAuthPartitionFilter(authPartitionPushdown ? authPartitionFilter : null);
        // A non-partition auth part is enforced only at read time, so limit push down is unsafe
        // (AbstractBatchTableScan reads this). Kept off SnapshotReader since it is not a pushed
        // filter. Without the partition push down the whole rule is read time.
        this.authHasNonPartitionFilter =
                authPartitionPushdown ? hasNonPartitionPart : authPredicate != null;
    }

    @Override
    public AbstractDataTableScan withoutAuthPartitionPushdown() {
        this.authPartitionPushdown = false;
        return this;
    }

    @Override
    public InnerTableScan withFilter(Predicate predicate) {
        if (!options.queryAuthEnabled()) {
            // no masks to strip; push now, else chain-table sub-scans read before plan()
            snapshotReader.withFilter(predicate);
            return this;
        }
        // deferred to plan(), which strips conjuncts on masked columns before stats pruning
        this.userFilter = predicate;
        return this;
    }

    @Override
    public AbstractDataTableScan withBucket(int bucket) {
        snapshotReader.withBucket(bucket);
        return this;
    }

    @Override
    public AbstractDataTableScan withBucketFilter(Filter<Integer> bucketFilter) {
        snapshotReader.withBucketFilter(bucketFilter);
        return this;
    }

    @Override
    public InnerTableScan withReadType(@Nullable RowType readType) {
        this.readType = readType;
        this.appliedScanReadType = readType;
        snapshotReader.withReadType(readType);
        return this;
    }

    @Override
    public AbstractDataTableScan withPartitionFilter(Map<String, String> partitionSpec) {
        return pushPartitionFilter(
                partitionSpec == null
                        ? Collections.emptySet()
                        : new HashSet<>(partitionSpec.keySet()),
                () -> snapshotReader.withPartitionFilter(partitionSpec));
    }

    @Override
    public AbstractDataTableScan withPartitionFilter(List<BinaryRow> partitions) {
        // binary partitions carry no field names; assume every partition key
        return pushPartitionFilter(
                partitions == null ? Collections.emptySet() : new HashSet<>(schema.partitionKeys()),
                () -> snapshotReader.withPartitionFilter(partitions));
    }

    @Override
    public AbstractDataTableScan withPartitionsFilter(List<Map<String, String>> partitions) {
        Set<String> fields = new HashSet<>();
        if (partitions != null) {
            partitions.forEach(spec -> fields.addAll(spec.keySet()));
        }
        return pushPartitionFilter(fields, () -> snapshotReader.withPartitionsFilter(partitions));
    }

    @Override
    public AbstractDataTableScan withPartitionFilter(PartitionPredicate partitionPredicate) {
        return pushPartitionFilter(
                partitionPredicate == null
                        ? Collections.emptySet()
                        : partitionPredicateFields(partitionPredicate),
                () -> snapshotReader.withPartitionFilter(partitionPredicate));
    }

    @Override
    public AbstractDataTableScan withInternalPartitionFilter(
            PartitionPredicate partitionPredicate) {
        // Replace the physical partition filter while preserving user-filter authorization
        // fields. Internal pruning must not add its own columns to authorization.
        return pushPartitionFilter(
                partitionFilterFields,
                () -> snapshotReader.withPartitionFilter(partitionPredicate));
    }

    @Override
    public InnerTableScan withPartitionFilter(Predicate predicate) {
        return pushPartitionFilter(
                predicate == null
                        ? Collections.emptySet()
                        : PredicateVisitor.collectFieldNames(predicate),
                () -> snapshotReader.withPartitionFilter(predicate));
    }

    @Override
    public AbstractDataTableScan withLevelFilter(Filter<Integer> levelFilter) {
        snapshotReader.withLevelFilter(levelFilter);
        return this;
    }

    public AbstractDataTableScan withMetricRegistry(MetricRegistry metricsRegistry) {
        snapshotReader.withMetricRegistry(metricsRegistry);
        return this;
    }

    @Override
    public final Optional<Set<String>> queryAuthMaskedColumns() {
        TableQueryAuthResult result = authQuery();
        return Optional.of(
                result == null ? Collections.emptySet() : result.extractColumnMasking().keySet());
    }

    @Nullable
    protected TableQueryAuthResult authQuery() {
        return authQuery(Collections.emptyList());
    }

    @Nullable
    private TableQueryAuthResult authQuery(List<String> comparisonFields) {
        if (!options.queryAuthEnabled()) {
            return null;
        }
        List<String> select = readType == null ? null : readType.getFieldNames();
        if (select != null
                && (userFilter != null
                        || !partitionFilterFields.isEmpty()
                        || !comparisonFields.isEmpty())) {
            // Authorize query operands before pruning or reading their values. Dependencies of
            // trusted row filters and masks are supplied by the catalog and are not user selects.
            Set<String> fields = new LinkedHashSet<>(select);
            fields.addAll(PredicateVisitor.collectFieldNames(userFilter));
            fields.addAll(partitionFilterFields);
            fields.addAll(comparisonFields);
            select = new ArrayList<>(fields);
        }
        TableQueryAuthResult result = queryAuth.auth(select);
        if (result != null && result.hasRules()) {
            // re-validated every plan, so a schema change under a live scan fails closed
            RowType latestSchema =
                    schemaManager
                            .latest()
                            .map(TableSchema::logicalRowType)
                            .orElseGet(schema::logicalRowType);
            result.validateAgainstSchema(latestSchema, select);
            result.validateReadableWithoutRename(latestSchema, schema.logicalRowType());
        }
        return result;
    }

    @Override
    public AbstractDataTableScan dropStats() {
        snapshotReader.dropStats();
        return this;
    }

    @Override
    public InnerTableScan withRowRanges(List<Range> sortedPushdownRowRanges) {
        snapshotReader.withRowRanges(sortedPushdownRowRanges);
        return this;
    }

    @Override
    public InnerTableScan withRowRangeIndex(RowRangeIndex rowRangeIndex) {
        snapshotReader.withRowRangeIndex(rowRangeIndex);
        return this;
    }

    private AbstractDataTableScan pushPartitionFilter(Set<String> fields, Runnable push) {
        partitionFilterFields = fields;
        reapplyPartitionFilter = push;
        push.run();
        return this;
    }

    /** The partition columns a predicate references, or all of them when it cannot be read. */
    private Set<String> partitionPredicateFields(PartitionPredicate partitionPredicate) {
        if (partitionPredicate == PartitionPredicate.ALWAYS_TRUE
                || partitionPredicate == PartitionPredicate.ALWAYS_FALSE) {
            return Collections.emptySet();
        }
        if (partitionPredicate instanceof PartitionPredicate.DefaultPartitionPredicate) {
            return PredicateVisitor.collectFieldNames(
                    ((PartitionPredicate.DefaultPartitionPredicate) partitionPredicate)
                            .predicate());
        }
        if (partitionPredicate instanceof PartitionPredicate.AndPartitionPredicate) {
            Set<String> fields = new HashSet<>();
            for (PartitionPredicate child :
                    ((PartitionPredicate.AndPartitionPredicate) partitionPredicate).predicates()) {
                fields.addAll(partitionPredicateFields(child));
            }
            return fields;
        }
        return new HashSet<>(schema.partitionKeys());
    }

    /**
     * A partition predicate is consumed by pruning and, in Spark, dropped from post-scan
     * evaluation, so it can never be re-checked on the masked value. Fail closed. One routed
     * through withFilter is fine: that path defers it and evaluates it post-mask.
     */
    private void rejectMaskedPartitionFilter() {
        if (partitionFilterFields.isEmpty() || authMaskedFields.isEmpty()) {
            return;
        }
        for (String partitionKey : partitionFilterFields) {
            if (authMaskedFields.contains(partitionKey)) {
                throw new UnsupportedOperationException(
                        String.format(
                                "A partition filter cannot be enforced on masked partition key "
                                        + "'%s': engines push partition predicates past the "
                                        + "reader, so it would be matched against the raw "
                                        + "partition value.",
                                partitionKey));
            }
        }
    }

    /**
     * Pushes the query filter once, minus the conjuncts on masked columns. Also called by partition
     * listing; a mask found later on an already-pushed column fails closed.
     */
    private void ensureFilterPushdown() {
        if (userFilter == null) {
            return;
        }
        Set<String> maskedInFilter = new HashSet<>(authMaskedFields);
        maskedInFilter.retainAll(PredicateVisitor.collectFieldNames(userFilter));
        if (!maskedInFilter.isEmpty()) {
            // masked conjuncts drop rows at read time only: keep limit/TopN pruning off
            authHasNonPartitionFilter = true;
        }
        if (!filterPushed) {
            Predicate effective =
                    maskedInFilter.isEmpty()
                            ? userFilter
                            : TableQueryAuthResult.excludeFields(userFilter, maskedInFilter);
            snapshotReader.withFilter(userFilter, effective);
            filterPushed = true;
            pushedMaskedFields = maskedInFilter;
            if (reapplyPartitionFilter != null) {
                reapplyPartitionFilter.run();
            }
        } else if (!pushedMaskedFields.containsAll(maskedInFilter)) {
            throw new IllegalStateException(
                    "Query auth rules changed and now mask a pushed-down filter column. "
                            + "Recreate the scan to apply the new rules.");
        }
    }

    /**
     * Push the read type expanded for filters and auth rules to the snapshot reader before
     * planning, so file-level column pruning keeps their dependencies.
     */
    private void applyAuthReadType(@Nullable TableQueryAuthResult queryAuthResult) {
        if (readType == null) {
            return;
        }
        RowType desired =
                TypeUtils.withMissingFields(
                        schema.logicalRowType(),
                        readType,
                        ReadTransform.requiredFields(readType, userFilter, queryAuthResult));
        // Never narrow within this scan's lifetime: readers may retain their physical schema.
        desired =
                TypeUtils.withMissingFields(
                        appliedScanReadType,
                        desired,
                        new HashSet<>(appliedScanReadType.getFieldNames()));
        if (!desired.equals(appliedScanReadType)) {
            snapshotReader.withReadType(desired);
            appliedScanReadType = desired;
        }
    }

    public SnapshotReader snapshotReader() {
        return snapshotReader;
    }

    public CoreOptions options() {
        return options;
    }

    protected boolean readRetainedChangelog() {
        return options.changelogLifecycleDecoupled();
    }

    protected StartingScanner createStartingScanner(boolean isStreaming) {
        SnapshotManager snapshotManager = snapshotReader.snapshotManager();
        ChangelogManager changelogManager = snapshotReader.changelogManager();
        CoreOptions.StreamScanMode type =
                options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE);
        switch (type) {
            case COMPACT_BUCKET_TABLE:
                checkArgument(
                        isStreaming, "Set 'streaming-compact' in batch mode. This is unexpected.");
                return new ContinuousCompactorStartingScanner(
                        snapshotManager,
                        options.toConfiguration()
                                .get(CoreOptions.CONTINUOUS_COMPACTION_INITIAL_SCAN_MODE));
            case FILE_MONITOR:
                return new FullStartingScanner(snapshotManager);
        }

        // read from consumer id
        String consumerId = options.consumerId();
        if (isStreaming && consumerId != null && !options.consumerIgnoreProgress()) {
            ConsumerManager consumerManager = snapshotReader.consumerManager();
            Optional<Consumer> consumer = consumerManager.consumer(consumerId);
            if (consumer.isPresent()) {
                return new ContinuousFromSnapshotStartingScanner(
                        snapshotManager,
                        changelogManager,
                        consumer.get().nextSnapshot(),
                        readRetainedChangelog());
            }
        }

        CoreOptions.StartupMode startupMode = options.startupMode();
        switch (startupMode) {
            case LATEST_FULL:
                return new FullStartingScanner(snapshotManager);
            case LATEST:
                return isStreaming
                        ? new ContinuousLatestStartingScanner(snapshotManager)
                        : new FullStartingScanner(snapshotManager);
            case LATEST_DELTA:
                checkArgument(
                        !isStreaming,
                        "'latest-delta' scan mode is only supported for batch sources.");
                Snapshot latestSnapshot = snapshotManager.latestSnapshot();
                if (latestSnapshot == null) {
                    return new EmptyResultStartingScanner(snapshotManager);
                }
                return IncrementalDeltaStartingScanner.betweenSnapshotIds(
                        latestSnapshot.id() - 1,
                        latestSnapshot.id(),
                        snapshotManager,
                        ScanMode.DELTA);
            case COMPACTED_FULL:
                if (options.changelogProducer() == ChangelogProducer.FULL_COMPACTION
                        || options.toConfiguration().contains(FULL_COMPACTION_DELTA_COMMITS)) {
                    int deltaCommits =
                            options.toConfiguration()
                                    .getOptional(FULL_COMPACTION_DELTA_COMMITS)
                                    .orElse(1);
                    return new FullCompactedStartingScanner(snapshotManager, deltaCommits);
                } else {
                    return new CompactedStartingScanner(snapshotManager);
                }
            case FROM_TIMESTAMP:
                String timestampStr = options.scanTimestamp();
                Long startupMillis = options.scanTimestampMills();
                if (startupMillis == null && timestampStr != null) {
                    startupMillis =
                            DateTimeUtils.parseTimestampData(timestampStr, 3, TimeZone.getDefault())
                                    .getMillisecond();
                }
                return isStreaming
                        ? new ContinuousFromTimestampStartingScanner(
                                snapshotManager,
                                changelogManager,
                                startupMillis,
                                readRetainedChangelog())
                        : new StaticFromTimestampStartingScanner(snapshotManager, startupMillis);
            case FROM_FILE_CREATION_TIME:
                Long fileCreationTimeMills = options.scanFileCreationTimeMills();
                return new FileCreationTimeStartingScanner(snapshotManager, fileCreationTimeMills);
            case FROM_CREATION_TIMESTAMP:
                Long creationTimeMills = options.scanCreationTimeMills();
                return createCreationTimestampStartingScanner(
                        snapshotManager,
                        changelogManager,
                        creationTimeMills,
                        readRetainedChangelog(),
                        isStreaming);

            case FROM_SNAPSHOT:
                if (options.scanSnapshotId() != null) {
                    return isStreaming
                            ? new ContinuousFromSnapshotStartingScanner(
                                    snapshotManager,
                                    changelogManager,
                                    options.scanSnapshotId(),
                                    readRetainedChangelog())
                            : new StaticFromSnapshotStartingScanner(
                                    snapshotManager, options.scanSnapshotId());
                } else if (options.scanWatermark() != null) {
                    checkArgument(!isStreaming, "Cannot scan from watermark in streaming mode.");
                    return new StaticFromWatermarkStartingScanner(
                            snapshotManager, options().scanWatermark());
                } else if (options.scanTagName() != null) {
                    checkArgument(!isStreaming, "Cannot scan from tag in streaming mode.");
                    return new StaticFromTagStartingScanner(
                            snapshotManager, options().scanTagName());
                } else {
                    throw new UnsupportedOperationException("Unknown snapshot read mode");
                }
            case FROM_SNAPSHOT_FULL:
                Long scanSnapshotId = options.scanSnapshotId();
                checkNotNull(
                        scanSnapshotId,
                        "scan.snapshot-id must be set when startupMode is FROM_SNAPSHOT_FULL.");
                return isStreaming
                        ? new ContinuousFromSnapshotFullStartingScanner(
                                snapshotManager, scanSnapshotId)
                        : new StaticFromSnapshotStartingScanner(snapshotManager, scanSnapshotId);
            case INCREMENTAL:
                checkArgument(!isStreaming, "Cannot read incremental in streaming mode.");
                return createIncrementalStartingScanner(snapshotManager);
            default:
                throw new UnsupportedOperationException(
                        "Unknown startup mode " + startupMode.name());
        }
    }

    public static StartingScanner createCreationTimestampStartingScanner(
            SnapshotManager snapshotManager,
            ChangelogManager changelogManager,
            long creationMillis,
            boolean changelogDecoupled,
            boolean isStreaming) {
        // Batch reads need full snapshots; only streaming reads can start from changelog metadata.
        Long startingSnapshotPrevId =
                TimeTravelUtil.earlierThanTimeMills(
                        snapshotManager,
                        changelogManager,
                        creationMillis,
                        isStreaming && changelogDecoupled,
                        true);
        final StartingScanner scanner;
        Optional<Long> startingSnapshotId =
                Optional.ofNullable(startingSnapshotPrevId)
                        .map(id -> id + 1)
                        .filter(
                                id ->
                                        snapshotManager.snapshotExists(id)
                                                || (isStreaming
                                                        && changelogManager
                                                                .longLivedChangelogExists(id)));
        if (startingSnapshotId.isPresent()) {
            scanner =
                    isStreaming
                            ? new ContinuousFromSnapshotStartingScanner(
                                    snapshotManager,
                                    changelogManager,
                                    startingSnapshotId.get(),
                                    changelogDecoupled)
                            : new StaticFromSnapshotStartingScanner(
                                    snapshotManager, startingSnapshotId.get());
        } else {
            scanner = new FileCreationTimeStartingScanner(snapshotManager, creationMillis);
        }
        return scanner;
    }

    private StartingScanner createIncrementalStartingScanner(SnapshotManager snapshotManager) {
        Options conf = options.toConfiguration();

        if (conf.contains(CoreOptions.INCREMENTAL_BETWEEN)) {
            Pair<String, String> incrementalBetween = options.incrementalBetween();

            TagManager tagManager =
                    new TagManager(
                            snapshotManager.fileIO(),
                            snapshotManager.tablePath(),
                            snapshotManager.branch());
            Optional<Tag> startTag = tagManager.get(incrementalBetween.getLeft());
            Optional<Tag> endTag = tagManager.get(incrementalBetween.getRight());

            if (startTag.isPresent() && endTag.isPresent()) {
                if (options.incrementalBetweenTagToSnapshot()) {
                    CoreOptions.IncrementalBetweenScanMode scanMode =
                            options.incrementalBetweenScanMode();
                    return IncrementalDeltaStartingScanner.betweenSnapshotIds(
                            startTag.get().id(),
                            endTag.get().id(),
                            snapshotManager,
                            toSnapshotScanMode(scanMode));
                } else {
                    if (options.dataEvolutionEnabled()
                            && startTag.get().id() == endTag.get().id()
                            && !startTag.get()
                                    .trimToSnapshot()
                                    .equals(endTag.get().trimToSnapshot())) {
                        throw new IllegalStateException(
                                "Tags refer to different snapshots with the same ID.");
                    }
                    return IncrementalDiffStartingScanner.betweenTags(
                            startTag.get(), endTag.get(), snapshotManager, incrementalBetween);
                }
            } else {
                long startId, endId;
                try {
                    startId = Long.parseLong(incrementalBetween.getLeft());
                    endId = Long.parseLong(incrementalBetween.getRight());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Didn't find two tags for start '%s' and end '%s', and they are not two snapshot Ids. "
                                            + "Please set two tags or two snapshot Ids.",
                                    incrementalBetween.getLeft(), incrementalBetween.getRight()));
                }

                checkArgument(
                        endId >= startId,
                        "Ending snapshotId should >= starting snapshotId %s.",
                        endId,
                        startId);

                if (snapshotManager.earliestSnapshot() == null) {
                    LOG.warn("There is currently no snapshot. Waiting for snapshot generation.");
                    return new EmptyResultStartingScanner(snapshotManager);
                }

                if (startId == endId) {
                    return new EmptyResultStartingScanner(snapshotManager);
                }

                CoreOptions.IncrementalBetweenScanMode scanMode =
                        options.incrementalBetweenScanMode();
                return scanMode == DIFF
                        ? IncrementalDiffStartingScanner.betweenSnapshotIds(
                                startId, endId, snapshotManager)
                        : IncrementalDeltaStartingScanner.betweenSnapshotIds(
                                startId, endId, snapshotManager, toSnapshotScanMode(scanMode));
            }
        } else if (conf.contains(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP)) {
            String incrementalBetweenStr = options.incrementalBetweenTimestamp();
            String[] split = incrementalBetweenStr.split(",");
            if (split.length != 2) {
                throw new IllegalArgumentException(
                        "The incremental-between-timestamp must specific start(exclusive) and end timestamp. But is: "
                                + incrementalBetweenStr);
            }

            Pair<Long, Long> incrementalBetween;
            try {
                incrementalBetween = Pair.of(Long.parseLong(split[0]), Long.parseLong(split[1]));
            } catch (NumberFormatException nfe) {
                try {
                    long startTimestamp =
                            DateTimeUtils.parseTimestampData(split[0], 3, TimeZone.getDefault())
                                    .getMillisecond();
                    long endTimestamp =
                            DateTimeUtils.parseTimestampData(split[1], 3, TimeZone.getDefault())
                                    .getMillisecond();
                    incrementalBetween = Pair.of(startTimestamp, endTimestamp);
                } catch (Exception e) {
                    throw new IllegalArgumentException(
                            "The incremental-between-timestamp must specific start(exclusive) and end timestamp. But is: "
                                    + incrementalBetweenStr);
                }
            }

            Snapshot earliestSnapshot = snapshotManager.earliestSnapshot();
            Snapshot latestSnapshot = snapshotManager.latestSnapshot();
            if (earliestSnapshot == null || latestSnapshot == null) {
                return new EmptyResultStartingScanner(snapshotManager);
            }

            long startTimestamp = incrementalBetween.getLeft();
            long endTimestamp = incrementalBetween.getRight();
            checkArgument(
                    endTimestamp >= startTimestamp,
                    "Ending timestamp %s should be >= starting timestamp %s.",
                    endTimestamp,
                    startTimestamp);

            if (startTimestamp == endTimestamp
                    || startTimestamp > latestSnapshot.timeMillis()
                    || endTimestamp < earliestSnapshot.timeMillis()) {
                return new EmptyResultStartingScanner(snapshotManager);
            }

            CoreOptions.IncrementalBetweenScanMode scanMode = options.incrementalBetweenScanMode();

            return scanMode == DIFF
                    ? IncrementalDiffStartingScanner.betweenTimestamps(
                            startTimestamp, endTimestamp, snapshotManager)
                    : IncrementalDeltaStartingScanner.betweenTimestamps(
                            startTimestamp,
                            endTimestamp,
                            snapshotManager,
                            toSnapshotScanMode(scanMode));
        } else if (conf.contains(CoreOptions.INCREMENTAL_TO_AUTO_TAG)) {
            String endTag = options.incrementalToAutoTag();
            return IncrementalDiffStartingScanner.toEndAutoTag(snapshotManager, endTag, options);
        } else {
            throw new UnsupportedOperationException("Unknown incremental read mode.");
        }
    }

    private ScanMode toSnapshotScanMode(CoreOptions.IncrementalBetweenScanMode scanMode) {
        switch (scanMode) {
            case AUTO:
                return options.changelogProducer() == ChangelogProducer.NONE
                        ? ScanMode.DELTA
                        : ScanMode.CHANGELOG;
            case DELTA:
                return ScanMode.DELTA;
            case CHANGELOG:
                return ScanMode.CHANGELOG;
            default:
                throw new UnsupportedOperationException(
                        "Unsupported incremental scan mode " + scanMode.name());
        }
    }
}
