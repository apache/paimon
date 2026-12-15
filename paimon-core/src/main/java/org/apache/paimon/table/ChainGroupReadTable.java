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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.codegen.CodeGenUtils;
import org.apache.paimon.codegen.RecordComparator;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.DataFilePlan;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DataTableScan;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.Splits;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ChainPartitionProjector;
import org.apache.paimon.utils.ChainTableUtils;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.RowDataToObjectArrayConverter;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Chain table which mainly read from the snapshot branch. However, if the snapshot branch does not
 * have a partition, it will fall back to chain read.
 */
public class ChainGroupReadTable extends FallbackReadFileStoreTable {

    /**
     * Options that cannot be safely passed to branch tables during copy because they would
     * interfere with branch-specific configurations. If dynamic options contain any of these, an
     * error is thrown since we cannot fulfill the copy contract (which expects all options to be
     * passed through).
     */
    private static final Set<String> UNSAFE_COPY_OPTIONS =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    CoreOptions.MERGE_ENGINE.key(),
                                    CoreOptions.BUCKET.key(),
                                    CoreOptions.BUCKET_KEY.key(),
                                    CoreOptions.SEQUENCE_FIELD.key(),
                                    CoreOptions.SCAN_MODE.key(),
                                    CoreOptions.SCAN_SNAPSHOT_ID.key(),
                                    CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
                                    CoreOptions.SCAN_TIMESTAMP.key(),
                                    CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(),
                                    CoreOptions.SCAN_TAG_NAME.key(),
                                    CoreOptions.SCAN_VERSION.key(),
                                    CoreOptions.SCAN_WATERMARK.key())));

    public ChainGroupReadTable(FileStoreTable snapshotStoreTable, FileStoreTable deltaStoreTable) {
        super(snapshotStoreTable, deltaStoreTable, true);
        checkArgument(snapshotStoreTable instanceof PrimaryKeyFileStoreTable);
        checkArgument(deltaStoreTable instanceof PrimaryKeyFileStoreTable);
    }

    @Override
    public DataTableScan newScan() {
        super.validateSchema();
        return new ChainTableBatchScan(((AbstractFileStoreTable) wrapped).tableSchema, this);
    }

    @Override
    public DataTableScan newScan(SnapshotReaderFactory snapshotReaderFactory) {
        super.validateSchema();
        return new ChainTableBatchScan(
                ((AbstractFileStoreTable) wrapped).tableSchema,
                this,
                table -> table.newScan(snapshotReaderFactory));
    }

    private DataTableScan newSnapshotScan(Function<FileStoreTable, DataTableScan> scanCreator) {
        return scanCreator.apply(wrapped);
    }

    private DataTableScan newDeltaScan(Function<FileStoreTable, DataTableScan> scanCreator) {
        return scanCreator.apply(other());
    }

    /**
     * Returns the primary-key comparator of the snapshot branch. It is used by batch scans to split
     * each bucket's snapshot and delta files into key-range splits. Both branches share the same
     * primary-key schema, so the snapshot branch's comparator correctly orders keys from either
     * branch.
     */
    Comparator<InternalRow> chainKeyComparator() {
        return ((PrimaryKeyFileStoreTable) wrapped).store().newKeyComparator();
    }

    @Override
    public FileStoreTable copy(Map<String, String> dynamicOptions) {
        Map<String, String> wrappedOptions =
                prepareBranchOptions(dynamicOptions, wrapped.coreOptions().branch(), wrapped);

        Map<String, String> otherOptions =
                prepareBranchOptions(
                        rewriteOtherOptions(dynamicOptions),
                        other().coreOptions().branch(),
                        other());

        return new ChainGroupReadTable(wrapped.copy(wrappedOptions), other().copy(otherOptions));
    }

    @Override
    public FileStoreTable copy(TableSchema newTableSchema) {
        Map<String, String> wrappedOptions =
                prepareBranchOptions(
                        newTableSchema.options(), wrapped.coreOptions().branch(), wrapped);

        Map<String, String> otherOptions =
                prepareBranchOptions(
                        rewriteOtherOptions(newTableSchema.options()),
                        other().coreOptions().branch(),
                        other());

        return new ChainGroupReadTable(
                wrapped.copy(newTableSchema.copy(wrappedOptions)),
                other().copy(newTableSchema.copy(otherOptions)));
    }

    @Override
    public FileStoreTable copyWithoutQueryAuth() {
        return new ChainGroupReadTable(
                wrapped.copyWithoutQueryAuth(), other().copyWithoutQueryAuth());
    }

    @Override
    public FileStoreTable copyWithoutTimeTravel(Map<String, String> dynamicOptions) {
        Map<String, String> wrappedOptions =
                prepareBranchOptions(dynamicOptions, wrapped.coreOptions().branch(), wrapped);

        Map<String, String> otherOptions =
                prepareBranchOptions(
                        rewriteOtherOptions(dynamicOptions),
                        other().coreOptions().branch(),
                        other());

        return new ChainGroupReadTable(
                wrapped.copyWithoutTimeTravel(wrappedOptions),
                other().copyWithoutTimeTravel(otherOptions));
    }

    @Override
    public FileStoreTable copyWithLatestSchema() {
        return new ChainGroupReadTable(
                wrapped.copyWithLatestSchema(), other().copyWithLatestSchema());
    }

    /**
     * Prepares options for a branch table. Starts from the new schema's options, but overrides
     * branch-owned options (like merge-engine, bucket) with the branch's own values to preserve
     * branch-specific configurations.
     */
    private static Map<String, String> prepareBranchOptions(
            Map<String, String> newOptions, String branch, FileStoreTable sourceTable) {
        Map<String, String> result = new HashMap<>(newOptions);

        // Override branch-owned options with sourceTable's values to preserve
        // branch-specific configurations
        for (String key : UNSAFE_COPY_OPTIONS) {
            String sourceValue = sourceTable.schema().options().get(key);
            if (sourceValue != null) {
                result.put(key, sourceValue);
            }
        }

        // Set branch name (each sub-table has its own branch identity)
        result.put(CoreOptions.BRANCH.key(), branch);

        return result;
    }

    @Override
    public FileStoreTable switchToBranch(String branchName) {
        return new ChainGroupReadTable(switchWrappedToBranch(branchName), other());
    }

    /** Scan implementation for {@link ChainGroupReadTable}. */
    public static class ChainTableBatchScan extends FallbackReadScan {

        private final RowDataToObjectArrayConverter partitionConverter;
        private final CoreOptions options;
        private final RecordComparator partitionComparator;
        private final ChainGroupReadTable chainGroupReadTable;
        private final RecordComparator chainPartitionComparator;
        private final ChainPartitionProjector partitionProjector;
        private Predicate keyPredicate;
        private Filter<Integer> bucketFilter;
        protected boolean preloadTargetSnapshot = true;

        public ChainTableBatchScan(
                TableSchema tableSchema, ChainGroupReadTable chainGroupReadTable) {
            this(tableSchema, chainGroupReadTable, FileStoreTable::newScan);
        }

        private ChainTableBatchScan(
                TableSchema tableSchema,
                ChainGroupReadTable chainGroupReadTable,
                Function<FileStoreTable, DataTableScan> scanCreator) {
            super(
                    chainGroupReadTable.wrapped,
                    chainGroupReadTable.other(),
                    tableSchema,
                    scanCreator);
            this.options = CoreOptions.fromMap(tableSchema.options());
            this.chainGroupReadTable = chainGroupReadTable;
            this.partitionConverter =
                    new RowDataToObjectArrayConverter(tableSchema.logicalPartitionType());
            this.partitionComparator =
                    CodeGenUtils.newRecordComparator(
                            tableSchema.logicalPartitionType().getFieldTypes());
            List<String> chainKeys =
                    ChainTableUtils.chainPartitionKeys(options, tableSchema.partitionKeys());
            int chainFieldCount = chainKeys.size();
            // full partition comparator
            this.partitionProjector =
                    new ChainPartitionProjector(
                            tableSchema.logicalPartitionType(), chainFieldCount);
            // chain dimension comparator (compares only the last chainFieldCount fields)
            this.chainPartitionComparator =
                    CodeGenUtils.newRecordComparator(
                            partitionProjector.chainPartitionType().getFieldTypes());
        }

        @Override
        public ChainTableBatchScan withFilter(Predicate predicate) {
            super.withFilter(predicate);
            if (predicate == null) {
                keyPredicate = null;
            } else {
                Pair<Optional<PartitionPredicate>, List<Predicate>> pair =
                        PartitionPredicate.splitPartitionPredicatesAndDataPredicates(
                                predicate,
                                tableSchema.logicalRowType(),
                                tableSchema.partitionKeys());
                List<String> fieldNames = tableSchema.fieldNames();
                List<String> primaryKeys = tableSchema.trimmedPrimaryKeys();
                int[] keyMapping = new int[fieldNames.size()];
                for (int i = 0; i < keyMapping.length; i++) {
                    keyMapping[i] = primaryKeys.contains(fieldNames.get(i)) ? i : -1;
                }
                // Branch scans are incomplete merge inputs. A value filter could remove an
                // update or delete needed to suppress an older matching row in another branch.
                // Keep only an inclusive key predicate, retaining the original row indices.
                keyPredicate =
                        pair.getRight().isEmpty()
                                ? null
                                : PredicateBuilder.transformFieldMapping(
                                                PredicateBuilder.and(pair.getRight()), keyMapping)
                                        .orElse(null);
            }
            return this;
        }

        @Override
        public ChainTableBatchScan withPartitionFilter(Map<String, String> partitionSpec) {
            super.withPartitionFilter(partitionSpec);
            return this;
        }

        @Override
        public ChainTableBatchScan withPartitionFilter(List<BinaryRow> partitions) {
            super.withPartitionFilter(partitions);
            return this;
        }

        @Override
        public ChainTableBatchScan withPartitionsFilter(List<Map<String, String>> partitions) {
            super.withPartitionsFilter(partitions);
            return this;
        }

        @Override
        public ChainTableBatchScan withPartitionFilter(PartitionPredicate partitionPredicate) {
            super.withPartitionFilter(partitionPredicate);
            return this;
        }

        @Override
        public ChainTableBatchScan withInternalPartitionFilter(
                PartitionPredicate partitionPredicate) {
            super.withInternalPartitionFilter(partitionPredicate);
            return this;
        }

        @Override
        public ChainTableBatchScan withPartitionFilter(Predicate partitionPredicate) {
            super.withPartitionFilter(partitionPredicate);
            return this;
        }

        @Override
        public ChainTableBatchScan withBucketFilter(Filter<Integer> bucketFilter) {
            this.bucketFilter = bucketFilter;
            super.withBucketFilter(bucketFilter);
            return this;
        }

        public FallbackReadScan skipPreloadTargetSnapshot() {
            this.preloadTargetSnapshot = false;
            return this;
        }

        /**
         * Builds a plan for chain tables.
         *
         * <p>Partitions that exist in the snapshot branch (matched via the user's partition
         * predicate) are treated as complete and are read directly from snapshot, subject to
         * row-level predicates.
         *
         * <p>Partitions that exist only in the delta branch are planned group-by-group:
         *
         * <ol>
         *   <li>Delta partitions are grouped by their <em>group</em> key prefix (the non-chain
         *       partition fields). When {@code chain-table.chain-partition-keys} is not configured,
         *       all partitions fall into a single implicit group.
         *   <li>For each group the nearest earlier snapshot partition is used as an <em>anchor</em>
         *       for the chain merge. The anchor search uses a targeted predicate (group fields
         *       exact-match AND chain &lt; maxChainInGroup) that intentionally bypasses the user's
         *       partition predicate, so the correct anchor is found even when the user queries a
         *       future or non-existent partition.
         *   <li>A {@link ChainSplit} is built that merges the anchor snapshot data with the delta
         *       data in the range {@code (anchorChain, queryChain]}, giving the reader a complete
         *       view of the queried partition.
         * </ol>
         */
        @Override
        public Plan plan() {
            List<Split> splits = new ArrayList<>();
            PredicateBuilder builder = new PredicateBuilder(tableSchema.logicalPartitionType());
            Set<BinaryRow> snapshotPartitions = preloadTargetSnapshotSplits(splits);

            // Key-range splitting parameters are loop-invariant; compute them once. When key-range
            // splitting is enabled, each bucket's snapshot and delta files are split into multiple
            // splits to improve read parallelism (files with intersecting key ranges stay
            // together).
            Comparator<InternalRow> keyComparator =
                    options.chainTableKeyRangeSplitEnabled()
                            ? chainGroupReadTable.chainKeyComparator()
                            : null;
            long targetSplitSize = options.splitTargetSize();
            long openFileCost = options.splitOpenFileCost();

            DataTableScan deltaPartitionScan = newChainPartitionListingScan(false);
            List<BinaryRow> deltaPartitions =
                    deltaPartitionScan.listPartitions().stream()
                            .filter(p -> !snapshotPartitions.contains(p))
                            .sorted(partitionComparator)
                            .collect(Collectors.toList());

            if (!deltaPartitions.isEmpty()) {
                // Group delta partitions by group key.
                // When groupFieldCount == 0, extractGroupPartition returns a zero-field BinaryRow,
                // so all partitions are placed in a single group.
                Map<BinaryRow, List<BinaryRow>> groupedDeltaPartitions = new LinkedHashMap<>();
                for (BinaryRow partition : deltaPartitions) {
                    BinaryRow groupKey = partitionProjector.extractGroupPartition(partition);
                    groupedDeltaPartitions
                            .computeIfAbsent(groupKey, k -> new ArrayList<>())
                            .add(partition);
                }

                for (List<BinaryRow> deltaPartitionsInGroup : groupedDeltaPartitions.values()) {

                    // Sort delta by chain dimension ascending.
                    deltaPartitionsInGroup.sort(
                            (a, b) ->
                                    chainPartitionComparator.compare(
                                            partitionProjector.extractChainPartition(a),
                                            partitionProjector.extractChainPartition(b)));

                    // Build a targeted snapshot-anchor predicate:
                    //   group fields exact-match  AND  chain < maxChainInGroup
                    // When groupFieldCount == 0 this degenerates to the plain triangular predicate
                    // (equivalent to the former planWithoutGroupPartition snapshot listing).
                    BinaryRow maxDeltaInGroup =
                            deltaPartitionsInGroup.get(deltaPartitionsInGroup.size() - 1);
                    Predicate snapshotSearchPred =
                            ChainTableUtils.createGroupChainPredicate(
                                    maxDeltaInGroup,
                                    partitionConverter,
                                    partitionProjector.groupFieldCount(),
                                    builder::equal,
                                    builder::lessThan);
                    PartitionPredicate snapshotAnchorPredicate =
                            PartitionPredicate.fromPredicate(
                                    tableSchema.logicalPartitionType(), snapshotSearchPred);

                    // List snapshot partitions for this group, sorted by chain dimension.
                    // The anchor of an admitted logical partition sits in an earlier one, which a
                    // rule on a chain partition key excludes.
                    // This internal lookup must not add group or chain keys to user authorization.
                    List<BinaryRow> snapshotPartitionsInGroup =
                            newChainPartitionListingScan(true)
                                    .withoutAuthPartitionPushdown()
                                    .withInternalPartitionFilter(snapshotAnchorPredicate)
                                    .listPartitions();

                    // Find delta → snapshot mapping (for each delta partition, find the nearest
                    // earlier
                    // snapshot)
                    // Note: uses chainPartitionComparator, comparing only the chain dimension
                    Map<BinaryRow, BinaryRow> partitionMapping =
                            ChainTableUtils.findFirstLatestPartitionsWithProjector(
                                    deltaPartitionsInGroup,
                                    snapshotPartitionsInGroup,
                                    chainPartitionComparator,
                                    partitionProjector);

                    for (Map.Entry<BinaryRow, BinaryRow> partitionPairs :
                            partitionMapping.entrySet()) {
                        BinaryRow deltaPartition = partitionPairs.getKey();
                        BinaryRow snapshotPartition = partitionPairs.getValue();

                        DataTableScan snapshotScan = newFilteredScan(true);
                        DataTableScan deltaScan = newFilteredScan(false);

                        // These internal ranges select the deltas needed to reconstruct the target
                        // partition while preserving the user-filter authorization requirements.
                        if (snapshotPartition == null) {
                            List<Predicate> predicates = new ArrayList<>();
                            predicates.add(
                                    ChainTableUtils.createGroupChainPredicate(
                                            deltaPartition,
                                            partitionConverter,
                                            partitionProjector.groupFieldCount(),
                                            builder::equal,
                                            builder::lessThan));
                            predicates.add(
                                    ChainTableUtils.createLinearPredicate(
                                            deltaPartition, partitionConverter, builder::equal));
                            deltaScan.withInternalPartitionFilter(
                                    PartitionPredicate.fromPredicate(
                                            tableSchema.logicalPartitionType(),
                                            PredicateBuilder.or(predicates)));
                        } else {
                            List<BinaryRow> selectedDeltaPartitions =
                                    ChainTableUtils.getDeltaPartitionsWithProjector(
                                            snapshotPartition,
                                            deltaPartition,
                                            options,
                                            chainPartitionComparator,
                                            partitionProjector);
                            deltaScan.withInternalPartitionFilter(
                                    PartitionPredicate.fromMultiple(
                                            tableSchema.logicalPartitionType(),
                                            selectedDeltaPartitions));
                        }

                        ChainAuth auth = new ChainAuth();
                        List<DataSplit> deltaSubSplits = auth.unwrap(deltaScan.plan().splits());
                        List<DataSplit> snapshotSubSplits = new ArrayList<>();
                        if (partitionPairs.getValue() != null) {
                            // Read the snapshot anchor selected for this delta partition.
                            snapshotScan.withInternalPartitionFilter(
                                    PartitionPredicate.fromMultiple(
                                            tableSchema.logicalPartitionType(),
                                            Collections.singletonList(partitionPairs.getValue())));
                            snapshotSubSplits = auth.unwrap(snapshotScan.plan().splits());
                        }
                        splits.addAll(
                                auth.reapply(
                                        ChainTableUtils.buildChainSplits(
                                                partitionPairs.getKey(),
                                                snapshotSubSplits,
                                                deltaSubSplits,
                                                options.scanFallbackSnapshotBranch(),
                                                options.scanFallbackDeltaBranch(),
                                                keyComparator,
                                                targetSplitSize,
                                                openFileCost)));
                    }
                }
            }
            return new DataFilePlan<>(splits);
        }

        @Override
        public List<PartitionEntry> listPartitionEntries() {
            DataTableScan snapshotScan = newChainPartitionListingScan(true, true);
            DataTableScan deltaScan = newChainPartitionListingScan(false, true);
            List<PartitionEntry> partitionEntries =
                    new ArrayList<>(snapshotScan.listPartitionEntries());
            Set<BinaryRow> partitions =
                    hasRestrictiveLevelFilter()
                            ? new HashSet<>(
                                    newChainPartitionListingScan(true, false).listPartitions())
                            : partitionEntries.stream()
                                    .map(PartitionEntry::partition)
                                    .collect(Collectors.toSet());
            List<PartitionEntry> fallBackPartitionEntries = deltaScan.listPartitionEntries();
            fallBackPartitionEntries.stream()
                    .filter(e -> !partitions.contains(e.partition()))
                    .forEach(partitionEntries::add);
            return partitionEntries;
        }

        private DataTableScan newChainPartitionListingScan(boolean snapshot) {
            return newChainPartitionListingScan(snapshot, false);
        }

        private DataTableScan newChainPartitionListingScan(
                boolean snapshot, boolean applyLevelFilter) {
            DataTableScan scan =
                    snapshot
                            ? chainGroupReadTable.newSnapshotScan(scanCreator)
                            : chainGroupReadTable.newDeltaScan(scanCreator);
            configureBranchScan(scan, snapshot, applyLevelFilter);
            return scan;
        }

        private Set<BinaryRow> preloadTargetSnapshotSplits(List<Split> splits) {
            Set<BinaryRow> snapshotPartitions = new HashSet<>();
            if (!preloadTargetSnapshot) {
                return snapshotPartitions;
            }

            ChainAuth auth = new ChainAuth();
            List<Split> chainSplits = new ArrayList<>();
            for (DataSplit dataSplit : auth.unwrap(mainScan.plan().splits())) {
                chainSplits.add(ChainSplit.from(dataSplit, options.scanFallbackSnapshotBranch()));
            }
            splits.addAll(auth.reapply(chainSplits));

            snapshotPartitions.addAll(newChainPartitionListingScan(true).listPartitions());
            return snapshotPartitions;
        }

        private DataTableScan newFilteredScan(boolean snapshot) {
            DataTableScan scan =
                    (snapshot
                                    ? chainGroupReadTable.newSnapshotScan(scanCreator)
                                    : chainGroupReadTable.newDeltaScan(scanCreator))
                            .withoutAuthPartitionPushdown();
            configureBranchScan(scan, snapshot, true);
            if (keyPredicate != null) {
                scan.withFilter(keyPredicate);
            }
            if (bucketFilter != null) {
                scan.withBucketFilter(bucketFilter);
            }
            return scan;
        }
    }

    @Override
    public InnerTableRead newRead() {
        return new Read();
    }

    private class Read implements InnerTableRead {

        private final InnerTableRead mainRead;
        private final InnerTableRead fallbackRead;

        private Read() {
            this.mainRead = wrapped.newRead();
            this.fallbackRead = other().newRead();
        }

        @Override
        public InnerTableRead withFilter(Predicate predicate) {
            mainRead.withFilter(predicate);
            fallbackRead.withFilter(predicate);
            return this;
        }

        @Override
        public InnerTableRead withReadType(RowType readType) {
            mainRead.withReadType(readType);
            fallbackRead.withReadType(readType);
            return this;
        }

        @Override
        public InnerTableRead forceKeepDelete() {
            mainRead.forceKeepDelete();
            fallbackRead.forceKeepDelete();
            return this;
        }

        @Override
        public TableRead executeFilter() {
            mainRead.executeFilter();
            fallbackRead.executeFilter();
            return this;
        }

        @Override
        public TableRead withIOManager(IOManager ioManager) {
            mainRead.withIOManager(ioManager);
            fallbackRead.withIOManager(ioManager);
            return this;
        }

        @Override
        public InnerTableRead withReadBatchSizer(ReadBatchSizer sizer) {
            mainRead.withReadBatchSizer(sizer);
            fallbackRead.withReadBatchSizer(sizer);
            return this;
        }

        @Override
        public RecordReader<InternalRow> createReader(Split split) throws IOException {
            // fallbackRead unwraps and applies the rules itself, so it gets the wrapper untouched.
            Split inner = Splits.underlying(split);
            if (inner instanceof ChainSplit || inner instanceof DataSplit) {
                return fallbackRead.createReader(split);
            }
            throw new IllegalArgumentException(
                    "Unsupported split type for chain table read: " + inner.getClass().getName());
        }
    }

    /**
     * Carries the branch scans' authorization across chain split building; dropping it would turn
     * the failed cast into unrestricted reads. Both branches authorize the same logical table, so
     * one result covers the splits built from either side.
     */
    private static final class ChainAuth {

        @Nullable private TableQueryAuthResult authResult;

        List<DataSplit> unwrap(List<Split> splits) {
            List<DataSplit> dataSplits = new ArrayList<>(splits.size());
            for (Split split : splits) {
                if (split instanceof QueryAuthSplit) {
                    TableQueryAuthResult next = ((QueryAuthSplit) split).authResult();
                    // Enforced rather than assumed: a divergence would apply one branch's rules to
                    // the other's rows.
                    checkArgument(
                            authResult == null || authResult.equals(next),
                            "Branch scans of the same chain table returned different authorization rules.");
                    authResult = next;
                }
                dataSplits.add((DataSplit) Splits.underlying(split));
            }
            return dataSplits;
        }

        List<Split> reapply(List<? extends Split> splits) {
            List<Split> result = new ArrayList<>(splits.size());
            for (Split split : splits) {
                result.add(authResult == null ? split : new QueryAuthSplit(split, authResult));
            }
            return result;
        }
    }
}
