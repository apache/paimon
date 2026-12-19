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
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputView;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.source.DataFilePlan;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DataTableScan;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.PartitionTopNUtils;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.SplitSerializer;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SegmentsCache;
import org.apache.paimon.utils.TypeUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * A {@link FileStoreTable} which reads from two branches with partition-level merging. When {@code
 * wrappedFirst} is true, the wrapped table has read priority (fallback mode). When {@code
 * wrappedFirst} is false, the other table has read priority (primary mode). Write operations are
 * always delegated to the wrapped table (current branch).
 */
public class FallbackReadFileStoreTable extends DelegatedFileStoreTable {

    private static final Logger LOG = LoggerFactory.getLogger(FallbackReadFileStoreTable.class);

    private static final long EMPTY_BRANCH_SNAPSHOT_ID = -1;

    private final FileStoreTable other;
    private final boolean wrappedFirst;

    public FallbackReadFileStoreTable(
            FileStoreTable wrapped, FileStoreTable other, boolean wrappedFirst) {
        super(wrapped);
        this.other = other;
        this.wrappedFirst = wrappedFirst;

        Preconditions.checkArgument(!(wrapped instanceof FallbackReadFileStoreTable));
        if (other instanceof FallbackReadFileStoreTable) {
            // ChainGroupReadTable need to be wrapped again
            if (!(other instanceof ChainGroupReadTable)) {
                throw new IllegalArgumentException(
                        "This is a bug, perhaps there is a recursive call.");
            }
        }
    }

    public FileStoreTable other() {
        return other;
    }

    /** Returns the branch table that produced {@code split}, matching {@link Read#createReader}. */
    public FileStoreTable tableForSplit(Split split) {
        if (split instanceof FallbackSplit) {
            FallbackSplit fallbackSplit = (FallbackSplit) split;
            FileStoreTable target =
                    fallbackSplit.isFallback()
                            ? (wrappedFirst ? other : wrapped)
                            : (wrappedFirst ? wrapped : other);
            Split inner = fallbackSplit.wrapped();
            if (target instanceof FallbackReadFileStoreTable && inner != split) {
                return ((FallbackReadFileStoreTable) target).tableForSplit(inner);
            }
            return target;
        }
        return wrapped;
    }

    @Override
    public FileStoreTable copy(Map<String, String> dynamicOptions) {
        return new FallbackReadFileStoreTable(
                wrapped.copy(dynamicOptions),
                other.copy(rewriteOtherOptions(dynamicOptions)),
                wrappedFirst);
    }

    @Override
    public FileStoreTable copy(TableSchema newTableSchema) {
        Map<String, String> otherOptions = new HashMap<>(newTableSchema.options());
        String snapshotKey = CoreOptions.SCAN_SNAPSHOT_ID.key();
        String versionKey = CoreOptions.SCAN_VERSION.key();
        if (!coreOptions().isChainTable()
                && wrapped.coreOptions().scanSnapshotId() != null
                && other.coreOptions().scanSnapshotId() != null
                && Objects.equals(otherOptions.get(snapshotKey), wrapped.options().get(snapshotKey))
                && Objects.equals(
                        otherOptions.get(versionKey), wrapped.options().get(versionKey))) {
            // A schema copy with the same selector keeps the already resolved branch snapshot.
            otherOptions.remove(snapshotKey);
            otherOptions.remove(versionKey);
            otherOptions = rewriteOtherOptions(otherOptions);
            otherOptions.put(snapshotKey, other.options().get(snapshotKey));
        } else {
            otherOptions = rewriteOtherOptions(otherOptions);
        }
        if (!coreOptions().isChainTable()) {
            otherOptions.put(CoreOptions.BRANCH.key(), other.coreOptions().branch());
        }
        return new FallbackReadFileStoreTable(
                wrapped.copy(newTableSchema),
                other.copy(newTableSchema.copy(otherOptions)),
                wrappedFirst);
    }

    @Override
    public FileStoreTable copyWithoutQueryAuth() {
        return new FallbackReadFileStoreTable(
                wrapped.copyWithoutQueryAuth(), other.copyWithoutQueryAuth(), wrappedFirst);
    }

    @Override
    public FileStoreTable copyWithoutTimeTravel(Map<String, String> dynamicOptions) {
        return new FallbackReadFileStoreTable(
                wrapped.copyWithoutTimeTravel(dynamicOptions),
                other.copyWithoutTimeTravel(rewriteOtherOptions(dynamicOptions)),
                wrappedFirst);
    }

    @Override
    public FileStoreTable copyWithLatestSchema() {
        return new FallbackReadFileStoreTable(
                wrapped.copyWithLatestSchema(), other.copyWithLatestSchema(), wrappedFirst);
    }

    @Override
    public FileStoreTable switchToBranch(String branchName) {
        return new FallbackReadFileStoreTable(
                switchWrappedToBranch(branchName), other, wrappedFirst);
    }

    @Override
    public void setFileFormatMetadataCache(FileReadCache cache) {
        super.setFileFormatMetadataCache(cache);
        other.setFileFormatMetadataCache(cache);
    }

    @Override
    public void setGlobalIndexCache(GlobalIndexCache cache) {
        super.setGlobalIndexCache(cache);
        other.setGlobalIndexCache(cache);
    }

    @Override
    public void setManifestCache(SegmentsCache<Path> manifestCache) {
        super.setManifestCache(manifestCache);
        other.setManifestCache(manifestCache);
    }

    @Override
    public void setManifestSidecarCache(SegmentsCache<Path> manifestSidecarCache) {
        super.setManifestSidecarCache(manifestSidecarCache);
        other.setManifestSidecarCache(manifestSidecarCache);
    }

    protected FileStoreTable switchWrappedToBranch(String branchName) {
        Optional<TableSchema> optionalSchema =
                wrapped.schemaManager().copyWithBranch(branchName).latest();
        Preconditions.checkArgument(
                optionalSchema.isPresent(), "Branch " + branchName + " does not exist");

        TableSchema branchSchema = optionalSchema.get();
        Options branchOptions = new Options(branchSchema.options());
        branchOptions.set(CoreOptions.BRANCH, branchName);
        branchSchema = branchSchema.copy(branchOptions.toMap());

        // Create branch-aware CatalogEnvironment so that REST snapshot loading
        // targets the branch table (e.g. tableName$branch_branchName) instead of main.
        CatalogEnvironment wrappedEnv = wrapped.catalogEnvironment();
        CatalogEnvironment branchEnv = wrappedEnv;
        Identifier wrappedId = wrappedEnv.identifier();
        if (wrappedId != null) {
            branchEnv =
                    wrappedEnv.copy(
                            new Identifier(
                                    wrappedId.getDatabaseName(),
                                    wrappedId.getTableName(),
                                    branchName,
                                    wrappedId.getSystemTableName()));
        }

        return FileStoreTableFactory.createWithoutFallbackBranch(
                wrapped.fileIO(), wrapped.location(), branchSchema, new Options(), branchEnv);
    }

    protected Map<String, String> rewriteOtherOptions(Map<String, String> options) {
        Map<String, String> result = new HashMap<>(options);

        // branch of other table should never change
        String branchKey = CoreOptions.BRANCH.key();
        if (options.containsKey(branchKey)) {
            result.put(branchKey, other.options().get(branchKey));
        }

        // snapshot ids may be different between the main branch and the other branch,
        // so we need to convert main branch snapshot id to millisecond,
        // then convert millisecond to other branch snapshot id
        String scanSnapshotIdOptionKey = CoreOptions.SCAN_SNAPSHOT_ID.key();
        String scanSnapshotId = options.get(scanSnapshotIdOptionKey);
        String scanVersionOptionKey = CoreOptions.SCAN_VERSION.key();
        String scanVersion = options.get(scanVersionOptionKey);
        if (scanSnapshotId == null
                && scanVersion != null
                && scanVersion.chars().allMatch(Character::isDigit)) {
            result.remove(scanVersionOptionKey);
            // Preserve the meaning of a forwarded numeric version across branches.
            if (wrapped.tagManager().tagExists(scanVersion)) {
                result.put(CoreOptions.SCAN_TAG_NAME.key(), scanVersion);
            } else {
                scanSnapshotId = scanVersion;
            }
        }
        if (scanSnapshotId != null) {
            long id = Long.parseLong(scanSnapshotId);
            long millis = wrapped.snapshotManager().snapshot(id).timeMillis();
            Snapshot otherSnapshot = otherSnapshotAt(millis);
            if (otherSnapshot == null) {
                // Preserve the original snapshot-1 fallback for chain tables.
                result.put(
                        scanSnapshotIdOptionKey,
                        String.valueOf(
                                coreOptions().isChainTable()
                                        ? Snapshot.FIRST_SNAPSHOT_ID
                                        : EMPTY_BRANCH_SNAPSHOT_ID));
            } else {
                result.put(scanSnapshotIdOptionKey, String.valueOf(otherSnapshot.id()));
            }
        }

        // bucket number of main branch and other branch are very likely different,
        // so we remove bucket in options to use other branch's bucket number
        result.remove(CoreOptions.BUCKET.key());

        return result;
    }

    @Nullable
    private Snapshot otherSnapshotAt(long millis) {
        Snapshot snapshot = other.snapshotManager().earlierOrEqualTimeMills(millis);
        return snapshot == null && !coreOptions().isChainTable()
                ? other.snapshotManager().earliestSnapshot()
                : snapshot;
    }

    /** Resolve both branches once for data reads and partition listing. */
    public FileStoreTable pinBranchSnapshots(Snapshot current) {
        // A fixed snapshot on one branch does not pin the other branch.
        if (coreOptions().isChainTable()
                || (coreOptions().scanSnapshotId() != null
                        && other.coreOptions().scanSnapshotId() != null)) {
            return this;
        }
        return new PinnedBranchTable(this, current);
    }

    private static final class PinnedBranchTable extends FallbackReadFileStoreTable {
        private final Snapshot current;
        @Nullable private final Snapshot pinned;
        @Nullable private final RuntimeException failure;

        private PinnedBranchTable(FallbackReadFileStoreTable table, Snapshot current) {
            super(table.wrapped, table.other, table.wrappedFirst);
            this.current = current;
            Snapshot resolved = null;
            RuntimeException error = null;
            try {
                resolved = table.resolveOtherSnapshot(current);
            } catch (RuntimeException e) {
                // An exact index match never needs to open the branch.
                error = e;
            }
            this.pinned = resolved;
            this.failure = error;
        }

        @Override
        public DataTableScan newFallbackScan(Function<FileStoreTable, DataTableScan> scanCreator) {
            if (failure != null) {
                throw failure;
            }
            return super.createFallbackScan(
                    pinned == null,
                    branch -> {
                        DataTableScan scan = scanCreator.apply(branch);
                        DataEvolutionBatchScan.pinStartingSnapshot(
                                scan, branch == other() ? pinned : current);
                        return scan;
                    });
        }
    }

    @Nullable
    private Snapshot resolveOtherSnapshot(Snapshot current) {
        if (other.snapshotManager().latestSnapshotId() == null) {
            return null;
        }
        CoreOptions options = other.coreOptions();
        String tag = coreOptions().scanTagName();
        // Align by time only when there is no selector or the shared tag is missing.
        if (!TimeTravelUtil.hasTimeTravelOptions(options.toConfiguration())
                || (tag != null
                        && (tag.equals(options.scanTagName()) || tag.equals(options.scanVersion()))
                        && !other.tagManager().tagExists(tag))) {
            Snapshot snapshot = otherSnapshotAt(current.timeMillis());
            if (snapshot != null) {
                validateSnapshotTime(current, snapshot);
            }
            return snapshot;
        }
        return TimeTravelUtil.tryTravelToSnapshot(other).orElse(null);
    }

    @Override
    public DataTableScan newScan() {
        return newFallbackScan(FileStoreTable::newScan);
    }

    @Override
    public DataTableScan newScan(SnapshotReaderFactory snapshotReaderFactory) {
        return newFallbackScan(table -> table.newScan(snapshotReaderFactory));
    }

    public DataTableScan newFallbackScan(Function<FileStoreTable, DataTableScan> scanCreator) {
        boolean otherIsEmpty =
                !coreOptions().isChainTable()
                        && Objects.equals(
                                other.coreOptions().scanSnapshotId(), EMPTY_BRANCH_SNAPSHOT_ID);
        return createFallbackScan(otherIsEmpty, scanCreator);
    }

    private DataTableScan createFallbackScan(
            boolean otherIsEmpty, Function<FileStoreTable, DataTableScan> scanCreator) {
        if (!otherIsEmpty) {
            validateSchema();
        }
        FileStoreTable first = wrappedFirst ? wrapped : other;
        FileStoreTable second = wrappedFirst ? other : wrapped;
        if (coreOptions().isChainTable()) {
            return new FallbackReadScan(first, second, wrapped.schema(), scanCreator);
        }
        if (otherIsEmpty) {
            LOG.warn(
                    "Skipping branch '{}' because it was empty when resolving this read of branch '{}'.",
                    other.coreOptions().branch(),
                    wrapped.coreOptions().branch());
        } else {
            validateSnapshotTime();
        }
        return new FallbackReadScan(
                first,
                second,
                wrapped.schema(),
                table -> {
                    if (table == other && otherIsEmpty) {
                        return new EmptyBranchScan();
                    }
                    return scanCreator.apply(table);
                });
    }

    private void validateSnapshotTime() {
        Long mainId = wrapped.coreOptions().scanSnapshotId();
        Long otherId = other.coreOptions().scanSnapshotId();
        if (mainId == null || otherId == null) {
            return;
        }
        validateSnapshotTime(
                wrapped.snapshotManager().snapshot(mainId),
                other.snapshotManager().snapshot(otherId));
    }

    private void validateSnapshotTime(Snapshot mainSnapshot, Snapshot otherSnapshot) {
        if (otherSnapshot.timeMillis() <= mainSnapshot.timeMillis()) {
            return;
        }
        Preconditions.checkArgument(
                coreOptions()
                        .toConfiguration()
                        .get(CoreOptions.SCAN_FALLBACK_BRANCH_ALLOW_EARLIEST_SNAPSHOT),
                "Snapshot %s (time %s) of branch '%s' is later than the requested snapshot %s (time %s). "
                        + "Set '%s' to true to allow reading it.",
                otherSnapshot.id(),
                otherSnapshot.timeMillis(),
                other.coreOptions().branch(),
                mainSnapshot.id(),
                mainSnapshot.timeMillis(),
                CoreOptions.SCAN_FALLBACK_BRANCH_ALLOW_EARLIEST_SNAPSHOT.key());
        LOG.warn(
                "Reading snapshot {} (time {}) of branch '{}' after the requested time {} because '{}' is enabled.",
                otherSnapshot.id(),
                otherSnapshot.timeMillis(),
                other.coreOptions().branch(),
                mainSnapshot.timeMillis(),
                CoreOptions.SCAN_FALLBACK_BRANCH_ALLOW_EARLIEST_SNAPSHOT.key());
    }

    private static class EmptyBranchScan implements DataTableScan {

        @Override
        public DataTableScan withShard(int indexOfThisSubtask, int numberOfParallelSubtasks) {
            return this;
        }

        @Override
        public InnerTableScan withFilter(Predicate predicate) {
            return this;
        }

        @Override
        public InnerTableScan withInternalPartitionFilter(PartitionPredicate partitionPredicate) {
            return this;
        }

        @Override
        public Plan plan() {
            return new DataFilePlan<>(Collections.emptyList());
        }

        @Override
        public List<PartitionEntry> listPartitionEntries() {
            return Collections.emptyList();
        }
    }

    protected void validateSchema() {
        String mainBranch = wrapped.coreOptions().branch();
        String otherBranch = other.coreOptions().branch();
        RowType mainRowType = wrapped.schema().logicalRowType();
        RowType otherRowType = other.schema().logicalRowType();
        Preconditions.checkArgument(
                sameRowTypeIgnoreNullable(mainRowType, otherRowType),
                "Branch %s and %s does not have the same row type. "
                        + "This validation is triggered because '%s' is configured to '%s'. "
                        + "The fallback branch must have the same schema as the main branch.\n"
                        + "Row type of branch %s is %s.\n"
                        + "Row type of branch %s is %s.",
                mainBranch,
                otherBranch,
                CoreOptions.SCAN_FALLBACK_BRANCH.key(),
                otherBranch,
                mainBranch,
                mainRowType,
                otherBranch,
                otherRowType);
    }

    private boolean sameRowTypeIgnoreNullable(RowType mainRowType, RowType otherRowType) {
        if (mainRowType.getFieldCount() != otherRowType.getFieldCount()) {
            return false;
        }
        for (int i = 0; i < mainRowType.getFieldCount(); i++) {
            DataType mainType = mainRowType.getFields().get(i).type();
            DataType otherType = otherRowType.getFields().get(i).type();
            if (!mainType.equalsIgnoreNullable(otherType)) {
                return false;
            }
        }
        return true;
    }

    /** Split for fallback read. */
    public interface FallbackSplit extends Split {

        boolean isFallback();

        Split wrapped();
    }

    /** Other split (except DataSplit) fallback implementation. */
    public static class FallbackSplitImpl implements FallbackSplit {

        private static final long serialVersionUID = 1L;

        private Split split;
        private boolean isFallback;

        public FallbackSplitImpl(Split split, boolean isFallback) {
            this.split = split;
            this.isFallback = isFallback;
        }

        @Override
        public boolean isFallback() {
            return isFallback;
        }

        @Override
        public Split wrapped() {
            return split;
        }

        @Override
        public long rowCount() {
            return split.rowCount();
        }

        @Override
        public OptionalLong mergedRowCount() {
            return split.mergedRowCount();
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            SplitSerializer.serialize(this, new DataOutputViewStreamWrapper(out));
        }

        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            Split split = SplitSerializer.deserialize(new DataInputViewStreamWrapper(in));
            if (!(split instanceof FallbackSplitImpl)) {
                throw new IOException("Deserialized split is not a FallbackSplitImpl: " + split);
            }
            assign((FallbackSplitImpl) split);
        }

        private void assign(FallbackSplitImpl other) {
            this.split = other.split;
            this.isFallback = other.isFallback;
        }

        public void serialize(DataOutputView out) throws IOException {
            out.writeBoolean(isFallback);
            SplitSerializer.serialize(split, out);
        }

        public static FallbackSplitImpl deserialize(DataInputView in) throws IOException {
            boolean isFallback = in.readBoolean();
            Split split = SplitSerializer.deserialize(in);
            return new FallbackSplitImpl(split, isFallback);
        }
    }

    /** DataSplit fallback implementation. */
    public static class FallbackDataSplit extends DataSplit implements FallbackSplit {

        private static final long serialVersionUID = 1L;

        private boolean isFallback;

        private FallbackDataSplit(DataSplit dataSplit, boolean isFallback) {
            assign(dataSplit);
            this.isFallback = isFallback;
        }

        @Override
        public boolean equals(Object o) {
            return super.equals(o) && isFallback == ((FallbackDataSplit) o).isFallback;
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), isFallback);
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            serialize(new DataOutputViewStreamWrapper(out));
        }

        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            FallbackDataSplit split = deserialize(new DataInputViewStreamWrapper(in));
            assign(split);
            this.isFallback = split.isFallback;
        }

        @Override
        public void serialize(DataOutputView out) throws IOException {
            super.serialize(out);
            out.writeBoolean(isFallback);
        }

        public static FallbackDataSplit deserialize(DataInputView in) throws IOException {
            DataSplit dataSplit = DataSplit.deserialize(in);
            return new FallbackDataSplit(dataSplit, in.readBoolean());
        }

        @Override
        public boolean isFallback() {
            return isFallback;
        }

        @Override
        public Split wrapped() {
            return this;
        }
    }

    public static FallbackSplit toFallbackSplit(Split split, boolean fallback) {
        if (split instanceof DataSplit) {
            return new FallbackDataSplit((DataSplit) split, fallback);
        }
        return new FallbackSplitImpl(split, fallback);
    }

    /** Scan implementation for {@link FallbackReadFileStoreTable}. */
    public static class FallbackReadScan implements DataTableScan {

        protected final FileStoreTable wrappedTable;
        protected final FileStoreTable fallbackTable;
        protected final TableSchema tableSchema;
        protected final Function<FileStoreTable, DataTableScan> scanCreator;
        protected final DataTableScan mainScan;
        protected final DataTableScan fallbackScan;
        @Nullable protected RowType readType;
        private Set<String> userFilterFields = Collections.emptySet();
        private PartitionPredicate mainPartitionPredicate;
        private PartitionPredicate fallbackPartitionPredicate;
        @Nullable private PartitionPredicate internalPartitionPredicate;

        public FallbackReadScan(
                FileStoreTable wrappedTable,
                FileStoreTable fallbackTable,
                TableSchema tableSchema,
                Function<FileStoreTable, DataTableScan> scanCreator) {
            this.wrappedTable = wrappedTable;
            this.fallbackTable = fallbackTable;
            this.tableSchema = tableSchema;
            this.scanCreator = scanCreator;
            this.mainScan = scanCreator.apply(wrappedTable);
            this.fallbackScan = scanCreator.apply(fallbackTable);
        }

        @Override
        public FallbackReadScan withShard(int indexOfThisSubtask, int numberOfParallelSubtasks) {
            mainScan.withShard(indexOfThisSubtask, numberOfParallelSubtasks);
            fallbackScan.withShard(indexOfThisSubtask, numberOfParallelSubtasks);
            return this;
        }

        @Override
        public FallbackReadScan withFilter(Predicate predicate) {
            mainScan.withFilter(predicate);
            fallbackScan.withFilter(predicate);
            userFilterFields = PredicateVisitor.collectFieldNames(predicate);
            if (predicate != null) {
                Pair<Optional<PartitionPredicate>, List<Predicate>> pair =
                        PartitionPredicate.splitPartitionPredicatesAndDataPredicates(
                                predicate,
                                tableSchema.logicalRowType(),
                                tableSchema.partitionKeys());
                setPartitionPredicate(pair.getLeft().orElse(null));
            }
            return this;
        }

        @Override
        public FallbackReadScan withReadType(@Nullable RowType readType) {
            this.readType = readType;
            mainScan.withReadType(readType);
            fallbackScan.withReadType(readType);
            return this;
        }

        @Override
        public FallbackReadScan withRowRanges(List<Range> ranges) {
            mainScan.withRowRanges(ranges);
            fallbackScan.withRowRanges(ranges);
            return this;
        }

        @Override
        public FallbackReadScan withRowRangeIndex(RowRangeIndex index) {
            mainScan.withRowRangeIndex(index);
            fallbackScan.withRowRangeIndex(index);
            return this;
        }

        @Override
        public FallbackReadScan withLimit(long limit) {
            mainScan.withLimit(limit);
            fallbackScan.withLimit(limit);
            return this;
        }

        @Override
        public FallbackReadScan withPartitionFilter(Map<String, String> partitionSpec) {
            mainScan.withPartitionFilter(partitionSpec);
            fallbackScan.withPartitionFilter(partitionSpec);
            if (partitionSpec != null) {
                setPartitionPredicate(
                        PartitionPredicate.fromMap(
                                tableSchema.logicalPartitionType(),
                                partitionSpec,
                                CoreOptions.fromMap(tableSchema.options()).partitionDefaultName()));
            }
            return this;
        }

        @Override
        public FallbackReadScan withPartitionFilter(List<BinaryRow> partitions) {
            mainScan.withPartitionFilter(partitions);
            fallbackScan.withPartitionFilter(partitions);
            if (partitions != null) {
                setPartitionPredicate(
                        PartitionPredicate.fromMultiple(
                                tableSchema.logicalPartitionType(), partitions));
            }
            return this;
        }

        @Override
        public InnerTableScan withPartitionsFilter(List<Map<String, String>> partitions) {
            mainScan.withPartitionsFilter(partitions);
            fallbackScan.withPartitionsFilter(partitions);
            if (partitions != null) {
                setPartitionPredicate(
                        PartitionPredicate.fromMaps(
                                tableSchema.logicalPartitionType(),
                                partitions,
                                CoreOptions.fromMap(tableSchema.options()).partitionDefaultName()));
            }
            return this;
        }

        @Override
        public InnerTableScan withPartitionFilter(PartitionPredicate partitionPredicate) {
            mainScan.withPartitionFilter(partitionPredicate);
            fallbackScan.withPartitionFilter(partitionPredicate);
            if (partitionPredicate != null) {
                setPartitionPredicate(partitionPredicate);
            }
            return this;
        }

        @Override
        public InnerTableScan withInternalPartitionFilter(PartitionPredicate partitionPredicate) {
            mainScan.withInternalPartitionFilter(partitionPredicate);
            fallbackScan.withInternalPartitionFilter(partitionPredicate);
            this.internalPartitionPredicate = partitionPredicate;
            return this;
        }

        @Override
        public FallbackReadScan withPartitionFilter(Predicate partitionPredicate) {
            mainScan.withPartitionFilter(partitionPredicate);
            fallbackScan.withPartitionFilter(partitionPredicate);
            if (partitionPredicate != null) {
                setPartitionPredicate(
                        PartitionPredicate.fromPredicate(
                                tableSchema.logicalPartitionType(), partitionPredicate));
            }
            return this;
        }

        public InnerTableScan withPartitionFilter(
                PartitionPredicate mainPartitionPredicate,
                PartitionPredicate fallbackPartitionPredicate) {
            mainScan.withPartitionFilter(mainPartitionPredicate);
            fallbackScan.withPartitionFilter(fallbackPartitionPredicate);
            setPartitionPredicate(mainPartitionPredicate, fallbackPartitionPredicate);
            return this;
        }

        @Override
        public FallbackReadScan withBucketFilter(Filter<Integer> bucketFilter) {
            mainScan.withBucketFilter(bucketFilter);
            fallbackScan.withBucketFilter(bucketFilter);
            return this;
        }

        @Override
        public FallbackReadScan withLevelFilter(Filter<Integer> levelFilter) {
            mainScan.withLevelFilter(levelFilter);
            fallbackScan.withLevelFilter(levelFilter);
            return this;
        }

        @Override
        public FallbackReadScan withMetricRegistry(MetricRegistry metricRegistry) {
            mainScan.withMetricRegistry(metricRegistry);
            fallbackScan.withMetricRegistry(metricRegistry);
            return this;
        }

        @Override
        public InnerTableScan withTopN(TopN topN) {
            mainScan.withTopN(topN);
            fallbackScan.withTopN(topN);
            return this;
        }

        @Override
        public InnerTableScan dropStats() {
            mainScan.dropStats();
            fallbackScan.dropStats();
            return this;
        }

        /**
         * Builds a plan for fallback read.
         *
         * <p>Partitions that exist in the main branch (based on partition predicates only) are
         * treated as complete and are read from the main branch with the full predicate. Partitions
         * that exist only in the fallback branch are read from the fallback branch.
         */
        @Override
        public TableScan.Plan plan() {
            List<Split> splits = new ArrayList<>();
            Set<BinaryRow> completePartitions =
                    new HashSet<>(newPartitionListingScan(true).listPartitions());
            for (Split split : mainScan.plan().splits()) {
                splits.add(toFallbackSplit(split, false));
            }

            List<BinaryRow> remainingPartitions =
                    newPartitionListingScan(false).listPartitions().stream()
                            .filter(p -> !completePartitions.contains(p))
                            .collect(Collectors.toList());
            if (!remainingPartitions.isEmpty()) {
                // Restrict fallback reads to partitions missing from the main branch.
                fallbackScan.withInternalPartitionFilter(
                        PartitionPredicate.fromMultiple(
                                tableSchema.logicalPartitionType(), remainingPartitions));
                for (Split split : fallbackScan.plan().splits()) {
                    splits.add(toFallbackSplit(split, true));
                }
            }
            return new DataFilePlan<>(splits);
        }

        @Override
        public List<PartitionEntry> listPartitionEntries() {
            DataTableScan mainListingScan = newPartitionListingScan(true);
            DataTableScan fallbackListingScan = newPartitionListingScan(false);
            List<PartitionEntry> partitionEntries =
                    new ArrayList<>(mainListingScan.listPartitionEntries());
            Set<BinaryRow> partitions =
                    partitionEntries.stream()
                            .map(PartitionEntry::partition)
                            .collect(Collectors.toSet());
            List<PartitionEntry> fallBackPartitionEntries =
                    fallbackListingScan.listPartitionEntries();
            fallBackPartitionEntries.stream()
                    .filter(e -> !partitions.contains(e.partition()))
                    .forEach(partitionEntries::add);
            return partitionEntries;
        }

        @Override
        public List<BinaryRow> topNPartitions(int num, int partitionFieldCount) {
            return PartitionTopNUtils.topNFileStorePartitions(
                    listPartitionEntries(),
                    tableSchema.logicalPartitionType(),
                    num,
                    partitionFieldCount);
        }

        protected void setPartitionPredicate(PartitionPredicate predicate) {
            setPartitionPredicate(predicate, predicate);
        }

        protected void setPartitionPredicate(
                PartitionPredicate mainPartitionPredicate,
                PartitionPredicate fallbackPartitionPredicate) {
            this.mainPartitionPredicate = mainPartitionPredicate;
            this.fallbackPartitionPredicate = fallbackPartitionPredicate;
            this.internalPartitionPredicate = null;
        }

        protected PartitionPredicate getMainPartitionPredicate() {
            return mainPartitionPredicate;
        }

        protected PartitionPredicate getFallbackPartitionPredicate() {
            return fallbackPartitionPredicate;
        }

        private DataTableScan newPartitionListingScan(boolean isMain) {
            DataTableScan scan = scanCreator.apply(isMain ? wrappedTable : fallbackTable);
            configureBranchScan(scan, isMain);
            return scan;
        }

        @Nullable
        protected RowType branchReadType() {
            // Include projected and user-filter columns in internal scans' authorization requests.
            // Carry filter dependencies through the read type: pushing value predicates here could
            // change fallback partition ownership or discard records needed for chain merging.
            return readType == null
                    ? null
                    : TypeUtils.withMissingFields(
                            tableSchema.logicalRowType(), readType, userFilterFields);
        }

        /** Applies the shared read type and partition conditions to a newly created branch scan. */
        protected void configureBranchScan(DataTableScan scan, boolean isMain) {
            scan.withReadType(branchReadType());
            if (isMain && getMainPartitionPredicate() != null) {
                scan.withPartitionFilter(getMainPartitionPredicate());
            } else if (!isMain && getFallbackPartitionPredicate() != null) {
                scan.withPartitionFilter(getFallbackPartitionPredicate());
            }
            if (internalPartitionPredicate != null) {
                // Replace the physical partition filter while preserving the user partition-filter
                // authorization fields registered above. Columns referenced only by the internal
                // filter are not added to authorization.
                scan.withInternalPartitionFilter(internalPartitionPredicate);
            }
        }
    }

    @Override
    public InnerTableRead newRead() {
        return new Read();
    }

    private class Read implements InnerTableRead {

        private final InnerTableRead mainRead;
        private final InnerTableRead fallbackRead;
        private final InnerTableRead wrappedRead;
        private final boolean fallbackReadFailFast;

        private Read() {
            FileStoreTable first = wrappedFirst ? wrapped : other;
            FileStoreTable second = wrappedFirst ? other : wrapped;
            this.mainRead = first.newRead();
            this.fallbackRead = second.newRead();
            this.wrappedRead = wrappedFirst ? mainRead : fallbackRead;
            this.fallbackReadFailFast =
                    wrapped.coreOptions()
                            .toConfiguration()
                            .get(CoreOptions.SCAN_FALLBACK_BRANCH_READ_FAIL_FAST);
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
            if (split instanceof FallbackSplit) {
                FallbackSplit fallbackSplit = (FallbackSplit) split;
                Split wrappedSplit = fallbackSplit.wrapped();
                if (fallbackSplit.isFallback()) {
                    try {
                        return fallbackRead.createReader(wrappedSplit);
                    } catch (Exception e) {
                        if (fallbackReadFailFast) {
                            if (e instanceof IOException) {
                                throw (IOException) e;
                            }
                            if (e instanceof RuntimeException) {
                                throw (RuntimeException) e;
                            }
                            throw new IOException(
                                    "Failed to read fallback branch split: " + wrappedSplit, e);
                        }
                        LOG.error(
                                "Reading from supplemental branch has problems: {}",
                                wrappedSplit,
                                e);
                    }
                }
                return mainRead.createReader(wrappedSplit);
            }
            // Plain splits come from newSnapshotReader(), which plans the wrapped table.
            return wrappedRead.createReader(split);
        }
    }
}
