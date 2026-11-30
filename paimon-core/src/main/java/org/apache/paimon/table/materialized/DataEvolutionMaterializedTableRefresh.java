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

package org.apache.paimon.table.materialized;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.format.row.RowFileFormatFactory;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.StringUtils;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.type.TypeReference;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.paimon.Snapshot.MATERIALIZED_TABLE_REFRESH_CHECKPOINT;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.table.BucketMode.UNAWARE_BUCKET;
import static org.apache.paimon.table.SpecialFields.rowTypeWithRowId;
import static org.apache.paimon.table.sink.BatchWriteBuilder.COMMIT_IDENTIFIER;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.apache.paimon.utils.InternalRowUtils.createNullCheckingFieldGetter;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Refreshes a ROW materialization of a deterministic single-table projection and filter. */
@Experimental
public final class DataEvolutionMaterializedTableRefresh {

    public static final String SOURCE_ROW_ID = "source_row_id";

    private static final String SNAPSHOT_ID = "snapshot-id";
    private static final int MAX_TARGET_LOOKUP_RANGES = 128;

    private final FileStoreTable source;
    private final FileStoreTable target;
    private final List<String> inputColumns;
    private final Projection projection;

    /**
     * The projection receives the named source columns in the supplied order. The dedicated target
     * stores a BIGINT source_row_id in addition to the projected columns. Use a dedicated target
     * for each source and projection. Reload the table handles when their schemas change.
     */
    public DataEvolutionMaterializedTableRefresh(
            FileStoreTable source,
            FileStoreTable target,
            List<String> inputColumns,
            Projection projection) {
        validateTarget(target);
        validateSource(source, target);
        validateReadScope(target, "target");
        checkArgument(
                new HashSet<>(inputColumns).size() == inputColumns.size()
                        && !inputColumns.contains(SpecialFields.ROW_ID.name()),
                "Use distinct source columns. Row identity is maintained by the refresher.");
        this.source = source;
        this.target = target;
        this.inputColumns = new ArrayList<>(inputColumns);
        this.projection = Objects.requireNonNull(projection);
    }

    /**
     * Applies one pinned source snapshot and returns its ID, or zero for an empty source. Retry
     * this method to replan if a concurrent commit changes the target head before publication.
     */
    public long refresh() throws Exception {
        TableSchema targetSchema = currentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        SnapshotManager sourceSnapshots = source.snapshotManager();
        Snapshot head = sourceSnapshots.latestSnapshot();
        currentSchema(source, "source");
        FileStoreTable input = head == null ? source : atSnapshot(source, head);
        RowType outputType = target.rowType();
        validateBlobFields(input, inputColumns, "source");
        RowType inputType = input.rowType().project(inputColumns);
        int sourceIdIndex = outputType.getFieldIndex(SOURCE_ROW_ID);
        checkArgument(
                sourceIdIndex >= 0 && outputType.getTypeAt(sourceIdIndex) instanceof BigIntType,
                "The target must contain a BIGINT %s field.",
                SOURCE_ROW_ID);

        long headId = snapshotId(head);
        String sourceId = sourceIdentity(source);
        Snapshot.RefreshState state =
                new Snapshot.RefreshState(Collections.singletonMap(sourceId, headId));
        Long previousId = previousSnapshotId(base, sourceId);
        if (Objects.equals(headId, previousId)) {
            return headId;
        }

        Snapshot start = startSnapshot(sourceSnapshots, previousId);
        Optional<List<Range>> changes = Optional.empty();
        if (start != null && head != null) {
            Set<Integer> dependencies =
                    inputType.getFields().stream().map(DataField::id).collect(Collectors.toSet());
            changes = new DataEvolutionChangePlanner(input).plan(start, head, dependencies);
        }
        boolean overwrite = !changes.isPresent();
        List<Range> ranges = changes.orElse(Collections.emptyList());
        Row materializedRow = new Row(outputType, sourceIdIndex);
        Map<Long, TargetRow> oldRows = new HashMap<>();
        if (!overwrite && !ranges.isEmpty()) {
            // IDs first allocated after the starting snapshot cannot already exist in the target.
            List<Range> oldRanges =
                    ranges.stream()
                            .filter(range -> range.from < start.nextRowId())
                            .map(
                                    range ->
                                            new Range(
                                                    range.from,
                                                    Math.min(range.to, start.nextRowId() - 1)))
                            .collect(Collectors.toList());
            if (!oldRanges.isEmpty()) {
                oldRows = readTargetRows(base, oldRanges, materializedRow);
            }
        }

        Map<Long, TargetRow> previousRows = oldRows;
        String commitUser = newCommitUser();
        try (TableWriteImpl<?> write = writeTable(target).newWrite(commitUser)) {
            commitRefresh(
                    target,
                    base,
                    state,
                    newCommit(target, targetSchema, base, commitUser, overwrite),
                    (committable, delete) -> {
                        if (head != null && (overwrite || !ranges.isEmpty())) {
                            writeChanges(
                                    input,
                                    inputType,
                                    overwrite ? null : ranges,
                                    previousRows,
                                    materializedRow,
                                    write,
                                    delete);
                        }
                        write.prepareCommit(false, COMMIT_IDENTIFIER)
                                .forEach(committable::addFileCommittable);
                    });
        }
        return headId;
    }

    static void commitRefresh(
            FileStoreTable target,
            @Nullable Snapshot base,
            Snapshot.RefreshState state,
            TableCommitImpl tableCommit,
            StageChanges changes)
            throws Exception {
        ManifestCommittable committable = new ManifestCommittable(COMMIT_IDENTIFIER);
        committable.addProperty(ManifestCommittable.REFRESH_STATE, JsonSerdeUtil.toJson(state));
        TargetDeletes deletes = new TargetDeletes(target.coreOptions().deletionVectorBitmap64());
        try (TableCommitImpl commit = tableCommit) {
            try {
                changes.stage(committable, deletes);
                if (!deletes.files.isEmpty()) {
                    prepareDeletions(target, base, deletes.files, committable);
                }
                commit.commit(committable);
            } catch (Exception | Error e) {
                if (!commit.snapshotPublicationAttempted()) {
                    abort(commit, committable, e);
                }
                throw e;
            }
        }
    }

    static String newCommitUser() {
        return "materialized-table-" + UUID.randomUUID();
    }

    static FileStoreTable writeTable(FileStoreTable target) {
        return target.copyWithoutTimeTravel(
                new Options().set(CoreOptions.WRITE_ONLY, true).toMap());
    }

    private void writeChanges(
            FileStoreTable input,
            RowType inputType,
            @Nullable List<Range> ranges,
            Map<Long, TargetRow> oldRows,
            Row materializedRow,
            TableWriteImpl<?> write,
            Consumer<TargetRow> delete)
            throws Exception {
        RowType readType = rowTypeWithRowId(inputType);
        ReadBuilder builder = input.newReadBuilder().withReadType(readType);
        if (ranges != null) {
            builder.withRowRanges(ranges);
        }
        List<Split> splits = builder.newScan().plan().splits();
        ProjectedRow projectedInput = ProjectedRow.from(inputType, readType);
        try (RecordReaderIterator<InternalRow> iterator =
                new RecordReaderIterator<>(builder.newRead().createReader(splits))) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                long id = row.getLong(inputType.getFieldCount());
                TargetRow old = oldRows.remove(id);
                InternalRow value = projection.project(projectedInput.replaceRow(row));
                BinaryRow result = value == null ? null : materializedRow.create(id, value);
                if (old != null && Objects.equals(old.value, result)) {
                    continue;
                }
                if (old != null) {
                    delete.accept(old);
                }
                if (result != null) {
                    write.write(result);
                }
            }
        }
        oldRows.values().forEach(delete);
    }

    private Map<Long, TargetRow> readTargetRows(
            Snapshot base, List<Range> ranges, Row materializedRow) throws Exception {
        FileStoreTable pinned = atSnapshot(target, base);
        RowType type = rowTypeWithRowId(pinned.rowType());
        PredicateBuilder predicate = new PredicateBuilder(type);
        List<Predicate> bounds = new ArrayList<>();
        // Use a bounded filter for stats and index pruning. Match exact IDs after the read.
        for (Range range : Range.coalesceSorted(ranges, MAX_TARGET_LOOKUP_RANGES)) {
            bounds.add(predicate.between(materializedRow.sourceIdIndex, range.from, range.to));
        }
        ReadBuilder builder =
                pinned.newReadBuilder().withReadType(type).withFilter(PredicateBuilder.or(bounds));
        RowRangeIndex requested = RowRangeIndex.create(ranges);
        Map<Long, TargetRow> results = new HashMap<>();
        ProjectedRow value = ProjectedRow.from(pinned.rowType(), type);
        scanTargetRows(
                builder,
                type.getFieldCount() - 1,
                row -> {
                    checkState(
                            !row.isNullAt(materializedRow.sourceIdIndex), "Missing source row ID.");
                    long id = row.getLong(materializedRow.sourceIdIndex);
                    return requested.intersects(id, id);
                },
                (row, partition, anchor, position) -> {
                    long id = row.getLong(materializedRow.sourceIdIndex);
                    TargetRow old =
                            new TargetRow(
                                    materializedRow
                                            .serializer
                                            .toBinaryRow(value.replaceRow(row))
                                            .copy(),
                                    partition,
                                    anchor,
                                    position);
                    checkState(results.put(id, old) == null, "Duplicate source row ID %s.", id);
                });
        return results;
    }

    static void scanTargetRows(
            ReadBuilder builder,
            int rowIdIndex,
            java.util.function.Predicate<InternalRow> matches,
            TargetRowConsumer consumer)
            throws Exception {
        scanTargetRows(builder, rowIdIndex, () -> true, matches, consumer);
    }

    static void scanTargetRows(
            ReadBuilder builder,
            int rowIdIndex,
            BooleanSupplier needsRows,
            java.util.function.Predicate<InternalRow> matches,
            TargetRowConsumer consumer)
            throws Exception {
        List<Split> splits = builder.newScan().plan().splits();
        TableRead reader = builder.newRead();
        for (Split split : splits) {
            if (!needsRows.getAsBoolean()) {
                break;
            }
            TargetRowLocations locations = new TargetRowLocations(split);
            try (RecordReaderIterator<InternalRow> iterator =
                    new RecordReaderIterator<>(reader.createReader(split))) {
                while (needsRows.getAsBoolean() && iterator.hasNext()) {
                    InternalRow row = iterator.next();
                    if (!matches.test(row)) {
                        continue;
                    }
                    long targetId = row.getLong(rowIdIndex);
                    Map.Entry<Long, DataFileMeta> entry = locations.anchor(targetId);
                    consumer.accept(
                            row,
                            locations.partition,
                            entry.getValue().fileName(),
                            targetId - entry.getKey());
                }
            }
        }
    }

    private static DataSplit dataSplit(Split split) {
        if (split instanceof IndexedSplit) {
            return ((IndexedSplit) split).dataSplit();
        }
        if (split instanceof IndexQuerySplit) {
            return ((IndexQuerySplit) split).dataSplit();
        }
        return (DataSplit) split;
    }

    private static void prepareDeletions(
            FileStoreTable table,
            Snapshot base,
            Map<BinaryRow, Map<String, DeletionVector>> deletes,
            ManifestCommittable committable) {
        IndexFileHandler handler = table.store().newIndexFileHandler();
        Set<Pair<BinaryRow, Integer>> affectedBuckets =
                deletes.keySet().stream()
                        .map(partition -> Pair.of(partition, UNAWARE_BUCKET))
                        .collect(Collectors.toSet());
        Map<BinaryRow, List<IndexManifestEntry>> priorIndexes =
                handler.scanBucketEntries(base, DELETION_VECTORS_INDEX, affectedBuckets).stream()
                        .collect(Collectors.groupingBy(IndexManifestEntry::partition));
        for (Map.Entry<BinaryRow, Map<String, DeletionVector>> partition : deletes.entrySet()) {
            BaseAppendDeleteFileMaintainer maintainer =
                    BaseAppendDeleteFileMaintainer.forUnawareAppend(
                            handler,
                            partition.getKey(),
                            priorIndexes.getOrDefault(partition.getKey(), Collections.emptyList()));
            partition.getValue().forEach(maintainer::notifyNewDeletionVector);
            List<IndexFileMeta> added = new ArrayList<>();
            List<IndexFileMeta> removed = new ArrayList<>();
            for (IndexManifestEntry entry : maintainer.persist()) {
                (entry.kind() == FileKind.ADD ? added : removed).add(entry.indexFile());
            }
            committable.addFileCommittable(
                    new CommitMessageImpl(
                                    partition.getKey(),
                                    UNAWARE_BUCKET,
                                    null,
                                    new DataIncrement(
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            added,
                                            removed),
                                    CompactIncrement.emptyIncrement())
                            .withCheckFromSnapshot(base.id()));
        }
    }

    static TableCommitImpl newCommit(
            FileStoreTable target,
            TableSchema targetSchema,
            @Nullable Snapshot base,
            String user,
            boolean overwrite) {
        FileStoreTable commitTable =
                overwrite
                        ? target.copyWithoutTimeTravel(
                                new Options()
                                        .set(CoreOptions.DYNAMIC_PARTITION_OVERWRITE, false)
                                        .toMap())
                        : target;
        TableCommitImpl commit = commitTable.newCommit(user);
        commit.withExpectedSnapshot(base, targetSchema).ignoreEmptyCommit(false);
        if (overwrite) {
            commit.withOverwrite(Collections.emptyMap());
        }
        return commit;
    }

    private static void abort(
            TableCommitImpl commit, ManifestCommittable committable, Throwable failure) {
        try {
            commit.abort(committable.fileCommittables());
        } catch (RuntimeException | Error cleanupFailure) {
            failure.addSuppressed(cleanupFailure);
        }
    }

    static void validateReadScope(FileStoreTable table, String role) {
        checkArgument(
                table instanceof AppendOnlyFileStoreTable,
                "The materialized table %s must read a single branch.",
                role);
        validateReadOptions(table.coreOptions(), role);
    }

    static void validateSource(FileStoreTable source, FileStoreTable target) {
        checkArgument(
                source.coreOptions().dataEvolutionEnabled(), "Expected a Data Evolution source.");
        checkArgument(
                !source.location().equals(target.location())
                        && !source.uuid().equals(target.uuid()),
                "Source and target must differ.");
        validateReadScope(source, "source");
    }

    static void validateTarget(FileStoreTable table) {
        CoreOptions options = table.coreOptions();
        checkArgument(
                options.dataEvolutionEnabled()
                        && options.deletionVectorsEnabled()
                        && RowFileFormatFactory.IDENTIFIER.equals(options.fileFormatString()),
                "Expected a ROW Data Evolution target with deletion vectors.");
        checkArgument(
                table.rowType().getFields().stream()
                        .noneMatch(
                                f -> f.defaultValue() != null || f.generationExpression() != null),
                "The materialized table target cannot use column defaults or generated columns.");
        validateBlobFields(table, table.rowType().getFieldNames(), "target");
    }

    static void validateBlobFields(FileStoreTable table, List<String> fields, String role) {
        checkArgument(
                Collections.disjoint(fields, table.coreOptions().blobInlineField()),
                "The materialized table %s cannot read BLOB descriptors or BLOB views.",
                role);
    }

    private static void validateReadOptions(CoreOptions options, String role) {
        Options configuration = options.toConfiguration();
        checkArgument(
                !options.isChainTable()
                        && StringUtils.isNullOrWhitespaceOnly(
                                configuration.get(CoreOptions.SCAN_FALLBACK_BRANCH))
                        && StringUtils.isNullOrWhitespaceOnly(
                                configuration.get(CoreOptions.SCAN_PRIMARY_BRANCH)),
                "The materialized table %s must read a single branch.",
                role);
        checkArgument(
                !TimeTravelUtil.hasTimeTravelOptions(configuration)
                        && (options.startupMode() == CoreOptions.StartupMode.LATEST_FULL
                                || options.startupMode() == CoreOptions.StartupMode.LATEST),
                "The materialized table %s must read the current branch head.",
                role);
        checkArgument(
                !options.queryAuthEnabled(),
                "The materialized table %s cannot use per-user query policies.",
                role);
        checkArgument(
                !options.scanIgnoreLostFile() && !options.scanIgnoreCorruptFile(),
                "The materialized table %s cannot skip lost or corrupt data files.",
                role);
    }

    static TableSchema currentSchema(FileStoreTable table, String role) {
        TableSchema schema =
                table.schemaManager().latestOrThrow("The " + role + " schema is missing.");
        if (schema.id() != table.schema().id()) {
            throw new ConcurrentModificationException(
                    "The " + role + " schema changed. Reload the table before refreshing.");
        }
        validateReadOptions(CoreOptions.fromMap(schema.options()), role);
        return schema;
    }

    static FileStoreTable atSnapshot(FileStoreTable table, Snapshot snapshot) {
        // Pin the data, keeping the schema that the current table exposes to its readers.
        return table.copyWithoutTimeTravel(
                new Options()
                        .set(CoreOptions.SCAN_MODE, CoreOptions.StartupMode.FROM_SNAPSHOT)
                        .set(CoreOptions.SCAN_SNAPSHOT_ID, snapshot.id())
                        .set(
                                CoreOptions.SCALAR_INDEX_SEARCH_MODE,
                                CoreOptions.GlobalIndexSearchMode.FULL)
                        .toMap());
    }

    @Nullable
    static Snapshot startSnapshot(SnapshotManager snapshots, @Nullable Long snapshotId) {
        if (snapshotId == null || snapshotId == 0) {
            return null;
        }
        try {
            return snapshots.tryGetSnapshot(snapshotId);
        } catch (FileNotFoundException e) {
            return null;
        }
    }

    @Nullable
    private static Long previousSnapshotId(@Nullable Snapshot snapshot, String sourceId) {
        if (snapshot != null && snapshot.refreshState() != null) {
            return snapshot.refreshState().sourceSnapshots().get(sourceId);
        }
        String json =
                snapshot == null || snapshot.properties() == null
                        ? null
                        : snapshot.properties().get(MATERIALIZED_TABLE_REFRESH_CHECKPOINT);
        String id =
                json == null
                        ? null
                        : JsonSerdeUtil.fromJson(json, new TypeReference<Map<String, String>>() {})
                                .get(SNAPSHOT_ID);
        return id == null ? null : Long.parseLong(id);
    }

    static long snapshotId(@Nullable Snapshot snapshot) {
        return snapshot == null ? 0 : snapshot.id();
    }

    static String sourceIdentity(FileStoreTable table) {
        return table.uuid() + "@" + table.snapshotManager().branch();
    }

    interface StageChanges {

        void stage(ManifestCommittable committable, TargetDeletes delete) throws Exception;
    }

    interface TargetRowConsumer {

        void accept(InternalRow row, BinaryRow partition, String anchor, long position);
    }

    /**
     * Returns target columns in schema order, excluding source_row_id, or null for a filtered row.
     */
    @FunctionalInterface
    public interface Projection {

        @Nullable
        InternalRow project(InternalRow input);
    }

    private static final class Row {
        private final int sourceIdIndex;
        private final InternalRowSerializer serializer;
        private final InternalRow.FieldGetter[] getters;

        private Row(RowType type, int sourceIdIndex) {
            this.sourceIdIndex = sourceIdIndex;
            this.serializer = new InternalRowSerializer(type);
            this.getters = new InternalRow.FieldGetter[type.getFieldCount() - 1];
            for (int i = 0; i < getters.length; i++) {
                getters[i] =
                        createNullCheckingFieldGetter(
                                type.getTypeAt(i < sourceIdIndex ? i : i + 1), i);
            }
        }

        private BinaryRow create(long sourceId, InternalRow value) {
            checkArgument(value.getFieldCount() == getters.length, "Invalid projected row arity.");
            GenericRow row = new GenericRow(getters.length + 1);
            row.setField(sourceIdIndex, sourceId);
            for (int i = 0; i < getters.length; i++) {
                row.setField(i < sourceIdIndex ? i : i + 1, getters[i].getFieldOrNull(value));
            }
            return serializer.toBinaryRow(row).copy();
        }
    }

    static final class TargetRow {
        private final BinaryRow value;
        private final BinaryRow partition;
        private final String anchor;
        private final long position;

        TargetRow(@Nullable BinaryRow value, BinaryRow partition, String anchor, long position) {
            this.value = value;
            this.partition = partition;
            this.anchor = anchor;
            this.position = position;
        }
    }

    static final class TargetRowLocations {
        final BinaryRow partition;
        private final TreeMap<Long, DataFileMeta> anchors = new TreeMap<>();

        TargetRowLocations(Split split) {
            DataSplit dataSplit = dataSplit(split);
            this.partition = dataSplit.partition();
            RangeHelper<DataFileMeta> groups = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
            for (List<DataFileMeta> group : groups.mergeOverlappingRanges(dataSplit.dataFiles())) {
                DataFileMeta anchor = retrieveAnchorFile(group, file -> file);
                anchors.put(anchor.firstRowId(), anchor);
            }
        }

        Map.Entry<Long, DataFileMeta> anchor(long rowId) {
            Map.Entry<Long, DataFileMeta> entry = anchors.floorEntry(rowId);
            checkState(
                    entry != null && rowId - entry.getKey() < entry.getValue().rowCount(),
                    "Cannot locate target row ID %s in its data split.",
                    rowId);
            return entry;
        }
    }

    static final class TargetDeletes implements Consumer<TargetRow> {
        private final boolean bitmap64;
        private final Map<BinaryRow, Map<String, DeletionVector>> files = new HashMap<>();

        TargetDeletes(boolean bitmap64) {
            this.bitmap64 = bitmap64;
        }

        @Override
        public void accept(TargetRow row) {
            files.computeIfAbsent(row.partition, ignored -> new HashMap<>())
                    .computeIfAbsent(
                            row.anchor,
                            ignored ->
                                    bitmap64
                                            ? new Bitmap64DeletionVector()
                                            : new BitmapDeletionVector())
                    .delete(row.position);
        }

        void add(BinaryRow partition, String anchor, DeletionVector vector) {
            files.computeIfAbsent(partition, ignored -> new HashMap<>())
                    .merge(
                            anchor,
                            vector,
                            (previous, added) -> {
                                previous.merge(added);
                                return previous;
                            });
        }
    }
}
