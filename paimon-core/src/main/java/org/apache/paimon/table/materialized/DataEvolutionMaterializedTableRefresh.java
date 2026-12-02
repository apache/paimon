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
import org.apache.paimon.RefreshState;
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
import org.apache.paimon.operation.FileStoreCommit.CommitLockAcquisitionException;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.ThrowingConsumer;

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
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.table.BucketMode.UNAWARE_BUCKET;
import static org.apache.paimon.table.SpecialFields.rowTypeWithRowId;
import static org.apache.paimon.table.materialized.MaterializedTableFields.SOURCE_ROW_ID;
import static org.apache.paimon.table.sink.BatchWriteBuilder.COMMIT_IDENTIFIER;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;
import static org.apache.paimon.utils.InternalRowUtils.createNullCheckingFieldGetter;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Refreshes a Data Evolution materialization of a deterministic single-table projection. */
@Experimental
public final class DataEvolutionMaterializedTableRefresh {

    private static final int MAX_TARGET_LOOKUP_RANGES = 128;
    private static final int MAX_TARGET_LOOKUP_VALUES_PER_COLUMN = 128;
    private static final long MAX_TARGET_LOOKUP_BYTES = 16L * 1024 * 1024;
    private static final int TARGET_ROW_OVERHEAD_BYTES = 128;

    private final FileStoreTable source;
    private final FileStoreTable target;
    private final List<String> inputColumns;
    private final Projection projection;

    /**
     * The projection receives the named source columns in the supplied order. An unpartitioned
     * target with the projection schema keeps the source row IDs. A target with an explicit BIGINT
     * {@link MaterializedTableFields#SOURCE_ROW_ID} field uses it to track source rows. Use a
     * dedicated target for each source and projection. The caller must serialize refreshes with
     * each other and with other writes to the target. Reload the table handles when their schemas
     * change.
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

    /** Applies one pinned source snapshot and returns its ID, or zero for an empty source. */
    public long refresh() throws Exception {
        return refresh(true, null);
    }

    /** Refreshes a filtered projection by matching changed result values and their counts. */
    public long refreshFiltered() throws Exception {
        return refreshFiltered(null);
    }

    /** Uses the predicate for source split pruning before evaluating the original projection. */
    public long refreshFiltered(@Nullable Predicate scanPredicate) throws Exception {
        return refresh(false, scanPredicate);
    }

    private long refresh(boolean alignRowIds, @Nullable Predicate scanPredicate) throws Exception {
        checkCurrentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        MaterializedSource version =
                new MaterializedSource(
                        source, inputColumns, base == null ? null : base.refreshState());
        Snapshot head = version.head;
        FileStoreTable input = version.input;
        RowType outputType = target.rowType();
        RowType inputType = version.inputType;
        int sourceIdIndex = outputType.getFieldIndex(SOURCE_ROW_ID);
        checkArgument(
                sourceIdIndex < 0 || outputType.getTypeAt(sourceIdIndex) instanceof BigIntType,
                "The target %s field must be a BIGINT.",
                SOURCE_ROW_ID);

        long headId = version.headId();
        if (version.unchanged) {
            return headId;
        }

        Snapshot start = version.start;
        Optional<List<Range>> changes = version.changes();
        String commitUser = "materialized-table-" + UUID.randomUUID();
        RefreshState state = MaterializedSource.progress(version);
        if (sourceIdIndex < 0 && !alignRowIds) {
            refreshProjected(
                    input,
                    inputType,
                    head,
                    start,
                    base,
                    changes.orElse(null),
                    scanPredicate,
                    commitUser,
                    state);
            return headId;
        }
        if (sourceIdIndex < 0) {
            checkArgument(
                    target.partitionKeys().isEmpty(),
                    "A row-ID aligned materialization requires an unpartitioned target.");
            RowIdAlignedMaterialization aligned =
                    RowIdAlignedMaterialization.plan(
                            input, inputType, head, target, base, changes.orElse(null));
            try (TableCommitImpl commit = newCommit(target, commitUser, aligned.overwrite)) {
                List<CommitMessage> messages = new ArrayList<>();
                try {
                    aligned.prepare(target, base, commitUser, projection, messages);
                } catch (Exception | Error failure) {
                    abort(commit, messages, failure);
                    throw failure;
                }
                publish(commit, messages, state, commitUser);
            }
            return headId;
        }

        List<Range> ranges = changes.orElse(Collections.emptyList());
        Row materializedRow = new Row(outputType, sourceIdIndex);
        Map<Long, TargetRow> oldRows = new HashMap<>();
        if (!ranges.isEmpty()) {
            // IDs first allocated after the starting snapshot cannot already exist in the target.
            long nextRowId = start.nextRowId();
            List<Range> oldRanges =
                    ranges.stream()
                            .filter(range -> range.from < nextRowId)
                            .map(range -> new Range(range.from, Math.min(range.to, nextRowId - 1)))
                            .collect(Collectors.toList());
            if (!oldRanges.isEmpty()) {
                Optional<Map<Long, TargetRow>> matched =
                        readTargetRows(base, oldRanges, materializedRow);
                if (matched.isPresent()) {
                    oldRows = matched.get();
                } else {
                    changes = Optional.empty();
                }
            }
        }

        boolean overwrite = !changes.isPresent();
        FileStoreTable writeTarget =
                target.copyWithoutTimeTravel(
                        new Options().set(CoreOptions.WRITE_ONLY, true).toMap());
        try (TableCommitImpl commit = newCommit(target, commitUser, overwrite);
                TableWriteImpl<?> write = writeTarget.newWrite(commitUser)) {
            List<CommitMessage> messages = new ArrayList<>();
            try {
                TargetDeletes deletes =
                        new TargetDeletes(target.coreOptions().deletionVectorBitmap64());
                if (head != null && (overwrite || !ranges.isEmpty())) {
                    writeChanges(
                            input,
                            inputType,
                            overwrite ? null : ranges,
                            oldRows,
                            materializedRow,
                            write,
                            deletes);
                }
                messages.addAll(write.prepareCommit(false, COMMIT_IDENTIFIER));
                if (!deletes.files.isEmpty()) {
                    prepareDeletions(target, base, deletes.files, messages);
                }
            } catch (Exception | Error failure) {
                abort(commit, messages, failure);
                throw failure;
            }
            publish(commit, messages, state, commitUser);
        }
        return headId;
    }

    private void refreshProjected(
            FileStoreTable input,
            RowType inputType,
            @Nullable Snapshot head,
            @Nullable Snapshot start,
            @Nullable Snapshot base,
            @Nullable List<Range> ranges,
            @Nullable Predicate scanPredicate,
            String user,
            RefreshState state)
            throws Exception {
        boolean appendOnly =
                ranges != null && (ranges.isEmpty() || ranges.get(0).from >= start.nextRowId());
        if (ranges != null && !appendOnly) {
            Optional<Map<BinaryRow, Long>> projected;
            try {
                projected =
                        ProjectedRowDelta.compute(
                                atSnapshot(source, start),
                                input,
                                inputType,
                                target.rowType(),
                                ranges,
                                scanPredicate,
                                projection,
                                MAX_TARGET_LOOKUP_BYTES);
            } catch (Exception e) {
                if (!findThrowable(e, FileNotFoundException.class).isPresent()) {
                    throw e;
                }
                projected = Optional.empty();
            }
            if (projected.isPresent()
                    && commitProjectedDelta(target, base, user, state, projected.get())) {
                return;
            }
        }

        boolean overwrite = !appendOnly;
        commitProjectedRows(
                target,
                base,
                user,
                state,
                overwrite,
                Collections.emptyMap(),
                write -> {
                    if (head == null || (!overwrite && ranges.isEmpty())) {
                        return;
                    }
                    InnerTableScan scan = newSourceScan(input, inputType, scanPredicate);
                    if (!overwrite) {
                        scan.withRowRanges(ranges);
                    }
                    try (RecordReaderIterator<InternalRow> rows =
                            new RecordReaderIterator<>(
                                    input.newRead()
                                            .withReadType(inputType)
                                            .createReader(scan.plan()))) {
                        while (rows.hasNext()) {
                            InternalRow result = projection.project(rows.next());
                            if (result != null) {
                                write.write(result);
                            }
                        }
                    }
                });
    }

    static InnerTableScan newSourceScan(
            FileStoreTable input, @Nullable RowType readType, @Nullable Predicate scanPredicate) {
        return newSourceScan(input, readType, scanPredicate, false);
    }

    static InnerTableScan newSourceScan(
            FileStoreTable input,
            @Nullable RowType readType,
            @Nullable Predicate scanPredicate,
            boolean useGlobalIndexes) {
        List<String> partitionKeys = input.partitionKeys();
        if (scanPredicate != null && !partitionKeys.isEmpty()) {
            // Mixed disjunctions cannot be split into partition and data filters. A physical
            // data file may omit partition columns, whose values come from the split instead.
            List<Predicate> safePredicates = new ArrayList<>();
            for (Predicate condition : PredicateBuilder.splitAnd(scanPredicate)) {
                Set<String> columns = PredicateVisitor.collectFieldNames(condition);
                if (partitionKeys.containsAll(columns)
                        || Collections.disjoint(partitionKeys, columns)) {
                    safePredicates.add(condition);
                }
            }
            scanPredicate = PredicateBuilder.andNullable(safePredicates);
        }
        FileStoreTable scanTable = input;
        if (!useGlobalIndexes
                && scanPredicate != null
                && input.coreOptions().globalIndexEnabled()) {
            scanTable =
                    input.copyWithoutTimeTravel(
                            Collections.singletonMap(
                                    CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        }
        return scanTable.newScan().withReadType(readType).withFilter(scanPredicate);
    }

    static boolean commitProjectedDelta(
            FileStoreTable target,
            Snapshot base,
            String user,
            RefreshState state,
            Map<BinaryRow, Long> delta)
            throws Exception {
        TargetDeletes deletes = new TargetDeletes(target.coreOptions().deletionVectorBitmap64());
        if (!findProjectedDeletes(target, base, delta, deletes)) {
            return false;
        }
        commitProjectedRows(
                target,
                base,
                user,
                state,
                false,
                deletes.files,
                write -> {
                    for (Map.Entry<BinaryRow, Long> entry : delta.entrySet()) {
                        for (long remaining = entry.getValue(); remaining > 0; remaining--) {
                            write.write(entry.getKey());
                        }
                    }
                });
        return true;
    }

    private static void commitProjectedRows(
            FileStoreTable target,
            @Nullable Snapshot base,
            String user,
            RefreshState state,
            boolean overwrite,
            Map<BinaryRow, Map<String, DeletionVector>> deletes,
            ThrowingConsumer<TableWriteImpl<?>, Exception> writeRows)
            throws Exception {
        FileStoreTable writeTarget =
                target.copyWithoutTimeTravel(
                        new Options().set(CoreOptions.WRITE_ONLY, true).toMap());
        try (TableCommitImpl commit = newCommit(target, user, overwrite);
                TableWriteImpl<?> write = writeTarget.newWrite(user)) {
            List<CommitMessage> messages = new ArrayList<>();
            try {
                writeRows.accept(write);
                messages.addAll(write.prepareCommit(false, COMMIT_IDENTIFIER));
                if (!deletes.isEmpty()) {
                    prepareDeletions(target, base, deletes, messages);
                }
            } catch (Exception | Error failure) {
                abort(commit, messages, failure);
                throw failure;
            }
            publish(commit, messages, state, user);
        }
    }

    static boolean findProjectedDeletes(
            FileStoreTable target, Snapshot base, Map<BinaryRow, Long> delta, TargetDeletes deletes)
            throws Exception {
        Map<BinaryRow, Long> remaining = new HashMap<>();
        delta.forEach(
                (value, count) -> {
                    if (count < 0) {
                        remaining.put(value, -count);
                    }
                });
        if (remaining.isEmpty()) {
            return true;
        }
        RowType type = target.rowType();
        RowType readType = rowTypeWithRowId(type);
        Predicate filter =
                ProjectedRowDelta.deleteFilter(
                        type, remaining.keySet(), MAX_TARGET_LOOKUP_VALUES_PER_COLUMN);
        ReadBuilder builder = atSnapshot(target, base).newReadBuilder().withReadType(readType);
        if (filter != null) {
            builder.withFilter(filter);
        }
        RowType partitionType = target.schema().logicalPartitionType();
        if (partitionType.getFieldCount() > 0) {
            ProjectedRow partition = ProjectedRow.from(partitionType, type);
            InternalRowSerializer serializer = new InternalRowSerializer(partitionType);
            Set<BinaryRow> affectedPartitions =
                    remaining.keySet().stream()
                            .map(row -> serializer.toBinaryRow(partition.replaceRow(row)).copy())
                            .collect(Collectors.toSet());
            builder.withPartitionFilter(
                    PartitionPredicate.fromMultiple(partitionType, affectedPartitions));
        }
        ProjectedRow values = ProjectedRow.from(type, readType);
        InternalRowSerializer serializer = new InternalRowSerializer(type);
        TableRead reader = builder.newRead();
        int rowIdIndex = type.getFieldCount();
        for (Split split : builder.newScan().plan().splits()) {
            TargetRowLocations locations = new TargetRowLocations(split);
            try (RecordReaderIterator<InternalRow> rows =
                    new RecordReaderIterator<>(reader.createReader(split))) {
                while (rows.hasNext()) {
                    InternalRow row = rows.next();
                    BinaryRow value = serializer.toBinaryRow(values.replaceRow(row));
                    Long count = remaining.get(value);
                    if (count == null) {
                        continue;
                    }
                    long id = row.getLong(rowIdIndex);
                    Map.Entry<Long, DataFileMeta> anchor = locations.anchor(id);
                    deletes.accept(
                            new TargetRow(
                                    null,
                                    locations.partition,
                                    anchor.getValue().fileName(),
                                    id - anchor.getKey()));
                    if (count == 1L) {
                        remaining.remove(value);
                        if (remaining.isEmpty()) {
                            return true;
                        }
                    } else {
                        remaining.put(value, count - 1L);
                    }
                }
            }
        }
        return false;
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
                GenericRow result = value == null ? null : materializedRow.create(id, value);
                if (old != null
                        && result != null
                        && old.value.equals(materializedRow.serializer.toBinaryRow(result))) {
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

    private Optional<Map<Long, TargetRow>> readTargetRows(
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
        int rowIdIndex = type.getFieldCount() - 1;
        TableRead reader = builder.newRead();
        long remainingBytes = MAX_TARGET_LOOKUP_BYTES;
        for (Split split : builder.newScan().plan().splits()) {
            TargetRowLocations locations = new TargetRowLocations(split);
            try (RecordReaderIterator<InternalRow> iterator =
                    new RecordReaderIterator<>(reader.createReader(split))) {
                while (iterator.hasNext()) {
                    InternalRow row = iterator.next();
                    checkState(
                            !row.isNullAt(materializedRow.sourceIdIndex), "Missing source row ID.");
                    long id = row.getLong(materializedRow.sourceIdIndex);
                    if (!requested.intersects(id, id)) {
                        continue;
                    }
                    BinaryRow serialized =
                            materializedRow.serializer.toBinaryRow(value.replaceRow(row));
                    remainingBytes -=
                            (long) serialized.getSizeInBytes() + TARGET_ROW_OVERHEAD_BYTES;
                    if (remainingBytes < 0) {
                        return Optional.empty();
                    }
                    long targetId = row.getLong(rowIdIndex);
                    Map.Entry<Long, DataFileMeta> anchor = locations.anchor(targetId);
                    TargetRow old =
                            new TargetRow(
                                    serialized.copy(),
                                    locations.partition,
                                    anchor.getValue().fileName(),
                                    targetId - anchor.getKey());
                    checkState(results.put(id, old) == null, "Duplicate source row ID %s.", id);
                }
            }
        }
        return Optional.of(results);
    }

    static DataSplit dataSplit(Split split) {
        if (split instanceof IndexedSplit) {
            return ((IndexedSplit) split).dataSplit();
        }
        if (split instanceof IndexQuerySplit) {
            return ((IndexQuerySplit) split).dataSplit();
        }
        return (DataSplit) split;
    }

    static void prepareDeletions(
            FileStoreTable target,
            Snapshot base,
            Map<BinaryRow, Map<String, DeletionVector>> deletes,
            List<CommitMessage> messages) {
        IndexFileHandler handler = target.store().newIndexFileHandler();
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
            messages.add(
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

    static TableCommitImpl newCommit(FileStoreTable target, String user, boolean overwrite) {
        if (!overwrite) {
            return target.newCommit(user);
        }
        return target.copyWithoutTimeTravel(
                        new Options().set(CoreOptions.DYNAMIC_PARTITION_OVERWRITE, false).toMap())
                .newCommit(user)
                .withOverwrite(Collections.emptyMap());
    }

    static void abort(TableCommitImpl commit, List<CommitMessage> messages, Throwable failure) {
        try {
            commit.abort(messages);
        } catch (RuntimeException | Error cleanupFailure) {
            failure.addSuppressed(cleanupFailure);
        }
    }

    static void publish(
            TableCommitImpl commit, List<CommitMessage> messages, RefreshState state, String user) {
        try {
            commit.commitRefresh(messages, state);
        } catch (CommitLockAcquisitionException failure) {
            if (user.equals(failure.commitUser())) {
                abort(commit, messages, failure);
            }
            throw failure;
        }
    }

    static void validateReadScope(FileStoreTable table, String role) {
        validateReadOptions(table.coreOptions(), role);
        checkArgument(
                table instanceof AppendOnlyFileStoreTable,
                "The materialized table %s must be an append-only table.",
                role);
    }

    static void validateSource(FileStoreTable source, FileStoreTable target) {
        checkArgument(
                source.coreOptions().dataEvolutionEnabled(), "Expected a Data Evolution source.");
        validateAppendSource(source, target);
    }

    static void validateAppendSource(FileStoreTable source, FileStoreTable target) {
        checkArgument(
                !source.location().equals(target.location())
                        && !source.uuid().equals(target.uuid()),
                "Source and target must differ.");
        validateReadScope(source, "source");
    }

    static void validateTarget(FileStoreTable table) {
        CoreOptions options = table.coreOptions();
        checkArgument(
                options.dataEvolutionEnabled() && options.deletionVectorsEnabled(),
                "Expected a Data Evolution target with deletion vectors.");
        validateTargetFileFormat(options);
        checkArgument(
                table.rowType().getFields().stream()
                        .noneMatch(
                                f -> f.defaultValue() != null || f.generationExpression() != null),
                "The materialized table target cannot use column defaults or generated columns.");
        validateBlobFields(table, table.rowType().getFieldNames(), "target");
    }

    public static void validateTargetFileFormat(CoreOptions options) {
        String format = options.fileFormatString();
        checkArgument(
                CoreOptions.FILE_FORMAT_PARQUET.equals(format)
                        || RowFileFormatFactory.IDENTIFIER.equals(format)
                        || CoreOptions.FILE_FORMAT_ORC.equals(format)
                        || CoreOptions.FILE_FORMAT_AVRO.equals(format),
                "Materialized table file format %s is unsupported. Use Parquet, ROW, ORC, or Avro.",
                format);
    }

    static void validateBlobFields(FileStoreTable table, List<String> fields, String role) {
        checkArgument(
                Collections.disjoint(fields, table.coreOptions().blobInlineField()),
                "The materialized table %s cannot read BLOB descriptors or BLOB views.",
                role);
    }

    public static void validateReadOptions(CoreOptions options, String role) {
        Options configuration = options.toConfiguration();
        checkArgument(
                !options.isChainTable()
                        && StringUtils.isNullOrWhitespaceOnly(
                                configuration.get(CoreOptions.SCAN_FALLBACK_BRANCH))
                        && StringUtils.isNullOrWhitespaceOnly(
                                configuration.get(CoreOptions.SCAN_PRIMARY_BRANCH)),
                "The materialized table %s must read a single branch.",
                role);
        boolean tagSource = "source".equals(role) && options.scanTagName() != null;
        checkArgument(
                tagSource
                        ? options.startupMode() == CoreOptions.StartupMode.FROM_SNAPSHOT
                        : !TimeTravelUtil.hasTimeTravelOptions(configuration)
                                && (options.startupMode() == CoreOptions.StartupMode.LATEST_FULL
                                        || options.startupMode() == CoreOptions.StartupMode.LATEST),
                "The materialized table %s must read the current branch head or, for sources, a tag.",
                role);
        checkArgument(
                !options.queryAuthEnabled(),
                "The materialized table %s cannot use per-user query policies.",
                role);
        checkArgument(
                !options.scanIgnoreLostFile() && !options.scanIgnoreCorruptFile(),
                "The materialized table %s cannot skip lost or corrupt data files.",
                role);
        checkArgument(
                options.scanBucket() == null,
                "The materialized table %s cannot use 'scan.bucket'.",
                role);
    }

    static void checkCurrentSchema(FileStoreTable table, String role) {
        TableSchema schema =
                table.schemaManager().latestOrThrow("The " + role + " schema is missing.");
        if (schema.id() != table.schema().id()
                || !schema.fields().equals(table.schema().fields())) {
            throw new ConcurrentModificationException(
                    "The " + role + " schema changed. Reload the table before refreshing.");
        }
        validateReadOptions(CoreOptions.fromMap(schema.options()), role);
    }

    static FileStoreTable atSnapshot(FileStoreTable table, Snapshot snapshot) {
        // Pin the data, keeping the schema that the current table exposes to its readers.
        // Internal streaming scanners otherwise take precedence over the pinned snapshot.
        return table.copyWithoutTimeTravel(
                new Options()
                        .set(CoreOptions.STREAM_SCAN_MODE, CoreOptions.StreamScanMode.NONE)
                        .set(CoreOptions.SCAN_MODE, CoreOptions.StartupMode.FROM_SNAPSHOT)
                        .set(CoreOptions.SCAN_SNAPSHOT_ID, snapshot.id())
                        .set(
                                CoreOptions.SCALAR_INDEX_SEARCH_MODE,
                                CoreOptions.GlobalIndexSearchMode.FULL)
                        .toMap());
    }

    /**
     * Returns target columns in schema order, excluding {@link
     * MaterializedTableFields#SOURCE_ROW_ID}, or null for a filtered row.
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

        private GenericRow create(long sourceId, InternalRow value) {
            checkArgument(value.getFieldCount() == getters.length, "Invalid projected row arity.");
            GenericRow row = new GenericRow(getters.length + 1);
            row.setField(sourceIdIndex, sourceId);
            for (int i = 0; i < getters.length; i++) {
                row.setField(i < sourceIdIndex ? i : i + 1, getters[i].getFieldOrNull(value));
            }
            // Keep original field objects, including BLOB references with their readers.
            return row;
        }
    }

    private static final class TargetRow {
        private final BinaryRow value;
        private final BinaryRow partition;
        private final String anchor;
        private final long position;

        private TargetRow(BinaryRow value, BinaryRow partition, String anchor, long position) {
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
        final Map<BinaryRow, Map<String, DeletionVector>> files = new HashMap<>();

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
    }
}
