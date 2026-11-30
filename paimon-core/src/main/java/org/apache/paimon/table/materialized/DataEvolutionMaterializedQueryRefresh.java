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

import org.apache.paimon.Snapshot;
import org.apache.paimon.Snapshot.ScalarAggregateState;
import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySegmentUtils;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.TargetDeletes;
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.TargetRowLocations;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ByteArrayKey;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SerializationUtils;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.paimon.table.SpecialFields.rowTypeWithRowId;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.atSnapshot;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.commitRefresh;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.currentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommit;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommitUser;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.scanTargetRows;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.snapshotId;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.sourceIdentity;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.startSnapshot;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateBlobFields;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateReadScope;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateSource;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateTarget;
import static org.apache.paimon.utils.InternalRowUtils.createNullCheckingFieldGetter;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Pins and plans the inputs of a materialized query and publishes its changes in one snapshot. */
@Experimental
public final class DataEvolutionMaterializedQueryRefresh {

    private final FileStoreTable target;
    private final List<Source> sources;

    public DataEvolutionMaterializedQueryRefresh(FileStoreTable target, List<Source> sources) {
        validateTarget(target);
        validateReadScope(target, "target");
        for (Source source : sources) {
            validateSource(source.table, target);
        }
        this.target = target;
        this.sources = new ArrayList<>(sources);
    }

    public Map<String, Long> refresh(boolean incremental, QueryWriter writer) throws Exception {
        TableSchema schema = currentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        Snapshot.RefreshState previous = base == null ? null : base.refreshState();
        Map<String, Long> heads = new LinkedHashMap<>();
        List<Input> inputs = new ArrayList<>();
        for (Source source : sources) {
            Snapshot head = source.table.snapshotManager().latestSnapshot();
            currentSchema(source.table, "source");
            heads.put(source.identity, snapshotId(head));
            inputs.add(new Input(source, head));
        }
        Snapshot.RefreshState state = new Snapshot.RefreshState(heads);
        if (previous != null && heads.equals(previous.sourceSnapshots())) {
            return previous.sourceSnapshots();
        }

        boolean overwrite = !incremental || previous == null;
        if (!overwrite) {
            for (Input input : inputs) {
                if (!input.plan(previous.sourceSnapshots().get(input.source.identity))) {
                    overwrite = true;
                    break;
                }
            }
        }

        try {
            publish(base, schema, state, inputs, overwrite, writer);
        } catch (ClearTargetException clear) {
            publish(base, schema, state, inputs, true, (versions, full, sink) -> {});
        } catch (RebuildRequiredException rebuild) {
            if (overwrite) {
                throw rebuild;
            }
            publish(base, schema, state, inputs, true, writer);
        }
        return state.sourceSnapshots();
    }

    private void publish(
            @Nullable Snapshot base,
            TableSchema schema,
            Snapshot.RefreshState state,
            List<Input> inputs,
            boolean fullRefresh,
            QueryWriter writer)
            throws Exception {
        commitRefresh(
                target,
                base,
                state,
                newCommit(target, schema, base, newCommitUser(), fullRefresh),
                (committable, delete) ->
                        writer.write(
                                inputs,
                                fullRefresh,
                                new Target(target, base, state, committable, delete)));
    }

    /** Reads changed inputs before staging output. An expired file requires a full refresh. */
    public static <T> T readChangedInputs(Callable<T> read) throws Exception {
        try {
            return read.call();
        } catch (Exception failure) {
            if (ExceptionUtils.findThrowable(failure, FileNotFoundException.class).isPresent()) {
                throw new RebuildRequiredException(
                        "A source history file is unavailable.", failure);
            }
            throw failure;
        }
    }

    /** A resolved source and the physical columns referred to by the query. */
    public static final class Source {
        private final FileStoreTable table;
        private final String identity;
        private final RowType inputType;

        public Source(FileStoreTable table, List<String> columns) {
            this.table = table;
            this.identity = sourceIdentity(table);
            validateBlobFields(table, columns, "source");
            this.inputType = table.rowType().project(columns);
        }
    }

    /** The snapshots and affected row ID ranges of one input. */
    public static final class Input {
        private final Source source;
        @Nullable private final Snapshot head;
        @Nullable private final FileStoreTable after;
        @Nullable private FileStoreTable before;
        private List<Range> ranges = Collections.emptyList();
        private boolean onlyNewRows = true;

        private Input(Source source, @Nullable Snapshot head) {
            this.source = source;
            this.head = head;
            this.after = head == null ? null : atSnapshot(source.table, head);
        }

        private boolean plan(@Nullable Long previous) throws Exception {
            if (Objects.equals(previous, snapshotId(head))) {
                before = after;
                return true;
            }
            if (previous == null || head == null) {
                return false;
            }
            if (previous == 0) {
                // The input at the previous refresh was empty.
                Long next = head.nextRowId();
                if (next == null) {
                    return false;
                }
                ranges =
                        next == 0
                                ? Collections.emptyList()
                                : Collections.singletonList(new Range(0, next - 1));
                return true;
            }
            Snapshot start = startSnapshot(source.table.snapshotManager(), previous);
            if (start == null) {
                return false;
            }
            before = atSnapshot(source.table, start);
            Long nextRowId = start.nextRowId();
            Set<Integer> dependencies =
                    source.inputType.getFields().stream()
                            .map(DataField::id)
                            .collect(Collectors.toSet());
            return new DataEvolutionChangePlanner(after)
                    .plan(start, head, dependencies)
                    .map(
                            planned -> {
                                ranges = planned;
                                // The change planner merges ranges in ascending row-ID order.
                                onlyNewRows =
                                        ranges.isEmpty()
                                                || (nextRowId != null
                                                        && ranges.get(0).from >= nextRowId);
                                return true;
                            })
                    .orElse(false);
        }

        @Nullable
        public FileStoreTable before() {
            return before;
        }

        @Nullable
        public FileStoreTable after() {
            return after;
        }

        public List<Range> ranges() {
            return ranges;
        }

        /** No candidate can refer to a row allocated at the previous snapshot. */
        public boolean onlyNewRows() {
            return onlyNewRows;
        }

        /** Bounds row cardinality at both pinned snapshots by the current row ID allocator. */
        public boolean hasAtMostAllocatedRows(long limit) {
            Long nextRowId = head == null ? Long.valueOf(0) : head.nextRowId();
            return nextRowId != null && nextRowId <= limit;
        }

        public boolean hasAtMostAffectedRows(int limit) {
            long remaining = limit;
            for (Range range : ranges) {
                if (range.to - range.from >= remaining) {
                    return false;
                }
                remaining -= range.count();
            }
            return true;
        }

        /** Reads distinct affected keys, returning an empty optional when the limit is exceeded. */
        public Optional<Set<BinaryRow>> affectedKeys(String name, boolean includeNull, int limit)
                throws Exception {
            RowType type = source.table.rowType().project(name);
            InternalRowSerializer serializer = new InternalRowSerializer(type);
            Set<BinaryRow> keys = new HashSet<>();
            Consumer<InternalRow> addKey =
                    row -> {
                        if (includeNull || !row.isNullAt(0)) {
                            keys.add(serializer.toBinaryRow(row).copy());
                        }
                    };
            BooleanSupplier needsRows = () -> keys.size() <= limit;
            read(before, type, needsRows, addKey);
            read(after, type, needsRows, addKey);
            return needsRows.getAsBoolean() ? Optional.of(keys) : Optional.empty();
        }

        /** Compares source rows when the candidate ranges fit within the local row limit. */
        public Optional<Set<Long>> changedRowIds(int limit) throws Exception {
            if (!hasAtMostAffectedRows(limit)) {
                return Optional.empty();
            }

            RowType inputType = source.inputType;
            RowType readType = rowTypeWithRowId(inputType);
            int idIndex = inputType.getFieldCount();
            ProjectedRow projection = ProjectedRow.from(inputType, readType);
            InternalRowSerializer serializer = new InternalRowSerializer(inputType);
            Map<Long, BinaryRow> previous = new HashMap<>();
            Set<Long> changed = new HashSet<>();
            read(
                    before,
                    readType,
                    row ->
                            previous.put(
                                    row.getLong(idIndex),
                                    serializer.toBinaryRow(projection.replaceRow(row)).copy()));
            read(
                    after,
                    readType,
                    row -> {
                        long id = row.getLong(idIndex);
                        BinaryRow old = previous.remove(id);
                        if (old == null
                                || !old.equals(
                                        serializer.toBinaryRow(projection.replaceRow(row)))) {
                            changed.add(id);
                        }
                    });
            changed.addAll(previous.keySet());
            return Optional.of(changed);
        }

        private void read(@Nullable FileStoreTable table, RowType type, Consumer<InternalRow> use)
                throws Exception {
            read(table, type, () -> true, use);
        }

        private void read(
                @Nullable FileStoreTable table,
                RowType type,
                BooleanSupplier needsRows,
                Consumer<InternalRow> use)
                throws Exception {
            if (table == null || ranges.isEmpty() || !needsRows.getAsBoolean()) {
                return;
            }
            readChangedInputs(
                    () -> {
                        ReadBuilder builder =
                                table.newReadBuilder().withReadType(type).withRowRanges(ranges);
                        try (RecordReaderIterator<InternalRow> rows =
                                new RecordReaderIterator<>(
                                        builder.newRead()
                                                .createReader(builder.newScan().plan().splits()))) {
                            while (needsRows.getAsBoolean() && rows.hasNext()) {
                                use.accept(rows.next());
                            }
                        }
                        return null;
                    });
        }
    }

    /** Stages additions and deletes from the baseline snapshot for a single commit. */
    public static final class Target {
        public static final int MAX_PROJECTED_DELETE_VALUES = 128;
        private static final int MAX_KEY_PREDICATE_TERMS = 256;

        private final FileStoreTable table;
        @Nullable private final Snapshot base;
        private final Snapshot.RefreshState next;
        private final ManifestCommittable committable;
        private final TargetDeletes delete;

        private Target(
                FileStoreTable table,
                @Nullable Snapshot base,
                Snapshot.RefreshState next,
                ManifestCommittable committable,
                TargetDeletes delete) {
            this.table = table;
            this.base = base;
            this.next = next;
            this.committable = committable;
            this.delete = delete;
        }

        public FileStoreTable writeTable() {
            return DataEvolutionMaterializedTableRefresh.writeTable(table);
        }

        /** Reads the materialized result at the snapshot used for this refresh. */
        public FileStoreTable readTable() {
            if (base == null) {
                rebuild("Missing target snapshot for projected row lookup.");
            }
            return atSnapshot(table, base);
        }

        public void addFiles(List<CommitMessage> messages) {
            messages.forEach(committable::addFileCommittable);
        }

        public List<ScalarAggregateState> previousScalarAggregates() {
            return base == null || base.refreshState() == null
                    ? Collections.emptyList()
                    : base.refreshState().scalarAggregates();
        }

        public void setScalarAggregates(List<ScalarAggregateState> aggregates) {
            committable.addProperty(
                    ManifestCommittable.REFRESH_STATE,
                    JsonSerdeUtil.toJson(
                            new Snapshot.RefreshState(next.sourceSnapshots(), aggregates)));
        }

        public void rebuild(String reason) {
            throw new RebuildRequiredException(reason, null);
        }

        /** Publishes an empty result and the new source versions using a static overwrite. */
        public void clear() {
            throw new ClearTargetException();
        }

        /** Plans the pinned target rows and their physical locations for distributed deletion. */
        public TargetDeletionScan deletionScan(List<BinaryRow> partitions) {
            if (base == null) {
                rebuild("Missing target snapshot for projected row deletion.");
            }
            return new TargetDeletionScan(atSnapshot(table, base), partitions);
        }

        /** Stages a vector of positions selected from the pinned target. */
        public void deleteVector(BinaryRow partition, String anchor, DeletionVector vector) {
            delete.add(partition, anchor, vector);
        }

        /** Deletes exactly the requested multiplicity of each projected row. */
        public void deleteCopies(Map<ByteArrayKey, Long> copies) throws Exception {
            if (copies.isEmpty()) {
                return;
            }
            if (base == null) {
                rebuild("Missing target snapshot for projected row deletion.");
            }
            Map<ByteArrayKey, Long> remaining = new HashMap<>(copies);
            RowType type = table.rowType();
            RowType readType = rowTypeWithRowId(type);
            ReadBuilder builder = atSnapshot(table, base).newReadBuilder().withReadType(readType);
            Predicate filter = projectedDeleteFilter(type, copies.keySet());
            if (filter != null) {
                builder.withFilter(filter);
            }
            ProjectedRow projection = ProjectedRow.from(type, readType);
            InternalRowSerializer serializer = new InternalRowSerializer(type);
            scanTargetRows(
                    builder,
                    type.getFieldCount(),
                    () -> !remaining.isEmpty(),
                    row -> {
                        ByteArrayKey key =
                                new ByteArrayKey(
                                        serializer
                                                .toBinaryRow(projection.replaceRow(row))
                                                .toBytes());
                        Long count = remaining.get(key);
                        if (count == null) {
                            return false;
                        }
                        if (count == 1L) {
                            remaining.remove(key);
                        } else {
                            remaining.put(key, count - 1L);
                        }
                        return true;
                    },
                    (row, partition, anchor, position) ->
                            delete.accept(
                                    new DataEvolutionMaterializedTableRefresh.TargetRow(
                                            null, partition, anchor, position)));
            if (!remaining.isEmpty()) {
                rebuild("Projected rows from the previous source snapshots could not be matched.");
            }
        }

        @Nullable
        private static Predicate projectedDeleteFilter(RowType type, Set<ByteArrayKey> copies) {
            if (copies.size() > MAX_PROJECTED_DELETE_VALUES) {
                return null;
            }
            List<BinaryRow> rows = new ArrayList<>(copies.size());
            for (ByteArrayKey copy : copies) {
                BinaryRow row = new BinaryRow(type.getFieldCount());
                byte[] bytes = copy.bytes();
                row.pointTo(MemorySegment.wrap(bytes), 0, bytes.length);
                rows.add(row);
            }

            List<Integer> keyFields = new ArrayList<>();
            for (int i = 0; i < type.getFieldCount(); i++) {
                switch (type.getTypeAt(i).getTypeRoot()) {
                    case BOOLEAN:
                    case TINYINT:
                    case SMALLINT:
                    case INTEGER:
                    case BIGINT:
                    case DECIMAL:
                    case DATE:
                    case CHAR:
                    case VARCHAR:
                        keyFields.add(i);
                        break;
                    default:
                        break;
                }
            }
            return keyFilter(type, type, keyFields, rows);
        }

        @Nullable
        private static Predicate keyFilter(
                RowType type, RowType keyType, List<Integer> fields, Collection<BinaryRow> rows) {
            if (fields.isEmpty()) {
                return null;
            }
            PredicateBuilder predicates = new PredicateBuilder(type);
            List<String> names = keyType.getFieldNames();
            List<Integer> targetFields =
                    type == keyType
                            ? fields
                            : fields.stream()
                                    .map(field -> type.getFieldIndex(names.get(field)))
                                    .collect(Collectors.toList());
            if (fields.size() > 1 && rows.size() <= MAX_KEY_PREDICATE_TERMS / fields.size()) {
                List<InternalRow.FieldGetter> getters =
                        fields.stream()
                                .map(
                                        field ->
                                                createNullCheckingFieldGetter(
                                                        keyType.getTypeAt(field), field))
                                .collect(Collectors.toList());
                List<Predicate> tuples = new ArrayList<>(rows.size());
                for (BinaryRow row : rows) {
                    List<Predicate> terms = new ArrayList<>(fields.size());
                    for (int i = 0; i < fields.size(); i++) {
                        Object value = getters.get(i).getFieldOrNull(row);
                        int field = targetFields.get(i);
                        terms.add(
                                value == null
                                        ? predicates.isNull(field)
                                        : predicates.equal(field, value));
                    }
                    tuples.add(PredicateBuilder.and(terms));
                }
                return PredicateBuilder.or(tuples);
            }

            List<Predicate> filters = new ArrayList<>(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                filters.add(
                        valuesFilter(
                                predicates, targetFields.get(i), keyType, fields.get(i), rows));
            }
            return PredicateBuilder.and(filters);
        }

        private static Predicate valuesFilter(
                PredicateBuilder predicates,
                int targetIndex,
                RowType keyType,
                int keyIndex,
                Collection<BinaryRow> rows) {
            InternalRow.FieldGetter getter =
                    createNullCheckingFieldGetter(keyType.getTypeAt(keyIndex), keyIndex);
            Set<Object> values =
                    rows.stream().map(getter::getFieldOrNull).collect(Collectors.toSet());
            boolean containsNull = values.remove(null);
            if (values.isEmpty()) {
                return predicates.isNull(targetIndex);
            }
            Predicate in = predicates.in(targetIndex, new ArrayList<>(values));
            return containsNull ? PredicateBuilder.or(in, predicates.isNull(targetIndex)) : in;
        }

        public void deleteKeys(List<String> columns, Set<BinaryRow> keys) throws Exception {
            if (base == null || keys.isEmpty()) {
                return;
            }
            checkArgument(!columns.isEmpty(), "Expected at least one target key column.");
            RowType targetType = table.rowType();
            RowType keyType = targetType.project(columns);
            RowType readType = rowTypeWithRowId(keyType);
            // Statistics are evaluated against the table schema even when the read projects keys.
            List<Integer> fields = new ArrayList<>(columns.size());
            for (int i = 0; i < columns.size(); i++) {
                fields.add(i);
            }
            ReadBuilder builder =
                    atSnapshot(table, base)
                            .newReadBuilder()
                            .withReadType(readType)
                            .withFilter(keyFilter(targetType, keyType, fields, keys));
            ProjectedRow projection = ProjectedRow.from(keyType, readType);
            InternalRowSerializer serializer = new InternalRowSerializer(keyType);
            scanTargetRows(
                    builder,
                    keyType.getFieldCount(),
                    row -> keys.contains(serializer.toBinaryRow(projection.replaceRow(row))),
                    (row, partition, anchor, position) ->
                            delete.accept(
                                    new DataEvolutionMaterializedTableRefresh.TargetRow(
                                            null, partition, anchor, position)));
        }
    }

    /** Reads serialized target row values and their Data Evolution anchor positions. */
    public static final class TargetDeletionScan implements Serializable {
        private static final long serialVersionUID = 1L;

        private final ReadBuilder builder;
        private final RowType rowType;

        private TargetDeletionScan(FileStoreTable table, List<BinaryRow> partitions) {
            this.rowType = table.rowType();
            this.builder =
                    table.newReadBuilder()
                            .withReadType(rowTypeWithRowId(rowType))
                            .withPartitionFilter(
                                    PartitionPredicate.fromMultiple(
                                            table.schema().logicalPartitionType(), partitions));
        }

        public List<Split> splits() {
            return builder.newScan().plan().splits();
        }

        public <T> CloseableIterator<T> read(List<Split> splits, ProjectedTargetRowMapper<T> mapper)
                throws IOException {
            TableRead read = builder.newRead();
            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            ProjectedRow projection = ProjectedRow.from(rowType, rowTypeWithRowId(rowType));
            List<ReaderSupplier<T>> readers = new ArrayList<>(splits.size());
            for (Split split : splits) {
                readers.add(
                        () -> {
                            TargetRowLocations locations = new TargetRowLocations(split);
                            byte[] partition =
                                    SerializationUtils.serializeBinaryRow(locations.partition);
                            return read.createReader(split)
                                    .transform(
                                            row -> {
                                                long id = row.getLong(rowType.getFieldCount());
                                                Map.Entry<Long, DataFileMeta> anchor =
                                                        locations.anchor(id);
                                                BinaryRow value =
                                                        serializer.toBinaryRow(
                                                                projection.replaceRow(row));
                                                return mapper.map(
                                                        MemorySegmentUtils.copyToBytes(
                                                                value.getSegments(),
                                                                value.getOffset(),
                                                                value.getSizeInBytes()),
                                                        id,
                                                        partition,
                                                        anchor.getValue().fileName(),
                                                        id - anchor.getKey());
                                            });
                        });
            }
            return ConcatRecordReader.create(readers).toCloseableIterator();
        }
    }

    /** Maps an encoded target row and its anchor location to a scan result. */
    @FunctionalInterface
    public interface ProjectedTargetRowMapper<T> {

        T map(byte[] value, long rowId, byte[] partition, String anchor, long position);
    }

    /** Evaluates the planned query on the pinned input snapshots and stages the target changes. */
    @FunctionalInterface
    public interface QueryWriter {

        void write(List<Input> inputs, boolean fullRefresh, Target target) throws Exception;
    }

    private static final class ClearTargetException extends RuntimeException {

        private static final long serialVersionUID = 1L;
    }

    private static final class RebuildRequiredException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private RebuildRequiredException(String message, @Nullable Exception cause) {
            super(message, cause);
        }
    }
}
