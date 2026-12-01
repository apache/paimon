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

import org.apache.paimon.RefreshState;
import org.apache.paimon.ScalarAggregateState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySegmentUtils;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.TargetDeletes;
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.TargetRowLocations;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ByteArrayKey;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SerializationUtils;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.paimon.table.SpecialFields.rowTypeWithRowId;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.abort;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.atSnapshot;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.checkCurrentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.findProjectedDeletes;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommit;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.prepareDeletions;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateReadScope;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateSource;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateTarget;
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

    public void refresh(boolean incremental, QueryWriter writer) throws Exception {
        checkCurrentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        RefreshState previous = base == null ? null : base.refreshState();
        Map<String, Long> identityCounts =
                sources.stream()
                        .collect(
                                Collectors.groupingBy(
                                        source -> MaterializedSource.sourceIdentity(source.table),
                                        Collectors.counting()));
        List<Input> inputs = new ArrayList<>();
        for (Source source : sources) {
            String identity = MaterializedSource.sourceIdentity(source.table);
            if (identityCounts.get(identity) > 1) {
                identity = MaterializedSource.qualifyIdentity(identity, source.table);
            }
            inputs.add(
                    new Input(
                            new MaterializedSource(
                                    source.table, source.columns, identity, previous)));
        }
        MaterializedSource[] versions =
                inputs.stream().map(input -> input.version).toArray(MaterializedSource[]::new);
        if (previous != null
                && inputs.stream().allMatch(input -> input.version.unchanged)
                && MaterializedSource.progress(previous.scalarAggregates(), versions)
                        .equals(previous)) {
            return;
        }

        boolean overwrite = !incremental || previous == null;
        if (!overwrite) {
            for (Input input : inputs) {
                if (!input.plan()) {
                    overwrite = true;
                    break;
                }
            }
        }

        try {
            commit(base, versions, inputs, overwrite, writer);
        } catch (ClearTargetException clear) {
            commit(base, versions, inputs, true, (ignored, full, sink) -> {});
        } catch (RebuildRequiredException rebuild) {
            if (overwrite) {
                throw rebuild;
            }
            commit(base, versions, inputs, true, writer);
        }
    }

    private void commit(
            @Nullable Snapshot base,
            MaterializedSource[] versions,
            List<Input> inputs,
            boolean overwrite,
            QueryWriter writer)
            throws Exception {
        String user = "materialized-table-" + UUID.randomUUID();
        try (TableCommitImpl commit = newCommit(target, user, overwrite)) {
            Target sink = new Target(target, base);
            try {
                writer.write(inputs, overwrite, sink);
                if (!sink.deletes.files.isEmpty()) {
                    prepareDeletions(target, base, sink.deletes.files, sink.messages);
                }
                if (!overwrite && sink.messages.isEmpty()) {
                    commit.withOverwrite(null);
                }
            } catch (Exception | Error failure) {
                abort(commit, sink.messages, failure);
                throw failure;
            }
            DataEvolutionMaterializedTableRefresh.publish(
                    commit,
                    sink.messages,
                    MaterializedSource.progress(sink.aggregates, versions),
                    user);
        }
    }

    public static boolean sameSource(FileStoreTable left, FileStoreTable right) throws IOException {
        return DataEvolutionMaterializedJoinRefresh.sameSource(left, right);
    }

    public static void rebuild(String reason) {
        throw new RebuildRequiredException(reason, null);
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
        private final List<String> columns;

        public Source(FileStoreTable table, List<String> columns) {
            this.table = table;
            this.columns = new ArrayList<>(columns);
        }
    }

    /** The pinned versions and affected row ID ranges of one input. */
    public static final class Input {
        private final MaterializedSource version;
        private List<Range> ranges = Collections.emptyList();
        private boolean onlyNewRows = true;

        private Input(MaterializedSource version) {
            this.version = version;
        }

        private boolean plan() throws IOException {
            Optional<List<Range>> changes = version.changesWithEmptyStart();
            if (!changes.isPresent()) {
                return false;
            }
            ranges = changes.get();
            onlyNewRows =
                    ranges.isEmpty()
                            || version.previouslyEmpty
                            || (version.start != null
                                    && version.start.nextRowId() != null
                                    && ranges.get(0).from >= version.start.nextRowId());
            return true;
        }

        @Nullable
        public FileStoreTable before() {
            return version.before();
        }

        @Nullable
        public FileStoreTable after() {
            return version.after();
        }

        public List<Range> ranges() {
            return ranges;
        }

        /** No candidate can refer to a row allocated at the previous snapshot. */
        public boolean onlyNewRows() {
            return onlyNewRows;
        }

        public boolean hasAtMostAllocatedRows(long limit) {
            return allocatedRows() <= limit;
        }

        /** Bounds row cardinality at both pinned snapshots by their row ID allocators. */
        public long allocatedRows() {
            return Math.max(allocatedRows(version.head), allocatedRows(version.start));
        }

        private static long allocatedRows(@Nullable Snapshot snapshot) {
            return snapshot == null
                    ? 0L
                    : snapshot.nextRowId() == null ? Long.MAX_VALUE : snapshot.nextRowId();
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
            RowType type = version.input.rowType().project(name);
            InternalRowSerializer serializer = new InternalRowSerializer(type);
            Set<BinaryRow> keys = new HashSet<>();
            long[] bytes = {0L};
            Consumer<InternalRow> addKey =
                    row -> {
                        if (includeNull || !row.isNullAt(0)) {
                            BinaryRow key = serializer.toBinaryRow(row);
                            if (!keys.contains(key)) {
                                bytes[0] += key.getSizeInBytes();
                                if (bytes[0] <= 4L * 1024 * 1024) {
                                    keys.add(key.copy());
                                }
                            }
                        }
                    };
            BooleanSupplier needsRows = () -> keys.size() <= limit && bytes[0] <= 4L * 1024 * 1024;
            read(before(), type, needsRows, addKey);
            read(after(), type, needsRows, addKey);
            return needsRows.getAsBoolean() ? Optional.of(keys) : Optional.empty();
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
        public static final int MAX_PROJECTED_DELETE_VALUES = 256;

        private final FileStoreTable table;
        @Nullable private final Snapshot base;
        private final List<CommitMessage> messages = new ArrayList<>();
        private final TargetDeletes deletes;
        private List<ScalarAggregateState> aggregates = Collections.emptyList();

        private Target(FileStoreTable table, @Nullable Snapshot base) {
            this.table = table;
            this.base = base;
            this.deletes = new TargetDeletes(table.coreOptions().deletionVectorBitmap64());
        }

        public FileStoreTable writeTable() {
            return table;
        }

        /** Reads the materialized result at the snapshot used for this refresh. */
        public FileStoreTable readTable() {
            if (base == null) {
                rebuild("Missing target snapshot for projected row lookup.");
            }
            return atSnapshot(table, base);
        }

        public void addFiles(List<CommitMessage> messages) {
            this.messages.addAll(messages);
        }

        public List<ScalarAggregateState> previousScalarAggregates() {
            return base == null || base.refreshState() == null
                    ? Collections.emptyList()
                    : base.refreshState().scalarAggregates();
        }

        public void setScalarAggregates(List<ScalarAggregateState> aggregates) {
            this.aggregates = new ArrayList<>(aggregates);
        }

        public void rebuild(String reason) {
            DataEvolutionMaterializedQueryRefresh.rebuild(reason);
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
            deletes.files
                    .computeIfAbsent(partition, ignored -> new HashMap<>())
                    .merge(
                            anchor,
                            vector,
                            (existing, added) -> {
                                existing.merge(added);
                                return existing;
                            });
        }

        /** Deletes exactly the requested multiplicity of each projected row. */
        public void deleteCopies(Map<ByteArrayKey, Long> copies) throws Exception {
            if (copies.isEmpty()) {
                return;
            }
            if (base == null) {
                rebuild("Missing target snapshot for projected row deletion.");
            }
            Map<BinaryRow, Long> delta = new HashMap<>();
            copies.forEach(
                    (key, count) -> {
                        BinaryRow row = new BinaryRow(table.rowType().getFieldCount());
                        byte[] bytes = key.bytes();
                        row.pointTo(MemorySegment.wrap(bytes), 0, bytes.length);
                        delta.put(row, -count);
                    });
            if (!findProjectedDeletes(table, base, delta, deletes)) {
                rebuild("Projected rows from the previous source snapshots could not be matched.");
            }
        }

        public void deleteKeys(List<String> columns, Set<BinaryRow> keys) throws Exception {
            if (base == null || keys.isEmpty()) {
                return;
            }
            checkArgument(!columns.isEmpty(), "Expected at least one target key column.");
            RowType targetType = table.rowType();
            RowType keyType = targetType.project(columns);
            RowType readType = rowTypeWithRowId(keyType);
            ReadBuilder builder =
                    atSnapshot(table, base)
                            .newReadBuilder()
                            .withReadType(readType)
                            .withFilter(
                                    ProjectedRowDelta.deleteFilter(
                                            targetType,
                                            keyType,
                                            keys,
                                            MAX_PROJECTED_DELETE_VALUES));
            ProjectedRow projection = ProjectedRow.from(keyType, readType);
            InternalRowSerializer serializer = new InternalRowSerializer(keyType);
            TableRead read = builder.newRead();
            for (Split split : builder.newScan().plan().splits()) {
                TargetRowLocations locations = new TargetRowLocations(split);
                try (RecordReaderIterator<InternalRow> rows =
                        new RecordReaderIterator<>(read.createReader(split))) {
                    while (rows.hasNext()) {
                        InternalRow row = rows.next();
                        if (keys.contains(serializer.toBinaryRow(projection.replaceRow(row)))) {
                            long id = row.getLong(keyType.getFieldCount());
                            Map.Entry<Long, DataFileMeta> anchor = locations.anchor(id);
                            deletes.add(
                                    locations.partition,
                                    anchor.getValue().fileName(),
                                    id - anchor.getKey());
                        }
                    }
                }
            }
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
