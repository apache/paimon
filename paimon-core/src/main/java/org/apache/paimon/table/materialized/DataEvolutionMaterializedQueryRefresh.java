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
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySegmentUtils;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.reader.ReaderSupplier;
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
import java.util.UUID;
import java.util.concurrent.Callable;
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

    public void refresh(QueryWriter writer) throws Exception {
        refresh(true, writer);
    }

    public void refresh(boolean incremental, QueryWriter writer) throws Exception {
        refresh(incremental, null, writer);
    }

    public void refresh(
            boolean incremental, @Nullable FullRefreshDiff fullRefreshDiff, QueryWriter writer)
            throws Exception {
        checkCurrentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        RefreshState previous = base == null ? null : base.refreshState();
        List<String> identities =
                sources.stream().map(Source::snapshotKey).collect(Collectors.toList());
        Map<String, Long> identityCounts =
                identities.stream().collect(Collectors.groupingBy(id -> id, Collectors.counting()));
        for (int i = 0; i < sources.size(); i++) {
            String identity = identities.get(i);
            Source source = sources.get(i);
            if (identityCounts.get(identity) > 1 && source.intermediateName == null) {
                identities.set(i, MaterializedSource.qualifyIdentity(identity, source.table));
            }
        }
        if (previous != null
                && !previous.sourceSnapshots().keySet().equals(new HashSet<>(identities))) {
            previous = null;
        }

        List<Input> inputs = new ArrayList<>();
        for (int i = 0; i < sources.size(); i++) {
            Source source = sources.get(i);
            inputs.add(
                    new Input(
                            new MaterializedSource(
                                    source.table, source.columns, identities.get(i), previous)));
        }
        MaterializedSource[] versions =
                inputs.stream().map(input -> input.version).toArray(MaterializedSource[]::new);
        RefreshState progress = MaterializedSource.progress(versions);
        if (previous != null && inputs.stream().allMatch(input -> input.version.unchanged)) {
            return;
        }

        boolean fullRefresh = !incremental || previous == null;
        if (!fullRefresh) {
            for (Input input : inputs) {
                if (!input.plan()) {
                    fullRefresh = true;
                    break;
                }
            }
        }

        FullRefreshDiff diff = previous == null ? null : fullRefreshDiff;
        try {
            if (fullRefresh) {
                rebuild(base, progress, inputs, diff, writer);
            } else {
                commit(base, progress, inputs, false, writer);
            }
        } catch (ClearTargetException clear) {
            commit(base, progress, inputs, true, (ignored, full, sink) -> {});
        } catch (RebuildRequiredException rebuild) {
            if (fullRefresh) {
                throw rebuild;
            }
            // Incremental execution may already have exceeded the row-change budget.
            commit(base, progress, inputs, true, writer);
        }
    }

    private void rebuild(
            @Nullable Snapshot base,
            RefreshState progress,
            List<Input> inputs,
            @Nullable FullRefreshDiff diff,
            QueryWriter writer)
            throws Exception {
        if (diff != null) {
            try {
                commit(
                        base,
                        progress,
                        inputs,
                        false,
                        (pinned, ignored, sink) -> diff.write(pinned, sink));
                return;
            } catch (RebuildRequiredException ignored) {
                // The old result may be unavailable or its deletions may exceed the budget.
            }
        }
        commit(base, progress, inputs, true, writer);
    }

    private void commit(
            @Nullable Snapshot base,
            RefreshState progress,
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
            DataEvolutionMaterializedTableRefresh.publish(commit, sink.messages, progress, user);
        }
    }

    public static boolean sameSource(FileStoreTable left, FileStoreTable right) throws IOException {
        return DataEvolutionMaterializedJoinRefresh.sameSource(left, right);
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
        @Nullable private final String intermediateName;

        public Source(FileStoreTable table, List<String> columns) {
            this(table, columns, null);
        }

        public Source(
                FileStoreTable table, List<String> columns, @Nullable String intermediateName) {
            this.table = table;
            this.columns = new ArrayList<>(columns);
            this.intermediateName = intermediateName;
        }

        private String snapshotKey() {
            return intermediateName == null
                    ? MaterializedSource.sourceIdentity(table)
                    : intermediateName;
        }
    }

    /** The pinned versions and affected row ID ranges of one input. */
    public static final class Input {
        private final MaterializedSource version;
        private List<Range> ranges = Collections.emptyList();

        private Input(MaterializedSource version) {
            this.version = version;
        }

        private boolean plan() throws IOException {
            Optional<List<Range>> changes = version.changesWithEmptyStart();
            if (!changes.isPresent()) {
                return false;
            }
            ranges = changes.get();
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

        /** Bounds the number of live rows in either snapshot by its row ID allocator. */
        public long allocatedRows() {
            return Math.max(allocatedRows(version.start), allocatedRows(version.head));
        }

        /** Tests whether the planned ranges exclude every previously allocated row ID. */
        public boolean onlyNewRows() {
            long previousRows = allocatedRows(version.start);
            return ranges.stream().allMatch(range -> range.from >= previousRows);
        }

        public boolean hasAtMostAffectedRows(long limit) {
            for (Range range : ranges) {
                if (range.to - range.from >= limit) {
                    return false;
                }
                limit -= range.count();
            }
            return true;
        }

        private static long allocatedRows(@Nullable Snapshot snapshot) {
            if (snapshot == null) {
                return 0L;
            }
            Long nextRowId = snapshot.nextRowId();
            return nextRowId == null ? Long.MAX_VALUE : nextRowId;
        }

        /** Row IDs outside the change ranges that could be present in either snapshot. */
        public List<Range> unchangedRanges() {
            return version.unchangedRanges(ranges);
        }
    }

    /** Stages additions and deletes from the baseline snapshot for a single commit. */
    public static final class Target {
        private final FileStoreTable table;
        @Nullable private final Snapshot base;
        private final List<CommitMessage> messages = new ArrayList<>();
        private final TargetDeletes deletes;

        private Target(FileStoreTable table, @Nullable Snapshot base) {
            this.table = table;
            this.base = base;
            this.deletes = new TargetDeletes(table.coreOptions().deletionVectorBitmap64());
        }

        public FileStoreTable writeTable() {
            return table;
        }

        /** Reads the target snapshot used to compute this refresh. */
        public FileStoreTable readTable() {
            if (base == null) {
                rebuild("Missing target snapshot for projected row lookup.");
            }
            return atSnapshot(table, base);
        }

        public void addFiles(List<CommitMessage> messages) {
            this.messages.addAll(messages);
        }

        public void rebuild(String reason) {
            throw new RebuildRequiredException(reason, null);
        }

        /** Publishes an empty result and the pinned source positions with a static overwrite. */
        public void clear() {
            throw new ClearTargetException();
        }

        /** Plans the pinned target rows and their physical locations for distributed deletion. */
        public TargetDeletionScan deletionScan() {
            return new TargetDeletionScan(readTable());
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
        public void deleteCopies(Map<ByteArrayKey, Long> copies, long budget) throws Exception {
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
            long bytes = 0;
            for (Map.Entry<BinaryRow, Map<String, DeletionVector>> partition :
                    deletes.files.entrySet()) {
                int partitionBytes =
                        SerializationUtils.serializeBinaryRow(partition.getKey()).length;
                for (Map.Entry<String, DeletionVector> file : partition.getValue().entrySet()) {
                    bytes +=
                            deletionVectorBytes(
                                    partitionBytes,
                                    file.getKey(),
                                    DeletionVector.serializeToBytes(file.getValue()).length);
                    if (bytes > budget) {
                        rebuild("Projected deletions exceed the driver budget.");
                    }
                }
            }
        }

        public static long deletionVectorBytes(int partitionBytes, String anchor, int vectorBytes) {
            return partitionBytes + 4L * anchor.length() + vectorBytes + 256L;
        }
    }

    /** Reads serialized target row values and their Data Evolution anchor positions. */
    public static final class TargetDeletionScan implements Serializable {
        private static final long serialVersionUID = 1L;

        private final ReadBuilder builder;
        private final RowType rowType;

        private TargetDeletionScan(FileStoreTable table) {
            this.rowType = table.rowType();
            this.builder = table.newReadBuilder().withReadType(rowTypeWithRowId(rowType));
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

    /** Stages row changes between a recomputed result and the committed target snapshot. */
    @FunctionalInterface
    public interface FullRefreshDiff {

        void write(List<Input> inputs, Target target) throws Exception;
    }

    private static final class ClearTargetException extends RuntimeException {}

    private static final class RebuildRequiredException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private RebuildRequiredException(String message, @Nullable Exception cause) {
            super(message, cause);
        }
    }
}
