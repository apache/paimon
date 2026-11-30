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
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.checkCurrentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.commitProjectedDelta;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommit;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.publish;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateReadScope;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateSource;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateTarget;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Plans a two-source equi-join refresh and commits its projected-row changes. */
@Experimental
public final class DataEvolutionMaterializedJoinRefresh {

    private static final int MAX_JOIN_KEYS = 128;
    private static final long MAX_JOIN_KEY_BYTES = 4L * 1024 * 1024;

    private final FileStoreTable target;
    private final Source left;
    private final Source right;

    public DataEvolutionMaterializedJoinRefresh(FileStoreTable target, Source left, Source right) {
        validateTarget(target);
        validateReadScope(target, "target");
        validateSource(left.table, target);
        validateSource(right.table, target);
        this.target = target;
        this.left = left;
        this.right = right;
    }

    /** The caller serializes refreshes and other writes to the target. */
    public void refresh(JoinQuery query) throws Exception {
        checkCurrentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        RefreshState previous = base == null ? null : base.refreshState();
        checkArgument(
                !sameSource(left.table, right.table),
                "A materialized JOIN requires two distinct sources.");
        String leftId = MaterializedSource.sourceIdentity(left.table);
        String rightId = MaterializedSource.sourceIdentity(right.table);
        if (leftId.equals(rightId)) {
            // Filesystem catalogs can assign the same fallback UUID to tables in different
            // warehouses.
            leftId = MaterializedSource.qualifyIdentity(leftId, left.table);
            rightId = MaterializedSource.qualifyIdentity(rightId, right.table);
        }
        MaterializedSource leftHead =
                new MaterializedSource(left.table, left.columns, leftId, previous);
        MaterializedSource rightHead =
                new MaterializedSource(right.table, right.columns, rightId, previous);
        RefreshState state = MaterializedSource.progress(leftHead, rightHead);
        if (leftHead.unchanged && rightHead.unchanged && state.equals(previous)) {
            return;
        }
        List<FileStoreTable> after = Arrays.asList(leftHead.after(), rightHead.after());
        String user = "materialized-table-" + UUID.randomUUID();
        if (base != null) {
            Optional<Map<BinaryRow, Long>> delta = planDelta(query, leftHead, rightHead, after);
            if (delta.isPresent() && commitProjectedDelta(target, base, user, state, delta.get())) {
                return;
            }
        }
        boolean hasLeftSnapshot = after.get(0) != null;
        boolean hasRightSnapshot = after.get(1) != null;
        boolean canProduceRows =
                (hasLeftSnapshot && (hasRightSnapshot || left.preservesUnmatchedRows))
                        || (hasRightSnapshot && right.preservesUnmatchedRows);
        try (TableCommitImpl commit = newCommit(target, user, true)) {
            List<CommitMessage> messages =
                    canProduceRows ? query.write(target, after) : Collections.emptyList();
            publish(commit, messages, state, user);
        }
    }

    private static boolean sameSource(FileStoreTable left, FileStoreTable right)
            throws IOException {
        if (!left.snapshotManager().branch().equals(right.snapshotManager().branch())) {
            return false;
        }
        String uuid = left.catalogEnvironment().uuid();
        if (left.location().equals(right.location())
                || (uuid != null && uuid.equals(right.catalogEnvironment().uuid()))) {
            return true;
        }
        return left.fileIO() instanceof LocalFileIO
                && right.fileIO() instanceof LocalFileIO
                && Files.isSameFile(
                        LocalFileIO.INSTANCE.toFile(left.location()).toPath(),
                        LocalFileIO.INSTANCE.toFile(right.location()).toPath());
    }

    private Optional<Map<BinaryRow, Long>> planDelta(
            JoinQuery query,
            MaterializedSource leftHead,
            MaterializedSource rightHead,
            List<FileStoreTable> after)
            throws Exception {
        try {
            Set<BinaryRow> keys = new HashSet<>();
            Optional<List<Range>> leftNullKeyRanges = collectKeys(leftHead, left, keys);
            if (!leftNullKeyRanges.isPresent()) {
                return Optional.empty();
            }
            Optional<List<Range>> rightNullKeyRanges = collectKeys(rightHead, right, keys);
            if (!rightNullKeyRanges.isPresent()) {
                return Optional.empty();
            }
            if (keys.isEmpty()) {
                return Optional.of(Collections.emptyMap());
            }
            List<FileStoreTable> before = Arrays.asList(leftHead.before(), rightHead.before());
            return query.delta(
                    target.rowType(),
                    before,
                    after,
                    keys,
                    leftNullKeyRanges.get(),
                    rightNullKeyRanges.get());
        } catch (Exception e) {
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                return Optional.empty();
            }
            throw e;
        }
    }

    /**
     * Collects affected keys and returns the ranges for this input's unmatched NULL keys. An absent
     * result requests a full refresh.
     */
    private static Optional<List<Range>> collectKeys(
            MaterializedSource source, Source definition, Set<BinaryRow> keys) throws Exception {
        Optional<List<Range>> changes = source.changes();
        List<Range> ranges;
        if (changes.isPresent()) {
            ranges = changes.get();
        } else {
            // All live rows at the current head are new to a previously empty input.
            Long nextRowId = source.head == null ? null : source.head.nextRowId();
            if (!source.previouslyEmpty || nextRowId == null) {
                return Optional.empty();
            }
            ranges =
                    nextRowId == 0
                            ? Collections.emptyList()
                            : Collections.singletonList(new Range(0, nextRowId - 1));
        }
        if (ranges.isEmpty()) {
            return Optional.of(Collections.emptyList());
        }
        RowType keyType = source.inputType.project(definition.key);
        InternalRowSerializer serializer = new InternalRowSerializer(keyType);
        RowRangeIndex changedRows = RowRangeIndex.create(ranges);
        long keyBytes = keys.stream().mapToLong(BinaryRow::getSizeInBytes).sum();
        boolean nullKeyChanged = false;
        for (FileStoreTable table : Arrays.asList(source.before(), source.after())) {
            if (table == null) {
                continue;
            }
            // Apply the one-sided WHERE to split planning. Only the key is needed in the reader.
            TableScan scan =
                    table.newScan()
                            .withReadType(keyType)
                            .withRowRangeIndex(changedRows)
                            .withFilter(definition.scanPredicate);
            try (RecordReaderIterator<InternalRow> rows =
                    new RecordReaderIterator<>(
                            table.newRead().withReadType(keyType).createReader(scan.plan()))) {
                while (rows.hasNext()) {
                    InternalRow row = rows.next();
                    if (row.isNullAt(0)) {
                        if (!definition.preservesUnmatchedRows) {
                            continue;
                        }
                        nullKeyChanged = true;
                    }
                    BinaryRow value = serializer.toBinaryRow(row);
                    if (keys.contains(value)) {
                        continue;
                    }
                    keyBytes += value.getSizeInBytes();
                    if (keys.size() == MAX_JOIN_KEYS || keyBytes > MAX_JOIN_KEY_BYTES) {
                        return Optional.empty();
                    }
                    keys.add(value.copy());
                }
            }
        }
        return Optional.of(nullKeyChanged ? ranges : Collections.emptyList());
    }

    /** A source with the columns needed by the query and a necessary predicate for pruning. */
    public static final class Source {
        private final FileStoreTable table;
        private final List<String> columns;
        private final String key;
        @Nullable private final Predicate scanPredicate;
        private final boolean preservesUnmatchedRows;

        public Source(
                FileStoreTable table,
                List<String> columns,
                String key,
                @Nullable Predicate scanPredicate) {
            this(table, columns, key, scanPredicate, false);
        }

        public Source(
                FileStoreTable table,
                List<String> columns,
                String key,
                @Nullable Predicate scanPredicate,
                boolean preservesUnmatchedRows) {
            checkArgument(columns.contains(key), "Expected the join key in the input columns.");
            this.table = table;
            this.columns = new ArrayList<>(columns);
            this.key = key;
            this.scanPredicate = scanPredicate;
            this.preservesUnmatchedRows = preservesUnmatchedRows;
        }

        @Nullable
        public Predicate scanPredicate() {
            return scanPredicate;
        }

        public boolean preservesUnmatchedRows() {
            return preservesUnmatchedRows;
        }
    }

    /** Evaluates a bound query at pinned snapshots in left-to-right source order. */
    public interface JoinQuery {
        /**
         * Stage the complete result in the target, using a write-only writer. A null input denotes
         * a source without a snapshot and is evaluated as an empty relation.
         */
        List<CommitMessage> write(FileStoreTable target, List<FileStoreTable> inputs)
                throws Exception;

        /**
         * Compute signed multiplicities for the supplied keys. A null input has no snapshot. An
         * absent result requests a full refresh.
         */
        Optional<Map<BinaryRow, Long>> delta(
                RowType outputType,
                List<FileStoreTable> before,
                List<FileStoreTable> after,
                Set<BinaryRow> keys)
                throws Exception;

        /**
         * Evaluates the key union at both snapshots. A NULL key in the union is scoped to the given
         * row ranges on each input. An empty list skips that input's NULL scan, and a null list
         * allows all of its NULL keys.
         */
        default Optional<Map<BinaryRow, Long>> delta(
                RowType outputType,
                List<FileStoreTable> before,
                List<FileStoreTable> after,
                Set<BinaryRow> keys,
                @Nullable List<Range> leftNullKeyRanges,
                @Nullable List<Range> rightNullKeyRanges)
                throws Exception {
            return delta(outputType, before, after, keys);
        }
    }
}
