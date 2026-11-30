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
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.util.ArrayList;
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

/** Recomputes affected groups of a single Data Evolution source. */
@Experimental
public final class DataEvolutionMaterializedGroupRefresh {

    private final FileStoreTable source;
    private final FileStoreTable target;
    private final List<String> columns;
    private final String key;
    @Nullable private final Predicate scanPredicate;
    private final long maxReplayRows;

    /**
     * The row limit bounds when the query can reproduce the previous aggregate values exactly. Use
     * zero to rebuild the view when groups change, or {@link Long#MAX_VALUE} for unbounded replay.
     */
    public DataEvolutionMaterializedGroupRefresh(
            FileStoreTable source,
            FileStoreTable target,
            List<String> columns,
            String key,
            @Nullable Predicate scanPredicate,
            long maxReplayRows) {
        validateTarget(target);
        validateReadScope(target, "target");
        validateSource(source, target);
        checkArgument(columns.contains(key), "Expected the grouping key in the input columns.");
        this.source = source;
        this.target = target;
        this.columns = new ArrayList<>(columns);
        this.key = key;
        this.scanPredicate = scanPredicate;
        this.maxReplayRows = maxReplayRows;
    }

    /** The caller serializes refreshes and other writes to the target. */
    public void refresh(GroupQuery query) throws Exception {
        checkCurrentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        RefreshState previous = base == null ? null : base.refreshState();
        MaterializedSource version =
                new MaterializedSource(
                        source, columns, MaterializedSource.sourceIdentity(source), previous);
        if (version.unchanged) {
            return;
        }

        FileStoreTable after = version.after();
        String user = "materialized-table-" + UUID.randomUUID();
        RefreshState state = MaterializedSource.progress(version);
        if (base != null) {
            Optional<Map<BinaryRow, Long>> delta = planDelta(query, version, after);
            if (delta.isPresent() && commitProjectedDelta(target, base, user, state, delta.get())) {
                return;
            }
        }
        try (TableCommitImpl commit = newCommit(target, user, true)) {
            List<CommitMessage> messages =
                    after == null ? Collections.emptyList() : query.write(target, after);
            publish(commit, messages, state, user);
        }
    }

    private Optional<Map<BinaryRow, Long>> planDelta(
            GroupQuery query, MaterializedSource version, @Nullable FileStoreTable after)
            throws Exception {
        try {
            // A planned delta cannot decrease the next row ID, so the head bounds both scans.
            Long nextRowId = version.head == null ? null : version.head.nextRowId();
            if (maxReplayRows != Long.MAX_VALUE
                    && (maxReplayRows == 0 || nextRowId == null || nextRowId > maxReplayRows)) {
                return version.keyChangeRanges()
                        .filter(ranges -> !hasCandidateChanges(version, after, ranges))
                        .map(ignored -> Collections.emptyMap());
            }
            Set<BinaryRow> keys = new HashSet<>();
            if (!version.collectChangedKeys(key, scanPredicate, keys, true).isPresent()) {
                return Optional.empty();
            }
            if (keys.isEmpty()) {
                return Optional.of(Collections.emptyMap());
            }
            return query.delta(target.rowType(), version.before(), after, keys);
        } catch (Exception e) {
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                return Optional.empty();
            }
            throw e;
        }
    }

    private boolean hasCandidateChanges(
            MaterializedSource version, @Nullable FileStoreTable after, List<Range> ranges) {
        if (ranges.isEmpty()) {
            return false;
        }
        if (scanPredicate == null) {
            return true;
        }
        // Prune changed ranges using metadata before deciding whether to rebuild.
        RowRangeIndex changedRows = RowRangeIndex.create(ranges);
        return hasChangedSplits(after, changedRows)
                || hasChangedSplits(version.before(), changedRows);
    }

    private boolean hasChangedSplits(@Nullable FileStoreTable input, RowRangeIndex changedRows) {
        return input != null
                && !input.newScan()
                        .withRowRangeIndex(changedRows)
                        .withFilter(scanPredicate)
                        .plan()
                        .splits()
                        .isEmpty();
    }

    /** Evaluates grouped results of a bound query at pinned snapshots. */
    public interface GroupQuery {

        /** Stages the complete grouped result in the target using a write-only writer. */
        List<CommitMessage> write(FileStoreTable target, FileStoreTable input) throws Exception;

        /**
         * Computes signed multiplicities for the affected groups. A null input has no snapshot. An
         * absent result requests a full refresh.
         */
        Optional<Map<BinaryRow, Long>> delta(
                RowType outputType,
                @Nullable FileStoreTable before,
                @Nullable FileStoreTable after,
                Set<BinaryRow> keys)
                throws Exception;
    }
}
