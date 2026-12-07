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
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.RowType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.atSnapshot;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.checkCurrentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.commitProjectedDelta;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommit;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newSourceScan;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.publish;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateReadScope;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateSource;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateTarget;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Recomputes affected groups of a single Data Evolution source. */
@Experimental
public final class DataEvolutionMaterializedGroupRefresh {

    private static final Logger LOG =
            LoggerFactory.getLogger(DataEvolutionMaterializedGroupRefresh.class);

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
        MaterializedSource version = new MaterializedSource(source, columns, previous);
        if (version.unchanged) {
            LOG.debug(
                    "Grouped refresh of {} skipped at source snapshot {}.",
                    target.name(),
                    version.headId());
            return;
        }

        FileStoreTable after = version.after();
        String user = "materialized-table-" + UUID.randomUUID();
        RefreshState state = MaterializedSource.progress(version);
        String reason = "initial refresh";
        if (base != null) {
            Optional<Map<BinaryRow, Long>> delta = planDelta(query, version, after, base);
            if (delta.isPresent()) {
                if (commitProjectedDelta(target, base, user, state, delta.get())) {
                    LOG.info(
                            "Grouped refresh of {} at source snapshot {} committed {}.",
                            target.name(),
                            version.headId(),
                            delta.get().isEmpty() ? "source progress only" : "incremental results");
                    return;
                }
                reason = "could not apply projected changes to the target";
            } else {
                reason = "incremental group replay unavailable";
            }
        }
        try (TableCommitImpl commit = newCommit(target, user, true)) {
            List<CommitMessage> messages =
                    after == null ? Collections.emptyList() : query.write(target, after);
            publish(commit, messages, state, user);
        }
        LOG.info(
                "Grouped refresh of {} at source snapshot {} committed a full rebuild: {}.",
                target.name(),
                version.headId(),
                reason);
    }

    /** Plans the grouped read of a pinned source snapshot with optional global index pruning. */
    public static List<Split> planSourceSplits(
            FileStoreTable input, RowType readType, @Nullable Predicate predicate) {
        try {
            return newSourceScan(input, readType, predicate, true).plan().splits();
        } catch (RuntimeException failure) {
            if (predicate == null
                    || !input.coreOptions().globalIndexEnabled()
                    || !findThrowable(failure, IOException.class).isPresent()) {
                throw failure;
            }
            LOG.debug("Retrying grouped scan of {} with file pruning.", input.name(), failure);
            return newSourceScan(input, readType, predicate).plan().splits();
        }
    }

    private Optional<Map<BinaryRow, Long>> planDelta(
            GroupQuery query,
            MaterializedSource version,
            @Nullable FileStoreTable after,
            Snapshot base)
            throws Exception {
        try {
            // A planned delta cannot decrease the next row ID, so the head bounds both scans.
            Long nextRowId = version.head == null ? null : version.head.nextRowId();
            if (maxReplayRows != Long.MAX_VALUE
                    && (maxReplayRows == 0 || nextRowId == null || nextRowId > maxReplayRows)) {
                LOG.info(
                        "Grouped replay for {} at source snapshot {} cannot reproduce the previous aggregate exactly.",
                        target.name(),
                        version.headId());
                return version.changesWithEmptyStart()
                        .filter(ranges -> !version.hasCandidateChanges(scanPredicate, ranges))
                        .map(ignored -> Collections.emptyMap());
            }
            Set<BinaryRow> keys = new HashSet<>();
            if (!version.collectChangedKeys(key, scanPredicate, keys, true).isPresent()) {
                LOG.info(
                        "Grouped replay for {} at source snapshot {} cannot collect changed keys within the available history and budget.",
                        target.name(),
                        version.headId());
                return Optional.empty();
            }
            if (keys.isEmpty()) {
                return Optional.of(Collections.emptyMap());
            }
            return query.delta(
                    target.rowType(),
                    version.before(),
                    after,
                    keys,
                    () -> previousResultHasAtMost(base, 2L * keys.size()));
        } catch (Exception e) {
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                LOG.info(
                        "Grouped replay for {} at source snapshot {} is missing a historical file.",
                        target.name(),
                        version.headId());
                return Optional.empty();
            }
            throw e;
        }
    }

    private boolean previousResultHasAtMost(Snapshot base, long limit) {
        // The snapshot count can include old result rows retained behind deletion vectors.
        if (base.totalRecordCount() <= limit) {
            return true;
        }
        for (Split split : atSnapshot(target, base).newScan().plan().splits()) {
            OptionalLong rows = split.mergedRowCount();
            if (!rows.isPresent() || rows.getAsLong() > limit) {
                return false;
            }
            limit -= rows.getAsLong();
        }
        return true;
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

        /** Can check whether affected keys account for at least half of the previous result. */
        default Optional<Map<BinaryRow, Long>> delta(
                RowType outputType,
                @Nullable FileStoreTable before,
                @Nullable FileStoreTable after,
                Set<BinaryRow> keys,
                BooleanSupplier broadChange)
                throws Exception {
            return delta(outputType, before, after, keys);
        }
    }
}
