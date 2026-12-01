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
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.checkCurrentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommit;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.publish;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateReadScope;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateSource;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateTarget;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;

/** Refreshes a single-source scalar aggregate over Data Evolution rows. */
@Experimental
public final class DataEvolutionMaterializedScalarRefresh {

    private final FileStoreTable source;
    private final FileStoreTable target;
    private final List<String> columns;
    @Nullable private final Predicate scanPredicate;

    public DataEvolutionMaterializedScalarRefresh(
            FileStoreTable source,
            FileStoreTable target,
            List<String> columns,
            @Nullable Predicate scanPredicate) {
        validateTarget(target);
        validateReadScope(target, "target");
        validateSource(source, target);
        this.source = source;
        this.target = target;
        this.columns = new ArrayList<>(columns);
        this.scanPredicate = scanPredicate;
    }

    /** The caller serializes refreshes and other writes to the target. */
    public void refresh(ScalarQuery query) throws Exception {
        checkCurrentSchema(target, "target");
        Snapshot base = target.snapshotManager().latestSnapshot();
        RefreshState previous = base == null ? null : base.refreshState();
        MaterializedSource version =
                new MaterializedSource(
                        source, columns, MaterializedSource.sourceIdentity(source), previous);
        if (version.unchanged) {
            return;
        }

        String user = "materialized-table-" + UUID.randomUUID();
        try (TableCommitImpl commit = newCommit(target, user, true)) {
            Result planned = previous == null ? null : planResult(query, version, previous);
            Result result = planned == null ? query.bootstrap(target, version.after()) : planned;
            if (!result.overwrite) {
                commit.withOverwrite(null);
            }
            RefreshState state = MaterializedSource.progress(result.aggregates, version);
            publish(commit, result.messages, state, user);
        }
    }

    @Nullable
    private Result planResult(ScalarQuery query, MaterializedSource version, RefreshState previous)
            throws Exception {
        try {
            Optional<List<Range>> ranges = version.changesWithEmptyStart();
            if (!ranges.isPresent()) {
                return null;
            }
            List<ScalarAggregateState> aggregates = previous.scalarAggregates();
            if (ranges.get().isEmpty()
                    || (aggregates.isEmpty()
                            && !version.hasCandidateChanges(scanPredicate, ranges.get()))) {
                return new Result(Collections.emptyList(), aggregates, false);
            }
            return aggregates.isEmpty()
                    ? null
                    : query.advance(
                                    target,
                                    aggregates,
                                    version.before(),
                                    version.after(),
                                    ranges.get(),
                                    () -> version.unchangedRanges(ranges.get()))
                            .orElse(null);
        } catch (Exception e) {
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                return null;
            }
            throw e;
        }
    }

    /** Evaluates the scalar result at pinned source snapshots. */
    public interface ScalarQuery {

        /** Evaluates the complete result. A null input denotes an empty source. */
        Result bootstrap(FileStoreTable target, @Nullable FileStoreTable input) throws Exception;

        /** Advances the saved state using the pinned snapshots, or requests a rebuild. */
        Optional<Result> advance(
                FileStoreTable target,
                List<ScalarAggregateState> aggregates,
                @Nullable FileStoreTable before,
                @Nullable FileStoreTable after,
                List<Range> changes,
                Supplier<List<Range>> unchanged)
                throws Exception;
    }

    /** The resulting aggregate state and optional replacement of the single projected row. */
    public static final class Result {

        private final List<CommitMessage> messages;
        private final List<ScalarAggregateState> aggregates;
        private final boolean overwrite;

        /**
         * If overwrite is false only the refresh state changes. Otherwise the staged messages
         * replace the result.
         */
        public Result(
                List<CommitMessage> messages,
                List<ScalarAggregateState> aggregates,
                boolean overwrite) {
            this.messages = messages;
            this.aggregates = aggregates;
            this.overwrite = overwrite;
        }
    }
}
