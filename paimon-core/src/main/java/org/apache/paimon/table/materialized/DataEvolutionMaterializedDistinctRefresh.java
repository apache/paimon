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
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.checkCurrentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.commitProjectedDelta;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommit;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.publish;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateReadScope;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateSource;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateTarget;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;

/** Refreshes a distinct projection over a single Data Evolution source. */
@Experimental
public final class DataEvolutionMaterializedDistinctRefresh {

    private final FileStoreTable source;
    private final FileStoreTable target;
    private final List<String> columns;

    public DataEvolutionMaterializedDistinctRefresh(
            FileStoreTable source, FileStoreTable target, List<String> columns) {
        validateTarget(target);
        validateReadScope(target, "target");
        validateSource(source, target);
        this.source = source;
        this.target = target;
        this.columns = new ArrayList<>(columns);
    }

    /** The caller serializes refreshes and other writes to the target. */
    public void refresh(DistinctQuery query) throws Exception {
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
            DistinctQuery query, MaterializedSource version, @Nullable FileStoreTable after)
            throws Exception {
        try {
            Optional<List<Range>> result = version.changesWithEmptyStart();
            if (!result.isPresent()) {
                return Optional.empty();
            }
            List<Range> changes = result.get();
            if (changes.isEmpty()) {
                return Optional.of(Collections.emptyMap());
            }
            return query.delta(
                    target.rowType(),
                    version.before(),
                    after,
                    changes,
                    () -> version.unchangedRanges(changes));
        } catch (Exception e) {
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                return Optional.empty();
            }
            throw e;
        }
    }

    /** Evaluates membership of projected rows in the pinned source snapshots. */
    public interface DistinctQuery {

        /** Stages the complete distinct result. */
        List<CommitMessage> write(FileStoreTable target, FileStoreTable input) throws Exception;

        /** Computes signed membership changes. An absent result requests a rebuild. */
        Optional<Map<BinaryRow, Long>> delta(
                RowType outputType,
                @Nullable FileStoreTable before,
                @Nullable FileStoreTable after,
                List<Range> changes,
                Supplier<List<Range>> unchanged)
                throws Exception;
    }
}
