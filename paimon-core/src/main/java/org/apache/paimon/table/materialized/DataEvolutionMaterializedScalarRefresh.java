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
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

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
        if (version.unchanged && version.start != null) {
            return;
        }

        // The scalar result can depend on the read schema even before the first source snapshot.
        boolean overwrite = version.start == null || needsOverwrite(version);
        String user = "materialized-table-" + UUID.randomUUID();
        try (TableCommitImpl commit = newCommit(target, user, overwrite)) {
            List<CommitMessage> messages =
                    overwrite ? query.write(target, version.after()) : Collections.emptyList();
            publish(commit, messages, MaterializedSource.progress(version), user);
        }
    }

    private boolean needsOverwrite(MaterializedSource version) throws IOException {
        try {
            return version.changes()
                    .map(ranges -> version.hasCandidateChanges(scanPredicate, ranges))
                    .orElse(true);
        } catch (IOException | RuntimeException e) {
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                return true;
            }
            throw e;
        }
    }

    /** Evaluates the scalar result at a pinned source snapshot. */
    @FunctionalInterface
    public interface ScalarQuery {

        /** Writes the complete result. A null input denotes an empty source. */
        List<CommitMessage> write(FileStoreTable target, @Nullable FileStoreTable input)
                throws Exception;
    }
}
