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
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.abort;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.checkCurrentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newCommit;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.publish;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateReadScope;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateSource;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateTarget;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;
import static org.apache.paimon.utils.Preconditions.checkState;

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
            MaterializedViewStateFile stateFile =
                    new MaterializedViewStateFile(target, query.stateType());
            IndexFileMeta previousFile = previous == null ? null : stateFileAt(base);
            Result planned =
                    previous == null ? null : planResult(query, version, stateFile, previousFile);
            Result result = planned == null ? query.bootstrap(target, version.after()) : planned;
            if (!result.overwrite) {
                commit.withOverwrite(null);
            }
            List<CommitMessage> messages = new ArrayList<>(result.messages);
            if (result.state != null) {
                try {
                    // Overwrite already removes all previous index files in the target.
                    messages.add(
                            stateChange(
                                    stateFile.write(result.state),
                                    result.overwrite ? null : previousFile));
                } catch (IOException | RuntimeException | Error failure) {
                    abort(commit, messages, failure);
                    throw failure;
                }
            }
            publish(commit, messages, MaterializedSource.progress(version), user);
        }
    }

    @Nullable
    private IndexFileMeta stateFileAt(Snapshot snapshot) {
        List<IndexFileMeta> files =
                target.store()
                        .newIndexFileHandler()
                        .scan(
                                snapshot,
                                MaterializedViewStateFile.TYPE,
                                BinaryRow.EMPTY_ROW,
                                MaterializedViewStateFile.BUCKET);
        checkState(files.size() <= 1, "Multiple intermediate state files for a scalar view.");
        return files.isEmpty() ? null : files.get(0);
    }

    private static CommitMessage stateChange(IndexFileMeta added, @Nullable IndexFileMeta removed) {
        return new CommitMessageImpl(
                BinaryRow.EMPTY_ROW,
                MaterializedViewStateFile.BUCKET,
                null,
                new DataIncrement(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonList(added),
                        removed == null
                                ? Collections.emptyList()
                                : Collections.singletonList(removed)),
                CompactIncrement.emptyIncrement());
    }

    @Nullable
    private Result planResult(
            ScalarQuery query,
            MaterializedSource version,
            MaterializedViewStateFile stateFile,
            @Nullable IndexFileMeta previousFile)
            throws Exception {
        try {
            Optional<List<Range>> ranges = version.changesWithEmptyStart();
            if (!ranges.isPresent()) {
                return null;
            }
            if (ranges.get().isEmpty()
                    || (previousFile == null
                            && !version.hasCandidateChanges(scanPredicate, ranges.get()))) {
                return new Result(Collections.emptyList(), null, false);
            }
            if (previousFile == null) {
                return null;
            }
            InternalRow state = stateFile.read(previousFile);
            Result result =
                    query.advance(
                                    target,
                                    state,
                                    version.before(),
                                    version.after(),
                                    ranges.get(),
                                    () -> version.unchangedRanges(ranges.get()))
                            .orElse(null);
            if (result != null
                    && !result.overwrite
                    && result.state != null
                    && state.equals(stateFile.toBinaryRow(result.state))) {
                // Reuse the immutable state file when only the source position changed.
                return new Result(result.messages, null, false);
            }
            return result;
        } catch (Exception e) {
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                return null;
            }
            throw e;
        }
    }

    /** Evaluates the scalar result at pinned source snapshots. */
    public interface ScalarQuery {

        RowType stateType();

        /** Evaluates the complete result. A null input denotes an empty source. */
        Result bootstrap(FileStoreTable target, @Nullable FileStoreTable input) throws Exception;

        /** Advances the saved state using the pinned snapshots, or requests a rebuild. */
        Optional<Result> advance(
                FileStoreTable target,
                InternalRow state,
                @Nullable FileStoreTable before,
                @Nullable FileStoreTable after,
                List<Range> changes,
                Supplier<List<Range>> unchanged)
                throws Exception;
    }

    /** The resulting aggregate state and optional replacement of the single projected row. */
    public static final class Result {

        private final List<CommitMessage> messages;
        @Nullable private final InternalRow state;
        private final boolean overwrite;

        /**
         * If overwrite is false the result rows are retained. A null state also retains the
         * existing intermediate row on such a refresh.
         */
        public Result(
                List<CommitMessage> messages, @Nullable InternalRow state, boolean overwrite) {
            this.messages = messages;
            this.state = state;
            this.overwrite = overwrite;
        }
    }
}
