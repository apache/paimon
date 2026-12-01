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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;

import org.apache.paimon.shade.guava30.com.google.common.hash.Hashing;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.atSnapshot;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.checkCurrentSchema;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.validateBlobFields;

/** The pinned source head, read schema, and previous position of a materialized refresh. */
final class MaterializedSource {

    private static final int MAX_KEYS = 128;
    private static final long MAX_KEY_BYTES = 4L * 1024 * 1024;

    final FileStoreTable table;
    final FileStoreTable input;
    final RowType inputType;
    final String identity;
    final boolean unchanged;
    final boolean previouslyEmpty;
    @Nullable final Snapshot head;
    @Nullable final Snapshot start;
    private final String schemaVersion;

    MaterializedSource(
            FileStoreTable table,
            List<String> columns,
            String identity,
            @Nullable RefreshState previous) {
        checkCurrentSchema(table, "source");
        this.table = table;
        SnapshotManager snapshots = table.snapshotManager();
        // Another table handle can roll back and replace a cached snapshot ID.
        snapshots.invalidateCache();
        this.head = snapshots.latestSnapshot();
        this.input = head == null ? table : atSnapshot(table, head);
        validateBlobFields(input, columns, "source");
        this.inputType = input.rowType().project(columns);
        this.identity = identity;
        // A rollback can also make a numeric read schema ID reusable.
        this.schemaVersion =
                input.schema().id()
                        + ":"
                        + Hashing.sha256()
                                .hashString(
                                        JsonSerdeUtil.toJson(inputType), StandardCharsets.UTF_8);
        Long previousId = previous == null ? null : previous.sourceSnapshots().get(identity);
        String previousUuid =
                previous == null ? null : previous.sourceSnapshotUuids().get(identity);
        boolean sameSchema =
                previous != null
                        && schemaVersion.equals(previous.sourceSchemaVersions().get(identity));
        this.previouslyEmpty = sameSchema && Objects.equals(previousId, 0L) && previousUuid == null;
        this.unchanged =
                sameSchema
                        && Objects.equals(headId(), previousId)
                        && (head == null
                                || (head.uuid() != null && head.uuid().equals(previousUuid)));
        if (unchanged) {
            this.start = head;
        } else {
            Snapshot candidate =
                    sameSchema && previousUuid != null
                            ? startSnapshot(snapshots, previousId)
                            : null;
            this.start =
                    candidate != null && previousUuid.equals(candidate.uuid()) ? candidate : null;
        }
    }

    static String sourceIdentity(FileStoreTable table) {
        return table.uuid() + "@" + table.snapshotManager().branch();
    }

    static String qualifyIdentity(String identity, FileStoreTable table) {
        return identity
                + ":"
                + Hashing.sha256().hashString(table.location().toString(), StandardCharsets.UTF_8);
    }

    long headId() {
        return head == null ? 0 : head.id();
    }

    @Nullable
    FileStoreTable before() {
        return start == null ? null : unchanged ? input : atSnapshot(table, start);
    }

    @Nullable
    FileStoreTable after() {
        return head == null ? null : input;
    }

    Optional<List<Range>> changes() throws IOException {
        if (unchanged) {
            return Optional.of(Collections.emptyList());
        }
        if (start == null || head == null) {
            return Optional.empty();
        }
        Set<Integer> dependencies =
                inputType.getFields().stream().map(DataField::id).collect(Collectors.toSet());
        return new DataEvolutionChangePlanner(input).plan(start, head, dependencies);
    }

    /**
     * Collects affected keys and returns the ranges for this input's NULL keys. An absent result
     * requests a full refresh.
     */
    Optional<List<Range>> collectChangedKeys(
            String key, @Nullable Predicate scanPredicate, Set<BinaryRow> keys, boolean includeNull)
            throws Exception {
        Optional<List<Range>> changes = changesWithEmptyStart();
        if (!changes.isPresent()) {
            return Optional.empty();
        }
        List<Range> ranges = changes.get();
        if (ranges.isEmpty()) {
            return Optional.of(Collections.emptyList());
        }
        RowType keyType = inputType.project(key);
        InternalRowSerializer serializer = new InternalRowSerializer(keyType);
        RowRangeIndex changedRows = RowRangeIndex.create(ranges);
        long keyBytes = keys.stream().mapToLong(BinaryRow::getSizeInBytes).sum();
        boolean nullKeyChanged = false;
        for (FileStoreTable table : Arrays.asList(before(), after())) {
            if (table == null) {
                continue;
            }
            // Apply the one-sided WHERE to split planning. Only the key is needed in the reader.
            TableScan scan =
                    table.newScan()
                            .withReadType(keyType)
                            .withRowRangeIndex(changedRows)
                            .withFilter(scanPredicate);
            try (RecordReaderIterator<InternalRow> rows =
                    new RecordReaderIterator<>(
                            table.newRead().withReadType(keyType).createReader(scan.plan()))) {
                while (rows.hasNext()) {
                    InternalRow row = rows.next();
                    if (row.isNullAt(0)) {
                        if (!includeNull) {
                            continue;
                        }
                        nullKeyChanged = true;
                    }
                    BinaryRow value = serializer.toBinaryRow(row);
                    if (keys.contains(value)) {
                        continue;
                    }
                    keyBytes += value.getSizeInBytes();
                    if (keys.size() == MAX_KEYS || keyBytes > MAX_KEY_BYTES) {
                        return Optional.empty();
                    }
                    keys.add(value.copy());
                }
            }
        }
        return Optional.of(nullKeyChanged ? ranges : Collections.emptyList());
    }

    Optional<List<Range>> changesWithEmptyStart() throws IOException {
        Optional<List<Range>> changes = changes();
        if (changes.isPresent()) {
            return changes;
        }
        // All live rows at the current head are new to a previously empty input.
        Long nextRowId = head == null ? null : head.nextRowId();
        if (!previouslyEmpty || nextRowId == null) {
            return Optional.empty();
        }
        return Optional.of(
                nextRowId == 0
                        ? Collections.emptyList()
                        : Collections.singletonList(new Range(0, nextRowId - 1)));
    }

    List<Range> unchangedRanges(List<Range> changes) {
        // An incremental plan requires monotonic row IDs. All unchanged rows existed at start.
        Long nextRowId = start == null ? null : start.nextRowId();
        return nextRowId == null || nextRowId == 0L
                ? Collections.emptyList()
                : new Range(0, nextRowId - 1).exclude(changes);
    }

    boolean hasCandidateChanges(@Nullable Predicate scanPredicate, List<Range> ranges) {
        if (ranges.isEmpty()) {
            return false;
        }
        if (scanPredicate == null) {
            return true;
        }
        // Prune changed ranges using metadata before deciding whether to rebuild.
        RowRangeIndex changedRows = RowRangeIndex.create(ranges);
        return hasChangedSplits(after(), scanPredicate, changedRows)
                || hasChangedSplits(before(), scanPredicate, changedRows);
    }

    private static boolean hasChangedSplits(
            @Nullable FileStoreTable input, Predicate predicate, RowRangeIndex changedRows) {
        return input != null
                && !input.newScan()
                        .withRowRangeIndex(changedRows)
                        .withFilter(predicate)
                        .plan()
                        .splits()
                        .isEmpty();
    }

    static RefreshState progress(MaterializedSource... sources) {
        return progress(Collections.emptyList(), sources);
    }

    static RefreshState progress(
            List<ScalarAggregateState> aggregates, MaterializedSource... sources) {
        return progress(aggregates, Collections.emptyList(), sources);
    }

    static RefreshState progress(
            List<ScalarAggregateState> aggregates,
            List<String> bindings,
            MaterializedSource... sources) {
        Map<String, Long> heads = new LinkedHashMap<>();
        Map<String, String> uuids = new LinkedHashMap<>();
        Map<String, String> schemas = new LinkedHashMap<>();
        for (MaterializedSource source : sources) {
            heads.put(source.identity, source.headId());
            if (source.head != null && source.head.uuid() != null) {
                uuids.put(source.identity, source.head.uuid());
            }
            schemas.put(source.identity, source.schemaVersion);
        }
        return new RefreshState(heads, uuids, schemas, aggregates, bindings);
    }

    @Nullable
    private static Snapshot startSnapshot(SnapshotManager snapshots, @Nullable Long snapshotId) {
        if (snapshotId == null || snapshotId == 0) {
            return null;
        }
        try {
            return snapshots.tryGetSnapshot(snapshotId);
        } catch (FileNotFoundException e) {
            return null;
        }
    }
}
