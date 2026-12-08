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

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.snapshot.IncrementalDeltaStartingScanner;
import org.apache.paimon.table.source.snapshot.StartingScanner;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

/** Plans new rows or affected partitions of an ordinary append source. */
final class AppendMaterializedChangePlanner {

    static final Changes NO_CHANGES = new Changes(Collections.emptyList(), null, null);

    private AppendMaterializedChangePlanner() {}

    /** An absent plan requires a full refresh. An empty plan can advance the source position. */
    static Optional<Changes> plan(MaterializedSource source) throws IOException {
        if (source.unchanged) {
            return Optional.of(NO_CHANGES);
        }
        Snapshot head = source.head;
        if (head == null) {
            return Optional.empty();
        }

        try {
            if (source.previouslyEmpty) {
                return Optional.of(new Changes(source.input.newScan().plan().splits(), null, null));
            }
            Snapshot start = source.start;
            if (start == null || start.id() >= head.id()) {
                return Optional.empty();
            }

            SnapshotManager snapshots = source.table.snapshotManager();
            boolean deletionVectors = source.table.coreOptions().deletionVectorsEnabled();
            boolean partitioned = !source.table.partitionKeys().isEmpty();
            List<Snapshot> appends = new ArrayList<>();
            Set<BinaryRow> partitions = new HashSet<>();
            boolean comparePartitions = false;
            Snapshot previous = start;
            while (previous.id() < head.id()) {
                long nextId = previous.id() + 1;
                Snapshot next = nextId == head.id() ? head : snapshots.tryGetSnapshot(nextId);
                if (next.schemaId() != previous.schemaId()
                        || next.operation() == Snapshot.Operation.REPLACE_TABLE_AS_SELECT
                        || next.operation()
                                == Snapshot.Operation.CREATE_OR_REPLACE_TABLE_AS_SELECT) {
                    return Optional.empty();
                }
                boolean indexChanged =
                        deletionVectors
                                && !Objects.equals(next.indexManifest(), previous.indexManifest());
                comparePartitions |= indexChanged;
                switch (next.commitKind()) {
                    case APPEND:
                        appends.add(next);
                        break;
                    case OVERWRITE:
                        if (!partitioned
                                || (!collectDeltaPartitions(source.table, next, partitions)
                                        && !indexChanged)) {
                            // A manifest repair can replace the base while leaving the delta empty.
                            return Optional.empty();
                        }
                        comparePartitions = true;
                        break;
                    case COMPACT:
                    case ANALYZE:
                        if (next.deltaRecordCount() != 0) {
                            return Optional.empty();
                        }
                        break;
                    default:
                        return Optional.empty();
                }
                if (comparePartitions && !partitioned) {
                    return Optional.empty();
                }
                previous = next;
            }

            if (comparePartitions) {
                for (Snapshot append : appends) {
                    collectDeltaPartitions(source.table, append, partitions);
                }
                if (deletionVectors
                        && !Objects.equals(start.indexManifest(), head.indexManifest())) {
                    collectDeletionPartitions(source.table, start, head, partitions);
                }
                return Optional.of(partitionChanges(source.table, partitions));
            }
            if (appends.isEmpty()) {
                return Optional.of(NO_CHANGES);
            }
            StartingScanner.ScannedResult result =
                    (StartingScanner.ScannedResult)
                            new IncrementalDeltaStartingScanner(
                                            snapshots, start.id(), head.id(), ScanMode.DELTA)
                                    .scan(source.table.newSnapshotReader());
            return Optional.of(new Changes(result.splits(), null, null));
        } catch (IOException | RuntimeException failure) {
            if (ExceptionUtils.findThrowable(failure, FileNotFoundException.class).isPresent()) {
                return Optional.empty();
            }
            throw failure;
        }
    }

    private static boolean collectDeltaPartitions(
            FileStoreTable table, Snapshot snapshot, Set<BinaryRow> partitions) {
        Iterator<ManifestEntry> files =
                table.store()
                        .newScan()
                        .withSnapshot(snapshot)
                        .withKind(ScanMode.DELTA)
                        .readFileIterator();
        boolean hasFiles = files.hasNext();
        files.forEachRemaining(file -> partitions.add(file.partition()));
        return hasFiles;
    }

    private static void collectDeletionPartitions(
            FileStoreTable table, Snapshot start, Snapshot head, Set<BinaryRow> partitions) {
        IndexFileHandler indexes = table.store().newIndexFileHandler();
        Set<IndexManifestEntry> previous =
                new HashSet<>(indexes.scan(start, DELETION_VECTORS_INDEX));
        for (IndexManifestEntry entry : indexes.scan(head, DELETION_VECTORS_INDEX)) {
            if (!previous.remove(entry)) {
                partitions.add(entry.partition());
            }
        }
        previous.forEach(entry -> partitions.add(entry.partition()));
    }

    private static Changes partitionChanges(FileStoreTable table, Set<BinaryRow> partitions) {
        if (partitions.isEmpty()) {
            return NO_CHANGES;
        }
        return new Changes(
                Collections.emptyList(),
                PartitionPredicate.fromMultiple(table.schema().logicalPartitionType(), partitions),
                new ExcludedPartitions(partitions));
    }

    static final class Changes {
        final List<Split> appendedSplits;
        @Nullable final PartitionPredicate affected;
        @Nullable final PartitionPredicate remaining;

        private Changes(
                List<Split> appendedSplits,
                @Nullable PartitionPredicate affected,
                @Nullable PartitionPredicate remaining) {
            this.appendedSplits = appendedSplits;
            this.affected = affected;
            this.remaining = remaining;
        }
    }

    private static final class ExcludedPartitions implements PartitionPredicate {
        private static final long serialVersionUID = 1L;

        private final Set<BinaryRow> partitions;

        private ExcludedPartitions(Set<BinaryRow> partitions) {
            this.partitions = partitions;
        }

        @Override
        public boolean test(BinaryRow partition) {
            return !partitions.contains(partition);
        }

        @Override
        public boolean test(
                long rowCount,
                InternalRow minValues,
                InternalRow maxValues,
                InternalArray nullCounts) {
            // Bounds alone cannot establish that every partition is excluded.
            return true;
        }
    }
}
