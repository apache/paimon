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

package org.apache.paimon.operation;

import org.apache.paimon.Snapshot;
import org.apache.paimon.Snapshot.CommitKind;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.operation.commit.CommitChanges;
import org.apache.paimon.operation.commit.CommitChangesProvider;
import org.apache.paimon.operation.commit.ManifestEntryChanges;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DataFilePathFactories;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.SnapshotManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Filters replayed appends whose files were removed after writer preparation. */
final class AppendChangesProvider implements CommitChangesProvider {
    private static final Logger LOG = LoggerFactory.getLogger(AppendChangesProvider.class);

    private final FileStorePathFactory pathFactory;
    private final SnapshotManager snapshotManager;
    private final ManifestList manifestList;
    private final ManifestFile manifestFile;
    private final String tableName;
    private final CommitChanges changes;
    private final boolean skipEmptyAppend;
    private final long base;
    private final long maxAppendSnapshot;
    private final int bucket;
    private final RowType partitionType;
    private final List<CommitMessage> appends = new ArrayList<>();

    private final Set<FileEntry.Identifier> removed = new HashSet<>();
    private final Set<Set<FileEntry.Identifier>> columnAppends = new HashSet<>();
    private long checkedThrough;
    private boolean skipped;

    AppendChangesProvider(
            CommitChanges changes,
            ManifestCommittable committable,
            boolean hasCompaction,
            int bucket,
            RowType partitionType,
            FileStorePathFactory pathFactory,
            SnapshotManager snapshotManager,
            ManifestList manifestList,
            ManifestFile manifestFile,
            String tableName) {
        this.changes = changes;
        this.skipEmptyAppend = hasCompaction && committable instanceof RecoveredAppend;
        this.bucket = bucket;
        this.partitionType = partitionType;
        this.pathFactory = pathFactory;
        this.snapshotManager = snapshotManager;
        this.manifestList = manifestList;
        this.manifestFile = manifestFile;
        this.tableName = tableName;

        long earliest = Long.MAX_VALUE;
        long latest = Long.MIN_VALUE;
        if (committable instanceof RecoveredAppend) {
            columnAppends.addAll(((RecoveredAppend) committable).columnAppends);
        }
        for (CommitMessage message : committable.fileCommittables()) {
            Long snapshot = ((CommitMessageImpl) message).appendSnapshot();
            if (snapshot != null) {
                checkArgument(snapshot >= 0, "Invalid append snapshot: %s", snapshot);
                appends.add(message);
                earliest = Math.min(earliest, snapshot);
                latest = Math.max(latest, snapshot);
            }
        }
        this.base = earliest;
        this.maxAppendSnapshot = latest;
        this.checkedThrough = earliest;
    }

    @Override
    public CommitChanges provide(@Nullable Snapshot latest) {
        if (appends.isEmpty()) {
            return changes;
        }
        Long gap = scanRemovals(latest);
        if (gap != null) {
            validatePendingFiles(gap);
        }
        return filteredChanges();
    }

    ManifestCommittable filterForRecovery(ManifestCommittable committable) {
        // Recovery checks all remaining files, even when the snapshot history has gaps.
        scanRemovals(snapshotManager.latestSnapshot());
        if (removed.isEmpty() && checkedThrough == base) {
            return new RecoveredAppend(committable, committable.fileCommittables(), columnAppends);
        }

        List<CommitMessage> pending = new ArrayList<>();
        for (CommitMessage message : committable.fileCommittables()) {
            CommitMessageImpl msg = (CommitMessageImpl) message;
            Long baseline = msg.appendSnapshot();
            if (baseline == null) {
                pending.add(msg);
                continue;
            }

            // Only advance past history we actually checked. Commit still checks newer snapshots.
            long checked = Math.max(checkedThrough, baseline);
            if (removed.isEmpty()) {
                pending.add(msg.withCheckFromSnapshot(checked));
                continue;
            }

            ManifestEntryChanges entries = new ManifestEntryChanges(bucket);
            entries.collect(msg);
            List<DataFileMeta> files =
                    entries.appendTableFiles.stream()
                            .filter(e -> !removed.contains(e.identifier()))
                            .map(ManifestEntry::file)
                            .collect(Collectors.toList());
            if (!files.isEmpty()) {
                pending.add(
                        new CommitMessageImpl(
                                msg.partition(),
                                msg.bucket(),
                                msg.totalBuckets(),
                                new DataIncrement(
                                        files, Collections.emptyList(), Collections.emptyList()),
                                msg.compactIncrement(),
                                checked));
            }
        }
        // Live-file deduplication can still empty the append even if history removed nothing.
        return new RecoveredAppend(committable, pending, columnAppends);
    }

    /** Marks a recovered append so a pending compaction can record its checkpoint. */
    static final class RecoveredAppend extends ManifestCommittable {
        // Recovery strips replaced files before commit, so preserve the remaining checks.
        private final Set<Set<FileEntry.Identifier>> columnAppends;

        private RecoveredAppend(
                ManifestCommittable original,
                List<CommitMessage> pending,
                Set<Set<FileEntry.Identifier>> columnAppends) {
            super(original.identifier(), original.watermark(), pending, original.properties());
            this.columnAppends = columnAppends;
        }
    }

    @Nullable
    private Long scanRemovals(@Nullable Snapshot latest) {
        long end = latest == null ? Snapshot.FIRST_SNAPSHOT_ID - 1 : latest.id();
        checkArgument(
                maxAppendSnapshot <= end,
                "Append snapshot %s is ahead of latest snapshot %s",
                maxAppendSnapshot,
                end);
        if (checkedThrough == end) {
            return null;
        }

        ManifestEntryChanges replay = new ManifestEntryChanges(bucket);
        appends.forEach(replay::collect);
        Set<FileEntry.Identifier> candidates =
                replay.appendTableFiles.stream()
                        .map(FileEntry::identifier)
                        .collect(Collectors.toSet());
        Set<String> names = candidates.stream().map(id -> id.fileName).collect(Collectors.toSet());
        PartitionPredicate partitions =
                PartitionPredicate.fromMultiple(
                        partitionType,
                        candidates.stream().map(id -> id.partition).collect(Collectors.toSet()));
        // Scan newest first to find deletions before reaching a history gap.
        for (long id = end; id > checkedThrough && removed.size() < candidates.size(); id--) {
            try {
                Snapshot snapshot = id == end ? latest : snapshotManager.tryGetSnapshot(id);
                if (snapshot.commitKind() != CommitKind.COMPACT
                        && snapshot.commitKind() != CommitKind.OVERWRITE) {
                    continue;
                }
                for (ManifestFileMeta manifest : manifestList.readDeltaManifests(snapshot)) {
                    if (manifest.numDeletedFiles() > 0
                            && ManifestsReader.matchesPartitionFilter(manifest, partitions)) {
                        manifestFile
                                .readExpireFileEntries(
                                        manifest.fileName(),
                                        null,
                                        entry ->
                                                entry.kind() == FileKind.DELETE
                                                        && names.contains(entry.fileName()))
                                .stream()
                                .map(FileEntry::identifier)
                                .filter(candidates::contains)
                                .forEach(removed::add);
                    }
                }
            } catch (FileNotFoundException | RuntimeException e) {
                // A cached snapshot can outlive its delta manifests.
                if (e instanceof RuntimeException
                        && (!ExceptionUtils.findThrowable(e, FileNotFoundException.class)
                                        .isPresent()
                                || snapshotManager.snapshotExists(id))) {
                    throw (RuntimeException) e;
                }
                LOG.warn(
                        "Missing snapshot {} during append replay for table {} (prepared at {}, "
                                + "latest {}). Checking file existence, but earlier removals may be missed.",
                        id,
                        tableName,
                        base,
                        end);
                trackColumnAppends(id);
                return id;
            }
        }
        checkedThrough = end;
        return null;
    }

    // Column files can be compacted separately. After a history gap, even an existing
    // file may have been replaced and kept alive only by a tag.
    private void trackColumnAppends(long missingSnapshot) {
        for (CommitMessage message : appends) {
            if (message.checkFromSnapshot() >= missingSnapshot) {
                continue;
            }
            ManifestEntryChanges entries = new ManifestEntryChanges(bucket);
            entries.collect(message);
            if (entries.appendTableFiles.stream()
                    .anyMatch(e -> isBlobFile(e.fileName()) || isVectorStoreFile(e.fileName()))) {
                columnAppends.add(
                        entries.appendTableFiles.stream()
                                .map(FileEntry::identifier)
                                .collect(Collectors.toSet()));
            }
        }
    }

    boolean skipped() {
        return skipped;
    }

    boolean skipAfterFiltering(List<ManifestEntry> remaining) {
        checkPartialAppends(remaining);
        skipped =
                skipEmptyAppend
                        && remaining.isEmpty()
                        && changes.changelogFiles.isEmpty()
                        && changes.indexFiles.isEmpty();
        return skipped;
    }

    // After both filters, publish either the entire original append or none of it.
    private void checkPartialAppends(List<ManifestEntry> remaining) {
        if (columnAppends.isEmpty() || remaining.isEmpty()) {
            return;
        }
        Set<FileEntry.Identifier> pending =
                remaining.stream().map(FileEntry::identifier).collect(Collectors.toSet());
        for (Set<FileEntry.Identifier> files : columnAppends) {
            checkState(
                    Collections.disjoint(pending, files) || pending.containsAll(files),
                    "Cannot verify a partial append to %s after snapshot expiration.",
                    tableName);
        }
    }

    private void validatePendingFiles(long missingSnapshot) {
        ManifestEntryChanges pending = new ManifestEntryChanges(bucket);
        for (CommitMessage message : appends) {
            if (message.checkFromSnapshot() < missingSnapshot) {
                pending.collect(message);
            }
        }
        DataFilePathFactories paths = new DataFilePathFactories(pathFactory);
        for (ManifestEntry entry : pending.appendTableFiles) {
            if (removed.contains(entry.identifier())) {
                continue;
            }
            for (Path path :
                    entry.file().collectFiles(paths.get(entry.partition(), entry.bucket()))) {
                try {
                    if (!snapshotManager.fileIO().exists(path)) {
                        throw new FileNotFoundException("Missing append file: " + path);
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException("Cannot verify append file " + path, e);
                }
            }
        }
    }

    private CommitChanges filteredChanges() {
        if (removed.isEmpty()) {
            return changes;
        }
        return new CommitChanges(
                changes.tableFiles.stream()
                        .filter(
                                entry ->
                                        entry.kind() != FileKind.ADD
                                                || !removed.contains(entry.identifier()))
                        .collect(Collectors.toList()),
                changes.changelogFiles,
                changes.indexFiles);
    }
}
