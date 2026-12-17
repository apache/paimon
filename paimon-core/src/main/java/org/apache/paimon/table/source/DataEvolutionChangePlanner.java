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

package org.apache.paimon.table.source;

import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.SerializationAssignment;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.DataEvolutionUtils;
import org.apache.paimon.utils.ManifestReadThreadPool;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;
import org.apache.paimon.utils.ThreadPoolUtils.CloseableBatchIterator;

import org.apache.paimon.shade.guava30.com.google.common.collect.Iterators;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.LongStream;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Finds source row IDs whose existence or projected input may have changed. */
public final class DataEvolutionChangePlanner {

    private final FileStoreTable table;
    private final SnapshotManager snapshots;
    private final Map<Long, Snapshot> taggedSnapshots;
    private final ManifestList manifestList;
    private final ManifestFile.Factory manifestFileFactory;
    private final IndexFileHandler indexFileHandler;
    private final Map<Long, TableSchema> schemas = new HashMap<>();

    // Consecutive comparisons share one index manifest. Only the ordered consumer uses this cache.
    @Nullable private String lastIndexManifest;
    private Map<String, Pair<BinaryRow, DeletionFile>> lastDeletionFiles = Collections.emptyMap();

    public DataEvolutionChangePlanner(FileStoreTable table) {
        this(table, Collections.emptyMap());
    }

    DataEvolutionChangePlanner(FileStoreTable table, Map<Long, Snapshot> taggedSnapshots) {
        this.taggedSnapshots = taggedSnapshots;
        this.table = table;
        this.snapshots = table.snapshotManager();
        this.manifestList = table.store().manifestListFactory().create();
        this.manifestFileFactory = table.store().manifestFileFactory();
        this.indexFileHandler = table.store().newIndexFileHandler();
    }

    /** Compare two retained tags even if their snapshot files have expired. */
    public List<Range> changedRanges(String startTag, String endTag) {
        TagManager tags = table.tagManager();
        Snapshot start = tags.getOrThrow(startTag).trimToSnapshot();
        Snapshot end = tags.getOrThrow(endTag).trimToSnapshot();
        return forTags(start, end).changedRanges(start, end);
    }

    /** Find net deletions between two retained tags. */
    public List<Range> deletedRowIds(String startTag, String endTag) {
        TagManager tags = table.tagManager();
        Snapshot start = tags.getOrThrow(startTag).trimToSnapshot();
        Snapshot end = tags.getOrThrow(endTag).trimToSnapshot();
        return forTags(start, end).deletedRowIds(start, end);
    }

    private DataEvolutionChangePlanner forTags(Snapshot start, Snapshot end) {
        Map<Long, Snapshot> endpoints = new HashMap<>();
        endpoints.put(start.id(), start);
        endpoints.put(end.id(), end);
        return new DataEvolutionChangePlanner(table, endpoints);
    }

    /** Row IDs with different values or visibility at the two endpoints. */
    public List<Range> changedRanges(Snapshot start, Snapshot end) {
        Set<Integer> fields = new HashSet<>();
        List<Range> candidates = candidateRanges(start, end, fields);
        if (candidates.isEmpty()) {
            return candidates;
        }
        return RowDiffSplit.changedRanges(table, start, end, candidates, fields);
    }

    List<Range> candidateRanges(Snapshot start, Snapshot end, Set<Integer> fields) {
        checkState(
                table.coreOptions().dataEvolutionEnabled(),
                "Row diff requires a Data Evolution table.");
        try {
            return plan(start, end, null, fields)
                    .orElseThrow(
                            () ->
                                    new IllegalStateException(
                                            "Cannot compute row-diff between snapshots "
                                                    + start.id()
                                                    + " and "
                                                    + end.id()
                                                    + ". Check snapshot retention, schema changes and row ID reassignment. Rebuild the baseline."));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** IDs visible at the start but absent at the end, including deletion-vector changes. */
    public List<Range> deletedRowIds(Snapshot start, Snapshot end) {
        checkState(
                !table.coreOptions().queryAuthEnabled(),
                "Cannot expose raw deleted row IDs with query authorization.");
        List<Range> ranges = candidateRanges(start, end, new HashSet<>());
        // IDs allocated after the starting snapshot cannot contribute a net deletion.
        if (start.nextRowId() != null) {
            if (start.nextRowId() == 0) {
                return Collections.emptyList();
            }
            ranges =
                    Range.and(
                            ranges, Collections.singletonList(new Range(0, start.nextRowId() - 1)));
        }
        if (ranges.isEmpty()) {
            return ranges;
        }
        RoaringNavigableMap64 before =
                GlobalIndexLiveRowFilter.snapshotRows(table, start, null, ranges);
        before.andNot(GlobalIndexLiveRowFilter.snapshotRows(table, end, null, ranges));
        // Snapshot readers prune file groups, which can extend beyond the requested ranges.
        return Range.and(ranges, before.toRangeList());
    }

    /** An absent result requires a full refresh. A present empty list advances only the cursor. */
    public Optional<List<Range>> plan(
            Snapshot start, Snapshot end, @Nullable Set<Integer> dependencies) throws IOException {
        return plan(start, end, dependencies, null);
    }

    private Optional<List<Range>> plan(
            Snapshot start,
            Snapshot end,
            @Nullable Set<Integer> dependencies,
            @Nullable Set<Integer> writtenFields)
            throws IOException {
        if (start.id() > end.id()) {
            return Optional.empty();
        }
        List<Range> changes = new ArrayList<>();
        Integer configured = table.coreOptions().scanManifestParallelism();
        int parallelism =
                configured == null || configured <= 0
                        ? Runtime.getRuntime().availableProcessors()
                        : configured;
        Iterator<List<Long>> batches =
                Iterators.partition(
                        LongStream.rangeClosed(start.id(), end.id()).iterator(), parallelism);
        try {
            Snapshot previous = start;
            while (batches.hasNext()) {
                for (Pair<Snapshot, List<ManifestEntry>> delta :
                        loadBatch(batches.next(), start.id(), parallelism)) {
                    Snapshot next = delta.getLeft();
                    if (next.id() == start.id()) {
                        if (!next.equals(start)) {
                            return Optional.empty();
                        }
                    } else if (!collectChanges(
                            previous,
                            next,
                            delta.getRight(),
                            dependencies,
                            changes,
                            writtenFields)) {
                        return Optional.empty();
                    }
                    previous = next;
                }
            }
            if (!previous.equals(end)) {
                return Optional.empty();
            }
        } catch (IOException | RuntimeException e) {
            // Historical manifests and DVs can disappear during expiry or metadata repair.
            if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                return Optional.empty();
            }
            throw e;
        }
        return Optional.of(Range.sortAndMergeOverlap(changes, true));
    }

    private boolean collectChanges(
            Snapshot before,
            Snapshot after,
            List<ManifestEntry> delta,
            @Nullable Set<Integer> dependencies,
            List<Range> changes,
            @Nullable Set<Integer> writtenFields)
            throws IOException {
        Long oldNextRowId = before.nextRowId();
        Long newNextRowId = after.nextRowId();
        if (oldNextRowId == null
                || newNextRowId == null
                || newNextRowId < oldNextRowId
                || before.schemaId() != after.schemaId()
                || SerializationAssignment.planFile(after) != null) {
            return false;
        }

        if (after.commitKind() == Snapshot.CommitKind.COMPACT) {
            if (!oldNextRowId.equals(newNextRowId)) {
                // A range sort can allocate new IDs in a compact commit.
                return false;
            }
            if (!delta.isEmpty()
                    && delta.stream()
                            .allMatch(entry -> entry.file().maxSequenceNumber() <= before.id())) {
                // The standard Data Evolution compactor preserves row IDs and column versions.
                return true;
            }
        }

        if (delta.isEmpty()
                && after.commitKind() == Snapshot.CommitKind.OVERWRITE
                && !sameDataFiles(before, after)) {
            // Some maintenance paths replace the base manifest without recording file deltas.
            return false;
        }

        List<Range> newRanges = new ArrayList<>();
        for (ManifestEntry entry : delta) {
            DataFileMeta file = entry.file();
            if (file.firstRowId() == null) {
                return false;
            }
            Range range = file.nonNullRowIdRange();
            if (writtenFields != null && range.from < oldNextRowId) {
                TableSchema schema =
                        schemas.computeIfAbsent(file.schemaId(), table.schemaManager()::schema);
                writtenFields.addAll(DataEvolutionUtils.fileFieldIds(schema, file));
            }
            if (entry.kind() == FileKind.DELETE) {
                changes.add(range);
            } else if (range.from >= oldNextRowId) {
                changes.add(range);
                if (!isBlobFile(file.fileName()) && !isVectorStoreFile(file.fileName())) {
                    newRanges.add(range);
                }
            } else if (dependencies == null) {
                changes.add(range);
            } else {
                TableSchema schema =
                        schemas.computeIfAbsent(file.schemaId(), table.schemaManager()::schema);
                if (!Collections.disjoint(
                        dependencies, DataEvolutionUtils.fileFieldIds(schema, file))) {
                    changes.add(range);
                }
            }
        }
        if (newNextRowId > oldNextRowId
                && !RowRangeIndex.create(newRanges)
                        .contains(new Range(oldNextRowId, newNextRowId - 1))) {
            return false;
        }

        return collectDeletionChanges(before, after, changes);
    }

    private List<Pair<Snapshot, List<ManifestEntry>>> loadBatch(
            List<Long> ids, long startId, int parallelism) {
        // Drain this batch before deciding on a full refresh. Closing a partially consumed
        // iterator interrupts running manifest reads and can turn a normal fallback into an error.
        List<Pair<Snapshot, List<ManifestEntry>>> batch = new ArrayList<>(ids.size());
        try (CloseableBatchIterator<Pair<Snapshot, List<ManifestEntry>>> deltas =
                ManifestReadThreadPool.sequentialBatchedExecuteCloseable(
                        id -> Collections.singletonList(loadDelta(id, startId)),
                        ids,
                        parallelism)) {
            deltas.forEachRemaining(batch::add);
        }
        return batch;
    }

    private Pair<Snapshot, List<ManifestEntry>> loadDelta(long id, long startId) {
        Snapshot snapshot;
        try {
            // A rollback can reuse a snapshot ID, including a cached intermediate snapshot.
            snapshot = SnapshotManager.tryFromPath(snapshots.fileIO(), snapshots.snapshotPath(id));
        } catch (FileNotFoundException e) {
            // Only a retained tag can supply an expired endpoint.
            snapshot = taggedSnapshots.get(id);
            if (snapshot == null) {
                throw new UncheckedIOException(e);
            }
        }
        if (id == startId) {
            return Pair.of(snapshot, Collections.emptyList());
        }
        ManifestFile manifestFile = manifestFileFactory.create();
        List<ManifestEntry> entries = new ArrayList<>();
        for (ManifestFileMeta manifest : manifestList.readDeltaManifests(snapshot)) {
            entries.addAll(
                    manifestFile.read(
                            manifest.fileName(),
                            manifest.fileSize(),
                            null,
                            null,
                            row -> true,
                            entry -> true));
        }
        return Pair.of(snapshot, entries);
    }

    private boolean sameDataFiles(Snapshot before, Snapshot after) {
        if (manifestList.readDataManifests(before).equals(manifestList.readDataManifests(after))) {
            return true;
        }
        return new HashSet<>(table.store().newScan().withSnapshot(before).plan().files())
                .equals(new HashSet<>(table.store().newScan().withSnapshot(after).plan().files()));
    }

    private boolean collectDeletionChanges(Snapshot before, Snapshot after, List<Range> ranges)
            throws IOException {
        if (Objects.equals(before.indexManifest(), after.indexManifest())) {
            return true;
        }
        Map<String, Pair<BinaryRow, DeletionFile>> previous = deletionFiles(before);
        Map<String, Pair<BinaryRow, DeletionFile>> current = deletionFiles(after);
        Set<String> changedFiles = new HashSet<>(previous.keySet());
        changedFiles.addAll(current.keySet());
        changedFiles.removeIf(name -> Objects.equals(previous.get(name), current.get(name)));
        if (changedFiles.isEmpty()) {
            return true;
        }

        Set<BinaryRow> partitions = new HashSet<>();
        if (!table.schema().partitionKeys().isEmpty()) {
            for (String name : changedFiles) {
                if (previous.containsKey(name)) {
                    partitions.add(previous.get(name).getLeft());
                }
                if (current.containsKey(name)) {
                    partitions.add(current.get(name).getLeft());
                }
            }
        }
        List<BinaryRow> partitionFilter = new ArrayList<>(partitions);
        Map<String, DataFileMeta> previousAnchors = anchors(before, changedFiles, partitionFilter);
        Map<String, DataFileMeta> currentAnchors = anchors(after, changedFiles, partitionFilter);
        for (String name : changedFiles) {
            DataFileMeta oldAnchor = previousAnchors.get(name);
            DataFileMeta newAnchor = currentAnchors.get(name);
            if ((oldAnchor != null && oldAnchor.firstRowId() == null)
                    || (newAnchor != null && newAnchor.firstRowId() == null)) {
                return false;
            }
            if (oldAnchor == null
                    || newAnchor == null
                    || !oldAnchor.nonNullRowIdRange().equals(newAnchor.nonNullRowIdRange())) {
                if (oldAnchor != null) {
                    ranges.add(oldAnchor.nonNullRowIdRange());
                }
                if (newAnchor != null) {
                    ranges.add(newAnchor.nonNullRowIdRange());
                }
                continue;
            }

            DeletionVector oldVector = readDeletionVector(previous.get(name));
            DeletionVector newVector = readDeletionVector(current.get(name));
            Range anchorRange = oldAnchor.nonNullRowIdRange();
            collectChangedPositions(anchorRange, oldVector, newVector, ranges);
            collectChangedPositions(anchorRange, newVector, oldVector, ranges);
        }
        return true;
    }

    private Map<String, Pair<BinaryRow, DeletionFile>> deletionFiles(Snapshot snapshot) {
        if (Objects.equals(snapshot.indexManifest(), lastIndexManifest)) {
            return lastDeletionFiles;
        }
        Map<String, Pair<BinaryRow, DeletionFile>> files = new HashMap<>();
        for (IndexManifestEntry entry : indexFileHandler.scan(snapshot, DELETION_VECTORS_INDEX)) {
            String path = indexFileHandler.filePath(entry).toString();
            for (DeletionVectorMeta meta : entry.indexFile().dvRanges().values()) {
                files.put(
                        meta.dataFileName(),
                        Pair.of(
                                entry.partition(),
                                new DeletionFile(
                                        path, meta.offset(), meta.length(), meta.cardinality())));
            }
        }
        lastIndexManifest = snapshot.indexManifest();
        lastDeletionFiles = files;
        return files;
    }

    private Map<String, DataFileMeta> anchors(
            Snapshot snapshot, Set<String> names, List<BinaryRow> partitions) {
        Map<String, DataFileMeta> files = readAnchors(snapshot, names, partitions);
        if (!partitions.isEmpty() && files.size() != names.size()) {
            // A missing name may have been removed, or older metadata may point to another
            // partition. Keep the original name-only lookup for the unresolved anchors.
            Set<String> missing = new HashSet<>(names);
            missing.removeAll(files.keySet());
            files.putAll(readAnchors(snapshot, missing, Collections.emptyList()));
        }
        return files;
    }

    private Map<String, DataFileMeta> readAnchors(
            Snapshot snapshot, Set<String> names, List<BinaryRow> partitions) {
        FileStoreScan scan =
                table.store()
                        .newScan()
                        .withSnapshot(snapshot)
                        .withDataFileNameFilter(names::contains);
        if (!partitions.isEmpty()) {
            scan.withPartitionFilter(partitions);
        }
        Map<String, DataFileMeta> files = new HashMap<>();
        for (ManifestEntry entry : scan.plan().files()) {
            files.put(entry.file().fileName(), entry.file());
        }
        return files;
    }

    @Nullable
    private DeletionVector readDeletionVector(@Nullable Pair<BinaryRow, DeletionFile> file)
            throws IOException {
        return file == null ? null : DeletionVector.read(table.fileIO(), file.getRight());
    }

    private static void collectChangedPositions(
            Range range,
            @Nullable DeletionVector vector,
            @Nullable DeletionVector other,
            List<Range> changes) {
        if (vector != null) {
            vector.forEachDeletedPosition(
                    position -> {
                        checkState(
                                position >= 0 && position < range.count(),
                                "Deletion vector position %s is outside row range %s.",
                                position,
                                range);
                        if (other == null || !other.isDeleted(position)) {
                            long rowId = range.from + position;
                            changes.add(new Range(rowId, rowId));
                        }
                    });
        }
    }
}
