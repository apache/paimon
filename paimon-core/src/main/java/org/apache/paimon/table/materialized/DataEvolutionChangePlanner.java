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
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.utils.DataEvolutionUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Finds source row IDs whose existence or projected input may have changed. */
final class DataEvolutionChangePlanner {

    static final long DEFAULT_MAX_CACHED_DELETION_VECTOR_BYTES = 16L * 1024 * 1024;

    private final FileStoreTable table;
    private final SnapshotManager snapshots;
    private final ManifestList manifestList;
    private final ManifestFile manifestFile;
    private final IndexFileHandler indexFileHandler;
    private final Map<Long, TableSchema> schemas = new HashMap<>();
    private final long maxCachedDeletionVectorBytes;

    DataEvolutionChangePlanner(FileStoreTable table) {
        this(table, DEFAULT_MAX_CACHED_DELETION_VECTOR_BYTES);
    }

    DataEvolutionChangePlanner(FileStoreTable table, long maxCachedDeletionVectorBytes) {
        checkArgument(
                maxCachedDeletionVectorBytes >= 0,
                "maxCachedDeletionVectorBytes must be non-negative: %s",
                maxCachedDeletionVectorBytes);
        this.table = table;
        this.snapshots = table.snapshotManager();
        this.manifestList = table.store().manifestListFactory().create();
        this.manifestFile = table.store().manifestFileFactory().create();
        this.indexFileHandler = table.store().newIndexFileHandler();
        this.maxCachedDeletionVectorBytes = maxCachedDeletionVectorBytes;
    }

    /** An absent result requires a full refresh. A present empty list advances only the cursor. */
    Optional<List<Range>> plan(Snapshot start, Snapshot end, Set<Integer> dependencies)
            throws IOException {
        return plan(start, end, dependencies, new DeletionFilesCache());
    }

    Optional<List<Range>> plan(
            Snapshot start,
            Snapshot end,
            Set<Integer> dependencies,
            DeletionFilesCache deletionFilesCache)
            throws IOException {
        if (start.id() > end.id()) {
            return Optional.empty();
        }
        List<Range> changes = new ArrayList<>();
        Snapshot previous = start;
        while (previous.id() < end.id()) {
            try {
                Snapshot next =
                        previous.id() + 1 == end.id()
                                ? end
                                : snapshots.tryGetSnapshot(previous.id() + 1);
                boolean retainVectorsForNextStep = next.id() < end.id();
                if (!collectChanges(
                        previous,
                        next,
                        dependencies,
                        deletionFilesCache,
                        retainVectorsForNextStep,
                        changes)) {
                    return Optional.empty();
                }
                previous = next;
            } catch (IOException | RuntimeException e) {
                // Historical manifests and DVs can disappear during expiry or metadata repair.
                if (findThrowable(e, FileNotFoundException.class).isPresent()) {
                    return Optional.empty();
                }
                throw e;
            }
        }
        return Optional.of(Range.sortAndMergeOverlap(changes, true));
    }

    private boolean collectChanges(
            Snapshot before,
            Snapshot after,
            Set<Integer> dependencies,
            DeletionFilesCache deletionFilesCache,
            boolean retainVectorsForNextStep,
            List<Range> changes)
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

        List<ManifestEntry> delta = readDelta(after);
        if (after.commitKind() == Snapshot.CommitKind.COMPACT) {
            if (!oldNextRowId.equals(newNextRowId)) {
                // A range sort can allocate new IDs in a compact commit.
                return false;
            }
            if (!delta.isEmpty()
                    && delta.stream()
                            .allMatch(entry -> entry.file().maxSequenceNumber() <= before.id())) {
                // The standard Data Evolution compactor preserves row IDs and column versions.
                if (!retainVectorsForNextStep) {
                    deletionFilesCache.clearVectors();
                }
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
            if (entry.kind() == FileKind.DELETE) {
                changes.add(range);
            } else if (range.from >= oldNextRowId) {
                changes.add(range);
                if (!isBlobFile(file.fileName()) && !isVectorStoreFile(file.fileName())) {
                    newRanges.add(range);
                }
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

        return collectDeletionChanges(
                before, after, deletionFilesCache, retainVectorsForNextStep, changes);
    }

    private List<ManifestEntry> readDelta(Snapshot snapshot) {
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
        return entries;
    }

    private boolean sameDataFiles(Snapshot before, Snapshot after) {
        if (manifestList.readDataManifests(before).equals(manifestList.readDataManifests(after))) {
            return true;
        }
        return new HashSet<>(table.store().newScan().withSnapshot(before).plan().files())
                .equals(new HashSet<>(table.store().newScan().withSnapshot(after).plan().files()));
    }

    private boolean collectDeletionChanges(
            Snapshot before,
            Snapshot after,
            DeletionFilesCache deletionFilesCache,
            boolean retainVectorsForNextStep,
            List<Range> ranges)
            throws IOException {
        if (Objects.equals(before.indexManifest(), after.indexManifest())) {
            if (!retainVectorsForNextStep) {
                deletionFilesCache.clearVectors();
            }
            return true;
        }
        Map<String, Pair<BinaryRow, DeletionFile>> previous = deletionFilesCache.get(before);
        Map<String, Pair<BinaryRow, DeletionFile>> current = deletionFilesCache.get(after);
        Set<String> changedFiles = new HashSet<>(previous.keySet());
        changedFiles.addAll(current.keySet());
        changedFiles.removeIf(name -> Objects.equals(previous.get(name), current.get(name)));
        if (changedFiles.isEmpty()) {
            deletionFilesCache.advanceVectors(
                    current, Collections.emptyMap(), retainVectorsForNextStep);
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
        LinkedHashMap<DeletionFile, DeletionVector> nextVectors =
                retainVectorsForNextStep ? new LinkedHashMap<>(16, 0.75f, true) : null;
        long[] nextVectorBytes = retainVectorsForNextStep ? new long[1] : null;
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

            DeletionVector oldVector = deletionFilesCache.readPrevious(previous.get(name));
            DeletionVector newVector =
                    deletionFilesCache.readNext(current.get(name), nextVectors, nextVectorBytes);
            Range anchorRange = oldAnchor.nonNullRowIdRange();
            collectChangedPositions(anchorRange, oldVector, newVector, ranges);
            collectChangedPositions(anchorRange, newVector, oldVector, ranges);
        }
        deletionFilesCache.advanceVectors(
                current,
                nextVectors == null ? Collections.emptyMap() : nextVectors,
                retainVectorsForNextStep);
        return true;
    }

    private Map<String, Pair<BinaryRow, DeletionFile>> deletionFiles(Snapshot snapshot) {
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
            boolean[] hasRun = new boolean[1];
            long[] run = new long[2];
            vector.forEachDeletedPosition(
                    position -> {
                        checkState(
                                position >= 0 && position < range.count(),
                                "Deletion vector position %s is outside row range %s.",
                                position,
                                range);
                        if (other == null || !other.isDeleted(position)) {
                            long rowId = range.from + position;
                            if (!hasRun[0]) {
                                run[0] = rowId;
                                run[1] = rowId;
                                hasRun[0] = true;
                            } else if (rowId == run[1] + 1) {
                                run[1] = rowId;
                            } else {
                                changes.add(new Range(run[0], run[1]));
                                run[0] = rowId;
                                run[1] = rowId;
                            }
                        }
                    });
            if (hasRun[0]) {
                changes.add(new Range(run[0], run[1]));
            }
        }
    }

    final class DeletionFilesCache {

        @Nullable private String cachedIndexManifest;
        private Map<String, Pair<BinaryRow, DeletionFile>> cachedDeletionFiles =
                Collections.emptyMap();
        private final LinkedHashMap<DeletionFile, DeletionVector> cachedVectors =
                new LinkedHashMap<>(16, 0.75f, true);
        private long cachedVectorBytes;

        int cachedVectorCount() {
            return cachedVectors.size();
        }

        long cachedVectorBytes() {
            return cachedVectorBytes;
        }

        private Map<String, Pair<BinaryRow, DeletionFile>> get(Snapshot snapshot) {
            String indexManifest = snapshot.indexManifest();
            if (indexManifest == null) {
                return Collections.emptyMap();
            }
            if (indexManifest.equals(cachedIndexManifest)) {
                return cachedDeletionFiles;
            }
            Map<String, Pair<BinaryRow, DeletionFile>> files = deletionFiles(snapshot);
            cachedIndexManifest = indexManifest;
            cachedDeletionFiles = files;
            return files;
        }

        @Nullable
        private DeletionVector readPrevious(@Nullable Pair<BinaryRow, DeletionFile> file)
                throws IOException {
            if (file == null) {
                return null;
            }
            DeletionVector cached = cachedVectors.get(file.getRight());
            if (cached != null) {
                return cached;
            }
            return DataEvolutionChangePlanner.this.readDeletionVector(file);
        }

        @Nullable
        private DeletionVector readNext(
                @Nullable Pair<BinaryRow, DeletionFile> file,
                @Nullable LinkedHashMap<DeletionFile, DeletionVector> nextVectors,
                @Nullable long[] nextVectorBytes)
                throws IOException {
            if (file == null) {
                return null;
            }
            if (nextVectors == null) {
                return DataEvolutionChangePlanner.this.readDeletionVector(file);
            }
            DeletionFile key = file.getRight();
            DeletionVector cached = nextVectors.get(key);
            if (cached != null) {
                return cached;
            }
            DeletionVector loaded = DataEvolutionChangePlanner.this.readDeletionVector(file);
            if (loaded != null) {
                putBounded(nextVectors, nextVectorBytes, key, loaded);
            }
            return loaded;
        }

        private void advanceVectors(
                Map<String, Pair<BinaryRow, DeletionFile>> current,
                Map<DeletionFile, DeletionVector> nextVectors,
                boolean retainVectorsForNextStep) {
            if (!retainVectorsForNextStep) {
                clearVectors();
                return;
            }
            if (!cachedVectors.isEmpty()) {
                Set<DeletionFile> activeFiles = new HashSet<>(current.size());
                for (Pair<BinaryRow, DeletionFile> pair : current.values()) {
                    activeFiles.add(pair.getRight());
                }
                Iterator<Map.Entry<DeletionFile, DeletionVector>> iterator =
                        cachedVectors.entrySet().iterator();
                while (iterator.hasNext()) {
                    Map.Entry<DeletionFile, DeletionVector> entry = iterator.next();
                    if (!activeFiles.contains(entry.getKey())) {
                        iterator.remove();
                        cachedVectorBytes -= vectorBytes(entry.getKey());
                    }
                }
            }
            if (!nextVectors.isEmpty()) {
                long[] bytesHolder = new long[] {cachedVectorBytes};
                for (Map.Entry<DeletionFile, DeletionVector> entry : nextVectors.entrySet()) {
                    putBounded(cachedVectors, bytesHolder, entry.getKey(), entry.getValue());
                }
                cachedVectorBytes = bytesHolder[0];
            }
        }

        private void clearVectors() {
            cachedVectors.clear();
            cachedVectorBytes = 0L;
        }

        private void putBounded(
                LinkedHashMap<DeletionFile, DeletionVector> target,
                long[] targetBytes,
                DeletionFile key,
                DeletionVector vector) {
            long size = vectorBytes(key);
            if (size > maxCachedDeletionVectorBytes) {
                return;
            }
            if (target.containsKey(key)) {
                return;
            }
            while (!target.isEmpty() && targetBytes[0] + size > maxCachedDeletionVectorBytes) {
                Iterator<Map.Entry<DeletionFile, DeletionVector>> iterator =
                        target.entrySet().iterator();
                Map.Entry<DeletionFile, DeletionVector> eldest = iterator.next();
                iterator.remove();
                targetBytes[0] -= vectorBytes(eldest.getKey());
            }
            target.put(key, vector);
            targetBytes[0] += size;
        }

        private long vectorBytes(DeletionFile file) {
            return Math.max(1L, file.length());
        }
    }
}
