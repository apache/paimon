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

package org.apache.paimon.metastore;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.SerializationAssignment;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.Triple;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;

/** Checks whether newly added data files are covered by existing global indexes. */
class GlobalIndexVisibilityChecker {

    private static final Logger LOG = LoggerFactory.getLogger(GlobalIndexVisibilityChecker.class);

    private final FileStoreTable table;
    private final Snapshot appendSnapshot;
    private final boolean dataEvolutionEnabled;
    private final Map<BinaryRow, Map<FileEntry.Identifier, Range>> anchorsByPartition;
    private final Map<BinaryRow, List<Range>> rowIdRangesByPartition;
    private final Map<BinaryRow, Set<GlobalIndexIdentifier>> globalIndexesByPartition;

    private Snapshot trackedSnapshot;
    private Map<BinaryRow, List<Range>> trackedRanges;
    private Snapshot checkedSnapshot;
    private boolean visible;

    private GlobalIndexVisibilityChecker(
            FileStoreTable table,
            Snapshot appendSnapshot,
            Map<BinaryRow, Map<FileEntry.Identifier, Range>> anchorsByPartition,
            Map<BinaryRow, List<Range>> rowIdRangesByPartition,
            Map<BinaryRow, Set<GlobalIndexIdentifier>> globalIndexesByPartition) {
        this.table = table;
        this.appendSnapshot = appendSnapshot;
        this.dataEvolutionEnabled = table.coreOptions().dataEvolutionEnabled();
        this.anchorsByPartition = anchorsByPartition;
        this.rowIdRangesByPartition = rowIdRangesByPartition;
        this.globalIndexesByPartition = globalIndexesByPartition;
    }

    static GlobalIndexVisibilityChecker create(
            FileStoreTable table, Snapshot snapshot, List<ManifestEntry> deltaFiles) {
        Map<BinaryRow, List<Range>> rowIdRangesByPartition =
                collectRowIdRangesByPartition(deltaFiles);
        Map<BinaryRow, Set<GlobalIndexIdentifier>> globalIndexesByPartition =
                rowIdRangesByPartition.isEmpty()
                        ? new HashMap<>()
                        : collectGlobalIndexesByPartition(
                                table, snapshot, rowIdRangesByPartition.keySet());
        rowIdRangesByPartition.keySet().retainAll(globalIndexesByPartition.keySet());
        Map<BinaryRow, Map<FileEntry.Identifier, Range>> anchorsByPartition = new HashMap<>();
        if (table.coreOptions().dataEvolutionEnabled() && !globalIndexesByPartition.isEmpty()) {
            for (ManifestEntry entry : deltaFiles) {
                if (globalIndexesByPartition.containsKey(entry.partition())
                        && shouldTrackGlobalIndex(entry)) {
                    anchorsByPartition
                            .computeIfAbsent(entry.partition().copy(), key -> new HashMap<>())
                            .put(entry.identifier(), entry.file().nonNullRowIdRange());
                }
            }
        }
        return new GlobalIndexVisibilityChecker(
                table,
                snapshot,
                anchorsByPartition,
                rowIdRangesByPartition,
                globalIndexesByPartition);
    }

    boolean noNeedToWait() {
        return globalIndexesByPartition.isEmpty();
    }

    boolean visibleIn(Snapshot snapshot) {
        if (!dataEvolutionEnabled) {
            return visibleIn(snapshot, rowIdRangesByPartition, false);
        }
        if (snapshot.equals(checkedSnapshot)) {
            return visible;
        }
        try {
            // Only a snapshot after the append can prove that its unindexed rows were deleted.
            boolean checkLiveRows = snapshot.id() > appendSnapshot.id();
            visible =
                    visibleIn(
                            snapshot,
                            checkLiveRows ? followRowIds(snapshot) : rowIdRangesByPartition,
                            checkLiveRows);
            checkedSnapshot = snapshot;
            return visible;
        } catch (IOException e) {
            LOG.warn(
                    "Cannot verify row ID changes in snapshot {} for {}",
                    snapshot.id(),
                    table.fullName(),
                    e);
            return false;
        } catch (RuntimeException e) {
            // Parallel manifest planning can wrap I/O failures more than once.
            if (!findThrowable(e, IOException.class).isPresent()) {
                throw e;
            }
            LOG.warn(
                    "Cannot verify unindexed rows in snapshot {} for {}",
                    snapshot.id(),
                    table.fullName(),
                    e);
            return false;
        }
    }

    private Map<BinaryRow, List<Range>> followRowIds(Snapshot latest) throws IOException {
        Long firstUnallocated = appendSnapshot.nextRowId();
        Long nextRowId = latest.nextRowId();
        if (firstUnallocated == null || nextRowId == null || nextRowId <= firstUnallocated) {
            return rowIdRangesByPartition;
        }
        if (latest.equals(trackedSnapshot)) {
            return trackedRanges;
        }

        SnapshotManager snapshots = table.snapshotManager();
        boolean resume =
                trackedSnapshot != null
                        && trackedSnapshot.id() < latest.id()
                        && checkpointAvailable(snapshots, trackedSnapshot);
        Snapshot previous = resume ? trackedSnapshot : appendSnapshot;
        Map<BinaryRow, List<Range>> ranges =
                new HashMap<>(resume ? trackedRanges : rowIdRangesByPartition);
        while (previous.id() < latest.id()) {
            long id = previous.id() + 1;
            Snapshot current;
            try {
                current = id == latest.id() ? latest : snapshots.tryGetSnapshot(id);
            } catch (FileNotFoundException e) {
                Long earliest = snapshots.earliestSnapshotId();
                if (earliest == null || earliest <= id || earliest > latest.id()) {
                    throw e;
                }
                current = earliest == latest.id() ? latest : snapshots.tryGetSnapshot(earliest);
                // With the intervening snapshots expired, only this allocation interval is
                // ambiguous. Continue inspecting later commits normally.
                Long from = previous.nextRowId();
                Long to = current.nextRowId();
                if (from != null && to != null && from < to) {
                    Range possiblyRelocated = new Range(from, to - 1);
                    for (BinaryRow partition : partitionsWithPossibleRelocation(current, ranges)) {
                        ranges.put(
                                partition,
                                addRanges(
                                        ranges.get(partition),
                                        Collections.singletonList(possiblyRelocated)));
                    }
                }
                previous = current;
                continue;
            }
            Long from = previous.nextRowId();
            Long to = current.nextRowId();
            if (from != null && to != null && from < to) {
                followAllocation(previous, current, new Range(from, to - 1), ranges);
            }
            previous = current;
        }
        trackedSnapshot = latest;
        trackedRanges = ranges;
        return ranges;
    }

    private Set<BinaryRow> partitionsWithPossibleRelocation(
            Snapshot snapshot, Map<BinaryRow, List<Range>> ranges) {
        Set<BinaryRow> ambiguous = new HashSet<>(ranges.keySet());
        Map<BinaryRow, Map<FileEntry.Identifier, Range>> anchors = new HashMap<>();
        List<Range> anchorRanges = new ArrayList<>();
        ranges.forEach(
                (partition, tracked) -> {
                    // Earlier relocations may have introduced additional ranges without original
                    // anchors.
                    if (tracked.equals(rowIdRangesByPartition.get(partition))) {
                        anchors.put(partition, new HashMap<>(anchorsByPartition.get(partition)));
                        anchorRanges.addAll(tracked);
                    }
                });
        if (anchors.isEmpty()) {
            return ambiguous;
        }
        Iterator<ManifestEntry> files =
                table.newSnapshotReader()
                        .withSnapshot(snapshot)
                        .withPartitionFilter(new ArrayList<>(anchors.keySet()))
                        .withRowRanges(Range.sortAndMergeOverlap(anchorRanges, true))
                        .readFileIterator();
        while (!anchors.isEmpty() && files.hasNext()) {
            ManifestEntry entry = files.next();
            Map<FileEntry.Identifier, Range> partitionAnchors = anchors.get(entry.partition());
            // Row-ID reassignment can reuse the physical file with a different first RowID.
            if (partitionAnchors != null
                    && entry.file().firstRowId() != null
                    && partitionAnchors.remove(entry.identifier(), entry.file().nonNullRowIdRange())
                    && partitionAnchors.isEmpty()) {
                anchors.remove(entry.partition());
                ambiguous.remove(entry.partition());
            }
        }
        return ambiguous;
    }

    private static boolean checkpointAvailable(SnapshotManager snapshots, Snapshot checkpoint)
            throws FileNotFoundException {
        try {
            // Snapshot IDs can be reused after a rollback.
            return checkpoint.equals(snapshots.tryGetSnapshot(checkpoint.id()));
        } catch (FileNotFoundException e) {
            Long earliest = snapshots.earliestSnapshotId();
            if (earliest != null && earliest > checkpoint.id()) {
                // Once expired, a checkpoint cannot distinguish expiry from rollback and expiry.
                return false;
            }
            throw e;
        }
    }

    private void followAllocation(
            Snapshot previous,
            Snapshot current,
            Range allocation,
            Map<BinaryRow, List<Range>> ranges)
            throws IOException {
        String plan = SerializationAssignment.planFile(current);
        if (plan != null) {
            SerializationAssignment assignment =
                    SerializationAssignment.readPlan(
                            table.fileIO(), table.store().pathFactory(), plan);
            ranges.replaceAll(
                    (partition, original) -> {
                        List<Range> relocated = new ArrayList<>();
                        for (Range range : original) {
                            relocated.addAll(assignment.relocatedRanges(partition, range));
                        }
                        return addRanges(original, relocated);
                    });
        } else if (current.commitKind() == Snapshot.CommitKind.COMPACT) {
            followMaterialization(previous, current, allocation, ranges);
        }
    }

    private void followMaterialization(
            Snapshot previous,
            Snapshot current,
            Range allocation,
            Map<BinaryRow, List<Range>> ranges) {
        FileStoreScan scan =
                table.store()
                        .newScan()
                        .withSnapshot(current)
                        .withKind(ScanMode.DELTA)
                        .withPartitionFilter(new ArrayList<>(globalIndexesByPartition.keySet()))
                        .dropStats();
        Map<BinaryRow, RowRangeIndex> trackedByPartition = new HashMap<>();
        Map<BinaryRow, List<Range>> removed = new HashMap<>();
        Map<BinaryRow, List<Range>> replacements = new HashMap<>();
        Iterator<ManifestEntry> entries = scan.readFileIterator();
        while (entries.hasNext()) {
            ManifestEntry entry = entries.next();
            DataFileMeta file = entry.file();
            List<Range> tracked = ranges.get(entry.partition());
            if (tracked == null
                    || file.firstRowId() == null
                    || file.rowCount() <= 0
                    || isBlobFile(file.fileName())
                    || isVectorStoreFile(file.fileName())) {
                continue;
            }
            Range fileRange = file.nonNullRowIdRange();
            if (entry.kind() == FileKind.ADD) {
                Range allocated = Range.intersection(allocation, fileRange);
                if (allocated != null) {
                    replacements
                            .computeIfAbsent(entry.partition().copy(), k -> new ArrayList<>())
                            .add(allocated);
                }
            } else {
                RowRangeIndex trackedIndex =
                        trackedByPartition.computeIfAbsent(
                                entry.partition().copy(), k -> RowRangeIndex.create(tracked));
                List<Range> overlap = trackedIndex.intersectedRanges(fileRange.from, fileRange.to);
                if (!overlap.isEmpty()) {
                    removed.computeIfAbsent(entry.partition().copy(), k -> new ArrayList<>())
                            .addAll(overlap);
                }
            }
        }

        // A materialization commit has no per-row mapping. If it removed a pending live
        // row, its replacement may be in any of that commit's new ranges in the partition.
        replacements.forEach(
                (partition, added) -> {
                    List<Range> deleted = removed.get(partition);
                    if (deleted != null
                            && hasLiveRows(
                                    previous, Collections.singletonMap(partition, deleted))) {
                        ranges.computeIfPresent(
                                partition, (key, tracked) -> addRanges(tracked, added));
                    }
                });
    }

    private static List<Range> addRanges(List<Range> ranges, List<Range> added) {
        if (added.isEmpty()) {
            return ranges;
        }
        List<Range> combined = new ArrayList<>(ranges);
        combined.addAll(added);
        return Range.sortAndMergeOverlap(combined, true);
    }

    private boolean visibleIn(
            Snapshot snapshot, Map<BinaryRow, List<Range>> rangesToCheck, boolean checkLiveRows) {
        Map<BinaryRow, Map<GlobalIndexIdentifier, List<Range>>> indexedRangesByPartition =
                new HashMap<>();
        for (Map.Entry<IndexManifestEntry, GlobalIndexIdentifier> index :
                scanGlobalIndexes(table, snapshot, globalIndexesByPartition.keySet()).entrySet()) {
            IndexManifestEntry entry = index.getKey();
            Set<GlobalIndexIdentifier> identifiers =
                    globalIndexesByPartition.get(entry.partition());

            GlobalIndexIdentifier identifier = index.getValue();
            Map<GlobalIndexIdentifier, List<Range>> indexed =
                    indexedRangesByPartition.computeIfAbsent(
                            entry.partition().copy(), k -> new HashMap<>());
            Range range = entry.indexFile().globalIndexMeta().rowRange();
            if (identifier.centroidScalar) {
                for (GlobalIndexIdentifier required : identifiers) {
                    if (identifier.coversCentroidFields(required)) {
                        indexed.computeIfAbsent(required, k -> new ArrayList<>()).add(range);
                    }
                }
            } else if (identifiers.contains(identifier)) {
                indexed.computeIfAbsent(identifier, k -> new ArrayList<>()).add(range);
            }
        }

        Map<BinaryRow, List<Range>> uncoveredByPartition = new HashMap<>();
        for (Map.Entry<BinaryRow, Set<GlobalIndexIdentifier>> partitionIndexes :
                globalIndexesByPartition.entrySet()) {
            BinaryRow partition = partitionIndexes.getKey();
            List<Range> rowIdRanges = rangesToCheck.get(partition);
            Map<GlobalIndexIdentifier, List<Range>> indexedRanges =
                    indexedRangesByPartition.get(partition);
            for (GlobalIndexIdentifier identifier : partitionIndexes.getValue()) {
                List<Range> ranges =
                        Range.sortAndMergeOverlap(
                                indexedRanges == null ? null : indexedRanges.get(identifier), true);
                for (Range rowIdRange : rowIdRanges) {
                    List<Range> missing = rowIdRange.exclude(ranges);
                    if (missing.isEmpty()) {
                        continue;
                    }
                    if (!checkLiveRows) {
                        return false;
                    }
                    uncoveredByPartition
                            .computeIfAbsent(partition, ignored -> new ArrayList<>())
                            .addAll(missing);
                }
            }
        }

        return uncoveredByPartition.isEmpty() || !hasLiveRows(snapshot, uncoveredByPartition);
    }

    private boolean hasLiveRows(Snapshot snapshot, Map<BinaryRow, List<Range>> uncovered) {
        Map<BinaryRow, RowRangeIndex> rangeIndexes = new HashMap<>();
        List<Range> allRanges = new ArrayList<>();
        uncovered.forEach(
                (partition, missing) -> {
                    List<Range> merged = Range.sortAndMergeOverlap(missing, true);
                    rangeIndexes.put(partition, RowRangeIndex.create(merged));
                    allRanges.addAll(merged);
                });
        List<DataSplit> splits =
                table.newSnapshotReader()
                        .withSnapshot(snapshot)
                        .withPartitionFilter(new ArrayList<>(uncovered.keySet()))
                        .withRowRanges(Range.sortAndMergeOverlap(allRanges, true))
                        .read()
                        .dataSplits();
        InnerTableRead read = null;
        for (DataSplit split : splits) {
            RowRangeIndex rangeIndex = rangeIndexes.get(split.partition());
            if (rangeIndex == null) {
                continue;
            }
            boolean hasDeletionFiles =
                    split.deletionFiles().isPresent()
                            && split.deletionFiles().get().stream().anyMatch(Objects::nonNull);
            List<Range> selected = new ArrayList<>();
            for (DataFileMeta file : split.dataFiles()) {
                if (file.firstRowId() != null) {
                    Range range = file.nonNullRowIdRange();
                    if (hasDeletionFiles) {
                        selected.addAll(rangeIndex.intersectedRanges(range.from, range.to));
                    } else if (rangeIndex.intersects(range.from, range.to)) {
                        return true;
                    }
                }
            }
            if (selected.isEmpty()) {
                continue;
            }
            if (read == null) {
                read = strictRowIdRead();
            }
            try (RecordReader<InternalRow> reader =
                    read.createReader(
                            new IndexedSplit(split, Range.sortAndMergeOverlap(selected), null))) {
                RecordReader.RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    try {
                        if (batch.next() != null) {
                            return true;
                        }
                    } finally {
                        batch.releaseBatch();
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return false;
    }

    private InnerTableRead strictRowIdRead() {
        CoreOptions coreOptions = table.coreOptions();
        if (!coreOptions.scanIgnoreCorruptFile() && !coreOptions.scanIgnoreLostFile()) {
            return table.newRead().withReadType(RowType.of(SpecialFields.ROW_ID));
        }
        // A query may skip damaged files. Their rows are still unknown to the visibility check.
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_IGNORE_CORRUPT_FILE.key(), "false");
        options.put(CoreOptions.SCAN_IGNORE_LOST_FILE.key(), "false");
        return table.copy(options).newRead().withReadType(RowType.of(SpecialFields.ROW_ID));
    }

    private static Map<BinaryRow, List<Range>> collectRowIdRangesByPartition(
            List<ManifestEntry> deltaFiles) {
        Map<BinaryRow, List<Range>> rangesByPartition = new HashMap<>();
        for (ManifestEntry entry : deltaFiles) {
            if (shouldTrackGlobalIndex(entry)) {
                rangesByPartition
                        .computeIfAbsent(entry.partition().copy(), k -> new ArrayList<>())
                        .add(entry.file().nonNullRowIdRange());
            }
        }
        for (Map.Entry<BinaryRow, List<Range>> entry : rangesByPartition.entrySet()) {
            entry.setValue(Range.sortAndMergeOverlap(entry.getValue(), true));
        }
        return rangesByPartition;
    }

    private static boolean shouldTrackGlobalIndex(ManifestEntry entry) {
        if (!FileKind.ADD.equals(entry.kind())) {
            return false;
        }

        DataFileMeta file = entry.file();
        if (file.firstRowId() == null || file.rowCount() <= 0) {
            return false;
        }

        Optional<FileSource> fileSource = file.fileSource();
        if (!fileSource.isPresent() || !FileSource.APPEND.equals(fileSource.get())) {
            return false;
        }

        return !isBlobFile(file.fileName());
    }

    private static Map<BinaryRow, Set<GlobalIndexIdentifier>> collectGlobalIndexesByPartition(
            FileStoreTable table, Snapshot snapshot, Set<BinaryRow> partitionsToTrack) {
        Map<BinaryRow, Set<GlobalIndexIdentifier>> indexesByPartition = new HashMap<>();
        scanGlobalIndexes(table, snapshot, partitionsToTrack)
                .forEach(
                        (entry, identifier) ->
                                indexesByPartition
                                        .computeIfAbsent(
                                                entry.partition().copy(), k -> new HashSet<>())
                                        .add(identifier));
        return indexesByPartition;
    }

    private static Map<IndexManifestEntry, GlobalIndexIdentifier> scanGlobalIndexes(
            FileStoreTable table, Snapshot snapshot, Set<BinaryRow> partitions) {
        List<IndexManifestEntry> entries =
                table.store()
                        .newIndexFileHandler()
                        .scan(
                                snapshot,
                                entry -> {
                                    IndexFileMeta file = entry.indexFile();
                                    GlobalIndexMeta meta = file.globalIndexMeta();
                                    return partitions.contains(entry.partition())
                                            && meta != null
                                            && (!CentroidIndexMeta.hasScalarFields(meta)
                                                    || CentroidIndexMeta.isRoutingModel(file)
                                                    || CentroidIndexMeta.fullTextFieldId(file)
                                                            .isPresent());
                                });
        Map<Triple<Pair<BinaryRow, Integer>, Pair<String, Integer>, Range>, Set<Integer>>
                fullTextFields = new HashMap<>();
        List<IndexManifestEntry> indexes = new ArrayList<>();
        for (IndexManifestEntry entry : entries) {
            OptionalInt field = CentroidIndexMeta.fullTextFieldId(entry.indexFile());
            if (field.isPresent()) {
                fullTextFields
                        .computeIfAbsent(centroidGroup(entry), ignored -> new HashSet<>())
                        .add(field.getAsInt());
            } else {
                indexes.add(entry);
            }
        }
        Map<IndexManifestEntry, GlobalIndexIdentifier> identifiers = new HashMap<>();
        for (IndexManifestEntry entry : indexes) {
            IndexFileMeta file = entry.indexFile();
            GlobalIndexMeta meta = file.globalIndexMeta();
            boolean centroidScalar = CentroidIndexMeta.hasScalarFields(meta);
            Set<Integer> fields =
                    centroidScalar && !fullTextFields.isEmpty()
                            ? fullTextFields.getOrDefault(
                                    centroidGroup(entry), Collections.emptySet())
                            : Collections.emptySet();
            identifiers.put(
                    entry,
                    new GlobalIndexIdentifier(
                            file.indexType(),
                            meta.indexFieldId(),
                            meta.extraFieldIds(),
                            centroidScalar,
                            fields));
        }
        return identifiers;
    }

    private static Triple<Pair<BinaryRow, Integer>, Pair<String, Integer>, Range> centroidGroup(
            IndexManifestEntry entry) {
        IndexFileMeta file = entry.indexFile();
        GlobalIndexMeta meta = file.globalIndexMeta();
        return Triple.of(
                Pair.of(entry.partition(), entry.bucket()),
                Pair.of(file.indexType(), meta.indexFieldId()),
                meta.rowRange());
    }

    private static class GlobalIndexIdentifier {

        private final String indexType;
        private final int indexFieldId;
        private final int[] extraFieldIds;
        private final boolean centroidScalar;
        private final Set<Integer> fullTextFields;

        private GlobalIndexIdentifier(
                String indexType,
                int indexFieldId,
                int[] extraFieldIds,
                boolean centroidScalar,
                Set<Integer> fullTextFields) {
            this.indexType = indexType;
            this.indexFieldId = indexFieldId;
            this.extraFieldIds =
                    extraFieldIds == null
                            ? null
                            : Arrays.copyOf(extraFieldIds, extraFieldIds.length);
            this.centroidScalar = centroidScalar;
            this.fullTextFields = fullTextFields;
        }

        private boolean coversCentroidFields(GlobalIndexIdentifier required) {
            return required.centroidScalar
                    && indexFieldId == required.indexFieldId
                    && indexType.equals(required.indexType)
                    && Arrays.stream(required.extraFieldIds)
                            .allMatch(
                                    field ->
                                            fullTextFields.contains(field)
                                                            == required.fullTextFields.contains(
                                                                    field)
                                                    && Arrays.stream(extraFieldIds)
                                                            .anyMatch(id -> id == field));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof GlobalIndexIdentifier)) {
                return false;
            }

            GlobalIndexIdentifier that = (GlobalIndexIdentifier) o;
            return indexFieldId == that.indexFieldId
                    && centroidScalar == that.centroidScalar
                    && Objects.equals(indexType, that.indexType)
                    && Arrays.equals(extraFieldIds, that.extraFieldIds)
                    && fullTextFields.equals(that.fullTextFields);
        }

        @Override
        public int hashCode() {
            int result = Objects.hash(indexType, indexFieldId, centroidScalar, fullTextFields);
            result = 31 * result + Arrays.hashCode(extraFieldIds);
            return result;
        }
    }
}
