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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.utils.ExceptionUtils.findThrowable;

/** Checks whether newly added data files are covered by existing global indexes. */
class GlobalIndexVisibilityChecker {

    private static final Logger LOG = LoggerFactory.getLogger(GlobalIndexVisibilityChecker.class);

    private final FileStoreTable table;
    private final long appendSnapshotId;
    private final boolean dataEvolutionEnabled;
    private final Map<BinaryRow, List<Range>> rowIdRangesByPartition;
    private final Map<BinaryRow, Set<GlobalIndexIdentifier>> globalIndexesByPartition;

    private Snapshot checkedSnapshot;
    private boolean visible;

    private GlobalIndexVisibilityChecker(
            FileStoreTable table,
            long appendSnapshotId,
            Map<BinaryRow, List<Range>> rowIdRangesByPartition,
            Map<BinaryRow, Set<GlobalIndexIdentifier>> globalIndexesByPartition) {
        this.table = table;
        this.appendSnapshotId = appendSnapshotId;
        this.dataEvolutionEnabled = table.coreOptions().dataEvolutionEnabled();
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
        return new GlobalIndexVisibilityChecker(
                table, snapshot.id(), rowIdRangesByPartition, globalIndexesByPartition);
    }

    boolean noNeedToWait() {
        return globalIndexesByPartition.isEmpty();
    }

    boolean visibleIn(Snapshot snapshot) {
        if (!dataEvolutionEnabled) {
            return visibleIn(snapshot, false);
        }
        if (snapshot.equals(checkedSnapshot)) {
            return visible;
        }
        try {
            // Only a snapshot after the append can prove that its unindexed rows were deleted.
            visible = visibleIn(snapshot, snapshot.id() > appendSnapshotId);
            checkedSnapshot = snapshot;
            return visible;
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

    private boolean visibleIn(Snapshot snapshot, boolean checkLiveRows) {
        Map<BinaryRow, Map<GlobalIndexIdentifier, List<Range>>> indexedRangesByPartition =
                new HashMap<>();
        for (IndexManifestEntry entry : scanGlobalIndexes(table, snapshot)) {
            GlobalIndexMeta globalIndex = entry.indexFile().globalIndexMeta();
            if (globalIndex == null) {
                continue;
            }

            Set<GlobalIndexIdentifier> identifiers =
                    globalIndexesByPartition.get(entry.partition());
            if (identifiers == null) {
                continue;
            }

            GlobalIndexIdentifier identifier = identifierOf(entry);
            Map<GlobalIndexIdentifier, List<Range>> indexed =
                    indexedRangesByPartition.computeIfAbsent(
                            entry.partition().copy(), k -> new HashMap<>());
            Range range = globalIndex.rowRange();
            if (identifier.centroidBitmap) {
                for (GlobalIndexIdentifier required : identifiers) {
                    if (identifier.coversCentroidBitmap(required)) {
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
            List<Range> rowIdRanges = rowIdRangesByPartition.get(partition);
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
        for (IndexManifestEntry entry : scanGlobalIndexes(table, snapshot)) {
            GlobalIndexMeta globalIndex = entry.indexFile().globalIndexMeta();
            if (globalIndex != null && partitionsToTrack.contains(entry.partition())) {
                indexesByPartition
                        .computeIfAbsent(entry.partition().copy(), k -> new HashSet<>())
                        .add(identifierOf(entry));
            }
        }
        return indexesByPartition;
    }

    private static List<IndexManifestEntry> scanGlobalIndexes(
            FileStoreTable table, Snapshot snapshot) {
        return table.store()
                .newIndexFileHandler()
                .scan(
                        snapshot,
                        entry -> {
                            GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
                            return meta != null
                                    && (!CentroidIndexMeta.hasBitmapFields(meta)
                                            || CentroidIndexMeta.isRoutingModel(meta.indexMeta()));
                        });
    }

    private static GlobalIndexIdentifier identifierOf(IndexManifestEntry entry) {
        GlobalIndexMeta globalIndex = entry.indexFile().globalIndexMeta();
        return new GlobalIndexIdentifier(
                entry.indexFile().indexType(),
                globalIndex.indexFieldId(),
                globalIndex.extraFieldIds(),
                CentroidIndexMeta.hasBitmapFields(globalIndex));
    }

    private static class GlobalIndexIdentifier {

        private final String indexType;
        private final int indexFieldId;
        private final int[] extraFieldIds;
        private final boolean centroidBitmap;

        private GlobalIndexIdentifier(
                String indexType, int indexFieldId, int[] extraFieldIds, boolean centroidBitmap) {
            this.indexType = indexType;
            this.indexFieldId = indexFieldId;
            this.extraFieldIds =
                    extraFieldIds == null
                            ? null
                            : Arrays.copyOf(extraFieldIds, extraFieldIds.length);
            this.centroidBitmap = centroidBitmap;
        }

        private boolean coversCentroidBitmap(GlobalIndexIdentifier required) {
            return required.centroidBitmap
                    && indexFieldId == required.indexFieldId
                    && indexType.equals(required.indexType)
                    && Arrays.stream(required.extraFieldIds)
                            .allMatch(
                                    field ->
                                            Arrays.stream(extraFieldIds)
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
                    && centroidBitmap == that.centroidBitmap
                    && Objects.equals(indexType, that.indexType)
                    && Arrays.equals(extraFieldIds, that.extraFieldIds);
        }

        @Override
        public int hashCode() {
            int result = Objects.hash(indexType, indexFieldId, centroidBitmap);
            result = 31 * result + Arrays.hashCode(extraFieldIds);
            return result;
        }
    }
}
