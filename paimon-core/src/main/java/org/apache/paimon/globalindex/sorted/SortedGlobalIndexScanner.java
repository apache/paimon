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

package org.apache.paimon.globalindex.sorted;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexRefreshPlanner;
import org.apache.paimon.globalindex.GlobalIndexCompaction;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.globalindex.DataEvolutionIndexSchema.isArrayFieldIndex;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.currentIndexEntries;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.indexesWithIncompatibleSchema;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.rowRangesToBuild;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.unindexedRowRanges;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Scanner for sorted global indexes. */
public class SortedGlobalIndexScanner implements Serializable {

    private static final long serialVersionUID = 1L;
    private final String indexType;
    private final FileStoreTable table;
    private final RowType rowType;
    private final Options options;

    private List<DataField> indexFields;
    private boolean shardBitmap;

    @Nullable private Snapshot snapshot;

    @Nullable private PartitionPredicate partitionPredicate;

    public SortedGlobalIndexScanner(Table table, String indexType) {
        this(table, indexType, ((FileStoreTable) table).coreOptions().toConfiguration());
    }

    public SortedGlobalIndexScanner(Table table, String indexType, Options options) {
        this.indexType = indexType;
        this.table = (FileStoreTable) table;
        this.rowType = this.table.rowType();
        this.options = options;
    }

    public SortedGlobalIndexScanner withIndexFields(List<String> fieldNames) {
        checkArgument(!fieldNames.isEmpty(), "At least one index column is required.");
        this.indexFields = new ArrayList<>();
        for (String name : fieldNames) {
            checkArgument(
                    rowType.containsField(name),
                    "Column '%s' does not exist in table '%s'.",
                    name,
                    table.fullName());
            indexFields.add(rowType.getField(name));
        }
        return this;
    }

    /** Spark builds Bitmap indexes in fixed row ID shards instead of sorted key ranges. */
    public SortedGlobalIndexScanner withShardedBitmap(boolean shardBitmap) {
        this.shardBitmap = shardBitmap;
        return this;
    }

    public SortedGlobalIndexScanner withPartitionPredicate(PartitionPredicate partitionPredicate) {
        this.partitionPredicate = partitionPredicate;
        return this;
    }

    public SortedGlobalIndexScanner withSnapshot(Snapshot snapshot) {
        this.snapshot = snapshot;
        return this;
    }

    public Optional<ScanResult<DataSplit>> scan() {
        SnapshotReader snapshotReader = table.newSnapshotReader();
        if (partitionPredicate != null) {
            snapshotReader = snapshotReader.withPartitionFilter(partitionPredicate);
        }
        Snapshot snapshot =
                this.snapshot != null
                        ? this.snapshot
                        : snapshotReader.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            return Optional.empty();
        }
        snapshotReader = withManifestEntryFilter(snapshotReader.withSnapshot(snapshot));
        Range dataRange = new Range(0, snapshot.nextRowId() - 1);

        return Optional.of(
                new ScanResult<>(
                        snapshot.id(),
                        RowRangeIndex.create(Collections.singletonList(dataRange)),
                        snapshotReader.read().dataSplits(),
                        Collections.emptyList()));
    }

    public Optional<ScanResult<DataSplit>> incrementalScan() {
        SnapshotReader snapshotReader = table.newSnapshotReader();
        if (partitionPredicate != null) {
            snapshotReader = snapshotReader.withPartitionFilter(partitionPredicate);
        }
        Snapshot snapshot =
                this.snapshot != null
                        ? this.snapshot
                        : snapshotReader.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            return Optional.empty();
        }
        snapshotReader = withManifestEntryFilter(snapshotReader.withSnapshot(snapshot));

        Preconditions.checkArgument(indexFields != null, "indexFields must be set before scan.");
        List<IndexManifestEntry> currentIndexes =
                currentIndexEntries(table, snapshot, indexType, indexFields, partitionPredicate);
        Set<IndexManifestEntry> deletedIndexEntries =
                indexesWithIncompatibleSchema(table, currentIndexes);
        Options mergedOptions = new Options(table.options(), options.toMap());
        if (mergedOptions.get(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION)
                == CoreOptions.GlobalIndexColumnUpdateAction.IGNORE) {
            // Scans data manifests through reusable binary views without materializing entries.
            deletedIndexEntries.addAll(
                    DataEvolutionGlobalIndexRefreshPlanner.findIndexesToRefresh(
                            table, snapshot, partitionPredicate, currentIndexes, indexFields));
        }

        List<Range> unindexed = unindexedRowRanges(snapshot, currentIndexes);
        // Existing ARRAY<ROW> indexes may cover different child fields from the current build.
        if (mergedOptions.get(CoreOptions.GLOBAL_INDEX_COMPACTION_ENABLED)
                && !currentIndexes.isEmpty()
                && !isArrayFieldIndex(indexType, indexFields.get(0).type())) {
            deletedIndexEntries.addAll(
                    indexesToCompact(snapshot, currentIndexes, unindexed, mergedOptions));
        }

        List<Range> rangesToBuild = rowRangesToBuild(unindexed, deletedIndexEntries);
        if (rangesToBuild.isEmpty()) {
            return Optional.empty();
        }
        List<DataSplit> splits = snapshotReader.withRowRanges(rangesToBuild).read().dataSplits();
        RowRangeIndex buildRanges = RowRangeIndex.create(rangesToBuild);
        // Skip empty gaps only when there are no existing index entries to replace.
        if (deletedIndexEntries.isEmpty()
                && !splits.isEmpty()
                && !hasPotentiallyLiveRows(splits, buildRanges)) {
            return Optional.empty();
        }
        return Optional.of(
                new ScanResult<>(
                        snapshot.id(), buildRanges, splits, new ArrayList<>(deletedIndexEntries)));
    }

    private List<IndexManifestEntry> indexesToCompact(
            Snapshot snapshot,
            List<IndexManifestEntry> currentIndexes,
            List<Range> unindexed,
            Options mergedOptions) {
        // The table-wide gaps can include other partitions or holes left by deleted files.
        List<ManifestEntry> dataFiles =
                unindexed.isEmpty()
                        ? Collections.emptyList()
                        : table.store()
                                .newScan()
                                .withSnapshot(snapshot)
                                .withPartitionFilter(partitionPredicate)
                                .withRowRanges(unindexed)
                                .dropStats()
                                .plan()
                                .files();
        if (shardBitmap) {
            return GlobalIndexCompaction.indexesToCompact(
                    currentIndexes,
                    dataFiles,
                    mergedOptions.get(CoreOptions.GLOBAL_INDEX_ROW_COUNT_PER_SHARD),
                    true);
        }

        SortedGlobalIndexWriter writer =
                new SortedGlobalIndexWriter(table, indexType, mergedOptions)
                        .withIndexFields(
                                indexFields.stream()
                                        .map(DataField::name)
                                        .collect(Collectors.toList()));
        return GlobalIndexCompaction.indexesToCompact(
                currentIndexes,
                dataFiles,
                writer.targetRecordsPerFile(),
                writer.keyExtractor().localSort());
    }

    private boolean hasPotentiallyLiveRows(List<DataSplit> splits, RowRangeIndex buildRanges) {
        try {
            List<Pair<DeletionFile, List<Range>>> deletionChecks = new ArrayList<>();
            RangeHelper<DataFileMeta> ranges = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
            for (DataSplit split : splits) {
                List<DeletionFile> deletionFiles = split.deletionFiles().orElse(null);
                if (deletionFiles == null || deletionFiles.stream().allMatch(Objects::isNull)) {
                    return true;
                }
                List<DataFileMeta> files = split.dataFiles();
                DeletionFile.Factory deletions = DeletionFile.factory(files, deletionFiles);
                // Partial-column files share the deletion vector of their row-ID group's anchor.
                for (List<DataFileMeta> group : ranges.mergeOverlappingRanges(files)) {
                    if (!ranges.areAllRangesSame(group)) {
                        return true;
                    }
                    DataFileMeta anchor = retrieveAnchorFile(group, Function.identity());
                    Range fileRange = anchor.nonNullRowIdRange();
                    List<Range> selected =
                            buildRanges.intersectedRanges(fileRange.from, fileRange.to);
                    if (selected.isEmpty()) {
                        continue;
                    }
                    DeletionFile deletion = deletions.create(anchor.fileName()).orElse(null);
                    if (deletion == null) {
                        return true;
                    }
                    Long cardinality = deletion.cardinality();
                    if (cardinality != null) {
                        if (cardinality == anchor.rowCount()) {
                            continue;
                        }
                        if (selected.stream().mapToLong(Range::count).sum() > cardinality) {
                            return true;
                        }
                    }
                    List<Range> positions =
                            selected.stream()
                                    .map(range -> range.addOffset(-fileRange.from))
                                    .collect(Collectors.toList());
                    deletionChecks.add(Pair.of(deletion, positions));
                }
            }

            // Read the bitmaps only if the metadata alone could not keep the build plan.
            for (Pair<DeletionFile, List<Range>> check : deletionChecks) {
                DeletionVector vector = DeletionVector.read(table.fileIO(), check.getKey());
                for (Range positions : check.getValue()) {
                    if (!vector.isRangeDeleted(positions.from, positions.to + 1)) {
                        return true;
                    }
                }
            }
            return false;
        } catch (IOException | RuntimeException e) {
            // Keep the normal build path when the deletion check cannot complete.
            return true;
        }
    }

    private SnapshotReader withManifestEntryFilter(SnapshotReader snapshotReader) {
        return snapshotReader.withManifestEntryFilter(
                entry ->
                        !isBlobFile(entry.file().fileName())
                                && !isVectorStoreFile(entry.file().fileName()));
    }
}
