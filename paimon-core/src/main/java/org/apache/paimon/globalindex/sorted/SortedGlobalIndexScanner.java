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
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexRefreshPlanner;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.currentIndexEntries;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.indexesWithIncompatibleSchema;
import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.rowRangesToBuild;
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
        if (detectDataFileChange()) {
            // Scans data manifests through reusable binary views without materializing entries.
            deletedIndexEntries.addAll(
                    DataEvolutionGlobalIndexRefreshPlanner.findIndexesToRefresh(
                            table, snapshot, partitionPredicate, currentIndexes, indexFields));
        }

        List<Range> rangesToBuild = rowRangesToBuild(snapshot, currentIndexes, deletedIndexEntries);
        if (rangesToBuild.isEmpty()) {
            return Optional.empty();
        }
        List<DataSplit> splits = snapshotReader.withRowRanges(rangesToBuild).read().dataSplits();
        // Skip empty gaps only when there are no existing index entries to replace.
        if (deletedIndexEntries.isEmpty()
                && !splits.isEmpty()
                && splits.stream().noneMatch(SortedGlobalIndexScanner::hasPotentiallyLiveRows)) {
            return Optional.empty();
        }
        return Optional.of(
                new ScanResult<>(
                        snapshot.id(),
                        RowRangeIndex.create(rangesToBuild),
                        splits,
                        new ArrayList<>(deletedIndexEntries)));
    }

    private static boolean hasPotentiallyLiveRows(DataSplit split) {
        List<DeletionFile> deletionFiles = split.deletionFiles().orElse(null);
        if (deletionFiles == null) {
            return true;
        }

        List<DataFileMeta> files = split.dataFiles();
        Set<String> fullyDeletedFiles = new HashSet<>();
        for (int i = 0; i < files.size(); i++) {
            DataFileMeta file = files.get(i);
            DeletionFile deletion = deletionFiles.get(i);
            if (deletion != null && Long.valueOf(file.rowCount()).equals(deletion.cardinality())) {
                fullyDeletedFiles.add(file.fileName());
            }
        }
        if (fullyDeletedFiles.isEmpty()) {
            return true;
        }

        // Partial-column files share the deletion vector of their row-ID group's anchor.
        RangeHelper<DataFileMeta> ranges = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        for (List<DataFileMeta> group : ranges.mergeOverlappingRanges(files)) {
            DataFileMeta anchor = retrieveAnchorFile(group, Function.identity());
            if (!fullyDeletedFiles.contains(anchor.fileName()) || !ranges.areAllRangesSame(group)) {
                return true;
            }
        }
        return false;
    }

    private boolean detectDataFileChange() {
        Options mergedOptions = new Options(table.options(), options.toMap());
        return mergedOptions.get(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION)
                == CoreOptions.GlobalIndexColumnUpdateAction.IGNORE;
    }

    private SnapshotReader withManifestEntryFilter(SnapshotReader snapshotReader) {
        return snapshotReader.withManifestEntryFilter(
                entry ->
                        !isBlobFile(entry.file().fileName())
                                && !isVectorStoreFile(entry.file().fileName()));
    }
}
