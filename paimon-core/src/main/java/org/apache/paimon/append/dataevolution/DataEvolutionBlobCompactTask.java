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

package org.apache.paimon.append.dataevolution;

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fileindex.FileIndexOptions;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.blob.BlobFileFormat;
import org.apache.paimon.format.blob.VideoFileFormat;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.FileWriter;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.io.RowDataFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.statistics.NoneSimpleColStatsCollector;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.LongCounter;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.paimon.types.BlobType.fieldNamesInBlobFile;
import static org.apache.paimon.utils.DataEvolutionUtils.checkContiguousRowRange;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Compacts dedicated blob files of a data evolution table. */
public class DataEvolutionBlobCompactTask extends DataEvolutionCompactTask {

    private final List<AnchorDeletionFile> deletionFiles;

    public DataEvolutionBlobCompactTask(BinaryRow partition, List<DataFileMeta> files) {
        this(partition, files, Collections.emptyList());
    }

    public DataEvolutionBlobCompactTask(
            BinaryRow partition, List<DataFileMeta> files, List<AnchorDeletionFile> deletionFiles) {
        super(partition, files);
        checkArgument(deletionFiles != null, "Deletion files cannot be null.");
        List<AnchorDeletionFile> sortedDeletionFiles = new ArrayList<>(deletionFiles);
        sortedDeletionFiles.sort(Comparator.comparingLong(file -> file.rowIdRange().from));
        for (int i = 1; i < sortedDeletionFiles.size(); i++) {
            Range previous = sortedDeletionFiles.get(i - 1).rowIdRange();
            Range current = sortedDeletionFiles.get(i).rowIdRange();
            checkArgument(
                    previous.to < current.from,
                    "Anchor deletion file ranges must not overlap: %s and %s.",
                    previous,
                    current);
        }
        this.deletionFiles = Collections.unmodifiableList(sortedDeletionFiles);
    }

    public List<AnchorDeletionFile> deletionFiles() {
        return deletionFiles;
    }

    @Override
    public TaskType type() {
        return TaskType.BLOB;
    }

    @Override
    public CommitMessage doCompact(FileStoreTable table, String commitUser) throws Exception {
        CoreOptions options = table.coreOptions();
        List<DataFileMeta> sortedCompactBefore = sortedByFirstRowId(compactBefore);
        DataField blobField = blobField(table, options, sortedCompactBefore);
        checkContiguousRowRange(sortedCompactBefore);
        checkArgument(
                sortedCompactBefore.size() > 1 || !deletionFiles.isEmpty(),
                "Blob compaction task %s should contain at least two files or deletion vectors to compact.",
                this);

        RowType blobWriteType = new RowType(Collections.singletonList(blobField));

        FileStoreTable readTable = table.copy(BLOB_COMPACT_READ_OPTIONS);
        AppendOnlyFileStore store = (AppendOnlyFileStore) readTable.store();
        DataFilePathFactory pathFactory =
                store.pathFactory().createDataFilePathFactory(partition, 0);

        DeletionVectorCursor deletionVectorCursor =
                deletionFiles.isEmpty()
                        ? null
                        : new DeletionVectorCursor(table.fileIO(), deletionFiles);
        List<List<DataFileMeta>> groupsToCompact =
                refineCompactionGroups(options, sortedCompactBefore, deletionVectorCursor);
        if (groupsToCompact.isEmpty()) {
            return commitMessage(Collections.emptyList(), Collections.emptyList());
        }

        List<DataFileMeta> actualCompactBefore = new ArrayList<>();
        List<DataFileMeta> actualCompactAfter = new ArrayList<>();
        try {
            for (List<DataFileMeta> subGroup : groupsToCompact) {
                DataFileMeta compactedFile =
                        compactSingleGroup(
                                table,
                                options,
                                store,
                                pathFactory,
                                blobWriteType,
                                blobField.name(),
                                subGroup,
                                deletionVectorCursor);
                actualCompactBefore.addAll(subGroup);
                actualCompactAfter.add(compactedFile);
            }
        } catch (Exception e) {
            for (DataFileMeta writtenFile : actualCompactAfter) {
                table.fileIO().deleteQuietly(pathFactory.toPath(writtenFile));
            }
            throw e;
        }

        compactAfter.addAll(actualCompactAfter);
        return commitMessage(actualCompactBefore, actualCompactAfter);
    }

    private DataFileMeta compactSingleGroup(
            FileStoreTable table,
            CoreOptions options,
            AppendOnlyFileStore store,
            DataFilePathFactory pathFactory,
            RowType blobWriteType,
            String blobFieldName,
            List<DataFileMeta> subGroup,
            @Nullable DeletionVectorCursor deletionVectorCursor)
            throws Exception {
        Range subGroupRange = checkContiguousRowRange(subGroup);
        DataSplit dataSplit =
                DataSplit.builder()
                        .withPartition(partition)
                        .withBucket(0)
                        .withDataFiles(subGroup)
                        .withBucketPath(pathFactory.parent().toString())
                        .rawConvertible(false)
                        .build();
        FileWriter<InternalRow, DataFileMeta> writer =
                createBlobFileWriter(table, options, blobWriteType, blobFieldName, pathFactory);

        GenericRow nullRow = new GenericRow(1);
        long currentRowId = subGroupRange.from;
        long deletedRowCount = 0L;
        try (RecordReaderIterator<InternalRow> iterator =
                new RecordReaderIterator<>(
                        store.newDataEvolutionRead()
                                .withKeepBlobPlaceholders()
                                .withReadType(blobWriteType)
                                .createReader(dataSplit))) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                long rowId = currentRowId++;
                if (deletionVectorCursor != null && deletionVectorCursor.isDeleted(rowId)) {
                    deletedRowCount++;
                    writer.write(nullRow);
                } else {
                    writer.write(row);
                }
            }
            checkState(
                    currentRowId == subGroupRange.to + 1,
                    "Expected %s rows for blob compaction range %s, but read %s.",
                    subGroupRange.count(),
                    subGroupRange,
                    currentRowId - subGroupRange.from);
            writer.close();
        } catch (Exception e) {
            writer.abort();
            throw e;
        }

        DataFileMeta compactedFile =
                writer.result()
                        .assignFirstRowId(subGroupRange.from)
                        .assignSequenceNumber(minSequenceId(subGroup), maxSequenceId(subGroup))
                        .assignDeleteRowCount(deletedRowCount);
        checkSameRowRange("Blob compact files", subGroup, Collections.singletonList(compactedFile));
        return compactedFile;
    }

    /**
     * When planning uses anchor-level DV metadata without reading physical DV bitmaps on the
     * coordinator, a skewed delete inside one normal file may over-pack healthy blob files with
     * qualifying deleted blob files into one task. Re-evaluate each disjoint file here on the
     * worker against its exact DV count using the same target-size grouping rules so healthy files
     * are left untouched without write amplification or oversized outputs.
     */
    private static List<List<DataFileMeta>> refineCompactionGroups(
            CoreOptions options,
            List<DataFileMeta> sortedCompactBefore,
            @Nullable DeletionVectorCursor deletionVectorCursor)
            throws IOException {
        if (deletionVectorCursor == null
                || !options.deletionVectorsEnabled()
                || !options.blobCompactionRemoveDeletedPayloads()
                || hasOverlappingRanges(sortedCompactBefore)) {
            return Collections.singletonList(sortedCompactBefore);
        }

        long blobTargetFileSize = options.blobTargetFileSize();
        double threshold = options.blobCompactionDeleteRatioThreshold();
        List<List<DataFileMeta>> singleFileGroups = new ArrayList<>(sortedCompactBefore.size());
        Map<DataFileMeta, DataEvolutionCompactCoordinator.BlobReclaimInfo> exactReclaimInfo =
                new HashMap<>(sortedCompactBefore.size());
        for (DataFileMeta file : sortedCompactBefore) {
            long currentDeleted = deletionVectorCursor.countDeleted(file.nonNullRowIdRange());
            exactReclaimInfo.put(
                    file,
                    DataEvolutionCompactCoordinator.blobReclaimInfoForCount(
                            file, currentDeleted, blobTargetFileSize, threshold));
            singleFileGroups.add(Collections.singletonList(file));
        }

        List<List<DataFileMeta>> refined = new ArrayList<>();
        DataEvolutionCompactCoordinator.addFileGroupsToCompact(
                refined, singleFileGroups, exactReclaimInfo, blobTargetFileSize);
        return refined;
    }

    private static boolean hasOverlappingRanges(List<DataFileMeta> sortedFiles) {
        for (int i = 1; i < sortedFiles.size(); i++) {
            Range previous = sortedFiles.get(i - 1).nonNullRowIdRange();
            Range current = sortedFiles.get(i).nonNullRowIdRange();
            if (current.from <= previous.to) {
                return true;
            }
        }
        return false;
    }

    private FileWriter<InternalRow, DataFileMeta> createBlobFileWriter(
            FileStoreTable table,
            CoreOptions options,
            RowType blobWriteType,
            String blobFieldName,
            DataFilePathFactory pathFactory) {
        boolean video = options.videoFrameFields().contains(blobFieldName);
        FileFormat blobFileFormat =
                video
                        ? new VideoFileFormat(options.blobCopyBufferSize())
                        : new BlobFileFormat(false, options.blobCopyBufferSize());
        return new RowDataFileWriter(
                table.fileIO(),
                RollingFileWriter.createFileWriterContext(
                        blobFileFormat,
                        blobWriteType,
                        new SimpleColStatsCollector.Factory[] {NoneSimpleColStatsCollector::new},
                        "none"),
                video ? pathFactory.newVideoPath() : pathFactory.newBlobPath(),
                blobWriteType,
                table.schema().id(),
                () -> new LongCounter(0),
                new FileIndexOptions(),
                FileSource.COMPACT,
                false,
                options.statsDenseStore(),
                pathFactory.isExternalPath(),
                Collections.singletonList(blobFieldName),
                null,
                null);
    }

    private DataField blobField(
            FileStoreTable table, CoreOptions options, List<DataFileMeta> files) {
        Integer blobFieldId = null;
        Map<Long, RowType> schemaCache = new HashMap<>();
        for (DataFileMeta file : files) {
            checkArgument(
                    file.writeCols() != null && file.writeCols().size() == 1,
                    "Blob file %s should contain exactly one write column.",
                    file);
            RowType fileRowType =
                    schemaCache.computeIfAbsent(
                            file.schemaId(),
                            schemaId -> table.schemaManager().schema(schemaId).logicalRowType());
            int currentFieldId = fileRowType.getField(file.writeCols().get(0)).id();
            if (blobFieldId == null) {
                blobFieldId = currentFieldId;
            } else {
                checkArgument(
                        blobFieldId == currentFieldId,
                        "Blob compact before files %s should contain the same field.",
                        files);
            }
        }

        checkArgument(blobFieldId != null, "Blob compaction task should not be empty.");
        checkArgument(
                table.rowType().containsField(blobFieldId),
                "Cannot find blob field id %s in latest schema for compaction task %s.",
                blobFieldId,
                this);
        DataField field = table.rowType().getField(blobFieldId);
        Set<String> blobFieldNames =
                fieldNamesInBlobFile(table.rowType(), options.blobInlineField());
        checkArgument(
                blobFieldNames.contains(field.name()),
                "Field %s in latest schema is not a blob file field.",
                field.name());
        return field;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), deletionFiles);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!super.equals(o)) {
            return false;
        }
        DataEvolutionBlobCompactTask that = (DataEvolutionBlobCompactTask) o;
        return Objects.equals(deletionFiles, that.deletionFiles);
    }

    @Override
    public String toString() {
        return String.format(
                "%s {partition = %s, compactBefore = %s, compactAfter = %s, deletionFiles = %s}",
                getClass().getSimpleName(), partition, compactBefore, compactAfter, deletionFiles);
    }

    /** Deletion vector anchored on a normal data file row-ID range. */
    public static final class AnchorDeletionFile {

        private final Range rowIdRange;
        private final DeletionFile deletionFile;

        public AnchorDeletionFile(Range rowIdRange, DeletionFile deletionFile) {
            this.rowIdRange = checkNotNull(rowIdRange, "rowIdRange");
            this.deletionFile = checkNotNull(deletionFile, "deletionFile");
        }

        public Range rowIdRange() {
            return rowIdRange;
        }

        public DeletionFile deletionFile() {
            return deletionFile;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            AnchorDeletionFile that = (AnchorDeletionFile) o;
            return Objects.equals(rowIdRange, that.rowIdRange)
                    && Objects.equals(deletionFile, that.deletionFile);
        }

        @Override
        public int hashCode() {
            return Objects.hash(rowIdRange, deletionFile);
        }

        @Override
        public String toString() {
            return "AnchorDeletionFile{rowIdRange="
                    + rowIdRange
                    + ", deletionFile="
                    + deletionFile
                    + '}';
        }
    }

    /** Lazily reads non-overlapping anchor deletion vectors in ascending row-ID order. */
    private static final class DeletionVectorCursor {

        private final FileIO fileIO;
        private final List<AnchorDeletionFile> deletionFiles;
        private final DeletionVector[] cachedDeletionVectors;

        private int anchorIndex;
        @Nullable private Range currentRange;
        @Nullable private DeletionVector currentDeletionVector;

        private DeletionVectorCursor(FileIO fileIO, List<AnchorDeletionFile> deletionFiles) {
            this.fileIO = fileIO;
            this.deletionFiles = deletionFiles;
            this.cachedDeletionVectors = new DeletionVector[deletionFiles.size()];
        }

        private long countDeleted(Range targetRange) throws IOException {
            long totalDeleted = 0L;
            for (int i = 0; i < deletionFiles.size(); i++) {
                AnchorDeletionFile anchor = deletionFiles.get(i);
                Range anchorRange = anchor.rowIdRange();
                if (anchorRange.to < targetRange.from) {
                    continue;
                }
                if (anchorRange.from > targetRange.to) {
                    break;
                }
                Range intersection = Range.intersection(targetRange, anchorRange);
                if (intersection == null) {
                    continue;
                }
                if (intersection.equals(anchorRange)
                        && anchor.deletionFile().cardinality() != null) {
                    totalDeleted += anchor.deletionFile().cardinality();
                } else {
                    DeletionVector dv = loadDeletionVector(i);
                    if (intersection.equals(anchorRange)) {
                        totalDeleted += dv.getCardinality();
                    } else {
                        long startOffset = intersection.from - anchorRange.from;
                        long endExclusive = intersection.to - anchorRange.from + 1L;
                        totalDeleted += dv.rangeCardinality(startOffset, endExclusive);
                    }
                }
            }
            return totalDeleted;
        }

        private DeletionVector loadDeletionVector(int index) throws IOException {
            DeletionVector cached = cachedDeletionVectors[index];
            if (cached == null) {
                cached = DeletionVector.read(fileIO, deletionFiles.get(index).deletionFile());
                cachedDeletionVectors[index] = cached;
            }
            return cached;
        }

        private boolean isDeleted(long rowId) throws IOException {
            while (anchorIndex < deletionFiles.size()
                    && deletionFiles.get(anchorIndex).rowIdRange().to < rowId) {
                anchorIndex++;
                currentRange = null;
                currentDeletionVector = null;
            }
            if (anchorIndex >= deletionFiles.size()) {
                return false;
            }
            AnchorDeletionFile anchor = deletionFiles.get(anchorIndex);
            Range range = anchor.rowIdRange();
            if (rowId < range.from) {
                return false;
            }
            if (currentDeletionVector == null) {
                currentRange = range;
                currentDeletionVector = loadDeletionVector(anchorIndex);
            }
            return currentDeletionVector.isDeleted(rowId - currentRange.from);
        }
    }
}
