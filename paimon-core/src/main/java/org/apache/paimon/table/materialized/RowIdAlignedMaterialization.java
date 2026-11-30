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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.variant.GenericVariantBuilder;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.AppendDeleteFileMaintainer;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.operation.AppendFileStoreWrite;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.Projection;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RecordWriter;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.table.BucketMode.UNAWARE_BUCKET;
import static org.apache.paimon.table.SpecialFields.rowTypeWithRowId;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Plans and writes complete target file ranges in the source row-ID space. */
final class RowIdAlignedMaterialization {

    private final ReadBuilder reader;
    private final RowType inputType;
    private final RowType readType;
    private final List<Range> writeRanges;
    private final List<Split> inputSplits;
    private final List<DataFileMeta> replacedFiles;
    final boolean overwrite;

    private RowIdAlignedMaterialization(
            ReadBuilder reader,
            RowType inputType,
            RowType readType,
            List<Range> writeRanges,
            List<Split> inputSplits,
            List<DataFileMeta> replacedFiles,
            boolean overwrite) {
        this.reader = reader;
        this.inputType = inputType;
        this.readType = readType;
        this.writeRanges = writeRanges;
        this.inputSplits = inputSplits;
        this.replacedFiles = replacedFiles;
        this.overwrite = overwrite;
    }

    static RowIdAlignedMaterialization plan(
            FileStoreTable input,
            RowType inputType,
            @Nullable Snapshot head,
            FileStoreTable target,
            @Nullable Snapshot base,
            @Nullable List<Range> changes) {
        boolean overwrite = changes == null;
        RowType readType = rowTypeWithRowId(inputType);
        ReadBuilder reader = input.newReadBuilder().withReadType(readType);

        List<DataFileMeta> replacedFiles = Collections.emptyList();
        List<Range> replacedRanges = Collections.emptyList();
        if (!overwrite && !changes.isEmpty()) {
            replacedFiles =
                    target.store().newScan().withSnapshot(base).withRowRanges(changes).plan()
                            .files().stream()
                            .map(ManifestEntry::file)
                            .collect(Collectors.toList());
            replacedRanges =
                    new RangeHelper<>(DataFileMeta::nonNullRowIdRange)
                            .mergeOverlappingRanges(replacedFiles).stream()
                                    .map(
                                            group ->
                                                    retrieveAnchorFile(group, file -> file)
                                                            .nonNullRowIdRange())
                                    .collect(Collectors.toList());
        }

        // Expand the read selection to complete target ranges. New source ranges are only
        // created from the original change selection.
        List<Range> readRanges = null;
        if (!overwrite) {
            readRanges = new ArrayList<>(changes);
            readRanges.addAll(replacedRanges);
            readRanges = Range.sortAndMergeOverlap(readRanges, true);
        }
        List<SourceGroup> sourceGroups = Collections.emptyList();
        if (head != null && (overwrite || !readRanges.isEmpty())) {
            if (readRanges != null) {
                reader.withRowRanges(readRanges);
            }
            sourceGroups = sourceGroups(reader.newScan().plan().splits());
        }

        List<Range> sourceRanges =
                sourceGroups.stream().map(group -> group.range).collect(Collectors.toList());
        List<Range> writeRanges = new ArrayList<>();
        if (overwrite) {
            writeRanges.addAll(sourceRanges);
        } else {
            RowRangeIndex sourceCoverage = RowRangeIndex.create(sourceRanges);
            for (Range range : replacedRanges) {
                if (sourceCoverage.intersects(range.from, range.to)) {
                    writeRanges.add(range);
                }
            }
            RowRangeIndex targetCoverage = RowRangeIndex.create(replacedRanges);
            for (Range range : Range.and(sourceRanges, changes)) {
                writeRanges.addAll(
                        range.exclude(targetCoverage.intersectedRanges(range.from, range.to)));
            }
            writeRanges.sort(Comparator.comparingLong(range -> range.from));
        }

        return new RowIdAlignedMaterialization(
                reader,
                inputType,
                readType,
                writeRanges,
                selectSourceSplits(sourceGroups, writeRanges),
                replacedFiles,
                overwrite);
    }

    static List<Split> orderedSourceSplits(ReadBuilder reader, List<Range> ranges) {
        reader.withRowRanges(ranges);
        return selectSourceSplits(sourceGroups(reader.newScan().plan().splits()), ranges);
    }

    private static List<Split> selectSourceSplits(List<SourceGroup> groups, List<Range> ranges) {
        RowRangeIndex coverage = RowRangeIndex.create(ranges);
        List<Split> inputSplits = new ArrayList<>();
        for (SourceGroup group : groups) {
            List<Range> selection = coverage.intersectedRanges(group.range.from, group.range.to);
            if (!selection.isEmpty()) {
                inputSplits.add(new IndexedSplit(group.split, selection, null));
            }
        }
        return inputSplits;
    }

    private static List<SourceGroup> sourceGroups(List<Split> splits) {
        RangeHelper<DataFileMeta> ranges = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        List<SourceGroup> result = new ArrayList<>();
        for (Split split : splits) {
            DataSplit data = DataEvolutionMaterializedTableRefresh.dataSplit(split);
            for (List<DataFileMeta> group : ranges.mergeOverlappingRanges(data.dataFiles())) {
                Range range = retrieveAnchorFile(group, file -> file).nonNullRowIdRange();
                result.add(new SourceGroup(range, data.filterDataFile(group::contains).get()));
            }
        }
        result.sort(Comparator.comparingLong(group -> group.range.from));
        return result;
    }

    void prepare(
            FileStoreTable target,
            @Nullable Snapshot base,
            String user,
            Projection projection,
            List<CommitMessage> messages)
            throws Exception {
        if (writeRanges.isEmpty() && replacedFiles.isEmpty()) {
            return;
        }
        AppendDeleteFileMaintainer deletes =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        target.store().newIndexFileHandler(), overwrite ? null : base, EMPTY_ROW);
        if (!replacedFiles.isEmpty()) {
            for (DataFileMeta file : replacedFiles) {
                deletes.notifyRemovedDeletionVector(file.fileName());
            }
            addMessage(
                    messages,
                    base,
                    new DataIncrement(
                            Collections.emptyList(), replacedFiles, Collections.emptyList()));
        }
        writeFiles(target, base, user, projection, deletes, messages);
        List<IndexFileMeta> added = new ArrayList<>();
        List<IndexFileMeta> removed = new ArrayList<>();
        for (IndexManifestEntry entry : deletes.persist()) {
            (entry.kind() == FileKind.ADD ? added : removed).add(entry.indexFile());
        }
        if (!added.isEmpty() || !removed.isEmpty()) {
            addMessage(
                    messages,
                    base,
                    new DataIncrement(
                            Collections.emptyList(),
                            Collections.emptyList(),
                            Collections.emptyList(),
                            added,
                            removed));
        }
    }

    private void writeFiles(
            FileStoreTable target,
            @Nullable Snapshot base,
            String user,
            Projection projection,
            AppendDeleteFileMaintainer deletes,
            List<CommitMessage> messages)
            throws Exception {
        if (writeRanges.isEmpty()) {
            return;
        }
        Options writeOptions =
                new Options()
                        .set(CoreOptions.WRITE_ONLY, true)
                        .set(CoreOptions.WRITE_BUFFER_FOR_APPEND, false)
                        .set(CoreOptions.TARGET_FILE_SIZE, new MemorySize(Long.MAX_VALUE))
                        .set(CoreOptions.TARGET_FILE_ROW_NUM, Long.MAX_VALUE);
        FileStoreTable writeTarget = target.copyWithoutTimeTravel(writeOptions.toMap());
        int rowIdIndex = inputType.getFieldCount();
        RowType outputType = target.rowType();
        InternalRow filler = null;
        ProjectedRow input = ProjectedRow.from(inputType, readType);
        AppendFileStoreWrite storeWrite = (AppendFileStoreWrite) writeTarget.store().newWrite(user);
        try (AutoCloseable closeStore = storeWrite::close) {
            RecordWriter<InternalRow> writer = storeWrite.createWriter(EMPTY_ROW, UNAWARE_BUCKET);
            try (AutoCloseable closeWriter = writer::close;
                    RecordReaderIterator<InternalRow> rows =
                            new RecordReaderIterator<>(
                                    reader.newRead().createReader(inputSplits))) {
                InternalRow next = rows.hasNext() ? rows.next() : null;
                for (Range range : writeRanges) {
                    DeletionVector dv =
                            target.coreOptions().deletionVectorBitmap64()
                                    ? new Bitmap64DeletionVector()
                                    : new BitmapDeletionVector();
                    for (long offset = 0; offset < range.count(); offset++) {
                        long id = range.from + offset;
                        checkState(
                                next == null || next.getLong(rowIdIndex) >= id,
                                "Source rows are out of order at row ID %s.",
                                id);
                        boolean hasSource = next != null && next.getLong(rowIdIndex) == id;
                        InternalRow result =
                                hasSource ? projection.project(input.replaceRow(next)) : null;
                        if (result == null) {
                            dv.delete(offset);
                            if (filler == null) {
                                // Compaction rewrites even the DV-masked positions in each range.
                                filler = deletedRow(outputType);
                            }
                            result = filler;
                        }
                        writer.write(result);
                        if (hasSource) {
                            next = rows.hasNext() ? rows.next() : null;
                        }
                    }
                    List<DataFileMeta> files =
                            writer.prepareCommit(false).newFilesIncrement().newFiles();
                    // Track the prepared files before checking them so a failed refresh can abort.
                    if (files.size() != 1 || files.get(0).rowCount() != range.count()) {
                        addMessage(
                                messages,
                                base,
                                new DataIncrement(
                                        files, Collections.emptyList(), Collections.emptyList()));
                        throw new IllegalStateException(
                                "Expected one data file for row ID range " + range);
                    }
                    DataFileMeta file = files.get(0).assignFirstRowId(range.from);
                    addMessage(
                            messages,
                            base,
                            new DataIncrement(
                                    Collections.singletonList(file),
                                    Collections.emptyList(),
                                    Collections.emptyList()));
                    if (!dv.isEmpty()) {
                        deletes.notifyNewDeletionVector(file.fileName(), dv);
                    }
                }
                checkState(next == null, "Source scan returned rows outside the target ranges.");
            }
        }
    }

    private static InternalRow deletedRow(RowType type) {
        GenericRow row = new GenericRow(type.getFieldCount());
        for (int i = 0; i < type.getFieldCount(); i++) {
            DataType field = type.getTypeAt(i);
            if (!field.isNullable()) {
                row.setField(i, requiredValue(field));
            }
        }
        return row;
    }

    private static Object requiredValue(DataType type) {
        switch (type.getTypeRoot()) {
            case CHAR:
                return BinaryString.blankString(((CharType) type).getLength());
            case VARCHAR:
                return BinaryString.EMPTY_UTF8;
            case BOOLEAN:
                return false;
            case BINARY:
                return new byte[((BinaryType) type).getLength()];
            case VARBINARY:
                return new byte[0];
            case DECIMAL:
                DecimalType decimal = (DecimalType) type;
                return Decimal.zero(decimal.getPrecision(), decimal.getScale());
            case TINYINT:
                return (byte) 0;
            case SMALLINT:
                return (short) 0;
            case INTEGER:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
                return 0;
            case BIGINT:
                return 0L;
            case FLOAT:
                return 0F;
            case DOUBLE:
                return 0D;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return Timestamp.fromEpochMillis(0);
            case VARIANT:
                GenericVariantBuilder variant = new GenericVariantBuilder(false);
                variant.appendNull();
                return variant.result();
            case BLOB:
                return Blob.fromData(new byte[0]);
            case GEOMETRY:
            case GEOGRAPHY:
                // Little-endian WKB for an empty geometry collection.
                return new byte[] {1, 7, 0, 0, 0, 0, 0, 0, 0};
            case ARRAY:
                return new GenericArray(new Object[0]);
            case VECTOR:
                VectorType vectorType = (VectorType) type;
                long valueBytes =
                        (long) vectorType.getLength()
                                * BinaryVector.getPrimitiveElementSize(vectorType.getElementType());
                int alignedBytes = Math.toIntExact((valueBytes + 7) / 8 * 8);
                BinaryVector vector = new BinaryVector(vectorType.getLength());
                vector.pointTo(MemorySegment.allocateHeapMemory(alignedBytes), 0, alignedBytes);
                return vector;
            case MULTISET:
            case MAP:
                return new GenericMap(Collections.emptyMap());
            case ROW:
                return deletedRow((RowType) type);
            default:
                throw new UnsupportedOperationException("Unsupported type: " + type);
        }
    }

    private void addMessage(
            List<CommitMessage> messages, @Nullable Snapshot base, DataIncrement data) {
        CommitMessageImpl message =
                new CommitMessageImpl(
                        EMPTY_ROW, UNAWARE_BUCKET, null, data, CompactIncrement.emptyIncrement());
        messages.add(
                !overwrite && base != null ? message.withCheckFromSnapshot(base.id()) : message);
    }

    private static final class SourceGroup {
        private final Range range;
        private final DataSplit split;

        private SourceGroup(Range range, DataSplit split) {
            this.range = range;
            this.split = split;
        }
    }
}
