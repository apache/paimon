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

import org.apache.paimon.append.ForceSingleBatchReader;
import org.apache.paimon.data.BlobArrayPlaceholder;
import org.apache.paimon.data.BlobMapPlaceholder;
import org.apache.paimon.data.BlobPlaceholder;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static java.util.Collections.reverseOrder;
import static java.util.Comparator.comparingLong;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Resolves blob placeholder rows by falling back through older sequence groups. The read logic is
 * as below:
 *
 * <ol>
 *   <li>Group files by max-seq, higher-seq files will have newer records.
 *   <li>Sort files by range within each group, and create sequential readers for them. Note that
 *       absent ranges will be read as all-placeholder rows.
 *   <li>Sort by max-seq and merge read all readers, records at each index will be the first
 *       non-placeholder blob.
 * </ol>
 */
public class BlobFallbackRecordReader implements RecordReader<InternalRow> {

    /** Marks a row of a lost or corrupt blob file, which is not a version of that row. */
    private static final InternalRow LOST_ROW = new GenericRow(0);

    private final List<RecordReader<InternalRow>> groupReaders = new ArrayList<>();
    private final GenericRow nullBlobRow;
    private final int rowIdIndex;
    private final Object blobPlaceholder;
    private final InternalRow.FieldGetter blobGetter;
    private boolean returned;

    BlobFallbackRecordReader(
            List<DataFileMeta> files,
            BlobFileReaderFactory readerFactory,
            ReaderWrapper readerWrapper,
            Range logicalRange,
            List<Range> rowRanges,
            RowType readRowType,
            int blobIndex,
            boolean keepPlaceholders)
            throws IOException {
        this(
                files,
                readerFactory,
                readerWrapper,
                logicalRange,
                rowRanges,
                readRowType,
                blobIndex,
                keepPlaceholders,
                false);
    }

    BlobFallbackRecordReader(
            List<DataFileMeta> files,
            BlobFileReaderFactory readerFactory,
            ReaderWrapper readerWrapper,
            Range logicalRange,
            List<Range> rowRanges,
            RowType readRowType,
            int blobIndex,
            boolean keepPlaceholders,
            boolean padLostRows)
            throws IOException {
        this.nullBlobRow = new GenericRow(readRowType.getFieldCount());
        this.rowIdIndex = readRowType.getFieldIndex(SpecialFields.ROW_ID.name());
        int seqNumIndex = readRowType.getFieldIndex(SpecialFields.SEQUENCE_NUMBER.name());
        // Set seq num as -1 to mark this row as an all-placeholder row.
        if (seqNumIndex >= 0) {
            nullBlobRow.setField(seqNumIndex, -1L);
        }
        this.blobPlaceholder = blobPlaceholder(readRowType, blobIndex);
        if (keepPlaceholders) {
            nullBlobRow.setField(blobIndex, blobPlaceholder);
        }
        this.blobGetter =
                InternalRow.createFieldGetter(readRowType.getTypeAt(blobIndex), blobIndex);

        checkArgument(!files.isEmpty(), "Blob bunch should not be empty.");
        long firstRowId = logicalRange.from;
        long lastRowId = logicalRange.to;

        // sort group readers in descending order
        Map<Long, List<DataFileMeta>> sequenceGroups = new TreeMap<>(reverseOrder());
        for (DataFileMeta file : files) {
            Range fileRange = file.nonNullRowIdRange();
            if (rowRanges == null) {
                checkArgument(
                        fileRange.from >= firstRowId && fileRange.to <= lastRowId,
                        "Blob file range %s should be within logical range %s.",
                        fileRange,
                        logicalRange);
            } else {
                // A pushed range may select one normal-file range from a spanning Blob file.
                checkArgument(
                        fileRange.hasIntersection(logicalRange),
                        "Blob file range %s should intersect logical range %s.",
                        fileRange,
                        logicalRange);
            }

            sequenceGroups
                    .computeIfAbsent(file.maxSequenceNumber(), ignored -> new ArrayList<>())
                    .add(file);
        }

        // Disjoint files cannot supply competing versions of the same row. Read them as a
        // single group even when their sequence numbers differ, rather than advancing one
        // full logical range (including placeholders) per sequence number for every output row.
        if (sequenceGroups.size() > 1) {
            List<DataFileMeta> sortedFiles = new ArrayList<>(files);
            sortedFiles.sort(comparingLong(DataFileMeta::nonNullFirstRowId));
            boolean disjoint = true;
            for (int i = 1; i < sortedFiles.size(); i++) {
                if (sortedFiles.get(i - 1).nonNullRowIdRange().to
                        >= sortedFiles.get(i).nonNullFirstRowId()) {
                    disjoint = false;
                    break;
                }
            }
            if (disjoint) {
                long maxSeq = sequenceGroups.keySet().iterator().next();
                sequenceGroups.clear();
                // The group sequence is only used for synthetic gaps. Actual rows retain their
                // file sequence, and unresolved placeholders still become null (or are kept).
                sequenceGroups.put(maxSeq, sortedFiles);
            }
        }

        for (Map.Entry<Long, List<DataFileMeta>> entry : sequenceGroups.entrySet()) {
            // within each group, sort by first row id
            List<DataFileMeta> groupFiles = entry.getValue();
            groupFiles.sort(comparingLong(DataFileMeta::nonNullFirstRowId));

            DataFileMeta current, next;
            for (int i = 0; i < groupFiles.size() - 1; i++) {
                current = groupFiles.get(i);
                next = groupFiles.get(i + 1);

                Preconditions.checkState(
                        !current.nonNullRowIdRange().hasIntersection(next.nonNullRowIdRange()),
                        "Blob files within a same max_seq_num should not overlap. Find: %s, %s",
                        current,
                        next);
            }

            groupReaders.add(
                    new ForceSingleBatchReader(
                            new BlobSequenceGroupRecordReader(
                                    entry.getKey(),
                                    groupFiles,
                                    readerFactory,
                                    readerWrapper,
                                    rowRanges,
                                    readRowType,
                                    blobIndex,
                                    firstRowId,
                                    lastRowId,
                                    padLostRows)));
        }
    }

    @Nullable
    @Override
    public RecordIterator<InternalRow> readBatch() throws IOException {
        if (returned) {
            return null;
        }
        returned = true;

        // all readers are forced returning single batch
        RecordIterator<InternalRow>[] iterators = new RecordIterator[groupReaders.size()];
        for (int i = 0; i < groupReaders.size(); i++) {
            RecordIterator<InternalRow> iterator = groupReaders.get(i).readBatch();
            if (iterator == null) {
                if (i != 0) {
                    throw new IllegalStateException("All readers should be a single batch reader.");
                }
                for (int j = i + 1; j < groupReaders.size(); j++) {
                    if (groupReaders.get(j).readBatch() != null) {
                        throw new IllegalStateException(
                                "All readers should be a single batch reader.");
                    }
                }
                return null;
            }
            iterators[i] = iterator;
        }

        return new RecordIterator<InternalRow>() {
            @Nullable
            @Override
            public InternalRow next() throws IOException {
                InternalRow row;
                do {
                    row = nextPosition();
                } while (row == LOST_ROW);
                return row;
            }

            /**
             * Returns {@link #LOST_ROW} if the newest version of the row at this position may be in
             * a lost or corrupt file, so an older version is not a valid fallback.
             */
            @Nullable
            private InternalRow nextPosition() throws IOException {
                InternalRow result = null;
                long rowId = -1L;
                // We should always move each iterator forward, but stale blobs do not need to be
                // materialized after finding a newer non-placeholder record or a lost one.
                for (int i = 0; i < iterators.length; i++) {
                    RecordIterator<InternalRow> iterator = iterators[i];
                    // If result is not null, skip all older blobs.
                    if (result != null) {
                        if (!iterator.skip()) {
                            throw new IllegalStateException(
                                    "All readers of each max_seq group should have the same number "
                                            + "of records.");
                        }
                        continue;
                    }

                    InternalRow row = iterator.next();
                    if (row == null) {
                        if (i != 0) {
                            throw new IllegalStateException(
                                    "All readers of each max_seq group should have the same number of records.");
                        }
                        for (int j = i + 1; j < iterators.length; j++) {
                            if (iterators[j].skip()) {
                                throw new IllegalStateException(
                                        "All readers of each max_seq group should have the same number of records.");
                            }
                        }
                        return null;
                    }
                    // result is the first lost or non-placeholder record
                    if (row == LOST_ROW || !isPlaceHolder(row)) {
                        result = row;
                    }
                    if (rowIdIndex >= 0 && rowId < 0 && row != LOST_ROW) {
                        rowId = row.getLong(rowIdIndex);
                    }
                }
                if (result == null) {
                    result = nullBlobRow(rowId);
                }
                return result;
            }

            @Override
            public void releaseBatch() {
                for (RecordIterator<InternalRow> iterator : iterators) {
                    iterator.releaseBatch();
                }
            }
        };
    }

    private InternalRow nullBlobRow(long rowId) {
        if (rowIdIndex >= 0) {
            nullBlobRow.setField(rowIdIndex, rowId);
        }
        return nullBlobRow;
    }

    private boolean isPlaceHolder(InternalRow row) {
        return blobGetter.getFieldOrNull(row) == blobPlaceholder;
    }

    static Object blobPlaceholder(RowType rowType, int blobIndex) {
        DataTypeRoot typeRoot = rowType.getTypeAt(blobIndex).getTypeRoot();
        switch (typeRoot) {
            case ARRAY:
                return BlobArrayPlaceholder.INSTANCE;
            case MAP:
                return BlobMapPlaceholder.INSTANCE;
            case BLOB:
                return BlobPlaceholder.INSTANCE;
            default:
                throw new UnsupportedOperationException("Unsupported Blob Type: " + typeRoot);
        }
    }

    @Override
    public void close() throws IOException {
        IOException exception = null;
        for (RecordReader<InternalRow> reader : groupReaders) {
            try {
                reader.close();
            } catch (IOException e) {
                if (exception == null) {
                    exception = e;
                } else {
                    exception.addSuppressed(e);
                }
            }
        }
        if (exception != null) {
            throw exception;
        }
    }

    /**
     * Reads one blob sequence group (all blob files with the same max_seq_num) and emits
     * placeholder rows for row id gaps. For example, if the full row range is [0, 100], but there's
     * only one blob file with row range [20, 80], then the rows with row id [0, 19] and [81, 100]
     * will be emitted as placeholder rows.
     *
     * <p>This reader should always be fully consumed, or the internal states may be broken.
     *
     * <p>Note that we can not simply concat all data files and read them, even though we guarantee
     * writing the full-range data during data-evolution. The complexity is introduced by row-level
     * compaction. For example, if we execute following operations:
     *
     * <ol>
     *   <li>Write [0, 100], generate files [0, 50], [51, 100]
     *   <li>Update [0, 100] files, generate files [0, 25], [26, 75], [76, 100]
     *   <li>Insert new blobs for range [101, 200], generate files [101, 200]
     *   <li>Update new blobs for range [101, 200], generate files [101, 150], [151, 200]
     *   <li>Compact, merge [0, 100], [101, 200] to a single range
     *   <li>Update the compacted files, generate files [0, 200]
     * </ol>
     *
     * <p>The data files layout would be:
     *
     * <pre>
     *         |<-----------------------  merged range: row 0 ~ 200  --------------------------------->|
     *         |                                                                                       |
     *         ┌─────────────────────────┐┌──────────────────────┐
     *   seq1: │      file1 (0~50)       ││     file2 (51~100)   │           (empty on 101~200)
     *         └─────────────────────────┘└──────────────────────┘
     *         ┌─────────────┐┌──────────────────────┐┌──────────┐
     *   seq2: │ file3(0~25) ││    file4 (26~75)     ││f5(76~100)│           (empty on 101~200)
     *         └─────────────┘└──────────────────────┘└──────────┘
     *                                                            ┌────────────────────────────────────┐
     *   seq3:                (empty on 0~100)                    │         file6 (101~200)            │
     *                                                            └────────────────────────────────────┘
     *                                                            ┌─────────────────┐┌─────────────────┐
     *   seq4:                (empty on 0~100)                    │ file7 (101~150) ││ file8 (151~200) │
     *                                                            └─────────────────┘└─────────────────┘
     *         ┌───────────────────────────────────────────────────────────────────────────────────────┐
     *   seq6: │                              file9 (0~200)                                            │
     *         └───────────────────────────────────────────────────────────────────────────────────────┘
     * </pre>
     *
     * <p>We treat all gaps as full-placeholders, and correctly resolve pushed-ranges.
     */
    public static class BlobSequenceGroupRecordReader implements RecordReader<InternalRow> {

        private final RecordReader<InternalRow> reader;

        BlobSequenceGroupRecordReader(
                long maxSeq,
                List<DataFileMeta> files,
                BlobFileReaderFactory readerFactory,
                ReaderWrapper readerWrapper,
                List<Range> rowRanges,
                RowType readRowType,
                int blobIndex,
                long firstRowId,
                long lastRowId)
                throws IOException {
            this(
                    maxSeq,
                    files,
                    readerFactory,
                    readerWrapper,
                    rowRanges,
                    readRowType,
                    blobIndex,
                    firstRowId,
                    lastRowId,
                    false);
        }

        BlobSequenceGroupRecordReader(
                long maxSeq,
                List<DataFileMeta> files,
                BlobFileReaderFactory readerFactory,
                ReaderWrapper readerWrapper,
                List<Range> rowRanges,
                RowType readRowType,
                int blobIndex,
                long firstRowId,
                long lastRowId,
                boolean padLostRows)
                throws IOException {
            this.reader =
                    ConcatRecordReader.create(
                            createReaders(
                                    maxSeq,
                                    files,
                                    readerFactory,
                                    readerWrapper,
                                    rowRanges,
                                    readRowType,
                                    blobIndex,
                                    firstRowId,
                                    lastRowId,
                                    padLostRows));
        }

        private List<ReaderSupplier<InternalRow>> createReaders(
                long maxSeq,
                List<DataFileMeta> files,
                BlobFileReaderFactory readerFactory,
                ReaderWrapper readerWrapper,
                List<Range> rowRanges,
                RowType readRowType,
                int blobIndex,
                long firstRowId,
                long lastRowId,
                boolean padLostRows) {
            List<ReaderSupplier<InternalRow>> suppliers = new ArrayList<>();
            long nextRowId = firstRowId;
            for (DataFileMeta file : files) {
                Range fileRange = file.nonNullRowIdRange();
                if (nextRowId < fileRange.from) {
                    long gapFirstRowId = nextRowId;
                    long gapRowCount = fileRange.from - gapFirstRowId;
                    Range gapRange = new Range(gapFirstRowId, fileRange.from - 1);
                    suppliers.add(
                            () ->
                                    readerWrapper.wrap(
                                            new AllPlaceholdersRecordReader(
                                                    gapFirstRowId,
                                                    gapRowCount,
                                                    rowRanges,
                                                    readRowType,
                                                    blobIndex,
                                                    maxSeq),
                                            gapRange));
                }
                if (padLostRows) {
                    suppliers.add(
                            () ->
                                    new LostRowsPaddingReader(
                                            readerFactory.create(file),
                                            fileRange,
                                            readerWrapper,
                                            rowRanges,
                                            readRowType,
                                            blobIndex,
                                            maxSeq));
                } else {
                    suppliers.add(() -> readerFactory.create(file));
                }
                nextRowId = fileRange.to + 1;
            }
            if (nextRowId <= lastRowId) {
                long gapFirstRowId = nextRowId;
                long gapRowCount = lastRowId - gapFirstRowId + 1;
                Range gapRange = new Range(gapFirstRowId, lastRowId);
                suppliers.add(
                        () ->
                                readerWrapper.wrap(
                                        new AllPlaceholdersRecordReader(
                                                gapFirstRowId,
                                                gapRowCount,
                                                rowRanges,
                                                readRowType,
                                                blobIndex,
                                                maxSeq),
                                        gapRange));
            }
            return suppliers;
        }

        @Nullable
        @Override
        public RecordIterator<InternalRow> readBatch() throws IOException {
            return reader.readBatch();
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }
    }

    /**
     * Reads a blob file and then emits {@link #LOST_ROW} for the rest of its row range. A lost file
     * reads no rows and a corrupt file stops early, so this keeps every group as long as the others
     * and lets the merge skip stale versions instead of reading them to match row IDs. A row whose
     * newest version is lost is dropped rather than read from an older version.
     */
    private static class LostRowsPaddingReader implements RecordReader<InternalRow> {

        private final FileRecordReader<InternalRow> reader;
        private final Range fileRange;
        private final ReaderWrapper readerWrapper;
        private final List<Range> rowRanges;
        private final RowType readRowType;
        private final int blobIndex;
        private final long maxSeq;

        private long nextRowId;
        @Nullable private FileRecordReader<InternalRow> lostRowsReader;

        private LostRowsPaddingReader(
                FileRecordReader<InternalRow> reader,
                Range fileRange,
                ReaderWrapper readerWrapper,
                List<Range> rowRanges,
                RowType readRowType,
                int blobIndex,
                long maxSeq) {
            this.reader = reader;
            this.fileRange = fileRange;
            this.readerWrapper = readerWrapper;
            this.rowRanges = rowRanges;
            this.readRowType = readRowType;
            this.blobIndex = blobIndex;
            this.maxSeq = maxSeq;
            this.nextRowId = fileRange.from;
        }

        @Nullable
        @Override
        public RecordIterator<InternalRow> readBatch() throws IOException {
            if (lostRowsReader == null) {
                FileRecordIterator<InternalRow> batch = reader.readBatch();
                if (batch != null) {
                    return new PositionTrackingIterator(batch);
                }
                if (nextRowId > fileRange.to) {
                    return null;
                }
                Range lostRange = new Range(nextRowId, fileRange.to);
                // The same wrapper drops deleted rows, as the other groups do for this range.
                lostRowsReader =
                        readerWrapper.wrap(
                                new AllPlaceholdersRecordReader(
                                        lostRange.from,
                                        lostRange.count(),
                                        rowRanges,
                                        readRowType,
                                        blobIndex,
                                        maxSeq),
                                lostRange);
            }
            FileRecordIterator<InternalRow> lostRows = lostRowsReader.readBatch();
            return lostRows == null ? null : lostRows.transform(row -> LOST_ROW);
        }

        @Override
        public void close() throws IOException {
            try {
                reader.close();
            } finally {
                if (lostRowsReader != null) {
                    lostRowsReader.close();
                }
            }
        }

        private class PositionTrackingIterator implements FileRecordIterator<InternalRow> {

            private final FileRecordIterator<InternalRow> iterator;

            private PositionTrackingIterator(FileRecordIterator<InternalRow> iterator) {
                this.iterator = iterator;
            }

            @Nullable
            @Override
            public InternalRow next() throws IOException {
                InternalRow row = iterator.next();
                if (row != null) {
                    nextRowId = fileRange.from + iterator.returnedPosition() + 1;
                }
                return row;
            }

            @Override
            public boolean skip() throws IOException {
                boolean skipped = iterator.skip();
                if (skipped) {
                    nextRowId = fileRange.from + iterator.returnedPosition() + 1;
                }
                return skipped;
            }

            @Override
            public long returnedPosition() {
                return iterator.returnedPosition();
            }

            @Override
            public Path filePath() {
                return iterator.filePath();
            }

            @Override
            public void releaseBatch() {
                iterator.releaseBatch();
            }
        }
    }

    /** Factory to create readers. */
    interface BlobFileReaderFactory {
        FileRecordReader<InternalRow> create(DataFileMeta file) throws IOException;
    }

    /** Wraps placeholder readers with shared post-processing. e.g. Apply Deletion Vectors. */
    interface ReaderWrapper {
        FileRecordReader<InternalRow> wrap(FileRecordReader<InternalRow> reader, Range range)
                throws IOException;
    }
}
