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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.JoinedRow;
import org.apache.paimon.format.blob.BlobFileMeta;
import org.apache.paimon.format.blob.VideoFileFormatFactory;
import org.apache.paimon.format.blob.VideoFileMeta;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataFileRecordReader;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ProjectedRow;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.PriorityQueue;
import java.util.TreeSet;
import java.util.function.IntUnaryOperator;
import java.util.stream.IntStream;

import static java.util.Comparator.comparingLong;

/** Adds sequence contributions from dedicated files to rows emitted in row ID order. */
final class DataEvolutionSequenceReader implements RecordReader<InternalRow> {

    private final RecordReader<InternalRow> reader;
    private final int rowIdIndex;
    private final int sequenceIndex;
    private final int[] outputProjection;
    private final NavigableMap<Long, Long> vectorSequences;
    private final List<DataFileMeta> blobFiles;
    private final FileIO fileIO;
    private final DataFilePathFactory pathFactory;
    private final CoreOptions options;

    private final PriorityQueue<BlobVersion> byEnd =
            new PriorityQueue<>(comparingLong(version -> version.lastRowId));
    private final PriorityQueue<BlobVersion> byNextValue =
            new PriorityQueue<>(comparingLong(version -> version.nextRowId));
    private final TreeSet<BlobVersion> bySequence =
            new TreeSet<>(
                    comparingLong((BlobVersion version) -> version.sequence)
                            .reversed()
                            .thenComparingInt(version -> version.ordinal));
    private int nextFile;

    DataEvolutionSequenceReader(
            RecordReader<InternalRow> reader,
            RowType projectedType,
            int outputFieldCount,
            NavigableMap<Long, Long> vectorSequences,
            List<DataFileMeta> blobFiles,
            FileIO fileIO,
            DataFilePathFactory pathFactory,
            CoreOptions options) {
        this.reader = reader;
        this.rowIdIndex = projectedType.getFieldIndex(SpecialFields.ROW_ID.name());
        this.sequenceIndex = projectedType.getFieldIndex(SpecialFields.SEQUENCE_NUMBER.name());
        this.outputProjection = IntStream.range(0, outputFieldCount).toArray();
        this.outputProjection[sequenceIndex] = projectedType.getFieldCount();
        this.vectorSequences = vectorSequences;
        this.blobFiles = new ArrayList<>();
        for (DataFileMeta file : blobFiles) {
            if (file.rowCount() > 0) {
                this.blobFiles.add(file);
            }
        }
        this.blobFiles.sort(comparingLong(DataFileMeta::nonNullFirstRowId));
        this.fileIO = fileIO;
        this.pathFactory = pathFactory;
        this.options = options;
    }

    @Nullable
    @Override
    public RecordIterator<InternalRow> readBatch() throws IOException {
        RecordIterator<InternalRow> batch = reader.readBatch();
        if (batch == null) {
            return null;
        }
        JoinedRow joined = new JoinedRow();
        GenericRow version = new GenericRow(1);
        ProjectedRow projection = ProjectedRow.from(outputProjection);
        return new RecordIterator<InternalRow>() {
            @Nullable
            @Override
            public InternalRow next() throws IOException {
                InternalRow row = batch.next();
                if (row == null) {
                    return null;
                }
                long rowId = row.getLong(rowIdIndex);
                long sequence = row.getLong(sequenceIndex);
                Map.Entry<Long, Long> vector = vectorSequences.floorEntry(rowId);
                if (vector != null) {
                    sequence = Math.max(sequence, vector.getValue());
                }
                version.setField(0, resolveBlobSequence(rowId, sequence));
                joined.setRowKind(row.getRowKind());
                return projection.replaceRow(joined.replace(row, version));
            }

            @Override
            public boolean skip() throws IOException {
                return batch.skip();
            }

            @Override
            public void releaseBatch() {
                batch.releaseBatch();
            }
        };
    }

    @Override
    public void close() throws IOException {
        reader.close();
    }

    private long resolveBlobSequence(long rowId, long sequence) throws IOException {
        // The active set contains only files covering the current row ID. Open a file's
        // footer only if its version could change the output.
        while (!byEnd.isEmpty() && byEnd.peek().lastRowId < rowId) {
            bySequence.remove(byEnd.poll());
        }
        while (nextFile < blobFiles.size()
                && blobFiles.get(nextFile).nonNullFirstRowId() <= rowId) {
            DataFileMeta file = blobFiles.get(nextFile);
            long lastRowId = file.nonNullRowIdRange().to;
            if (lastRowId >= rowId) {
                BlobVersion version = new BlobVersion(file, lastRowId, nextFile);
                byEnd.add(version);
                bySequence.add(version);
            }
            nextFile++;
        }
        while (!byNextValue.isEmpty() && byNextValue.peek().nextRowId <= rowId) {
            BlobVersion version = byNextValue.poll();
            if (version.lastRowId >= rowId) {
                bySequence.add(version);
            }
        }
        Iterator<BlobVersion> candidates = bySequence.iterator();
        while (candidates.hasNext()) {
            BlobVersion version = candidates.next();
            if (version.sequence <= sequence) {
                break;
            }
            long nextValue = version.nextValue(rowId);
            if (nextValue == rowId) {
                return version.sequence;
            }
            candidates.remove();
            if (nextValue >= 0) {
                // No value from this file can affect the intervening rows.
                version.nextRowId = nextValue;
                byNextValue.add(version);
            }
        }
        return sequence;
    }

    private IntUnaryOperator readBlobVersions(DataFileMeta file, Path path) throws IOException {
        try (SeekableInputStream input = fileIO.newInputStream(path)) {
            if (VideoFileFormatFactory.IDENTIFIER.equals(
                    DataFilePathFactory.formatIdentifier(file.fileName()))) {
                VideoFileMeta index = new VideoFileMeta(input, file.fileSize(), null);
                checkRowCount(file, path, index.recordNumber());
                return index::nextNonPlaceholderPosition;
            }
            BlobFileMeta index = new BlobFileMeta(input, file.fileSize(), null);
            checkRowCount(file, path, index.recordNumber());
            int rowCount = index.recordNumber();
            BitSet placeholders = new BitSet();
            for (int position = 0; position < rowCount; position++) {
                if (index.isPlaceHolder(position)) {
                    placeholders.set(position);
                }
            }
            return position -> {
                int next = placeholders.nextClearBit(position);
                return next < rowCount ? next : -1;
            };
        }
    }

    private static void checkRowCount(DataFileMeta file, Path path, int rowCount)
            throws IOException {
        if (file.rowCount() != rowCount) {
            throw new IOException("Unexpected BLOB record count in " + path);
        }
    }

    private class BlobVersion {
        private final DataFileMeta file;
        private final long lastRowId;
        private final int ordinal;
        private final long sequence;
        private long nextRowId;
        @Nullable private IntUnaryOperator nextValueAt;

        private BlobVersion(DataFileMeta file, long lastRowId, int ordinal) {
            this.file = file;
            this.lastRowId = lastRowId;
            this.ordinal = ordinal;
            this.sequence = file.maxSequenceNumber();
        }

        private long nextValue(long rowId) throws IOException {
            if (nextValueAt == null) {
                Path path = pathFactory.toPath(file);
                nextValueAt =
                        DataFileRecordReader.openFile(
                                fileIO,
                                path,
                                options.scanIgnoreCorruptFile(),
                                options.scanIgnoreLostFile(),
                                () -> readBlobVersions(file, path));
                if (nextValueAt == null) {
                    return -1L;
                }
            }
            long firstRowId = file.nonNullFirstRowId();
            int position = nextValueAt.applyAsInt(Math.toIntExact(rowId - firstRowId));
            if (position < 0) {
                nextValueAt = null;
                return -1L;
            }
            return firstRowId + position;
        }
    }
}
