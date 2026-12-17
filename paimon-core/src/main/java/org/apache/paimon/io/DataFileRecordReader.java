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

package org.apache.paimon.io;

import org.apache.paimon.PartitionSettedRow;
import org.apache.paimon.casting.CastFieldGetter;
import org.apache.paimon.casting.CastedRow;
import org.apache.paimon.casting.FallbackMappingRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.PartitionInfo;
import org.apache.paimon.data.columnar.ColumnarRowIterator;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CompactedChangelogPathResolver;
import org.apache.paimon.utils.FileUtils;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.RoaringBitmap32;
import org.apache.paimon.utils.SupplierWithIOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;

/** Reads {@link InternalRow} from data files. */
public class DataFileRecordReader implements FileRecordReader<InternalRow> {
    private static final Logger LOG = LoggerFactory.getLogger(DataFileRecordReader.class);
    private final Path filePath;
    private final RowType tableRowType;
    private final FileRecordReader<InternalRow> reader;
    private final boolean ignoreCorruptFiles;
    @Nullable private final int[] indexMapping;
    @Nullable private final PartitionInfo partitionInfo;
    @Nullable private final CastFieldGetter[] castMapping;
    private final boolean rowTrackingEnabled;
    @Nullable private final Long firstRowId;
    private final long maxSequenceNumber;
    private final Map<String, Integer> systemFields;
    @Nullable private final RoaringBitmap32 selection;

    // Set once a corrupt file has been skipped, so later readBatch() calls stop reading it.
    private boolean corrupted;

    public DataFileRecordReader(
            RowType tableRowType,
            FormatReaderFactory readerFactory,
            FormatReaderFactory.Context context,
            boolean ignoreCorruptFiles,
            boolean ignoreLostFiles,
            @Nullable int[] indexMapping,
            @Nullable CastFieldGetter[] castMapping,
            @Nullable PartitionInfo partitionInfo,
            boolean rowTrackingEnabled,
            @Nullable Long firstRowId,
            long maxSequenceNumber,
            Map<String, Integer> systemFields)
            throws IOException {
        this(
                tableRowType,
                createReader(readerFactory, context, ignoreCorruptFiles, ignoreLostFiles),
                ignoreCorruptFiles,
                ignoreLostFiles,
                indexMapping,
                castMapping,
                partitionInfo,
                rowTrackingEnabled,
                firstRowId,
                maxSequenceNumber,
                systemFields,
                context.selection(),
                context.filePath());
    }

    public DataFileRecordReader(
            RowType tableRowType,
            FileRecordReader<InternalRow> reader,
            boolean ignoreCorruptFiles,
            boolean ignoreLostFiles,
            @Nullable int[] indexMapping,
            @Nullable CastFieldGetter[] castMapping,
            @Nullable PartitionInfo partitionInfo,
            boolean rowTrackingEnabled,
            @Nullable Long firstRowId,
            long maxSequenceNumber,
            Map<String, Integer> systemFields,
            @Nullable RoaringBitmap32 selection,
            Path filePath) {
        this.tableRowType = tableRowType;
        this.reader = reader;
        this.ignoreCorruptFiles = ignoreCorruptFiles;
        this.indexMapping = indexMapping;
        this.partitionInfo = partitionInfo;
        this.castMapping = castMapping;
        this.rowTrackingEnabled = rowTrackingEnabled;
        this.firstRowId = firstRowId;
        this.maxSequenceNumber = maxSequenceNumber;
        this.systemFields = systemFields;
        this.selection = selection;
        this.filePath = filePath;
    }

    private static FileRecordReader<InternalRow> createReader(
            FormatReaderFactory readerFactory,
            FormatReaderFactory.Context context,
            boolean ignoreCorruptFiles,
            boolean ignoreLostFiles)
            throws IOException {
        // Cached metadata can defer opening the file until readBatch or skip it entirely.
        // Only the ignore options need to distinguish a lost file from a corrupt one up front.
        if ((ignoreLostFiles || ignoreCorruptFiles)
                && context.metadataCache() != null
                && context.metadataCache().maxBytes() > 0
                && skipIfLost(context.fileIO(), context.filePath(), ignoreLostFiles)) {
            return null;
        }
        return openFile(
                context.fileIO(),
                context.filePath(),
                ignoreCorruptFiles,
                ignoreLostFiles,
                () -> readerFactory.createReader(context));
    }

    /** Opens a data file or its metadata with the scan's missing and corrupt file policy. */
    @Nullable
    public static <T> T openFile(
            FileIO fileIO,
            Path filePath,
            boolean ignoreCorruptFiles,
            boolean ignoreLostFiles,
            SupplierWithIOException<T> opener)
            throws IOException {
        try {
            return opener.get();
        } catch (Exception | InternalError e) {
            rethrowIfNotIgnorable(e, ignoreCorruptFiles);
            if (skipIfLost(fileIO, filePath, ignoreLostFiles)) {
                return null;
            }
            if (ignoreCorruptException(e, ignoreCorruptFiles)) {
                LOG.warn("Failed to open data file: {}, ignore exception", filePath, e);
                return null;
            }
            throw new IOException("Failed to open data file: " + filePath, e);
        }
    }

    private static boolean skipIfLost(FileIO fileIO, Path filePath, boolean ignoreLostFiles)
            throws IOException {
        Path actualPath =
                CompactedChangelogPathResolver.resolveCompactedChangelogPath(filePath);
        if (fileIO.exists(actualPath)) {
            return false;
        }
        if (!ignoreLostFiles) {
            throw FileUtils.newFileNotFoundException(actualPath);
        }
        LOG.warn("Failed to open data file: {}, file lost", actualPath);
        return true;
    }

    @Nullable
    @Override
    public FileRecordIterator<InternalRow> readBatch() throws IOException {
        if (reader == null) {
            LOG.warn("Reader is not initialized, maybe file: {} is corrupt.", filePath);
            return null;
        }
        if (corrupted) {
            return null;
        }
        FileRecordIterator<InternalRow> iterator;
        try {
            iterator = readBatchInternal();
        } catch (Exception | InternalError e) {
            rethrowIfNotIgnorable(e, ignoreCorruptFiles);
            if (ignoreCorruptException(e, ignoreCorruptFiles)) {
                LOG.warn("Failed to read batch from file: {}, ignore exception", filePath, e);
                corrupted = true;
                return null;
            }
            throw new IOException("Failed to read batch from file: " + filePath, e);
        }
        // Columnar iterators are fully materialized by readBatch(), so failures have already been
        // handled above. Leave them unwrapped: callers detect vectorized batches by their type.
        if (ignoreCorruptFiles && iterator != null && !(iterator instanceof ColumnarRowIterator)) {
            iterator = new IgnoreCorruptFileRecordIterator(iterator);
        }
        return iterator;
    }

    private FileRecordIterator<InternalRow> readBatchInternal() throws IOException {
        FileRecordIterator<InternalRow> iterator = reader.readBatch();
        if (iterator == null) {
            return null;
        }

        if (iterator instanceof ColumnarRowIterator) {
            iterator = ((ColumnarRowIterator) iterator).mapping(partitionInfo, indexMapping);
            if (rowTrackingEnabled) {
                iterator =
                        ((ColumnarRowIterator) iterator)
                                .assignRowTracking(firstRowId, maxSequenceNumber, systemFields);
            }
        } else {
            if (partitionInfo != null) {
                final PartitionSettedRow partitionSettedRow =
                        PartitionSettedRow.from(partitionInfo);
                iterator = iterator.transform(partitionSettedRow::replaceRow);
            }

            if (indexMapping != null) {
                final ProjectedRow projectedRow = ProjectedRow.from(indexMapping);
                iterator = iterator.transform(projectedRow::replaceRow);
            }

            if (rowTrackingEnabled && !systemFields.isEmpty()) {
                GenericRow trackingRow = new GenericRow(2);

                int[] fallbackToTrackingMappings = new int[tableRowType.getFieldCount()];
                Arrays.fill(fallbackToTrackingMappings, -1);

                if (systemFields.containsKey(SpecialFields.ROW_ID.name())) {
                    fallbackToTrackingMappings[systemFields.get(SpecialFields.ROW_ID.name())] = 0;
                }
                if (systemFields.containsKey(SpecialFields.SEQUENCE_NUMBER.name())) {
                    fallbackToTrackingMappings[
                                    systemFields.get(SpecialFields.SEQUENCE_NUMBER.name())] =
                            1;
                }

                FallbackMappingRow fallbackMappingRow =
                        new FallbackMappingRow(fallbackToTrackingMappings);
                final FileRecordIterator<InternalRow> iteratorInner = iterator;
                iterator =
                        iterator.transform(
                                row -> {
                                    if (firstRowId != null) {
                                        trackingRow.setField(
                                                0, iteratorInner.returnedPosition() + firstRowId);
                                    }
                                    trackingRow.setField(1, maxSequenceNumber);
                                    return fallbackMappingRow.replace(row, trackingRow);
                                });
            }
        }

        if (castMapping != null) {
            final CastedRow castedRow = CastedRow.from(castMapping);
            iterator = iterator.transform(castedRow::replaceRow);
        }

        if (selection != null) {
            iterator = iterator.selection(selection);
        }

        return iterator;
    }

    @Override
    public void close() throws IOException {
        if (reader != null) {
            reader.close();
        }
    }

    private static boolean ignoreCorruptException(Throwable e, boolean ignoreCorruptFiles) {
        return ignoreCorruptFiles
                && (e instanceof IOException
                        || e instanceof RuntimeException
                        || e instanceof InternalError);
    }

    /**
     * {@link InternalError} (such as {@link java.util.zip.ZipError}) is only caught so that it can
     * be ignored as a corrupt file. Without {@code scan.ignore-corrupt-files} it propagates as
     * before.
     */
    private static void rethrowIfNotIgnorable(Throwable e, boolean ignoreCorruptFiles) {
        if (e instanceof InternalError && !ignoreCorruptFiles) {
            throw (InternalError) e;
        }
    }

    /**
     * Row-based formats (CSV, JSON, TEXT, Avro, ...) decode lazily in {@link #next()}, so a file
     * that is truncated or corrupt in the middle only fails after {@link #readBatch()} returned.
     * This iterator extends {@code scan.ignore-corrupt-files} to that point: the rows already
     * returned are kept and the rest of the file is skipped.
     */
    private class IgnoreCorruptFileRecordIterator implements FileRecordIterator<InternalRow> {

        private final FileRecordIterator<InternalRow> iterator;

        private IgnoreCorruptFileRecordIterator(FileRecordIterator<InternalRow> iterator) {
            this.iterator = iterator;
        }

        @Nullable
        @Override
        public InternalRow next() throws IOException {
            if (corrupted) {
                return null;
            }
            try {
                return iterator.next();
            } catch (Exception | InternalError e) {
                return handleCorruptException(e, null);
            }
        }

        @Override
        public boolean skip() throws IOException {
            if (corrupted) {
                return false;
            }
            try {
                return iterator.skip();
            } catch (UnsupportedOperationException e) {
                throw e;
            } catch (Exception | InternalError e) {
                return handleCorruptException(e, false);
            }
        }

        private <T> T handleCorruptException(Throwable e, T endOfFile) throws IOException {
            if (ignoreCorruptException(e, ignoreCorruptFiles)) {
                LOG.warn(
                        "Failed to read records from file: {}, ignore the rest of the file",
                        filePath,
                        e);
                corrupted = true;
                return endOfFile;
            }
            if (e instanceof IOException) {
                throw (IOException) e;
            }
            if (e instanceof Error) {
                throw (Error) e;
            }
            throw new IOException(e);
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
