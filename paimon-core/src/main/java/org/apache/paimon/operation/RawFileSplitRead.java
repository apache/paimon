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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.ApplyDeletionVectorReader;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FormatKey;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataFileRecordReader;
import org.apache.paimon.io.FileIndexEvaluator;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.partition.PartitionUtils;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.reader.EmptyFileRecordReader;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.LimitRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.FormatReaderMapping;
import org.apache.paimon.utils.FormatReaderMapping.Builder;
import org.apache.paimon.utils.IOExceptionSupplier;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringBitmap32;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.apache.paimon.predicate.PredicateBuilder.excludePredicateReferencingFields;
import static org.apache.paimon.predicate.PredicateBuilder.splitAnd;
import static org.apache.paimon.table.SpecialFields.ROW_TRACKING_FIELD_NAMES;
import static org.apache.paimon.table.SpecialFields.SEQUENCE_NUMBER;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** A {@link SplitRead} to read raw file directly from {@link DataSplit}. */
public class RawFileSplitRead implements SplitRead<InternalRow> {

    private static final Logger LOG = LoggerFactory.getLogger(RawFileSplitRead.class);

    protected final FileIO fileIO;
    protected final SchemaManager schemaManager;
    protected final TableSchema schema;
    private final Function<TableSchema, List<DataField>> fieldsExtractor;
    private final FileFormatDiscover formatDiscover;
    protected final FileStorePathFactory pathFactory;
    private final Map<FormatKey, FormatReaderMapping> formatReaderMappings;
    private final boolean fileIndexReadEnabled;
    private final boolean fileIndexReadIgnoreUnknownType;
    private final boolean rowTrackingEnabled;
    private final boolean nestedFieldEnabled;
    private final boolean ignoreCorruptFiles;
    private final boolean ignoreLostFiles;

    private RowType readRowType;
    @Nullable private List<Predicate> filters;
    // true if some filters are not pushed down, so TopN and limit must wait for them
    private boolean hasResidualFilters;
    @Nullable private TopN topN;
    @Nullable private Long limit;
    @Nullable private ReadBatchSizer readBatchSizer;
    @Nullable private FileReadCache fileFormatMetadataCache;

    public RawFileSplitRead(
            FileIO fileIO,
            SchemaManager schemaManager,
            TableSchema schema,
            RowType rowType,
            Function<TableSchema, List<DataField>> fieldsExtractor,
            FileFormatDiscover formatDiscover,
            FileStorePathFactory pathFactory,
            CoreOptions coreOptions) {
        this.fileIO = fileIO;
        this.schemaManager = schemaManager;
        this.schema = schema;
        this.fieldsExtractor = fieldsExtractor;
        this.formatDiscover = formatDiscover;
        this.pathFactory = pathFactory;
        this.formatReaderMappings = new HashMap<>();
        this.fileIndexReadEnabled = coreOptions.fileIndexReadEnabled();
        this.fileIndexReadIgnoreUnknownType = coreOptions.fileIndexReadIgnoreUnknownType();
        this.ignoreCorruptFiles = coreOptions.scanIgnoreCorruptFile();
        this.ignoreLostFiles = coreOptions.scanIgnoreLostFile();
        this.rowTrackingEnabled = coreOptions.rowTrackingEnabled();
        this.nestedFieldEnabled = coreOptions.dataEvolutionNestedFieldEnabled();
        this.readRowType = rowType;
    }

    @Override
    public SplitRead<InternalRow> forceKeepDelete() {
        return this;
    }

    @Override
    public SplitRead<InternalRow> withIOManager(@Nullable IOManager ioManager) {
        return this;
    }

    @Override
    public SplitRead<InternalRow> withReadType(RowType readRowType) {
        if (!this.readRowType.equals(readRowType)) {
            formatReaderMappings.clear();
        }
        this.readRowType = readRowType;
        return this;
    }

    @Override
    public RawFileSplitRead withFilter(Predicate predicate) {
        if (predicate != null) {
            this.filters = splitAnd(predicate);
            if (rowTrackingEnabled) {
                // Row ids and sequence numbers may only be in the file meta, not in the file.
                List<Predicate> pushed =
                        excludePredicateReferencingFields(filters, ROW_TRACKING_FIELD_NAMES);
                this.hasResidualFilters = pushed.size() < filters.size();
                this.filters = pushed;
            }
        }
        return this;
    }

    @Override
    public SplitRead<InternalRow> withTopN(@Nullable TopN topN) {
        this.topN = topN;
        return this;
    }

    @Override
    public SplitRead<InternalRow> withLimit(@Nullable Long limit) {
        this.limit = limit;
        return this;
    }

    public RawFileSplitRead withFileFormatMetadataCache(@Nullable FileReadCache cache) {
        this.fileFormatMetadataCache = cache;
        return this;
    }

    @Override
    public SplitRead<InternalRow> withReadBatchSizer(ReadBatchSizer sizer) {
        this.readBatchSizer = sizer;
        return this;
    }

    @Override
    public RecordReader<InternalRow> createReader(Split s) throws IOException {
        if (s instanceof IndexedSplit) {
            return readRange((IndexedSplit) s);
        }
        if (s instanceof DataSplit) {
            DataSplit split = (DataSplit) s;
            return createReader(
                    split.partition(),
                    split.bucket(),
                    split.dataFiles(),
                    split.deletionFiles().orElse(null));
        } else {
            IncrementalSplit split = (IncrementalSplit) s;
            if (!split.beforeFiles().isEmpty()) {
                LOG.info("Ignore split before files: {}", split.beforeFiles());
            }
            return createReader(
                    split.partition(),
                    split.bucket(),
                    split.afterFiles(),
                    split.afterDeletionFiles());
        }
    }

    private FileRecordReader<InternalRow> readRange(IndexedSplit indexed) throws IOException {
        DataSplit split = indexed.dataSplit();
        checkArgument(
                !rowTrackingEnabled
                        && split.getClass() == DataSplit.class
                        && split.rawConvertible()
                        && !split.deletionFiles().isPresent()
                        && !split.isStreaming()
                        && split.dataFiles().size() == 1
                        && indexed.scores() == null
                        && indexed.rowRanges().size() == 1
                        && limit == null
                        && topN == null,
                "Expected one physical row range in an ordinary append file.");
        Range range = indexed.rowRanges().get(0);
        checkArgument(
                range.from >= 0
                        && range.from <= range.to
                        && range.to < split.rowCount()
                        && range.to < Integer.MAX_VALUE,
                "Invalid append file row range.");
        RoaringBitmap32 positions = RoaringBitmap32.bitmapOfRange(range.from, range.to + 1);
        return createFileReader(split, positions);
    }

    public RecordReader<InternalRow> createReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            List<DeletionFile> deletionFiles)
            throws IOException {
        return createReader(partition, bucket, files, createDvFactories(files, deletionFiles));
    }

    protected Map<String, IOExceptionSupplier<DeletionVector>> createDvFactories(
            List<DataFileMeta> files, @Nullable List<DeletionFile> deletionFiles) {
        DeletionVector.Factory dvFactory = DeletionVector.factory(fileIO, files, deletionFiles);
        Map<String, IOExceptionSupplier<DeletionVector>> dvFactories = new HashMap<>();
        for (DataFileMeta file : files) {
            dvFactories.put(file.fileName(), () -> dvFactory.create(file.fileName()).orElse(null));
        }
        return dvFactories;
    }

    public RecordReader<InternalRow> createReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable Map<String, IOExceptionSupplier<DeletionVector>> dvFactories)
            throws IOException {
        return createReader(
                partition,
                pathFactory.createDataFilePathFactory(partition, bucket),
                files,
                dvFactories);
    }

    protected RecordReader<InternalRow> createReader(
            BinaryRow partition,
            DataFilePathFactory dataFilePathFactory,
            List<DataFileMeta> files,
            @Nullable Map<String, IOExceptionSupplier<DeletionVector>> dvFactories)
            throws IOException {
        List<ReaderSupplier<InternalRow>> suppliers = new ArrayList<>();

        RowType outputRowType = readRowType;
        Builder formatReaderMappingBuilder =
                hasResidualFilters
                        ? createFormatReaderMappingBuilder(outputRowType, null, null)
                        : createFormatReaderMappingBuilder(outputRowType, topN, intLimit(limit));

        for (DataFileMeta file : files) {
            suppliers.add(
                    createFileReader(
                            partition,
                            dataFilePathFactory,
                            file,
                            formatReaderMappingBuilder,
                            outputRowType,
                            dvFactories,
                            null));
        }

        RecordReader<InternalRow> reader = ConcatRecordReader.create(suppliers);
        // Apply the final limit after deletion vectors when no later predicate can drop rows.
        if (topN == null && !hasResidualFilters && (filters == null || filters.isEmpty())) {
            return LimitRecordReader.limit(reader, limit);
        }
        return reader;
    }

    FileRecordReader<InternalRow> createFileReader(
            DataSplit dataSplit, RoaringBitmap32 selectedPositions) throws IOException {
        DataFileMeta dataFile = dataSplit.dataFiles().get(0);
        DeletionVector.Factory dvFactory =
                DeletionVector.factory(
                        fileIO, dataSplit.dataFiles(), dataSplit.deletionFiles().orElse(null));
        Map<String, IOExceptionSupplier<DeletionVector>> dvFactories = new HashMap<>();
        dvFactories.put(
                dataFile.fileName(), () -> dvFactory.create(dataFile.fileName()).orElse(null));
        DataFilePathFactory dataFilePathFactory =
                pathFactory.createDataFilePathFactory(dataSplit.partition(), dataSplit.bucket());
        RowType outputRowType = readRowType;
        return (FileRecordReader<InternalRow>)
                createFileReader(
                                dataSplit.partition(),
                                dataFilePathFactory,
                                dataFile,
                                // The caller has already selected the rows. Applying a regular
                                // TopN or limit before position filtering can drop hits.
                                createFormatReaderMappingBuilder(outputRowType, null, null),
                                outputRowType,
                                dvFactories,
                                selectedPositions)
                        .get();
    }

    private Builder createFormatReaderMappingBuilder(
            RowType outputRowType, @Nullable TopN pushDownTopN, @Nullable Integer pushDownLimit) {
        return new Builder(
                formatDiscover,
                outputRowType.getFields(),
                fieldsExtractor,
                filters,
                pushDownTopN,
                pushDownLimit,
                nestedFieldEnabled);
    }

    @Nullable
    private static Integer intLimit(@Nullable Long limit) {
        return limit != null && limit <= Integer.MAX_VALUE ? limit.intValue() : null;
    }

    protected TableSchema getDataSchema(DataFileMeta fileMeta) {
        long schemaId = fileMeta.schemaId();
        return schemaId == schema.id() ? schema : schemaManager.schema(schemaId);
    }

    @Nullable
    protected String getFileBranch(DataFileMeta fileMeta) {
        return null;
    }

    private ReaderSupplier<InternalRow> createFileReader(
            BinaryRow partition,
            DataFilePathFactory dataFilePathFactory,
            DataFileMeta file,
            Builder formatBuilder,
            RowType outputRowType,
            @Nullable Map<String, IOExceptionSupplier<DeletionVector>> dvFactories,
            @Nullable RoaringBitmap32 selectedPositions) {
        String formatIdentifier = DataFilePathFactory.formatIdentifier(file.fileName());

        FormatReaderMapping formatReaderMapping =
                formatReaderMappings.computeIfAbsent(
                        new FormatKey(file.schemaId(), formatIdentifier, null, getFileBranch(file)),
                        key -> formatBuilder.build(formatIdentifier, schema, getDataSchema(file)));

        IOExceptionSupplier<DeletionVector> dvFactory =
                dvFactories == null ? null : dvFactories.get(file.fileName());
        return () ->
                createFileReader(
                        partition,
                        file,
                        dataFilePathFactory,
                        formatReaderMapping,
                        outputRowType,
                        dvFactory,
                        selectedPositions);
    }

    private FileRecordReader<InternalRow> createFileReader(
            BinaryRow partition,
            DataFileMeta file,
            DataFilePathFactory dataFilePathFactory,
            FormatReaderMapping formatReaderMapping,
            RowType outputRowType,
            IOExceptionSupplier<DeletionVector> dvFactory,
            @Nullable RoaringBitmap32 selectedPositions)
            throws IOException {
        FileIndexResult fileIndexResult = null;
        DeletionVector deletionVector = dvFactory == null ? null : dvFactory.get();
        if (deletionVector != null && deletionVector.isRangeDeleted(0, file.rowCount())) {
            // Every row of the file is deleted, so there is nothing to read from it.
            return new EmptyFileRecordReader<>();
        }
        if (fileIndexReadEnabled) {
            fileIndexResult =
                    FileIndexEvaluator.evaluate(
                            fileIO,
                            formatReaderMapping.getDataSchema(),
                            formatReaderMapping.getDataFilters(),
                            formatReaderMapping.getTopN(),
                            formatReaderMapping.getLimit(),
                            dataFilePathFactory,
                            file,
                            deletionVector,
                            0L,
                            fileIndexReadIgnoreUnknownType);
            if (!fileIndexResult.remain()) {
                return new EmptyFileRecordReader<>();
            }
        }

        RoaringBitmap32 selection = null;
        if (fileIndexResult instanceof BitmapIndexResult) {
            selection = ((BitmapIndexResult) fileIndexResult).get();
        }
        if (selectedPositions != null) {
            selection =
                    selection == null
                            ? selectedPositions.clone()
                            : RoaringBitmap32.and(selection, selectedPositions);
            if (selection.isEmpty()) {
                return new EmptyFileRecordReader<>();
            }
        }

        // The format can use the intersection to prune pages. DataFileRecordReader applies
        // the same selection to exact physical positions and stops after the last match.
        FormatReaderContext formatReaderContext =
                new FormatReaderContext(
                        fileIO,
                        dataFilePathFactory.toPath(file),
                        file.fileSize(),
                        selection,
                        readBatchSizer,
                        fileFormatMetadataCache);
        if (rowTrackingEnabled) {
            formatReaderContext.withFallbackFields(
                    file.firstRowId() == null
                            ? Collections.singleton(SEQUENCE_NUMBER.name())
                            : ROW_TRACKING_FIELD_NAMES);
        }
        FileRecordReader<InternalRow> fileRecordReader =
                new DataFileRecordReader(
                        outputRowType,
                        formatReaderMapping.getReaderFactory(),
                        formatReaderContext,
                        ignoreCorruptFiles,
                        ignoreLostFiles,
                        formatReaderMapping.getIndexMapping(),
                        formatReaderMapping.getCastMapping(),
                        PartitionUtils.create(formatReaderMapping.getPartitionPair(), partition),
                        rowTrackingEnabled,
                        file.firstRowId(),
                        file.maxSequenceNumber(),
                        formatReaderMapping.getSystemFields());

        if (deletionVector != null && !deletionVector.isEmpty()) {
            return new ApplyDeletionVectorReader(fileRecordReader, deletionVector);
        }
        return fileRecordReader;
    }
}
