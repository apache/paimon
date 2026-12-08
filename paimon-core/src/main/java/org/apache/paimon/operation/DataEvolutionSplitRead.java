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
import org.apache.paimon.PartitionSettedRow;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.append.ForceSingleBatchReader;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.casting.CastFieldGetter;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.PartitionInfo;
import org.apache.paimon.deletionvectors.ApplyDeletionVectorReader;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.bitmap.ApplyBitmapIndexRecordReader;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FileMetadataCache;
import org.apache.paimon.format.FormatKey;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.IndexedSplitRecordReader;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataFileRecordReader;
import org.apache.paimon.io.FileIndexEvaluator;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.partition.PartitionUtils;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.DataEvolutionFileReader;
import org.apache.paimon.reader.EmptyFileRecordReader;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.FormatReaderMapping;
import org.apache.paimon.utils.FormatReaderMapping.Builder;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RoaringBitmap32;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

import static java.util.Collections.reverseOrder;
import static java.util.Comparator.comparingLong;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.predicate.PredicateBuilder.excludePredicateWithFields;
import static org.apache.paimon.predicate.PredicateBuilder.splitAnd;
import static org.apache.paimon.predicate.PredicateVisitor.collectFieldNames;
import static org.apache.paimon.table.SpecialFields.rowTypeWithRowTracking;
import static org.apache.paimon.types.BlobType.isBlobFileField;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.apache.paimon.utils.ListUtils.isNullOrEmpty;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * A union {@link SplitRead} to read multiple inner files to merge columns.
 *
 * <p>Filters can only be pushed down where they can not interfere with the column merging: a file
 * read without merging gets both the file index and the format level push down. Dropping rows in
 * only one of the merged readers of a group would break the positional alignment between them, so
 * an eligible merged group instead shares one selection across all its aligned field readers: the
 * rows of the bitmap file indexes, and the rows which may match according to the file metadata of
 * the files winning the filtered fields, see {@link #candidateRanges}. Other merged groups only use
 * the file index to skip the whole group.
 *
 * <p>Only a filter whose every field belongs to the read type is pushed down, see {@link
 * #readTypeFilters}, and only to the files that wrote those fields, see {@link #fileFilters}.
 *
 * <p>TODO: Optimize implementation of this class.
 */
public class DataEvolutionSplitRead implements SplitRead<InternalRow> {

    private static final Logger LOG = LoggerFactory.getLogger(DataEvolutionSplitRead.class);

    private static final String ROW_SIDECAR_FORMAT = "row";

    /** Minimum share of a file's rows that a contiguous deletion span must cover to prune it. */
    private static final double DATA_FILE_DV_MIN_DELETED_RATIO = 0.5d;

    private final FileIO fileIO;
    private final TableSchema schema;
    private final FileFormatDiscover formatDiscover;
    private final FileStorePathFactory pathFactory;
    private final Map<FormatKey, FormatReaderMapping> formatReaderMappings;
    // Kept apart from formatReaderMappings: the single file path pushes per file filters into the
    // mapping, so it must not share entries with the merge path, which pushes none.
    private final Map<SingleFileKey, FormatReaderMapping> singleFileReaderMappings;
    // Mappings computing candidate rows of a merged group, they carry the filters as well.
    private final Map<SingleFileKey, FormatReaderMapping> candidateReaderMappings;
    private final Function<Long, TableSchema> schemaFetcher;
    private final CoreOptions coreOptions;
    private final boolean fileIndexReadEnabled;
    private final boolean statsPushDownEnabled;

    protected RowType readRowType;
    @Nullable private List<Predicate> filters;
    @Nullable private ReadBatchSizer readBatchSizer;
    private boolean keepBlobPlaceholders;

    public DataEvolutionSplitRead(
            FileIO fileIO,
            SchemaManager schemaManager,
            TableSchema schema,
            RowType rowType,
            CoreOptions coreOptions,
            FileStorePathFactory pathFactory) {
        this.fileIO = fileIO;
        final Map<Long, TableSchema> cache = new HashMap<>();
        this.schemaFetcher =
                schemaId -> cache.computeIfAbsent(schemaId, key -> schemaManager.schema(schemaId));
        this.schema = schema;
        this.formatDiscover = FileFormatDiscover.of(coreOptions);
        this.coreOptions = coreOptions;
        this.pathFactory = pathFactory;
        this.formatReaderMappings = new HashMap<>();
        this.singleFileReaderMappings = new HashMap<>();
        this.candidateReaderMappings = new HashMap<>();
        this.fileIndexReadEnabled = coreOptions.fileIndexReadEnabled();
        this.statsPushDownEnabled = coreOptions.dataEvolutionMergedReadStatsPushdownEnabled();
        this.readRowType = rowType;
    }

    @Override
    public SplitRead<InternalRow> forceKeepDelete() {
        return this;
    }

    /** Keeps unresolved placeholders when compacting only a prefix of blob versions. */
    public DataEvolutionSplitRead withKeepBlobPlaceholders() {
        this.keepBlobPlaceholders = true;
        return this;
    }

    @Override
    public SplitRead<InternalRow> withIOManager(@Nullable IOManager ioManager) {
        return this;
    }

    @Override
    public SplitRead<InternalRow> withReadType(RowType readRowType) {
        this.readRowType = readRowType;
        return this;
    }

    @Override
    public SplitRead<InternalRow> withFilter(@Nullable Predicate predicate) {
        if (predicate != null) {
            this.filters = pushDownFilters(splitAnd(predicate));
            // the single file mappings carry the filters they were built with, and a read can be
            // reconfigured after it created readers, see AppendTableRead#innerWithFilter
            singleFileReaderMappings.clear();
            candidateReaderMappings.clear();
        }
        return this;
    }

    @Override
    public SplitRead<InternalRow> withReadBatchSizer(ReadBatchSizer sizer) {
        this.readBatchSizer = sizer;
        return this;
    }

    /**
     * Row tracking fields are assigned from the manifest entry instead of being read from the file,
     * and data evolution may reassign row ids, so a physical copy in the file can be stale. Never
     * push them down.
     */
    private static List<Predicate> pushDownFilters(List<Predicate> filters) {
        return filters.stream()
                .filter(
                        filter ->
                                collectFieldNames(filter).stream()
                                        .noneMatch(SpecialFields::isSystemField))
                .collect(Collectors.toList());
    }

    @Override
    public RecordReader<InternalRow> createReader(Split split) throws IOException {
        if (split instanceof DataSplit) {
            return createReader((DataSplit) split);
        } else {
            return createReader((IndexedSplit) split);
        }
    }

    private RecordReader<InternalRow> createReader(DataSplit dataSplit) throws IOException {
        return createReader(dataSplit, null, this.readRowType);
    }

    private RecordReader<InternalRow> createReader(
            DataSplit dataSplit, List<Range> rowRanges, RowType outputRowType) throws IOException {
        // Partition values belong to the split and may be absent from every physical file.
        // Plan and merge only data columns, then restore partitions in the requested order.
        Pair<Pair<int[], RowType>, List<DataField>> partitionMapping =
                PartitionUtils.getPartitionMapping2fieldsWithoutPartition(
                        schema.partitionKeys(),
                        outputRowType.getFields(),
                        schema.logicalPartitionType());
        RowType readRowType = new RowType(partitionMapping.getRight());
        List<DataFileMeta> files = dataSplit.dataFiles();

        List<DeletionFile> deletionFiles = dataSplit.deletionFiles().orElse(null);
        DeletionVector.Factory deletionVectorFactory =
                deletionFiles == null || deletionFiles.stream().allMatch(Objects::isNull)
                        ? null
                        : DeletionVector.factory(fileIO, files, deletionFiles);

        BinaryRow partition = dataSplit.partition();
        DataFilePathFactory dataFilePathFactory =
                pathFactory.createDataFilePathFactory(partition, dataSplit.bucket());
        List<ReaderSupplier<InternalRow>> suppliers = new ArrayList<>();

        // the suppliers below run lazily, so take the filters now, the same way the read type is
        // already taken by the caller
        List<Predicate> filters = readTypeFilters(this.filters, outputRowType);

        List<List<DataFileMeta>> splitByRowId = mergeRangesAndSort(files);
        for (List<DataFileMeta> needMergeFiles : splitByRowId) {
            if (needMergeFiles.size() == 1 || readRowType.getFields().isEmpty()) {
                // No need to merge fields, just create a single file reader
                suppliers.add(
                        () -> {
                            DataFileMeta file = needMergeFiles.get(0);
                            FileIndexResult fileIndexResult =
                                    evaluateFileIndex(filters, file, dataFilePathFactory);
                            if (fileIndexResult != null && !fileIndexResult.remain()) {
                                return new EmptyFileRecordReader<>();
                            }
                            if (isSelectionEmpty(file, rowRanges, fileIndexResult)) {
                                return new EmptyFileRecordReader<>();
                            }
                            DeletionVectorWithRange deletionVector =
                                    readDeletionVector(needMergeFiles, deletionVectorFactory);
                            if (fileIndexResult != null
                                    && deletionVector != null
                                    && !deletionVector.deletionVector.isEmpty()) {
                                fileIndexResult =
                                        FileIndexEvaluator.intersectDeletionVector(
                                                fileIndexResult,
                                                file,
                                                deletionVector.deletionVector,
                                                deletionVectorOffset(
                                                        file.nonNullRowIdRange(),
                                                        rowRanges,
                                                        deletionVector));
                                if (!fileIndexResult.remain()) {
                                    return new EmptyFileRecordReader<>();
                                }
                            }
                            return createFileReader(
                                    partition,
                                    dataFilePathFactory,
                                    file,
                                    filters,
                                    rowRanges,
                                    readRowType,
                                    deletionVector,
                                    fileIndexResult);
                        });

            } else {
                suppliers.add(
                        () -> {
                            // Reject the group using only file indexes before opening its DV.
                            // This keeps the common selective path free of a DV sidecar read.
                            List<FileIndexResultEntry> fileIndexResults =
                                    evaluateFileIndexes(
                                            filters, needMergeFiles, dataFilePathFactory);
                            if (fileIndexResults.stream()
                                    .anyMatch(entry -> !entry.result.remain())) {
                                return new EmptyFileRecordReader<>();
                            }
                            BitmapIndexResult groupSelection =
                                    buildGroupSelection(needMergeFiles, fileIndexResults);
                            if (isSelectionEmpty(
                                    needMergeFiles.get(0), rowRanges, groupSelection)) {
                                return new EmptyFileRecordReader<>();
                            }
                            DeletionVectorWithRange deletionVector =
                                    readDeletionVector(needMergeFiles, deletionVectorFactory);
                            if (deletionVector != null
                                    && !deletionVector.deletionVector.isEmpty()) {
                                fileIndexResults =
                                        intersectFileIndexResults(
                                                fileIndexResults, rowRanges, deletionVector);
                                if (fileIndexResults == null) {
                                    return new EmptyFileRecordReader<>();
                                }
                                groupSelection =
                                        buildGroupSelection(needMergeFiles, fileIndexResults);
                            }
                            FileMetadataCache metadataCache = new FileMetadataCache();
                            List<Range> candidates =
                                    candidateRanges(
                                            filters,
                                            needMergeFiles,
                                            dataFilePathFactory,
                                            metadataCache);
                            // Candidates restrict the group selection, which every file of the
                            // group reads.
                            if (candidates != null) {
                                if (candidates.isEmpty()) {
                                    return new EmptyFileRecordReader<>();
                                }
                                groupSelection =
                                        restrictToCandidates(
                                                groupSelection, needMergeFiles.get(0), candidates);
                                if (isSelectionEmpty(
                                        needMergeFiles.get(0), rowRanges, groupSelection)) {
                                    return new EmptyFileRecordReader<>();
                                }
                            }
                            return createUnionReader(
                                    needMergeFiles,
                                    partition,
                                    dataFilePathFactory,
                                    rowRanges,
                                    readRowType,
                                    deletionVector,
                                    groupSelection,
                                    metadataCache);
                        });
            }
        }

        RecordReader<InternalRow> reader = ConcatRecordReader.create(suppliers);
        PartitionInfo partitionInfo = PartitionUtils.create(partitionMapping.getLeft(), partition);
        if (partitionInfo != null) {
            PartitionSettedRow partitionRow = PartitionSettedRow.from(partitionInfo);
            return reader.transform(partitionRow::replaceRow);
        }
        return reader;
    }

    private RecordReader<InternalRow> createReader(IndexedSplit indexedSplit) throws IOException {
        DataSplit dataSplit = indexedSplit.dataSplit();
        List<Range> rowRanges = indexedSplit.rowRanges();
        IndexedSplitRecordReader.Info info =
                IndexedSplitRecordReader.readInfo(this.readRowType, indexedSplit);
        return new IndexedSplitRecordReader(
                createReader(dataSplit, rowRanges, info.actualReadType), info);
    }

    private RecordReader<InternalRow> createUnionReader(
            List<DataFileMeta> needMergeFiles,
            BinaryRow partition,
            DataFilePathFactory dataFilePathFactory,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable BitmapIndexResult groupSelection,
            @Nullable FileMetadataCache metadataCache)
            throws IOException {
        Range groupRowRange = groupRowRangeWithoutNormalFile(needMergeFiles);
        // Without a normal file an unread blob bunch would take the group's row-tracking fields
        // and open a blob file with a read type holding no blob field.
        List<DataFileMeta> bunchFiles =
                groupRowRange == null
                        ? needMergeFiles
                        : dropUnreadBlobFiles(needMergeFiles, readRowType);
        List<DataEvolutionVectorReadPlanner.ReadRange> vectorRanges =
                DataEvolutionVectorReadPlanner.plan(
                        needMergeFiles,
                        readRowType,
                        file ->
                                schemaFetcher
                                        .apply(file.schemaId())
                                        .dataFileSchema(file.writeCols())
                                        .logicalRowType(),
                        rowRanges);
        if (vectorRanges != null) {
            List<FieldBunch> nonVectorBunches =
                    splitFieldBunches(
                            bunchFiles.stream()
                                    .filter(file -> !isVectorStoreFile(file.fileName()))
                                    .collect(Collectors.toList()),
                            file -> schemaFetcher.apply(file.schemaId()).logicalRowType(),
                            rowRanges != null,
                            groupRowRange);
            List<Range> selectedRanges = Range.sortAndMergeOverlap(rowRanges, true);
            List<ReaderSupplier<InternalRow>> suppliers = new ArrayList<>();
            for (DataEvolutionVectorReadPlanner.ReadRange vectorRange : vectorRanges) {
                List<Range> ranges = Collections.singletonList(vectorRange.range);
                if (rowRanges != null) {
                    ranges = Range.and(ranges, selectedRanges);
                }
                if (ranges.isEmpty()) {
                    continue;
                }
                // Union readers have fixed field offsets. Apply the same selection to every
                // column reader so their rows remain aligned when a vector provider changes.
                List<Range> readRanges = ranges;
                List<FieldBunch> bunches = new ArrayList<>(nonVectorBunches);
                // Providers are newest-first within this range. Keep fields from the same
                // physical file together so the column planner opens that file only once.
                vectorRange.files.forEach(file -> bunches.add(new DataBunch(file)));
                if (bunches.isEmpty()) {
                    // No file supplies a projected field here, and the group's blob files are not
                    // projected. Emit the row ids with NULL fields without opening any file.
                    suppliers.add(() -> new RowIdRangesReader(readRanges, readRowType));
                    continue;
                }
                suppliers.add(
                        () ->
                                createUnionReader(
                                        bunches,
                                        needMergeFiles,
                                        partition,
                                        dataFilePathFactory,
                                        readRanges,
                                        readRowType,
                                        deletionVector,
                                        null,
                                        null));
            }
            return ConcatRecordReader.create(suppliers);
        }

        List<FieldBunch> fieldsFiles =
                splitFieldBunches(
                        bunchFiles,
                        file -> {
                            checkArgument(
                                    isBlobFile(file.fileName())
                                            || isVectorStoreFile(file.fileName()),
                                    "Only blob/vector-store files need to call this method.");
                            return schemaFetcher.apply(file.schemaId()).logicalRowType();
                        },
                        rowRanges != null,
                        groupRowRange);

        return createUnionReader(
                fieldsFiles,
                needMergeFiles,
                partition,
                dataFilePathFactory,
                rowRanges,
                readRowType,
                deletionVector,
                groupSelection,
                metadataCache);
    }

    private RecordReader<InternalRow> createUnionReader(
            List<FieldBunch> fieldsFiles,
            List<DataFileMeta> needMergeFiles,
            BinaryRow partition,
            DataFilePathFactory dataFilePathFactory,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable BitmapIndexResult groupSelection,
            @Nullable FileMetadataCache metadataCache)
            throws IOException {

        long rowCount = fieldsFiles.get(0).rowCount();
        long firstRowId = bunchFirstRowId(fieldsFiles.get(0));

        if (rowRanges == null) {
            for (FieldBunch bunch : fieldsFiles) {
                checkArgument(
                        bunch.rowCount() == rowCount,
                        "All files in a field merge split should have the same row count.");
                checkArgument(
                        bunchFirstRowId(bunch) == firstRowId,
                        "All files in a field merge split should have the same first row id and could not be null.");
            }
        }

        boolean nestedFieldEnabled = nestedFieldEnabledFor(needMergeFiles);
        Builder formatBuilder = formatBuilder(readRowType, null, nestedFieldEnabled);
        // Resolve each bunch's physically-provided (row-tracked) row type, then delegate all no-IO
        // layout planning to DataEvolutionReadPlanner; this class only resolves schemas and builds
        // readers.
        int numBunches = fieldsFiles.size();
        RecordReader<InternalRow>[] fileRecordReaders = new RecordReader[numBunches];

        TableSchema[] bunchDataSchemas = new TableSchema[numBunches];
        List<RowType> bunchAvailTypes = new ArrayList<>(numBunches);
        for (int i = 0; i < numBunches; i++) {
            DataFileMeta first = fieldsFiles.get(i).files().get(0);
            bunchDataSchemas[i] =
                    schemaFetcher.apply(first.schemaId()).dataFileSchema(first.writeCols());
            bunchAvailTypes.add(rowTypeWithRowTracking(bunchDataSchemas[i].logicalRowType()));
        }
        DataEvolutionReadPlanner.DataEvolutionReadPlan plan =
                new DataEvolutionReadPlanner(readRowType, bunchAvailTypes, nestedFieldEnabled)
                        .plan();
        if (plan.bunchReadFields.stream().allMatch(List::isEmpty)) {
            // For example, a newly added vector column may cover only part of the normal file's
            // row range. Projecting only that column leaves no fields to merge in uncovered ranges,
            // but the selected rows must still be emitted.
            // Read one bunch and let schema evolution fill the missing fields with NULL.
            return createMissingFieldsReader(
                    partition,
                    fieldsFiles.get(0),
                    bunchDataSchemas[0],
                    dataFilePathFactory,
                    nestedFieldEnabled,
                    rowRanges,
                    readRowType,
                    deletionVector,
                    groupSelection,
                    metadataCache);
        }

        // Build the per-bunch readers from the planned partial read row types.
        for (int i = 0; i < numBunches; i++) {
            List<DataField> readFields = plan.bunchReadFields.get(i);
            if (readFields.isEmpty()) {
                fileRecordReaders[i] = null;
                continue;
            }
            FieldBunch bunch = fieldsFiles.get(i);
            DataFileMeta firstFile = bunch.files().get(0);
            FileReadTarget readTarget =
                    readTarget(
                            firstFile,
                            dataFilePathFactory,
                            rowRanges,
                            groupSelection,
                            deletionVector);
            String formatIdentifier = readTarget.formatIdentifier;
            Builder targetFormatBuilder =
                    readTarget.isPositionalRowFormat()
                            ? positionalRowFormatBuilder(readRowType, null, nestedFieldEnabled)
                            : formatBuilder;
            long schemaId = firstFile.schemaId();
            TableSchema dataSchema = bunchDataSchemas[i];
            RowType partialReadRowType = new RowType(readFields);
            List<String> cacheKey =
                    readerCacheKey(readFields, dataSchema.fields(), nestedFieldEnabled);
            FormatReaderMapping formatReaderMapping =
                    formatReaderMappings.computeIfAbsent(
                            new FormatKey(schemaId, formatIdentifier, cacheKey),
                            key ->
                                    targetFormatBuilder.build(
                                            formatIdentifier,
                                            schema,
                                            dataSchema,
                                            readFields,
                                            false));
            fileRecordReaders[i] =
                    new ForceSingleBatchReader(
                            createFieldBunchReader(
                                    partition,
                                    bunch,
                                    dataFilePathFactory,
                                    formatReaderMapping,
                                    readTarget,
                                    rowRanges,
                                    partialReadRowType,
                                    deletionVector,
                                    groupSelection,
                                    metadataCache));
        }

        return nestedFieldEnabled
                ? new DataEvolutionFileReader(
                        plan.rowOffsets, plan.fieldOffsets, fileRecordReaders, plan.nested)
                : new DataEvolutionFileReader(
                        plan.rowOffsets, plan.fieldOffsets, fileRecordReaders);
    }

    private RecordReader<InternalRow> createMissingFieldsReader(
            BinaryRow partition,
            FieldBunch bunch,
            TableSchema dataSchema,
            DataFilePathFactory dataFilePathFactory,
            boolean nestedFieldEnabled,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable BitmapIndexResult groupSelection,
            @Nullable FileMetadataCache metadataCache)
            throws IOException {
        DataFileMeta firstFile = bunch.files().get(0);
        FileReadTarget readTarget =
                readTarget(
                        firstFile, dataFilePathFactory, rowRanges, groupSelection, deletionVector);
        Builder formatBuilder =
                readTarget.isPositionalRowFormat()
                        ? positionalRowFormatBuilder(readRowType, null, nestedFieldEnabled)
                        : formatBuilder(readRowType, null, nestedFieldEnabled);
        // Use the physical schema: the full table schema may declare columns this file never wrote.
        FormatReaderMapping mapping =
                formatBuilder.build(
                        readTarget.formatIdentifier,
                        schema,
                        dataSchema,
                        readRowType.getFields(),
                        false);
        return createFieldBunchReader(
                partition,
                bunch,
                dataFilePathFactory,
                mapping,
                readTarget,
                rowRanges,
                readRowType,
                deletionVector,
                groupSelection,
                metadataCache);
    }

    private boolean nestedFieldEnabledFor(List<DataFileMeta> files) {
        if (coreOptions.dataEvolutionNestedFieldEnabled()) {
            return true;
        }
        for (DataFileMeta file : files) {
            TableSchema fileSchema = schemaFetcher.apply(file.schemaId());
            if (new CoreOptions(fileSchema.options()).dataEvolutionNestedFieldEnabled()) {
                return true;
            }
        }
        return false;
    }

    /**
     * A cache key describing both the exact (possibly partially nested) fields requested from one
     * bunch and the projected data schema it physically provides. Both affect schema-evolution
     * casts, so two bunches reading the same projected shape from different sibling files must not
     * share a mapping.
     *
     * <p>Deliberately not {@link RowType#collectLeafPaths(RowType)}: that describes a written type
     * relative to the schema it was written against and therefore enforces the write-side
     * restrictions (at most one level of partial nesting, no dotted names). A read type is not
     * bound by those — it may be pruned arbitrarily deep by the engine, and it may be *wider* than
     * the file's own schema after a nested {@code ADD COLUMN}.
     */
    private static List<String> readerCacheKey(
            List<DataField> readFields, List<DataField> dataFields, boolean nestedFieldEnabled) {
        List<String> key = new ArrayList<>(readFields.size() + dataFields.size() + 3);
        key.add("nested=" + nestedFieldEnabled);
        appendFieldsKey("read", readFields, key);
        appendFieldsKey("data", dataFields, key);
        return key;
    }

    private static void appendFieldsKey(String prefix, List<DataField> fields, List<String> key) {
        key.add(prefix);
        for (DataField field : fields) {
            StringBuilder builder = new StringBuilder();
            appendFieldKey(field, builder);
            key.add(builder.toString());
        }
    }

    private static void appendFieldKey(DataField field, StringBuilder builder) {
        builder.append(field.id());
        if (field.type() instanceof RowType) {
            builder.append('<');
            for (DataField sub : ((RowType) field.type()).getFields()) {
                appendFieldKey(sub, builder);
                builder.append(',');
            }
            builder.append('>');
        }
    }

    private RecordReader<InternalRow> createFieldBunchReader(
            BinaryRow partition,
            FieldBunch bunch,
            DataFilePathFactory dataFilePathFactory,
            FormatReaderMapping formatReaderMapping,
            FileReadTarget readTarget,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable BitmapIndexResult groupSelection,
            @Nullable FileMetadataCache metadataCache)
            throws IOException {
        if (bunch instanceof DataBunch) {
            // for data bunch, directly read the single file
            return createFileReader(
                    partition,
                    bunch.files().get(0),
                    formatReaderMapping,
                    rowRanges,
                    readRowType,
                    readTarget,
                    deletionVector,
                    groupSelection,
                    metadataCache);
        } else if (bunch instanceof VectorFileBunch) {
            // for vector bunch, sequential read all data files and concat them
            return sequentialReadFiles(
                    bunch.files(),
                    partition,
                    dataFilePathFactory,
                    formatReaderMapping,
                    rowRanges,
                    deletionVector,
                    groupSelection);
        } else if (bunch instanceof BlobFileBunch) {
            // for blob bunch, fallback on placeholders
            BlobFileBunch blobBunch = (BlobFileBunch) bunch;
            int blobIndex = findBlobFieldIndex(readRowType);
            checkArgument(blobIndex >= 0, "Blob bunch read type should contain a blob field.");
            return new BlobFallbackRecordReader(
                    bunch.files(),
                    file ->
                            createFileReader(
                                    partition,
                                    file,
                                    dataFilePathFactory,
                                    formatReaderMapping,
                                    rowRanges,
                                    readRowType,
                                    deletionVector),
                    (reader, range) ->
                            applyDeletionVector(reader, range, rowRanges, deletionVector),
                    blobBunch.logicalRange(),
                    rowRanges,
                    readRowType,
                    blobIndex,
                    keepBlobPlaceholders);
        } else {
            throw new UnsupportedOperationException("Unsupported bunch type: " + bunch);
        }
    }

    private RecordReader<InternalRow> sequentialReadFiles(
            List<DataFileMeta> files,
            BinaryRow partition,
            DataFilePathFactory dataFilePathFactory,
            FormatReaderMapping formatReaderMapping,
            List<Range> rowRanges,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable BitmapIndexResult groupSelection)
            throws IOException {
        List<ReaderSupplier<InternalRow>> readerSuppliers = new ArrayList<>();
        for (DataFileMeta file : files) {
            readerSuppliers.add(
                    () -> {
                        RoaringBitmap32 selection = fileSelection(file, rowRanges, groupSelection);
                        return createFileReader(
                                partition,
                                file,
                                formatReaderMapping,
                                rowRanges,
                                readRowType,
                                new FileReadTarget(
                                        DataFilePathFactory.formatIdentifier(file.fileName()),
                                        dataFilePathFactory.toPath(file),
                                        file.fileSize(),
                                        selection),
                                deletionVector,
                                groupSelection,
                                null);
                    });
        }
        return ConcatRecordReader.create(readerSuppliers);
    }

    private static int findBlobFieldIndex(RowType rowType) {
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            if (isBlobFileField(rowType.getTypeAt(i))) {
                return i;
            }
        }
        return -1;
    }

    private FileRecordReader<InternalRow> createFileReader(
            BinaryRow partition,
            DataFilePathFactory dataFilePathFactory,
            DataFileMeta file,
            @Nullable List<Predicate> filters,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector)
            throws IOException {
        return createFileReader(
                partition,
                dataFilePathFactory,
                file,
                filters,
                rowRanges,
                readRowType,
                deletionVector,
                null);
    }

    private FileRecordReader<InternalRow> createFileReader(
            BinaryRow partition,
            DataFilePathFactory dataFilePathFactory,
            DataFileMeta file,
            @Nullable List<Predicate> filters,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable FileIndexResult precomputedFileIndexResult)
            throws IOException {
        long schemaId = file.schemaId();
        TableSchema fileSchema = schemaId == schema.id() ? schema : schemaFetcher.apply(schemaId);
        TableSchema physicalDataSchema = fileSchema.dataFileSchema(file.writeCols());
        boolean nestedFieldEnabled = nestedFieldEnabledFor(Collections.singletonList(file));

        // no column merge here, so the filters this file can answer reach both the file index and
        // the format reader
        List<Predicate> fileFilters = fileFilters(filters, file);
        FileIndexResult fileIndexResult = precomputedFileIndexResult;
        if (fileIndexResult == null && fileIndexReadEnabled) {
            DeletionVector dv = deletionVector == null ? null : deletionVector.deletionVector;
            long fileOffset =
                    dv == null || dv.isEmpty()
                            ? 0L
                            : deletionVectorOffset(
                                    file.nonNullRowIdRange(), rowRanges, deletionVector);
            fileIndexResult =
                    FileIndexEvaluator.evaluate(
                            fileIO,
                            physicalDataSchema,
                            devolveFilters(fileFilters, physicalDataSchema),
                            null,
                            null,
                            dataFilePathFactory,
                            file,
                            dv,
                            fileOffset,
                            coreOptions.fileIndexReadIgnoreUnknownType());
            if (!fileIndexResult.remain()) {
                return new EmptyFileRecordReader<>();
            }
        }

        FileReadTarget readTarget =
                readTarget(file, dataFilePathFactory, rowRanges, fileIndexResult, deletionVector);
        String formatIdentifier = readTarget.formatIdentifier;
        boolean positionalRowFormat = readTarget.isPositionalRowFormat();
        Builder targetFormatBuilder =
                positionalRowFormat
                        ? positionalRowFormatBuilder(readRowType, fileFilters, nestedFieldEnabled)
                        : formatBuilder(readRowType, fileFilters, nestedFieldEnabled);
        TableSchema readerDataSchema = positionalRowFormat ? physicalDataSchema : fileSchema;
        FormatReaderMapping formatReaderMapping =
                singleFileReaderMappings.computeIfAbsent(
                        new SingleFileKey(
                                schemaId,
                                formatIdentifier,
                                file.writeCols(),
                                readRowType,
                                nestedFieldEnabled),
                        key ->
                                targetFormatBuilder.build(
                                        formatIdentifier, schema, readerDataSchema));

        return createFileReader(
                partition,
                file,
                formatReaderMapping,
                rowRanges,
                readRowType,
                readTarget,
                deletionVector,
                fileIndexResult,
                null);
    }

    private FileRecordReader<InternalRow> createFileReader(
            BinaryRow partition,
            DataFileMeta file,
            DataFilePathFactory dataFilePathFactory,
            FormatReaderMapping formatReaderMapping,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector)
            throws IOException {
        return createFileReader(
                partition,
                file,
                dataFilePathFactory,
                formatReaderMapping,
                rowRanges,
                readRowType,
                deletionVector,
                null,
                null);
    }

    private FileRecordReader<InternalRow> createFileReader(
            BinaryRow partition,
            DataFileMeta file,
            DataFilePathFactory dataFilePathFactory,
            FormatReaderMapping formatReaderMapping,
            List<Range> rowRanges,
            RowType readRowType,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable BitmapIndexResult groupSelection,
            @Nullable FileMetadataCache metadataCache)
            throws IOException {
        return createFileReader(
                partition,
                file,
                formatReaderMapping,
                rowRanges,
                readRowType,
                readTarget(file, dataFilePathFactory, rowRanges, groupSelection, deletionVector),
                deletionVector,
                groupSelection,
                metadataCache);
    }

    private FileRecordReader<InternalRow> createFileReader(
            BinaryRow partition,
            DataFileMeta file,
            FormatReaderMapping formatReaderMapping,
            List<Range> rowRanges,
            RowType readRowType,
            FileReadTarget readTarget,
            @Nullable DeletionVectorWithRange deletionVector,
            @Nullable FileIndexResult fileIndexResult,
            @Nullable FileMetadataCache metadataCache)
            throws IOException {
        RoaringBitmap32 selection = readTarget.selection;
        BitmapIndexResult bitmapIndexResult =
                fileIndexResult instanceof BitmapIndexResult
                        ? (BitmapIndexResult) fileIndexResult
                        : null;
        if (selection != null && selection.isEmpty()) {
            // With data-evolution.data-file-dv-pushdown.enabled, a fully deleted file whose
            // deletions form one contiguous span yields an empty selection here. Otherwise
            // data-file targets never include DV-only filtering, so a fully deleted file still
            // reaches applyDeletionVector below.
            return new EmptyFileRecordReader<>();
        }

        FormatReaderContext formatReaderContext =
                new FormatReaderContext(
                        fileIO,
                        readTarget.path,
                        readTarget.fileSize,
                        selection,
                        readBatchSizer,
                        metadataCache);
        if (file.firstRowId() != null) {
            formatReaderContext.withFallbackFields(SpecialFields.ROW_TRACKING_FIELD_NAMES);
        }
        FileRecordReader<InternalRow> fileRecordReader =
                new DataFileRecordReader(
                        readRowType,
                        formatReaderMapping.getReaderFactory(),
                        formatReaderContext,
                        coreOptions.scanIgnoreCorruptFile(),
                        coreOptions.scanIgnoreLostFile(),
                        formatReaderMapping.getIndexMapping(),
                        trackingCastMapping(readTarget, formatReaderMapping),
                        PartitionUtils.create(formatReaderMapping.getPartitionPair(), partition),
                        true,
                        file.firstRowId(),
                        file.maxSequenceNumber(),
                        formatReaderMapping.getSystemFields());

        if (bitmapIndexResult != null) {
            fileRecordReader =
                    new ApplyBitmapIndexRecordReader(fileRecordReader, bitmapIndexResult);
        }

        return applyDeletionVector(
                fileRecordReader, file.nonNullRowIdRange(), rowRanges, deletionVector);
    }

    @Nullable
    private CastFieldGetter[] trackingCastMapping(
            FileReadTarget target, FormatReaderMapping mapping) {
        CastFieldGetter[] casts = mapping.getCastMapping();
        if (!target.isPositionalRowFormat()
                || casts == null
                || mapping.getSystemFields().isEmpty()) {
            return casts;
        }
        // The physical schema omits tracking fields, but DataFileRecordReader supplies them
        // before casting. Preserve those values without changing the cached cast mapping.
        CastFieldGetter[] result = casts.clone();
        for (DataField field :
                new DataField[] {SpecialFields.ROW_ID, SpecialFields.SEQUENCE_NUMBER}) {
            Integer index = mapping.getSystemFields().get(field.name());
            if (index != null) {
                result[index] =
                        new CastFieldGetter(
                                InternalRowUtils.createNullCheckingFieldGetter(field.type(), index),
                                CastExecutors.identityCastExecutor(),
                                field.name());
            }
        }
        return result;
    }

    private FileRecordReader<InternalRow> applyDeletionVector(
            FileRecordReader<InternalRow> reader,
            Range readerRange,
            List<Range> rowRanges,
            @Nullable DeletionVectorWithRange deletionVector) {
        if (deletionVector == null || deletionVector.deletionVector.isEmpty()) {
            return reader;
        }

        return new ApplyDeletionVectorReader(
                reader,
                deletionVector.deletionVector,
                // Convert anchor-range DV positions to this reader's local returned positions.
                deletionVectorOffset(readerRange, rowRanges, deletionVector));
    }

    private long deletionVectorOffset(
            Range readerRange, List<Range> rowRanges, DeletionVectorWithRange deletionVector) {
        checkArgument(
                selectedRangesContainedByDeletionVector(
                        readerRange, rowRanges, deletionVector.range),
                "Deletion vector range %s should contain selected ranges %s of reader range %s.",
                deletionVector.range,
                rowRanges,
                readerRange);
        return readerRange.from - deletionVector.range.from;
    }

    private boolean selectedRangesContainedByDeletionVector(
            Range readerRange, List<Range> rowRanges, Range deletionVectorRange) {
        if (rowRanges == null) {
            return deletionVectorRange.from <= readerRange.from
                    && deletionVectorRange.to >= readerRange.to;
        }
        for (Range rowRange : rowRanges) {
            Range selectedRange = Range.intersection(readerRange, rowRange);
            if (selectedRange != null
                    && (deletionVectorRange.from > selectedRange.from
                            || deletionVectorRange.to < selectedRange.to)) {
                return false;
            }
        }
        return true;
    }

    @Nullable
    private FileIndexResult evaluateFileIndex(
            @Nullable List<Predicate> filters,
            DataFileMeta file,
            DataFilePathFactory dataFilePathFactory)
            throws IOException {
        if (!fileIndexReadEnabled) {
            return null;
        }

        long schemaId = file.schemaId();
        TableSchema dataSchema = schemaId == schema.id() ? schema : schemaFetcher.apply(schemaId);
        List<Predicate> fileFilters = fileFilters(filters, file);
        return FileIndexEvaluator.evaluate(
                fileIO,
                dataSchema,
                devolveFilters(fileFilters, dataSchema),
                null,
                null,
                dataFilePathFactory,
                file,
                null,
                0L,
                coreOptions.fileIndexReadIgnoreUnknownType());
    }

    /**
     * Evaluates each applicable file index once for the winning fields of a merged row-id group.
     *
     * <p>Only normal data files are considered. Blob and vector-store files can cover only a subset
     * of the group range, so their indexes cannot prove that the whole group has no match. Files
     * are visited newest first; only the fields a file wins may veto, see {@link #winningFieldIds},
     * so an older copy of an overwritten field can not. The returned results are retained so a
     * later deletion-vector pass can intersect them without reopening file-index sidecars.
     */
    private List<FileIndexResultEntry> evaluateFileIndexes(
            @Nullable List<Predicate> filters,
            List<DataFileMeta> files,
            DataFilePathFactory pathFactory)
            throws IOException {
        if (!fileIndexReadEnabled || isNullOrEmpty(filters)) {
            return Collections.emptyList();
        }

        List<FileIndexResultEntry> results = new ArrayList<>();
        for (Pair<DataFileMeta, Set<Integer>> winning : winningFieldIds(files)) {
            DataFileMeta file = winning.getKey();
            TableSchema dataSchema =
                    schemaFetcher.apply(file.schemaId()).dataFileSchema(file.writeCols());
            // columns this file wrote but a newer file already won: their values here are stale
            Set<String> overwrittenCols = new HashSet<>();
            for (DataField field : dataSchema.fields()) {
                if (!winning.getValue().contains(field.id())) {
                    overwrittenCols.add(field.name());
                }
            }

            List<Predicate> dataFilters =
                    excludePredicateWithFields(
                            devolveFilters(filters, dataSchema), overwrittenCols);
            if (dataFilters.isEmpty()) {
                continue;
            }

            FileIndexResult result =
                    FileIndexEvaluator.evaluate(
                            fileIO,
                            dataSchema,
                            dataFilters,
                            null,
                            null,
                            pathFactory,
                            file,
                            null,
                            0L,
                            coreOptions.fileIndexReadIgnoreUnknownType());
            results.add(new FileIndexResultEntry(file, result));
            if (!result.remain()) {
                return results;
            }
        }
        return results;
    }

    /**
     * The normal files of a merged group, newest first, each with the ids of the fields it wins,
     * those no newer file of the group wrote. Blob and vector-store files are skipped, they can
     * cover only a subset of the group range.
     */
    private List<Pair<DataFileMeta, Set<Integer>>> winningFieldIds(List<DataFileMeta> files) {
        List<Pair<DataFileMeta, Set<Integer>>> result = new ArrayList<>();
        Set<Integer> claimedFieldIds = new HashSet<>();
        for (DataFileMeta file : files) {
            if (isBlobFile(file.fileName()) || isVectorStoreFile(file.fileName())) {
                continue;
            }
            Set<Integer> won = new HashSet<>();
            for (DataField field :
                    schemaFetcher
                            .apply(file.schemaId())
                            .dataFileSchema(file.writeCols())
                            .fields()) {
                if (claimedFieldIds.add(field.id())) {
                    won.add(field.id());
                }
            }
            result.add(Pair.of(file, won));
        }
        return result;
    }

    /**
     * Row id ranges of a merged group which may satisfy the filters, or null when none can be
     * excluded.
     *
     * <p>Each filter is evaluated against the metadata of the single file winning all of its
     * fields, such as Parquet row group statistics and page indexes: an older copy of a field is
     * stale and would exclude rows that do match. The ranges of the files are intersected and added
     * to the selection shared by all files of the group, see {@link #restrictToCandidates}, so
     * every file reads only these rows, which keeps the readers aligned.
     *
     * <p>Only a group of normal files sharing one row id range qualifies. The file metadata read
     * here is cached in {@code metadataCache}, which the caller passes to the readers of the group
     * so that they do not read it again.
     */
    @Nullable
    private List<Range> candidateRanges(
            @Nullable List<Predicate> filters,
            List<DataFileMeta> files,
            DataFilePathFactory dataFilePathFactory,
            FileMetadataCache metadataCache) {
        try {
            return computeCandidateRanges(filters, files, dataFilePathFactory, metadataCache);
        } catch (Exception e) {
            // Pruning is only an optimization, any failure reads the whole group. Opening the files
            // then reports a lost or corrupt one, respecting scan.ignore-lost-file and
            // scan.ignore-corrupt-file, which the exceptions of the format are not meant for.
            LOG.warn(
                    "Failed to compute candidate rows of the group {}, reading the whole group.",
                    files.get(0).nonNullRowIdRange(),
                    e);
            return null;
        }
    }

    @Nullable
    private List<Range> computeCandidateRanges(
            @Nullable List<Predicate> filters,
            List<DataFileMeta> files,
            DataFilePathFactory dataFilePathFactory,
            FileMetadataCache metadataCache)
            throws IOException {
        if (!statsPushDownEnabled
                || isNullOrEmpty(filters)
                || !isNormalGroup(files)
                || nestedFieldEnabledFor(files)) {
            return null;
        }

        List<Range> candidates = null;
        for (Pair<DataFileMeta, Set<Integer>> winning : winningFieldIds(files)) {
            DataFileMeta file = winning.getKey();
            Set<String> wonFields = new HashSet<>();
            for (DataField field : schema.fields()) {
                if (winning.getValue().contains(field.id())) {
                    wonFields.add(field.name());
                }
            }
            List<Predicate> fileFilters = filtersWithin(filters, wonFields);
            if (isNullOrEmpty(fileFilters)) {
                continue;
            }

            Set<String> filterFields = new HashSet<>();
            fileFilters.forEach(filter -> filterFields.addAll(collectFieldNames(filter)));
            RowType readType =
                    new RowType(
                            schema.fields().stream()
                                    .filter(field -> filterFields.contains(field.name()))
                                    .collect(Collectors.toList()));
            String formatIdentifier = DataFilePathFactory.formatIdentifier(file.fileName());
            // The filters of the mapping are those of this read whose fields are all within the
            // read type. They are determined by the key: the read type is the union of the fields
            // of the file filters, and any filter within it is also within the fields the file
            // wins, so it is one of the file filters, whatever read type the split was planned
            // with. withFilter clears the mappings when the filters change.
            FormatReaderMapping mapping =
                    candidateReaderMappings.computeIfAbsent(
                            new SingleFileKey(
                                    file.schemaId(),
                                    formatIdentifier,
                                    file.writeCols(),
                                    readType,
                                    false),
                            key ->
                                    formatBuilder(readType, fileFilters, false)
                                            .build(
                                                    formatIdentifier,
                                                    schema,
                                                    schemaFetcher
                                                            .apply(file.schemaId())
                                                            .dataFileSchema(file.writeCols())));
            List<Range> fileRanges =
                    mapping.getReaderFactory()
                            .candidateRowRanges(
                                    new FormatReaderContext(
                                            fileIO,
                                            dataFilePathFactory.toPath(file),
                                            file.fileSize(),
                                            null,
                                            null,
                                            metadataCache));
            if (fileRanges == null) {
                continue;
            }

            long firstRowId = file.nonNullFirstRowId();
            List<Range> rowIdRanges = new ArrayList<>(fileRanges.size());
            for (Range range : fileRanges) {
                rowIdRanges.add(new Range(firstRowId + range.from, firstRowId + range.to));
            }
            rowIdRanges = Range.sortAndMergeOverlap(rowIdRanges, true);
            candidates = candidates == null ? rowIdRanges : Range.and(candidates, rowIdRanges);
            if (candidates.isEmpty()) {
                return candidates;
            }
        }

        if (candidates == null
                || (candidates.size() == 1
                        && candidates.get(0).equals(files.get(0).nonNullRowIdRange()))) {
            return null;
        }
        return candidates;
    }

    /** Whether all files are normal data files of the same row id range. */
    private static boolean isNormalGroup(List<DataFileMeta> files) {
        Range range = files.get(0).nonNullRowIdRange();
        for (DataFileMeta file : files) {
            if (isBlobFile(file.fileName())
                    || isVectorStoreFile(file.fileName())
                    || !range.equals(file.nonNullRowIdRange())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Applies a group deletion vector to already evaluated file-index results.
     *
     * <p>A merged group can be skipped when one of the files responsible for the final predicate
     * values has no live candidate rows. Otherwise, the intersected results are retained for the
     * group-level bitmap selection. This method only intersects the saved results; it does not
     * reopen or reevaluate any file index. The offset passed to the evaluator maps positions in the
     * group's DV anchor range to positions local to the current file.
     */
    @Nullable
    private List<FileIndexResultEntry> intersectFileIndexResults(
            List<FileIndexResultEntry> fileIndexResults,
            List<Range> rowRanges,
            DeletionVectorWithRange deletionVector) {
        DeletionVector dv = deletionVector.deletionVector;
        List<FileIndexResultEntry> intersectedResults = new ArrayList<>(fileIndexResults.size());
        for (FileIndexResultEntry entry : fileIndexResults) {
            long fileOffset =
                    deletionVectorOffset(entry.file.nonNullRowIdRange(), rowRanges, deletionVector);
            FileIndexResult result =
                    FileIndexEvaluator.intersectDeletionVector(
                            entry.result, entry.file, dv, fileOffset);
            if (!result.remain()) {
                return null;
            }
            intersectedResults.add(new FileIndexResultEntry(entry.file, result));
        }
        return intersectedResults;
    }

    /**
     * Builds one row selection for a normal merged group from the cached file-index results.
     *
     * <p>Each result is a necessary condition for the final row, so independent bitmap results are
     * intersected. An OR predicate is already evaluated as one bitmap by {@link
     * FileIndexEvaluator}; treating its result as one condition preserves the OR semantics. Results
     * that cannot provide an exact bitmap remain conservative and do not restrict the group.
     */
    @Nullable
    private BitmapIndexResult buildGroupSelection(
            List<DataFileMeta> files, List<FileIndexResultEntry> fileIndexResults) {
        if (!canPushDownGroupSelection(files)) {
            return null;
        }

        BitmapIndexResult selection = null;
        for (FileIndexResultEntry entry : fileIndexResults) {
            if (entry.result instanceof BitmapIndexResult) {
                BitmapIndexResult bitmap = (BitmapIndexResult) entry.result;
                selection = selection == null ? bitmap : (BitmapIndexResult) selection.and(bitmap);
            }
        }
        return selection;
    }

    /**
     * Restricts the selection shared by the files of a merged group to its candidate rows. The
     * files share one row id range, so a row has the same position in all of them.
     */
    private static BitmapIndexResult restrictToCandidates(
            @Nullable BitmapIndexResult selection, DataFileMeta file, List<Range> candidates) {
        long firstRowId = file.nonNullFirstRowId();
        RoaringBitmap32 positions = new RoaringBitmap32();
        for (Range range : candidates) {
            positions.or(
                    RoaringBitmap32.bitmapOfRange(
                            range.from - firstRowId, range.to - firstRowId + 1));
        }
        BitmapIndexResult candidateSelection = new BitmapIndexResult(() -> positions);
        return selection == null
                ? candidateSelection
                : (BitmapIndexResult) selection.and(candidateSelection);
    }

    /** Returns whether exact bitmap candidates and the requested row ranges are disjoint. */
    private static boolean isSelectionEmpty(
            DataFileMeta file,
            @Nullable List<Range> rowRanges,
            @Nullable FileIndexResult fileIndexResult) {
        if (!(fileIndexResult instanceof BitmapIndexResult)) {
            return false;
        }
        RoaringBitmap32 indexSelection = ((BitmapIndexResult) fileIndexResult).get();
        RoaringBitmap32 rangeSelection = file.toFileSelection(rowRanges);
        return rangeSelection == null
                ? indexSelection.isEmpty()
                : RoaringBitmap32.and(rangeSelection, indexSelection).isEmpty();
    }

    private boolean canPushDownGroupSelection(List<DataFileMeta> files) {
        if (files.isEmpty()) {
            return false;
        }

        Range groupRange = files.get(0).nonNullRowIdRange();
        for (DataFileMeta file : files) {
            if (isBlobFile(file.fileName())
                    || isVectorStoreFile(file.fileName())
                    || !groupRange.equals(file.nonNullRowIdRange())) {
                return false;
            }
        }
        return true;
    }

    private Builder formatBuilder(
            RowType readRowType, @Nullable List<Predicate> filters, boolean nestedFieldEnabled) {
        return new Builder(
                formatDiscover,
                readRowType.getFields(),
                // file has no row id and sequence number, they are in manifest entry
                schema -> rowTypeWithRowTracking(schema.logicalRowType(), true, true).getFields(),
                filters,
                null,
                null,
                nestedFieldEnabled);
    }

    // Row sidecars and ordinary row-format data files decode against the physical write schema.
    // Row tracking fields are supplied by DataFileRecordReader from the manifest entry.
    private Builder positionalRowFormatBuilder(
            RowType readRowType, @Nullable List<Predicate> filters, boolean nestedFieldEnabled) {
        return new Builder(
                formatDiscover,
                readRowType.getFields(),
                TableSchema::fields,
                filters,
                null,
                null,
                nestedFieldEnabled);
    }

    /**
     * Filters the file can answer. A column missing from a data evolution file is not null, its
     * values live in another file of the same row id range, so a predicate on it must not be pushed
     * down: formats such as Parquet read a column absent from the file schema as all null and would
     * drop every row.
     */
    @Nullable
    private List<Predicate> fileFilters(@Nullable List<Predicate> filters, DataFileMeta file) {
        if (isNullOrEmpty(filters)) {
            return null;
        }

        Set<Integer> fileFieldIds = new HashSet<>();
        for (DataField field :
                schemaFetcher.apply(file.schemaId()).dataFileSchema(file.writeCols()).fields()) {
            fileFieldIds.add(field.id());
        }
        Set<String> written = new HashSet<>();
        for (DataField field : schema.fields()) {
            if (fileFieldIds.contains(field.id())) {
                written.add(field.name());
            }
        }
        return filtersWithin(filters, written);
    }

    /**
     * Filters that may be pushed down at all, those whose every field belongs to the read type.
     *
     * <p>A format reader can not evaluate the others: it only reads the columns it was asked for
     * and treats the rest as absent, parquet for instance evaluates its column index over the
     * requested columns only and would drop the whole row group instead of nothing.
     *
     * <p>The file index can not use them either, for a different reason. {@link
     * DataEvolutionFileStoreScan#pruneByReadType} drops the files of a row id group that write no
     * column of the read type, so for a column outside it the file that wins the column merge may
     * not be part of the split at all. What is left is an older file whose copy of the column is
     * dead, and its index would veto rows that do match. For a column of the read type every file
     * writing it is kept, so the winner is always there. This holds as long as the read type is the
     * one the split was planned with, or a projection of it.
     */
    @Nullable
    private static List<Predicate> readTypeFilters(
            @Nullable List<Predicate> filters, RowType readRowType) {
        return filtersWithin(filters, new HashSet<>(readRowType.getFieldNames()));
    }

    /**
     * Filters every field of which belongs to {@code fields}. A predicate is kept only when all of
     * its fields qualify, a leaf can read more than one of them.
     */
    @Nullable
    private static List<Predicate> filtersWithin(
            @Nullable List<Predicate> filters, Set<String> fields) {
        if (isNullOrEmpty(filters)) {
            return filters;
        }

        return filters.stream()
                .filter(filter -> fields.containsAll(collectFieldNames(filter)))
                .collect(Collectors.toList());
    }

    /**
     * Devolve unconditionally, not only on a schema id mismatch: a data evolution file schema is
     * projected to the columns the file actually wrote, so it is a subset of the table fields even
     * for the same schema id. Filters on columns the file does not contain are dropped here.
     */
    private List<Predicate> devolveFilters(
            @Nullable List<Predicate> filters, TableSchema dataSchema) {
        List<Predicate> dataFilters =
                SchemaEvolutionUtil.devolveFilters(
                        schema.fields(), dataSchema.fields(), filters, false);
        return excludePredicateWithFields(dataFilters, new HashSet<>(dataSchema.partitionKeys()));
    }

    @Nullable
    private DeletionVectorWithRange readDeletionVector(
            List<DataFileMeta> group, @Nullable DeletionVector.Factory deletionVectorFactory)
            throws IOException {
        if (deletionVectorFactory == null) {
            return null;
        }

        // pack row ranges and deletion vector
        DataFileMeta anchor = retrieveAnchorFile(group, Function.identity());
        Range range = anchor.nonNullRowIdRange();

        return deletionVectorFactory
                .create(anchor.fileName())
                .map(dv -> new DeletionVectorWithRange(range, dv))
                .orElse(null);
    }

    private FileReadTarget readTarget(
            DataFileMeta file,
            DataFilePathFactory dataFilePathFactory,
            List<Range> rowRanges,
            @Nullable FileIndexResult fileIndexResult,
            @Nullable DeletionVectorWithRange deletionVector)
            throws IOException {
        RoaringBitmap32 selection = fileSelection(file, rowRanges, fileIndexResult);
        String rowSidecar = rowSidecarFileName(file);
        if (rowSidecar != null) {
            RoaringBitmap32 rowSidecarSelection =
                    sidecarSelection(
                            file,
                            selection,
                            deletionVector == null ? null : deletionVector.deletionVector,
                            deletionVector == null ? null : deletionVector.range);
            if (shouldReadRowSidecar(
                    file,
                    rowSidecarSelection,
                    coreOptions.dataEvolutionRowSidecarMaxSelectedRows(),
                    coreOptions.dataEvolutionRowSidecarMaxSelectionRatio())) {
                Path rowPath = dataFilePathFactory.toAlignedPath(rowSidecar, file);
                try {
                    return new FileReadTarget(
                            ROW_SIDECAR_FORMAT,
                            rowPath,
                            fileIO.getFileStatus(rowPath).getLen(),
                            rowSidecarSelection);
                } catch (IOException e) {
                    if (!coreOptions.scanIgnoreLostFile()) {
                        throw e;
                    }
                }
            }
        }
        RoaringBitmap32 dataFileSelection = selection;
        if (selection == null
                && deletionVector != null
                && coreOptions.dataEvolutionDataFileDvPushdownEnabled()
                && isParquetDataFile(file)) {
            RoaringBitmap32 liveSelection =
                    contiguousDeletionLiveSelection(
                            file,
                            deletionVector.deletionVector,
                            deletionVector.range,
                            DATA_FILE_DV_MIN_DELETED_RATIO);
            if (liveSelection != null) {
                dataFileSelection = liveSelection;
            }
        }
        return new FileReadTarget(
                DataFilePathFactory.formatIdentifier(file.fileName()),
                dataFilePathFactory.toPath(file),
                file.fileSize(),
                dataFileSelection);
    }

    @VisibleForTesting
    static boolean shouldReadRowSidecar(
            DataFileMeta file,
            @Nullable RoaringBitmap32 selection,
            long maxSelectedRows,
            double maxSelectionRatio) {
        long selectedRowCount = selection == null ? file.rowCount() : selection.getCardinality();
        return shouldReadRowSidecar(file, selectedRowCount, maxSelectedRows, maxSelectionRatio);
    }

    private static boolean shouldReadRowSidecar(
            DataFileMeta file,
            long selectedRowCount,
            long maxSelectedRows,
            double maxSelectionRatio) {
        if (file.rowCount() <= 0
                || isBlobFile(file.fileName())
                || isVectorStoreFile(file.fileName())
                || rowSidecarFileName(file) == null) {
            return false;
        }

        if (selectedRowCount <= 0 || selectedRowCount >= file.rowCount()) {
            return false;
        }

        double selectionRatio = (double) selectedRowCount / file.rowCount();
        return selectedRowCount <= maxSelectedRows && selectionRatio <= maxSelectionRatio;
    }

    @Nullable
    @VisibleForTesting
    static String rowSidecarFileName(DataFileMeta file) {
        List<String> rowFiles =
                file.extraFiles().stream()
                        .filter(DataEvolutionSplitRead::isRowSidecarFile)
                        .collect(Collectors.toList());
        return rowFiles.size() == 1 ? rowFiles.get(0) : null;
    }

    /**
     * Builds the rows read from one physical file in file-local positions. Null means every row.
     */
    @Nullable
    @VisibleForTesting
    static RoaringBitmap32 fileSelection(
            DataFileMeta file,
            @Nullable List<Range> rowRanges,
            @Nullable FileIndexResult fileIndexResult) {
        RoaringBitmap32 selection = file.toFileSelection(rowRanges);
        if (fileIndexResult instanceof BitmapIndexResult) {
            RoaringBitmap32 indexSelection = ((BitmapIndexResult) fileIndexResult).get();
            selection =
                    selection == null
                            ? indexSelection.clone()
                            : RoaringBitmap32.and(selection, indexSelection);
        }
        return selection;
    }

    @Nullable
    @VisibleForTesting
    static RoaringBitmap32 sidecarSelection(
            DataFileMeta file,
            @Nullable RoaringBitmap32 selection,
            @Nullable DeletionVector deletionVector,
            @Nullable Range deletionVectorRange) {
        if (deletionVector == null
                || deletionVector.isEmpty()
                || (selection != null && selection.isEmpty())) {
            return selection;
        }
        if (file.rowCount() > RoaringBitmap32.MAX_VALUE) {
            // A 32-bit selection cannot represent all positions in this file. Keep the existing
            // range/index selection and let ApplyDeletionVectorReader enforce the DV. This
            // conservatively ignores the DV when deciding whether a row sidecar is selective.
            return selection;
        }
        return liveSelection(file, selection, deletionVector, deletionVectorRange);
    }

    private static RoaringBitmap32 liveSelection(
            DataFileMeta file,
            @Nullable RoaringBitmap32 selection,
            DeletionVector deletionVector,
            @Nullable Range deletionVectorRange) {
        long rangeStart =
                deletionVectorRange == null ? file.nonNullFirstRowId() : deletionVectorRange.from;
        long offset = file.nonNullFirstRowId() - rangeStart;

        if (offset == 0 && deletionVector instanceof BitmapDeletionVector) {
            RoaringBitmap32 deleted = ((BitmapDeletionVector) deletionVector).get();
            if (!deleted.intersects(0, file.rowCount())) {
                return selection;
            }
            return RoaringBitmap32.andNot(
                    selection == null
                            ? RoaringBitmap32.bitmapOfRange(0, file.rowCount())
                            : selection,
                    deleted);
        }

        if (selection != null && selection.getCardinality() <= deletionVector.getCardinality()) {
            RoaringBitmap32 live = new RoaringBitmap32();
            Iterator<Integer> iterator = selection.iterator();
            while (iterator.hasNext()) {
                int localPosition = iterator.next();
                long deletionPosition = localPosition + offset;
                if (deletionPosition < 0
                        || (deletionVector instanceof BitmapDeletionVector
                                && deletionPosition > RoaringBitmap32.MAX_VALUE)
                        || !deletionVector.isDeleted(deletionPosition)) {
                    live.add(localPosition);
                }
            }
            return live;
        }

        RoaringBitmap32 deleted = deletedPositions(file, deletionVector, offset);
        if (deleted.isEmpty()) {
            return selection;
        }
        return RoaringBitmap32.andNot(
                selection == null ? RoaringBitmap32.bitmapOfRange(0, file.rowCount()) : selection,
                deleted);
    }

    private static RoaringBitmap32 deletedPositions(
            DataFileMeta file, DeletionVector deletionVector, long offset) {
        long rowCount = file.rowCount();
        RoaringBitmap32 deleted = new RoaringBitmap32();
        deletionVector.forEachDeletedPosition(
                position -> {
                    long localPosition = position - offset;
                    if (localPosition >= 0 && localPosition < rowCount) {
                        deleted.add((int) localPosition);
                    }
                });
        return deleted;
    }

    /**
     * Returns the live-row selection when the deletion vector's in-file positions form exactly one
     * contiguous span covering at least {@code minDeletedRatio} of the file's rows, so the reader
     * can skip that span. The deletion vector is still applied on top of the returned selection.
     * Returns null when the deletions do not qualify (scattered, sparse, or misaligned), leaving
     * the regular read-then-filter path in place. Returns null when no pushdown applies, but an
     * empty bitmap (never null) when the whole file is deleted: null means "fall back", empty means
     * "skip the file".
     */
    @Nullable
    @VisibleForTesting
    static RoaringBitmap32 contiguousDeletionLiveSelection(
            DataFileMeta file,
            @Nullable DeletionVector deletionVector,
            @Nullable Range deletionVectorRange,
            double minDeletedRatio) {
        if (deletionVector == null || deletionVector.isEmpty()) {
            return null;
        }
        long rowCount = file.rowCount();
        if (rowCount <= 0 || rowCount > RoaringBitmap32.MAX_VALUE) {
            return null;
        }
        long minDeletedRows = (long) Math.ceil(minDeletedRatio * (double) rowCount);
        if (deletionVector.getCardinality() < minDeletedRows) {
            // O(1) pre-check: too few deletions to ever qualify, skip the scan entirely.
            return null;
        }
        long rangeStart =
                deletionVectorRange == null ? file.nonNullFirstRowId() : deletionVectorRange.from;
        if (file.nonNullFirstRowId() - rangeStart != 0) {
            // Deletion positions are not file-local (a non-anchor file of a merged group).
            return null;
        }
        if (deletionVector instanceof BitmapDeletionVector) {
            // Fast path: when the whole bitmap lies inside this file, its first/last positions
            // and cardinality decide contiguity without visiting every deleted position.
            // Bitmap64DeletionVector exposes no range summary, so it keeps the scan below.
            RoaringBitmap32 deleted = ((BitmapDeletionVector) deletionVector).get();
            if (deleted.last() < rowCount) {
                return contiguousSpanSelection(
                        deleted.getCardinality(),
                        deleted.first(),
                        deleted.last(),
                        rowCount,
                        minDeletedRows);
            }
        }
        long[] stats = {0L, Long.MAX_VALUE, Long.MIN_VALUE}; // count, min position, max position
        deletionVector.forEachDeletedPosition(
                position -> {
                    if (position >= 0 && position < rowCount) {
                        stats[0]++;
                        if (position < stats[1]) {
                            stats[1] = position;
                        }
                        if (position > stats[2]) {
                            stats[2] = position;
                        }
                    }
                });
        return contiguousSpanSelection(stats[0], stats[1], stats[2], rowCount, minDeletedRows);
    }

    private static RoaringBitmap32 contiguousSpanSelection(
            long deletedCount, long min, long max, long rowCount, long minDeletedRows) {
        if (deletedCount == 0 || deletedCount < minDeletedRows) {
            return null;
        }
        if (deletedCount != max - min + 1) {
            // Holes inside the span would drop live rows if the span were skipped. This proves
            // absence of holes only because deletion positions are distinct — both DeletionVector
            // implementations are backed by bitmaps; a non-distinct implementation would need a
            // different check.
            return null;
        }
        if (min == 0 && max == rowCount - 1) {
            return new RoaringBitmap32();
        }
        if (min == 0) {
            return RoaringBitmap32.bitmapOfRange(max + 1L, rowCount);
        }
        if (max == rowCount - 1) {
            return RoaringBitmap32.bitmapOfRange(0L, min);
        }
        return RoaringBitmap32.or(
                RoaringBitmap32.bitmapOfRange(0L, min),
                RoaringBitmap32.bitmapOfRange(max + 1L, rowCount));
    }

    private static boolean isParquetDataFile(DataFileMeta file) {
        String fileName = file.fileName();
        return !isBlobFile(fileName)
                && !isVectorStoreFile(fileName)
                && "parquet".equals(DataFilePathFactory.formatIdentifier(fileName));
    }

    private static boolean isRowSidecarFile(String fileName) {
        try {
            return ROW_SIDECAR_FORMAT.equals(DataFilePathFactory.formatIdentifier(fileName));
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static class FileReadTarget {

        private final String formatIdentifier;
        private final Path path;
        private final long fileSize;
        @Nullable private final RoaringBitmap32 selection;

        private FileReadTarget(
                String formatIdentifier,
                Path path,
                long fileSize,
                @Nullable RoaringBitmap32 selection) {
            this.formatIdentifier = formatIdentifier;
            this.path = path;
            this.fileSize = fileSize;
            this.selection = selection;
        }

        /**
         * Sidecars and ordinary "row" data files use the same positional decoder and physical
         * schema mapping. They can share a cache entry for the same physical and requested fields.
         */
        private boolean isPositionalRowFormat() {
            return ROW_SIDECAR_FORMAT.equals(formatIdentifier);
        }
    }

    /**
     * Key of a single file reader mapping. Both the fields the mapping reads and the filters it
     * pushes down depend on the read type, which is not the same for every split: {@link
     * IndexedSplitRecordReader#readInfo} adds a row id to the read type when the split carries
     * scores. The columns the file wrote are part of the key as well, they decide which filters the
     * file can answer. The effective nested mode can change for a retained reader after a persisted
     * false-to-true table-option update, and it changes the schema-evolution mapping.
     */
    private static class SingleFileKey {

        private final long schemaId;
        private final String formatIdentifier;
        @Nullable private final List<String> writeCols;
        private final RowType readRowType;
        private final boolean nestedFieldEnabled;

        private SingleFileKey(
                long schemaId,
                String formatIdentifier,
                @Nullable List<String> writeCols,
                RowType readRowType,
                boolean nestedFieldEnabled) {
            this.schemaId = schemaId;
            this.formatIdentifier = formatIdentifier;
            this.writeCols = writeCols;
            this.readRowType = readRowType;
            this.nestedFieldEnabled = nestedFieldEnabled;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SingleFileKey)) {
                return false;
            }
            SingleFileKey that = (SingleFileKey) o;
            return schemaId == that.schemaId
                    && nestedFieldEnabled == that.nestedFieldEnabled
                    && Objects.equals(formatIdentifier, that.formatIdentifier)
                    && Objects.equals(writeCols, that.writeCols)
                    && Objects.equals(readRowType, that.readRowType);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    schemaId, formatIdentifier, writeCols, readRowType, nestedFieldEnabled);
        }
    }

    private static class FileIndexResultEntry {

        private final DataFileMeta file;
        private final FileIndexResult result;

        private FileIndexResultEntry(DataFileMeta file, FileIndexResult result) {
            this.file = file;
            this.result = result;
        }
    }

    private static class DeletionVectorWithRange {

        private final Range range;
        private final DeletionVector deletionVector;

        private DeletionVectorWithRange(Range range, DeletionVector deletionVector) {
            this.range = range;
            this.deletionVector = deletionVector;
        }
    }

    @VisibleForTesting
    public static List<FieldBunch> splitFieldBunches(
            List<DataFileMeta> needMergeFiles, Function<DataFileMeta, RowType> fileToRowType) {
        return splitFieldBunches(needMergeFiles, fileToRowType, false);
    }

    @VisibleForTesting
    public static List<FieldBunch> splitFieldBunches(
            List<DataFileMeta> needMergeFiles,
            Function<DataFileMeta, RowType> fileToRowType,
            boolean rowIdPushDown) {
        return splitFieldBunches(needMergeFiles, fileToRowType, rowIdPushDown, null);
    }

    private static List<FieldBunch> splitFieldBunches(
            List<DataFileMeta> needMergeFiles,
            Function<DataFileMeta, RowType> fileToRowType,
            boolean rowIdPushDown,
            @Nullable Range groupRowRange) {
        List<FieldBunch> fieldsFiles = new ArrayList<>();
        Map<Integer, BlobFileBunch> blobBunchMap = new HashMap<>();
        Map<VectorStoreBunchKey, VectorFileBunch> vectorStoreBunchMap = new TreeMap<>();
        long rowCount = -1;
        Range rowRange = groupRowRange;
        for (DataFileMeta file : needMergeFiles) {
            if (isBlobFile(file.fileName())) {
                RowType rowType = fileToRowType.apply(file);
                int fieldId = rowType.getField(file.writeCols().get(0)).id();
                final Range expectedRowRange = rowRange;
                blobBunchMap
                        .computeIfAbsent(
                                fieldId, key -> new BlobFileBunch(expectedRowRange, rowIdPushDown))
                        .add(file);
            } else if (isVectorStoreFile(file.fileName())) {
                RowType rowType = fileToRowType.apply(file);
                String fileFormat = DataFilePathFactory.formatIdentifier(file.fileName());
                VectorStoreBunchKey vectorStoreKey =
                        new VectorStoreBunchKey(
                                file.schemaId(), fileFormat, file.writeCols(), rowType);
                final long expectedRowCount = rowCount;
                vectorStoreBunchMap
                        .computeIfAbsent(
                                vectorStoreKey,
                                key -> new VectorFileBunch(expectedRowCount, rowIdPushDown))
                        .add(file);
            } else {
                checkArgument(
                        groupRowRange == null,
                        "A row range should only be passed for a group without a normal file.");
                // Normal file, just add it to the current merge split
                fieldsFiles.add(new DataBunch(file));
                rowCount = file.rowCount();
                rowRange = file.nonNullRowIdRange();
            }
        }
        fieldsFiles.addAll(blobBunchMap.values());
        fieldsFiles.addAll(vectorStoreBunchMap.values());
        return fieldsFiles;
    }

    /**
     * Drops blob files that hold no read field. Their bunch would otherwise take the row-tracking
     * fields of the group and open a blob file with a read type holding no blob field. Only called
     * for a group without a normal file, where the bunch's row range comes from the parameter.
     */
    private List<DataFileMeta> dropUnreadBlobFiles(List<DataFileMeta> files, RowType readRowType) {
        Set<Integer> readFieldIds =
                readRowType.getFields().stream().map(DataField::id).collect(Collectors.toSet());
        List<DataFileMeta> kept = new ArrayList<>(files.size());
        for (DataFileMeta file : files) {
            if (!isBlobFile(file.fileName())) {
                kept.add(file);
                continue;
            }
            RowType fileType =
                    schemaFetcher
                            .apply(file.schemaId())
                            .dataFileSchema(file.writeCols())
                            .logicalRowType();
            if (fileType.getFields().stream().anyMatch(f -> readFieldIds.contains(f.id()))) {
                kept.add(file);
            }
        }
        // Keep the files when nothing would be left to build a bunch from, so the reader reports
        // that a blob format needs a blob field instead of failing on an empty bunch list.
        return kept.isEmpty() ? files : kept;
    }

    /**
     * The row-id span of a group without a normal file, or null when the group has one or has no
     * row. Blob and vector-store files may each cover only part of it, so a bunch built from them
     * must fill the rest with placeholders.
     */
    @Nullable
    private static Range groupRowRangeWithoutNormalFile(List<DataFileMeta> files) {
        long from = Long.MAX_VALUE;
        long to = Long.MIN_VALUE;
        for (DataFileMeta file : files) {
            if (!isBlobFile(file.fileName()) && !isVectorStoreFile(file.fileName())) {
                return null;
            }
            if (file.rowCount() <= 0) {
                continue;
            }
            Range range = file.nonNullRowIdRange();
            from = Math.min(from, range.from);
            to = Math.max(to, range.to);
        }
        return from > to ? null : new Range(from, to);
    }

    /** Emits rows of the given ranges holding only row ids, with every other field NULL. */
    private static class RowIdRangesReader implements RecordReader<InternalRow> {

        private final List<Range> ranges;
        private final int rowIdIndex;
        private final int sequenceNumberIndex;
        private final int fieldCount;
        private boolean returned;

        private RowIdRangesReader(List<Range> ranges, RowType readRowType) {
            this.ranges = ranges;
            this.rowIdIndex = readRowType.getFieldIndex(SpecialFields.ROW_ID.name());
            this.sequenceNumberIndex =
                    readRowType.getFieldIndex(SpecialFields.SEQUENCE_NUMBER.name());
            this.fieldCount = readRowType.getFieldCount();
        }

        @Nullable
        @Override
        public RecordIterator<InternalRow> readBatch() {
            if (returned) {
                return null;
            }
            returned = true;
            return new RecordIterator<InternalRow>() {
                private int rangeIndex = 0;
                private long nextRowId = ranges.isEmpty() ? 0 : ranges.get(0).from;

                @Nullable
                @Override
                public InternalRow next() {
                    if (rangeIndex >= ranges.size()) {
                        return null;
                    }
                    GenericRow row = new GenericRow(fieldCount);
                    if (rowIdIndex >= 0) {
                        row.setField(rowIdIndex, nextRowId);
                    }
                    if (sequenceNumberIndex >= 0) {
                        // Same marker as a blob placeholder row: no file wrote this row.
                        row.setField(sequenceNumberIndex, -1L);
                    }
                    if (nextRowId >= ranges.get(rangeIndex).to) {
                        rangeIndex++;
                        if (rangeIndex < ranges.size()) {
                            nextRowId = ranges.get(rangeIndex).from;
                        }
                    } else {
                        nextRowId++;
                    }
                    return row;
                }

                @Override
                public void releaseBatch() {}
            };
        }

        @Override
        public void close() {}
    }

    /** Files for partial field. */
    public interface FieldBunch {

        long rowCount();

        List<DataFileMeta> files();
    }

    private static long bunchFirstRowId(FieldBunch bunch) {
        if (bunch instanceof BlobFileBunch) {
            return ((BlobFileBunch) bunch).logicalRange().from;
        }
        return bunch.files().get(0).nonNullFirstRowId();
    }

    private static class DataBunch implements FieldBunch {

        private final DataFileMeta dataFile;

        private DataBunch(DataFileMeta dataFile) {
            this.dataFile = dataFile;
        }

        @Override
        public long rowCount() {
            return dataFile.rowCount();
        }

        @Override
        public List<DataFileMeta> files() {
            return Collections.singletonList(dataFile);
        }
    }

    /**
     * The {@link FieldBunch} for blobs. Compared to {@link VectorFileBunch} which only contains
     * data files of the max max_seq number, {@link BlobFileBunch} contains all blob files.
     */
    @VisibleForTesting
    static class BlobFileBunch implements FieldBunch {

        final List<DataFileMeta> files;
        final List<Range> ranges;
        // The group's row range: the normal file's range, or the union of the blob and
        // vector-store files' ranges when the group has no normal file.
        @Nullable final Range expectedRowRange;
        final boolean rowIdPushdown;

        BlobFileBunch(@Nullable Range expectedRowRange, boolean rowIdPushdown) {
            this.files = new ArrayList<>();
            this.expectedRowRange = expectedRowRange;
            this.ranges = new ArrayList<>();
            this.rowIdPushdown = rowIdPushdown;
        }

        void add(DataFileMeta file) {
            if (!isBlobFile(file.fileName())) {
                throw new IllegalArgumentException("Only blob file can be added to this bunch.");
            }
            if (!files.isEmpty()) {
                checkArgument(
                        file.writeCols().equals(files.get(0).writeCols()),
                        "All files in this bunch should have the same write columns.");
            }

            files.add(file);
            ranges.add(file.nonNullRowIdRange());
        }

        @Override
        public long rowCount() {
            List<Range> merged = Range.sortAndMergeOverlap(ranges, true);
            if (expectedRowRange != null) {
                for (Range range : merged) {
                    Preconditions.checkState(
                            range.from >= expectedRowRange.from && range.to <= expectedRowRange.to,
                            "Blob file range %s should be within the group's row range %s.",
                            range,
                            expectedRowRange);
                }
                return expectedRowRange.count();
            }

            if (!rowIdPushdown) {
                Preconditions.checkState(
                        merged.size() == 1,
                        "Blob file bunch should always contain a contiguous row range.");
            }

            return merged.stream().mapToLong(Range::count).sum();
        }

        Range logicalRange() {
            if (expectedRowRange != null) {
                return expectedRowRange;
            }
            List<Range> merged = Range.sortAndMergeOverlap(ranges, true);
            Preconditions.checkState(!merged.isEmpty(), "Blob file bunch should not be empty.");
            return new Range(merged.get(0).from, merged.get(merged.size() - 1).to);
        }

        @Override
        public List<DataFileMeta> files() {
            return files;
        }
    }

    /** {@link FieldBunch} for vector-store files. */
    @VisibleForTesting
    static class VectorFileBunch implements FieldBunch {

        final List<DataFileMeta> files;
        final long expectedRowCount;
        final boolean rowIdPushDown;

        long latestFistRowId = -1;
        long expectedNextFirstRowId = -1;
        long latestMaxSequenceNumber = -1;
        long rowCount;

        VectorFileBunch(long expectedRowCount, boolean rowIdPushDown) {
            this.files = new ArrayList<>();
            this.expectedRowCount = expectedRowCount;
            this.rowIdPushDown = rowIdPushDown;
        }

        void add(DataFileMeta file) {
            if (!isVectorStoreFile(file.fileName())) {
                throw new IllegalArgumentException(
                        "Only vector-store file can be added to this bunch.");
            }
            if (file.nonNullFirstRowId() == latestFistRowId) {
                if (file.maxSequenceNumber() >= latestMaxSequenceNumber) {
                    throw new IllegalArgumentException(
                            "Vector file with same first row id should have decreasing sequence number.");
                }
                return;
            }

            if (!files.isEmpty()) {
                long firstRowId = file.nonNullFirstRowId();
                if (rowIdPushDown && firstRowId < expectedNextFirstRowId) {
                    if (file.maxSequenceNumber() > latestMaxSequenceNumber) {
                        DataFileMeta lastFile = files.remove(files.size() - 1);
                        rowCount -= lastFile.rowCount();
                    } else {
                        return;
                    }
                } else if (firstRowId < expectedNextFirstRowId) {
                    checkArgument(
                            file.maxSequenceNumber() < latestMaxSequenceNumber,
                            "Vector file with overlapping row id should have decreasing sequence number.");
                    return;
                } else if (!rowIdPushDown && firstRowId > expectedNextFirstRowId) {
                    throw new IllegalArgumentException(
                            "Vector file first row id should be continuous, expect "
                                    + expectedNextFirstRowId
                                    + " but got "
                                    + firstRowId);
                }

                if (!files.isEmpty()) {
                    checkArgument(
                            file.schemaId() == files.get(0).schemaId(),
                            "All files in this bunch should have the same schema id.");
                    checkArgument(
                            file.writeCols().equals(files.get(0).writeCols()),
                            "All files in this bunch should have the same write columns.");
                }
            }

            files.add(file);
            rowCount += file.rowCount();
            if (expectedRowCount > 0) {
                checkArgument(
                        rowCount <= expectedRowCount,
                        "Vector files row count exceed the expect " + expectedRowCount);
            }
            latestMaxSequenceNumber = file.maxSequenceNumber();
            latestFistRowId = file.nonNullFirstRowId();
            expectedNextFirstRowId = latestFistRowId + file.rowCount();
        }

        @Override
        public long rowCount() {
            return rowCount;
        }

        @Override
        public List<DataFileMeta> files() {
            return files;
        }
    }

    public static List<List<DataFileMeta>> mergeRangesAndSort(List<DataFileMeta> files) {
        // group by row id range
        ToLongFunction<DataFileMeta> maxSeqF = DataFileMeta::maxSequenceNumber;
        RangeHelper<DataFileMeta> rangeHelper = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        List<List<DataFileMeta>> result = rangeHelper.mergeOverlappingRanges(files);

        // in group, sort by blob/vector-store file and max_seq
        for (List<DataFileMeta> group : result) {
            // split to data files, blob files, vector-store files
            List<DataFileMeta> dataFiles = new ArrayList<>();
            List<DataFileMeta> blobFiles = new ArrayList<>();
            List<DataFileMeta> vectorStoreFiles = new ArrayList<>();
            for (DataFileMeta f : group) {
                if (isBlobFile(f.fileName())) {
                    blobFiles.add(f);
                } else if (isVectorStoreFile(f.fileName())) {
                    vectorStoreFiles.add(f);
                } else {
                    dataFiles.add(f);
                }
            }

            // data files sort by reversed max sequence number
            dataFiles.sort(comparingLong(maxSeqF).reversed());
            checkArgument(
                    rangeHelper.areAllRangesSame(dataFiles),
                    "Data files %s should be all row id ranges same.",
                    dataFiles);

            // blob files sort by first row id then by reversed max sequence number
            blobFiles.sort(
                    comparingLong(DataFileMeta::nonNullFirstRowId)
                            .thenComparing(reverseOrder(comparingLong(maxSeqF))));

            // vector-store files sort by first row id then by reversed max sequence number
            vectorStoreFiles.sort(
                    comparingLong(DataFileMeta::nonNullFirstRowId)
                            .thenComparing(reverseOrder(comparingLong(maxSeqF))));

            // concat data files, blob files, vector-store files
            group.clear();
            group.addAll(dataFiles);
            group.addAll(blobFiles);
            group.addAll(vectorStoreFiles);
        }

        return result;
    }

    static final class VectorStoreBunchKey implements Comparable<VectorStoreBunchKey> {
        public final long schemaId;
        public final String formatIdentifier;
        public final List<String> writeCols;

        public VectorStoreBunchKey(
                long schemaId,
                String formatIdentifier,
                List<String> writeCols,
                RowType preferredColOrder) {
            this.schemaId = schemaId;
            this.formatIdentifier = checkNotNull(formatIdentifier, "formatIdentifier");
            this.writeCols = normalizeWriteCols(writeCols, preferredColOrder);
        }

        @Override
        public int compareTo(VectorStoreBunchKey o) {
            int c = Long.compare(this.schemaId, o.schemaId);
            if (c != 0) {
                return c;
            }

            c = this.formatIdentifier.compareTo(o.formatIdentifier);
            if (c != 0) {
                return c;
            }

            int n = Math.min(this.writeCols.size(), o.writeCols.size());
            for (int i = 0; i < n; i++) {
                c = this.writeCols.get(i).compareTo(o.writeCols.get(i));
                if (c != 0) {
                    return c;
                }
            }
            return Integer.compare(this.writeCols.size(), o.writeCols.size());
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof VectorStoreBunchKey)) {
                return false;
            }
            VectorStoreBunchKey that = (VectorStoreBunchKey) o;
            return schemaId == that.schemaId
                    && formatIdentifier.equals(that.formatIdentifier)
                    && writeCols.equals(that.writeCols);
        }

        @Override
        public int hashCode() {
            return Objects.hash(schemaId, formatIdentifier, writeCols);
        }

        @Override
        public String toString() {
            return "VectorStoreBunchKey{schemaId="
                    + schemaId
                    + ", format="
                    + formatIdentifier
                    + ", writeCols="
                    + writeCols
                    + "}";
        }

        private static List<String> normalizeWriteCols(List<String> writeCols, RowType rowType) {
            if (writeCols == null || writeCols.isEmpty()) {
                return Collections.emptyList();
            }

            Map<String, Integer> colPosMap = new HashMap<>();
            List<String> namesInRowType = rowType.getFieldNames();
            for (int i = 0; i < namesInRowType.size(); i++) {
                colPosMap.putIfAbsent(namesInRowType.get(i), i);
            }

            ArrayList<String> sorted = new ArrayList<>(writeCols);
            sorted.sort(
                    (a, b) -> {
                        int ia = colPosMap.getOrDefault(a, Integer.MAX_VALUE);
                        int ib = colPosMap.getOrDefault(b, Integer.MAX_VALUE);
                        if (ia != ib) {
                            return Integer.compare(ia, ib);
                        }
                        return a.compareTo(b);
                    });

            return sorted;
        }
    }
}
