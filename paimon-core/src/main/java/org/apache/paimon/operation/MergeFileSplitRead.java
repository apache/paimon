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
import org.apache.paimon.KeyValue;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.io.ChainKeyValueFileReaderFactory;
import org.apache.paimon.io.ChainReadContext;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.KeyValueFileReaderFactory;
import org.apache.paimon.mergetree.DropDeleteReader;
import org.apache.paimon.mergetree.MergeSorter;
import org.apache.paimon.mergetree.MergeTreeReaders;
import org.apache.paimon.mergetree.SortBufferWriteBuffer;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.mergetree.compact.IntervalPartition;
import org.apache.paimon.mergetree.compact.LookupMergeFunction;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.mergetree.compact.MergeFunctionWrapper;
import org.apache.paimon.mergetree.compact.ReducerMergeFunctionWrapper;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.NestedProjectedRow;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.TypeUtils;
import org.apache.paimon.utils.UserDefinedSeqComparator;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.MergeEngine.DEDUPLICATE;
import static org.apache.paimon.predicate.PredicateBuilder.containsFields;
import static org.apache.paimon.predicate.PredicateBuilder.splitAnd;

/**
 * An implementation for {@link KeyValueFileStore}, this class handle LSM merging and changelog row
 * kind things, it will force reading fields such as sequence and row_kind.
 *
 * @see RawFileSplitRead If in batch mode and reading raw files, it is recommended to use this read.
 */
public class MergeFileSplitRead implements SplitRead<KeyValue> {

    private final CoreOptions options;
    private final TableSchema tableSchema;
    private final RowType keyType;
    private final RowType physicalValueType;
    private final FileIO fileIO;
    private final KeyValueFileReaderFactory.Builder readerFactoryBuilder;
    private final Comparator<InternalRow> keyComparator;
    private final MergeFunctionFactory<KeyValue> mfFactory;
    private MergeSorter mergeSorter;
    private final List<String> sequenceFields;
    private final boolean sequenceOrder;

    @Nullable private RowType readKeyType;
    @Nullable private RowType outerReadType;
    @Nullable private IOManager ioManager;

    @Nullable private List<Predicate> filtersForKeys;
    @Nullable private List<Predicate> filtersForAll;

    private boolean forceKeepDelete = false;

    public MergeFileSplitRead(
            CoreOptions options,
            TableSchema schema,
            RowType keyType,
            RowType valueType,
            Comparator<InternalRow> keyComparator,
            MergeFunctionFactory<KeyValue> mfFactory,
            KeyValueFileReaderFactory.Builder readerFactoryBuilder) {
        this.options = options;
        this.tableSchema = schema;
        this.keyType = keyType;
        this.physicalValueType = valueType;
        this.readerFactoryBuilder = readerFactoryBuilder;
        this.fileIO = readerFactoryBuilder.fileIO();
        this.keyComparator = keyComparator;
        this.mfFactory = mfFactory;
        this.mergeSorter =
                new MergeSorter(
                        CoreOptions.fromMap(tableSchema.options()), keyType, valueType, null);
        this.sequenceFields = options.sequenceField();
        this.sequenceOrder = options.sequenceFieldSortOrderIsAscending();
    }

    public Comparator<InternalRow> keyComparator() {
        return keyComparator;
    }

    public MergeSorter mergeSorter() {
        return mergeSorter;
    }

    public TableSchema tableSchema() {
        return tableSchema;
    }

    public MergeFileSplitRead withReadKeyType(RowType readKeyType) {
        readerFactoryBuilder.withReadKeyType(readKeyType);
        this.readKeyType = readKeyType;
        return this;
    }

    @Override
    public MergeFileSplitRead withReadType(RowType readType) {
        RowType adjustedReadType = adjustReadType(readType);

        readerFactoryBuilder.withReadValueType(adjustedReadType);
        // The clustering merge buffers key-only deletes that can omit projected values.
        RowType bufferType =
                options.pkClusteringMergeOnRead()
                        ? TypeUtils.withNullableFieldsFrom(adjustedReadType, physicalValueType)
                        : adjustedReadType;
        // A previously created reader may still need its original spill serializer.
        if (!bufferType.equals(mergeSorter.valueType())) {
            mergeSorter =
                    new MergeSorter(
                            CoreOptions.fromMap(tableSchema.options()),
                            keyType,
                            bufferType,
                            ioManager);
        }

        // reset rather than latch: this method may be called again
        outerReadType = adjustedReadType != readType ? readType : null;

        return this;
    }

    /** Returns the value type required internally by the configured merge function. */
    public RowType adjustReadType(RowType readType) {
        RowType tableRowType = tableSchema.logicalRowType();
        RowType adjustedReadType = readType;

        if (!sequenceFields.isEmpty()) {
            // make sure actual readType contains sequence fields
            List<String> readFieldNames = readType.getFieldNames();
            List<DataField> extraFields = new ArrayList<>();
            for (String seqField : sequenceFields) {
                if (!readFieldNames.contains(seqField)) {
                    extraFields.add(tableRowType.getField(seqField));
                }
            }
            if (!extraFields.isEmpty()) {
                List<DataField> allFields = new ArrayList<>(readType.getFields());
                allFields.addAll(extraFields);
                adjustedReadType = new RowType(allFields);
            }
        }
        adjustedReadType = mfFactory.adjustReadType(adjustedReadType);
        return adjustedReadType;
    }

    @Override
    public MergeFileSplitRead withIOManager(IOManager ioManager) {
        this.ioManager = ioManager;
        this.mergeSorter.setIOManager(ioManager);
        if (mfFactory instanceof LookupMergeFunction.Factory) {
            ((LookupMergeFunction.Factory) mfFactory).withIOManager(ioManager);
        }
        return this;
    }

    @Override
    public MergeFileSplitRead withReadBatchSizer(ReadBatchSizer sizer) {
        readerFactoryBuilder.withReadBatchSizer(sizer);
        return this;
    }

    @Override
    public MergeFileSplitRead forceKeepDelete() {
        this.forceKeepDelete = true;
        return this;
    }

    @Override
    public MergeFileSplitRead withFilter(Predicate predicate) {
        if (predicate == null) {
            return this;
        }

        List<Predicate> allFilters = new ArrayList<>();
        List<Predicate> pkFilters = null;
        List<String> primaryKeys = tableSchema.trimmedPrimaryKeys();
        Set<String> nonPrimaryKeys =
                tableSchema.fieldNames().stream()
                        .filter(name -> !primaryKeys.contains(name))
                        .collect(Collectors.toSet());
        for (Predicate sub : splitAnd(predicate)) {
            allFilters.add(sub);
            if (!containsFields(sub, nonPrimaryKeys)) {
                if (pkFilters == null) {
                    pkFilters = new ArrayList<>();
                }
                // TODO Actually, the index is wrong, but it is OK.
                //  The orc filter just use name instead of index.
                pkFilters.add(sub);
            }
        }
        // Consider this case:
        // Denote (seqNumber, key, value) as a record. We have two overlapping runs in a section:
        //   * First run: (1, k1, 100), (2, k2, 200)
        //   * Second run: (3, k1, 10), (4, k2, 20)
        // If we push down filter "value >= 100" for this section, only the first run will be read,
        // and the second run is lost. This will produce incorrect results.
        //
        // So for sections with overlapping runs, we only push down key filters.
        // For sections with only one run, as each key only appears once, it is OK to push down
        // value filters.
        filtersForAll = allFilters;
        filtersForKeys = pkFilters;
        return this;
    }

    @Override
    public RecordReader<KeyValue> createReader(Split split) throws IOException {
        if (split instanceof DataSplit) {
            return createReader((DataSplit) split);
        } else if (split instanceof ChainSplit) {
            return createChainReader((ChainSplit) split);
        } else {
            throw new IllegalArgumentException(
                    "Un-supported split type: " + split.getClass().getName());
        }
    }

    public RecordReader<KeyValue> createReader(DataSplit split) throws IOException {
        if (split.isStreaming() || split.bucket() == BucketMode.POSTPONE_BUCKET) {
            return createNoMergeReader(
                    split.partition(),
                    split.bucket(),
                    split.dataFiles(),
                    split.deletionFiles().orElse(null),
                    split.isStreaming());
        }
        if (requiresClusteringMerge(split.dataFiles())) {
            return createClusteringReader(
                    split.partition(),
                    split.bucket(),
                    split.dataFiles(),
                    split.deletionFiles().orElse(null),
                    null,
                    forceKeepDelete);
        }
        return createMergeReader(
                split.partition(),
                split.bucket(),
                split.dataFiles(),
                split.deletionFiles().orElse(null),
                forceKeepDelete);
    }

    private boolean requiresClusteringMerge(List<DataFileMeta> files) {
        return options.pkClusteringMergeOnRead()
                && files.stream().anyMatch(file -> file.level() > 0);
    }

    private RecordReader<KeyValue> createClusteringReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable List<DeletionFile> deletionFiles,
            @Nullable RecordReader<KeyValue> postponeReader,
            boolean keepDelete)
            throws IOException {
        List<DataFileMeta> levelZeroFiles =
                files.stream().filter(file -> file.level() == 0).collect(Collectors.toList());
        DeletionVector.Factory dvFactory = DeletionVector.factory(fileIO, files, deletionFiles);
        boolean filterClusteredValues =
                postponeReader == null
                        && (levelZeroFiles.isEmpty()
                                || (filtersForAll != null
                                        && options.mergeEngine() == DEDUPLICATE
                                        && !options.ignoreDelete()
                                        && levelZeroFilesAreNewer(files)));
        KeyValueFileReaderFactory clusteredReaderFactory =
                readerFactoryBuilder.build(
                        partition,
                        bucket,
                        dvFactory,
                        false,
                        filterClusteredValues ? filtersForAll : filtersForKeys);
        List<ReaderSupplier<KeyValue>> clusteredFiles = new ArrayList<>();
        for (DataFileMeta file : files) {
            if (file.level() > 0) {
                clusteredFiles.add(() -> clusteredReaderFactory.createRecordReader(file));
            }
        }

        if (levelZeroFiles.isEmpty() && postponeReader == null) {
            return finishMergeReader(ConcatRecordReader.create(clusteredFiles), keepDelete);
        }

        RowType valueType = actualReadType();
        MergeFunctionFactory<KeyValue> mergeFunction = unwrapLookup(mfFactory);
        // L0 must retain every update to the selected keys, including updates that fail a
        // value predicate and still need to hide a matching clustered row.
        KeyValueFileReaderFactory levelZeroReaderFactory =
                filterClusteredValues
                        ? readerFactoryBuilder.build(
                                partition, bucket, dvFactory, false, filtersForKeys)
                        : clusteredReaderFactory;
        ReaderSupplier<KeyValue> levelZeroReader =
                () ->
                        MergeTreeReaders.readerForMergeTree(
                                new IntervalPartition(levelZeroFiles, keyComparator).partition(),
                                levelZeroReaderFactory,
                                keyComparator,
                                null,
                                new ReducerMergeFunctionWrapper(mergeFunction.create(valueType)),
                                mergeSorter);
        ReaderSupplier<KeyValue> pendingReader = levelZeroReader;
        if (postponeReader != null) {
            // Both pending streams are in primary-key order. The clustered stream has its own
            // physical order and is reconciled through the pending index.
            pendingReader =
                    levelZeroFiles.isEmpty()
                            ? () -> postponeReader
                            : () ->
                                    mergeSorter.mergeSortNoSpill(
                                            Arrays.asList(levelZeroReader, () -> postponeReader),
                                            keyComparator,
                                            null,
                                            new ReducerMergeFunctionWrapper(
                                                    mergeFunction.create(valueType)));
        }
        RecordReader<KeyValue> reader =
                ClusteringMergeReader.create(
                        options,
                        keyType,
                        mergeSorter.valueType(),
                        ioManager,
                        mergeFunction.create(valueType),
                        pendingReader,
                        () -> ConcatRecordReader.create(clusteredFiles));
        return finishMergeReader(reader, keepDelete);
    }

    /** Same as {@link #createMergeReader}, but always returns the rows in primary-key order. */
    public RecordReader<KeyValue> createKeyOrderedMergeReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable List<DeletionFile> deletionFiles,
            boolean keepDelete)
            throws IOException {
        if (!options.pkClusteringOverride() || files.stream().allMatch(file -> file.level() == 0)) {
            return createMergeReader(partition, bucket, files, deletionFiles, keepDelete);
        }

        // Clustered files are ordered by the clustering columns instead of the primary key.
        // Only spill when the caller provides an IO manager, regardless of write buffer settings.
        SortBufferWriteBuffer buffer =
                new SortBufferWriteBuffer(
                        keyType,
                        mergeSorter.valueType(),
                        null,
                        mergeSorter.memoryPool(),
                        ioManager != null,
                        MemorySize.MAX_VALUE,
                        options.localSortMaxNumFileHandles(),
                        options.spillCompressOptions(),
                        ioManager);
        try (RecordReader<KeyValue> reader =
                createClusteringReader(partition, bucket, files, deletionFiles, null, keepDelete)) {
            RecordReader.RecordIterator<KeyValue> batch;
            while ((batch = reader.readBatch()) != null) {
                try {
                    KeyValue record;
                    while ((record = batch.next()) != null) {
                        if (!buffer.put(
                                record.sequenceNumber(),
                                record.valueKind(),
                                record.key(),
                                record.value())) {
                            throw new IOException(
                                    "Sort buffer for clustered files is full. Provide an IO manager "
                                            + "via withIOManager or increase sort-spill-buffer-size.");
                        }
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
            // Even an empty in-memory iterator would reserve pages needed by the other side.
            if (buffer.isEmpty()) {
                buffer.clear();
                return new EmptyRecordReader<>();
            }
            // Both sides of the diff sort with the same memory pool.
            if (ioManager != null) {
                buffer.flushMemory();
            }
            return buffer.createReader(
                    keyComparator, unwrapLookup(mfFactory).create(actualReadType()));
        } catch (IOException | RuntimeException e) {
            buffer.clear();
            throw e;
        }
    }

    private static boolean levelZeroFilesAreNewer(List<DataFileMeta> files) {
        long minLevelZero = Long.MAX_VALUE;
        long maxClustered = Long.MIN_VALUE;
        for (DataFileMeta file : files) {
            if (file.level() == 0) {
                minLevelZero = Math.min(minLevelZero, file.minSequenceNumber());
            } else {
                maxClustered = Math.max(maxClustered, file.maxSequenceNumber());
            }
        }
        // A missing clustered row can only change the result if it could beat an L0 version.
        return maxClustered >= 0 && maxClustered < minLevelZero;
    }

    /** Reads a writer-grouped postpone split with key predicates only. */
    public RecordReader<KeyValue> createPostponeReader(DataSplit split) throws IOException {
        if (split.isStreaming() || split.bucket() != BucketMode.POSTPONE_BUCKET) {
            throw new IllegalArgumentException(
                    "Postpone reader requires a batch split from the postpone bucket.");
        }
        return createNoMergeReader(
                split.partition(),
                split.bucket(),
                split.dataFiles(),
                split.deletionFiles().orElse(null),
                true);
    }

    public RecordReader<KeyValue> createChainReader(ChainSplit chainSplit) throws IOException {
        List<DataFileMeta> files = chainSplit.dataFiles();
        ChainReadContext chainReadContext =
                new ChainReadContext.Builder()
                        .withLogicalPartition(chainSplit.logicalPartition())
                        .withFileBranchPathMapping(chainSplit.fileBranchMapping())
                        .withFileBucketPathMapping(chainSplit.fileBucketPathMapping())
                        .build();
        DeletionVector.Factory dvFactory =
                DeletionVector.factory(fileIO, files, chainSplit.deletionFiles().orElse(null));
        ChainKeyValueFileReaderFactory.Builder builder =
                ChainKeyValueFileReaderFactory.newBuilder(readerFactoryBuilder);
        ChainKeyValueFileReaderFactory overlappedSectionFactory =
                builder.build(null, dvFactory, false, filtersForKeys, chainReadContext);
        ChainKeyValueFileReaderFactory nonOverlappedSectionFactory =
                builder.build(null, dvFactory, false, filtersForAll, chainReadContext);
        return createMergeReader(
                files,
                overlappedSectionFactory,
                nonOverlappedSectionFactory,
                forceKeepDelete,
                new ReducerMergeFunctionWrapper(unwrapLookup(mfFactory).create(actualReadType())));
    }

    public RecordReader<KeyValue> createMergeReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable List<DeletionFile> deletionFiles,
            boolean keepDelete)
            throws IOException {
        return createMergeReader(partition, bucket, files, deletionFiles, keepDelete, true);
    }

    /** DIFF consumes unprojected keys and values until both sides have been compared. */
    public RecordReader<KeyValue> createMergeReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable List<DeletionFile> deletionFiles,
            boolean keepDelete,
            boolean projectOutput)
            throws IOException {
        DeletionVector.Factory dvFactory = DeletionVector.factory(fileIO, files, deletionFiles);
        // A single run has unique keys. The reducer forwards its rows without aggregating.
        RowType outputType = projectOutput ? outerReadType : null;
        KeyValueFileReaderFactory.Builder singleRunBuilder =
                outputType == null
                        ? readerFactoryBuilder
                        : readerFactoryBuilder
                                .copyWithoutProjection()
                                .withReadValueType(outputType);
        RecordReader<KeyValue> reader =
                readSections(
                        files,
                        readerFactoryBuilder.build(
                                partition, bucket, dvFactory, false, filtersForKeys),
                        singleRunBuilder.build(partition, bucket, dvFactory, false, filtersForAll),
                        new ReducerMergeFunctionWrapper(mfFactory.create(actualReadType())),
                        projectOutput);
        if (!keepDelete) {
            reader = new DropDeleteReader(reader);
        }
        return projectOutput ? projectKey(reader) : reader;
    }

    public RecordReader<KeyValue> createMergeReader(
            List<DataFileMeta> files,
            KeyValueFileReaderFactory overlappedSectionFactory,
            KeyValueFileReaderFactory nonOverlappedSectionFactory,
            boolean keepDelete,
            MergeFunctionWrapper<KeyValue> mergeFuncWrapper)
            throws IOException {
        return finishMergeReader(
                readSections(
                        files,
                        overlappedSectionFactory,
                        nonOverlappedSectionFactory,
                        mergeFuncWrapper,
                        false),
                keepDelete);
    }

    private RecordReader<KeyValue> readSections(
            List<DataFileMeta> files,
            KeyValueFileReaderFactory overlappedSectionFactory,
            KeyValueFileReaderFactory nonOverlappedSectionFactory,
            MergeFunctionWrapper<KeyValue> mergeFuncWrapper,
            boolean projectMerged)
            throws IOException {
        // Section suppliers run lazily, possibly after the next reader changes the projection.
        RowType inputType = actualReadType();
        MergeSorter sorter = mergeSorter;
        UserDefinedSeqComparator comparator = createUdsComparator();
        RowType outputType = outerReadType;
        List<ReaderSupplier<KeyValue>> sectionReaders = new ArrayList<>();
        for (List<SortedRun> section : new IntervalPartition(files, keyComparator).partition()) {
            boolean overlap = section.size() > 1;
            sectionReaders.add(
                    () -> {
                        RecordReader<KeyValue> reader =
                                MergeTreeReaders.readerForSection(
                                        section,
                                        overlap
                                                ? overlappedSectionFactory
                                                : nonOverlappedSectionFactory,
                                        keyComparator,
                                        comparator,
                                        mergeFuncWrapper,
                                        sorter);
                        // Align merged sections with the already pruned single-run sections.
                        return overlap && projectMerged
                                ? projectValues(reader, inputType, outputType)
                                : reader;
                    });
        }
        return ConcatRecordReader.create(sectionReaders);
    }

    /**
     * Merges one real-bucket split with routed postpone records.
     *
     * <p>The postpone reader is consumed and closed eagerly. Its input order defines sequence
     * numbers after the real files, while user-defined sequence fields take precedence. A null
     * split represents a postpone-only bucket.
     */
    public RecordReader<KeyValue> createPostponeMergeReader(
            @Nullable DataSplit realSplit, RecordReader<KeyValue> postponeRecords)
            throws IOException {
        List<DataFileMeta> realFiles =
                realSplit == null ? Collections.emptyList() : realSplit.dataFiles();

        RowType valueType = actualReadType();
        UserDefinedSeqComparator udsComparator = null;
        SortBufferWriteBuffer postponeBuffer = null;
        long nextSequenceNumber = -1L;
        try (RecordReader<KeyValue> records = postponeRecords) {
            RecordReader.RecordIterator<KeyValue> batch;
            while ((batch = records.readBatch()) != null) {
                try {
                    KeyValue record;
                    while ((record = batch.next()) != null) {
                        if (postponeBuffer == null) {
                            for (DataFileMeta file : realFiles) {
                                nextSequenceNumber =
                                        Math.max(nextSequenceNumber, file.maxSequenceNumber());
                            }
                            udsComparator = createUdsComparator();
                            postponeBuffer =
                                    new SortBufferWriteBuffer(
                                            keyType,
                                            mergeSorter.valueType(),
                                            udsComparator,
                                            mergeSorter.memoryPool(),
                                            options.writeBufferSpillable(),
                                            options.writeBufferSpillDiskSize(),
                                            options.localSortMaxNumFileHandles(),
                                            options.spillCompressOptions(),
                                            ioManager);
                        }
                        nextSequenceNumber = Math.addExact(nextSequenceNumber, 1L);
                        if (!postponeBuffer.put(
                                nextSequenceNumber,
                                record.valueKind(),
                                record.key(),
                                record.value())) {
                            throw new IOException(
                                    "Postpone merge read buffer is full. Enable write-buffer-spillable or increase sort-spill-buffer-size.");
                        }
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        } catch (IOException | RuntimeException e) {
            if (postponeBuffer != null) {
                postponeBuffer.clear();
            }
            throw e;
        }

        if (postponeBuffer == null) {
            return realSplit == null ? new EmptyRecordReader<>() : createReader(realSplit);
        }

        final RecordReader<KeyValue> postponeReader;
        try {
            postponeReader =
                    postponeBuffer.createReader(keyComparator, mfFactory.create(valueType));
        } catch (IOException | RuntimeException e) {
            postponeBuffer.clear();
            throw e;
        }

        if (realFiles.isEmpty()) {
            return finishMergeReader(postponeReader, forceKeepDelete);
        }

        // Postpone records make real-file value filters unsafe before the final merge.
        final RecordReader<KeyValue> realBucketReader;
        try {
            if (requiresClusteringMerge(realFiles)) {
                return createClusteringReader(
                        realSplit.partition(),
                        realSplit.bucket(),
                        realFiles,
                        realSplit.deletionFiles().orElse(null),
                        postponeReader,
                        forceKeepDelete);
            }
            DeletionVector.Factory dvFactory =
                    DeletionVector.factory(
                            fileIO, realFiles, realSplit.deletionFiles().orElse(null));
            KeyValueFileReaderFactory realFileReaderFactory =
                    readerFactoryBuilder.build(
                            realSplit.partition(),
                            realSplit.bucket(),
                            dvFactory,
                            false,
                            filtersForKeys);
            realBucketReader =
                    MergeTreeReaders.readerForMergeTree(
                            new IntervalPartition(realFiles, keyComparator).partition(),
                            realFileReaderFactory,
                            keyComparator,
                            udsComparator,
                            new ReducerMergeFunctionWrapper(mfFactory.create(valueType)),
                            mergeSorter);
        } catch (IOException | RuntimeException e) {
            closeAndSuppress(postponeReader, e);
            throw e;
        }

        RecordReader<KeyValue> reader;
        try {
            reader =
                    mergeSorter.mergeSortNoSpill(
                            Arrays.asList(() -> realBucketReader, () -> postponeReader),
                            keyComparator,
                            udsComparator,
                            new ReducerMergeFunctionWrapper(mfFactory.create(valueType)));
        } catch (IOException | RuntimeException e) {
            closeAndSuppress(realBucketReader, e);
            closeAndSuppress(postponeReader, e);
            throw e;
        }
        return finishMergeReader(reader, forceKeepDelete);
    }

    private static void closeAndSuppress(RecordReader<?> reader, Exception exception) {
        try {
            reader.close();
        } catch (IOException closeException) {
            exception.addSuppressed(closeException);
        }
    }

    private RecordReader<KeyValue> finishMergeReader(
            RecordReader<KeyValue> reader, boolean keepDelete) {

        if (!keepDelete) {
            reader = new DropDeleteReader(reader);
        }

        return projectValues(projectKey(reader), outerReadType);
    }

    public RecordReader<KeyValue> createNoMergeReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable List<DeletionFile> deletionFiles,
            boolean onlyFilterKey)
            throws IOException {
        // Concatenation needs no merge-only fields. Keep the merge builder intact for later splits.
        KeyValueFileReaderFactory.Builder builder = readerFactoryBuilder;
        if (outerReadType != null) {
            builder =
                    readerFactoryBuilder
                            .copyWithoutProjection()
                            .withReadKeyType(
                                    readKeyType == null
                                            ? readerFactoryBuilder.keyType()
                                            : readKeyType)
                            .withReadValueType(outerReadType);
        }
        KeyValueFileReaderFactory readerFactory =
                builder.build(
                        partition,
                        bucket,
                        DeletionVector.factory(fileIO, files, deletionFiles),
                        true,
                        onlyFilterKey ? filtersForKeys : filtersForAll);
        List<ReaderSupplier<KeyValue>> suppliers = new ArrayList<>();
        for (DataFileMeta file : files) {
            suppliers.add(() -> readerFactory.createRecordReader(file));
        }

        return ConcatRecordReader.create(suppliers);
    }

    /**
     * Returns the pushed read type if {@link #withReadType(RowType)} was called, else the default
     * read type. This is the value layout the merge, comparator and serializer run on internally;
     * when fields were added or expanded for merging, {@link #createMergeReader} projects its
     * output back to {@code outerReadType}, so the emitted rows can be narrower than this type.
     */
    public RowType actualReadType() {
        return readerFactoryBuilder.readValueType();
    }

    private RecordReader<KeyValue> projectKey(RecordReader<KeyValue> reader) {
        if (readKeyType == null) {
            return reader;
        }

        ProjectedRow projectedRow = ProjectedRow.from(readKeyType, tableSchema.logicalRowType());
        return reader.transform(kv -> kv.replaceKey(projectedRow.replaceRow(kv.key())));
    }

    /** Projects merged values, defaulting to the original read projection if none is supplied. */
    public RecordReader<KeyValue> projectValues(
            RecordReader<KeyValue> reader, @Nullable RowType requested) {
        return projectValues(
                reader, actualReadType(), requested == null ? outerReadType : requested);
    }

    private static RecordReader<KeyValue> projectValues(
            RecordReader<KeyValue> reader, RowType inputType, @Nullable RowType outputType) {
        if (outputType == null) {
            return reader;
        }
        NestedProjectedRow projection;
        try {
            projection = NestedProjectedRow.create(inputType, outputType);
        } catch (RuntimeException e) {
            closeAndSuppress(reader, e);
            throw e;
        }
        return projection == null
                ? reader
                : reader.transform(kv -> kv.replaceValue(projection.replaceRow(kv.value())));
    }

    @Nullable
    public UserDefinedSeqComparator createUdsComparator() {
        return UserDefinedSeqComparator.create(actualReadType(), sequenceFields, sequenceOrder);
    }

    private static MergeFunctionFactory<KeyValue> unwrapLookup(
            MergeFunctionFactory<KeyValue> factory) {
        return factory instanceof LookupMergeFunction.Factory
                ? ((LookupMergeFunction.Factory) factory).wrapped()
                : factory;
    }
}
