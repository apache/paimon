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
import org.apache.paimon.casting.CastedRow;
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
import org.apache.paimon.mergetree.compact.aggregate.AggregateMergeFunction;
import org.apache.paimon.mergetree.compact.aggregate.AggregateReadType;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.NestedProjectedRow;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.TypeUtils;
import org.apache.paimon.utils.UserDefinedSeqComparator;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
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
    private final Set<Pair<Integer, String>> knownFieldNames = new HashSet<>();
    private Iterator<Long> remainingSchemaIds = Collections.emptyIterator();
    private long highestSchemaId = -1;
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
    @Nullable private RowType readTypeWithoutRetracts;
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

    /** Only array aggregations need to defer nested projection until after DIFF. */
    @Nullable
    public RowType nestedDiffProjection(@Nullable RowType requested) {
        MergeFunctionFactory<KeyValue> factory = unwrapLookup(mfFactory);
        if (!(factory instanceof AggregateMergeFunction.Factory)) {
            return null;
        }
        AggregateMergeFunction.Factory aggregate = (AggregateMergeFunction.Factory) factory;
        RowType output = outerReadType == null ? actualReadType() : outerReadType;
        if (aggregate.hasNestedProjection(output)
                || (requested != null && aggregate.hasNestedProjection(requested))) {
            return requested == null ? output : requested;
        }
        return null;
    }

    /** Compare full rows for two sides, or push down the projection for a single side. */
    public MergeFileSplitRead forDiff(RowType projection, boolean compareValues) {
        // Validate aliases before a single run can push them down by ID.
        if (!projection.isPrunedFrom(physicalValueType)) {
            NestedProjectedRow.create(physicalValueType, projection, this::isKnownProjection);
        }
        RowType input =
                AggregateReadType.forDiff(physicalValueType, projection, compareValues, options);
        MergeFileSplitRead copy =
                new MergeFileSplitRead(
                        options,
                        tableSchema,
                        keyType,
                        compareValues ? input : physicalValueType,
                        keyComparator,
                        mfFactory,
                        readerFactoryBuilder.copyWithoutProjection().withReadValueType(input));
        // The split reader must not reopen schema history for aliases already checked above.
        copy.knownFieldNames.addAll(knownFieldNames);
        copy.filtersForKeys = filtersForKeys;
        copy.filtersForAll = filtersForAll;
        if (ioManager != null) {
            copy.withIOManager(ioManager);
        }
        // An existing ROW with only missing children must compare differently from NULL.
        copy.readerFactoryBuilder.preserveRowStructure();
        return compareValues ? copy : copy.withReadType(input);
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
        RowType withSequence = withSequenceFields(readType);
        RowType mergeType = mfFactory.adjustReadType(withSequence);

        // Resolve both layouts once per projection. Inspect file statistics only if they differ.
        readTypeWithoutRetracts = null;
        MergeFunctionFactory<KeyValue> unwrapped = unwrapLookup(mfFactory);
        if (mergeType != withSequence && unwrapped instanceof AggregateMergeFunction.Factory) {
            RowType pruned =
                    ((AggregateMergeFunction.Factory) unwrapped)
                            .adjustReadTypeWithoutRetracts(withSequence);
            if (!pruned.equals(mergeType)) {
                readTypeWithoutRetracts = pruned;
            }
        }
        readerFactoryBuilder.withReadValueType(mergeType);
        mergeSorter = sorterFor(mergeType);
        outerReadType = mergeType == readType ? null : readType;
        return this;
    }

    private MergeSorter sorterFor(RowType valueType) {
        // The clustering merge buffers key-only deletes that can omit projected values.
        RowType bufferType =
                options.pkClusteringMergeOnRead()
                        ? TypeUtils.withNullableFieldsFrom(valueType, physicalValueType)
                        : valueType;
        // A previously created reader may still need its original spill serializer.
        return bufferType.equals(mergeSorter.valueType())
                ? mergeSorter
                : new MergeSorter(
                        CoreOptions.fromMap(tableSchema.options()), keyType, bufferType, ioManager);
    }

    /** Returns the value type required internally by the configured merge function. */
    public RowType adjustReadType(RowType readType) {
        return mfFactory.adjustReadType(withSequenceFields(readType));
    }

    private RowType withSequenceFields(RowType readType) {
        List<DataField> fields = null;
        MergeFunctionFactory<KeyValue> factory = unwrapLookup(mfFactory);
        if (factory instanceof AggregateMergeFunction.Factory
                && ((AggregateMergeFunction.Factory) factory).hasNestedProjection(readType)) {
            readType = AggregateReadType.bindFields(readType, physicalValueType, options);
        }
        for (String name : sequenceFields) {
            if (readType.getFieldIndex(name) < 0) {
                if (fields == null) {
                    fields = new ArrayList<>(readType.getFields());
                }
                fields.add(tableSchema.logicalRowType().getField(name));
            }
        }
        return fields == null ? readType : readType.copy(fields);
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
            return createClusteringReader(split, null);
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
            DataSplit split, @Nullable RecordReader<KeyValue> postponeReader) throws IOException {
        List<DataFileMeta> files = split.dataFiles();
        List<DataFileMeta> levelZeroFiles =
                files.stream().filter(file -> file.level() == 0).collect(Collectors.toList());
        DeletionVector.Factory dvFactory =
                DeletionVector.factory(fileIO, files, split.deletionFiles().orElse(null));
        boolean filterClusteredValues =
                postponeReader == null
                        && (levelZeroFiles.isEmpty()
                                || (filtersForAll != null
                                        && options.mergeEngine() == DEDUPLICATE
                                        && !options.ignoreDelete()
                                        && levelZeroFilesAreNewer(files)));
        KeyValueFileReaderFactory clusteredReaderFactory =
                readerFactoryBuilder.build(
                        split.partition(),
                        split.bucket(),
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
            return finishMergeReader(ConcatRecordReader.create(clusteredFiles), forceKeepDelete);
        }

        RowType valueType = actualReadType();
        MergeFunctionFactory<KeyValue> mergeFunction = unwrapLookup(mfFactory);
        // L0 must retain every update to the selected keys, including updates that fail a
        // value predicate and still need to hide a matching clustered row.
        KeyValueFileReaderFactory levelZeroReaderFactory =
                filterClusteredValues
                        ? readerFactoryBuilder.build(
                                split.partition(), split.bucket(), dvFactory, false, filtersForKeys)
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
        return finishMergeReader(reader, forceKeepDelete);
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
        List<DeletionFile> deletionFiles = chainSplit.deletionFiles().orElse(null);
        ChainReadContext chainReadContext =
                new ChainReadContext.Builder()
                        .withLogicalPartition(chainSplit.logicalPartition())
                        .withFileBranchPathMapping(chainSplit.fileBranchMapping())
                        .withFileBucketPathMapping(chainSplit.fileBucketPathMapping())
                        .build();
        DeletionFile.Factory exposedDeletes = DeletionFile.factory(files, deletionFiles);
        DeletionVector.Factory dvFactory = DeletionVector.factory(fileIO, exposedDeletes);
        RecordReader<KeyValue> reader =
                readSections(
                        files,
                        type ->
                                ChainKeyValueFileReaderFactory.newBuilder(builderFor(type))
                                        .build(
                                                null,
                                                dvFactory,
                                                false,
                                                filtersForKeys,
                                                chainReadContext),
                        () ->
                                ChainKeyValueFileReaderFactory.newBuilder(builderFor(outerReadType))
                                        .build(
                                                null,
                                                dvFactory,
                                                false,
                                                filtersForAll,
                                                chainReadContext),
                        type ->
                                new ReducerMergeFunctionWrapper(
                                        unwrapLookup(mfFactory).create(type)),
                        exposedDeletes,
                        outerReadType);
        return filterAndProjectKey(reader, forceKeepDelete);
    }

    private KeyValueFileReaderFactory.Builder builderFor(@Nullable RowType type) {
        return type == null || type.equals(actualReadType())
                ? readerFactoryBuilder
                : readerFactoryBuilder.copyWithoutProjection().withReadValueType(type);
    }

    public RecordReader<KeyValue> createMergeReader(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable List<DeletionFile> deletionFiles,
            boolean keepDelete)
            throws IOException {
        RecordReader<KeyValue> reader =
                readFiles(partition, bucket, files, deletionFiles, outerReadType);
        return filterAndProjectKey(reader, keepDelete);
    }

    private RecordReader<KeyValue> readFiles(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> files,
            @Nullable List<DeletionFile> deletionFiles,
            @Nullable RowType outputType)
            throws IOException {
        DeletionVector.Factory dvFactory = DeletionVector.factory(fileIO, files, deletionFiles);
        return readSections(
                files,
                type -> builderFor(type).build(partition, bucket, dvFactory, false, filtersForKeys),
                () ->
                        builderFor(outputType)
                                .build(partition, bucket, dvFactory, false, filtersForAll),
                type -> new ReducerMergeFunctionWrapper(mfFactory.create(type)),
                null,
                outputType);
    }

    public RecordReader<KeyValue> createMergeReader(
            List<DataFileMeta> files,
            KeyValueFileReaderFactory overlappedSectionFactory,
            KeyValueFileReaderFactory nonOverlappedSectionFactory,
            boolean keepDelete,
            MergeFunctionWrapper<KeyValue> mergeFuncWrapper)
            throws IOException {
        RecordReader<KeyValue> reader =
                readSections(
                        files,
                        type -> overlappedSectionFactory,
                        () -> nonOverlappedSectionFactory,
                        type -> mergeFuncWrapper,
                        null,
                        null);
        return finishMergeReader(reader, keepDelete);
    }

    private RecordReader<KeyValue> readSections(
            List<DataFileMeta> files,
            Function<RowType, KeyValueFileReaderFactory> mergeFactory,
            Supplier<KeyValueFileReaderFactory> singleRunFactory,
            Function<RowType, MergeFunctionWrapper<KeyValue>> mergeFunction,
            @Nullable DeletionFile.Factory exposedDeletes,
            @Nullable RowType outputType)
            throws IOException {
        // Sections are consumed sequentially. Build each merge layout at most once per split.
        RowType inputType = actualReadType();
        Function<RowType, SectionReader> merged =
                type ->
                        sectionReader(
                                mergeFactory.apply(type),
                                mergeFunction.apply(type),
                                type,
                                outputType);
        LazyField<SectionReader> regular = new LazyField<>(() -> merged.apply(inputType));
        // Only sections projected here can change their merge layout. DIFF compares both
        // sides with the same serializer before applying its output projection.
        RowType noRetractType = outputType == null ? null : readTypeWithoutRetracts;
        LazyField<SectionReader> withoutRetracts =
                noRetractType == null ? null : new LazyField<>(() -> merged.apply(noRetractType));
        // Single runs have unique keys and already read the requested output fields.
        LazyField<SectionReader> single =
                new LazyField<>(
                        () ->
                                sectionReader(
                                        singleRunFactory.get(),
                                        mergeFunction.apply(inputType),
                                        inputType,
                                        null));

        List<List<SortedRun>> sections = new IntervalPartition(files, keyComparator).partition();
        List<ReaderSupplier<KeyValue>> sectionReaders = new ArrayList<>(sections.size());
        for (List<SortedRun> section : sections) {
            // Bind the layout now. The shared read may be reconfigured before the supplier runs.
            SectionReader reader;
            if (section.size() == 1) {
                reader = single.get();
            } else if (withoutRetracts != null && hasNoRetracts(section, exposedDeletes)) {
                reader = withoutRetracts.get();
            } else {
                reader = regular.get();
            }
            sectionReaders.add(() -> reader.read(section));
        }
        return ConcatRecordReader.create(sectionReaders);
    }

    private static boolean hasNoRetracts(
            List<SortedRun> section, @Nullable DeletionFile.Factory exposedDeletes)
            throws IOException {
        for (SortedRun run : section) {
            for (DataFileMeta file : run.files()) {
                // Unknown statistics cannot rule out DELETE or UPDATE_BEFORE.
                if (file.deleteRowCount().orElse(-1L) != 0L) {
                    return false;
                }
                // Ordinary reads filter deleted positions. Only chain reads expose them as
                // DELETE rows, and only in the section containing the affected file.
                if (exposedDeletes != null && exposedDeletes.create(file.fileName()).isPresent()) {
                    return false;
                }
            }
        }
        return true;
    }

    private SectionReader sectionReader(
            KeyValueFileReaderFactory factory,
            MergeFunctionWrapper<KeyValue> mergeFunction,
            RowType inputType,
            @Nullable RowType outputType) {
        MergeSorter sorter = sorterFor(inputType);
        UserDefinedSeqComparator comparator = createUdsComparator(inputType);
        Function<KeyValue, KeyValue> projection = valueProjection(inputType, outputType);
        return section -> {
            RecordReader<KeyValue> reader =
                    MergeTreeReaders.readerForSection(
                            section, factory, keyComparator, comparator, mergeFunction, sorter);
            return projection == null ? reader : reader.transform(projection);
        };
    }

    @FunctionalInterface
    private interface SectionReader {
        RecordReader<KeyValue> read(List<SortedRun> section) throws IOException;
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
        // Prune the real bucket only if both the files and the buffered records exclude retracts.
        boolean canPrune =
                readTypeWithoutRetracts != null
                        && !realFiles.isEmpty()
                        && !requiresClusteringMerge(realFiles)
                        && realFiles.stream()
                                .allMatch(file -> file.deleteRowCount().orElse(-1L) == 0L);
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
                        canPrune = canPrune && !record.valueKind().isRetract();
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

        final RecordReader<KeyValue> buffered;
        try {
            buffered = postponeBuffer.createReader(keyComparator, mfFactory.create(valueType));
        } catch (IOException | RuntimeException e) {
            postponeBuffer.clear();
            throw e;
        }

        if (realFiles.isEmpty()) {
            return finishMergeReader(buffered, forceKeepDelete);
        }

        // Postpone records make real-file value filters unsafe before the final merge.
        RowType mergeType = canPrune ? readTypeWithoutRetracts : valueType;
        RecordReader<KeyValue> postponeReader =
                canPrune ? projectValues(buffered, valueType, mergeType) : buffered;
        final RecordReader<KeyValue> realBucketReader;
        final MergeSorter sorter;
        try {
            if (requiresClusteringMerge(realFiles)) {
                return createClusteringReader(realSplit, postponeReader);
            }
            sorter = sorterFor(mergeType);
            if (canPrune) {
                udsComparator = createUdsComparator(mergeType);
            }
            DeletionVector.Factory dvFactory =
                    DeletionVector.factory(
                            fileIO, realFiles, realSplit.deletionFiles().orElse(null));
            KeyValueFileReaderFactory realFileReaderFactory =
                    builderFor(mergeType)
                            .build(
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
                            new ReducerMergeFunctionWrapper(mfFactory.create(mergeType)),
                            sorter);
        } catch (IOException | RuntimeException e) {
            closeAndSuppress(postponeReader, e);
            throw e;
        }

        RecordReader<KeyValue> reader;
        try {
            reader =
                    sorter.mergeSortNoSpill(
                            Arrays.asList(() -> realBucketReader, () -> postponeReader),
                            keyComparator,
                            udsComparator,
                            new ReducerMergeFunctionWrapper(mfFactory.create(mergeType)));
        } catch (IOException | RuntimeException e) {
            closeAndSuppress(realBucketReader, e);
            closeAndSuppress(postponeReader, e);
            throw e;
        }
        return projectValues(
                filterAndProjectKey(reader, forceKeepDelete), mergeType, outerReadType);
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

        return projectValues(
                filterAndProjectKey(reader, keepDelete), actualReadType(), outerReadType);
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
     * read type. This includes fields required for merging. A snapshot split without retractions
     * can use a narrower layout internally. The output is projected back to {@code outerReadType}.
     */
    public RowType actualReadType() {
        return readerFactoryBuilder.readValueType();
    }

    private RecordReader<KeyValue> filterAndProjectKey(
            RecordReader<KeyValue> reader, boolean keepDelete) {
        if (!keepDelete) {
            reader = new DropDeleteReader(reader);
        }
        if (readKeyType == null) {
            return reader;
        }

        ProjectedRow projectedRow = ProjectedRow.from(readKeyType, tableSchema.logicalRowType());
        return reader.transform(kv -> kv.replaceKey(projectedRow.replaceRow(kv.key())));
    }

    /** Projects the merged values after the last comparison. */
    public RecordReader<KeyValue> projectValues(
            RecordReader<KeyValue> reader, @Nullable RowType requested) {
        return projectValues(
                reader, outerReadType == null ? actualReadType() : outerReadType, requested);
    }

    private RecordReader<KeyValue> projectValues(
            RecordReader<KeyValue> reader, RowType inputType, @Nullable RowType outputType) {
        Function<KeyValue, KeyValue> projection;
        try {
            projection = valueProjection(inputType, outputType);
        } catch (RuntimeException e) {
            closeAndSuppress(reader, e);
            throw e;
        }
        return projection == null ? reader : reader.transform(projection);
    }

    private boolean isKnownProjection(@Nullable DataField source, DataField field) {
        // An existing ID under a different parent is not a missing historical child.
        if (source == null && field.id() <= tableSchema.highestFieldId()) {
            Set<Integer> ids = new HashSet<>();
            tableSchema.logicalRowType().collectFieldIds(ids);
            if (ids.contains(field.id())) {
                return false;
            }
        }
        // DIFF can project a merge reader configured with an older field name.
        if (knownFieldNames.isEmpty()) {
            SchemaEvolutionUtil.collectFieldNames(tableSchema.logicalRowType(), knownFieldNames);
        }
        Pair<Integer, String> name = Pair.of(field.id(), field.name());
        if (findFieldName(name)) {
            return true;
        }

        // A reused reader may see a projection from a schema created after its last scan.
        remainingSchemaIds =
                readerFactoryBuilder.schemaManager().listAllIds().stream()
                        .filter(id -> id > highestSchemaId && id != tableSchema.id())
                        .sorted(Comparator.reverseOrder())
                        .iterator();
        return findFieldName(name);
    }

    private boolean findFieldName(Pair<Integer, String> name) {
        SchemaManager schemas = readerFactoryBuilder.schemaManager();
        while (!knownFieldNames.contains(name)) {
            if (!remainingSchemaIds.hasNext()) {
                return false;
            }
            long id = remainingSchemaIds.next();
            SchemaEvolutionUtil.collectFieldNames(
                    schemas.schema(id).logicalRowType(), knownFieldNames);
            highestSchemaId = Math.max(highestSchemaId, id);
        }
        return true;
    }

    @Nullable
    private Function<KeyValue, KeyValue> valueProjection(
            RowType inputType, @Nullable RowType outputType) {
        if (outputType == null) {
            return null;
        }
        NestedProjectedRow projection =
                NestedProjectedRow.create(inputType, outputType, this::isKnownProjection);
        if (projection == null) {
            return null;
        }
        CastedRow cast =
                unwrapLookup(mfFactory) instanceof AggregateMergeFunction.Factory
                        ? AggregateReadType.outputCast(inputType, outputType)
                        : null;
        return cast == null
                ? kv -> kv.replaceValue(projection.replaceRow(kv.value()))
                : kv -> kv.replaceValue(projection.replaceRow(cast.replaceRow(kv.value())));
    }

    @Nullable
    public UserDefinedSeqComparator createUdsComparator() {
        return createUdsComparator(actualReadType());
    }

    @Nullable
    private UserDefinedSeqComparator createUdsComparator(RowType input) {
        return UserDefinedSeqComparator.create(input, sequenceFields, sequenceOrder);
    }

    private static MergeFunctionFactory<KeyValue> unwrapLookup(
            MergeFunctionFactory<KeyValue> factory) {
        return factory instanceof LookupMergeFunction.Factory
                ? ((LookupMergeFunction.Factory) factory).wrapped()
                : factory;
    }
}
