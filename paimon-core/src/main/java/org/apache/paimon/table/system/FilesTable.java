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

package org.apache.paimon.table.system;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.casting.CastExecutor;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.LazyGenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.LeafPredicateExtractor;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStatsEvolution;
import org.apache.paimon.stats.SimpleStatsEvolutions;
import org.apache.paimon.table.ChainTableFileStoreTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.ReadonlyTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.AbstractBatchTableScan;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadOnceTableScan;
import org.apache.paimon.table.source.SingletonSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.IteratorRecordReader;
import org.apache.paimon.utils.PartitionPredicateHelper;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.RowDataToObjectArrayConverter;
import org.apache.paimon.utils.SerializationUtils;

import org.apache.paimon.shade.guava30.com.google.common.collect.Iterators;

import javax.annotation.Nullable;

import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;

/** A {@link Table} for showing files of a snapshot in specific table. */
public class FilesTable implements ReadonlyTable {

    private static final long serialVersionUID = 1L;

    public static final String FILES = "files";

    public static final RowType TABLE_TYPE =
            new RowType(
                    Arrays.asList(
                            new DataField(0, "partition", SerializationUtils.newStringType(true)),
                            new DataField(1, "bucket", new IntType(false)),
                            new DataField(2, "file_path", SerializationUtils.newStringType(false)),
                            new DataField(
                                    3, "file_format", SerializationUtils.newStringType(false)),
                            new DataField(4, "schema_id", new BigIntType(false)),
                            new DataField(5, "level", new IntType(false)),
                            new DataField(6, "record_count", new BigIntType(false)),
                            new DataField(7, "file_size_in_bytes", new BigIntType(false)),
                            new DataField(8, "min_key", SerializationUtils.newStringType(true)),
                            new DataField(9, "max_key", SerializationUtils.newStringType(true)),
                            new DataField(
                                    10,
                                    "null_value_counts",
                                    SerializationUtils.newStringType(false)),
                            new DataField(
                                    11, "min_value_stats", SerializationUtils.newStringType(false)),
                            new DataField(
                                    12, "max_value_stats", SerializationUtils.newStringType(false)),
                            new DataField(13, "min_sequence_number", new BigIntType(true)),
                            new DataField(14, "max_sequence_number", new BigIntType(true)),
                            new DataField(15, "creation_time", DataTypes.TIMESTAMP_MILLIS()),
                            new DataField(16, "deleteRowCount", DataTypes.BIGINT()),
                            new DataField(17, "file_source", DataTypes.STRING()),
                            new DataField(18, "first_row_id", DataTypes.BIGINT()),
                            new DataField(19, "write_cols", DataTypes.ARRAY(DataTypes.STRING()))));

    private final FileStoreTable storeTable;

    public FilesTable(FileStoreTable storeTable) {
        this.storeTable = storeTable;
    }

    @Override
    public String name() {
        return storeTable.name() + SYSTEM_TABLE_SPLITTER + FILES;
    }

    @Override
    public Identifier identifier() {
        return SystemTableLoader.systemTableIdentifier(storeTable, FILES);
    }

    @Override
    public RowType rowType() {
        return TABLE_TYPE;
    }

    @Override
    public List<String> primaryKeys() {
        return Collections.singletonList("file_path");
    }

    @Override
    public FileIO fileIO() {
        return storeTable.fileIO();
    }

    @Override
    public InnerTableScan newScan() {
        return new FilesScan(storeTable);
    }

    @Override
    public InnerTableRead newRead() {
        return new FilesRead(storeTable.schemaManager(), storeTable);
    }

    @Override
    public Table copy(Map<String, String> dynamicOptions) {
        return new FilesTable(storeTable.copy(dynamicOptions));
    }

    private static class FilesScan extends ReadOnceTableScan {

        @Nullable private LeafPredicate partitionPredicate;
        @Nullable private LeafPredicate bucketPredicate;
        @Nullable private LeafPredicate levelPredicate;

        private final FileStoreTable fileStoreTable;

        public FilesScan(FileStoreTable fileStoreTable) {
            this.fileStoreTable = fileStoreTable;
        }

        @Override
        public InnerTableScan withFilter(Predicate pushdown) {
            if (pushdown == null) {
                return this;
            }

            Map<String, LeafPredicate> leafPredicates =
                    pushdown.visit(LeafPredicateExtractor.INSTANCE);
            this.partitionPredicate = leafPredicates.get("partition");
            this.bucketPredicate = leafPredicates.get("bucket");
            this.levelPredicate = leafPredicates.get("level");
            return this;
        }

        @Override
        public Plan innerPlan() {
            SnapshotReader snapshotReader = fileStoreTable.newSnapshotReader();
            List<String> partitionKeys = fileStoreTable.partitionKeys();
            RowType partitionType = fileStoreTable.schema().logicalPartitionType();
            boolean hasResults =
                    PartitionPredicateHelper.applyPartitionFilter(
                            snapshotReader, partitionPredicate, partitionKeys, partitionType);
            if (!hasResults) {
                return Collections::emptyList;
            }

            Snapshot resolvedSnapshot = null;
            List<BinaryRow> partitions;
            if (fileStoreTable instanceof FallbackReadFileStoreTable
                    && !(fileStoreTable instanceof ChainTableFileStoreTable)) {
                // A fallback scan can also list partitions from another branch.
                InnerTableScan scan = fileStoreTable.newScan();
                PartitionPredicate filter = snapshotReader.manifestsReader().partitionFilter();
                if (filter != null) {
                    scan.withPartitionFilter(filter);
                }
                partitions = scan.listPartitions();
            } else {
                CoreOptions options = fileStoreTable.coreOptions();
                try {
                    boolean streamScan =
                            options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE)
                                    != CoreOptions.StreamScanMode.NONE;
                    if (streamScan) {
                        partitions = snapshotReader.partitions();
                    } else if (usesHistoricalSnapshot(options)) {
                        InnerTableScan scan = fileStoreTable.newScan();
                        scan.withLevelFilter(level -> true);
                        PartitionPredicate filter =
                                snapshotReader.manifestsReader().partitionFilter();
                        if (filter != null) {
                            scan.withPartitionFilter(filter);
                        }
                        partitions = scan.listPartitions();
                        InnerTableScan snapshotScan = fileStoreTable.newScan();
                        if (snapshotScan instanceof AbstractBatchTableScan) {
                            resolvedSnapshot =
                                    ((AbstractBatchTableScan) snapshotScan).prepareSnapshot();
                        }
                    } else if (options.startupMode()
                                    == CoreOptions.StartupMode.FROM_FILE_CREATION_TIME
                            && options.scanFileCreationTimeMills() != null) {
                        resolvedSnapshot = fileStoreTable.snapshotManager().latestSnapshot();
                        if (resolvedSnapshot == null) {
                            partitions = snapshotReader.partitions();
                        } else {
                            partitions = snapshotReader.withSnapshot(resolvedSnapshot).partitions();
                        }
                    } else if (options.startupMode() == CoreOptions.StartupMode.DEFAULT
                            || options.startupMode() == CoreOptions.StartupMode.LATEST
                            || options.startupMode() == CoreOptions.StartupMode.LATEST_FULL) {
                        // Validate scan.file-creation-time-millis even in default startup mode.
                        options.scanFileCreationTimeMills();
                        resolvedSnapshot = fileStoreTable.snapshotManager().latestSnapshot();
                        if (resolvedSnapshot == null) {
                            partitions = snapshotReader.partitions();
                        } else {
                            partitions = snapshotReader.withSnapshot(resolvedSnapshot).partitions();
                        }
                    } else {
                        partitions = snapshotReader.partitions();
                    }
                } catch (RuntimeException e) {
                    boolean invalidScan =
                            e instanceof IllegalArgumentException
                                    || e instanceof DateTimeException
                                    || (e.getClass() == RuntimeException.class
                                            && e.getCause() == null
                                            && options.scanWatermark() != null);
                    if (invalidScan && snapshotReader.partitions().isEmpty()) {
                        return Collections::emptyList;
                    }
                    throw e;
                }
            }

            Snapshot splitSnapshot = resolvedSnapshot;
            List<Split> splits =
                    partitions.stream()
                            .map(
                                    p ->
                                            new FilesSplit(
                                                    p,
                                                    bucketPredicate,
                                                    levelPredicate,
                                                    splitSnapshot))
                            .collect(Collectors.toList());
            return () -> splits;
        }

        private static boolean usesHistoricalSnapshot(CoreOptions options) {
            switch (options.startupMode()) {
                case FROM_SNAPSHOT:
                case FROM_SNAPSHOT_FULL:
                case FROM_TIMESTAMP:
                    return true;
                case FROM_CREATION_TIMESTAMP:
                    // Leave a missing timestamp to the split reader.
                    return options.scanCreationTimeMills() != null;
                case COMPACTED_FULL:
                    // Zero is invalid only if the reader encounters a COMPACT snapshot.
                    return !Integer.valueOf(0).equals(options.fullCompactionDeltaCommits());
                default:
                    return false;
            }
        }
    }

    static class FilesSplit extends SingletonSplit {

        @Nullable private final BinaryRow partition;
        @Nullable private final LeafPredicate bucketPredicate;
        @Nullable private final LeafPredicate levelPredicate;
        @Nullable private final Snapshot snapshot;

        FilesSplit(
                @Nullable BinaryRow partition,
                @Nullable LeafPredicate bucketPredicate,
                @Nullable LeafPredicate levelPredicate) {
            this(partition, bucketPredicate, levelPredicate, null);
        }

        FilesSplit(
                @Nullable BinaryRow partition,
                @Nullable LeafPredicate bucketPredicate,
                @Nullable LeafPredicate levelPredicate,
                @Nullable Snapshot snapshot) {
            this.partition = partition;
            this.bucketPredicate = bucketPredicate;
            this.levelPredicate = levelPredicate;
            this.snapshot = snapshot;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            FilesSplit that = (FilesSplit) o;
            return Objects.equals(partition, that.partition)
                    && Objects.equals(bucketPredicate, that.bucketPredicate)
                    && Objects.equals(this.levelPredicate, that.levelPredicate)
                    && Objects.equals(snapshot, that.snapshot);
        }

        @Override
        public int hashCode() {
            return Objects.hash(partition, bucketPredicate, levelPredicate, snapshot);
        }

        public List<Split> splits(FileStoreTable storeTable) {
            return tablePlan(storeTable).splits();
        }

        private TableScan.Plan tablePlan(FileStoreTable storeTable) {
            CoreOptions options = storeTable.coreOptions();
            if (snapshot != null
                    && options.startupMode() == CoreOptions.StartupMode.FROM_FILE_CREATION_TIME
                    && options.scanFileCreationTimeMills() != null) {
                SnapshotReader reader = storeTable.newSnapshotReader().withSnapshot(snapshot);
                if (partition != null) {
                    reader.withPartitionFilter(Collections.singletonList(partition));
                }
                if (bucketPredicate != null) {
                    reader.withBucketFilter(
                            bucket -> {
                                // bucket index: 1
                                return bucketPredicate.test(GenericRow.of(null, bucket));
                            });
                }
                if (levelPredicate != null) {
                    reader.withLevelFilter(
                            level -> {
                                // level index: 5
                                return levelPredicate.test(
                                        GenericRow.of(null, null, null, null, null, level));
                            });
                } else {
                    // avoid that batchScanSkipLevel0 is true
                    reader.withLevelFilter(level -> true);
                }
                long startupMillis = options.scanFileCreationTimeMills();
                reader.withManifestEntryFilter(
                        entry -> entry.file().creationTimeEpochMillis() >= startupMillis);
                return reader.read();
            }

            InnerTableScan scan = storeTable.newScan();
            DataEvolutionBatchScan.pinStartingSnapshot(scan, snapshot);
            if (partition != null) {
                scan.withPartitionFilter(Collections.singletonList(partition));
            }
            if (bucketPredicate != null) {
                scan.withBucketFilter(
                        bucket -> {
                            // bucket index: 1
                            return bucketPredicate.test(GenericRow.of(null, bucket));
                        });
            }
            if (levelPredicate != null) {
                scan.withLevelFilter(
                        level -> {
                            // level index: 5
                            return levelPredicate.test(
                                    GenericRow.of(null, null, null, null, null, level));
                        });
            } else {
                // avoid that batchScanSkipLevel0 is true
                scan.withLevelFilter(level -> true);
            }
            return scan.plan();
        }

        @Override
        public OptionalLong mergedRowCount() {
            return OptionalLong.empty();
        }
    }

    /**
     * The scan pushes down only one leaf per field. Keep other bucket and level predicates for row
     * filtering. Plain partition predicates use the partition types in the scan and must not be
     * evaluated against the formatted partition string.
     */
    static List<Predicate> scanResidualPredicates(Predicate predicate) {
        Map<String, LeafPredicate> leafPredicates =
                predicate.visit(LeafPredicateExtractor.INSTANCE);
        List<Predicate> remaining = PredicateBuilder.splitAnd(predicate);
        remaining.remove(leafPredicates.get("bucket"));
        remaining.remove(leafPredicates.get("level"));
        remaining.removeIf(FilesTable::isPartitionPredicate);
        return remaining;
    }

    private static boolean isPartitionPredicate(Predicate predicate) {
        return predicate instanceof LeafPredicate
                && ((LeafPredicate) predicate)
                        .fieldRefOptional()
                        .filter(ref -> "partition".equals(ref.name()))
                        .isPresent();
    }

    private static class FilesRead implements InnerTableRead {

        private final SchemaManager schemaManager;

        private final FileStoreTable storeTable;

        private RowType readType;

        @Nullable private Predicate predicate;

        private FilesRead(SchemaManager schemaManager, FileStoreTable fileStoreTable) {
            this.schemaManager = schemaManager;
            this.storeTable = fileStoreTable;
        }

        @Override
        public InnerTableRead withFilter(Predicate predicate) {
            if (predicate == null) {
                this.predicate = null;
                return this;
            }
            List<Predicate> remaining = scanResidualPredicates(predicate);
            this.predicate = remaining.isEmpty() ? null : PredicateBuilder.and(remaining);
            return this;
        }

        @Override
        public InnerTableRead withReadType(RowType readType) {
            this.readType = readType;
            return this;
        }

        @Override
        public TableRead withIOManager(IOManager ioManager) {
            return this;
        }

        @Override
        public RecordReader<InternalRow> createReader(Split split) {
            if (!(split instanceof FilesSplit)) {
                throw new IllegalArgumentException("Unsupported split: " + split.getClass());
            }
            FilesSplit filesSplit = (FilesSplit) split;
            List<Split> splits = filesSplit.splits(storeTable);
            if (splits.isEmpty()) {
                return new IteratorRecordReader<>(Collections.emptyIterator());
            }

            List<Iterator<InternalRow>> iteratorList = new ArrayList<>();

            @SuppressWarnings("unchecked")
            CastExecutor<InternalRow, BinaryString> partitionCastExecutor =
                    (CastExecutor<InternalRow, BinaryString>)
                            CastExecutors.resolveToString(
                                    storeTable.schema().logicalPartitionType());

            Map<Boolean, BranchSchemaContext> branchContexts = new HashMap<>();
            for (Split dataSplit : splits) {
                boolean isFallback =
                        dataSplit instanceof FallbackReadFileStoreTable.FallbackSplit
                                && ((FallbackReadFileStoreTable.FallbackSplit) dataSplit)
                                        .isFallback();
                BranchSchemaContext branchContext =
                        branchContexts.computeIfAbsent(
                                isFallback,
                                fb -> {
                                    FileStoreTable branchTable =
                                            storeTable instanceof FallbackReadFileStoreTable
                                                    ? ((FallbackReadFileStoreTable) storeTable)
                                                            .branchTable(fb)
                                                    : storeTable;
                                    SchemaManager branchSchemaManager = branchTable.schemaManager();
                                    Map<Long, TableSchema> schemaCache = new HashMap<>();
                                    Function<Long, TableSchema> schemas =
                                            id ->
                                                    schemaCache.computeIfAbsent(
                                                            id, branchSchemaManager::schema);
                                    SimpleStatsEvolutions evolutions =
                                            new SimpleStatsEvolutions(
                                                    sid -> schemas.apply(sid).fields(),
                                                    branchTable.schema().id());
                                    return new BranchSchemaContext(schemas, evolutions);
                                });
                iteratorList.add(
                        Iterators.transform(
                                ((DataSplit) dataSplit).dataFiles().iterator(),
                                file ->
                                        toRow(
                                                (DataSplit) dataSplit,
                                                partitionCastExecutor,
                                                branchContext.keyConverters,
                                                file,
                                                branchContext.simpleStatsEvolutions,
                                                branchContext.schemas)));
            }
            Iterator<InternalRow> rows = Iterators.concat(iteratorList.iterator());

            if (predicate != null) {
                rows = Iterators.filter(rows, predicate::test);
            }

            if (readType != null) {
                rows =
                        Iterators.transform(
                                rows,
                                row ->
                                        ProjectedRow.from(readType, FilesTable.TABLE_TYPE)
                                                .replaceRow(row));
            }
            return new IteratorRecordReader<>(rows);
        }

        private LazyGenericRow toRow(
                DataSplit dataSplit,
                CastExecutor<InternalRow, BinaryString> partitionCastExecutor,
                Function<Long, RowDataToObjectArrayConverter> keyConverters,
                DataFileMeta file,
                SimpleStatsEvolutions simpleStatsEvolutions,
                Function<Long, TableSchema> schemas) {
            StatsLazyGetter statsGetter = new StatsLazyGetter(file, simpleStatsEvolutions, schemas);
            @SuppressWarnings("unchecked")
            Supplier<Object>[] fields =
                    new Supplier[] {
                        () ->
                                dataSplit.partition() == null
                                        ? null
                                        : partitionCastExecutor.cast(dataSplit.partition()),
                        dataSplit::bucket,
                        () ->
                                BinaryString.fromString(
                                        file.externalPath()
                                                .orElse(
                                                        dataSplit.bucketPath()
                                                                + "/"
                                                                + file.fileName())),
                        () ->
                                BinaryString.fromString(
                                        DataFilePathFactory.formatIdentifier(file.fileName())),
                        file::schemaId,
                        file::level,
                        file::rowCount,
                        file::fileSize,
                        () ->
                                file.minKey().getFieldCount() <= 0
                                        ? null
                                        : BinaryString.fromString(
                                                Arrays.toString(
                                                        keyConverters
                                                                .apply(file.schemaId())
                                                                .convert(file.minKey()))),
                        () ->
                                file.maxKey().getFieldCount() <= 0
                                        ? null
                                        : BinaryString.fromString(
                                                Arrays.toString(
                                                        keyConverters
                                                                .apply(file.schemaId())
                                                                .convert(file.maxKey()))),
                        () -> BinaryString.fromString(statsGetter.nullValueCounts().toString()),
                        () -> BinaryString.fromString(statsGetter.lowerValueBounds().toString()),
                        () -> BinaryString.fromString(statsGetter.upperValueBounds().toString()),
                        file::minSequenceNumber,
                        file::maxSequenceNumber,
                        file::creationTime,
                        () -> file.deleteRowCount().orElse(null),
                        () ->
                                BinaryString.fromString(
                                        file.fileSource().map(FileSource::toString).orElse(null)),
                        file::firstRowId,
                        () -> {
                            List<String> writeCols = file.writeCols();
                            if (writeCols == null) {
                                return null;
                            }
                            return new GenericArray(
                                    writeCols.stream().map(BinaryString::fromString).toArray());
                        },
                    };

            return new LazyGenericRow(fields);
        }
    }

    private static class BranchSchemaContext {

        private final Function<Long, TableSchema> schemas;
        private final SimpleStatsEvolutions simpleStatsEvolutions;
        private final Function<Long, RowDataToObjectArrayConverter> keyConverters;

        private BranchSchemaContext(
                Function<Long, TableSchema> schemas, SimpleStatsEvolutions simpleStatsEvolutions) {
            this.schemas = schemas;
            this.simpleStatsEvolutions = simpleStatsEvolutions;
            Map<Long, RowDataToObjectArrayConverter> keyConverterMap = new HashMap<>();
            this.keyConverters =
                    schemaId ->
                            keyConverterMap.computeIfAbsent(
                                    schemaId,
                                    k -> {
                                        TableSchema dataSchema = schemas.apply(schemaId);
                                        RowType keysType =
                                                dataSchema.logicalTrimmedPrimaryKeysType();
                                        return keysType.getFieldCount() > 0
                                                ? new RowDataToObjectArrayConverter(keysType)
                                                : new RowDataToObjectArrayConverter(
                                                        dataSchema.logicalRowType());
                                    });
        }
    }

    private static class StatsLazyGetter {

        private final DataFileMeta file;
        private final SimpleStatsEvolutions simpleStatsEvolutions;
        private final Function<Long, TableSchema> schemas;

        private Map<String, Long> lazyNullValueCounts;
        private Map<String, Object> lazyLowerValueBounds;
        private Map<String, Object> lazyUpperValueBounds;

        private StatsLazyGetter(
                DataFileMeta file,
                SimpleStatsEvolutions simpleStatsEvolutions,
                Function<Long, TableSchema> schemas) {
            this.file = file;
            this.simpleStatsEvolutions = simpleStatsEvolutions;
            this.schemas = schemas;
        }

        private void initialize() {
            List<String> writeCols = file.writeCols();
            if (writeCols == null) {
                TableSchema fileSchema = schemas.apply(file.schemaId());
                List<DataField> physicalFields = fileSchema.dataFileSchema(null).fields();
                if (physicalFields.size() != fileSchema.fields().size()) {
                    writeCols =
                            physicalFields.stream()
                                    .map(DataField::name)
                                    .collect(Collectors.toList());
                }
            }
            SimpleStatsEvolution evolution =
                    simpleStatsEvolutions.getOrCreate(file.schemaId(), writeCols);
            // Create value stats
            SimpleStatsEvolution.Result result =
                    evolution.evolution(file.valueStats(), file.rowCount(), file.valueStatsCols());
            InternalRow min = result.minValues();
            InternalRow max = result.maxValues();
            InternalArray nullCounts = result.nullCounts();
            lazyNullValueCounts = new TreeMap<>();
            lazyLowerValueBounds = new TreeMap<>();
            lazyUpperValueBounds = new TreeMap<>();
            int length =
                    Math.min(min.getFieldCount(), simpleStatsEvolutions.tableDataFields().size());
            for (int i = 0; i < length; i++) {
                DataField field = simpleStatsEvolutions.tableDataFields().get(i);
                String name = field.name();
                DataType type = field.type();
                lazyNullValueCounts.put(
                        name, nullCounts.isNullAt(i) ? null : nullCounts.getLong(i));
                lazyLowerValueBounds.put(name, InternalRowUtils.get(min, i, type));
                lazyUpperValueBounds.put(name, InternalRowUtils.get(max, i, type));
            }
        }

        private Map<String, Long> nullValueCounts() {
            if (lazyNullValueCounts == null) {
                initialize();
            }
            return lazyNullValueCounts;
        }

        private Map<String, Object> lowerValueBounds() {
            if (lazyLowerValueBounds == null) {
                initialize();
            }
            return lazyLowerValueBounds;
        }

        private Map<String, Object> upperValueBounds() {
            if (lazyUpperValueBounds == null) {
                initialize();
            }
            return lazyUpperValueBounds;
        }
    }
}
