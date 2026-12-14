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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.LazyGenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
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
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FallbackReadFileStoreTable.FallbackSplit;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.ReadonlyTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.AbstractBatchTableScan;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DataTableScan;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadOnceTableScan;
import org.apache.paimon.table.source.SingletonSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.snapshot.FileCreationTimeStartingScanner;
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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.utils.Preconditions.checkArgument;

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
        return new FilesRead(storeTable);
    }

    @Override
    public Table copy(Map<String, String> dynamicOptions) {
        return new FilesTable(storeTable.copy(dynamicOptions));
    }

    private static DataTableScan newFilesScan(FileStoreTable table) {
        if (table instanceof FallbackReadFileStoreTable && !table.coreOptions().isChainTable()) {
            // Fallback reads create separate scans to decide which branch owns a partition.
            // Those scans must see level 0 too, independently of the user's bucket/level filter.
            return ((FallbackReadFileStoreTable) table)
                    .newFallbackScan(FilesTable::newScanWithAllLevels);
        }
        return newScanWithAllLevels(table);
    }

    private static DataTableScan newScanWithAllLevels(FileStoreTable table) {
        DataTableScan scan = table.newScan();
        scan.withLevelFilter(level -> true);
        return scan;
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
            SnapshotReader latest = fileStoreTable.newSnapshotReader();
            if (!PartitionPredicateHelper.applyPartitionFilter(
                    latest,
                    partitionPredicate,
                    fileStoreTable.partitionKeys(),
                    fileStoreTable.schema().logicalPartitionType())) {
                return Collections::emptyList;
            }

            if (fileStoreTable instanceof FallbackReadFileStoreTable
                    && fileStoreTable.coreOptions().isChainTable()) {
                // Chain scans can synthesize logical partitions backed by ChainSplits. Keep
                // listing only physical partitions of the current branch for the files table.
                return planSplits(latest.partitions(), null, null);
            }

            CoreOptions options = fileStoreTable.coreOptions();
            CoreOptions.StartupMode mode = options.startupMode();
            DataTableScan scan;
            AbstractBatchTableScan batchScan;
            Snapshot snapshot;
            try {
                if ((mode == CoreOptions.StartupMode.INCREMENTAL
                                || mode == CoreOptions.StartupMode.LATEST_DELTA)
                        && !isFileMonitor(options)) {
                    // Changes across snapshots cannot be pinned to a single full snapshot.
                    return planSplits(latest.partitions(), null, null);
                }

                scan = newFilesScan(fileStoreTable);
                PartitionPredicate filter = latest.manifestsReader().partitionFilter();
                if (filter != null) {
                    scan.withPartitionFilter(filter);
                }

                batchScan = scan.batchScan();
                if (batchScan == null) {
                    // Fallback scans resolve each branch's snapshot while listing partitions.
                    return planSplits(scan.listPartitions(), null, null);
                }
                snapshot = batchScan.prepareSnapshot();
            } catch (RuntimeException e) {
                // Scan validation and time travel used to run only when reading a split.
                // Check the latest partitions only on failure to preserve empty results.
                if ((e instanceof IllegalArgumentException || isTimeTravel(mode))
                        && latest.partitions().isEmpty()) {
                    return Collections::emptyList;
                }
                throw e;
            }

            return planSplits(scan.listPartitions(), snapshot, batchScan.fileCreationTimeMillis());
        }

        private Plan planSplits(
                List<BinaryRow> partitions,
                @Nullable Snapshot snapshot,
                @Nullable Long fileCreationTime) {
            List<Split> splits = new ArrayList<>(partitions.size());
            for (BinaryRow partition : partitions) {
                splits.add(
                        new FilesSplit(
                                partition,
                                bucketPredicate,
                                levelPredicate,
                                snapshot,
                                fileCreationTime));
            }
            return () -> splits;
        }
    }

    // AbstractDataTableScan selects a full scan for FILE_MONITOR before checking scan.mode.
    private static boolean isFileMonitor(CoreOptions options) {
        return options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE)
                == CoreOptions.StreamScanMode.FILE_MONITOR;
    }

    private static boolean isTimeTravel(CoreOptions.StartupMode mode) {
        return mode == CoreOptions.StartupMode.FROM_SNAPSHOT
                || mode == CoreOptions.StartupMode.FROM_SNAPSHOT_FULL
                || mode == CoreOptions.StartupMode.FROM_TIMESTAMP;
    }

    static class FilesSplit extends SingletonSplit {

        // Preserve the UID generated before the snapshot was added to the split.
        private static final long serialVersionUID = -8363539917211941389L;

        @Nullable private final BinaryRow partition;
        @Nullable private final LeafPredicate bucketPredicate;
        @Nullable private final LeafPredicate levelPredicate;
        @Nullable private final Snapshot snapshot;
        @Nullable private final Long fileCreationTime;

        FilesSplit(
                @Nullable BinaryRow partition,
                @Nullable LeafPredicate bucketPredicate,
                @Nullable LeafPredicate levelPredicate) {
            this(partition, bucketPredicate, levelPredicate, null, null);
        }

        private FilesSplit(
                @Nullable BinaryRow partition,
                @Nullable LeafPredicate bucketPredicate,
                @Nullable LeafPredicate levelPredicate,
                @Nullable Snapshot snapshot,
                @Nullable Long fileCreationTime) {
            this.partition = partition;
            this.bucketPredicate = bucketPredicate;
            this.levelPredicate = levelPredicate;
            this.snapshot = snapshot;
            this.fileCreationTime = fileCreationTime;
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
                    && Objects.equals(levelPredicate, that.levelPredicate)
                    && Objects.equals(snapshot, that.snapshot)
                    && Objects.equals(fileCreationTime, that.fileCreationTime);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    partition, bucketPredicate, levelPredicate, snapshot, fileCreationTime);
        }

        public List<Split> splits(FileStoreTable storeTable) {
            // File indexes and key ranges use the table's default branch selection.
            return splits(storeTable, newScanWithAllLevels(storeTable));
        }

        private List<Split> splits(FileStoreTable storeTable, DataTableScan scan) {
            if (snapshot != null) {
                AbstractBatchTableScan batchScan = Objects.requireNonNull(scan.batchScan());
                // Keep the deleted-tag error, but reuse a planned snapshot even after its
                // snapshot file expires. The referenced manifests may still be available.
                CoreOptions options = storeTable.coreOptions();
                String tag = options.scanTagName();
                if (tag != null
                        && options.startupMode() == CoreOptions.StartupMode.FROM_SNAPSHOT
                        && !isFileMonitor(options)) {
                    checkArgument(
                            storeTable.tagManager().tagExists(tag), "Tag '%s' doesn't exist.", tag);
                }
                batchScan.withStartingSnapshot(snapshot);
                if (fileCreationTime != null) {
                    batchScan
                            .snapshotReader()
                            .withManifestEntryFilter(
                                    FileCreationTimeStartingScanner.fileFilter(fileCreationTime));
                }
            }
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
            }
            return scan.plan().splits();
        }

        @Override
        public OptionalLong mergedRowCount() {
            return OptionalLong.empty();
        }
    }

    private static final Set<String> SCAN_PUSHDOWN_FIELDS = scanPushdownFields();

    private static Set<String> scanPushdownFields() {
        Set<String> fields = new HashSet<>();
        fields.add("partition");
        fields.add("bucket");
        fields.add("level");
        return Collections.unmodifiableSet(fields);
    }

    /**
     * Returns the conjuncts that the scan does not push down. The scan only pushes top-level leaves
     * on a plain partition, bucket or level field, so transforms and OR predicates on these fields
     * must still be evaluated on the rows.
     */
    static List<Predicate> scanResidualPredicates(Predicate predicate) {
        return PredicateBuilder.splitAnd(predicate).stream()
                .filter(p -> !isScanPushdown(p))
                .collect(Collectors.toList());
    }

    private static boolean isScanPushdown(Predicate predicate) {
        return predicate instanceof LeafPredicate
                && ((LeafPredicate) predicate)
                        .fieldRefOptional()
                        .filter(ref -> SCAN_PUSHDOWN_FIELDS.contains(ref.name()))
                        .isPresent();
    }

    private static class FilesRead implements InnerTableRead {

        private final FileStoreTable storeTable;

        private RowType readType;

        @Nullable private Predicate predicate;

        private FilesRead(FileStoreTable storeTable) {
            this.storeTable = storeTable;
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
            List<Split> splits = filesSplit.splits(storeTable, newFilesScan(storeTable));
            if (splits.isEmpty()) {
                return new IteratorRecordReader<>(Collections.emptyIterator());
            }

            // A FilesSplit covers one partition, owned by one branch. Schema IDs and the
            // converters cached by ID are local to that branch.
            FileStoreTable source = storeTable;
            if (storeTable instanceof FallbackReadFileStoreTable
                    && splits.get(0) instanceof FallbackSplit) {
                source =
                        ((FallbackReadFileStoreTable) storeTable)
                                .sourceTable((FallbackSplit) splits.get(0));
            }
            SchemaManager schemaManager = source.schemaManager();
            SimpleStatsEvolutions simpleStatsEvolutions =
                    new SimpleStatsEvolutions(
                            sid -> schemaManager.schema(sid).fields(), source.schema().id());

            @SuppressWarnings("unchecked")
            CastExecutor<InternalRow, BinaryString> partitionCastExecutor =
                    (CastExecutor<InternalRow, BinaryString>)
                            CastExecutors.resolveToString(
                                    storeTable.schema().logicalPartitionType());

            Function<Long, RowDataToObjectArrayConverter> keyConverters =
                    new Function<Long, RowDataToObjectArrayConverter>() {
                        final Map<Long, RowDataToObjectArrayConverter> keyConverterMap =
                                new HashMap<>();

                        @Override
                        public RowDataToObjectArrayConverter apply(Long schemaId) {
                            return keyConverterMap.computeIfAbsent(
                                    schemaId,
                                    k -> {
                                        TableSchema dataSchema = schemaManager.schema(schemaId);
                                        RowType keysType =
                                                dataSchema.logicalTrimmedPrimaryKeysType();
                                        return keysType.getFieldCount() > 0
                                                ? new RowDataToObjectArrayConverter(
                                                        dataSchema.logicalTrimmedPrimaryKeysType())
                                                : new RowDataToObjectArrayConverter(
                                                        dataSchema.logicalRowType());
                                    });
                        }
                    };
            List<Iterator<InternalRow>> iteratorList = new ArrayList<>();
            for (Split dataSplit : splits) {
                iteratorList.add(
                        Iterators.transform(
                                ((DataSplit) dataSplit).dataFiles().iterator(),
                                file ->
                                        toRow(
                                                (DataSplit) dataSplit,
                                                partitionCastExecutor,
                                                keyConverters,
                                                file,
                                                simpleStatsEvolutions,
                                                schemaManager)));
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
                SchemaManager schemaManager) {
            StatsLazyGetter statsGetter =
                    new StatsLazyGetter(file, simpleStatsEvolutions, schemaManager);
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

    private static class StatsLazyGetter {

        private final DataFileMeta file;
        private final SimpleStatsEvolutions simpleStatsEvolutions;
        private final SchemaManager schemaManager;

        private Map<String, Long> lazyNullValueCounts;
        private Map<String, Object> lazyLowerValueBounds;
        private Map<String, Object> lazyUpperValueBounds;

        private StatsLazyGetter(
                DataFileMeta file,
                SimpleStatsEvolutions simpleStatsEvolutions,
                SchemaManager schemaManager) {
            this.file = file;
            this.simpleStatsEvolutions = simpleStatsEvolutions;
            this.schemaManager = schemaManager;
        }

        private void initialize() {
            List<String> writeCols = file.writeCols();
            if (writeCols == null) {
                TableSchema fileSchema = schemaManager.schema(file.schemaId());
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
