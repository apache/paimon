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
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.CompactFileIdentifierSet;
import org.apache.paimon.manifest.FileEntry.ReusableIdentifier;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.reader.DataEvolutionArray;
import org.apache.paimon.reader.DataEvolutionRow;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.ThrowingConsumer;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.manifest.ManifestFileMeta.allContainsRowId;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.DataEvolutionUtils.fileFieldIds;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.apache.paimon.utils.InternalRowUtils.compare;
import static org.apache.paimon.utils.InternalRowUtils.get;
import static org.apache.paimon.utils.Preconditions.checkState;

/** {@link FileStoreScan} for data-evolution enabled table. */
public class DataEvolutionFileStoreScan extends AppendOnlyFileStoreScan {

    private boolean dropStats = false;
    @Nullable private RowType readType;
    private final boolean deletionVectorsEnabled;
    private final boolean metadataMemoryOptimizationEnabled;
    private final Map<String, String> sharedWriteColumnNames;

    // Cache file's physical field id set per (schemaId, writeCols) to avoid recomputing during
    // per-file column pruning in postFilterManifestEntries.
    private final ConcurrentMap<Pair<Long, List<String>>, Set<Integer>> fileFieldIdsCache =
            new ConcurrentHashMap<>();
    private final EvolutionStatsCache evolutionStatsCache = new EvolutionStatsCache();

    public DataEvolutionFileStoreScan(
            ManifestsReader manifestsReader,
            BucketSelectConverter bucketSelectConverter,
            SnapshotManager snapshotManager,
            SchemaManager schemaManager,
            TableSchema schema,
            ManifestFile.Factory manifestFileFactory,
            Integer scanManifestParallelism,
            boolean deletionVectorsEnabled,
            String tableName) {
        super(
                manifestsReader,
                bucketSelectConverter,
                snapshotManager,
                schemaManager,
                schema,
                manifestFileFactory,
                scanManifestParallelism,
                false,
                false,
                deletionVectorsEnabled,
                true,
                tableName);
        this.deletionVectorsEnabled = deletionVectorsEnabled;
        this.metadataMemoryOptimizationEnabled =
                new CoreOptions(schema.options()).dataEvolutionMetadataMemoryOptimizationEnabled();
        if (metadataMemoryOptimizationEnabled) {
            // Reuse schema-owned names; this lookup cannot grow with the number of files.
            Map<String, String> names = new HashMap<>();
            for (String name : schema.fieldNames()) {
                names.put(name, name);
            }
            this.sharedWriteColumnNames = Collections.unmodifiableMap(names);
        } else {
            this.sharedWriteColumnNames = Collections.emptyMap();
        }
    }

    @Override
    public FileStoreScan dropStats() {
        this.dropStats = true;
        updateBaseDropStats();
        return this;
    }

    @Override
    public FileStoreScan keepStats() {
        this.dropStats = false;
        updateBaseDropStats();
        return this;
    }

    @Override
    public DataEvolutionFileStoreScan withFilter(Predicate predicate) {
        // overwrite to keep all filter here
        // TODO refactor this hacky
        this.inputFilter = predicate;
        updateBaseDropStats();
        return this;
    }

    private void updateBaseDropStats() {
        // Predicates need statistics until the complete row-id group has been filtered.
        if (metadataMemoryOptimizationEnabled && dropStats && inputFilter == null) {
            super.dropStats();
        } else {
            super.keepStats();
        }
    }

    @Override
    protected <T> Function<ManifestEntry, T> createManifestEntryConverter(
            Function<ManifestEntry, T> converter) {
        return super.createManifestEntryConverter(
                metadataMemoryOptimizationEnabled
                        ? entry -> converter.apply(shareWriteColumnNames(entry))
                        : converter);
    }

    private ManifestEntry shareWriteColumnNames(ManifestEntry entry) {
        List<String> columns = entry.file().writeCols();
        if (columns == null || columns.isEmpty()) {
            return entry;
        }
        List<String> shared = null;
        for (int i = 0; i < columns.size(); i++) {
            String name = columns.get(i);
            String canonical = sharedWriteColumnNames.getOrDefault(name, name);
            if (canonical != name) {
                if (shared == null) {
                    // File-owned lists remain independent; only immutable names are shared.
                    shared = new ArrayList<>(columns);
                }
                shared.set(i, canonical);
            }
        }
        return shared == null
                ? entry
                : ManifestEntry.create(
                        entry.kind(),
                        entry.partition(),
                        entry.bucket(),
                        entry.totalBuckets(),
                        entry.file().withWriteCols(shared));
    }

    @Override
    protected ManifestEntry dropStats(ManifestEntry entry) {
        DataFileMeta file = entry.file();
        if (metadataMemoryOptimizationEnabled
                && file.valueStats() == SimpleStats.EMPTY_STATS
                && Collections.emptyList().equals(file.valueStatsCols())) {
            return entry;
        }
        return super.dropStats(entry);
    }

    @Override
    public FileStoreScan withReadType(RowType readType) {
        // a type without user columns prunes nothing; assign unconditionally, this method
        // may be recalled
        if (readType != null
                && readType.getFields().stream()
                        .anyMatch(f -> !SpecialFields.isSystemField(f.id()))) {
            this.readType = readType;
        } else {
            this.readType = null;
        }
        return this;
    }

    /** Reads complete file identities and dependencies before computing a snapshot difference. */
    public Plan planForIncrementalDiff(boolean reportMetrics) {
        Predicate savedFilter = inputFilter;
        RowType savedReadType = readType;
        Long savedLimit = limit;
        Filter<ManifestEntry> savedManifestEntryFilter = manifestEntryFilter;
        Filter<String> savedFileNameFilter = fileNameFilter;
        boolean savedDropStats = dropStats;
        RowRangeIndex savedRowRangeIndex = rowRangeIndex;
        try {
            withFilter(null);
            readType = null;
            limit = null;
            manifestEntryFilter = null;
            fileNameFilter = null;
            withRowRangeIndex(null);
            if (savedFilter != null || savedManifestEntryFilter != null) {
                dropStats = false;
            }
            return plan(reportMetrics);
        } finally {
            withFilter(savedFilter);
            readType = savedReadType;
            limit = savedLimit;
            manifestEntryFilter = savedManifestEntryFilter;
            fileNameFilter = savedFileNameFilter;
            dropStats = savedDropStats;
            withRowRangeIndex(savedRowRangeIndex);
        }
    }

    public void reportIncrementalDiffFileCounts(long skippedFiles, long resultedFiles) {
        if (scanMetrics != null) {
            scanMetrics.reportDiffFileCounts(skippedFiles, resultedFiles);
        }
    }

    /** Applies the caller's physical selectors to a changed file, before pruning dependencies. */
    public boolean matchesIncrementalDiffFile(ManifestEntry entry) {
        return (fileNameFilter == null || fileNameFilter.test(entry.fileName()))
                && (manifestEntryFilter == null || manifestEntryFilter.test(entry));
    }

    @Override
    public Iterator<ManifestEntry> readManifestEntries(
            List<ManifestFileMeta> manifestFiles, boolean useSequential) {
        if (inputFilter != null
                || limit == null
                || limit <= 0
                || deletionVectorsEnabled
                || !allContainsRowId(manifestFiles)) {
            return super.readManifestEntries(manifestFiles, useSequential);
        }

        List<ManifestEntry> filtered = new ArrayList<>();
        RangeHelper<ManifestFileMeta> rangeHelper =
                new RangeHelper<>(meta -> new Range(meta.minRowId(), meta.maxRowId()));
        Queue<List<ManifestFileMeta>> queue =
                new ArrayDeque<>(rangeHelper.mergeOverlappingRanges(manifestFiles));

        long accumulatedRowCount = 0;
        while (!queue.isEmpty()) {
            List<ManifestFileMeta> groupMetas = queue.poll();
            List<ManifestEntry> entries = new ArrayList<>();
            super.readManifestEntries(groupMetas, useSequential).forEachRemaining(entries::add);
            RangeHelper<ManifestEntry> rangeHelper2 =
                    new RangeHelper<>(e -> e.file().nonNullRowIdRange());
            List<List<ManifestEntry>> splitByRowId = rangeHelper2.mergeOverlappingRanges(entries);

            for (List<ManifestEntry> group : splitByRowId) {
                filtered.addAll(group);
                long groupRowCount =
                        group.stream()
                                .mapToLong(e -> e.file().rowCount())
                                .reduce(Long::max)
                                .orElse(0L);
                accumulatedRowCount += groupRowCount;
                if (accumulatedRowCount >= limit) {
                    return filtered.iterator();
                }
            }
        }
        return filtered.iterator();
    }

    /**
     * Streams complete, filtered RowID groups from one pinned batch snapshot.
     *
     * <p>The consumer should encode each group before requesting the next. Sort buffers are
     * bounded, but DELETE identities and the largest connected group still grow with their input.
     * The caller owns the supplied IO manager; this method only closes its own sorting channels.
     */
    @Nullable
    public Snapshot forEachFileGroup(
            IOManager ioManager, ThrowingConsumer<List<ManifestEntry>, Exception> consumer)
            throws Exception {
        if (scanMode != ScanMode.ALL) {
            throw new UnsupportedOperationException(
                    "Incremental DE group planning only supports batch ALL scans.");
        }
        long started = System.nanoTime();
        ManifestsReader.Result manifests = readManifests();
        long[] resultedFiles = {0};
        Long rowLimit =
                limit != null
                                && limit > 0
                                && inputFilter == null
                                && rowRangeIndex == null
                                && !deletionVectorsEnabled
                        ? limit
                        : null;
        long[] remainingRows = {rowLimit == null ? 0 : rowLimit};
        CompactFileIdentifierSet deleted = new CompactFileIdentifierSet();
        ReusableIdentifier identifier = new ReusableIdentifier();
        Function<ManifestEntry, ManifestEntry> converter =
                createManifestEntryConverter(Function.identity());
        try (DataEvolutionManifestEntryProducer producer =
                new DataEvolutionManifestEntryProducer(
                        ManifestEntryExternalSort.ExternalSortConfig.from(
                                new CoreOptions(schema.options()), ioManager))) {
            for (ManifestFileMeta manifest : manifests.filteredManifests) {
                if (manifest.numDeletedFiles() > 0) {
                    forEachManifestEntry(manifest, FileKind.DELETE, null, deleted::add);
                }
            }
            for (ManifestFileMeta manifest : manifests.filteredManifests) {
                if (manifest.numAddedFiles() > 0) {
                    forEachManifestEntry(
                            manifest,
                            FileKind.ADD,
                            entry ->
                                    !deleted.contains(
                                            identifier.replaceWithPartition(
                                                    (ProjectedManifestEntry) entry)),
                            producer::write);
                }
            }
            producer.forEachGroup(
                    group -> {
                        List<ManifestEntry> converted = new ArrayList<>(group.size());
                        for (ManifestEntry entry : group) {
                            converted.add(converter.apply(entry));
                        }
                        List<ManifestEntry> filtered = postFilterManifestEntries(converted);
                        if (!filtered.isEmpty()) {
                            int count = filtered.size();
                            consumer.accept(filtered);
                            resultedFiles[0] += count;
                            if (rowLimit != null) {
                                // Providers can cover the same rows; summing them would stop early.
                                long rows =
                                        filtered.stream()
                                                .mapToLong(entry -> entry.file().rowCount())
                                                .max()
                                                .orElse(0L);
                                remainingRows[0] -= Math.min(remainingRows[0], rows);
                            }
                        }
                    },
                    () -> rowLimit == null || remainingRows[0] > 0);
        } finally {
            deleted.release();
            identifier.release();
        }
        // This scan timing includes synchronous consumer work; it is not whole-SQL elapsed time.
        reportScan(manifests, started, resultedFiles[0], true);
        return manifests.snapshot;
    }

    @Override
    protected boolean postFilterManifestEntriesEnabled() {
        return true;
    }

    @Override
    protected List<ManifestEntry> postFilterManifestEntries(List<ManifestEntry> entries) {
        if (inputFilter != null || readType != null) {
            // group by row id range
            RangeHelper<ManifestEntry> rangeHelper =
                    new RangeHelper<>(e -> e.file().nonNullRowIdRange());
            List<List<ManifestEntry>> splitByRowId = rangeHelper.mergeOverlappingRanges(entries);

            return splitByRowId.stream()
                    .filter(group -> inputFilter == null || filterByStats(group))
                    .flatMap(group -> pruneByReadType(group, Collections.emptySet()).stream())
                    .map(entry -> dropStats ? dropStats(entry) : entry)
                    .collect(Collectors.toList());
        } else if (dropStats) {
            return entries.stream().map(this::dropStats).collect(Collectors.toList());
        } else {
            return entries;
        }
    }

    private boolean filterByStats(List<ManifestEntry> entries) {
        EvolutionStats stats =
                evolutionStats(schema, this::scanTableSchema, entries, evolutionStatsCache);
        return inputFilter.test(
                stats.rowCount(), stats.minValues(), stats.maxValues(), stats.nullCounts());
    }

    /** Tests the complete end-snapshot group before projecting away any providers. */
    public boolean matchesIncrementalDiffStats(List<ManifestEntry> group) {
        return inputFilter == null || filterByStats(group);
    }

    /** Prunes a complete dependency group after identifying the changed RowIDs. */
    public List<ManifestEntry> pruneIncrementalDiffDependencies(
            List<ManifestEntry> group, Set<Integer> comparison) {
        return readType != null && readType.containsField(SpecialFields.SEQUENCE_NUMBER.name())
                // The newest file can supply the sequence number without projected columns.
                ? group
                : pruneByReadType(group, comparison);
    }

    /** Remove statistics deferred by planForIncrementalDiff after evaluating group filters. */
    public List<ManifestEntry> dropIncrementalDiffStats(List<ManifestEntry> dependencies) {
        return dropStats && (inputFilter != null || manifestEntryFilter != null)
                ? dependencies.stream().map(this::dropStats).collect(Collectors.toList())
                : dependencies;
    }

    /**
     * Per-file column pruning within a row-id-range group: drop files whose physical columns have
     * no overlap with the query's {@code readType} or filter. Necessary for columnar-split DE
     * scenarios where a logical row is reconstructed from multiple files in the same row id range —
     * a query that does not reference a file's columns has no reason to read it.
     *
     * <p>When every file in the group lacks a requested column (e.g. an ADD COLUMN projection over
     * a row-disjoint pre-ALTER group), one file is kept as a row-count representative so the reader
     * can emit the right number of NULL-filled rows.
     *
     * <p>If Deletion-Vector is enabled, we always keep the oldest normal file for each group as the
     * anchor file to lookup corresponding Deletion Files. Without deletion vectors, the anchor is
     * still kept when the kept files are all blob/vector-store files, which may cover only part of
     * the group's row-id range.
     */
    private List<ManifestEntry> pruneByReadType(
            List<ManifestEntry> group, Set<Integer> comparison) {
        if (readType == null || group.size() <= 1) {
            return group;
        }
        Set<Integer> filterFieldIds = comparison;
        if (inputFilter != null) {
            // executeFilter may need columns absent from the output projection. Keep their latest
            // files too, otherwise widening the reader could see an older value or a null.
            filterFieldIds = new HashSet<>(comparison);
            Set<String> filterFields = PredicateVisitor.collectFieldNames(inputFilter);
            for (DataField field : schema.fields()) {
                if (filterFields.contains(field.name())) {
                    filterFieldIds.add(field.id());
                }
            }
        }
        return pruneByReadType(
                group,
                readType,
                filterFieldIds,
                deletionVectorsEnabled,
                this::fileFieldIdsForEntry);
    }

    @VisibleForTesting
    static List<ManifestEntry> pruneByReadType(
            List<ManifestEntry> group,
            RowType readType,
            Set<Integer> filterFieldIds,
            boolean deletionVectorsEnabled,
            Function<ManifestEntry, Set<Integer>> fileFieldIds) {
        ManifestEntry anchor =
                deletionVectorsEnabled ? retrieveAnchorFile(group, ManifestEntry::file) : null;
        Set<Integer> readFieldIds = new HashSet<>();
        for (DataField f : readType.getFields()) {
            readFieldIds.add(f.id());
        }
        // The caller (which has the schema) folds in any fields referenced only by the filter, so
        // their latest files are kept too; otherwise widening the reader could see an older value
        // or a null.
        readFieldIds.addAll(filterFieldIds);
        List<ManifestEntry> kept = new ArrayList<>(group.size());
        for (ManifestEntry entry : group) {
            Set<Integer> fileIds = fileFieldIds.apply(entry);
            for (int id : readFieldIds) {
                if (fileIds.contains(id)) {
                    kept.add(entry);
                    break;
                }
            }
        }
        if (anchor != null && !kept.contains(anchor)) {
            kept.add(anchor);
        }
        // Blob and vector-store files may each cover only a sub-range of their group, and the
        // reader would derive the group's range from them and drop the other rows, so keep the
        // anchor. An incremental scan can see a group with no normal file at all, which has no
        // anchor to keep.
        if (anchor == null
                && !kept.isEmpty()
                && kept.stream().allMatch(e -> isDedicatedFile(e.file()))
                && !group.stream().allMatch(e -> isDedicatedFile(e.file()))) {
            kept.add(retrieveAnchorFile(group, ManifestEntry::file));
        }
        // Group must contribute at least one file so the reader sees rowCount and can NULL-fill
        // missing columns for the projection's rows. The representative must be a full-range
        // normal file: a blob or vector-store file covers only a sub-range of the group's row
        // ids, so the split would silently emit fewer rows than the group contains.
        return kept.isEmpty()
                ? Collections.singletonList(retrieveAnchorFile(group, ManifestEntry::file))
                : kept;
    }

    private static boolean isDedicatedFile(DataFileMeta file) {
        return isBlobFile(file.fileName()) || isVectorStoreFile(file.fileName());
    }

    public int[] comparisonProjection(long startSchemaId, long endSchemaId, Set<Integer> fields) {
        TableSchema end = scanTableSchema(endSchemaId);
        if (!fields.isEmpty() && startSchemaId != endSchemaId) {
            checkState(
                    compatibleForDiff(
                            scanTableSchema(startSchemaId).logicalRowType(), end.logicalRowType()),
                    "Data Evolution DIFF cannot compare incompatible schemas %s and %s.",
                    startSchemaId,
                    endSchemaId);
        }
        List<DataField> schemaFields = end.fields();
        return IntStream.range(0, schemaFields.size())
                .filter(i -> fields.contains(schemaFields.get(i).id()))
                .toArray();
    }

    private static boolean compatibleForDiff(RowType start, RowType end) {
        for (DataField field : start.getFields()) {
            if (!end.containsField(field.id())
                    || !field.type().equals(end.getField(field.id()).type())) {
                return false;
            }
        }
        // Both snapshots are read with the end schema. Missing columns must read as null.
        for (DataField field : end.getFields()) {
            if (!start.containsField(field.id())
                    && (!field.type().isNullable()
                            || field.defaultValue() != null
                            || field.generationExpression() != null)) {
                return false;
            }
        }
        return true;
    }

    public Set<Integer> fileFieldIdsForEntry(ManifestEntry entry) {
        return fileFieldIdsCache.computeIfAbsent(
                Pair.of(entry.file().schemaId(), entry.file().writeCols()),
                pair -> {
                    TableSchema fileSchema = scanTableSchema(entry.file().schemaId());
                    return fileFieldIds(fileSchema, entry.file());
                });
    }

    @VisibleForTesting
    static EvolutionStats evolutionStats(
            TableSchema schema,
            Function<Long, TableSchema> scanTableSchema,
            List<ManifestEntry> metas,
            EvolutionStatsCache evolutionStatsCache) {
        long groupStart =
                metas.stream()
                        .map(ManifestEntry::file)
                        .map(DataFileMeta::nonNullRowIdRange)
                        .mapToLong(range -> range.from)
                        .min()
                        .orElseThrow(() -> new IllegalArgumentException("Empty evolution group."));
        long groupEnd =
                metas.stream()
                        .map(ManifestEntry::file)
                        .map(DataFileMeta::nonNullRowIdRange)
                        .mapToLong(range -> range.to)
                        .max()
                        .orElseThrow(() -> new IllegalArgumentException("Empty evolution group."));
        long groupRowCount = groupEnd - groupStart + 1;
        Set<Integer> excludedFileFieldIds =
                metas.stream()
                        .filter(
                                entry ->
                                        isBlobFile(entry.file().fileName())
                                                || isVectorStoreFile(entry.file().fileName()))
                        .flatMap(
                                entry ->
                                        evolutionStatsCache.get(scanTableSchema, entry.file())
                                                .dataFileSchema().fields().stream()
                                                .map(DataField::id))
                        .collect(Collectors.toSet());
        // exclude blob and vector-store files, useless for predicate eval
        List<ManifestEntry> normalMetas =
                metas.stream()
                        .filter(entry -> !isBlobFile(entry.file().fileName()))
                        .filter(entry -> !isVectorStoreFile(entry.file().fileName()))
                        .collect(Collectors.toList());

        int[] allFields = schema.fields().stream().mapToInt(DataField::id).toArray();
        DataType[] targetTypes =
                schema.fields().stream().map(DataField::type).toArray(DataType[]::new);
        int fieldsCount = schema.fields().size();
        int[] rowOffsets = new int[fieldsCount];
        int[] fieldOffsets = new int[fieldsCount];
        long[] latestSequences = new long[fieldsCount];
        boolean[] tiedLatestProviders = new boolean[fieldsCount];
        Arrays.fill(rowOffsets, -1);
        Arrays.fill(fieldOffsets, -1);
        Arrays.fill(latestSequences, Long.MIN_VALUE);

        InternalRow[] min = new InternalRow[normalMetas.size()];
        InternalRow[] max = new InternalRow[normalMetas.size()];
        BinaryArray[] nullCounts = new BinaryArray[normalMetas.size()];
        EvolutionStatsCache.ProjectedFileSchema[] projectedSchemas =
                new EvolutionStatsCache.ProjectedFileSchema[normalMetas.size()];

        for (int i = 0; i < normalMetas.size(); i++) {
            DataFileMeta file = normalMetas.get(i).file();
            SimpleStats stats = file.valueStats();
            min[i] = stats.minValues();
            max[i] = stats.maxValues();
            nullCounts[i] = stats.nullCounts();
            EvolutionStatsCache.ProjectedFileSchema projected =
                    evolutionStatsCache.get(scanTableSchema, file);
            projectedSchemas[i] = projected;
            for (int j = 0; j < fieldsCount; j++) {
                if (projected.fieldStats(allFields[j]) == null) {
                    continue;
                }
                long sequence = file.maxSequenceNumber();
                if (sequence > latestSequences[j]) {
                    latestSequences[j] = sequence;
                    rowOffsets[j] = i;
                    tiedLatestProviders[j] = false;
                } else if (sequence == latestSequences[j]) {
                    tiedLatestProviders[j] = true;
                }
            }
        }

        for (int j = 0; j < fieldsCount; j++) {
            if (rowOffsets[j] == -1) {
                if (excludedFileFieldIds.contains(allFields[j])) {
                    rowOffsets[j] = -2;
                }
                continue;
            }
            int provider = rowOffsets[j];
            DataFileMeta file = normalMetas.get(provider).file();
            EvolutionStatsCache.FileFieldStats fileStats =
                    projectedSchemas[provider].fieldStats(allFields[j]);
            Range fileRange = file.nonNullRowIdRange();
            // A sub-field-level data evolution file may store only part of a nested struct
            // (e.g. nest<a> of nest<a,b>); its file type then does not equal the full target
            // struct and fails the type check below. Skipping stats for such a field is
            // intentional: it is left as "no stats" so no file is wrongly pruned, rather than
            // composing partial-struct stats across files. Struct columns rarely carry useful
            // min/max and data evolution does not push predicates down, so little is lost.
            if (tiedLatestProviders[j]
                    || !fileStats.hasStats()
                    || !fileStats.type().equalsIgnoreFieldId(targetTypes[j])
                    || fileRange.from != groupStart
                    || fileRange.to != groupEnd) {
                rowOffsets[j] = -2;
                continue;
            }
            int fieldOffset = fileStats.index();
            if (!isValidStats(file.valueStats(), fieldOffset, targetTypes[j], groupRowCount)) {
                rowOffsets[j] = -2;
                continue;
            }
            fieldOffsets[j] = fieldOffset;
        }
        DataEvolutionRow finalMin =
                new DataEvolutionRow(normalMetas.size(), rowOffsets, fieldOffsets);
        DataEvolutionRow finalMax =
                new DataEvolutionRow(normalMetas.size(), rowOffsets, fieldOffsets);
        // For null-count specifically, a field absent from every file in the group means every
        // logical row is null for that field — encode as groupRowCount so stats predicates can
        // prune non-null comparisons (e.g. `extra2 = 'x'`) instead of falling back to
        // "unknown stats -> keep" in LeafPredicate.test.
        DataEvolutionArray finalNullCounts =
                new DataEvolutionArray(normalMetas.size(), rowOffsets, fieldOffsets, groupRowCount);

        finalMin.setRows(min);
        finalMax.setRows(max);
        finalNullCounts.setRows(nullCounts);
        return new EvolutionStats(groupRowCount, finalMin, finalMax, finalNullCounts);
    }

    private static boolean isValidStats(
            SimpleStats stats, int fieldOffset, DataType type, long rowCount) {
        try {
            Object min = get(stats.minValues(), fieldOffset, type);
            Object max = get(stats.maxValues(), fieldOffset, type);
            BinaryArray nullCounts = stats.nullCounts();
            Long nullCount =
                    nullCounts.isNullAt(fieldOffset) ? null : nullCounts.getLong(fieldOffset);
            if (nullCount != null && (nullCount < 0 || nullCount > rowCount)) {
                return false;
            }
            if ((min == null) != (max == null)) {
                return false;
            }
            if (min == null) {
                return true;
            }
            return (nullCount == null || nullCount != rowCount)
                    && compare(min, max, type.getTypeRoot()) <= 0;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** Note: Keep this thread-safe. */
    @Override
    protected boolean filterByStats(ManifestEntry entry) {
        DataFileMeta file = entry.file();

        // Do not drop a file based on read-column intersection. For data-evolution
        // tables a field absent from a file is an implicit NULL across rowCount()
        // rows, and predicates such as `new_col IS NULL` should still match those
        // rows. Predicate-based stats pruning runs in
        // filterByStats(List<ManifestEntry>), which evolves stats per file via
        // DataEvolutionRow / DataEvolutionArray and correctly reports missing
        // fields as null.

        // If rowRanges is null, all entries should be kept
        if (this.rowRangeIndex == null) {
            return true;
        }

        // If entry.firstRowId does not exist, keep the entry
        Long firstRowId = file.firstRowId();
        if (firstRowId == null) {
            return true;
        }

        // Check if any value in indices is in the range [firstRowId, firstRowId + rowCount - 1]
        long rowCount = file.rowCount();
        long endRowId = firstRowId + rowCount - 1;
        return rowRangeIndex.intersects(firstRowId, endRowId);
    }

    /** Statistics for data evolution. */
    public static class EvolutionStats {

        private final long rowCount;
        private final InternalRow minValues;
        private final InternalRow maxValues;
        private final InternalArray nullCounts;

        public EvolutionStats(
                long rowCount,
                InternalRow minValues,
                InternalRow maxValues,
                InternalArray nullCounts) {
            this.rowCount = rowCount;
            this.minValues = minValues;
            this.maxValues = maxValues;
            this.nullCounts = nullCounts;
        }

        public long rowCount() {
            return rowCount;
        }

        public InternalRow minValues() {
            return minValues;
        }

        public InternalRow maxValues() {
            return maxValues;
        }

        public InternalArray nullCounts() {
            return nullCounts;
        }
    }
}
