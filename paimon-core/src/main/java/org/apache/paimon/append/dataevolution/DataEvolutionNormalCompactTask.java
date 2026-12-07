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

package org.apache.paimon.append.dataevolution;

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.operation.AppendFileStoreWrite;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RecordWriter;
import org.apache.paimon.utils.SetUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.append.dataevolution.DataEvolutionCompactProjection.fieldIds;
import static org.apache.paimon.append.dataevolution.DataEvolutionCompactProjection.project;
import static org.apache.paimon.types.BlobType.fieldNamesInBlobFile;
import static org.apache.paimon.types.VectorType.fieldNamesInVectorFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.DataEvolutionUtils.checkContiguousRowRange;
import static org.apache.paimon.utils.DataEvolutionUtils.fileFields;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Compacts normal structured files of a data evolution table. */
public class DataEvolutionNormalCompactTask extends DataEvolutionCompactTask {

    private static final Logger LOG = LoggerFactory.getLogger(DataEvolutionNormalCompactTask.class);

    private final List<Range> protectedRanges;
    private final boolean partialRewrite;

    /**
     * For size-only merges planned by the coordinator, the exact output ranges to write. Carrying
     * the plan on the task keeps the coordinator's rewrite check and {@link #doCompact} from
     * drifting apart. {@code null} for count/split tasks, which plan at execution time.
     */
    @Nullable private final List<Range> plannedOutputRanges;

    public DataEvolutionNormalCompactTask(
            BinaryRow partition,
            List<DataFileMeta> files,
            List<Range> protectedRanges,
            boolean partialRewrite) {
        this(partition, files, protectedRanges, partialRewrite, null);
    }

    public DataEvolutionNormalCompactTask(
            BinaryRow partition,
            List<DataFileMeta> files,
            List<Range> protectedRanges,
            boolean partialRewrite,
            @Nullable List<Range> plannedOutputRanges) {
        super(partition, files);
        Range inputRange = checkContiguousRowRange(files);
        checkArgument(
                !partialRewrite
                        || files.stream()
                                .allMatch(
                                        file ->
                                                file.nonNullRowIdRange()
                                                        .equals(files.get(0).nonNullRowIdRange())),
                "Partial normal compaction requires identical row-ID ranges.");
        this.protectedRanges =
                Collections.unmodifiableList(Range.sortAndMergeOverlap(protectedRanges));
        this.partialRewrite = partialRewrite;
        this.plannedOutputRanges =
                plannedOutputRanges == null
                        ? null
                        : Collections.unmodifiableList(new ArrayList<>(plannedOutputRanges));
        if (this.plannedOutputRanges != null) {
            validatePlannedOutputRanges(inputRange, this.protectedRanges, this.plannedOutputRanges);
        }
    }

    private static void validatePlannedOutputRanges(
            Range inputRange, List<Range> protectedRanges, List<Range> plannedRanges) {
        checkArgument(!plannedRanges.isEmpty(), "Planned output ranges must not be empty.");
        checkArgument(
                plannedRanges.get(0).from == inputRange.from
                        && plannedRanges.get(plannedRanges.size() - 1).to == inputRange.to,
                "Planned output ranges %s must cover input range %s.",
                plannedRanges,
                inputRange);
        for (int i = 0; i < plannedRanges.size(); i++) {
            Range range = plannedRanges.get(i);
            checkArgument(range.from <= range.to, "Invalid planned output range %s.", range);
            if (i > 0) {
                Range previous = plannedRanges.get(i - 1);
                checkArgument(
                        previous.to + 1 == range.from,
                        "Planned output ranges are not contiguous: %s then %s.",
                        previous,
                        range);
                checkArgument(
                        !crossesProtectedRange(protectedRanges, previous, range),
                        "Planned output boundary between %s and %s crosses a protected range.",
                        previous,
                        range);
            }
        }
    }

    public List<Range> protectedRanges() {
        return protectedRanges;
    }

    public boolean partialRewrite() {
        return partialRewrite;
    }

    @Nullable
    public List<Range> plannedOutputRanges() {
        return plannedOutputRanges;
    }

    @Override
    public boolean equals(Object other) {
        return super.equals(other)
                && protectedRanges.equals(((DataEvolutionNormalCompactTask) other).protectedRanges)
                && partialRewrite == ((DataEvolutionNormalCompactTask) other).partialRewrite
                && Objects.equals(
                        plannedOutputRanges,
                        ((DataEvolutionNormalCompactTask) other).plannedOutputRanges);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), protectedRanges, partialRewrite, plannedOutputRanges);
    }

    @Override
    public TaskType type() {
        return TaskType.NORMAL;
    }

    @Override
    public CommitMessage doCompact(FileStoreTable table, String commitUser) throws Exception {
        CoreOptions options = table.coreOptions();

        checkArgument(
                !isVectorStoreFile(compactBefore.get(0).fileName()),
                "Vector-store files are compacted by %s.",
                DataEvolutionVectorCompactTask.class.getSimpleName());

        boolean splitLargeFiles =
                !partialRewrite && options.dataEvolutionCompactionSplitLargeFiles();
        Map<String, String> writeOptions = new HashMap<>(DYNAMIC_WRITE_OPTIONS);
        if (splitLargeFiles) {
            writeOptions.put(CoreOptions.TARGET_FILE_SIZE.key(), Long.MAX_VALUE + " b");
        }
        table = table.copy(writeOptions);
        long firstRowId = compactBefore.get(0).nonNullFirstRowId();

        RowType readWriteType = readWriteType(table);
        FileStorePathFactory pathFactory = table.store().pathFactory();
        AppendOnlyFileStore store = (AppendOnlyFileStore) table.store();

        DataSplit dataSplit =
                DataSplit.builder()
                        .withPartition(partition)
                        .withBucket(0)
                        .withDataFiles(compactBefore)
                        .withBucketPath(pathFactory.bucketPath(partition, 0).toString())
                        .rawConvertible(false)
                        .build();
        RecordReader<InternalRow> reader =
                store.newDataEvolutionRead().withReadType(readWriteType).createReader(dataSplit);
        AppendFileStoreWrite storeWrite = (AppendFileStoreWrite) store.newWrite(commitUser);
        storeWrite.withWriteType(readWriteType);
        storeWrite.withFileSource(FileSource.COMPACT);
        RecordWriter<InternalRow> writer = storeWrite.createWriter(partition, 0);
        long targetFileSize = options.targetFileSize(false);
        List<Range> outputRanges;
        if (plannedOutputRanges != null) {
            outputRanges = plannedOutputRanges;
        } else if (!splitLargeFiles) {
            outputRanges = Collections.singletonList(checkContiguousRowRange(compactBefore));
        } else {
            long largeFileThreshold =
                    DataEvolutionCompactCoordinator.largeFileThreshold(
                            targetFileSize, options.dataEvolutionCompactionLargeFileRatio());
            // Size-only merges are planned at input-file boundaries, matching the coordinator's
            // rewrite check so whole-file sizes bound every output.
            List<Range> mergeRanges =
                    compactBefore.size() < options.compactionMinFileNum()
                                    && compactBefore.stream()
                                            .allMatch(file -> file.fileSize() <= largeFileThreshold)
                            ? planMergeOutputRanges(
                                    compactBefore,
                                    protectedRanges,
                                    targetFileSize,
                                    largeFileThreshold)
                            : null;
            outputRanges = mergeRanges != null ? mergeRanges : planOutputRanges(targetFileSize);
        }
        List<DataFileMeta> writeResult = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            for (Range range : outputRanges) {
                for (long remaining = range.count(); remaining > 0; remaining--) {
                    checkArgument(iterator.hasNext(), "Missing rows in normal compaction input.");
                    writer.write(iterator.next());
                }
                List<DataFileMeta> output =
                        writer.prepareCommit(false).newFilesIncrement().newFiles();
                checkArgument(
                        output.size() == 1,
                        "Each planned compaction range should produce one normal file.");
                writeResult.add(output.get(0));
            }
            checkArgument(!iterator.hasNext(), "Unexpected extra rows in normal compaction input.");
        }
        try {
            writer.close();
            storeWrite.close();
        } catch (Exception e) {
            LOG.warn("Failed to close reader and writer.", e);
        }

        long minSequenceNumber = minSequenceId(compactBefore);
        long maxSequenceNumber = maxSequenceId(compactBefore);
        long nextRowId = firstRowId;
        long[] writeColsSequences =
                options.ignoreIndexColumnUpdate() && !writeResult.isEmpty()
                        ? compactedWriteColsSequences(
                                table,
                                writeResult
                                        .get(0)
                                        .assignSequenceNumber(minSequenceNumber, maxSequenceNumber))
                        : null;
        for (DataFileMeta file : writeResult) {
            DataFileMeta dataFileMeta =
                    file.assignFirstRowId(nextRowId)
                            .assignSequenceNumber(minSequenceNumber, maxSequenceNumber);
            if (writeColsSequences != null) {
                dataFileMeta = dataFileMeta.withWriteColsSequences(writeColsSequences);
            }
            compactAfter.add(dataFileMeta);
            nextRowId += dataFileMeta.rowCount();
        }
        checkSameRowRange("Normal file", compactBefore, compactAfter);

        return commitMessage(compactBefore, compactAfter);
    }

    protected RowType readWriteType(FileStoreTable table) {
        CoreOptions options = table.coreOptions();
        Set<String> fieldsInDedicatedFile =
                SetUtils.union(
                        fieldNamesInBlobFile(table.rowType(), options.blobInlineField()),
                        fieldNamesInVectorFile(table.rowType(), options.withVectorFormat()));
        RowType normalType =
                new RowType(
                        table.rowType().getFields().stream()
                                .filter(f -> !fieldsInDedicatedFile.contains(f.name()))
                                .collect(Collectors.toList()));
        if (!partialRewrite) {
            return normalType;
        }
        boolean nestedFieldEnabled = options.dataEvolutionNestedFieldEnabled();
        SchemaManager schemaManager = table.schemaManager();
        Map<Long, TableSchema> schemas = new HashMap<>();
        Set<Integer> fieldIds = new HashSet<>();
        for (DataFileMeta file : compactBefore) {
            fieldIds.addAll(
                    fieldIds(
                            fileFields(
                                    schemas.computeIfAbsent(file.schemaId(), schemaManager::schema),
                                    file),
                            nestedFieldEnabled));
        }
        for (String partitionKey : table.partitionKeys()) {
            fieldIds.add(table.rowType().getField(partitionKey).id());
        }
        return project(normalType, fieldIds, nestedFieldEnabled);
    }

    @VisibleForTesting
    List<Range> planOutputRanges(long targetFileSize) {
        return planOutputRanges(targetFileSize, Integer.MAX_VALUE);
    }

    @Nullable
    List<Range> planMergeOutputRanges(long targetFileSize, long largeFileThreshold) {
        return planMergeOutputRanges(
                compactBefore, protectedRanges, targetFileSize, largeFileThreshold);
    }

    /**
     * Plans a size-only merge at existing input-file boundaries. Whole input files (or whole
     * column-version groups) are packed into output ranges, so the whole-file sizes bound every
     * planned output even when rows are heavily skewed. Returns {@code null} when the merge would
     * not reduce the file count or would create a file the split trigger selects on the next
     * invocation.
     *
     * <p>Merged outputs target {@code targetFileSize} but may exceed it to reduce the file count.
     * Their packing ceiling is {@code min(2 * targetFileSize, 80% of largeFileThreshold)}, but
     * never below {@code targetFileSize}. The 20% gap below the split threshold absorbs typical
     * physical size changes from re-encoding merged rows, so a planned output normally stays clear
     * of the threshold even when its actual size differs from the sum of the input file sizes. This
     * is a known limitation, not a hard guarantee: a strict guarantee would require persisted file
     * provenance so the split trigger can skip merge outputs, which this planner does not
     * implement.
     *
     * <p>Consolidating several column versions of one row range is exempt from the threshold and is
     * planned even when the merged output exceeds {@code largeFileThreshold}, because it always
     * reduces the file count. Such a file may still be split into row sub-ranges by a later split
     * trigger when its range is splittable; when the range is protected by a BLOB or VECTOR file
     * and cannot be split, it remains a single large file.
     *
     * <p>Fixed point: a non-null result strictly reduces the file count, and every non-version
     * output is planned at most at the packing ceiling, so the split trigger normally does not
     * select the merged files. Repeating independent invocations therefore normally converges
     * monotonically: either this function returns {@code null} (nothing left to improve) or the
     * layout loses at least one file without any split selecting its output.
     */
    @Nullable
    static List<Range> planMergeOutputRanges(
            List<DataFileMeta> files,
            List<Range> protectedRanges,
            long targetFileSize,
            long largeFileThreshold) {
        List<List<DataFileMeta>> units =
                new RangeHelper<>(DataFileMeta::nonNullRowIdRange).mergeOverlappingRanges(files);

        // Units joined by a protected range cannot be separated by an output boundary.
        List<MergeUnit> unitsToPack = new ArrayList<>();
        for (List<DataFileMeta> unit : units) {
            MergeUnit current =
                    new MergeUnit(
                            checkContiguousRowRange(unit),
                            unit.stream().mapToLong(DataFileMeta::fileSize).sum(),
                            unit.size(),
                            1);
            if (!unitsToPack.isEmpty()
                    && crossesProtectedRange(
                            protectedRanges,
                            unitsToPack.get(unitsToPack.size() - 1).range,
                            current.range)) {
                unitsToPack.add(unitsToPack.remove(unitsToPack.size() - 1).merge(current));
            } else {
                unitsToPack.add(current);
            }
        }

        // Merged outputs may exceed target-file-size, but the split trigger must not select them
        // again. Bound the overshoot at 2x target so a large large-file-ratio cannot create
        // unbounded files, and keep a 20% gap below the split threshold so typical re-encoding
        // growth does not push an output across it. The ceiling is never below target: candidate
        // files are at most target-sized, so this keeps the first unit from forming a lone group
        // above the ceiling.
        long doubledTarget =
                targetFileSize > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : targetFileSize * 2;
        long safeThreshold = largeFileThreshold - largeFileThreshold / 5;
        long packingTarget = Math.max(targetFileSize, Math.min(doubledTarget, safeThreshold));
        List<Range> result = new ArrayList<>();
        List<Long> sizes = new ArrayList<>();
        List<Integer> fileCounts = new ArrayList<>();
        List<Integer> unitCounts = new ArrayList<>();
        long currentSize = 0L;
        int currentFileCount = 0;
        int currentUnitCount = 0;
        long from = 0L;
        long to = 0L;
        boolean started = false;
        for (MergeUnit unit : unitsToPack) {
            // Overflow-safe: a single unit may already exceed the packing ceiling.
            if (started && unit.size > packingTarget - currentSize) {
                result.add(new Range(from, to));
                sizes.add(currentSize);
                fileCounts.add(currentFileCount);
                unitCounts.add(currentUnitCount);
                started = false;
                currentSize = 0L;
                currentFileCount = 0;
                currentUnitCount = 0;
            }
            if (!started) {
                from = unit.range.from;
                started = true;
            }
            to = unit.range.to;
            currentSize += unit.size;
            currentFileCount += unit.fileCount;
            currentUnitCount += unit.unitCount;
        }
        result.add(new Range(from, to));
        sizes.add(currentSize);
        fileCounts.add(currentFileCount);
        unitCounts.add(currentUnitCount);

        if (result.size() >= files.size()) {
            return null;
        }
        for (int i = 0; i < result.size(); i++) {
            // Consolidating several column versions of one range always reduces the file count,
            // so it is planned even when the merged output exceeds the split threshold. A later
            // split may divide the consolidated file into row sub-ranges, but it cannot recreate
            // the multiple column versions.
            boolean versionConsolidation = unitCounts.get(i) == 1 && fileCounts.get(i) > 1;
            if (!versionConsolidation && sizes.get(i) > packingTarget) {
                return null;
            }
        }
        return result;
    }

    private static boolean crossesProtectedRange(
            List<Range> protectedRanges, Range before, Range after) {
        return protectedRanges.stream()
                .anyMatch(range -> range.from <= before.to && range.to >= after.from);
    }

    /** A set of input files that must share one output boundary. */
    private static class MergeUnit {

        private final Range range;
        private final long size;
        private final int fileCount;
        private final int unitCount;

        private MergeUnit(Range range, long size, int fileCount, int unitCount) {
            this.range = range;
            this.size = size;
            this.fileCount = fileCount;
            this.unitCount = unitCount;
        }

        private MergeUnit merge(MergeUnit other) {
            return new MergeUnit(
                    new Range(
                            Math.min(range.from, other.range.from),
                            Math.max(range.to, other.range.to)),
                    size + other.size,
                    fileCount + other.fileCount,
                    unitCount + other.unitCount);
        }
    }

    /** Plans up to the requested number of ranges for a coordinator's rewrite check. */
    List<Range> planOutputRanges(long targetFileSize, int rangeLimit) {
        return planOutputRanges(compactBefore, protectedRanges, targetFileSize, rangeLimit);
    }

    static List<Range> planOutputRanges(
            List<DataFileMeta> files,
            List<Range> protectedRanges,
            long targetFileSize,
            int rangeLimit) {
        Range inputRange = checkContiguousRowRange(files);
        double inputSize = files.stream().mapToDouble(DataFileMeta::fileSize).sum();
        long targetRows = Math.max(1L, (long) (inputRange.count() * (targetFileSize / inputSize)));
        List<Range> result = new ArrayList<>();
        int protectedIndex = 0;
        long start = inputRange.from;
        while (true) {
            long end = start + Math.min(targetRows - 1, inputRange.to - start);
            while (protectedIndex < protectedRanges.size()
                    && protectedRanges.get(protectedIndex).to <= end) {
                protectedIndex++;
            }
            if (protectedIndex < protectedRanges.size()
                    && protectedRanges.get(protectedIndex).from <= end) {
                end = protectedRanges.get(protectedIndex).to;
            }
            checkArgument(
                    end <= inputRange.to,
                    "Dedicated range must be contained in the normal compaction range.");
            result.add(new Range(start, end));
            if (end == inputRange.to || result.size() == rangeLimit) {
                return result;
            }
            start = end + 1;
        }
    }
}
