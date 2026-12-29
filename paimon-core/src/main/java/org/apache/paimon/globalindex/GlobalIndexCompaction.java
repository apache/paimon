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

package org.apache.paimon.globalindex;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner.toGlobalMeta;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Selects adjacent, already indexed row ranges to rebuild together. */
public final class GlobalIndexCompaction {

    private static final String DEFAULT_COMMIT_USER_PREFIX =
            "Compact-Global-Index-Procedure-Committer";

    private GlobalIndexCompaction() {}

    public static boolean shouldSkip(String indexType, Options options) {
        checkArgument(
                !TimeTravelUtil.hasTimeTravelOptions(options),
                "compact_global_index does not support time travel.");
        // The vector distance metric cannot be verified from the index manifest.
        return CoreOptions.isVectorIndexType(indexType);
    }

    /** Skipping an unreadable file would permanently remove its rows from the replacement index. */
    public static FileStoreTable strictReadTable(FileStoreTable table) {
        CoreOptions options = table.coreOptions();
        if (!options.scanIgnoreLostFile() && !options.scanIgnoreCorruptFile()) {
            return table;
        }
        return table.copy(
                new Options()
                        .set(CoreOptions.SCAN_IGNORE_LOST_FILE, false)
                        .set(CoreOptions.SCAN_IGNORE_CORRUPT_FILE, false)
                        .toMap());
    }

    public static String createCommitUser(Options options) {
        String prefix =
                options.getOptional(CoreOptions.COMMIT_USER_PREFIX)
                        .orElse(DEFAULT_COMMIT_USER_PREFIX);
        return CoreOptions.createCommitUser(
                new Options().set(CoreOptions.COMMIT_USER_PREFIX, prefix));
    }

    /** Move both additions and deletions from the index writers into a single COMPACT snapshot. */
    public static CommitMessage toCompactMessage(CommitMessage message) {
        CommitMessageImpl input = (CommitMessageImpl) message;
        DataIncrement increment = input.newFilesIncrement();
        checkArgument(
                increment.newFiles().isEmpty()
                        && increment.deletedFiles().isEmpty()
                        && increment.changelogFiles().isEmpty()
                        && input.compactIncrement().isEmpty(),
                "Expected an index-only build message.");
        return new CommitMessageImpl(
                input.partition(),
                input.bucket(),
                input.totalBuckets(),
                DataIncrement.emptyIncrement(),
                new CompactIncrement(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        increment.newIndexFiles(),
                        increment.deletedIndexFiles()),
                input.checkFromSnapshot());
    }

    /** Read only the selected ranges, using the same files for the replacement commit. */
    public static <T> Optional<ScanResult<T>> scan(
            long snapshotId,
            List<IndexManifestEntry> selected,
            Function<RowRangeIndex, List<T>> read,
            Function<List<T>, Stream<DataFileMeta>> dataFiles) {
        if (selected.isEmpty()) {
            return Optional.empty();
        }
        RowRangeIndex toCompact =
                RowRangeIndex.create(
                        selected.stream()
                                .map(entry -> entry.indexFile().globalIndexMeta().rowRange())
                                .collect(Collectors.toList()));
        List<T> entries = read.apply(toCompact);

        // Compacted append files without firstRowId cannot be split into index shards.
        RowRangeIndex available =
                RowRangeIndex.create(
                        dataFiles
                                .apply(entries)
                                .filter(file -> file.firstRowId() != null)
                                .map(DataFileMeta::nonNullRowIdRange)
                                .collect(Collectors.toList()));
        if (!toCompact.ranges().stream().allMatch(available::contains)) {
            return Optional.empty();
        }
        return Optional.of(new ScanResult<>(snapshotId, toCompact, entries, selected));
    }

    public static List<IndexManifestEntry> sortedIndexesToCompact(
            List<IndexManifestEntry> indexes,
            String indexType,
            DataField field,
            LazyField<SortedGlobalIndexWriter> writer,
            long rowsPerShard) {
        // Adjacent multivalue files can index different children of an ARRAY<ROW>.
        if (indexes.isEmpty()
                || DataEvolutionIndexSchema.isArrayFieldIndex(indexType, field.type())) {
            return Collections.emptyList();
        }
        if (rowsPerShard > 0) {
            return indexesToCompact(indexes, rowsPerShard, true);
        }
        return indexesToCompact(
                indexes,
                writer.get().targetRecordsPerFile(),
                writer.get().keyExtractor().localSort());
    }

    public static List<IndexManifestEntry> genericIndexesToCompact(
            FileStoreTable table,
            String indexType,
            String column,
            Options options,
            List<IndexManifestEntry> indexes) {
        if (shouldSkip(indexType, options) || indexes.isEmpty()) {
            return Collections.emptyList();
        }

        if (TextMatch.INDEX_TYPE.equals(indexType)) {
            GlobalIndexerFactory factory = GlobalIndexerFactoryUtils.load(indexType);
            String analyzer = TextMatch.options(new CoreOptions(options), column);
            IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
            indexes =
                    indexes.stream()
                            .filter(
                                    entry ->
                                            factory.supportsTextMatch(
                                                    toGlobalMeta(entry.indexFile(), paths),
                                                    analyzer))
                            .collect(Collectors.toList());
        }
        return indexesToCompact(
                indexes, options.get(CoreOptions.GLOBAL_INDEX_ROW_COUNT_PER_SHARD), true);
    }

    static List<IndexManifestEntry> indexesToCompact(
            List<IndexManifestEntry> indexes, long targetRows, boolean alignShards) {
        checkArgument(targetRows > 0, "Index target row count must be positive.");
        Map<Pair<BinaryRow, Integer>, List<IndexManifestEntry>> groups = new LinkedHashMap<>();
        for (IndexManifestEntry index : indexes) {
            groups.computeIfAbsent(
                            Pair.of(index.partition(), index.bucket()), k -> new ArrayList<>())
                    .add(index);
        }

        List<IndexManifestEntry> result = new ArrayList<>();
        for (List<IndexManifestEntry> entries : groups.values()) {
            RowRangeIndex selected = compactRanges(entries, targetRows, alignShards);
            for (IndexManifestEntry entry : entries) {
                if (selected.contains(entry.indexFile().globalIndexMeta().rowRange())) {
                    result.add(entry);
                }
            }
        }
        return result;
    }

    private static RowRangeIndex compactRanges(
            List<IndexManifestEntry> entries, long targetRows, boolean alignShards) {
        // Different sorted index files may cover the same rows. Replace them together.
        List<Range> ranges =
                Range.sortAndMergeOverlap(
                        entries.stream()
                                .map(entry -> entry.indexFile().globalIndexMeta().rowRange())
                                .collect(Collectors.toList()));
        List<Range> selected = new ArrayList<>();
        int start = 0;
        while (start < ranges.size()) {
            long from = ranges.get(start).from;
            long to = ranges.get(start).to;
            int end = start + 1;
            while (end < ranges.size()) {
                Range next = ranges.get(end);
                if (to + 1 != next.from
                        || next.to - from >= targetRows
                        || (alignShards && from / targetRows != next.to / targetRows)) {
                    break;
                }
                to = next.to;
                end++;
            }
            if (end > start + 1) {
                selected.add(new Range(from, to));
            }
            start = end;
        }
        return RowRangeIndex.create(selected);
    }
}
