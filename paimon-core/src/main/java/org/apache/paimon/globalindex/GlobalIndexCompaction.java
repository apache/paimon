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
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner.toGlobalMeta;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Selects existing index files to rebuild together during an incremental index build. */
public final class GlobalIndexCompaction {

    private GlobalIndexCompaction() {}

    public static List<IndexManifestEntry> genericIndexesToCompact(
            FileStoreTable table,
            String indexType,
            String column,
            Options options,
            List<IndexManifestEntry> indexes,
            List<ManifestEntry> dataFiles) {
        // The vector distance metric cannot be verified from the index manifest.
        if (CoreOptions.isVectorIndexType(indexType)) {
            return Collections.emptyList();
        }

        long rowsPerShard = options.get(CoreOptions.GLOBAL_INDEX_ROW_COUNT_PER_SHARD);
        if (!TextMatch.INDEX_TYPE.equals(indexType)) {
            return indexesToCompact(indexes, dataFiles, rowsPerShard, true);
        }

        GlobalIndexerFactory factory = GlobalIndexerFactoryUtils.load(indexType);
        String analyzer = TextMatch.options(new CoreOptions(options), column);
        IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
        return indexesToCompact(
                indexes,
                dataFiles,
                rowsPerShard,
                true,
                file -> factory.supportsTextMatch(toGlobalMeta(file, paths), analyzer));
    }

    public static List<IndexManifestEntry> indexesToCompact(
            List<IndexManifestEntry> indexes,
            List<ManifestEntry> dataFiles,
            long targetRows,
            boolean alignShards) {
        return indexesToCompact(indexes, dataFiles, targetRows, alignShards, file -> true);
    }

    private static List<IndexManifestEntry> indexesToCompact(
            List<IndexManifestEntry> indexes,
            List<ManifestEntry> dataFiles,
            long targetRows,
            boolean alignShards,
            Predicate<IndexFileMeta> canCompact) {
        checkArgument(targetRows > 0, "Index target row count must be positive.");
        Map<Pair<BinaryRow, Integer>, List<IndexManifestEntry>> groups = new LinkedHashMap<>();
        for (IndexManifestEntry index : indexes) {
            groups.computeIfAbsent(
                            Pair.of(index.partition(), index.bucket()), k -> new ArrayList<>())
                    .add(index);
        }

        Map<Pair<BinaryRow, Integer>, List<Range>> dataRanges = new LinkedHashMap<>();
        for (ManifestEntry file : dataFiles) {
            Pair<BinaryRow, Integer> key = Pair.of(file.partition(), file.bucket());
            if (groups.containsKey(key) && file.file().firstRowId() != null) {
                dataRanges
                        .computeIfAbsent(key, k -> new ArrayList<>())
                        .add(file.file().nonNullRowIdRange());
            }
        }

        List<IndexManifestEntry> result = new ArrayList<>();
        groups.forEach(
                (key, entries) -> {
                    RowRangeIndex selected =
                            compactRanges(
                                    entries,
                                    dataRanges.getOrDefault(key, Collections.emptyList()),
                                    targetRows,
                                    alignShards,
                                    canCompact);
                    for (IndexManifestEntry entry : entries) {
                        if (selected.contains(entry.indexFile().globalIndexMeta().rowRange())) {
                            result.add(entry);
                        }
                    }
                });
        return result;
    }

    private static RowRangeIndex compactRanges(
            List<IndexManifestEntry> entries,
            List<Range> data,
            long targetRows,
            boolean alignShards,
            Predicate<IndexFileMeta> canCompact) {
        List<Range> indexed = new ArrayList<>();
        List<Range> excluded = new ArrayList<>();
        for (IndexManifestEntry entry : entries) {
            Range range = entry.indexFile().globalIndexMeta().rowRange();
            indexed.add(range);
            if (!canCompact.test(entry.indexFile())) {
                excluded.add(range);
            }
        }

        // A sorted index may store different keys for the same rows in several files.
        // Treat overlapping files as one range, even when it exceeds the target.
        List<Range> ranges = Range.sortAndMergeOverlap(indexed);
        if (!data.isEmpty()) {
            List<Range> physical = Range.sortAndMergeOverlap(data, true);
            Range span = new Range(physical.get(0).from, physical.get(physical.size() - 1).to);
            for (Range gap : Range.and(physical, span.exclude(ranges))) {
                if (alignShards && gap.from / targetRows != gap.to / targetRows) {
                    // Only the first and last shard can meet an existing index.
                    ranges.add(
                            new Range(
                                    gap.from, gap.from + (targetRows - 1 - gap.from % targetRows)));
                    ranges.add(new Range(gap.to - gap.to % targetRows, gap.to));
                } else {
                    ranges.add(gap);
                }
            }
            ranges.sort(Comparator.comparingLong(r -> r.from));
        }

        // Excluded files still cover their rows when calculating the gaps above.
        if (!excluded.isEmpty()) {
            RowRangeIndex protectedRows = RowRangeIndex.create(excluded);
            ranges.removeIf(range -> protectedRows.intersects(range.from, range.to));
        }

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
