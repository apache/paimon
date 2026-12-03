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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.paimon.utils.Preconditions.checkState;

/** Snapshot-local shared router groups, validated before publication and before query planning. */
public final class SharedCentroidIndex {

    private SharedCentroidIndex() {}

    public static List<List<IndexFileMeta>> groupAndValidate(
            Collection<IndexManifestEntry> entries) {
        if (entries.stream()
                .noneMatch(
                        entry ->
                                entry.indexFile().globalIndexMeta() != null
                                        && CentroidIndexMeta.isShared(
                                                entry.indexFile().globalIndexMeta().indexMeta()))) {
            return Collections.emptyList();
        }
        Map<BinaryRow, Map<Pair<Integer, String>, List<IndexFileMeta>>> partitions =
                new HashMap<>();
        for (IndexManifestEntry entry : entries) {
            IndexFileMeta file = entry.indexFile();
            GlobalIndexMeta meta = file.globalIndexMeta();
            if (meta == null) {
                continue;
            }
            if (CentroidIndexMeta.isShared(meta.indexMeta())) {
                checkState(
                        entry.bucket() == 0, "Shared centroid indexes require table-wide row IDs.");
            }
            partitions
                    .computeIfAbsent(entry.partition(), ignored -> new HashMap<>())
                    .computeIfAbsent(
                            Pair.of(meta.indexFieldId(), file.indexType()),
                            ignored -> new ArrayList<>())
                    .add(file);
        }
        List<List<IndexFileMeta>> groups = new ArrayList<>();
        for (Map<Pair<Integer, String>, List<IndexFileMeta>> partition : partitions.values()) {
            for (List<IndexFileMeta> files : partition.values()) {
                List<IndexFileMeta> shared = new ArrayList<>();
                List<Range> legacy = new ArrayList<>();
                for (IndexFileMeta file : files) {
                    if (CentroidIndexMeta.isShared(file.globalIndexMeta().indexMeta())) {
                        shared.add(file);
                    } else {
                        legacy.add(file.globalIndexMeta().rowRange());
                    }
                }
                if (!shared.isEmpty()) {
                    validate(shared);
                    RowRangeIndex legacyCoverage = RowRangeIndex.create(legacy);
                    for (IndexFileMeta file : shared) {
                        if (CentroidIndexMeta.isCoverage(file)) {
                            GlobalIndexMeta meta = file.globalIndexMeta();
                            checkState(
                                    !legacyCoverage.intersects(
                                            meta.rowRangeStart(), meta.rowRangeEnd()),
                                    "Shared index has overlapping legacy centroid coverage.");
                        }
                    }
                    groups.add(shared);
                }
            }
        }
        return groups;
    }

    private static void validate(List<IndexFileMeta> files) {
        IndexFileMeta router = null;
        int nlist = 0;
        long coveredVectors = 0;
        long indexedVectors = 0;
        List<Range> ranges = new ArrayList<>();
        Map<Range, IndexFileMeta> coverage = new HashMap<>();
        Map<Range, Map<Integer, IndexFileMeta>> bitmaps = new HashMap<>();
        for (IndexFileMeta file : files) {
            GlobalIndexMeta meta = file.globalIndexMeta();
            checkState(
                    meta.rowRangeStart() >= 0
                            && meta.rowRangeEnd() >= meta.rowRangeStart()
                            && meta.rowRangeEnd() < Long.MAX_VALUE
                            && file.rowCount() >= 0,
                    "Invalid shared centroid row range or count.");
            CentroidIndexFile descriptor = descriptor(file);
            if (descriptor.routingModel()) {
                checkState(
                        router == null,
                        "Multiple shared centroid routing models in one partition and index.");
                checkState(
                        file.fileName().equals(descriptor.routerFileName()),
                        "Shared router must reference itself.");
                checkState(file.rowCount() == 0, "A shared router does not contain indexed rows.");
                router = file;
                nlist = descriptor.nlist();
                checkState(nlist > 0, "Shared centroid routing model has no centroids.");
            } else if (descriptor.coverage()) {
                checkState(
                        file.fileSize() == 0 && descriptor.metadata() == null,
                        "Shared centroid coverage must be a zero-byte marker.");
                checkState(
                        file.rowCount() <= meta.rowRange().count(),
                        "Invalid centroid coverage count.");
                ranges.add(meta.rowRange());
                checkState(
                        coverage.put(meta.rowRange(), file) == null,
                        "Duplicate shared centroid coverage.");
                coveredVectors = Math.addExact(coveredVectors, file.rowCount());
            } else if (descriptor.scalarIndex()) {
                checkState(
                        bitmaps.computeIfAbsent(meta.rowRange(), ignored -> new HashMap<>())
                                        .put(descriptor.fieldId(), file)
                                == null,
                        "Duplicate shared centroid bitmap field.");
            } else {
                checkState(
                        file.rowCount() > 0 && file.rowCount() <= meta.rowRange().count(),
                        "Invalid shared centroid shard count.");
                indexedVectors = Math.addExact(indexedVectors, file.rowCount());
            }
        }
        ranges.sort(Comparator.comparingLong(range -> range.from));
        for (int i = 1; i < ranges.size(); i++) {
            checkState(
                    ranges.get(i - 1).to < ranges.get(i).from,
                    "Overlapping shared centroid coverage.");
        }
        checkState(!ranges.isEmpty(), "Missing shared centroid coverage.");
        checkState(
                coveredVectors == indexedVectors,
                "Shared centroid coverage count differs from shard count.");
        RowRangeIndex covered = RowRangeIndex.create(ranges);
        for (IndexFileMeta file : files) {
            CentroidIndexFile descriptor = descriptor(file);
            if (descriptor.coverage() && descriptor.routerFileName() == null) {
                checkState(file.rowCount() == 0, "Non-empty centroid coverage requires a router.");
                continue;
            }
            checkState(
                    router != null
                            && Objects.equals(descriptor.routerFileName(), router.fileName()),
                    "Missing or mismatched shared centroid routing model for %s.",
                    file.fileName());
            if (!descriptor.routingModel() && !descriptor.coverage()) {
                checkState(
                        covered.contains(file.globalIndexMeta().rowRange()),
                        "Shared centroid file is outside committed coverage: %s.",
                        file.fileName());
                if (!descriptor.scalarIndex()) {
                    checkState(descriptor.centroid() < nlist, "Invalid shared centroid ID.");
                }
            }
        }
        validateRangeCounts(files, ranges, coverage);
        for (Map.Entry<Range, IndexFileMeta> entry : coverage.entrySet()) {
            IndexFileMeta marker = entry.getValue();
            int[] fields = marker.globalIndexMeta().extraFieldIds();
            Map<Integer, IndexFileMeta> batch = bitmaps.remove(entry.getKey());
            if (batch == null) {
                batch = Collections.emptyMap();
            }
            int fieldCount = marker.rowCount() == 0 || fields == null ? 0 : fields.length;
            checkState(
                    batch.size() == fieldCount,
                    "Missing or undeclared shared centroid bitmap fields.");
            if (fieldCount > 0) {
                for (int field : fields) {
                    IndexFileMeta bitmap = batch.get(field);
                    checkState(
                            bitmap != null
                                    && bitmap.rowCount() == marker.rowCount()
                                    && Arrays.equals(
                                            fields, bitmap.globalIndexMeta().extraFieldIds()),
                            "Shared centroid bitmap differs from its coverage declaration.");
                }
            }
        }
        checkState(bitmaps.isEmpty(), "Shared centroid bitmap has no matching coverage range.");
    }

    private static void validateRangeCounts(
            List<IndexFileMeta> files, List<Range> ranges, Map<Range, IndexFileMeta> coverage) {
        TreeMap<Long, Integer> starts = new TreeMap<>();
        int[] parent = new int[ranges.size()];
        for (int i = 0; i < ranges.size(); i++) {
            starts.put(ranges.get(i).from, i);
            parent[i] = i;
        }
        // A compacted shard can span several batches. Join those batches once, then compare
        // vector counts in each connected component instead of only a partition-wide total.
        for (IndexFileMeta file : files) {
            if (isShard(file)) {
                int from = starts.floorEntry(file.globalIndexMeta().rowRangeStart()).getValue();
                int to = starts.floorEntry(file.globalIndexMeta().rowRangeEnd()).getValue();
                for (int root = find(parent, from); root < to; root = find(parent, root)) {
                    parent[root] = find(parent, root + 1);
                }
            }
        }
        long[] declared = new long[ranges.size()];
        long[] actual = new long[ranges.size()];
        for (int i = 0; i < ranges.size(); i++) {
            int root = find(parent, i);
            declared[root] = Math.addExact(declared[root], coverage.get(ranges.get(i)).rowCount());
        }
        for (IndexFileMeta file : files) {
            if (isShard(file)) {
                int root =
                        find(
                                parent,
                                starts.floorEntry(file.globalIndexMeta().rowRangeStart())
                                        .getValue());
                actual[root] = Math.addExact(actual[root], file.rowCount());
            }
        }
        checkState(
                Arrays.equals(declared, actual),
                "Shared centroid range coverage differs from shard counts.");
    }

    private static int find(int[] parent, int index) {
        while (index != parent[index]) {
            parent[index] = parent[parent[index]];
            index = parent[index];
        }
        return index;
    }

    /** Replacing files must preserve the row domain and vector count of each retained centroid. */
    public static void validateReplacements(
            Collection<IndexManifestEntry> previous,
            Collection<IndexManifestEntry> current,
            List<IndexManifestEntry> removed,
            List<IndexManifestEntry> added) {
        Map<String, List<Range>> previousRanges = new HashMap<>();
        for (IndexManifestEntry entry : previous) {
            IndexFileMeta file = entry.indexFile();
            if (file.globalIndexMeta() != null && CentroidIndexMeta.isCoverage(file)) {
                String router =
                        CentroidIndexMeta.routerFileName(file.globalIndexMeta().indexMeta());
                if (router != null) {
                    previousRanges
                            .computeIfAbsent(router, ignored -> new ArrayList<>())
                            .add(file.globalIndexMeta().rowRange());
                }
            }
        }
        Map<String, RowRangeIndex> previousCoverage = new HashMap<>();
        previousRanges.forEach(
                (router, ranges) -> previousCoverage.put(router, RowRangeIndex.create(ranges)));
        Set<String> retainedRouters = new HashSet<>();
        for (IndexManifestEntry entry : current) {
            if (CentroidIndexMeta.isRoutingModel(entry.indexFile())) {
                retainedRouters.add(entry.indexFile().fileName());
            }
        }
        Map<Pair<String, Integer>, List<IndexFileMeta>> before = new HashMap<>();
        Map<Pair<String, Integer>, List<IndexFileMeta>> after = new HashMap<>();
        for (IndexManifestEntry entry : removed) {
            IndexFileMeta file = entry.indexFile();
            if (isShard(file)) {
                CentroidIndexFile descriptor = descriptor(file);
                if (retainedRouters.contains(descriptor.routerFileName())) {
                    before.computeIfAbsent(
                                    Pair.of(descriptor.routerFileName(), descriptor.centroid()),
                                    ignored -> new ArrayList<>())
                            .add(file);
                }
            }
        }
        for (IndexManifestEntry entry : added) {
            IndexFileMeta file = entry.indexFile();
            if (isShard(file)) {
                CentroidIndexFile descriptor = descriptor(file);
                RowRangeIndex old = previousCoverage.get(descriptor.routerFileName());
                if (old != null
                        && old.intersects(
                                file.globalIndexMeta().rowRangeStart(),
                                file.globalIndexMeta().rowRangeEnd())) {
                    after.computeIfAbsent(
                                    Pair.of(descriptor.routerFileName(), descriptor.centroid()),
                                    ignored -> new ArrayList<>())
                            .add(file);
                }
            }
        }
        checkState(
                before.keySet().equals(after.keySet()),
                "Shared centroid replacement must replace existing shard files.");
        before.forEach(
                (key, files) -> {
                    List<IndexFileMeta> replacements = after.get(key);
                    checkState(
                            rowCount(files) == rowCount(replacements)
                                    && rowRanges(files).equals(rowRanges(replacements)),
                            "Shared centroid replacement changes its row ranges or vector count.");
                });
    }

    private static boolean isShard(IndexFileMeta file) {
        return file.globalIndexMeta() != null
                && CentroidIndexMeta.isShared(file.globalIndexMeta().indexMeta())
                && !CentroidIndexMeta.isRoutingModel(file)
                && !CentroidIndexMeta.isScalarIndex(file)
                && !CentroidIndexMeta.isCoverage(file);
    }

    private static long rowCount(List<IndexFileMeta> files) {
        long count = 0;
        for (IndexFileMeta file : files) {
            count = Math.addExact(count, file.rowCount());
        }
        return count;
    }

    private static List<Range> rowRanges(List<IndexFileMeta> files) {
        List<Range> ranges = new ArrayList<>();
        for (IndexFileMeta file : files) {
            ranges.add(file.globalIndexMeta().rowRange());
        }
        return Range.sortAndMergeOverlap(ranges, true);
    }

    private static CentroidIndexFile descriptor(IndexFileMeta file) {
        return (CentroidIndexFile)
                CentroidIndexMeta.file(
                        new Path(file.fileName()),
                        file.fileSize(),
                        file.rowCount(),
                        file.globalIndexMeta().indexMeta());
    }
}
