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

package org.apache.paimon.manifest;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.DataEvolutionIndexTypes;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Triple;

import org.apache.paimon.shade.guava30.com.google.common.collect.Iterables;
import org.apache.paimon.shade.guava30.com.google.common.collect.Range;
import org.apache.paimon.shade.guava30.com.google.common.collect.TreeRangeMap;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.index.HashIndexFile.HASH_INDEX;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** IndexManifestFile Handler. */
public class IndexManifestFileHandler {

    private final IndexManifestFile indexManifestFile;

    private final BucketMode bucketMode;

    IndexManifestFileHandler(IndexManifestFile indexManifestFile, BucketMode bucketMode) {
        this.indexManifestFile = indexManifestFile;
        this.bucketMode = bucketMode;
    }

    String write(@Nullable String previousIndexManifest, List<IndexManifestEntry> newIndexFiles) {
        return write(previousIndexManifest, newIndexFiles, false);
    }

    String write(
            @Nullable String previousIndexManifest,
            List<IndexManifestEntry> newIndexFiles,
            boolean dataEvolution) {
        List<IndexManifestEntry> entries =
                previousIndexManifest == null
                        ? new ArrayList<>()
                        : indexManifestFile.read(previousIndexManifest);
        for (IndexManifestEntry entry : entries) {
            checkArgument(entry.kind() == FileKind.ADD);
        }

        Map<String, List<IndexManifestEntry>> previous = separateIndexEntries(entries);
        Map<String, List<IndexManifestEntry>> current = separateIndexEntries(newIndexFiles);

        List<IndexManifestEntry> indexEntries = new ArrayList<>();
        Set<String> indexes = new HashSet<>();
        indexes.addAll(previous.keySet());
        indexes.addAll(current.keySet());
        for (String indexName : indexes) {
            indexEntries.addAll(
                    getIndexManifestFileCombine(indexName)
                            .combine(
                                    previous.getOrDefault(indexName, Collections.emptyList()),
                                    current.getOrDefault(indexName, Collections.emptyList())));
        }

        if (dataEvolution
                && newIndexFiles.stream()
                        .anyMatch(
                                e ->
                                        e.kind() == FileKind.ADD
                                                && e.indexFile().globalIndexMeta() != null)) {
            DataEvolutionIndexTypes.validateCommit(entries, indexEntries);
        }
        return indexManifestFile.writeWithoutRolling(indexEntries);
    }

    private Map<String, List<IndexManifestEntry>> separateIndexEntries(
            List<IndexManifestEntry> indexFiles) {
        Map<String, List<IndexManifestEntry>> result = new HashMap<>();

        for (IndexManifestEntry entry : indexFiles) {
            String indexType = entry.indexFile().indexType();
            result.computeIfAbsent(indexType, k -> new ArrayList<>()).add(entry);
        }
        return result;
    }

    private IndexManifestFileCombiner getIndexManifestFileCombine(String indexType) {
        if (!DELETION_VECTORS_INDEX.equals(indexType) && !HASH_INDEX.equals(indexType)) {
            return new GlobalIndexCombiner();
        }

        if (DELETION_VECTORS_INDEX.equals(indexType) && BucketMode.BUCKET_UNAWARE == bucketMode) {
            return new GlobalCombiner();
        } else {
            return new BucketedCombiner();
        }
    }

    interface IndexManifestFileCombiner {
        List<IndexManifestEntry> combine(
                List<IndexManifestEntry> prevIndexFiles, List<IndexManifestEntry> newIndexFiles);
    }

    /**
     * We combine the previous and new index files by the file name. This is only used for tables
     * without bucket.
     */
    static class GlobalCombiner implements IndexManifestFileCombiner {

        @Override
        public List<IndexManifestEntry> combine(
                List<IndexManifestEntry> prevIndexFiles, List<IndexManifestEntry> newIndexFiles) {
            Map<String, IndexManifestEntry> indexEntries = new HashMap<>();
            Set<String> dvDataFiles = new HashSet<>();
            for (IndexManifestEntry entry : prevIndexFiles) {
                indexEntries.put(entry.indexFile().fileName(), entry);
                LinkedHashMap<String, DeletionVectorMeta> dvRanges = entry.indexFile().dvRanges();
                if (dvRanges != null) {
                    dvDataFiles.addAll(dvRanges.keySet());
                }
            }

            for (IndexManifestEntry entry : newIndexFiles) {
                String fileName = entry.indexFile().fileName();
                LinkedHashMap<String, DeletionVectorMeta> dvRanges = entry.indexFile().dvRanges();
                if (entry.kind() == FileKind.ADD) {
                    checkState(
                            !indexEntries.containsKey(fileName),
                            "Trying to add file %s which is already added.",
                            fileName);
                    if (dvRanges != null) {
                        for (String dataFile : dvRanges.keySet()) {
                            checkState(
                                    !dvDataFiles.contains(dataFile),
                                    "Trying to add dv for data file %s which is already added.",
                                    dataFile);
                            dvDataFiles.add(dataFile);
                        }
                    }
                    indexEntries.put(fileName, entry);
                } else {
                    IndexManifestEntry previous = indexEntries.get(fileName);
                    checkState(
                            previous != null,
                            "Trying to delete file %s which is not exists.",
                            fileName);
                    checkDeletedIndexFile(previous, entry);
                    if (dvRanges != null) {
                        for (String dataFile : dvRanges.keySet()) {
                            checkState(
                                    dvDataFiles.contains(dataFile),
                                    "Trying to delete dv for data file %s which is not exists.",
                                    dataFile);
                            dvDataFiles.remove(dataFile);
                        }
                    }
                    indexEntries.remove(fileName);
                }
            }
            return new ArrayList<>(indexEntries.values());
        }
    }

    /** We combine the previous and new index files by {@link BucketIdentifier}. */
    static class BucketedCombiner implements IndexManifestFileCombiner {

        @Override
        public List<IndexManifestEntry> combine(
                List<IndexManifestEntry> prevIndexFiles, List<IndexManifestEntry> newIndexFiles) {
            Map<BucketIdentifier, IndexManifestEntry> indexEntries = new HashMap<>();
            for (IndexManifestEntry entry : prevIndexFiles) {
                indexEntries.put(identifier(entry), entry);
            }

            // The deleted entry is processed first to avoid overwriting a new entry.
            List<IndexManifestEntry> removed =
                    newIndexFiles.stream()
                            .filter(f -> f.kind() == FileKind.DELETE)
                            .collect(Collectors.toList());
            List<IndexManifestEntry> added =
                    newIndexFiles.stream()
                            .filter(f -> f.kind() == FileKind.ADD)
                            .collect(Collectors.toList());
            for (IndexManifestEntry entry : removed) {
                indexEntries.remove(identifier(entry));
            }
            for (IndexManifestEntry entry : added) {
                indexEntries.put(identifier(entry), entry);
            }
            return new ArrayList<>(indexEntries.values());
        }
    }

    /** We combine the previous and new index files by file name. */
    static class GlobalIndexCombiner implements IndexManifestFileCombiner {

        @Override
        public List<IndexManifestEntry> combine(
                List<IndexManifestEntry> prevIndexFiles, List<IndexManifestEntry> newIndexFiles) {
            Map<String, IndexManifestEntry> indexEntries = new HashMap<>();
            for (IndexManifestEntry entry : prevIndexFiles) {
                indexEntries.put(entry.indexFile().fileName(), entry);
            }

            // The deleted entry is processed first to avoid overwriting a new entry.
            List<IndexManifestEntry> removed =
                    newIndexFiles.stream()
                            .filter(f -> f.kind() == FileKind.DELETE)
                            .collect(Collectors.toList());
            List<IndexManifestEntry> added =
                    newIndexFiles.stream()
                            .filter(f -> f.kind() == FileKind.ADD)
                            .collect(Collectors.toList());
            Set<Triple<BucketIdentifier, Integer, Range<Long>>> removedCentroidRanges =
                    new HashSet<>();
            for (IndexManifestEntry entry : removed) {
                String fileName = entry.indexFile().fileName();
                IndexManifestEntry previous = indexEntries.get(fileName);
                checkState(
                        previous != null,
                        "Trying to delete global index file %s which does not exist.",
                        fileName);
                checkDeletedIndexFile(previous, entry);
                indexEntries.remove(fileName);
                Triple<BucketIdentifier, Integer, Range<Long>> range = centroidRange(previous);
                if (range != null) {
                    removedCentroidRanges.add(range);
                }
            }
            if (!removedCentroidRanges.isEmpty()) {
                for (IndexManifestEntry retained : indexEntries.values()) {
                    checkState(
                            !removedCentroidRanges.contains(centroidRange(retained)),
                            "Cannot partially delete a centroid index generation. File %s still exists.",
                            retained.indexFile().fileName());
                }
            }
            validateRetainedIndexFiles(indexEntries.values(), added);
            for (IndexManifestEntry entry : added) {
                indexEntries.put(entry.indexFile().fileName(), entry);
            }
            return new ArrayList<>(indexEntries.values());
        }

        private static @Nullable Triple<BucketIdentifier, Integer, Range<Long>> centroidRange(
                IndexManifestEntry entry) {
            GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
            return meta != null && CentroidIndexMeta.isWrapped(meta.indexMeta())
                    ? Triple.of(
                            identifier(entry),
                            meta.indexFieldId(),
                            Range.closed(meta.rowRangeStart(), meta.rowRangeEnd()))
                    : null;
        }

        private void validateRetainedIndexFiles(
                Iterable<IndexManifestEntry> retainedIndexFiles,
                List<IndexManifestEntry> addedIndexFiles) {
            // File-local (primary-key) row IDs can overlap other file-local IDs. A
            // table-wide row range must be checked against either kind.
            validateOverlaps(retainedIndexFiles, addedIndexFiles, false);
            validateOverlaps(retainedIndexFiles, addedIndexFiles, true);
        }

        private List<Integer> overlapFieldIds(GlobalIndexMeta meta) {
            return CentroidIndexMeta.hasScalarFields(meta)
                    ? Collections.singletonList(meta.indexFieldId())
                    : meta.getIndexedFieldIds();
        }

        // A shard append inherits one router's fields, but visibility requires every field
        // in the partition. A concurrent field change must also cover disconnected ranges.
        private static void checkCentroidFields(
                IndexManifestEntry entry,
                CentroidIndexMeta.ScalarFields scalarFields,
                Map<Pair<BucketIdentifier, Integer>, Map<Integer, String>> definitions,
                boolean adding) {
            if (!CentroidIndexMeta.isRoutingModel(entry.indexFile())) {
                return;
            }
            GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
            Pair<BucketIdentifier, Integer> key = Pair.of(identifier(entry), meta.indexFieldId());
            Map<Integer, String> fields = scalarFields.forRouter(entry);
            Map<Integer, String> previous =
                    adding ? definitions.putIfAbsent(key, fields) : definitions.get(key);
            checkState(
                    previous == null || previous.equals(fields),
                    "Conflicting centroid scalar fields %s and %s on vector field %s. "
                            + "Retry the operation against the latest snapshot.",
                    previous,
                    fields,
                    meta.indexFieldId());
        }

        private void validateOverlaps(
                Iterable<IndexManifestEntry> retainedIndexFiles,
                List<IndexManifestEntry> addedIndexFiles,
                boolean fileLocalAdditions) {
            Map<BinaryRow, Map<List<Integer>, TreeRangeMap<Long, IndexManifestEntry>>> additions =
                    new HashMap<>();
            Map<Pair<BucketIdentifier, Integer>, Map<Integer, String>> definitions =
                    new HashMap<>();
            CentroidIndexMeta.ScalarFields addedFields =
                    fileLocalAdditions ? null : new CentroidIndexMeta.ScalarFields(addedIndexFiles);
            for (IndexManifestEntry entry : addedIndexFiles) {
                GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
                if (meta == null || fileLocal(meta) != fileLocalAdditions) {
                    continue;
                }
                if (addedFields != null) {
                    checkCentroidFields(entry, addedFields, definitions, true);
                }
                TreeRangeMap<Long, IndexManifestEntry> ranges =
                        additions
                                .computeIfAbsent(entry.partition(), p -> new HashMap<>())
                                .computeIfAbsent(overlapFieldIds(meta), f -> TreeRangeMap.create());
                Range<Long> range = Range.closed(meta.rowRangeStart(), meta.rowRangeEnd());
                Map.Entry<Range<Long>, IndexManifestEntry> previous =
                        ranges.getEntry(meta.rowRangeStart());
                // One representative per covered range suffices, including for sibling shards.
                if (previous == null || !previous.getKey().encloses(range)) {
                    ranges.put(range, entry);
                }
            }
            if (additions.isEmpty()) {
                return;
            }
            CentroidIndexMeta.ScalarFields retainedFields =
                    definitions.isEmpty()
                            ? null
                            : new CentroidIndexMeta.ScalarFields(retainedIndexFiles);
            for (IndexManifestEntry retained : retainedIndexFiles) {
                Map<List<Integer>, TreeRangeMap<Long, IndexManifestEntry>> partition =
                        additions.get(retained.partition());
                GlobalIndexMeta retainedMeta = retained.indexFile().globalIndexMeta();
                if (partition == null
                        || retainedMeta == null
                        || (fileLocalAdditions && fileLocal(retainedMeta))) {
                    continue;
                }
                TreeRangeMap<Long, IndexManifestEntry> ranges =
                        partition.get(overlapFieldIds(retainedMeta));
                if (ranges == null) {
                    continue;
                }
                if (retainedFields != null) {
                    checkCentroidFields(retained, retainedFields, definitions, false);
                }
                Range<Long> range =
                        Range.closed(retainedMeta.rowRangeStart(), retainedMeta.rowRangeEnd());
                IndexManifestEntry added =
                        Iterables.getFirst(
                                ranges.subRangeMap(range).asMapOfRanges().values(), null);
                if (added != null) {
                    GlobalIndexMeta addedMeta = added.indexFile().globalIndexMeta();
                    throw new IllegalStateException(
                            String.format(
                                    "Trying to add global index file %s of type %s for index field %s"
                                            + " with row range [%s, %s], but previous file %s still exists"
                                            + " with overlapping row range [%s, %s]. Remove the previous file first.",
                                    added.indexFile().fileName(),
                                    added.indexFile().indexType(),
                                    addedMeta.indexFieldId(),
                                    addedMeta.rowRangeStart(),
                                    addedMeta.rowRangeEnd(),
                                    retained.indexFile().fileName(),
                                    retainedMeta.rowRangeStart(),
                                    retainedMeta.rowRangeEnd()));
                }
            }
        }

        private static boolean fileLocal(GlobalIndexMeta meta) {
            return meta.sourceMeta() != null
                    && !DataEvolutionIndexSourceMeta.isDataEvolutionMeta(meta.sourceMeta());
        }
    }

    private static void checkDeletedIndexFile(
            IndexManifestEntry previous, IndexManifestEntry deleted) {
        // File identity alone does not detect metadata-only row-id reassignment.
        checkState(
                previous.partition().equals(deleted.partition())
                        && previous.bucket() == deleted.bucket()
                        && previous.indexFile().equals(deleted.indexFile()),
                "Index file %s metadata does not match the current entry.",
                deleted.indexFile().fileName());
    }

    private static BucketIdentifier identifier(IndexManifestEntry indexManifestEntry) {
        return new BucketIdentifier(
                indexManifestEntry.partition(),
                indexManifestEntry.bucket(),
                indexManifestEntry.indexFile().indexType());
    }

    /** The {@link BucketIdentifier} of a {@link IndexFileMeta}. */
    private static class BucketIdentifier {

        public final BinaryRow partition;
        public final int bucket;
        public final String indexType;

        private Integer hash;

        private BucketIdentifier(BinaryRow partition, int bucket, String indexType) {
            this.partition = partition;
            this.bucket = bucket;
            this.indexType = indexType;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            BucketIdentifier that = (BucketIdentifier) o;
            return bucket == that.bucket
                    && Objects.equals(partition, that.partition)
                    && Objects.equals(indexType, that.indexType);
        }

        @Override
        public int hashCode() {
            if (hash == null) {
                hash = Objects.hash(partition, bucket, indexType);
            }
            return hash;
        }

        @Override
        public String toString() {
            return "BucketIdentifier{"
                    + "partition="
                    + partition
                    + ", bucket="
                    + bucket
                    + ", indexType='"
                    + indexType
                    + '\''
                    + '}';
        }
    }
}
