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

package org.apache.paimon.index;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.pkfulltext.PkFullTextIndexFile;
import org.apache.paimon.index.pksorted.PkSortedIndexFile;
import org.apache.paimon.index.pkvector.PkVectorAnnSegmentFile;
import org.apache.paimon.manifest.BinaryIndexManifestEntry;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.IndexManifestEntrySerializer;
import org.apache.paimon.manifest.IndexManifestFile;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.IndexFilePathFactories;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static org.apache.paimon.index.HashIndexFile.HASH_INDEX;
import static org.apache.paimon.utils.SerializationUtils.deserializeBinaryRow;

/** Handle index files. */
public class IndexFileHandler {

    private final FileIO fileIO;
    private final SnapshotManager snapshotManager;
    private final IndexManifestFile indexManifestFile;
    private final IndexFilePathFactories pathFactories;
    private final MemorySize dvTargetFileSize;
    private final boolean dvBitmap64;

    public IndexFileHandler(
            FileIO fileIO,
            SnapshotManager snapshotManager,
            IndexManifestFile indexManifestFile,
            IndexFilePathFactories pathFactories,
            MemorySize dvTargetFileSize,
            boolean dvBitmap64) {
        this.fileIO = fileIO;
        this.snapshotManager = snapshotManager;
        this.pathFactories = pathFactories;
        this.indexManifestFile = indexManifestFile;
        this.dvTargetFileSize = dvTargetFileSize;
        this.dvBitmap64 = dvBitmap64;
    }

    public HashIndexFile hashIndex(BinaryRow partition, int bucket) {
        return new HashIndexFile(fileIO, pathFactories.get(partition, bucket));
    }

    public DeletionVectorsIndexFile dvIndex(BinaryRow partition, int bucket) {
        return new DeletionVectorsIndexFile(
                fileIO, pathFactories.get(partition, bucket), dvTargetFileSize, dvBitmap64);
    }

    /** One index per target partition, shared by all source buckets. */
    public ChainDeletionVectorsIndexFile chainDvIndex(BinaryRow partition) {
        return new ChainDeletionVectorsIndexFile(fileIO, pathFactories.get(partition, -1));
    }

    public PkVectorAnnSegmentFile pkVectorAnnSegment(BinaryRow partition, int bucket) {
        return new PkVectorAnnSegmentFile(fileIO, pathFactories.get(partition, bucket));
    }

    public PkFullTextIndexFile pkFullTextIndex(BinaryRow partition, int bucket) {
        return new PkFullTextIndexFile(fileIO, pathFactories.get(partition, bucket));
    }

    public PkSortedIndexFile pkSortedIndex(BinaryRow partition, int bucket) {
        return new PkSortedIndexFile(fileIO, pathFactories.get(partition, bucket));
    }

    public Optional<IndexFileMeta> scanHashIndex(
            Snapshot snapshot, BinaryRow partition, int bucket) {
        List<IndexFileMeta> result = scan(snapshot, HASH_INDEX, partition, bucket);
        if (result.size() > 1) {
            throw new IllegalArgumentException(
                    "Find multiple hash index files for one bucket: " + result);
        }
        return result.isEmpty() ? Optional.empty() : Optional.of(result.get(0));
    }

    public List<IndexManifestEntry> scan(String indexType) {
        return scan(snapshotManager.latestSnapshot(), indexType);
    }

    public CloseableIterator<BinaryIndexManifestEntry> scan(
            BinaryIndexManifestEntry.Projection projection) {
        return scan(snapshotManager.latestSnapshot(), projection);
    }

    public CloseableIterator<BinaryIndexManifestEntry> scan(
            @Nullable Snapshot snapshot, BinaryIndexManifestEntry.Projection projection) {
        if (snapshot == null || snapshot.indexManifest() == null) {
            return CloseableIterator.empty();
        }
        return indexManifestFile.scan(snapshot.indexManifest(), projection);
    }

    public List<IndexManifestEntry> scan(@Nullable Snapshot snapshot, String indexType) {
        if (snapshot == null) {
            return Collections.emptyList();
        }
        String indexManifest = snapshot.indexManifest();
        if (indexManifest == null) {
            return Collections.emptyList();
        }

        return indexManifestFile.read(
                indexManifest, null, indexTypeFilter(indexType), Filter.alwaysTrue());
    }

    public List<IndexManifestEntry> scan(
            @Nullable Snapshot snapshot, Filter<IndexManifestEntry> readTFilter) {
        if (snapshot == null) {
            return Collections.emptyList();
        }
        String indexManifest = snapshot.indexManifest();
        if (indexManifest == null) {
            return Collections.emptyList();
        }

        return indexManifestFile.read(indexManifest, null, Filter.alwaysTrue(), readTFilter);
    }

    public List<IndexFileMeta> scan(
            Snapshot snapshot, String indexType, BinaryRow partition, int bucket) {
        List<IndexFileMeta> result = new ArrayList<>();
        for (IndexManifestEntry file :
                scanBucketEntries(
                        snapshot, indexType, Collections.singleton(Pair.of(partition, bucket)))) {
            result.add(file.indexFile());
        }
        return result;
    }

    public List<IndexFileMeta> scanSourceIndexes(
            Snapshot snapshot, BinaryRow partition, int bucket) {
        List<IndexFileMeta> result = new ArrayList<>();
        for (IndexManifestEntry entry :
                scanBucketEntries(
                        snapshot,
                        Collections.singleton(Pair.of(partition, bucket)),
                        candidate ->
                                candidate.indexFile().globalIndexMeta() != null
                                        && candidate.indexFile().globalIndexMeta().sourceMeta()
                                                != null)) {
            result.add(entry.indexFile());
        }
        return result;
    }

    public Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> scan(
            long snapshot, String indexType, Set<BinaryRow> partitions) {
        return scan(snapshotManager.snapshot(snapshot), indexType, partitions);
    }

    public Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> scan(
            Snapshot snapshot, String indexType, Set<BinaryRow> partitions) {
        Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> result = new HashMap<>();
        for (IndexManifestEntry file : scanEntries(snapshot, indexType, partitions)) {
            result.computeIfAbsent(Pair.of(file.partition(), file.bucket()), k -> new ArrayList<>())
                    .add(file.indexFile());
        }
        return result;
    }

    public Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> scanBuckets(
            Snapshot snapshot, String indexType, Set<Pair<BinaryRow, Integer>> buckets) {
        return scanBuckets(snapshot, indexType, buckets, false);
    }

    /** Optionally prefetch whole partitions when the manifest bypasses the cache. */
    public Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> scanBuckets(
            Snapshot snapshot,
            String indexType,
            Set<Pair<BinaryRow, Integer>> buckets,
            boolean prefetchPartitions) {
        if (buckets.isEmpty()) {
            return Collections.emptyMap();
        }

        Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> result = new HashMap<>();
        for (IndexManifestEntry file :
                scanBucketEntries(
                        snapshot,
                        buckets,
                        indexTypeFilter(indexType),
                        Filter.alwaysTrue(),
                        prefetchPartitions)) {
            result.computeIfAbsent(Pair.of(file.partition(), file.bucket()), k -> new ArrayList<>())
                    .add(file.indexFile());
        }
        return result;
    }

    public List<IndexManifestEntry> scanEntries() {
        Snapshot snapshot = snapshotManager.latestSnapshot();
        if (snapshot == null || snapshot.indexManifest() == null) {
            return Collections.emptyList();
        }

        return indexManifestFile.read(snapshot.indexManifest());
    }

    public List<IndexManifestEntry> scanEntries(String indexType, BinaryRow partition) {
        Snapshot snapshot = snapshotManager.latestSnapshot();
        if (snapshot == null) {
            return Collections.emptyList();
        }

        return scanEntries(snapshot, indexType, partition);
    }

    public List<IndexManifestEntry> scanEntries(
            Snapshot snapshot, String indexType, BinaryRow partition) {
        return scanEntries(snapshot, indexType, Collections.singleton(partition));
    }

    public List<IndexManifestEntry> scanEntries(
            Snapshot snapshot, String indexType, Set<BinaryRow> partitions) {
        List<IndexManifestEntry> manifestEntries = scan(snapshot, indexType);
        List<IndexManifestEntry> result = new ArrayList<>();
        for (IndexManifestEntry file : manifestEntries) {
            if (partitions.contains(file.partition())) {
                result.add(file);
            }
        }
        return result;
    }

    public List<IndexManifestEntry> scanBucketEntries(
            Snapshot snapshot, String indexType, Set<Pair<BinaryRow, Integer>> buckets) {
        return scanBucketEntries(
                snapshot, buckets, indexTypeFilter(indexType), Filter.alwaysTrue(), false);
    }

    public List<IndexManifestEntry> scanBucketEntries(
            Snapshot snapshot,
            Set<Pair<BinaryRow, Integer>> buckets,
            Filter<IndexManifestEntry> entryFilter) {
        return scanBucketEntries(snapshot, buckets, Filter.alwaysTrue(), entryFilter, false);
    }

    private List<IndexManifestEntry> scanBucketEntries(
            @Nullable Snapshot snapshot,
            Set<Pair<BinaryRow, Integer>> buckets,
            Filter<InternalRow> rowFilter,
            Filter<IndexManifestEntry> entryFilter,
            boolean prefetchPartitions) {
        if (snapshot == null || snapshot.indexManifest() == null || buckets.isEmpty()) {
            return Collections.emptyList();
        }
        return indexManifestFile.readBuckets(
                snapshot.indexManifest(), buckets, rowFilter, entryFilter, prefetchPartitions);
    }

    private static Filter<InternalRow> indexTypeFilter(String indexType) {
        Function<InternalRow, String> indexTypeGetter =
                IndexManifestEntrySerializer.indexTypeGetter();
        return row -> indexType.equals(indexTypeGetter.apply(row));
    }

    public Path indexManifestFilePath(String indexManifest) {
        return indexManifestFile.indexManifestFilePath(indexManifest);
    }

    public Path filePath(IndexManifestEntry entry) {
        return pathFactories.get(entry.partition(), entry.bucket()).toPath(entry.indexFile());
    }

    public Path filePath(BinaryIndexManifestEntry entry) {
        return pathFactories
                .get(deserializeBinaryRow(entry.partitionBytes()), entry.bucket())
                .toPath(entry.fileName(), entry.externalPath());
    }

    public boolean existsManifest(String indexManifest) {
        return indexManifestFile.exists(indexManifest);
    }

    public List<IndexManifestEntry> readManifest(String indexManifest) {
        return indexManifestFile.read(indexManifest);
    }

    public List<IndexManifestEntry> readManifestWithIOException(String indexManifest)
            throws IOException {
        return indexManifestFile.readWithIOException(indexManifest);
    }

    public boolean existsIndexFile(IndexManifestEntry entry) {
        try {
            return fileIO.exists(filePath(entry));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public void deleteIndexFile(IndexManifestEntry entry) {
        fileIO.deleteQuietly(filePath(entry));
    }

    public void deleteManifest(String indexManifest) {
        indexManifestFile.delete(indexManifest);
    }

    public Map<String, DeletionVector> readAllDeletionVectors(
            BinaryRow partition, int bucket, List<IndexFileMeta> fileMetas) {
        return dvIndex(partition, bucket).readAllDeletionVectors(fileMetas);
    }

    public Map<String, DeletionVector> readAllDeletionVectors(IndexManifestEntry entry) {
        return dvIndex(entry.partition(), entry.bucket()).readAllDeletionVectors(entry.indexFile());
    }
}
