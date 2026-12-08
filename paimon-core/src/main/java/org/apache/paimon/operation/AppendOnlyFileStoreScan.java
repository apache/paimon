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

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.fileindex.FileIndexPredicate;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStatsEvolution;
import org.apache.paimon.stats.SimpleStatsEvolutions;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/** {@link FileStoreScan} for {@link AppendOnlyFileStore}. */
public class AppendOnlyFileStoreScan extends AbstractFileStoreScan {

    private final BucketSelectConverter bucketSelectConverter;
    private final SimpleStatsEvolutions simpleStatsEvolutions;

    private final boolean fileIndexReadEnabled;
    private final boolean fileIndexReadIgnoreUnknownType;
    private final boolean deletionVectorsEnabled;
    private final boolean dataEvolutionEnabled;

    protected Predicate inputFilter;
    private boolean planningIncrementalDiff;
    private boolean dropStatsAfterDiff;

    // cache not evolved filter by schema id
    private final Map<Long, Predicate> notEvolvedFilterMapping = new ConcurrentHashMap<>();

    // cache evolved filter by schema id
    private final Map<Long, Predicate> evolvedFilterMapping = new ConcurrentHashMap<>();

    public AppendOnlyFileStoreScan(
            ManifestsReader manifestsReader,
            BucketSelectConverter bucketSelectConverter,
            SnapshotManager snapshotManager,
            SchemaManager schemaManager,
            TableSchema schema,
            ManifestFile.Factory manifestFileFactory,
            Integer scanManifestParallelism,
            boolean fileIndexReadEnabled,
            boolean fileIndexReadIgnoreUnknownType,
            boolean deletionVectorsEnabled,
            boolean dataEvolutionEnabled,
            String tableName) {
        super(
                manifestsReader,
                snapshotManager,
                schemaManager,
                schema,
                manifestFileFactory,
                scanManifestParallelism,
                tableName);
        this.bucketSelectConverter = bucketSelectConverter;
        this.simpleStatsEvolutions =
                new SimpleStatsEvolutions(sid -> scanTableSchema(sid).fields(), schema.id());
        this.fileIndexReadEnabled = fileIndexReadEnabled;
        this.fileIndexReadIgnoreUnknownType = fileIndexReadIgnoreUnknownType;
        this.deletionVectorsEnabled = deletionVectorsEnabled;
        this.dataEvolutionEnabled = dataEvolutionEnabled;
    }

    public AppendOnlyFileStoreScan withFilter(Predicate predicate) {
        this.inputFilter = predicate;
        return this;
    }

    @Override
    public FileStoreScan withCompleteFilter(Predicate predicate) {
        this.bucketSelectConverter.convert(predicate).ifPresent(this::withTotalAwareBucketFilter);
        return this;
    }

    @Override
    public FileStoreScan dropStats() {
        dropStatsAfterDiff = true;
        return super.dropStats();
    }

    @Override
    public FileStoreScan keepStats() {
        dropStatsAfterDiff = false;
        return super.keepStats();
    }

    /** Prune after-side candidates normally, but defer LIMIT until unchanged files are removed. */
    public Plan planForIncrementalDiff(boolean reportMetrics) {
        Long savedLimit = limit;
        try {
            limit = null;
            return plan(reportMetrics);
        } finally {
            limit = savedLimit;
        }
    }

    /** Match candidates against live before-side identities without retaining the full file set. */
    public List<ManifestEntry> removeExistingDiffFiles(
            List<ManifestEntry> candidates, Consumer<ManifestEntry> beforeEntryConsumer) {
        if (candidates.isEmpty()) {
            return candidates;
        }
        Set<FileEntry.Identifier> remaining =
                candidates.stream().map(ManifestEntry::identifier).collect(Collectors.toSet());
        boolean savedPlanning = planningIncrementalDiff;
        Long savedLimit = limit;
        Filter<ManifestEntry> savedEntryFilter = manifestEntryFilter;
        Filter<String> savedNameFilter = fileNameFilter;
        try {
            // Before-side stats and selectors must not hide a candidate whose stats changed.
            planningIncrementalDiff = true;
            limit = null;
            manifestEntryFilter = null;
            fileNameFilter = null;
            super.dropStats();
            Iterator<ManifestEntry> beforeEntries = readFileIterator();
            while (beforeEntries.hasNext()) {
                ManifestEntry entry = beforeEntries.next();
                beforeEntryConsumer.accept(entry);
                remaining.remove(entry.identifier());
            }
        } finally {
            planningIncrementalDiff = savedPlanning;
            limit = savedLimit;
            manifestEntryFilter = savedEntryFilter;
            fileNameFilter = savedNameFilter;
            if (dropStatsAfterDiff) {
                super.dropStats();
            } else {
                super.keepStats();
            }
        }
        return candidates.stream()
                .filter(entry -> remaining.contains(entry.identifier()))
                .collect(Collectors.toList());
    }

    @Override
    public Iterator<ManifestEntry> readManifestEntries(
            List<ManifestFileMeta> manifestFiles, boolean useSequential) {
        if (limit == null
                || limit <= 0
                || deletionVectorsEnabled
                || dataEvolutionEnabled
                || inputFilter != null) {
            return super.readManifestEntries(manifestFiles, useSequential);
        }

        // A LIMIT scan may stop before consuming all manifest entries. Submit reads in bounded
        // batches instead of scheduling every manifest before the first entry is consumed.
        // Keep the normal merge path so later DELETE entries still invalidate earlier ADDs.
        Iterator<ManifestEntry> result = super.readManifestEntries(manifestFiles, true);
        List<ManifestEntry> filtered = new ArrayList<>();
        long accumulatedRowCount = 0;
        while (result.hasNext()) {
            ManifestEntry next = result.next();
            filtered.add(next);
            accumulatedRowCount += next.file().rowCount();
            if (accumulatedRowCount >= limit) {
                break;
            }
        }
        return filtered.iterator();
    }

    /** Note: Keep this thread-safe. */
    @Override
    protected boolean filterByStats(ManifestEntry entry) {
        if (planningIncrementalDiff) {
            return true;
        }
        Predicate notEvolvedFilter =
                notEvolvedFilterMapping.computeIfAbsent(
                        entry.file().schemaId(),
                        id ->
                                // keepNewFieldFilter to handle add field
                                // for example, add field 'c', 'c > 3': old files can be filtered
                                simpleStatsEvolutions.filterUnsafeFilter(
                                        entry.file().schemaId(), inputFilter, true));
        if (notEvolvedFilter == null) {
            return true;
        }

        SimpleStatsEvolution evolution = simpleStatsEvolutions.getOrCreate(entry.file().schemaId());
        SimpleStatsEvolution.Result stats =
                evolution.evolution(
                        entry.file().valueStats(),
                        entry.file().rowCount(),
                        entry.file().valueStatsCols());

        // filter by min max
        boolean result =
                notEvolvedFilter.test(
                        entry.file().rowCount(),
                        stats.minValues(),
                        stats.maxValues(),
                        stats.nullCounts());

        if (!result) {
            return false;
        }

        if (!fileIndexReadEnabled) {
            return true;
        }

        return testFileIndex(entry.file().embeddedIndex(), entry);
    }

    private boolean testFileIndex(@Nullable byte[] embeddedIndexBytes, ManifestEntry entry) {
        if (embeddedIndexBytes == null) {
            return true;
        }

        RowType dataRowType = scanTableSchema(entry.file().schemaId()).logicalRowType();

        Predicate dataPredicate =
                evolvedFilterMapping.computeIfAbsent(
                        entry.file().schemaId(),
                        id ->
                                simpleStatsEvolutions.tryDevolveFilter(
                                        entry.file().schemaId(), inputFilter));

        try (FileIndexPredicate predicate =
                new FileIndexPredicate(embeddedIndexBytes, dataRowType)) {
            return predicate.evaluate(dataPredicate, fileIndexReadIgnoreUnknownType).remain();
        } catch (IOException e) {
            throw new RuntimeException("Exception happens while checking predicate.", e);
        }
    }
}
