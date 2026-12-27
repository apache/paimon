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

package org.apache.paimon.table.materialized;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.DataEvolutionNormalCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionRowIdReassigner;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for planning changed row ranges from Data Evolution snapshots. */
public class DataEvolutionChangePlannerTest extends TableTestBase {

    @Override
    @BeforeEach
    public void beforeEach() throws Catalog.DatabaseAlreadyExistException {
        database = "default";
        warehouse = new Path(TraceableFileIO.SCHEME + "://" + tempPath.toUri().getPath());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(warehouse));
        catalog.createDatabase(database, true);
        this.ioManager = new IOManagerImpl(tempPath.toString());
    }

    @Override
    @AfterEach
    public void after() throws IOException {
        String normalizedPath = tempPath.toUri().getPath();
        Predicate<Path> pathPredicate = path -> path.toString().contains(normalizedPath);
        assertThat(TraceableFileIO.openInputStreams(pathPredicate)).isEmpty();
        assertThat(TraceableFileIO.openOutputStreams(pathPredicate)).isEmpty();
    }

    @Test
    public void testPlansDependentColumnsAndAppends() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        Snapshot initial = append(source, GenericRow.of(10, 100), GenericRow.of(11, 110));

        Snapshot unrelated =
                update(source, 0, "annotation", GenericRow.of(101), GenericRow.of(111));
        assertThat(plan(source, initial, unrelated, "value")).hasValue(Collections.emptyList());

        Snapshot updated = update(source, 0, "value", GenericRow.of(20), GenericRow.of(21));
        assertThat(plan(source, unrelated, updated, "value"))
                .hasValue(Collections.singletonList(new Range(0, 1)));

        Snapshot appended = append(source, GenericRow.of(30, 300));
        assertThat(plan(source, updated, appended))
                .hasValue(Collections.singletonList(new Range(2, 2)));
        assertThat(plan(source, unrelated, appended, "value"))
                .hasValue(Collections.singletonList(new Range(0, 2)));
    }

    @Test
    public void testPlansOnlyChangedDeletionVectorPositions() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        Snapshot initial =
                append(
                        source,
                        GenericRow.of(10, 100),
                        GenericRow.of(11, 110),
                        GenericRow.of(12, 120));
        DataSplit split = onlySplit(source);

        Snapshot firstDelete = delete(source, split, 1);
        ManifestList manifests = source.store().manifestListFactory().create();
        assertThat(manifests.readDeltaManifests(firstDelete)).isEmpty();
        assertThat(plan(source, initial, firstDelete))
                .hasValue(Collections.singletonList(new Range(1, 1)));

        Snapshot secondDelete = delete(source, split, 2);
        assertThat(plan(source, firstDelete, secondDelete))
                .hasValue(Collections.singletonList(new Range(2, 2)));
        assertThat(plan(source, initial, secondDelete))
                .hasValue(Collections.singletonList(new Range(1, 2)));
    }

    @Test
    public void testDvAnchorLookupSkipsUnrelatedPartitionManifests() throws Exception {
        FileStoreTable source = createPartitionedSource();
        Snapshot affected = append(source, GenericRow.of(7, 10), GenericRow.of(7, 11));
        Snapshot before = append(source, GenericRow.of(9, 20), GenericRow.of(9, 21));
        ManifestList manifests = source.store().manifestListFactory().create();
        Set<String> affectedManifests =
                manifests.readDataManifests(affected).stream()
                        .map(ManifestFileMeta::fileName)
                        .collect(Collectors.toSet());
        Set<String> unrelatedManifests =
                manifests.readDataManifests(before).stream()
                        .map(ManifestFileMeta::fileName)
                        .filter(name -> !affectedManifests.contains(name))
                        .collect(Collectors.toSet());
        assertThat(unrelatedManifests).isNotEmpty();

        DataSplit split =
                source.newReadBuilder().newScan().plan().splits().stream()
                        .map(data -> (DataSplit) data)
                        .filter(data -> data.partition().getInt(0) == 7)
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        Snapshot after = delete(source, split, 1);
        Set<String> opened = ConcurrentHashMap.newKeySet();
        FileStoreTable observed =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                opened.add(path.getName());
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        assertThat(plan(observed, before, after))
                .hasValue(Collections.singletonList(new Range(1, 1)));
        assertThat(opened).containsAnyElementsOf(affectedManifests);
        assertThat(opened).doesNotContainAnyElementsOf(unrelatedManifests);
    }

    @Test
    public void testPlansPartitionOverwriteAndTruncate() throws Exception {
        FileStoreTable source = createPartitionedSource();
        append(source, GenericRow.of(7, 10), GenericRow.of(7, 11));
        Snapshot before = append(source, GenericRow.of(9, 20), GenericRow.of(9, 21));
        BatchWriteBuilder overwrite =
                source.newBatchWriteBuilder().withOverwrite(Collections.singletonMap("p", "7"));
        try (BatchTableWrite write = overwrite.newWrite();
                BatchTableCommit commit = overwrite.newCommit()) {
            write.write(GenericRow.of(7, 12));
            commit.commit(write.prepareCommit());
        }
        Snapshot overwritten = latest(source);
        assertThat(plan(source, before, overwritten, "value"))
                .hasValue(Arrays.asList(new Range(0, 1), new Range(4, 4)));

        try (TableCommitImpl commit = source.newCommit("truncate")) {
            commit.truncatePartitions(
                    Collections.singletonList(Collections.singletonMap("p", "9")));
        }
        assertThat(plan(source, overwritten, latest(source), "value"))
                .hasValue(Collections.singletonList(new Range(2, 3)));
    }

    @Test
    public void testPlansNoChangesForCompaction() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        append(source, GenericRow.of(10, 100));
        Snapshot before = update(source, 0, "value", GenericRow.of(20));
        DataSplit split = onlySplit(source);
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        split.partition(),
                        new ArrayList<>(split.dataFiles()),
                        Collections.emptyList(),
                        false);
        try (BatchTableCommit commit = source.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(task.doCompact(source, "compact")));
        }
        Snapshot compacted = latest(source);
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(plan(source, before, compacted, "value")).hasValue(Collections.emptyList());
    }

    @Test
    public void testRequiresFullRefreshWhenIntermediateSnapshotIsMissing() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        Snapshot initial = append(source, GenericRow.of(10, 100));
        Snapshot intermediate = append(source, GenericRow.of(11, 110));
        Snapshot end = append(source, GenericRow.of(12, 120));
        source.snapshotManager().deleteSnapshot(intermediate.id());

        assertThat(plan(source, initial, end, "value")).isEmpty();
    }

    @Test
    public void testRequiresFullRefreshWhenDeltaManifestIsMissing() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        Snapshot initial = append(source, GenericRow.of(10, 100));
        Snapshot end = append(source, GenericRow.of(11, 110));
        ManifestList manifests = source.store().manifestListFactory().create();
        ManifestFileMeta delta = manifests.readDeltaManifests(end).get(0);
        Path deltaPath = source.store().pathFactory().toManifestFilePath(delta.fileName());
        assertThat(source.fileIO().delete(deltaPath, false)).isTrue();

        assertThat(plan(source, initial, end, "value")).isEmpty();
    }

    @Test
    public void testRequiresFullRefreshAfterSchemaChange() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        Snapshot initial = append(source, GenericRow.of(10, 100));
        catalog.alterTable(identifier(), SchemaChange.addColumn("extra", DataTypes.INT()), false);
        FileStoreTable evolved = getTableDefault();
        Snapshot end = append(evolved, GenericRow.of(11, 110, 1));

        assertThat(plan(evolved, initial, end, "value")).isEmpty();
    }

    @Test
    public void testRequiresFullRefreshAfterRowIdReassignment() throws Exception {
        FileStoreTable source = createPartitionedSource();
        append(source, GenericRow.of(7, 10));
        append(source, GenericRow.of(9, 20));
        Snapshot before = append(source, GenericRow.of(7, 11));
        assertThat(new DataEvolutionRowIdReassigner(source).reassign().reassigned).isTrue();

        assertThat(plan(source, before, latest(source), "value")).isEmpty();
    }

    @Test
    public void testMultiSnapshotDeletionCachingReusesIndexManifestScans() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        InternalRow[] rows = new InternalRow[20];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(i, i * 10);
        }
        Snapshot start = append(source, rows);
        DataSplit split = onlySplit(source);

        Snapshot d1 = delete(source, split, 1, 2, 3, 4, 8);
        Snapshot afterAppend = append(source, GenericRow.of(20, 200));
        Snapshot d2 = delete(source, split, 10, 11, 12);
        Snapshot d3 = delete(source, split, 15);

        Map<String, AtomicInteger> opens = new ConcurrentHashMap<>();
        FileStoreTable observed =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                opens.computeIfAbsent(path.getName(), k -> new AtomicInteger())
                                        .incrementAndGet();
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        Optional<List<Range>> planned = plan(observed, start, d3, "value");
        assertThat(planned)
                .hasValue(
                        Arrays.asList(
                                new Range(1, 4),
                                new Range(8, 8),
                                new Range(10, 12),
                                new Range(15, 15),
                                new Range(20, 20)));
        assertThat(d1.indexManifest()).isEqualTo(afterAppend.indexManifest());
        assertThat(opens.get(d1.indexManifest()).get()).isEqualTo(1);
        assertThat(opens.get(d2.indexManifest()).get()).isEqualTo(1);
        assertThat(opens.get(d3.indexManifest()).get()).isEqualTo(1);
        List<String> dvFiles =
                opens.keySet().stream()
                        .filter(
                                name ->
                                        name.startsWith("index-")
                                                && !name.startsWith("index-manifest-"))
                        .collect(Collectors.toList());
        assertThat(dvFiles).hasSize(3);
        dvFiles.forEach(name -> assertThat(opens.get(name).get()).isEqualTo(1));
    }

    @Test
    public void testMultiPartitionInterleavedDeletesRetainCachedDeletionVectors() throws Exception {
        FileStoreTable source = createPartitionedSource();
        InternalRow[] p1Rows = new InternalRow[10];
        InternalRow[] p2Rows = new InternalRow[10];
        for (int i = 0; i < 10; i++) {
            p1Rows[i] = GenericRow.of(1, i);
            p2Rows[i] = GenericRow.of(2, 10 + i);
        }
        append(source, p1Rows);
        Snapshot start = append(source, p2Rows);

        List<Split> splits = source.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(2);
        DataSplit splitP1 =
                splits.stream()
                        .map(DataSplit.class::cast)
                        .filter(s -> s.partition().getInt(0) == 1)
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        DataSplit splitP2 =
                splits.stream()
                        .map(DataSplit.class::cast)
                        .filter(s -> s.partition().getInt(0) == 2)
                        .findFirst()
                        .orElseThrow(AssertionError::new);

        delete(source, splitP1, 1);
        delete(source, splitP2, 2);
        Snapshot end = delete(source, splitP1, 1, 4);

        Map<String, AtomicInteger> opens = new ConcurrentHashMap<>();
        FileStoreTable observed =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                opens.computeIfAbsent(path.getName(), k -> new AtomicInteger())
                                        .incrementAndGet();
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        assertThat(plan(observed, start, end, "value"))
                .hasValue(Arrays.asList(new Range(1, 1), new Range(4, 4), new Range(12, 12)));
        List<String> dvFiles =
                opens.keySet().stream()
                        .filter(
                                name ->
                                        name.startsWith("index-")
                                                && !name.startsWith("index-manifest-"))
                        .collect(Collectors.toList());
        assertThat(dvFiles).hasSize(3);
        dvFiles.forEach(name -> assertThat(opens.get(name).get()).isEqualTo(1));
    }

    @Test
    public void testEvictsAndRereadsDeletionVectorsWhenCacheBudgetExceeded() throws Exception {
        FileStoreTable source = createPartitionedSource();
        for (int p = 1; p <= 3; p++) {
            InternalRow[] rows = new InternalRow[10];
            for (int i = 0; i < 10; i++) {
                rows[i] = GenericRow.of(p, (p - 1) * 10 + i);
            }
            append(source, rows);
        }
        Snapshot start = latest(source);

        List<Split> splits = source.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(3);
        Map<Integer, DataSplit> splitsByPartition =
                splits.stream()
                        .map(DataSplit.class::cast)
                        .collect(Collectors.toMap(s -> s.partition().getInt(0), s -> s));

        Snapshot d1 = delete(source, splitsByPartition.get(1), 1);
        delete(source, splitsByPartition.get(2), 2);
        delete(source, splitsByPartition.get(3), 3);
        delete(source, splitsByPartition.get(1), 1, 4);
        Snapshot d5 = delete(source, splitsByPartition.get(2), 2, 5);

        List<IndexManifestEntry> d1IndexEntries =
                source.store().newIndexFileHandler().scan(d1, DELETION_VECTORS_INDEX);
        assertThat(d1IndexEntries).hasSize(1);
        String p1FirstDvFileName = d1IndexEntries.get(0).indexFile().fileName();
        DeletionVector singleElementDv = new BitmapDeletionVector();
        singleElementDv.delete(1L);
        long singleDvBudget =
                singleElementDv.estimatedMemoryBytes()
                        + DataEvolutionChangePlanner.DeletionFilesCache.CACHE_ENTRY_OVERHEAD_BYTES;

        Map<String, AtomicInteger> defaultOpens = new ConcurrentHashMap<>();
        FileStoreTable observedDefault =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                defaultOpens
                                        .computeIfAbsent(path.getName(), k -> new AtomicInteger())
                                        .incrementAndGet();
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        Map<String, AtomicInteger> boundedOpens = new ConcurrentHashMap<>();
        FileStoreTable observedBounded =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                boundedOpens
                                        .computeIfAbsent(path.getName(), k -> new AtomicInteger())
                                        .incrementAndGet();
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        Set<Integer> dependencies = Collections.singleton(source.rowType().getField("value").id());
        Optional<List<Range>> defaultPlanned =
                new DataEvolutionChangePlanner(observedDefault).plan(start, d5, dependencies);
        Optional<List<Range>> boundedPlanned =
                new DataEvolutionChangePlanner(observedBounded, singleDvBudget)
                        .plan(start, d5, dependencies);

        List<Range> expected =
                Arrays.asList(
                        new Range(1, 1),
                        new Range(4, 4),
                        new Range(12, 12),
                        new Range(15, 15),
                        new Range(23, 23));
        assertThat(defaultPlanned).hasValue(expected);
        assertThat(boundedPlanned).hasValue(expected);
        assertThat(defaultOpens.get(p1FirstDvFileName).get()).isEqualTo(1);
        assertThat(boundedOpens.get(p1FirstDvFileName).get()).isGreaterThan(1);
    }

    @Test
    public void testDoesNotCacheDeletionVectorsOnFinalStep() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        InternalRow[] rows = new InternalRow[10];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(i, i * 10);
        }
        Snapshot start = append(source, rows);
        DataSplit split = onlySplit(source);
        Snapshot d1 = delete(source, split, 1, 5);
        Snapshot d2 = delete(source, split, 1, 5, 7);

        Set<Integer> dependencies = Collections.singleton(source.rowType().getField("value").id());

        DataEvolutionChangePlanner singleStepPlanner = new DataEvolutionChangePlanner(source);
        DataEvolutionChangePlanner.DeletionFilesCache singleStepCache =
                singleStepPlanner.new DeletionFilesCache();
        assertThat(singleStepPlanner.plan(start, d1, dependencies, singleStepCache))
                .hasValue(Arrays.asList(new Range(1, 1), new Range(5, 5)));
        assertThat(singleStepCache.cachedVectorCount()).isZero();
        assertThat(singleStepCache.cachedVectorBytes()).isZero();

        DataEvolutionChangePlanner multiStepPlanner = new DataEvolutionChangePlanner(source);
        DataEvolutionChangePlanner.DeletionFilesCache multiStepCache =
                multiStepPlanner.new DeletionFilesCache();
        assertThat(multiStepPlanner.plan(start, d2, dependencies, multiStepCache))
                .hasValue(Arrays.asList(new Range(1, 1), new Range(5, 5), new Range(7, 7)));
        assertThat(multiStepCache.cachedVectorCount()).isZero();
        assertThat(multiStepCache.cachedVectorBytes()).isZero();
    }

    @Test
    public void testSparseDeletionVectorsEvictBasedOnDecodedSize() throws Exception {
        FileStoreTable source = createPartitionedSource();
        long rowCountPerPartition = 1_400_000L;
        for (int p = 1; p <= 3; p++) {
            DataFileMeta file =
                    DataFileMeta.forAppend(
                            "sparse-data-" + p + ".parquet",
                            1024L,
                            rowCountPerPartition,
                            SimpleStats.EMPTY_STATS,
                            0L,
                            rowCountPerPartition - 1,
                            0L,
                            Collections.emptyList(),
                            null,
                            FileSource.APPEND,
                            null,
                            null,
                            null,
                            null);
            BinaryRow partition = new BinaryRow(1);
            org.apache.paimon.data.BinaryRowWriter writer =
                    new org.apache.paimon.data.BinaryRowWriter(partition);
            writer.writeInt(0, p);
            writer.complete();
            try (BatchTableCommit commit = source.newBatchWriteBuilder().newCommit()) {
                commit.commit(
                        Collections.singletonList(
                                new CommitMessageImpl(
                                        partition,
                                        0,
                                        null,
                                        new DataIncrement(
                                                Collections.singletonList(file),
                                                Collections.emptyList(),
                                                Collections.emptyList()),
                                        CompactIncrement.emptyIncrement())));
            }
        }
        Snapshot start = latest(source);

        List<Split> splits = source.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(3);
        Map<Integer, DataSplit> splitsByPartition =
                splits.stream()
                        .map(DataSplit.class::cast)
                        .collect(Collectors.toMap(s -> s.partition().getInt(0), s -> s));

        long[] sparsePositions = new long[20];
        BitmapDeletionVector sampleSparse = new BitmapDeletionVector();
        for (int i = 0; i < sparsePositions.length; i++) {
            long pos = 1L + 65_536L * i;
            sparsePositions[i] = pos;
            sampleSparse.delete(pos);
        }

        Snapshot d1 = delete(source, splitsByPartition.get(1), sparsePositions);
        delete(source, splitsByPartition.get(2), sparsePositions);
        delete(source, splitsByPartition.get(3), sparsePositions);
        delete(source, splitsByPartition.get(1), 2L);
        Snapshot d5 = delete(source, splitsByPartition.get(2), 2L);

        List<IndexManifestEntry> d1IndexEntries =
                source.store().newIndexFileHandler().scan(d1, DELETION_VECTORS_INDEX);
        assertThat(d1IndexEntries).hasSize(1);
        String p1FirstDvFileName = d1IndexEntries.get(0).indexFile().fileName();
        long serializedSparseLength =
                d1IndexEntries.get(0).indexFile().dvRanges().values().iterator().next().length();
        long oneDecodedBudget =
                sampleSparse.estimatedMemoryBytes()
                        + DataEvolutionChangePlanner.DeletionFilesCache.CACHE_ENTRY_OVERHEAD_BYTES;
        // Decoded budget far exceeds 3 serialized bitmaps combined, yet only holds 1 decoded sparse
        // bitmap so the 2nd sparse bitmap forces LRU eviction instead of retaining all 3.
        assertThat(oneDecodedBudget).isGreaterThan(serializedSparseLength * 3L);

        Map<String, AtomicInteger> boundedOpens = new ConcurrentHashMap<>();
        FileStoreTable observedBounded =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                boundedOpens
                                        .computeIfAbsent(path.getName(), k -> new AtomicInteger())
                                        .incrementAndGet();
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        Set<Integer> dependencies = Collections.singleton(source.rowType().getField("value").id());
        DataEvolutionChangePlanner unboundedPlanner = new DataEvolutionChangePlanner(source);
        DataEvolutionChangePlanner boundedPlanner =
                new DataEvolutionChangePlanner(observedBounded, oneDecodedBudget);
        DataEvolutionChangePlanner.DeletionFilesCache boundedCache =
                boundedPlanner.new DeletionFilesCache();

        Optional<List<Range>> expected = unboundedPlanner.plan(start, d5, dependencies);
        Optional<List<Range>> actual = boundedPlanner.plan(start, d5, dependencies, boundedCache);
        assertThat(actual).isEqualTo(expected);
        assertThat(boundedOpens.get(p1FirstDvFileName).get()).isGreaterThan(1);
        assertThat(boundedCache.peakCachedVectorBytes()).isLessThanOrEqualTo(oneDecodedBudget);
        assertThat(boundedCache.cachedVectorCount()).isZero();
    }

    @Test
    public void testSharedBudgetBoundsPeakAcrossGenerations() throws Exception {
        FileStoreTable source = createPartitionedSource();
        for (int p = 1; p <= 3; p++) {
            InternalRow[] rows = new InternalRow[10];
            for (int i = 0; i < 10; i++) {
                rows[i] = GenericRow.of(p, (p - 1) * 10 + i);
            }
            append(source, rows);
        }
        Snapshot start = latest(source);

        List<Split> splits = source.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(3);
        Map<Integer, DataSplit> splitsByPartition =
                splits.stream()
                        .map(DataSplit.class::cast)
                        .collect(Collectors.toMap(s -> s.partition().getInt(0), s -> s));

        Map<DataSplit, long[]> gen1 = new java.util.LinkedHashMap<>();
        gen1.put(splitsByPartition.get(1), new long[] {1L});
        gen1.put(splitsByPartition.get(2), new long[] {2L});
        gen1.put(splitsByPartition.get(3), new long[] {3L});
        deleteAll(source, gen1);

        Map<DataSplit, long[]> gen2 = new java.util.LinkedHashMap<>();
        gen2.put(splitsByPartition.get(1), new long[] {1L, 4L});
        gen2.put(splitsByPartition.get(2), new long[] {2L, 5L});
        gen2.put(splitsByPartition.get(3), new long[] {3L, 6L});
        deleteAll(source, gen2);

        Snapshot end = delete(source, splitsByPartition.get(1), 1L, 4L, 7L);

        BitmapDeletionVector sampleDv = new BitmapDeletionVector();
        sampleDv.delete(1L);
        sampleDv.delete(4L);
        long oneGenBudget =
                3L
                        * (sampleDv.estimatedMemoryBytes()
                                + DataEvolutionChangePlanner.DeletionFilesCache
                                        .CACHE_ENTRY_OVERHEAD_BYTES);

        Map<String, AtomicInteger> opens = new ConcurrentHashMap<>();
        FileStoreTable observed =
                FileStoreTableFactory.create(
                        new TraceableFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                opens.computeIfAbsent(path.getName(), k -> new AtomicInteger())
                                        .incrementAndGet();
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        Set<Integer> dependencies = Collections.singleton(source.rowType().getField("value").id());
        DataEvolutionChangePlanner planner = new DataEvolutionChangePlanner(observed, oneGenBudget);
        DataEvolutionChangePlanner.DeletionFilesCache cache = planner.new DeletionFilesCache();

        assertThat(planner.plan(start, end, dependencies, cache))
                .hasValue(
                        Arrays.asList(
                                new Range(1, 1),
                                new Range(4, 4),
                                new Range(7, 7),
                                new Range(12, 12),
                                new Range(15, 15),
                                new Range(23, 23),
                                new Range(26, 26)));
        assertThat(cache.peakCachedVectorBytes()).isPositive().isLessThanOrEqualTo(oneGenBudget);
        assertThat(cache.cachedVectorCount()).isZero();
        List<String> dvFiles =
                opens.keySet().stream()
                        .filter(
                                name ->
                                        name.startsWith("index-")
                                                && !name.startsWith("index-manifest-"))
                        .collect(Collectors.toList());
        assertThat(dvFiles).hasSize(7);
        dvFiles.forEach(name -> assertThat(opens.get(name).get()).isEqualTo(1));
    }

    @Test
    public void testCoalescesContiguousAndDisjointDeletionPositions() throws Exception {
        FileStoreTable source = createUnpartitionedSource();
        InternalRow[] rows = new InternalRow[1500];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(i, i);
        }
        Snapshot start = append(source, rows);
        DataSplit split = onlySplit(source);

        long[] firstBatch = new long[801];
        int idx = 0;
        for (long p = 50; p < 550; p++) {
            firstBatch[idx++] = p;
        }
        firstBatch[idx++] = 700L;
        for (long p = 900; p < 1200; p++) {
            firstBatch[idx++] = p;
        }
        Snapshot d1 = delete(source, split, firstBatch);
        assertThat(plan(source, start, d1, "value"))
                .hasValue(
                        Arrays.asList(
                                new Range(50, 549), new Range(700, 700), new Range(900, 1199)));

        long[] secondBatch = new long[50];
        for (int i = 0; i < 50; i++) {
            secondBatch[i] = 550L + i;
        }
        Snapshot d2 = delete(source, split, secondBatch);
        assertThat(plan(source, d1, d2, "value"))
                .hasValue(Collections.singletonList(new Range(550, 599)));
        assertThat(plan(source, start, d2, "value"))
                .hasValue(
                        Arrays.asList(
                                new Range(50, 599), new Range(700, 700), new Range(900, 1199)));
    }

    private FileStoreTable createUnpartitionedSource() throws Exception {
        return createSource(
                Schema.newBuilder()
                        .column("value", DataTypes.INT())
                        .column("annotation", DataTypes.INT()));
    }

    private FileStoreTable createPartitionedSource() throws Exception {
        return createSource(
                Schema.newBuilder()
                        .column("p", DataTypes.INT())
                        .column("value", DataTypes.INT())
                        .partitionKeys("p")
                        .option(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "1000"));
    }

    private FileStoreTable createSource(Schema.Builder schema) throws Exception {
        catalog.createTable(
                identifier(),
                schema.option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .build(),
                false);
        return getTableDefault();
    }

    private Snapshot append(FileStoreTable source, InternalRow... rows) throws Exception {
        write(source, rows);
        return latest(source);
    }

    private static Snapshot update(
            FileStoreTable source, long firstRowId, String column, InternalRow... rows)
            throws Exception {
        BatchWriteBuilder builder = source.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite().withWriteType(source.rowType().project(column));
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = write.prepareCommit();
            assertThat(messages).hasSize(1);
            List<DataFileMeta> files =
                    ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles();
            assertThat(files).hasSize(1);
            files.set(0, files.get(0).assignFirstRowId(firstRowId));
            commit.commit(messages);
        }
        return latest(source);
    }

    private static Snapshot delete(FileStoreTable source, DataSplit split, long... positions)
            throws Exception {
        Snapshot before = latest(source);
        assertThat(split.dataFiles()).hasSize(1);
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        source.store().newIndexFileHandler(), before, split.partition());
        BitmapDeletionVector deletion = new BitmapDeletionVector();
        for (long position : positions) {
            deletion.delete(position);
        }
        maintainer.notifyNewDeletionVector(split.dataFiles().get(0).fileName(), deletion);
        List<IndexFileMeta> added = new ArrayList<>();
        List<IndexFileMeta> removed = new ArrayList<>();
        for (IndexManifestEntry index : maintainer.persist()) {
            (index.kind() == FileKind.ADD ? added : removed).add(index.indexFile());
        }
        try (BatchTableCommit commit = source.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                            split.partition(),
                                            split.bucket(),
                                            null,
                                            new DataIncrement(
                                                    Collections.emptyList(),
                                                    Collections.emptyList(),
                                                    Collections.emptyList(),
                                                    added,
                                                    removed),
                                            CompactIncrement.emptyIncrement())
                                    .withCheckFromSnapshot(before.id())));
        }
        return latest(source);
    }

    private static Snapshot deleteAll(
            FileStoreTable source, Map<DataSplit, long[]> positionsBySplit) throws Exception {
        Snapshot before = latest(source);
        List<CommitMessage> messages = new ArrayList<>();
        for (Map.Entry<DataSplit, long[]> entry : positionsBySplit.entrySet()) {
            DataSplit split = entry.getKey();
            assertThat(split.dataFiles()).hasSize(1);
            BaseAppendDeleteFileMaintainer maintainer =
                    BaseAppendDeleteFileMaintainer.forUnawareAppend(
                            source.store().newIndexFileHandler(), before, split.partition());
            BitmapDeletionVector deletion = new BitmapDeletionVector();
            for (long position : entry.getValue()) {
                deletion.delete(position);
            }
            maintainer.notifyNewDeletionVector(split.dataFiles().get(0).fileName(), deletion);
            List<IndexFileMeta> added = new ArrayList<>();
            List<IndexFileMeta> removed = new ArrayList<>();
            for (IndexManifestEntry index : maintainer.persist()) {
                (index.kind() == FileKind.ADD ? added : removed).add(index.indexFile());
            }
            messages.add(
                    new CommitMessageImpl(
                                    split.partition(),
                                    split.bucket(),
                                    null,
                                    new DataIncrement(
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            added,
                                            removed),
                                    CompactIncrement.emptyIncrement())
                            .withCheckFromSnapshot(before.id()));
        }
        try (BatchTableCommit commit = source.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
        return latest(source);
    }

    private static Optional<List<Range>> plan(
            FileStoreTable source, Snapshot before, Snapshot end, String... columnNames)
            throws IOException {
        Set<Integer> dependencies =
                Arrays.stream(columnNames)
                        .map(name -> source.rowType().getField(name).id())
                        .collect(Collectors.toSet());
        return new DataEvolutionChangePlanner(source).plan(before, end, dependencies);
    }

    private static DataSplit onlySplit(FileStoreTable source) {
        List<Split> splits = source.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(1);
        return (DataSplit) splits.get(0);
    }

    private static Snapshot latest(FileStoreTable source) {
        return source.snapshotManager().latestSnapshot();
    }
}
