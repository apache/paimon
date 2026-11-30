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
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogLockContext;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.VariantCastArgs;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.operation.RemoveUnexistingManifests;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitCallback;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.RowPartitionKeyExtractor;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ByteArrayKey;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.paimon.Snapshot.MATERIALIZED_TABLE_REFRESH_CHECKPOINT;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.SOURCE_ROW_ID;
import static org.apache.paimon.table.sink.BatchWriteBuilder.COMMIT_IDENTIFIER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** End-to-end tests for a Data Evolution projection materialized in ROW files. */
public class DataEvolutionMaterializedTableRefreshTest {

    private static final List<String> INPUT_COLUMNS = Arrays.asList("id", "payload", "enabled");

    @TempDir private Path warehouse;

    private Catalog catalog;
    private FileStoreTable source;
    private FileStoreTable target;

    @BeforeEach
    void setUp() throws Exception {
        catalog = openCatalog();
        catalog.createDatabase("db", false);
        source =
                createTable(
                        "events",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column("payload", DataTypes.VARIANT())
                                .column("enabled", DataTypes.BOOLEAN())
                                .column("annotation", DataTypes.INT()));
        target =
                createTable(
                        "poses",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column(SOURCE_ROW_ID, DataTypes.BIGINT().notNull())
                                .column("pose_200", DataTypes.ARRAY(DataTypes.FLOAT()))
                                .option(CoreOptions.FILE_FORMAT.key(), "row")
                                .option(
                                        CoreOptions.COMMIT_CALLBACKS.key(),
                                        LostCommitResponse.class.getName()));
    }

    @AfterEach
    void tearDown() throws Exception {
        LostCommitResponse.FAIL_NEXT.set(false);
        catalog.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPrunesTargetFilesWhenDeletingProjectedCopies(boolean withStats) throws Exception {
        FileStoreTable output =
                createTable(
                        "projected_rows",
                        dataEvolutionSchema()
                                .column("value", DataTypes.INT())
                                .column("label", DataTypes.INT())
                                .option(
                                        CoreOptions.METADATA_STATS_MODE.key(),
                                        withStats
                                                ? CoreOptions.METADATA_STATS_MODE.defaultValue()
                                                : "none")
                                .option(CoreOptions.FILE_FORMAT.key(), "row"));
        Set<String> opened = ConcurrentHashMap.newKeySet();
        FileStoreTable observed =
                FileStoreTableFactory.create(
                        new LocalFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(
                                    org.apache.paimon.fs.Path path) throws IOException {
                                opened.add(path.getName());
                                return super.newInputStream(path);
                            }
                        },
                        output.location());
        DataEvolutionMaterializedQueryRefresh query =
                new DataEvolutionMaterializedQueryRefresh(
                        observed,
                        Collections.singletonList(
                                new DataEvolutionMaterializedQueryRefresh.Source(
                                        source, Collections.singletonList("id"))));

        GenericRow unrelated = GenericRow.of(999, 7);
        GenericRow duplicate = GenericRow.of(null, 7);
        GenericRow removed = GenericRow.of(20, 8);
        GenericRow crossMatch = GenericRow.of(20, 7);
        AtomicReference<String> unrelatedFile = new AtomicReference<>();
        AtomicReference<String> matchingFile = new AtomicReference<>();
        append(source, event(10, 100, true));
        query.refresh(
                true,
                (inputs, full, sink) -> {
                    assertThat(full).isTrue();
                    unrelatedFile.set(stageProjectedRows(sink, unrelated));
                    matchingFile.set(
                            stageProjectedRows(sink, duplicate, duplicate, removed, crossMatch));
                });

        InternalRowSerializer serializer = new InternalRowSerializer(output.rowType());
        Map<ByteArrayKey, Long> copies = new HashMap<>();
        copies.put(new ByteArrayKey(serializer.toBinaryRow(duplicate).copy().toBytes()), 1L);
        copies.put(new ByteArrayKey(serializer.toBinaryRow(removed).copy().toBytes()), 1L);
        Snapshot head = append(source, event(11, 110, true));
        opened.clear();
        query.refresh(
                true,
                (inputs, full, sink) -> {
                    assertThat(full).isFalse();
                    sink.deleteCopies(copies);
                });

        assertThat(opened).contains(matchingFile.get());
        if (withStats) {
            assertThat(opened).doesNotContain(unrelatedFile.get());
        } else {
            assertThat(opened).contains(unrelatedFile.get());
        }
        assertThat(latest(observed).refreshState().sourceSnapshots().values())
                .containsExactly(head.id());
        ReadBuilder read = observed.newReadBuilder();
        List<GenericRow> visible = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(read.newRead().createReader(read.newScan().plan()))) {
            rows.forEachRemaining(
                    row ->
                            visible.add(
                                    GenericRow.of(
                                            row.isNullAt(0) ? null : row.getInt(0),
                                            row.getInt(1))));
        }
        assertThat(visible).containsExactlyInAnyOrder(unrelated, duplicate, crossMatch);
    }

    @Test
    void testDistributedTargetScanPrunesExactPartitionTuples() throws Exception {
        FileStoreTable output =
                createTable(
                        "partitioned_projected_rows",
                        dataEvolutionSchema()
                                .column("value", DataTypes.INT())
                                .column("p", DataTypes.INT())
                                .column("q", DataTypes.INT())
                                .partitionKeys("q", "p")
                                .option(CoreOptions.FILE_FORMAT.key(), "row"));
        DataEvolutionMaterializedQueryRefresh query =
                new DataEvolutionMaterializedQueryRefresh(
                        output,
                        Collections.singletonList(
                                new DataEvolutionMaterializedQueryRefresh.Source(
                                        source, Collections.singletonList("id"))));
        GenericRow first = GenericRow.of(10, null, 7);
        GenericRow second = GenericRow.of(20, 1, 8);
        GenericRow firstCross = GenericRow.of(30, null, 8);
        GenericRow secondCross = GenericRow.of(40, 1, 7);
        append(source, event(10, 100, true));
        query.refresh(
                true,
                (inputs, full, sink) ->
                        stageProjectedRows(sink, first, second, firstCross, secondCross));

        RowPartitionKeyExtractor extractor = new RowPartitionKeyExtractor(output.schema());
        List<BinaryRow> requested =
                Arrays.asList(
                        extractor.partition(first).copy(), extractor.partition(second).copy());
        append(source, event(11, 110, true));
        query.refresh(
                true,
                (inputs, full, sink) -> {
                    assertThat(full).isFalse();
                    DataEvolutionMaterializedQueryRefresh.TargetDeletionScan scan =
                            sink.deletionScan(requested);
                    List<Split> splits = scan.splits();
                    assertThat(splits)
                            .extracting(split -> ((DataSplit) split).partition())
                            .containsExactlyInAnyOrderElementsOf(requested);
                    List<ByteArrayKey> values = new ArrayList<>();
                    try (CloseableIterator<ByteArrayKey> rows =
                            scan.read(
                                    splits,
                                    (value, rowId, partition, anchor, position) ->
                                            new ByteArrayKey(value))) {
                        rows.forEachRemaining(values::add);
                    }
                    InternalRowSerializer serializer = new InternalRowSerializer(output.rowType());
                    assertThat(values)
                            .containsExactlyInAnyOrder(
                                    new ByteArrayKey(
                                            serializer.toBinaryRow(first).copy().toBytes()),
                                    new ByteArrayKey(
                                            serializer.toBinaryRow(second).copy().toBytes()));
                    assertThat(sink.deletionScan(Collections.emptyList()).splits()).hasSize(4);
                });
    }

    private static String stageProjectedRows(
            DataEvolutionMaterializedQueryRefresh.Target sink, InternalRow... rows)
            throws Exception {
        try (BatchTableWrite write = sink.writeTable().newBatchWriteBuilder().newWrite()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = write.prepareCommit();
            sink.addFiles(messages);
            return ((CommitMessageImpl) messages.get(0))
                    .newFilesIncrement()
                    .newFiles()
                    .get(0)
                    .fileName();
        }
    }

    @Test
    void testPlansPartialUpdatesAndProjectsFinalValuesOnce() throws Exception {
        append(source, event(10, 100, true), event(11, 110, false));
        append(source, event(12, 120, true));
        AtomicInteger projections = new AtomicInteger();
        DataEvolutionMaterializedTableRefresh refresh =
                refresh(
                        row -> {
                            projections.incrementAndGet();
                            return project(row);
                        });
        refresh.refresh();
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(2L, 120F));

        Snapshot before = latest(source);
        Snapshot unrelated = update(0, "annotation", GenericRow.of(7), GenericRow.of(8));
        assertThat(planned(before, unrelated)).hasValue(Collections.emptyList());
        projections.set(0);
        assertThat(refresh.refresh()).isEqualTo(unrelated.id());
        assertThat(projections.get()).isZero();
        assertCheckpoint(unrelated);
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(2L, 120F));

        update(0, "payload", GenericRow.of(payload(101)), GenericRow.of(payload(111)));
        Snapshot head = update(0, "enabled", GenericRow.of(false), GenericRow.of(true));
        assertThat(planned(unrelated, head)).hasValue(Collections.singletonList(new Range(0, 1)));
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(projections.get()).isEqualTo(2);
        assertCheckpoint(head);
        assertThat(readTarget(target)).containsOnly(entry(1L, 111F), entry(2L, 120F));

        Snapshot append = append(source, event(13, 130, true));
        assertThat(planned(head, append)).hasValue(Collections.singletonList(new Range(3, 3)));
        assertThat(refresh.refresh()).isEqualTo(append.id());
        assertThat(projections.get()).isEqualTo(3);
        assertThat(readTarget(target))
                .containsOnly(entry(1L, 111F), entry(2L, 120F), entry(3L, 130F));
        assertThat(target.newReadBuilder().newScan().plan().splits())
                .allSatisfy(
                        split ->
                                assertThat(((DataSplit) split).dataFiles())
                                        .allSatisfy(
                                                file ->
                                                        assertThat(file.fileName())
                                                                .endsWith(".row")));
    }

    @Test
    void testPlansOnlyChangedDvPositionsAndKeepsEarlierTargetSnapshot() throws Exception {
        Snapshot initial =
                append(source, event(10, 100, true), event(11, 110, true), event(12, 120, true));
        AtomicInteger projections = new AtomicInteger();
        DataEvolutionMaterializedTableRefresh refresh =
                refresh(
                        row -> {
                            projections.incrementAndGet();
                            return project(row);
                        });
        refresh.refresh();
        Snapshot earlierTarget = latest(target);

        Snapshot oneDeleted = deleteFromSource(1);
        assertThat(source.store().manifestListFactory().create().readDeltaManifests(oneDeleted))
                .isEmpty();
        assertThat(planned(initial, oneDeleted))
                .hasValue(Collections.singletonList(new Range(1, 1)));
        projections.set(0);
        assertThat(refresh.refresh()).isEqualTo(oneDeleted.id());
        assertThat(projections.get()).isZero();
        assertCheckpoint(oneDeleted);
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(2L, 120F));

        Snapshot twoDeleted = deleteFromSource(2);
        assertThat(planned(oneDeleted, twoDeleted))
                .hasValue(Collections.singletonList(new Range(2, 2)));
        assertThat(refresh.refresh()).isEqualTo(twoDeleted.id());
        assertThat(projections.get()).isZero();
        assertCheckpoint(twoDeleted);
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F));

        FileStoreTable earlier =
                target.copy(
                        new Options()
                                .set(CoreOptions.SCAN_MODE, CoreOptions.StartupMode.FROM_SNAPSHOT)
                                .set(CoreOptions.SCAN_SNAPSHOT_ID, earlierTarget.id())
                                .toMap());
        assertThat(readTarget(earlier))
                .containsOnly(entry(0L, 100F), entry(1L, 110F), entry(2L, 120F));
    }

    @Test
    void testDvAnchorLookupSkipsUnrelatedPartitionManifests() throws Exception {
        source =
                createTable(
                        "partitioned_dv_source",
                        dataEvolutionSchema()
                                .column("p", DataTypes.INT())
                                .column("value", DataTypes.INT())
                                .partitionKeys("p")
                                .option(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "1000"));
        Snapshot affected = append(source, GenericRow.of(7, 10), GenericRow.of(7, 11));
        Snapshot before = append(source, GenericRow.of(9, 20), GenericRow.of(9, 21));
        ManifestList list = source.store().manifestListFactory().create();
        Set<String> affectedManifests =
                list.readDataManifests(affected).stream()
                        .map(ManifestFileMeta::fileName)
                        .collect(Collectors.toSet());
        Set<String> unrelatedManifests =
                list.readDataManifests(before).stream()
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
        Snapshot after = deleteFromSource(split, 1);
        Set<String> opened = ConcurrentHashMap.newKeySet();
        FileStoreTable observed =
                FileStoreTableFactory.create(
                        new LocalFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(
                                    org.apache.paimon.fs.Path path) throws IOException {
                                opened.add(path.getName());
                                return super.newInputStream(path);
                            }
                        },
                        source.location());

        assertThat(
                        new DataEvolutionChangePlanner(observed)
                                .plan(before, after, Collections.emptySet()))
                .hasValue(Collections.singletonList(new Range(1, 1)));
        assertThat(opened).containsAnyElementsOf(affectedManifests);
        assertThat(opened).doesNotContainAnyElementsOf(unrelatedManifests);
    }

    @Test
    void testRefreshMergesPriorVectorsInOnlyTouchedTargetPartitions() throws Exception {
        FileStoreTable output =
                createTable(
                        "partitioned_target_vectors",
                        dataEvolutionSchema()
                                .column("p", DataTypes.INT())
                                .column("value", DataTypes.INT())
                                .partitionKeys("p")
                                .option(CoreOptions.FILE_FORMAT.key(), "row"));
        DataEvolutionMaterializedQueryRefresh query =
                new DataEvolutionMaterializedQueryRefresh(
                        output,
                        Collections.singletonList(
                                new DataEvolutionMaterializedQueryRefresh.Source(
                                        source, Collections.singletonList("id"))));
        GenericRow first = GenericRow.of(1, 10);
        GenericRow second = GenericRow.of(1, 11);
        GenericRow third = GenericRow.of(2, 20);
        append(source, event(10, 100, true));
        query.refresh(
                true,
                (inputs, full, sink) ->
                        stageProjectedRows(
                                sink,
                                first,
                                second,
                                GenericRow.of(1, 12),
                                third,
                                GenericRow.of(2, 21)));
        InternalRowSerializer serializer = new InternalRowSerializer(output.rowType());
        Map<ByteArrayKey, Long> copies = new HashMap<>();
        copies.put(new ByteArrayKey(serializer.toBinaryRow(first).copy().toBytes()), 1L);
        copies.put(new ByteArrayKey(serializer.toBinaryRow(third).copy().toBytes()), 1L);

        append(source, event(11, 110, true));
        query.refresh(true, (inputs, full, sink) -> sink.deleteCopies(copies));
        IndexFileHandler indexes = output.store().newIndexFileHandler();
        List<IndexManifestEntry> untouched =
                indexes.scan(latest(output), DELETION_VECTORS_INDEX).stream()
                        .filter(entry -> entry.partition().getInt(0) == 2)
                        .collect(Collectors.toList());
        assertThat(untouched).hasSize(1);

        Snapshot head = append(source, event(12, 120, true));
        query.refresh(
                true,
                (inputs, full, sink) ->
                        sink.deleteCopies(
                                Collections.singletonMap(
                                        new ByteArrayKey(
                                                serializer.toBinaryRow(second).copy().toBytes()),
                                        1L)));
        assertThat(indexes.scan(latest(output), DELETION_VECTORS_INDEX)).containsAll(untouched);
        ReadBuilder read = output.newReadBuilder();
        List<Integer> visible = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(read.newRead().createReader(read.newScan().plan()))) {
            rows.forEachRemaining(row -> visible.add(row.getInt(1)));
        }
        assertThat(visible).containsExactlyInAnyOrder(12, 21);
        assertThat(latest(output).refreshState().sourceSnapshots().values())
                .containsExactly(head.id());
    }

    @Test
    void testRetriesAfterDataAndCheckpointHaveBeenPublished() throws Exception {
        append(source, event(10, 100, true), event(11, 110, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot before = latest(target);
        Snapshot head =
                update(0, "payload", GenericRow.of(payload(101)), GenericRow.of(payload(110)));

        LostCommitResponse.FAIL_NEXT.set(true);
        assertThatThrownBy(refresh::refresh).hasMessageContaining("lost refresh response");

        Snapshot published = latest(target);
        assertThat(published.id()).isEqualTo(before.id() + 1);
        assertCheckpoint(head);
        assertThat(readTarget(target)).containsOnly(entry(0L, 101F), entry(1L, 110F));

        assertThat(refresh(this::project).refresh()).isEqualTo(head.id());
        assertThat(latest(target)).isEqualTo(published);

        Snapshot next =
                update(0, "payload", GenericRow.of(payload(102)), GenericRow.of(payload(110)));
        assertThat(refresh.refresh()).isEqualTo(next.id());
        assertCheckpoint(next);
        assertThat(readTarget(target)).containsOnly(entry(0L, 102F), entry(1L, 110F));
    }

    @Test
    void testRejectsStaleTargetAndReplansOnRetry() throws Exception {
        append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        update(0, "payload", GenericRow.of(payload(101)));

        AtomicBoolean interleave = new AtomicBoolean(true);
        AtomicReference<Set<String>> winnerFiles = new AtomicReference<>();
        DataEvolutionMaterializedTableRefresh stale =
                refresh(
                        row -> {
                            if (interleave.getAndSet(false)) {
                                try {
                                    update(0, "payload", GenericRow.of(payload(102)));
                                    refresh.refresh();
                                    winnerFiles.set(targetFiles());
                                } catch (Exception e) {
                                    throw new AssertionError(e);
                                }
                            }
                            return project(row);
                        });
        assertThatThrownBy(stale::refresh).isInstanceOf(ConcurrentModificationException.class);
        assertThat(targetFiles()).isEqualTo(winnerFiles.get());
        assertThat(readTarget(target)).containsOnly(entry(0L, 102F));
        assertCheckpoint(latest(source));

        Snapshot published = latest(target);
        assertThat(stale.refresh()).isEqualTo(latest(source).id());
        assertThat(latest(target)).isEqualTo(published);
    }

    @Test
    void testRejectsTargetSchemaChangeDuringRefresh() throws Exception {
        append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot base = latest(target);
        Set<String> files = targetFiles();
        Snapshot head = update(0, "payload", GenericRow.of(payload(101)));
        Identifier targetId = new Identifier("db", "poses");
        String definition = CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY.key();

        DataEvolutionMaterializedTableRefresh stale =
                refresh(
                        row -> {
                            try {
                                catalog.alterTable(
                                        targetId,
                                        SchemaChange.setOption(
                                                definition, "SELECT id, payload FROM events"),
                                        false);
                            } catch (Exception e) {
                                throw new AssertionError(e);
                            }
                            return project(row);
                        });
        assertThatThrownBy(stale::refresh)
                .isInstanceOf(ConcurrentModificationException.class)
                .hasMessageContaining("The schema of");
        assertThat(latest(target)).isEqualTo(base);
        assertThat(targetFiles()).containsAll(files);
        assertThat(targetFiles().stream().filter(file -> !files.contains(file)))
                .allMatch(file -> file.contains("/schema/"));
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F));
        assertThatThrownBy(refresh::refresh)
                .isInstanceOf(ConcurrentModificationException.class)
                .hasMessageContaining("Reload the table");
        target = (FileStoreTable) catalog.getTable(targetId);
        assertThat(refresh(this::project).refresh()).isEqualTo(head.id());
        assertCheckpoint(head);
        assertThat(readTarget(target)).containsOnly(entry(0L, 101F));
    }

    @Test
    void testAbortsStagedFilesWhenCommitLockCannotBeAcquired() throws Exception {
        append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot base = latest(target);
        Set<String> files = targetFiles();
        Snapshot head = update(0, "payload", GenericRow.of(payload(101)));
        CatalogEnvironment unavailable =
                new CatalogEnvironment(
                        new Identifier("db", "poses"),
                        null,
                        null,
                        new UnavailableLockFactory(),
                        CatalogLockContext.fromOptions(new Options()),
                        null,
                        false,
                        false);
        FileStoreTable noLock =
                new AppendOnlyFileStoreTable(
                                target.fileIO(), target.location(), target.schema(), unavailable)
                        .copy(new Options().set(CoreOptions.COMMIT_MAX_RETRIES, 0).toMap());
        DataEvolutionMaterializedTableRefresh blocked =
                new DataEvolutionMaterializedTableRefresh(
                        source, noLock, INPUT_COLUMNS, this::project);

        assertThatThrownBy(blocked::refresh).hasRootCauseMessage("Commit lock unavailable");
        assertThat(latest(target)).isEqualTo(base);
        assertThat(targetFiles()).isEqualTo(files);
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertCheckpoint(head);
        assertThat(readTarget(target)).containsOnly(entry(0L, 101F));
    }

    @Test
    void testRepairsTargetWithMissingManifestByRebuilding() throws Exception {
        Snapshot head = append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        removeDeltaManifests(target, latest(target));

        assertThat(new RemoveUnexistingManifests(target).execute()).isTrue();
        assertThat(readTarget(target)).isEmpty();
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertCheckpoint(head);
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F));
    }

    @Test
    void testRebuildsAfterSourceManifestRepair() throws Exception {
        Snapshot initial = append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        removeDeltaManifests(source, initial);
        assertThat(new RemoveUnexistingManifests(source).execute()).isTrue();
        Snapshot repaired = latest(source);

        assertThat(refresh.refresh()).isEqualTo(repaired.id());
        assertCheckpoint(repaired);
        assertThat(readTarget(target)).isEmpty();
    }

    @Test
    void testUsesLatestSourceOptionsAfterReload() throws Exception {
        source =
                createTable(
                        "modifiable_events",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column("payload", DataTypes.VARIANT())
                                .column("enabled", DataTypes.BOOLEAN())
                                .column("annotation", DataTypes.INT())
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "false")
                                .option(CoreOptions.DELETION_VECTORS_MODIFIABLE.key(), "true"));
        append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh stale = refresh(this::project);
        stale.refresh();
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F));

        Identifier sourceId = new Identifier("db", "modifiable_events");
        catalog.alterTable(
                sourceId,
                SchemaChange.setOption(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"),
                false);
        source = (FileStoreTable) catalog.getTable(sourceId);
        assertThat(source.coreOptions().deletionVectorsEnabled()).isTrue();
        Snapshot head = deleteFromSource(0);
        assertThatThrownBy(stale::refresh)
                .isInstanceOf(ConcurrentModificationException.class)
                .hasMessageContaining("Reload the table");
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertCheckpoint(head);
        assertThat(readTarget(target)).isEmpty();
    }

    @Test
    void testRefreshesExplicitSourceAndTargetBranches() throws Exception {
        Snapshot sourceMain = append(source, event(10, 100, true));
        Snapshot targetMain =
                append(target, GenericRow.of(10, 0L, new GenericArray(new Float[] {900F, null})));
        source.createBranch("staging");
        target.createBranch("staging");
        FileStoreTable sourceBranch = source.switchToBranch("staging");
        FileStoreTable targetBranch = target.switchToBranch("staging");
        Snapshot staged = append(sourceBranch, event(10, 200, true));
        assertThat(staged.uuid()).isNotEqualTo(sourceMain.uuid());

        DataEvolutionMaterializedTableRefresh refresh =
                new DataEvolutionMaterializedTableRefresh(
                        sourceBranch, targetBranch, INPUT_COLUMNS, this::project);
        assertThat(refresh.refresh()).isEqualTo(staged.id());
        assertCheckpoint(targetBranch, staged);
        assertThat(readTarget(targetBranch)).containsOnly(entry(0L, 200F));
        assertThat(latest(target)).isEqualTo(targetMain);
        assertThat(readTarget(target)).containsOnly(entry(0L, 900F));
    }

    @Test
    void testRejectsSourceAndTargetCatalogAliasesOfSameTable() throws Exception {
        try (Catalog alias = openCatalog(warehouse.toString())) {
            FileStoreTable alternate =
                    (FileStoreTable) alias.getTable(new Identifier("db", "poses"));
            assertThat(alternate.location()).isNotEqualTo(target.location());
            assertThat(alternate.uuid()).isEqualTo(target.uuid());
            assertThatThrownBy(
                            () ->
                                    new DataEvolutionMaterializedTableRefresh(
                                            alternate, target, Collections.emptyList(), row -> row))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Source and target must differ.");
        }
    }

    @Test
    void testRejectsMultiBranchAndPolicyFilteredReads() throws Exception {
        source.createBranch("backup");
        FileStoreTable multiBranch =
                FileStoreTableFactory.create(
                        source.fileIO(),
                        source.location(),
                        source.schema(),
                        new Options().set(CoreOptions.SCAN_FALLBACK_BRANCH, "backup"),
                        source.catalogEnvironment());
        assertThatThrownBy(
                        () ->
                                new DataEvolutionMaterializedTableRefresh(
                                        multiBranch, target, INPUT_COLUMNS, this::project))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must read a single branch");
        DataEvolutionMaterializedTableRefresh preAlter = refresh(this::project);
        catalog.alterTable(
                new Identifier("db", "events"),
                SchemaChange.setOption(CoreOptions.SCAN_FALLBACK_BRANCH.key(), "backup"),
                false);
        assertThatThrownBy(preAlter::refresh)
                .isInstanceOf(ConcurrentModificationException.class)
                .hasMessageContaining("Reload the table");

        FileStoreTable authorized =
                source.copy(new Options().set(CoreOptions.QUERY_AUTH_ENABLED, true).toMap());
        assertThatThrownBy(
                        () ->
                                new DataEvolutionMaterializedTableRefresh(
                                        authorized, target, INPUT_COLUMNS, this::project))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot use per-user query policies");
    }

    @ParameterizedTest
    @ValueSource(strings = {"scan.ignore-lost-files", "scan.ignore-corrupt-files"})
    void testRejectsScansThatSkipDataFiles(String option) {
        FileStoreTable skipFiles = source.copy(Collections.singletonMap(option, "true"));
        assertThatThrownBy(
                        () ->
                                new DataEvolutionMaterializedTableRefresh(
                                        skipFiles, target, INPUT_COLUMNS, this::project))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot skip lost or corrupt data files");
    }

    @ParameterizedTest
    @ValueSource(strings = {"blob-descriptor-field", "blob-view-field"})
    void testRejectsInputsWithExternalBlobReferences(String option) throws Exception {
        FileStoreTable references =
                createTable(
                        "references",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column("picture", DataTypes.BLOB())
                                .option(CoreOptions.BLOB_FIELD.key(), "picture")
                                .option(option, "picture"));
        DataEvolutionMaterializedTableRefresh refresh =
                new DataEvolutionMaterializedTableRefresh(
                        references, target, Collections.singletonList("picture"), row -> null);
        assertThatThrownBy(refresh::refresh)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot read BLOB descriptors or BLOB views");
        assertThat(latest(target)).isNull();
    }

    @Test
    void testCarriesCheckpointThroughTargetMetadataCommit() throws Exception {
        Snapshot head = append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot published = latest(target);

        Snapshot compacted = compact(target);
        assertThat(compacted.id()).isEqualTo(published.id() + 1);
        assertCheckpoint(head);

        try (TableCommitImpl commit = target.newCommit("metadata")) {
            commit.ignoreEmptyCommit(false).commit(new ManifestCommittable(1L));
        }
        Snapshot maintenance = latest(target);
        assertThat(maintenance.id()).isEqualTo(compacted.id() + 1);
        assertCheckpoint(head);
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(latest(target)).isEqualTo(maintenance);
    }

    @Test
    void testResumesFromLegacyCheckpoint() throws Exception {
        Snapshot applied = append(source, event(10, 100, true));
        String writer = "legacy-refresh";
        try (TableWriteImpl<?> write = target.newWrite(writer);
                TableCommitImpl commit = target.newCommit(writer)) {
            write.write(GenericRow.of(10, 0L, new GenericArray(new Float[] {100F, null})));
            ManifestCommittable committable = new ManifestCommittable(COMMIT_IDENTIFIER);
            write.prepareCommit(false, COMMIT_IDENTIFIER).forEach(committable::addFileCommittable);
            committable.addProperty(
                    MATERIALIZED_TABLE_REFRESH_CHECKPOINT,
                    "{\"snapshot-id\":\"" + applied.id() + "\"}");
            commit.commit(committable);
        }
        Snapshot base = latest(target);
        assertThat(base.refreshState()).isNull();

        Snapshot head = append(source, event(11, 110, true));
        assertThat(refresh(this::project).refresh()).isEqualTo(head.id());
        Snapshot refreshed = latest(target);
        assertThat(refreshed.nextRowId()).isEqualTo(base.nextRowId() + 1);
        assertCheckpoint(head);
        assertThat(refreshed.properties()).isNullOrEmpty();
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(1L, 110F));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRefreshFindsOldRowsOutsideTargetIndexCoverage(boolean queryIndexInReader)
            throws Exception {
        target =
                target.copy(
                        new Options()
                                .set(
                                        CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED,
                                        queryIndexInReader)
                                .set(
                                        CoreOptions.SCALAR_INDEX_SEARCH_MODE,
                                        CoreOptions.GlobalIndexSearchMode.FAST)
                                .toMap());
        Snapshot initial = append(source, event(10, 100, true), event(11, 110, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();

        Snapshot beforeIndex = latest(target);
        DataSplit split = (DataSplit) target.newReadBuilder().newScan().plan().splits().get(0);
        try (BatchTableCommit commit = target.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    SortedGlobalIndexTestUtils.buildIndex(
                            target, "btree", SOURCE_ROW_ID, split, beforeIndex.id()));
        }
        assertCheckpoint(initial);

        append(source, event(12, 120, true));
        refresh.refresh();

        update(0, "payload", GenericRow.of(payload(101)), GenericRow.of(payload(111)));
        Snapshot head = update(2, "payload", GenericRow.of(payload(121)));
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertCheckpoint(head);
        assertThat(readTarget(target))
                .containsOnly(entry(0L, 101F), entry(1L, 111F), entry(2L, 121F));
    }

    @Test
    void testPlansNoChangesForSourceCompaction() throws Exception {
        append(source, event(10, 100, true));
        Snapshot updated = update(0, "payload", GenericRow.of(payload(101)));
        AtomicInteger projections = new AtomicInteger();
        DataEvolutionMaterializedTableRefresh refresh =
                refresh(
                        row -> {
                            projections.incrementAndGet();
                            return project(row);
                        });
        refresh.refresh();

        Snapshot compacted = compact(source);
        assertThat(planned(updated, compacted)).hasValue(Collections.emptyList());
        assertThat(refresh.refresh()).isEqualTo(compacted.id());
        assertThat(projections.get()).isEqualTo(1);
        assertCheckpoint(compacted);
        assertThat(readTarget(target)).containsOnly(entry(0L, 101F));
    }

    @Test
    void testRebuildsWhenAnIntermediateSourceSnapshotIsMissing() throws Exception {
        Snapshot initial = append(source, event(10, 100, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        Snapshot intermediate = append(source, event(11, 110, true));
        Snapshot head = append(source, event(12, 120, true));
        source.snapshotManager().deleteSnapshot(intermediate.id());

        assertThat(planned(initial, head)).isEmpty();
        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(latest(target).commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertCheckpoint(head);
        assertThat(readTarget(target))
                .containsOnly(entry(0L, 100F), entry(1L, 110F), entry(2L, 120F));
    }

    @Test
    void testRebuildToEmptyOverwritesAllTargetPartitions() throws Exception {
        target =
                createTable(
                        "partitioned_poses",
                        dataEvolutionSchema()
                                .column("id", DataTypes.INT())
                                .column(SOURCE_ROW_ID, DataTypes.BIGINT().notNull())
                                .column("pose_200", DataTypes.ARRAY(DataTypes.FLOAT()))
                                .partitionKeys("id")
                                .option(CoreOptions.FILE_FORMAT.key(), "row")
                                .option(CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "true"));
        append(source, event(10, 100, true), event(11, 110, true));
        DataEvolutionMaterializedTableRefresh refresh = refresh(this::project);
        refresh.refresh();
        assertThat(readTarget(target)).containsOnly(entry(0L, 100F), entry(1L, 110F));

        Snapshot intermediate = append(source, event(12, 120, false));
        Snapshot head = update(0, "enabled", GenericRow.of(false), GenericRow.of(false));
        source.snapshotManager().deleteSnapshot(intermediate.id());

        assertThat(refresh.refresh()).isEqualTo(head.id());
        assertThat(latest(target).commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertCheckpoint(head);
        assertThat(readTarget(target)).isEmpty();
    }

    private Catalog openCatalog() {
        return openCatalog(warehouse.toUri().toString());
    }

    private Catalog openCatalog(String warehousePath) {
        Options options = new Options();
        options.set("warehouse", warehousePath);
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private Set<String> targetFiles() throws Exception {
        return Arrays.stream(target.fileIO().listFiles(target.location(), true))
                .map(FileStatus::getPath)
                .map(Object::toString)
                .collect(Collectors.toSet());
    }

    private static void removeDeltaManifests(FileStoreTable table, Snapshot snapshot) {
        table.store()
                .manifestListFactory()
                .create()
                .readDeltaManifests(snapshot)
                .forEach(
                        manifest ->
                                table.fileIO()
                                        .deleteQuietly(
                                                table.store()
                                                        .pathFactory()
                                                        .toManifestFilePath(manifest.fileName())));
    }

    private Schema.Builder dataEvolutionSchema() {
        return Schema.newBuilder()
                .option(CoreOptions.BUCKET.key(), "-1")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                .option(CoreOptions.WRITE_ONLY.key(), "true");
    }

    private FileStoreTable createTable(String name, Schema.Builder schema) throws Exception {
        Identifier id = new Identifier("db", name);
        catalog.createTable(id, schema.build(), false);
        return (FileStoreTable) catalog.getTable(id);
    }

    private DataEvolutionMaterializedTableRefresh refresh(
            DataEvolutionMaterializedTableRefresh.Projection projection) {
        return new DataEvolutionMaterializedTableRefresh(source, target, INPUT_COLUMNS, projection);
    }

    private InternalRow project(InternalRow row) {
        if (!row.getBoolean(2)) {
            return null;
        }
        Float pose =
                (Float)
                        row.getVariant(1)
                                .variantGet(
                                        "$.pose", DataTypes.FLOAT(), VariantCastArgs.defaultArgs());
        return GenericRow.of(row.getInt(0), new GenericArray(new Float[] {pose, null}));
    }

    private static GenericRow event(int id, int pose, boolean enabled) {
        return GenericRow.of(id, payload(pose), enabled, 0);
    }

    private static GenericVariant payload(int pose) {
        return GenericVariant.fromJson("{\"pose\":" + pose + "}");
    }

    private static Snapshot append(FileStoreTable table, InternalRow... rows) throws Exception {
        return write(table, table.rowType(), null, rows);
    }

    private Snapshot update(long firstRowId, String column, InternalRow... rows) throws Exception {
        return write(source, source.rowType().project(column), firstRowId, rows);
    }

    private static Snapshot write(
            FileStoreTable table, RowType type, Long firstRowId, InternalRow... rows)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(type);
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = write.prepareCommit();
            if (firstRowId != null) {
                assertThat(messages).hasSize(1);
                List<DataFileMeta> files =
                        ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles();
                assertThat(files).hasSize(1);
                files.set(0, files.get(0).assignFirstRowId(firstRowId));
            }
            commit.commit(messages);
        }
        return latest(table);
    }

    private static Snapshot compact(FileStoreTable table) throws Exception {
        List<DataSplit> splits =
                table.newReadBuilder().newScan().plan().splits().stream()
                        .map(split -> (DataSplit) split)
                        .collect(Collectors.toList());
        assertThat(splits).hasSize(1);
        DataSplit split = splits.get(0);
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        split.partition(),
                        new ArrayList<>(split.dataFiles()),
                        Collections.emptyList(),
                        false);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(task.doCompact(table, "compact")));
        }
        Snapshot compacted = latest(table);
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        return compacted;
    }

    private Snapshot deleteFromSource(long position) throws Exception {
        List<DataSplit> splits =
                source.newReadBuilder().newScan().plan().splits().stream()
                        .map(split -> (DataSplit) split)
                        .collect(Collectors.toList());
        assertThat(splits).hasSize(1);
        return deleteFromSource(splits.get(0), position);
    }

    private Snapshot deleteFromSource(DataSplit split, long position) throws Exception {
        Snapshot before = latest(source);
        assertThat(split.dataFiles()).hasSize(1);
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        source.store().newIndexFileHandler(), before, split.partition());
        DeletionVector deletion = new BitmapDeletionVector();
        deletion.delete(position);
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

    private Optional<List<Range>> planned(Snapshot before, Snapshot head) throws Exception {
        Set<Integer> dependencies = new HashSet<>();
        INPUT_COLUMNS.forEach(name -> dependencies.add(source.rowType().getField(name).id()));
        return new DataEvolutionChangePlanner(source).plan(before, head, dependencies);
    }

    private static Map<Long, Float> readTarget(FileStoreTable table) throws Exception {
        ReadBuilder builder = table.newReadBuilder();
        Map<Long, Float> result = new HashMap<>();
        try (RecordReaderIterator<InternalRow> iterator =
                new RecordReaderIterator<>(
                        builder.newRead().createReader(builder.newScan().plan()))) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                long sourceId = row.getLong(1);
                assertThat(row.getInt(0)).isEqualTo(10 + (int) sourceId);
                InternalArray array = row.getArray(2);
                assertThat(array.size()).isEqualTo(2);
                assertThat(array.isNullAt(1)).isTrue();
                assertThat(result.put(sourceId, array.getFloat(0))).isNull();
            }
        }
        return result;
    }

    private static Snapshot latest(FileStoreTable table) {
        return table.snapshotManager().latestSnapshot();
    }

    private void assertCheckpoint(Snapshot head) {
        assertCheckpoint(target, head);
    }

    private static void assertCheckpoint(FileStoreTable target, Snapshot head) {
        assertThat(latest(target).refreshState().sourceSnapshots().values())
                .containsExactly(head.id());
    }

    private static class UnavailableLockFactory implements CatalogLockFactory {

        @Override
        public String identifier() {
            return "unavailable";
        }

        @Override
        public Lock createLock(
                CatalogLockContext context,
                Identifier identifier,
                String tableUuid,
                String commitUser,
                Options tableOptions) {
            return new Lock() {
                @Override
                public AutoCloseable acquire() throws IOException {
                    throw new IOException("Commit lock unavailable");
                }

                @Override
                public void close() {}
            };
        }
    }

    /** Simulates losing the acknowledgement after the target snapshot is already visible. */
    public static class LostCommitResponse implements CommitCallback {

        private static final AtomicBoolean FAIL_NEXT = new AtomicBoolean();

        @Override
        public void call(Context context) {
            if (FAIL_NEXT.getAndSet(false)) {
                throw new IllegalStateException("lost refresh response");
            }
        }

        @Override
        public void retry(ManifestCommittable committable) {}

        @Override
        public void close() {}
    }
}
