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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactDeletionVectorRewriter;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTaskSerializer;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactionCommitPreparation;
import org.apache.paimon.append.dataevolution.DataEvolutionDeletionVectorMaterializeCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionDeletionVectorRewritePlanner;
import org.apache.paimon.append.dataevolution.DataEvolutionDeletionVectorRewriteTask;
import org.apache.paimon.append.dataevolution.DataEvolutionNormalCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionRangeSortPlan;
import org.apache.paimon.append.dataevolution.DataEvolutionRowIdReassigner;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.BlobPlaceholder;
import org.apache.paimon.data.BlobView;
import org.apache.paimon.data.BlobViewStruct;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.VideoFrameDescriptor;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.format.blob.BlobFileFormat;
import org.apache.paimon.format.blob.BlobFileMeta;
import org.apache.paimon.format.blob.VideoFileMeta;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.UriReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.paimon.append.dataevolution.DataEvolutionRowIdReassignerTest.reassignerWithBeforeCommit;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.errors.ErrorMessages.DATA_EVOLUTION_ROW_ID_CONFLICT_MESSAGE;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.table.BucketMode.UNAWARE_BUCKET;
import static org.apache.paimon.table.DataEvolutionRangeSortTest.writePlannedRows;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests filename-anchored deletion vectors for data evolution tables. */
public class DataEvolutionDeletionVectorTest extends DataEvolutionTestBase {

    private static final Range FULL_RANGE = new Range(0, 14);
    private static final Range FIRST_RANGE = new Range(0, 4);
    private static final int VECTOR_DIM = 2;
    private static final List<DvSpec> DEFAULT_DV_SPECS =
            Arrays.asList(
                    new DvSpec(new Range(0, 4), 1, 4),
                    new DvSpec(new Range(5, 9), 6),
                    new DvSpec(new Range(10, 14), 10, 12));

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDistributedDvRewriteWithSharedOldIndexes(boolean splitTasks) throws Exception {
        FileStoreTable table = createPartitionedReassignTable("distributed_dv", false);
        for (int first = 0; first < 18; first += 3) {
            writePartitionRows(table, "a", first, first + 1, first + 2);
        }
        BinaryRow partition = partition(table, "a");
        // The first index is shared by both compact messages and an untouched anchor.
        commitDeletionVectors(
                table,
                partition,
                Arrays.asList(
                        new DvSpec(new Range(0, 2), 1),
                        new DvSpec(new Range(6, 8), 7),
                        new DvSpec(new Range(12, 14), 13)));
        commitDeletionVectors(
                table,
                partition,
                Arrays.asList(
                        new DvSpec(new Range(3, 5), 4),
                        new DvSpec(new Range(9, 11), 10),
                        new DvSpec(new Range(15, 17), 16)));
        List<String> rows = readPartitionedRows(table);
        List<String> oldIndexes = liveDeletionVectorIndexFileNames(table);
        assertThat(oldIndexes).hasSize(2);
        Snapshot snapshot = table.latestSnapshot().get();
        List<DataFileMeta> files = currentDataFiles(table, partition);
        List<CommitMessage> messages = new ArrayList<>();
        for (long first : new long[] {0, 6}) {
            List<DataFileMeta> inputs =
                    files.stream()
                            .filter(
                                    file ->
                                            file.nonNullFirstRowId() >= first
                                                    && file.nonNullFirstRowId() < first + 6)
                            .collect(Collectors.toList());
            messages.add(
                    new DataEvolutionNormalCompactTask(
                                    partition, inputs, Collections.emptyList(), false)
                            .doCompact(table, "distributed-dv"));
        }
        FileStoreTable rewriteTable =
                splitTasks
                        ? table.copy(
                                Collections.singletonMap(
                                        CoreOptions.DELETION_VECTOR_INDEX_FILE_TARGET_SIZE.key(),
                                        "1 b"))
                        : table;
        List<DataEvolutionDeletionVectorRewriteTask> tasks =
                new DataEvolutionDeletionVectorRewritePlanner(rewriteTable, snapshot)
                        .plan(messages);
        if (splitTasks) {
            assertThat(tasks.size()).isGreaterThan(1);
        } else {
            assertThat(tasks).hasSize(1);
        }
        // Reverse execution order after transport, so no task can depend on another's bitmap
        // output.
        Collections.reverse(tasks);
        DataEvolutionDeletionVectorRewriteTask.Serializer serializer =
                new DataEvolutionDeletionVectorRewriteTask.Serializer();
        List<String> deleted = new ArrayList<>();
        List<IndexFileMeta> added = new ArrayList<>();
        for (DataEvolutionDeletionVectorRewriteTask task : tasks) {
            CommitMessage rewritten =
                    serializer
                            .deserialize(serializer.getVersion(), serializer.serialize(task))
                            .execute(rewriteTable);
            CompactIncrement increment = ((CommitMessageImpl) rewritten).compactIncrement();
            increment.deletedIndexFiles().forEach(file -> deleted.add(file.fileName()));
            added.addAll(increment.newIndexFiles());
            messages.add(rewritten);
        }
        assertThat(deleted).containsExactlyInAnyOrderElementsOf(oldIndexes);
        if (!splitTasks) {
            assertThat(added).hasSize(3);
        }
        commit(table, messages);
        assertThat(readPartitionedRows(table)).containsExactlyInAnyOrderElementsOf(rows);
        assertThat(liveDeletionVectorDataFileNames(table)).hasSize(4);

        // Prepare both deletes from the same snapshot. Retained anchors from different old indexes
        // must remain independently updatable after compaction.
        CommitMessage firstDelete =
                prepareDeletionVectors(
                        table,
                        partition,
                        Collections.singletonList(new DvSpec(new Range(12, 14), 14)));
        CommitMessage secondDelete =
                prepareDeletionVectors(
                        table,
                        partition,
                        Collections.singletonList(new DvSpec(new Range(15, 17), 17)));
        commit(table, Collections.singletonList(firstDelete));
        commit(table, Collections.singletonList(secondDelete));
        assertThat(readPartitionedRows(table))
                .containsExactlyInAnyOrderElementsOf(
                        rows.stream()
                                .filter(row -> !row.startsWith("a|14|") && !row.startsWith("a|17|"))
                                .collect(Collectors.toList()));
    }

    @Test
    public void testFailedDvRewriteRemovesPreviousTaskOutputs() throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("failed_dv_rewrite", false)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.DELETION_VECTOR_INDEX_FILE_TARGET_SIZE.key(),
                                        "1 b"));
        for (int first = 0; first < 12; first += 3) {
            writePartitionRows(table, "a", first, first + 1, first + 2);
        }
        BinaryRow partition = partition(table, "a");
        for (long first : new long[] {0, 6}) {
            commitDeletionVectors(
                    table,
                    partition,
                    Collections.singletonList(new DvSpec(new Range(first, first + 2), first + 1)));
        }
        Snapshot snapshot = table.latestSnapshot().get();
        List<DataFileMeta> files = currentDataFiles(table, partition);
        List<CommitMessage> messages = new ArrayList<>();
        for (long first : new long[] {0, 6}) {
            List<DataFileMeta> inputs =
                    files.stream()
                            .filter(
                                    file ->
                                            file.nonNullFirstRowId() >= first
                                                    && file.nonNullFirstRowId() < first + 6)
                            .collect(Collectors.toList());
            messages.add(
                    new DataEvolutionNormalCompactTask(
                                    partition, inputs, Collections.emptyList(), false)
                            .doCompact(table, "failed-dv-rewrite"));
        }
        assertThat(new DataEvolutionDeletionVectorRewritePlanner(table, snapshot).plan(messages))
                .hasSizeGreaterThan(1);

        IndexFileHandler handler = table.store().newIndexFileHandler();
        DeletionVectorsIndexFile index = handler.dvIndex(partition, UNAWARE_BUCKET);
        List<IndexFileMeta> oldIndexes =
                handler.scan(snapshot, DELETION_VECTORS_INDEX, partition, UNAWARE_BUCKET);
        String unreadableAnchor = anchorFilesByRange(table, partition).get(new Range(6, 8));
        IndexFileMeta unreadable =
                oldIndexes.stream()
                        .filter(file -> file.dvRanges().containsKey(unreadableAnchor))
                        .findFirst()
                        .get();
        table.fileIO().delete(index.path(unreadable), false);
        Path indexDirectory = index.path(unreadable).getParent();
        Set<Path> filesBefore =
                Arrays.stream(table.fileIO().listStatus(indexDirectory))
                        .map(status -> status.getPath())
                        .collect(Collectors.toSet());

        assertThatThrownBy(
                        () ->
                                new DataEvolutionCompactDeletionVectorRewriter(table, snapshot)
                                        .rewriteDeletionVectors(messages))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Unable to read deletion vector");

        assertThat(
                        Arrays.stream(table.fileIO().listStatus(indexDirectory))
                                .map(status -> status.getPath())
                                .collect(Collectors.toSet()))
                .isEqualTo(filesBefore);
        assertThat(table.latestSnapshot().get().id()).isEqualTo(snapshot.id());
    }

    @Test
    public void testCompactScansDeletionVectorIndexesOnceAcrossPartitions() throws Exception {
        FileStoreTable table = createPartitionedReassignTable("compact_dv_scan", false);
        writePartitionRows(table, "a", 0, 1, 2);
        writePartitionRows(table, "a", 3, 4, 5);
        writePartitionRows(table, "b", 6, 7, 8);
        writePartitionRows(table, "b", 9, 10, 11);
        writePartitionRows(table, "c", 12, 13, 14);
        BinaryRow partitionA = partition(table, "a");
        BinaryRow partitionB = partition(table, "b");
        commitDeletionVectors(
                table,
                partitionA,
                Arrays.asList(new DvSpec(new Range(0, 2), 1), new DvSpec(new Range(3, 5), 4)));
        commitDeletionVectors(
                table,
                partitionB,
                Arrays.asList(new DvSpec(new Range(6, 8), 7), new DvSpec(new Range(9, 11), 10)));
        commitDeletionVectors(
                table,
                partition(table, "c"),
                Collections.singletonList(new DvSpec(new Range(12, 14), 13)));
        writePartialStrings(table, "a", 0, 0, 1, 2);
        writePartialStrings(table, "b", 6, 6, 7, 8);
        List<String> rowsBefore = readPartitionedRows(table);
        List<String> anchorsBefore = liveDeletionVectorDataFileNames(table);
        List<CommitMessage> messages = new ArrayList<>();
        for (BinaryRow partition : Arrays.asList(partitionA, partitionB)) {
            long firstRowId = partition.equals(partitionA) ? 0 : 6;
            List<DataFileMeta> files =
                    currentDataFiles(table, partition).stream()
                            .filter(file -> file.nonNullFirstRowId() == firstRowId)
                            .collect(Collectors.toList());
            messages.add(
                    new DataEvolutionNormalCompactTask(
                                    partition, files, Collections.emptyList(), false)
                            .doCompact(table, "test-compact-dv-scan"));
        }

        Snapshot snapshot = table.latestSnapshot().get();
        IndexFileHandler indexFileHandler = spy(table.store().newIndexFileHandler());
        FileStore store = mock(FileStore.class);
        FileStoreTable rewriteTable = mock(FileStoreTable.class);
        when(rewriteTable.coreOptions()).thenReturn(table.coreOptions());
        when(rewriteTable.store()).thenReturn(store);
        when(store.newIndexFileHandler()).thenReturn(indexFileHandler);

        messages.addAll(
                new DataEvolutionCompactDeletionVectorRewriter(rewriteTable, snapshot)
                        .rewriteDeletionVectors(messages));

        verify(indexFileHandler)
                .scanBucketEntries(
                        snapshot,
                        DELETION_VECTORS_INDEX,
                        Arrays.asList(partitionA, partitionB).stream()
                                .map(partition -> Pair.of(partition, UNAWARE_BUCKET))
                                .collect(Collectors.toSet()));
        verify(indexFileHandler, never()).scan(snapshot, DELETION_VECTORS_INDEX);
        commit(table, messages);
        assertThat(readPartitionedRows(table)).containsExactlyInAnyOrderElementsOf(rowsBefore);
        List<String> anchorsAfter = liveDeletionVectorDataFileNames(table);
        assertThat(anchorsAfter).hasSize(5);
        assertThat(anchorsBefore.stream().filter(anchorsAfter::contains).count()).isEqualTo(3L);
    }

    @Test
    public void testMergedReadAfterManyDeletedBatches() throws Exception {
        int rowCount = 20000;
        write(rowCount);
        FileStoreTable table = getTableDefault();
        long[] deleted = new long[rowCount - 1];
        for (int i = 0; i < deleted.length; i++) {
            deleted[i] = i;
        }
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, rowCount - 1), deleted)));

        table =
                getTableDefault()
                        .copy(Collections.singletonMap(CoreOptions.READ_BATCH_SIZE.key(), "1"));
        ReadBuilder readBuilder = table.newReadBuilder().withProjection(new int[] {0, 2});
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> rows.add(row.getInt(0) + "|" + row.getString(1)));
        }
        assertThat(rows).containsExactly("19999|b19999");
    }

    @Test
    public void testReadAfterDeletionVectors() throws Exception {
        // basic read
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        assertBaseFileLayout(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        assertReadMatrix(getTableDefault(), "base");
    }

    @Test
    public void testReadAfterUpdatingDeletionVectors() throws Exception {
        // update DVs then read
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        assertBaseFileLayout(table);
        commitDeletionVectors(
                table,
                Arrays.asList(new DvSpec(new Range(0, 4), 1), new DvSpec(new Range(5, 9), 6)));
        table = getTableDefault();
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        assertReadMatrix(getTableDefault(), "base");
    }

    @Test
    public void testRowIdReassignKeepsAndMergesDeletionVectors() throws Exception {
        FileStoreTable table = createPartitionedReassignTable("reassign_dv_table", false);
        writePartitionRows(table, "a", 0, 1, 2);
        writePartitionRows(table, "b", 3, 4);
        writePartitionRows(table, "a", 5, 6, 7);

        BinaryRow partitionA = partition(table, "a");
        BinaryRow partitionB = partition(table, "b");
        commitDeletionVectors(
                table,
                partitionA,
                Arrays.asList(new DvSpec(new Range(0, 2), 1), new DvSpec(new Range(5, 7), 6)));
        commitDeletionVectors(
                table, partitionB, Collections.singletonList(new DvSpec(new Range(3, 4), 3)));

        long historicalSnapshotId = table.latestSnapshot().get().id();
        List<String> anchorFilesBefore = liveDeletionVectorDataFileNames(table);
        List<String> deletionVectorFilesBefore = liveDeletionVectorIndexFileNames(table);
        assertThat(readPartitionedRowsWithRowIds(table))
                .containsExactly("a|0|0", "a|2|2", "b|4|4", "a|5|5", "a|7|7");

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-reassign-dv");

        assertThat(result.firstAssignedRowId).isEqualTo(8L);
        assertThat(result.nextRowId).isEqualTo(14L);
        assertThat(readPartitionedRowsWithRowIds(table))
                .containsExactly("b|4|4", "a|0|8", "a|2|10", "a|5|11", "a|7|13");
        assertThat(liveDeletionVectorDataFileNames(table)).isEqualTo(anchorFilesBefore);
        assertThat(liveDeletionVectorIndexFileNames(table)).isEqualTo(deletionVectorFilesBefore);

        commitDeletionVectors(
                table,
                partitionA,
                Arrays.asList(new DvSpec(new Range(8, 10), 8), new DvSpec(new Range(11, 13), 13)));

        assertThat(readPartitionedRowsWithRowIds(table))
                .containsExactly("b|4|4", "a|2|10", "a|5|11");
        assertThat(liveDeletionVectorDataFileNames(table)).isEqualTo(anchorFilesBefore);

        FileStoreTable historicalTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.SCAN_SNAPSHOT_ID.key(),
                                String.valueOf(historicalSnapshotId)));
        assertThat(readPartitionedRowsWithRowIds(historicalTable))
                .containsExactly("a|0|0", "a|2|2", "b|4|4", "a|5|5", "a|7|7");
    }

    @Test
    public void testRowIdReassignAcrossConcurrentDeletionMaterialization() throws Exception {
        FileStoreTable table = createPartitionedReassignTable("reassign_materialize_dv", true);
        writeDedicatedPartitionRows(table, "a", 0, 1, 2);
        writeDedicatedPartitionRows(table, "b", 3, 4);
        writeDedicatedPartitionRows(table, "a", 5, 6, 7);
        writePartialStrings(table, "a", 0, 100, 101, 102);
        commitDeletionVectors(
                table,
                partition(table, "a"),
                Collections.singletonList(new DvSpec(new Range(0, 2), 1)));

        AtomicBoolean materialized = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                reassignerWithBeforeCommit(
                                table,
                                () -> {
                                    if (materialized.compareAndSet(false, true)) {
                                        try {
                                            materializeDeletionVectors(table);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-concurrent-materialize");

        assertThat(materialized).isTrue();
        assertThat(result.reassigned).isTrue();
        assertThat(result.firstAssignedRowId).isEqualTo(10L);
        assertThat(result.nextRowId).isEqualTo(16L);
        // Materialized files retain their new IDs; surviving old files keep the plan's offsets.
        assertThat(readPartitionedRowsWithRowIds(table))
                .containsExactly(
                        "b|3|base-3|3|3",
                        "b|4|base-4|4|4",
                        "a|0|updated-100|0|8",
                        "a|2|updated-102|2|9",
                        "a|5|base-5|5|13",
                        "a|6|base-6|6|14",
                        "a|7|base-7|7|15");
    }

    @Test
    public void testRowIdReassignKeepsPartialWriteAndBlobFileOffsets() throws Exception {
        FileStoreTable table = createPartitionedReassignTable("reassign_dedicated_dv_table", true);
        writeDedicatedPartitionRows(table, "a", 0, 1, 2, 3, 4);
        writeDedicatedPartitionRows(table, "b", 5, 6);
        writeDedicatedPartitionRows(table, "a", 7, 8, 9, 10, 11);
        writePartialStrings(table, "a", 0L, 0, 1, 2, 3, 4);

        BinaryRow partitionA = partition(table, "a");
        commitDeletionVectors(
                table,
                partitionA,
                Arrays.asList(new DvSpec(new Range(0, 4), 1), new DvSpec(new Range(7, 11), 8)));

        Map<String, Range> relativeRangesBefore = relativeFileRanges(table, partitionA);
        assertThat(relativeRangesBefore.entrySet())
                .anyMatch(
                        entry ->
                                BlobFileFormat.isBlobFile(entry.getKey())
                                        && entry.getValue().count() < 5
                                        && entry.getValue().from > 0);
        assertThat(normalFilesByRange(table).get(new Range(0, 4)))
                .hasSize(2)
                .anyMatch(
                        file ->
                                file.writeCols().contains("f1")
                                        && !file.writeCols().contains("f0"));

        new DataEvolutionRowIdReassigner(table).reassign("test-reassign-dedicated-dv");

        assertThat(relativeFileRanges(table, partitionA)).isEqualTo(relativeRangesBefore);
        assertThat(readPartitionedRowsWithRowIds(table))
                .containsExactly(
                        "b|5|base-5|5|5",
                        "b|6|base-6|6|6",
                        "a|0|updated-0|0|12",
                        "a|2|updated-2|2|14",
                        "a|3|updated-3|3|15",
                        "a|4|updated-4|4|16",
                        "a|7|base-7|7|17",
                        "a|9|base-9|9|19",
                        "a|10|base-10|10|20",
                        "a|11|base-11|11|21");
    }

    @Test
    public void testRowIdReassignAbortsAfterConcurrentDeletionVectorCommit() throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("reassign_concurrent_dv_table", false);
        writePartitionRows(table, "a", 0, 1, 2);
        writePartitionRows(table, "b", 3, 4);
        writePartitionRows(table, "a", 5, 6, 7);
        Snapshot before = table.latestSnapshot().get();
        BinaryRow partitionA = partition(table, "a");
        AtomicBoolean committed = new AtomicBoolean();

        DataEvolutionRowIdReassigner reassigner =
                reassignerWithBeforeCommit(
                        table,
                        () -> {
                            if (committed.compareAndSet(false, true)) {
                                try {
                                    commitDeletionVectors(
                                            table,
                                            partitionA,
                                            Collections.singletonList(
                                                    new DvSpec(new Range(0, 2), 1)));
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            }
                        });

        assertThatThrownBy(() -> reassigner.reassign("test-reassign-concurrent-dv"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("OVERWRITE snapshot");

        assertThat(committed).isTrue();
        assertThat(table.latestSnapshot().get().id()).isEqualTo(before.id() + 1);
        assertThat(table.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.OVERWRITE);
        assertThat(readPartitionedRowsWithRowIds(table))
                .containsExactly("a|0|0", "a|2|2", "b|3|3", "b|4|4", "a|5|5", "a|6|6", "a|7|7");
    }

    @Test
    public void testStaleCompactionIsRejectedAfterRowIdReassign() throws Exception {
        FileStoreTable table = createPartitionedReassignTable("stale_compaction_dv_table", false);
        writePartitionRows(table, "a", 0, 1, 2);
        writePartitionRows(table, "b", 3, 4);
        writePartitionRows(table, "a", 5, 6, 7);
        writePartialStrings(table, "a", 0L, 0, 1, 2);

        BinaryRow partitionA = partition(table, "a");
        commitDeletionVectors(
                table, partitionA, Collections.singletonList(new DvSpec(new Range(0, 2), 1)));

        Snapshot compactSnapshot = table.latestSnapshot().get();
        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        FileStoreTable compactTable = table.copy(dynamicOptions);
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(compactTable, false, false, compactSnapshot);
        List<CommitMessage> staleCompactMessages = new ArrayList<>();
        try {
            while (true) {
                for (DataEvolutionCompactTask task : coordinator.plan()) {
                    staleCompactMessages.add(task.doCompact(compactTable, "test-stale-compact"));
                }
            }
        } catch (EndOfScanException ignored) {
        }
        assertThat(staleCompactMessages).isNotEmpty();
        staleCompactMessages.addAll(
                new DataEvolutionCompactionCommitPreparation(compactTable, compactSnapshot)
                        .prepare(staleCompactMessages));

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-before-stale-compact");
        assertThat(result.firstAssignedRowId).isEqualTo(8L);
        List<String> reassignedRows =
                Arrays.asList("b|3|3", "b|4|4", "a|0|8", "a|2|10", "a|5|11", "a|6|12", "a|7|13");
        assertThat(readPartitionedRowsWithRowIds(table)).containsExactlyElementsOf(reassignedRows);
        long reassignSnapshotId = table.latestSnapshot().get().id();

        Throwable failure = catchThrowable(() -> commit(table, staleCompactMessages));

        assertThat(readPartitionedRowsWithRowIds(table))
                .as(
                        "stale compaction must not change reassigned row IDs; commit failure: %s",
                        failure)
                .containsExactlyElementsOf(reassignedRows);
        assertThat(table.latestSnapshot().get().id()).isEqualTo(reassignSnapshotId);
        assertThat(failure).isInstanceOf(RuntimeException.class).hasMessageContaining("conflict");
    }

    @Test
    public void testStaleMultiVersionCompactIsRejectedAfterRowIdReassign() throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("stale_multi_version_compact_table", false);
        writePartitionRows(table, "a", 0, 1);
        writePartitionRows(table, "b", 2);
        writePartitionRows(table, "a", 3);
        writePartialStrings(table, "a", 0L, 0, 1);

        FileStoreTable compactTable =
                table.copy(
                        Collections.singletonMap(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2"));
        Snapshot compactSnapshot = compactTable.latestSnapshot().get();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(compactTable, false, false, compactSnapshot);
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks).hasSize(1);
        assertThat(fileRanges(tasks.get(0).compactBefore()))
                .containsExactly(new Range(0, 1), new Range(0, 1));
        List<CommitMessage> staleCompactMessages =
                prepareCompactionMessages(compactTable, compactSnapshot, tasks);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-before-stale-multi-version-compact");
        assertThat(result.reassigned).isTrue();
        List<String> reassignedRows = readPartitionedRowsWithRowIds(table);
        long reassignSnapshotId = table.latestSnapshot().get().id();

        assertThatThrownBy(() -> commit(table, staleCompactMessages))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("conflict");
        assertThat(table.latestSnapshot().get().id()).isEqualTo(reassignSnapshotId);
        assertThat(readPartitionedRowsWithRowIds(table)).isEqualTo(reassignedRows);
    }

    @Test
    public void testStaleSmallFileCompactIsRejectedAfterRowIdReassign() throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("stale_small_file_compact_table", false);
        writePartitionRows(table, "a", 0);
        writePartitionRows(table, "a", 1);
        writePartitionRows(table, "b", 2);
        writePartitionRows(table, "a", 3);

        FileStoreTable compactTable =
                table.copy(
                        Collections.singletonMap(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2"));
        Snapshot compactSnapshot = compactTable.latestSnapshot().get();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(compactTable, false, false, compactSnapshot);
        List<DataEvolutionCompactTask> tasks = coordinator.plan();
        assertThat(tasks).hasSize(1);
        assertThat(fileRanges(tasks.get(0).compactBefore()))
                .containsExactly(new Range(0, 0), new Range(1, 1));
        List<CommitMessage> staleCompactMessages =
                prepareCompactionMessages(compactTable, compactSnapshot, tasks);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-before-stale-small-file-compact");
        assertThat(result.reassigned).isTrue();
        List<String> reassignedRows = readPartitionedRowsWithRowIds(table);
        long reassignSnapshotId = table.latestSnapshot().get().id();

        assertThatThrownBy(() -> commit(table, staleCompactMessages))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("conflict");
        assertThat(table.latestSnapshot().get().id()).isEqualTo(reassignSnapshotId);
        assertThat(readPartitionedRowsWithRowIds(table)).isEqualTo(reassignedRows);
    }

    @Test
    public void testGlobalIndexCompactionDoesNotReadDataManifests() throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("index_only_compaction", false)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(),
                                        Integer.toString(Integer.MAX_VALUE)));
        writePartitionRows(table, "a", 0, 1);
        BinaryRow partitionA = partition(table, "a");
        IndexFileMeta first = globalIndexFile("first-index", new Range(0, 0));
        IndexFileMeta second = globalIndexFile("second-index", new Range(1, 1));
        commitGlobalIndex(table, partitionA, first);
        commitGlobalIndex(table, partitionA, second);
        IndexFileMeta compacted = globalIndexFile("compacted-index", new Range(0, 1));
        CommitMessage compaction =
                new CommitMessageImpl(
                        partitionA,
                        UNAWARE_BUCKET,
                        null,
                        DataIncrement.emptyIncrement(),
                        new CompactIncrement(
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Collections.singletonList(compacted),
                                Arrays.asList(first, second)));

        writePartitionRows(table, "a", 2);
        Snapshot before = table.latestSnapshot().get();
        Set<String> dataManifests =
                table.store().newScan().manifestsReader().read(before, ScanMode.ALL)
                        .filteredManifests.stream()
                        .map(ManifestFileMeta::fileName)
                        .collect(Collectors.toSet());
        assertThat(dataManifests).isNotEmpty();
        LocalFileIO guardedFileIO =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        assertThat(dataManifests).doesNotContain(path.getName());
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable guardedTable =
                FileStoreTableFactory.create(guardedFileIO, table.location(), table.schema());

        commit(guardedTable, Collections.singletonList(compaction));

        assertThat(table.latestSnapshot().get().id()).isEqualTo(before.id() + 1);
        assertThat(table.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(liveGlobalIndexFileNames(table)).containsExactly("compacted-index");
    }

    @Test
    public void testStaleGlobalIndexCompactIsRejectedAfterRowIdReassign() throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("stale_global_index_compact_table", false);
        writePartitionRows(table, "a", 0, 1);
        writePartitionRows(table, "b", 2);
        writePartitionRows(table, "a", 3);
        BinaryRow partitionA = partition(table, "a");
        IndexFileMeta oldIndex = globalIndexFile("old-index", new Range(0, 1));
        commitGlobalIndex(table, partitionA, oldIndex);

        IndexFileMeta organizedIndex = globalIndexFile("organized-index", new Range(0, 1));
        commit(
                table,
                Collections.singletonList(
                        indexCompactMessage(partitionA, oldIndex, organizedIndex)));
        assertThat(table.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);

        IndexFileMeta compactedIndex = globalIndexFile("compacted-index", new Range(0, 1));
        CommitMessage staleIndexCompact =
                indexCompactMessage(partitionA, organizedIndex, compactedIndex);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-before-stale-global-index-compact");
        assertThat(result.reassigned).isTrue();
        long reassignSnapshotId = table.latestSnapshot().get().id();

        assertThatThrownBy(() -> commit(table, Collections.singletonList(staleIndexCompact)))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Global index row ID existence conflict");
        assertThat(table.latestSnapshot().get().id()).isEqualTo(reassignSnapshotId);
        assertThat(liveGlobalIndexFileNames(table)).doesNotContain("compacted-index");
    }

    @Test
    public void testReadAfterAddingColumnAndDeletionVectors() throws Exception {
        // DVs with adding new columns.
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f3", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        catalog.createTable(identifier(), schemaBuilder.build(), true);

        FileStoreTable table = getTableDefault();
        for (int batch = 0; batch < 3; batch++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int rowId = batch * 5; rowId < batch * 5 + 5; rowId++) {
                    write.write(
                            GenericRow.of(
                                    rowId,
                                    BinaryString.fromString("name-" + rowId),
                                    new BlobData(new byte[] {(byte) rowId})));
                }
                commit.commit(write.prepareCommit());
            }
        }
        assertBaseFileLayout(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(
                        "f2", DataTypes.STRING(), null, SchemaChange.Move.before("f2", "f3")),
                false);
        table = getTableDefault();
        updateStructuredColumn(table);

        assertReadMatrix(getTableDefault(), "updated");
    }

    @Test
    public void testDataEvolutionDeletionFilesDoNotLeakAcrossSplits() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        assertBaseFileLayout(table);
        updateStructuredColumn(table);
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 4), 1)));

        table = getTableDefault();
        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 B");
        dynamicOptions.put(CoreOptions.SOURCE_SPLIT_OPEN_FILE_COST.key(), "1 B");
        table = table.copy(dynamicOptions);

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().plan();
        List<DataSplit> splits =
                plan.splits().stream()
                        .map(DataEvolutionDeletionVectorTest::toDataSplit)
                        .sorted(Comparator.comparingLong(split -> splitRowRange(split).from))
                        .collect(Collectors.toList());
        assertThat(splits).hasSize(3);
        assertDeletionFileRanges(splits.get(0), new Range(0, 4));
        assertDeletionFileRanges(splits.get(1));
        assertDeletionFileRanges(splits.get(2));
        assertThat(splits.get(1).mergedRowCount()).hasValue(5L);
        assertThat(splits.get(2).mergedRowCount()).hasValue(5L);

        assertThat(readRows(readBuilder, plan))
                .containsExactly(
                        "0|name-0|updated-0|0",
                        "2|name-2|updated-2|2",
                        "3|name-3|updated-3|3",
                        "4|name-4|updated-4|4",
                        "5|name-5|updated-5|5",
                        "6|name-6|updated-6|6",
                        "7|name-7|updated-7|7",
                        "8|name-8|updated-8|8",
                        "9|name-9|updated-9|9",
                        "10|name-10|updated-10|10",
                        "11|name-11|updated-11|11",
                        "12|name-12|updated-12|12",
                        "13|name-13|updated-13|13",
                        "14|name-14|updated-14|14");
    }

    @Test
    public void testLimitPushDownWithHeavilyDeletedFirstRange() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        assertBaseFileLayout(table);
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 4), 1, 2, 3, 4)));

        table = getTableDefault();
        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 B");
        dynamicOptions.put(CoreOptions.SOURCE_SPLIT_OPEN_FILE_COST.key(), "1 B");
        table = table.copy(dynamicOptions);

        ReadBuilder readBuilder = table.newReadBuilder().withLimit(2);
        TableScan.Plan plan = readBuilder.newScan().plan();
        List<DataSplit> splits =
                plan.splits().stream()
                        .map(DataEvolutionDeletionVectorTest::toDataSplit)
                        .sorted(Comparator.comparingLong(split -> splitRowRange(split).from))
                        .collect(Collectors.toList());

        // Limit pushdown works at split level. If the first split's DV cardinality is ignored,
        // limit=2 would incorrectly keep only the first split even though it has one visible row.
        assertThat(splits).hasSize(2);
        assertThat(splits.get(0).mergedRowCount()).hasValue(1L);
        assertThat(splits.get(1).mergedRowCount()).hasValue(5L);
        assertThat(readRows(table.newReadBuilder(), plan))
                .containsExactly(
                        "0|name-0|base-0|0",
                        "5|name-5|base-5|5",
                        "6|name-6|base-6|6",
                        "7|name-7|base-7|7",
                        "8|name-8|base-8|8",
                        "9|name-9|base-9|9");
    }

    @Test
    public void testCompactRewritesDeletionVectors() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        updateStructuredColumn(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);
        List<String> oldAnchorFiles = new ArrayList<>(anchorFilesByRange(table).values());

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        compactDataEvolutionTable(getTableDefault().copy(dynamicOptions), false);

        table = getTableDefault();
        assertRegularFileRowRanges(
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList()),
                Collections.singletonList(FULL_RANGE));
        assertRowsAndProjections(table, "updated");

        DataSplit fullRangeSplit = planDataSplit(table, FULL_RANGE);
        assertDeletionFileRanges(fullRangeSplit, FULL_RANGE);
        assertThat(fullRangeSplit.mergedRowCount()).hasValue(10L);
        String newAnchorFile = anchorFilesByRange(table).get(FULL_RANGE);
        List<String> liveDeletionVectorDataFileNames = liveDeletionVectorDataFileNames(table);
        assertThat(liveDeletionVectorDataFileNames).containsExactly(newAnchorFile);
        assertThat(liveDeletionVectorDataFileNames).doesNotContainAnyElementsOf(oldAnchorFiles);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testEqualRangeCompactionConvertsBitmapFormat(boolean bitmap64) throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("equal_range_bitmap", false)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.DELETION_VECTOR_BITMAP64.key(),
                                        String.valueOf(!bitmap64)));
        writePartitionRows(table, "a", 0, 1, 2);
        BinaryRow partition = partition(table, "a");
        Range range = new Range(0, 2);
        commitDeletionVectors(table, partition, Collections.singletonList(new DvSpec(range, 0)));

        table =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DELETION_VECTOR_BITMAP64.key(),
                                String.valueOf(bitmap64)));
        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> messages = new ArrayList<>();
        messages.add(
                new DataEvolutionNormalCompactTask(
                                partition,
                                currentDataFiles(table, partition),
                                Collections.emptyList(),
                                false)
                        .doCompact(table, "equal-range-bitmap"));
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot).prepare(messages));
        commit(table, messages);

        DeletionVector rewritten =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                                table.store().newIndexFileHandler(),
                                table.latestSnapshot().get(),
                                partition)
                        .getDeletionVector(anchorFilesByRange(table, partition).get(range));
        assertThat(rewritten)
                .isInstanceOf(bitmap64 ? Bitmap64DeletionVector.class : BitmapDeletionVector.class);
        assertThat(readPartitionedRows(table)).containsExactly("a|1|base-1", "a|2|base-2");
        commitDeletionVectors(table, partition, Collections.singletonList(new DvSpec(range, 2)));
        assertThat(readPartitionedRows(table)).containsExactly("a|1|base-1");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSplitLargeFilePreservesDeletionVectorsAndBlob(boolean bitmap64)
            throws Exception {
        createTableDefault();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.DELETION_VECTOR_BITMAP64.key(), String.valueOf(bitmap64));
        options.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 mb");
        FileStoreTable table = getTableDefault().copy(options);
        for (int batch = 0; batch < 3; batch++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int rowId = batch * 1250; rowId < (batch + 1) * 1250; rowId++) {
                    write.write(
                            GenericRow.of(
                                    rowId,
                                    BinaryString.fromString("name-" + rowId),
                                    BinaryString.fromString("base-" + rowId),
                                    new BlobData(new byte[] {(byte) rowId})));
                }
                commit.commit(write.prepareCommit());
            }
        }
        List<DataFileMeta> blobs =
                currentDataFiles(table, BinaryRow.EMPTY_ROW).stream()
                        .filter(file -> isBlobFile(file.fileName()))
                        .collect(Collectors.toList());
        assertThat(blobs).hasSize(3);
        options.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        compactDataEvolutionTable(table.copy(options), false);
        Range range = new Range(0, 3749);
        assertRegularFileRowRanges(
                currentDataFiles(table, BinaryRow.EMPTY_ROW), Collections.singletonList(range));
        long[] deletedRowIds = {0, 1249, 1250, 2499, 2500, 3749};
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(range, deletedRowIds)));
        List<String> expected = readRows(table.newReadBuilder());
        String oldAnchor = anchorFilesByRange(table).get(range);

        options.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "10");
        options.put(CoreOptions.TARGET_FILE_SIZE.key(), "1 b");
        options.put(CoreOptions.DATA_EVOLUTION_COMPACTION_SPLIT_LARGE_FILES.key(), "true");
        table = table.copy(options);
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        List<DataEvolutionCompactTask> tasks =
                new DataEvolutionCompactCoordinator(table, false, false, snapshot).plan();
        assertThat(tasks).hasSize(1);
        DataEvolutionCompactTaskSerializer serializer = new DataEvolutionCompactTaskSerializer();
        DataEvolutionCompactTask task =
                serializer.deserialize(serializer.getVersion(), serializer.serialize(tasks.get(0)));
        commit(table, prepareCompactionMessages(table, snapshot, Collections.singletonList(task)));

        List<DataFileMeta> files = currentDataFiles(table, BinaryRow.EMPTY_ROW);
        List<DataFileMeta> normalFiles =
                files.stream()
                        .filter(file -> !isBlobFile(file.fileName()))
                        .collect(Collectors.toList());
        assertRegularFileRowRanges(
                files,
                Arrays.asList(new Range(0, 1249), new Range(1250, 2499), new Range(2500, 3749)));
        assertThat(normalFiles.stream().mapToLong(DataFileMeta::rowCount).sum()).isEqualTo(3750);
        assertThat(files.stream().filter(file -> isBlobFile(file.fileName())))
                .containsExactlyInAnyOrderElementsOf(blobs);
        for (DataFileMeta blob : blobs) {
            Range blobRange = blob.nonNullRowIdRange();
            assertThat(
                            normalFiles.stream()
                                    .map(DataFileMeta::nonNullRowIdRange)
                                    .anyMatch(
                                            normal ->
                                                    normal.from <= blobRange.from
                                                            && normal.to >= blobRange.to))
                    .isTrue();
        }
        assertThat(readRows(table.newReadBuilder())).containsExactlyElementsOf(expected);
        List<String> expectedAnchors = new ArrayList<>();
        for (DataFileMeta file : normalFiles) {
            Range fileRange = file.nonNullRowIdRange();
            if (Arrays.stream(deletedRowIds)
                    .anyMatch(id -> id >= fileRange.from && id <= fileRange.to)) {
                expectedAnchors.add(file.fileName());
            }
        }
        assertThat(liveDeletionVectorDataFileNames(table))
                .containsExactlyInAnyOrderElementsOf(expectedAnchors)
                .doesNotContain(oldAnchor);
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(SpecialFields.rowTypeWithRowId(table.rowType()));
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> assertThat(row.getLong(4)).isEqualTo(row.getInt(0)));
        }
        ReadBuilder blobRead = table.newReadBuilder().withReadType(table.rowType().project("f3"));
        List<Byte> actualBlobs = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                blobRead.newRead().createReader(blobRead.newScan().plan())) {
            reader.forEachRemaining(row -> actualBlobs.add(row.getBlob(0).toData()[0]));
        }
        List<Byte> expectedBlobs = new ArrayList<>();
        for (int rowId = 0; rowId < 3750; rowId++) {
            final int id = rowId;
            if (Arrays.stream(deletedRowIds).noneMatch(deleted -> deleted == id)) {
                expectedBlobs.add((byte) rowId);
            }
        }
        assertThat(actualBlobs).containsExactlyElementsOf(expectedBlobs);
    }

    @Test
    public void testCompactRenamesDeletionVectorForSameRowRange() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        updateStructuredColumn(table);
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(FIRST_RANGE, 1, 4)));
        String oldAnchorFile = anchorFilesByRange(table).get(FIRST_RANGE);

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        dynamicOptions.put(CoreOptions.TARGET_FILE_SIZE.key(), "1 B");
        compactDataEvolutionTable(getTableDefault().copy(dynamicOptions), false);

        table = getTableDefault();
        assertRegularFileRowRanges(
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList()),
                Arrays.asList(new Range(0, 4), new Range(5, 9), new Range(10, 14)));
        assertThat(readRows(table.newReadBuilder()))
                .containsExactlyElementsOf(expectedRowsExcluding("updated", FULL_RANGE, 1, 4));

        DataSplit firstRangeSplit = planDataSplit(table, FIRST_RANGE);
        assertDeletionFileRanges(firstRangeSplit, FIRST_RANGE);
        assertThat(firstRangeSplit.mergedRowCount()).hasValue(3L);
        String newAnchorFile = anchorFilesByRange(table).get(FIRST_RANGE);
        assertThat(newAnchorFile).isNotEqualTo(oldAnchorFile);
        assertThat(liveDeletionVectorDataFileNames(table)).containsExactly(newAnchorFile);
    }

    @Test
    public void testCompactRewritesOnlyExistingDeletionVectors() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        updateStructuredColumn(table);
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(5, 9), 6)));

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        compactDataEvolutionTable(getTableDefault().copy(dynamicOptions), false);

        table = getTableDefault();
        assertRegularFileRowRanges(
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList()),
                Collections.singletonList(FULL_RANGE));
        assertThat(readRows(table.newReadBuilder()))
                .containsExactlyElementsOf(expectedRowsExcluding("updated", FULL_RANGE, 6));

        DataSplit fullRangeSplit = planDataSplit(table, FULL_RANGE);
        assertDeletionFileRanges(fullRangeSplit, FULL_RANGE);
        assertThat(fullRangeSplit.mergedRowCount()).hasValue(14L);
        assertThat(liveDeletionVectorDataFileNames(table))
                .containsExactly(anchorFilesByRange(table).get(FULL_RANGE));
    }

    @Test
    public void testCompactWithoutDeletionVectors() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        updateStructuredColumn(table);

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
        compactDataEvolutionTable(getTableDefault().copy(dynamicOptions), false);

        table = getTableDefault();
        assertRegularFileRowRanges(
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList()),
                Collections.singletonList(FULL_RANGE));
        assertThat(readRows(table.newReadBuilder()))
                .containsExactlyElementsOf(expectedRowsExcluding("updated", FULL_RANGE));

        DataSplit fullRangeSplit = planDataSplit(table, FULL_RANGE);
        assertDeletionFileRanges(fullRangeSplit);
        assertThat(fullRangeSplit.mergedRowCount()).hasValue(15L);
        assertThat(liveDeletionVectorDataFileNames(table)).isEmpty();
    }

    @Test
    public void testCompactRejectsRewriteRowIdsOption() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.DATA_EVOLUTION_COMPACTION_REWRITE_ROW_IDS.key(), "true");
        FileStoreTable compactTable = table.copy(dynamicOptions);

        assertThatThrownBy(
                        () ->
                                new DataEvolutionCompactCoordinator(
                                        compactTable,
                                        false,
                                        false,
                                        compactTable.latestSnapshot().get()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.DATA_EVOLUTION_COMPACTION_REWRITE_ROW_IDS.key())
                .hasMessageContaining("materialize_deletion_vectors");

        assertThat(liveDeletionVectorDataFileNames(table)).isNotEmpty();
    }

    @Test
    public void testMaterializeDeletionVectors() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        updateStructuredColumn(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);
        List<String> oldAnchorFiles = new ArrayList<>(anchorFilesByRange(table).values());

        materializeDeletionVectors(table);

        table = getTableDefault();
        List<String> expectedRows = expectedRows("updated", FULL_RANGE);
        assertThat(readRows(table.newReadBuilder())).containsExactlyElementsOf(expectedRows);
        assertThat(readProjectedStrings(table.newReadBuilder().withProjection(new int[] {2})))
                .containsExactlyElementsOf(expectedProjectedStrings("updated", FULL_RANGE));
        assertThat(readProjectedBlobValues(table.newReadBuilder().withProjection(new int[] {3})))
                .containsExactlyElementsOf(expectedBlobValues(FULL_RANGE));

        List<Range> materializedRanges = normalFileRowRanges(table);
        assertThat(materializedRanges).containsExactly(new Range(15, 24));
        assertBlobFileRowRanges(table, Collections.singletonList(new Range(15, 24)));
        DataSplit materializedSplit = planDataSplit(table, materializedRanges.get(0));
        assertDeletionFileRanges(materializedSplit);
        assertThat(materializedSplit.mergedRowCount()).hasValue(10L);
        assertThat(liveDeletionVectorDataFileNames(table)).isEmpty();
        assertThat(liveDeletionVectorDataFileNames(table))
                .doesNotContainAnyElementsOf(oldAnchorFiles);
    }

    @ParameterizedTest
    @ValueSource(strings = {"before", "after", "retry", "fully-deleted"})
    public void testMaterializeInvalidatesGlobalIndexesAtCommit(String indexTiming)
            throws Exception {
        FileStoreTable table = createPartitionedReassignTable("materialize_global_indexes", false);
        writePartitionRows(table, "a", 0, 1, 2);
        writePartitionRows(table, "b", 3, 4, 5);
        BinaryRow partitionA = partition(table, "a");
        boolean fullyDeleted = "fully-deleted".equals(indexTiming);
        commitDeletionVectors(
                table,
                partitionA,
                Collections.singletonList(
                        new DvSpec(
                                new Range(0, 2),
                                fullyDeleted ? new long[] {0, 1, 2} : new long[] {1})));
        commitGlobalIndex(
                table, partition(table, "b"), globalIndexFile("untouched-index", new Range(3, 5)));
        IndexFileMeta oldIndex = globalIndexFile("old-index", new Range(0, 2));
        if (!"after".equals(indexTiming)) {
            commitGlobalIndex(table, partitionA, oldIndex);
        }
        List<String> rowsBefore = readPartitionedRows(table);
        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> messages = prepareMaterializeDeletionVectors(table, snapshot, null);
        assertThat(
                        messages.stream()
                                .flatMap(
                                        message ->
                                                ((CommitMessageImpl) message)
                                                        .compactIncrement().deletedIndexFiles()
                                                                .stream())
                                .filter(file -> file.globalIndexMeta() != null))
                .isEmpty();
        if ("after".equals(indexTiming)) {
            commitGlobalIndex(table, partitionA, globalIndexFile("late-index", new Range(0, 2)));
        }

        AtomicInteger publicationAttempts = new AtomicInteger();
        FileStoreTable commitTable = table;
        if ("retry".equals(indexTiming)) {
            FileIO fileIO = spy(table.fileIO());
            doAnswer(
                            invocation -> {
                                Path path = invocation.getArgument(0);
                                if (path.getName().startsWith("snapshot-")
                                        && publicationAttempts.getAndIncrement() == 0) {
                                    // Replace old-index after this attempt generated its deletions.
                                    // The retry must regenerate DELETE concurrent-index.
                                    commit(
                                            table,
                                            Collections.singletonList(
                                                    indexCompactMessage(
                                                            partitionA,
                                                            oldIndex,
                                                            globalIndexFile(
                                                                    "concurrent-index",
                                                                    new Range(0, 2)))));
                                }
                                return invocation.callRealMethod();
                            })
                    .when(fileIO)
                    .tryToWriteAtomic(any(Path.class), anyString(), any());
            commitTable =
                    new AppendOnlyFileStoreTable(
                            fileIO, table.location(), table.schema(), table.catalogEnvironment());
        }
        commitMaterializeDeletionVectors(
                commitTable, snapshot, messages, "test-materialize-global-index");

        assertThat(liveGlobalIndexFileNames(table)).containsExactly("untouched-index");
        assertThat(readPartitionedRows(table)).containsExactlyInAnyOrderElementsOf(rowsBefore);
        if ("retry".equals(indexTiming)) {
            assertThat(publicationAttempts.get()).isEqualTo(2);
        }
        if (fullyDeleted) {
            assertThat(currentDataFiles(table, partitionA)).isEmpty();
        }
    }

    @Test
    public void testStaleMaterializeRejectedAfterConcurrentUpdate() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        Snapshot materializeSnapshot = table.latestSnapshot().get();
        List<CommitMessage> staleMaterializeMessages =
                prepareMaterializeDeletionVectors(table, materializeSnapshot, null);

        RowType writeType = table.rowType().project(Collections.singletonList("f2"));
        List<CommitMessage> concurrentUpdateMessages = new ArrayList<>();
        for (int batch = 0; batch < 3; batch++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite().withWriteType(writeType)) {
                for (int rowId = batch * 5; rowId < batch * 5 + 5; rowId++) {
                    write.write(GenericRow.of(BinaryString.fromString("concurrent-" + rowId)));
                }
                List<CommitMessage> messages = write.prepareCommit();
                setFirstRowId(messages, batch * 5L);
                concurrentUpdateMessages.addAll(messages);
            }
        }
        commit(table, concurrentUpdateMessages);

        List<String> concurrentValues = expectedProjectedStrings("concurrent", FULL_RANGE);
        assertThat(readProjectedStrings(table.newReadBuilder().withProjection(new int[] {2})))
                .containsExactlyElementsOf(concurrentValues);
        long updateSnapshotId = table.latestSnapshot().get().id();

        assertThatThrownBy(
                        () ->
                                commitMaterializeDeletionVectors(
                                        table,
                                        materializeSnapshot,
                                        staleMaterializeMessages,
                                        "test-stale-materialize"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining(DATA_EVOLUTION_ROW_ID_CONFLICT_MESSAGE);

        assertThat(table.latestSnapshot().get().id()).isEqualTo(updateSnapshotId);
        assertThat(readProjectedStrings(table.newReadBuilder().withProjection(new int[] {2})))
                .containsExactlyElementsOf(concurrentValues);
    }

    @Test
    public void testMaterializeRejectsMissingCheckFromSnapshot() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        Snapshot materializeSnapshot = table.latestSnapshot().get();
        List<CommitMessage> messages =
                prepareMaterializeDeletionVectors(table, materializeSnapshot, null);

        assertThatThrownBy(
                        () -> {
                            try (TableCommitImpl commit =
                                    table.newCommit("test-missing-snapshot")) {
                                commit.materializeDvRowIdCheck().commit(messages);
                            }
                        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("materialize-DV commit is missing its check-from snapshot");
        assertThat(table.latestSnapshot().get().id()).isEqualTo(materializeSnapshot.id());
    }

    @Test
    public void testMaterializeRejectsMixedTaggedAndUntaggedMessages() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        Snapshot materializeSnapshot = table.latestSnapshot().get();
        CommitMessage message =
                prepareMaterializeDeletionVectors(table, materializeSnapshot, null).get(0);
        List<CommitMessage> messages =
                Arrays.asList(
                        ((CommitMessageImpl) message)
                                .withCheckFromSnapshot(materializeSnapshot.id()),
                        message);

        assertThatThrownBy(
                        () -> {
                            try (TableCommitImpl commit = table.newCommit("test-mixed-snapshot")) {
                                commit.materializeDvRowIdCheck().commit(messages);
                            }
                        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "materialize-DV commit message is missing its check-from snapshot");
        assertThat(table.latestSnapshot().get().id()).isEqualTo(materializeSnapshot.id());
    }

    @Test
    public void testStaleMaterializeAllowsNonOverlappingConcurrentUpdate() throws Exception {
        FileStoreTable table =
                createPartitionedReassignTable("non_overlapping_materialize_update_table", false);
        writePartitionRows(table, "a", 0, 1, 2, 3, 4);
        writePartitionRows(table, "b", 5, 6, 7, 8, 9);

        BinaryRow partitionA = partition(table, "a");
        BinaryRow partitionB = partition(table, "b");
        commitDeletionVectors(
                table, partitionA, Collections.singletonList(new DvSpec(new Range(0, 4), 1)));

        Snapshot materializeSnapshot = table.latestSnapshot().get();
        List<CommitMessage> staleMaterializeMessages =
                prepareMaterializeDeletionVectors(table, materializeSnapshot, null);

        writePartialStrings(table, "b", 5L, 5, 6, 7, 8, 9);
        long updateSnapshotId = table.latestSnapshot().get().id();

        commitMaterializeDeletionVectors(
                table, materializeSnapshot, staleMaterializeMessages, "test-stale-materialize");

        assertThat(table.latestSnapshot().get().id()).isGreaterThan(updateSnapshotId);
        assertThat(table.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(anchorFilesByRange(table, partitionA).keySet())
                .containsExactly(new Range(10, 13));
        assertThat(anchorFilesByRange(table, partitionB).keySet()).containsExactly(new Range(5, 9));
        assertThat(readPartitionedRows(table))
                .containsExactlyInAnyOrder(
                        "a|0|base-0",
                        "a|2|base-2",
                        "a|3|base-3",
                        "a|4|base-4",
                        "b|5|updated-5",
                        "b|6|updated-6",
                        "b|7|updated-7",
                        "b|8|updated-8",
                        "b|9|updated-9");
    }

    @Test
    public void testMaterializeKeepsSiblingDeletionVectorsInTouchedIndexFile() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);
        Map<Range, String> anchorsBefore = anchorFilesByRange(table);
        assertThat(liveDeletionVectorIndexFileNames(table)).hasSize(1);

        materializeDeletionVectors(table, 1);

        table = getTableDefault();
        List<Range> rangesAfter = normalFileRowRanges(table);
        List<Range> unchangedRanges =
                anchorsBefore.keySet().stream()
                        .filter(rangesAfter::contains)
                        .collect(Collectors.toList());
        assertThat(unchangedRanges).hasSize(2);
        assertThat(rangesAfter).hasSize(3).anyMatch(range -> range.from >= 15);
        assertThat(liveDeletionVectorDataFileNames(table))
                .containsExactlyInAnyOrderElementsOf(
                        unchangedRanges.stream()
                                .map(anchorsBefore::get)
                                .collect(Collectors.toList()));
        assertThat(readRows(table.newReadBuilder()))
                .containsExactlyElementsOf(expectedRows("base", FULL_RANGE));
    }

    @Test
    public void testMaterializeOnlyDeletionVectorRanges() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(5, 9), 6)));

        Map<Range, List<DataFileMeta>> filesBefore = normalFilesByRange(table);
        materializeDeletionVectors(table);

        table = getTableDefault();
        Map<Range, List<DataFileMeta>> filesAfter = normalFilesByRange(table);
        assertThat(filesAfter.keySet())
                .containsExactlyInAnyOrder(new Range(0, 4), new Range(10, 14), new Range(15, 18));
        assertThat(fileNames(filesAfter.get(new Range(0, 4))))
                .isEqualTo(fileNames(filesBefore.get(new Range(0, 4))));
        assertThat(fileNames(filesAfter.get(new Range(10, 14))))
                .isEqualTo(fileNames(filesBefore.get(new Range(10, 14))));
        assertThat(readRows(table.newReadBuilder()))
                .containsExactlyElementsOf(expectedRowsExcluding("base", FULL_RANGE, 6));
        assertThat(liveDeletionVectorDataFileNames(table)).isEmpty();
    }

    @Test
    public void testMaterializePacksRangesAcrossUnchangedRange() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        updateStructuredColumn(table);
        commitDeletionVectors(
                table,
                Arrays.asList(
                        new DvSpec(new Range(0, 4), 1, 4), new DvSpec(new Range(10, 14), 10, 12)));
        Map<Range, List<DataFileMeta>> filesBefore = normalFilesByRange(table);

        materializeDeletionVectors(table);

        Map<Range, List<DataFileMeta>> filesAfter = normalFilesByRange(table);
        assertThat(filesAfter.keySet())
                .containsExactlyInAnyOrder(new Range(5, 9), new Range(15, 20));
        assertThat(filesAfter.get(new Range(15, 20))).hasSize(1);
        assertThat(fileNames(filesAfter.get(new Range(5, 9))))
                .isEqualTo(fileNames(filesBefore.get(new Range(5, 9))));
        assertThat(readRows(table.newReadBuilder()))
                .containsExactlyElementsOf(
                        expectedRowsExcluding("updated", FULL_RANGE, 1, 4, 10, 12));
        assertThat(liveDeletionVectorDataFileNames(table)).isEmpty();
    }

    @Test
    public void testMaterializeDisjointRangesRespectTargetSize() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(
                table,
                Arrays.asList(new DvSpec(new Range(0, 4), 1), new DvSpec(new Range(10, 14), 12)));
        table = table.copy(Collections.singletonMap(CoreOptions.TARGET_FILE_SIZE.key(), "1 b"));

        List<DataEvolutionCompactTask> tasks =
                new DataEvolutionDeletionVectorMaterializeCoordinator(
                                table, null, table.latestSnapshot().get())
                        .plan();

        assertThat(tasks).hasSize(2);
        assertThat(normalFileRowRanges(tasks.get(0).compactBefore()))
                .containsExactly(new Range(0, 4));
        assertThat(normalFileRowRanges(tasks.get(1).compactBefore()))
                .containsExactly(new Range(10, 14));
    }

    @Test
    public void testRangeSortFailsOnMissingInput() throws Exception {
        createTableDefault();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_IGNORE_LOST_FILE.key(), "true");
        options.put(CoreOptions.BLOB_WRITE_NULL_ON_MISSING_FILE.key(), "true");
        FileStoreTable table = getTableDefault().copy(options);
        writeBaseRows(table);
        Snapshot snapshot = table.latestSnapshot().get();
        DataEvolutionRangeSortPlan plan =
                DataEvolutionRangeSortPlan.plan(
                                table,
                                snapshot,
                                new Range(0, 4),
                                null,
                                Collections.singletonList("f0"))
                        .get(0);
        DataFileMeta blob =
                plan.readSplits().stream()
                        .flatMap(split -> split.dataSplit().dataFiles().stream())
                        .filter(f -> BlobFileFormat.isBlobFile(f.fileName()))
                        .findFirst()
                        .get();
        Path path =
                table.store()
                        .pathFactory()
                        .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                        .toPath(blob);
        assertThat(table.fileIO().delete(path, false)).isTrue();
        assertThatThrownBy(() -> writePlannedRows(table, plan, "f0", "range-sort"))
                .hasStackTraceContaining(blob.fileName());
    }

    @Test
    public void testRangeSortDropsOnlyOverlappingGlobalIndexesWithoutDeletionVectors()
            throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(0), GenericRow.of(1));
        write(table, GenericRow.of(2), GenericRow.of(3));
        write(table, GenericRow.of(4), GenericRow.of(5));
        write(table, GenericRow.of(6), GenericRow.of(7));
        write(table, GenericRow.of(8), GenericRow.of(9));
        BinaryRow partition = BinaryRow.EMPTY_ROW;
        commitGlobalIndex(table, partition, globalIndexFile("before", new Range(0, 0)));
        commitGlobalIndex(table, partition, globalIndexFile("left-endpoint", new Range(1, 2)));
        commitGlobalIndex(table, partition, globalIndexFile("in-gap", new Range(4, 5)));
        commitGlobalIndex(table, partition, globalIndexFile("inside", new Range(3, 3)));

        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> messages = new ArrayList<>();
        // Leave a live same-partition index inside the gap between the two input groups.
        for (Range range : Arrays.asList(new Range(2, 3), new Range(6, 7))) {
            DataEvolutionRangeSortPlan plan =
                    DataEvolutionRangeSortPlan.plan(
                                    table, snapshot, range, null, Collections.singletonList("id"))
                            .get(0);
            messages.add(writePlannedRows(table, plan, "id", "range-sort"));
        }
        commitGlobalIndex(
                table, partition, globalIndexFile("late-right-endpoint", new Range(7, 8)));
        commitGlobalIndex(table, partition, globalIndexFile("late-after", new Range(9, 9)));
        messages.replaceAll(
                message -> ((CommitMessageImpl) message).withCheckFromSnapshot(snapshot.id()));
        try (TableCommitImpl commit = table.newCommit("range-sort")) {
            commit.dataEvolutionRangeSortCheck().commit(messages);
        }
        assertThat(liveGlobalIndexFileNames(table))
                .containsExactly("before", "in-gap", "late-after");
        assertThat(normalFileRowRanges(table))
                .containsExactly(
                        new Range(0, 1),
                        new Range(4, 5),
                        new Range(8, 9),
                        new Range(10, 11),
                        new Range(12, 13));
    }

    @Test
    public void testMaterializeRangeCoveredBySpanningBlobFile() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        writeBlobRange(table, 5L, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114);
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(5, 9), 6)));

        Map<Range, List<DataFileMeta>> filesBefore = normalFilesByRange(table);
        materializeDeletionVectors(table);

        table = getTableDefault();
        Map<Range, List<DataFileMeta>> filesAfter = normalFilesByRange(table);
        assertThat(filesAfter.keySet())
                .containsExactlyInAnyOrder(new Range(0, 4), new Range(15, 23));
        assertThat(fileNames(filesAfter.get(new Range(0, 4))))
                .isEqualTo(fileNames(filesBefore.get(new Range(0, 4))));

        List<String> expectedRows = new ArrayList<>();
        for (int rowId = 0; rowId < 15; rowId++) {
            if (rowId != 6) {
                expectedRows.add(
                        rowId
                                + "|name-"
                                + rowId
                                + "|base-"
                                + rowId
                                + "|"
                                + (rowId < 5 ? rowId : rowId + 100));
            }
        }
        assertThat(readRows(table.newReadBuilder())).containsExactlyElementsOf(expectedRows);
        assertThat(liveDeletionVectorDataFileNames(table)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"json", "parquet"})
    public void testMaterializeRangeCoveredBySpanningVectorFile(String format) throws Exception {
        FileStoreTable table = createVectorTable(format);
        writeVectorRows(table, 0, 3);
        writeVectorRows(table, 3, 6);
        writeVectorRows(table, 6, 9);
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 2), 2)));
        // Seed a spanning dedicated file through the same low-level write as the blob test.
        writeVectorRange(table, 1, vector(101), vector(102), vector(103), null);

        List<DataFileMeta> before = currentDataFiles(table, BinaryRow.EMPTY_ROW);
        assertThat(normalFileRowRanges(before))
                .containsExactly(new Range(0, 2), new Range(3, 5), new Range(6, 8));
        assertThat(vectorFileRowRanges(before))
                .containsExactly(
                        new Range(0, 2), new Range(1, 4), new Range(3, 5), new Range(6, 8));
        List<DataFileMeta> untouched =
                before.stream()
                        .filter(file -> file.nonNullFirstRowId() == 6)
                        .collect(Collectors.toList());
        assertThat(untouched).hasSize(2);
        assertThat(liveDeletionVectorDataFileNames(table)).hasSize(1);
        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> messages = prepareMaterializeDeletionVectors(table, snapshot, 1);
        // The index arrives after preparation, so the commit must invalidate it.
        commitGlobalIndex(
                table, BinaryRow.EMPTY_ROW, globalIndexFile("late-index", new Range(0, 8)));
        assertThat(liveGlobalIndexFileNames(table)).containsExactly("late-index");
        commitMaterializeDeletionVectors(table, snapshot, messages, "test-materialize-vector");

        List<DataFileMeta> after = currentDataFiles(table, BinaryRow.EMPTY_ROW);
        assertThat(normalFileRowRanges(after)).containsExactly(new Range(6, 8), new Range(9, 13));
        assertThat(vectorFileRowRanges(after)).containsExactly(new Range(6, 8), new Range(9, 13));
        assertThat(fileNames(after)).containsAll(fileNames(untouched));
        List<String> replacedFiles =
                before.stream()
                        .filter(file -> !untouched.contains(file))
                        .map(DataFileMeta::fileName)
                        .collect(Collectors.toList());
        assertThat(fileNames(after)).doesNotContainAnyElementsOf(replacedFiles);
        assertThat(liveDeletionVectorIndexFileNames(table)).isEmpty();
        assertThat(liveGlobalIndexFileNames(table)).isEmpty();
        assertThat(readVectorRowsWithRowIds(table))
                .containsExactlyInAnyOrder(
                        "0|9|[0.0, 0.5]",
                        "1|10|[101.0, 101.5]",
                        "3|11|[103.0, 103.5]",
                        "4|12|null",
                        "5|13|[5.0, 5.5]",
                        "6|6|[6.0, 6.5]",
                        "7|7|[7.0, 7.5]",
                        "8|8|[8.0, 8.5]");
    }

    @Test
    public void testMaterializeDeletionVectorsWithRollingVectorFiles() throws Exception {
        FileStoreTable table = createVectorTable("parquet");
        writeVectorRows(table, 0, 2004);
        Range originalRange = new Range(0, 2003);
        long[] deleted = {0, 1000, 2003};
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(originalRange, deleted)));
        List<DataFileMeta> before = currentDataFiles(table, BinaryRow.EMPTY_ROW);
        assertThat(vectorFileRowRanges(before)).containsExactly(originalRange);

        materializeDeletionVectors(
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.VECTOR_TARGET_FILE_SIZE.key(), "1 b")));

        List<DataFileMeta> after = currentDataFiles(table, BinaryRow.EMPTY_ROW);
        assertThat(normalFileRowRanges(after)).containsExactly(new Range(2004, 4004));
        assertThat(vectorFileRowRanges(after))
                .containsExactly(
                        new Range(2004, 3003), new Range(3004, 4003), new Range(4004, 4004));
        assertThat(fileNames(after)).doesNotContainAnyElementsOf(fileNames(before));
        assertThat(liveDeletionVectorIndexFileNames(table)).isEmpty();
        List<String> expected = new ArrayList<>();
        long nextRowId = 2004;
        for (int id = 0; id < 2004; id++) {
            if (!isDeleted(id, deleted)) {
                expected.add(
                        id + "|" + nextRowId++ + "|" + Arrays.toString(vector(id).toFloatArray()));
            }
        }
        assertThat(readVectorRowsWithRowIds(table)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testMaterializeFullyDeletedVectorRange() throws Exception {
        FileStoreTable table = createVectorTable("parquet");
        writeVectorRows(table, 0, 3);
        writeVectorRows(table, 3, 6);
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 2), 0, 1, 2)));
        List<DataFileMeta> before = currentDataFiles(table, BinaryRow.EMPTY_ROW);
        assertThat(vectorFileRowRanges(before)).containsExactly(new Range(0, 2), new Range(3, 5));

        materializeDeletionVectors(table);

        assertThat(currentDataFiles(table, BinaryRow.EMPTY_ROW))
                .containsExactlyInAnyOrderElementsOf(
                        before.stream()
                                .filter(file -> file.nonNullFirstRowId() == 3)
                                .collect(Collectors.toList()));
        assertThat(table.latestSnapshot().get().nextRowId()).isEqualTo(6L);
        assertThat(liveDeletionVectorIndexFileNames(table)).isEmpty();
        assertThat(readVectorRowsWithRowIds(table))
                .containsExactlyInAnyOrder("3|3|[3.0, 3.5]", "4|4|[4.0, 4.5]", "5|5|[5.0, 5.5]");
    }

    @Test
    public void testStaleMaterializeRejectedAfterConcurrentVectorUpdate() throws Exception {
        FileStoreTable table = createVectorTable("parquet");
        writeVectorRows(table, 0, 3);
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 2), 1)));
        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> messages = prepareMaterializeDeletionVectors(table, snapshot, null);

        writeVectorRange(table, 1, vector(101), vector(102));
        long updateSnapshotId = table.latestSnapshot().get().id();
        assertThatThrownBy(
                        () ->
                                commitMaterializeDeletionVectors(
                                        table, snapshot, messages, "test-stale-vector"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("dedicated file")
                .hasMessageContaining("is not covered by one data file range");

        assertThat(table.latestSnapshot().get().id()).isEqualTo(updateSnapshotId);
        assertThat(liveDeletionVectorDataFileNames(table)).hasSize(1);
        assertThat(readVectorRowsWithRowIds(table))
                .containsExactlyInAnyOrder("0|0|[0.0, 0.5]", "2|2|[102.0, 102.5]");
    }

    @Test
    public void testBlobCompactKeepsDeletionVectors() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeBaseRows(table);
        commitDeletionVectors(table, DEFAULT_DV_SPECS);

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        compactDataEvolutionTable(getTableDefault().copy(dynamicOptions), true);

        table = getTableDefault();
        assertRowsAndProjections(table, "base");
        assertFirstBlobFileRowRanges(table, Arrays.asList(new Range(0, 4), new Range(5, 9)), 3);
        assertDeletionFileRanges(
                planDataSplit(table, FULL_RANGE),
                new Range(0, 4),
                new Range(5, 9),
                new Range(10, 14));
    }

    private FileStoreTable createPartitionedReassignTable(String tableName, boolean dedicated)
            throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("pt", DataTypes.STRING());
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        if (dedicated) {
            schemaBuilder.column("f2", DataTypes.BLOB());
            schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
            schemaBuilder.option(CoreOptions.FILE_COMPRESSION.key(), "none");
        }
        schemaBuilder.partitionKeys("pt");
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        catalog.createTable(identifier(tableName), schemaBuilder.build(), false);
        return getTable(identifier(tableName));
    }

    private void writePartitionRows(FileStoreTable table, String partition, int... values)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int value : values) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(partition),
                                value,
                                BinaryString.fromString("base-" + value)));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void writeDedicatedPartitionRows(FileStoreTable table, String partition, int... values)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int value : values) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(partition),
                                value,
                                BinaryString.fromString("base-" + value),
                                new BlobData(new byte[] {(byte) value})));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void writePartialStrings(
            FileStoreTable table, String partition, long firstRowId, int... values)
            throws Exception {
        RowType writeType = table.rowType().project(Arrays.asList("pt", "f1"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(writeType);
                BatchTableCommit commit = builder.newCommit()) {
            for (int value : values) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(partition),
                                BinaryString.fromString("updated-" + value)));
            }
            List<CommitMessage> messages = write.prepareCommit();
            setFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private static BinaryRow partition(FileStoreTable table, String value) {
        return new InternalRowSerializer(table.schema().logicalPartitionType())
                .toBinaryRow(GenericRow.of(BinaryString.fromString(value)));
    }

    private static List<String> readPartitionedRowsWithRowIds(FileStoreTable table)
            throws IOException {
        RowType readType = SpecialFields.rowTypeWithRowId(table.rowType());
        int rowIdIndex = table.rowType().getFieldCount();
        boolean withBlob = rowIdIndex == 4;
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(readType);
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        String value = row.getString(0) + "|" + row.getInt(1);
                        if (withBlob) {
                            value +=
                                    "|"
                                            + row.getString(2)
                                            + "|"
                                            + (row.getBlob(3).toData()[0] & 0xFF);
                        }
                        rows.add(value + "|" + row.getLong(rowIdIndex));
                    });
        }
        rows.sort(
                Comparator.comparingLong(
                        row -> Long.parseLong(row.substring(row.lastIndexOf('|') + 1))));
        return rows;
    }

    private static List<String> readPartitionedRows(FileStoreTable table) throws IOException {
        ReadBuilder readBuilder = table.newReadBuilder();
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row ->
                            rows.add(
                                    row.getString(0)
                                            + "|"
                                            + row.getInt(1)
                                            + "|"
                                            + row.getString(2)));
        }
        return rows;
    }

    private FileStoreTable createVectorTable(String format) throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("embedding", DataTypes.VECTOR(VECTOR_DIM, DataTypes.FLOAT()))
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.VECTOR_FILE_FORMAT.key(), format)
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .build(),
                false);
        return getTableDefault();
    }

    private void writeVectorRows(FileStoreTable table, int from, int toExclusive) throws Exception {
        write(
                table,
                IntStream.range(from, toExclusive)
                        .mapToObj(id -> GenericRow.of(id, vector(id)))
                        .toArray(InternalRow[]::new));
    }

    private void writeVectorRange(FileStoreTable table, long firstRowId, BinaryVector... vectors)
            throws Exception {
        RowType writeType = table.rowType().project(Collections.singletonList("embedding"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(writeType);
                BatchTableCommit commit = builder.newCommit()) {
            for (BinaryVector vector : vectors) {
                write.write(GenericRow.of(vector));
            }
            List<CommitMessage> messages = write.prepareCommit();
            setFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private static BinaryVector vector(int id) {
        return BinaryVector.fromPrimitiveArray(new float[] {id, id + 0.5F});
    }

    private static List<Range> vectorFileRowRanges(List<DataFileMeta> files) {
        return fileRanges(
                files.stream()
                        .filter(file -> isVectorStoreFile(file.fileName()))
                        .collect(Collectors.toList()));
    }

    private static List<String> readVectorRowsWithRowIds(FileStoreTable table) throws IOException {
        ReadBuilder builder =
                table.newReadBuilder()
                        .withReadType(SpecialFields.rowTypeWithRowId(table.rowType()));
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row ->
                            rows.add(
                                    row.getInt(0)
                                            + "|"
                                            + row.getLong(2)
                                            + "|"
                                            + (row.isNullAt(1)
                                                    ? null
                                                    : Arrays.toString(
                                                            row.getVector(1).toFloatArray()))));
        }
        return rows;
    }

    private static Map<String, Range> relativeFileRanges(
            FileStoreTable table, BinaryRow partition) {
        List<DataFileMeta> dataFiles = currentDataFiles(table, partition);
        RangeHelper<DataFileMeta> rangeHelper = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        Map<String, Range> result = new HashMap<>();
        for (List<DataFileMeta> group : rangeHelper.mergeOverlappingRanges(dataFiles)) {
            Range anchorRange = retrieveAnchorFile(group, file -> file).nonNullRowIdRange();
            for (DataFileMeta file : group) {
                Range range = file.nonNullRowIdRange();
                result.put(
                        file.fileName(),
                        new Range(range.from - anchorRange.from, range.to - anchorRange.from));
            }
        }
        return result;
    }

    private static List<DataFileMeta> currentDataFiles(FileStoreTable table, BinaryRow partition) {
        return table.store().newScan().plan().files().stream()
                .filter(entry -> entry.partition().equals(partition))
                .map(ManifestEntry::file)
                .collect(Collectors.toList());
    }

    @Override
    protected Schema schemaDefault() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.STRING());
        schemaBuilder.column("f3", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        return schemaBuilder.build();
    }

    private void writeBaseRows(FileStoreTable table) throws Exception {
        for (int batch = 0; batch < 3; batch++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int rowId = batch * 5; rowId < batch * 5 + 5; rowId++) {
                    write.write(
                            GenericRow.of(
                                    rowId,
                                    BinaryString.fromString("name-" + rowId),
                                    BinaryString.fromString("base-" + rowId),
                                    new BlobData(new byte[] {(byte) rowId})));
                }
                commit.commit(write.prepareCommit());
            }
        }
    }

    private void writeBlobRange(FileStoreTable table, long firstRowId, int... values)
            throws Exception {
        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        table = table.copy(dynamicOptions);
        RowType writeType = table.rowType().project(Collections.singletonList("f3"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(writeType);
                BatchTableCommit commit = builder.newCommit()) {
            for (int value : values) {
                write.write(GenericRow.of(new BlobData(new byte[] {(byte) value})));
            }
            List<CommitMessage> messages = write.prepareCommit();
            assertThat(
                            messages.stream()
                                    .flatMap(
                                            message ->
                                                    ((CommitMessageImpl) message)
                                                            .newFilesIncrement().newFiles()
                                                                    .stream()))
                    .hasSize(1);
            setFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private void writeRowsWithLargeFirstRange(FileStoreTable table) throws Exception {
        for (int batch = 0; batch < 3; batch++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int rowId = batch * 5; rowId < batch * 5 + 5; rowId++) {
                    write.write(
                            GenericRow.of(
                                    rowId,
                                    BinaryString.fromString(
                                            batch == 0 ? largeString(rowId) : "name-" + rowId),
                                    BinaryString.fromString("base-" + rowId),
                                    new BlobData(new byte[] {(byte) rowId})));
                }
                commit.commit(write.prepareCommit());
            }
        }
    }

    private static String largeString(int rowId) {
        StringBuilder builder = new StringBuilder(32 * 1024);
        long value = rowId + 17L;
        for (int i = 0; i < 32 * 1024; i++) {
            value = value * 1103515245 + 12345;
            builder.append((char) ('a' + ((value >>> 16) % 26)));
        }
        return builder.toString();
    }

    private void updateStructuredColumn(FileStoreTable table) throws Exception {
        RowType writeType = table.rowType().project(Collections.singletonList("f2"));
        for (int batch = 0; batch < 3; batch++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite().withWriteType(writeType);
                    BatchTableCommit commit = builder.newCommit()) {
                long firstRowId = batch * 5L;
                for (int rowId = batch * 5; rowId < batch * 5 + 5; rowId++) {
                    write.write(GenericRow.of(BinaryString.fromString("updated-" + rowId)));
                }
                List<CommitMessage> commitables = write.prepareCommit();
                setFirstRowId(commitables, firstRowId);
                commit.commit(commitables);
            }
        }
    }

    private void compactDataEvolutionTable(FileStoreTable table, boolean compactBlob)
            throws Exception {
        commit(table, prepareDataEvolutionCompaction(table, compactBlob));
    }

    private List<CommitMessage> prepareDataEvolutionCompaction(
            FileStoreTable table, boolean compactBlob) throws Exception {
        Snapshot snapshot = table.latestSnapshot().get();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(table, compactBlob, false, snapshot);
        List<CommitMessage> commitMessages = new ArrayList<>();
        try {
            while (true) {
                for (DataEvolutionCompactTask task : coordinator.plan()) {
                    commitMessages.add(task.doCompact(table, "test-compact"));
                }
            }
        } catch (EndOfScanException ignored) {
        }
        assertThat(commitMessages).isNotEmpty();

        commitMessages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot)
                        .prepare(commitMessages));
        return commitMessages;
    }

    private List<CommitMessage> prepareCompactionMessages(
            FileStoreTable table, Snapshot snapshot, List<DataEvolutionCompactTask> tasks)
            throws Exception {
        List<CommitMessage> messages = new ArrayList<>();
        for (DataEvolutionCompactTask task : tasks) {
            messages.add(task.doCompact(table, "test-stale-compact"));
        }
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot).prepare(messages));
        return messages;
    }

    private void materializeDeletionVectors(FileStoreTable table) throws Exception {
        materializeDeletionVectors(table, null);
    }

    private void materializeDeletionVectors(FileStoreTable table, Integer deletionFilesPerBatch)
            throws Exception {
        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> commitMessages =
                prepareMaterializeDeletionVectors(table, snapshot, deletionFilesPerBatch);
        commitMaterializeDeletionVectors(table, snapshot, commitMessages, "test-materialize-dv");
    }

    private List<CommitMessage> prepareMaterializeDeletionVectors(
            FileStoreTable table, Snapshot snapshot, Integer deletionFilesPerBatch)
            throws Exception {
        DataEvolutionDeletionVectorMaterializeCoordinator coordinator =
                deletionFilesPerBatch == null
                        ? new DataEvolutionDeletionVectorMaterializeCoordinator(
                                table, null, snapshot)
                        : new DataEvolutionDeletionVectorMaterializeCoordinator(
                                table, null, snapshot, deletionFilesPerBatch);
        List<CommitMessage> commitMessages = new ArrayList<>();
        try {
            while (true) {
                for (DataEvolutionCompactTask task : coordinator.plan()) {
                    assertThat(task.type())
                            .isEqualTo(DataEvolutionCompactTask.TaskType.MATERIALIZE_DELETION);
                    commitMessages.add(task.doCompact(table, "test-materialize-dv"));
                }
            }
        } catch (EndOfScanException ignored) {
        }
        assertThat(commitMessages).isNotEmpty();
        commitMessages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot)
                        .prepare(commitMessages));
        return commitMessages;
    }

    private void commitMaterializeDeletionVectors(
            FileStoreTable table,
            Snapshot snapshot,
            List<CommitMessage> commitMessages,
            String commitUser)
            throws Exception {
        try (TableCommitImpl commit = table.newCommit(commitUser)) {
            List<CommitMessage> checkedMessages =
                    commitMessages.stream()
                            .map(
                                    message ->
                                            ((CommitMessageImpl) message)
                                                    .withCheckFromSnapshot(snapshot.id()))
                            .collect(Collectors.toList());
            commit.materializeDvRowIdCheck().commit(checkedMessages);
        }
    }

    private void commitGlobalIndex(
            FileStoreTable table, BinaryRow partition, IndexFileMeta indexFile) throws Exception {
        commit(
                table,
                Collections.singletonList(
                        new CommitMessageImpl(
                                partition,
                                UNAWARE_BUCKET,
                                null,
                                DataIncrement.indexIncrement(Collections.singletonList(indexFile)),
                                CompactIncrement.emptyIncrement())));
    }

    private static IndexFileMeta globalIndexFile(String fileName, Range rowRange) {
        return new IndexFileMeta(
                "test-global-index",
                fileName,
                1,
                rowRange.count(),
                new GlobalIndexMeta(rowRange.from, rowRange.to, 0, null, null),
                null);
    }

    private static CommitMessage indexCompactMessage(
            BinaryRow partition, IndexFileMeta before, IndexFileMeta after) {
        return new CommitMessageImpl(
                partition,
                UNAWARE_BUCKET,
                null,
                DataIncrement.emptyIncrement(),
                new CompactIncrement(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonList(after),
                        Collections.singletonList(before)));
    }

    private static List<String> liveGlobalIndexFileNames(FileStoreTable table) {
        return table.store().newIndexFileHandler().scanEntries().stream()
                .filter(entry -> entry.indexFile().globalIndexMeta() != null)
                .map(entry -> entry.indexFile().fileName())
                .sorted()
                .collect(Collectors.toList());
    }

    private void commitDeletionVectors(FileStoreTable table, List<DvSpec> deletionVectorSpecs)
            throws Exception {
        commitDeletionVectors(table, BinaryRow.EMPTY_ROW, deletionVectorSpecs);
    }

    private void commitDeletionVectors(
            FileStoreTable table, BinaryRow partition, List<DvSpec> deletionVectorSpecs)
            throws Exception {
        commit(
                table,
                Collections.singletonList(
                        prepareDeletionVectors(table, partition, deletionVectorSpecs)));
    }

    private CommitMessage prepareDeletionVectors(
            FileStoreTable table, BinaryRow partition, List<DvSpec> deletionVectorSpecs) {
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        table.store().newIndexFileHandler(),
                        table.latestSnapshot().get(),
                        partition);
        Map<Range, String> anchorFiles = anchorFilesByRange(table, partition);

        for (DvSpec spec : deletionVectorSpecs) {
            DeletionVector deletionVector =
                    table.coreOptions().deletionVectorBitmap64()
                            ? new Bitmap64DeletionVector()
                            : new BitmapDeletionVector();
            for (long rowId : spec.deletedRowIds) {
                deletionVector.delete(rowId - spec.range.from);
            }
            maintainer.notifyNewDeletionVector(anchorFiles.get(spec.range), deletionVector);
        }

        List<IndexFileMeta> newIndexFiles = new ArrayList<>();
        List<IndexFileMeta> deletedIndexFiles = new ArrayList<>();
        for (IndexManifestEntry entry : maintainer.persist()) {
            if (entry.kind() == FileKind.ADD) {
                newIndexFiles.add(entry.indexFile());
            } else if (entry.kind() == FileKind.DELETE) {
                deletedIndexFiles.add(entry.indexFile());
            }
        }

        return new CommitMessageImpl(
                partition,
                UNAWARE_BUCKET,
                null,
                new DataIncrement(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        newIndexFiles,
                        deletedIndexFiles),
                CompactIncrement.emptyIncrement());
    }

    private static void commit(FileStoreTable table, List<CommitMessage> commitMessages)
            throws Exception {
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(commitMessages);
        }
    }

    private Map<Range, String> anchorFilesByRange(FileStoreTable table) {
        return anchorFilesByRange(table, BinaryRow.EMPTY_ROW);
    }

    private Map<Range, String> anchorFilesByRange(FileStoreTable table, BinaryRow partition) {
        List<DataFileMeta> dataFiles = currentDataFiles(table, partition);
        RangeHelper<DataFileMeta> rangeHelper = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        Map<Range, String> result = new HashMap<>();
        for (List<DataFileMeta> group : rangeHelper.mergeOverlappingRanges(dataFiles)) {
            DataFileMeta anchor = retrieveAnchorFile(group, file -> file);
            result.put(anchor.nonNullRowIdRange(), anchor.fileName());
        }
        return result;
    }

    private static void assertReadMatrix(FileStoreTable table, String structuredValuePrefix)
            throws Exception {
        assertRowsAndProjections(table, structuredValuePrefix);

        DataSplit fullRangeSplit = planDataSplit(table, FULL_RANGE);
        assertDeletionFileRanges(
                fullRangeSplit, new Range(0, 4), new Range(5, 9), new Range(10, 14));
        assertThat(fullRangeSplit.mergedRowCount()).hasValue(10L);
        assertThat(planDataSplit(table, FIRST_RANGE).mergedRowCount()).hasValue(3L);
    }

    private static void assertRowsAndProjections(FileStoreTable table, String structuredValuePrefix)
            throws Exception {
        List<String> expectedRows = expectedRows(structuredValuePrefix, FULL_RANGE);
        List<String> expectedFirstRangeRows = expectedRows(structuredValuePrefix, FIRST_RANGE);
        List<String> expectedProjectedStrings =
                expectedProjectedStrings(structuredValuePrefix, FULL_RANGE);
        List<Integer> expectedBlobValues = expectedBlobValues(FULL_RANGE);

        assertThat(readRows(table.newReadBuilder())).containsExactlyElementsOf(expectedRows);
        assertThat(
                        readRows(
                                table.newReadBuilder()
                                        .withRowRanges(Collections.singletonList(FULL_RANGE))))
                .containsExactlyElementsOf(expectedRows);
        assertThat(
                        readRows(
                                table.newReadBuilder()
                                        .withRowRanges(Collections.singletonList(FIRST_RANGE))))
                .containsExactlyElementsOf(expectedFirstRangeRows);
        assertThat(
                        readRows(
                                table.newReadBuilder()
                                        .withRowRanges(Collections.singletonList(new Range(4, 4)))))
                .isEmpty();
        assertThat(
                        readRows(
                                table.newReadBuilder()
                                        .withRowRanges(Collections.singletonList(new Range(7, 7)))))
                .containsExactly(expectedRow(structuredValuePrefix, 7));

        assertThat(readProjectedStrings(table.newReadBuilder().withProjection(new int[] {2})))
                .containsExactlyElementsOf(expectedProjectedStrings);
        assertThat(
                        readProjectedStrings(
                                table.newReadBuilder()
                                        .withProjection(new int[] {2})
                                        .withRowRanges(Collections.singletonList(FULL_RANGE))))
                .containsExactlyElementsOf(expectedProjectedStrings);
        assertThat(readProjectedBlobValues(table.newReadBuilder().withProjection(new int[] {3})))
                .containsExactlyElementsOf(expectedBlobValues);
        assertThat(
                        readProjectedBlobValues(
                                table.newReadBuilder()
                                        .withProjection(new int[] {3})
                                        .withRowRanges(Collections.singletonList(FULL_RANGE))))
                .containsExactlyElementsOf(expectedBlobValues);
    }

    private static void assertDeletionFileRanges(DataSplit split, Range... expectedRanges) {
        if (!split.deletionFiles().isPresent()) {
            assertThat(expectedRanges).isEmpty();
            return;
        }

        List<DeletionFile> deletionFiles = split.deletionFiles().get();
        assertThat(deletionFiles).hasSize(split.dataFiles().size());

        Map<Range, DeletionFile> actual = new HashMap<>();
        RangeHelper<DataFileMeta> rangeHelper = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        for (List<DataFileMeta> group : rangeHelper.mergeOverlappingRanges(split.dataFiles())) {
            DataFileMeta anchor = retrieveAnchorFile(group, file -> file);
            DeletionFile deletionFile = deletionFiles.get(split.dataFiles().indexOf(anchor));
            if (deletionFile != null) {
                actual.put(anchor.nonNullRowIdRange(), deletionFile);
            }
        }

        assertThat(deletionFiles.stream().filter(file -> file != null).count())
                .isEqualTo((long) expectedRanges.length);
        assertThat(actual.keySet()).containsExactlyInAnyOrder(expectedRanges);
    }

    private static List<String> expectedRows(String structuredValuePrefix, Range range) {
        List<String> rows = new ArrayList<>();
        for (int rowId = (int) range.from; rowId <= range.to; rowId++) {
            if (!isDeletedByDefaultDv(rowId)) {
                rows.add(expectedRow(structuredValuePrefix, rowId));
            }
        }
        return rows;
    }

    private static List<String> expectedRowsExcluding(
            String structuredValuePrefix, Range range, long... deletedRowIds) {
        List<String> rows = new ArrayList<>();
        for (int rowId = (int) range.from; rowId <= range.to; rowId++) {
            if (!isDeleted(rowId, deletedRowIds)) {
                rows.add(expectedRow(structuredValuePrefix, rowId));
            }
        }
        return rows;
    }

    private static List<String> expectedProjectedStrings(
            String structuredValuePrefix, Range range) {
        List<String> rows = new ArrayList<>();
        for (int rowId = (int) range.from; rowId <= range.to; rowId++) {
            if (!isDeletedByDefaultDv(rowId)) {
                rows.add(structuredValuePrefix + "-" + rowId);
            }
        }
        return rows;
    }

    private static List<Integer> expectedBlobValues(Range range) {
        List<Integer> rows = new ArrayList<>();
        for (int rowId = (int) range.from; rowId <= range.to; rowId++) {
            if (!isDeletedByDefaultDv(rowId)) {
                rows.add(rowId);
            }
        }
        return rows;
    }

    private static boolean isDeletedByDefaultDv(int rowId) {
        for (DvSpec spec : DEFAULT_DV_SPECS) {
            for (long deletedRowId : spec.deletedRowIds) {
                if (deletedRowId == rowId) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isDeleted(int rowId, long... deletedRowIds) {
        for (long deletedRowId : deletedRowIds) {
            if (deletedRowId == rowId) {
                return true;
            }
        }
        return false;
    }

    private static String expectedRow(String structuredValuePrefix, int rowId) {
        return rowId + "|name-" + rowId + "|" + structuredValuePrefix + "-" + rowId + "|" + rowId;
    }

    private static void assertBaseFileLayout(FileStoreTable table) {
        assertRegularFileRowRanges(
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList()),
                Arrays.asList(new Range(0, 4), new Range(5, 9), new Range(10, 14)));
        assertFirstBlobFileRowRanges(
                table, Arrays.asList(new Range(0, 0), new Range(1, 1), new Range(2, 2)), 15);
    }

    private static DataSplit planDataSplit(FileStoreTable table, Range range) {
        ReadBuilder readBuilder =
                table.newReadBuilder().withRowRanges(Collections.singletonList(range));
        TableScan.Plan plan = readBuilder.newScan().plan();
        assertThat(plan.splits()).hasSize(1);
        return toDataSplit(plan.splits().get(0));
    }

    private static List<String> liveDeletionVectorDataFileNames(FileStoreTable table) {
        List<String> result = new ArrayList<>();
        for (IndexManifestEntry entry :
                table.store()
                        .newIndexFileHandler()
                        .scan(table.latestSnapshot().get(), DELETION_VECTORS_INDEX)) {
            Map<String, DeletionVectorMeta> dvRanges = entry.indexFile().dvRanges();
            if (dvRanges != null) {
                for (DeletionVectorMeta meta : dvRanges.values()) {
                    result.add(meta.dataFileName());
                }
            }
        }
        Collections.sort(result);
        return result;
    }

    private static List<String> liveDeletionVectorIndexFileNames(FileStoreTable table) {
        List<String> result = new ArrayList<>();
        for (IndexManifestEntry entry :
                table.store()
                        .newIndexFileHandler()
                        .scan(table.latestSnapshot().get(), DELETION_VECTORS_INDEX)) {
            result.add(entry.indexFile().fileName());
        }
        Collections.sort(result);
        return result;
    }

    private static List<String> readRows(ReadBuilder readBuilder, TableScan.Plan plan)
            throws IOException {
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> rows.add(formatRow(row)));
        }
        rows.sort(Comparator.comparingInt(DataEvolutionDeletionVectorTest::rowId));
        return rows;
    }

    private static List<String> readRows(ReadBuilder readBuilder) throws IOException {
        return readRows(readBuilder, readBuilder.newScan().plan());
    }

    private static List<Integer> readF0Values(ReadBuilder readBuilder) throws IOException {
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> values.add(row.getInt(0)));
        }
        Collections.sort(values);
        return values;
    }

    private static List<String> readProjectedStrings(ReadBuilder readBuilder) throws IOException {
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> rows.add(row.getString(0).toString()));
        }
        rows.sort(Comparator.comparingInt(DataEvolutionDeletionVectorTest::projectedRowId));
        return rows;
    }

    private static List<Integer> readProjectedBlobValues(ReadBuilder readBuilder)
            throws IOException {
        List<Integer> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> rows.add(row.getBlob(0).toData()[0] & 0xFF));
        }
        Collections.sort(rows);
        return rows;
    }

    private static int rowId(String row) {
        return Integer.parseInt(row.substring(0, row.indexOf('|')));
    }

    private static int projectedRowId(String row) {
        return Integer.parseInt(row.substring(row.lastIndexOf('-') + 1));
    }

    private static String formatRow(InternalRow row) {
        return row.getInt(0)
                + "|"
                + row.getString(1)
                + "|"
                + row.getString(2)
                + "|"
                + (row.getBlob(3).toData()[0] & 0xFF);
    }

    private static DataSplit toDataSplit(Split split) {
        if (split instanceof IndexedSplit) {
            return ((IndexedSplit) split).dataSplit();
        }
        return (DataSplit) split;
    }

    private static void assertRegularFileRowRanges(
            List<DataFileMeta> dataFiles, List<Range> expected) {
        assertThat(normalFileRowRanges(dataFiles)).isEqualTo(expected);
    }

    private static List<Range> normalFileRowRanges(FileStoreTable table) {
        return normalFileRowRanges(
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList()));
    }

    private static Map<Range, List<DataFileMeta>> normalFilesByRange(FileStoreTable table) {
        List<DataFileMeta> normalFiles =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .filter(DataEvolutionDeletionVectorTest::isNormalFile)
                        .collect(Collectors.toList());
        RangeHelper<DataFileMeta> rangeHelper = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        Map<Range, List<DataFileMeta>> result = new HashMap<>();
        for (List<DataFileMeta> group : rangeHelper.mergeOverlappingRanges(normalFiles)) {
            DataFileMeta anchor = retrieveAnchorFile(group, file -> file);
            result.put(anchor.nonNullRowIdRange(), group);
        }
        return result;
    }

    private static List<Range> normalFileRowRanges(List<DataFileMeta> dataFiles) {
        return dataFiles.stream()
                .filter(DataEvolutionDeletionVectorTest::isNormalFile)
                .map(DataFileMeta::nonNullRowIdRange)
                .sorted(Comparator.comparingLong(range -> range.from))
                .collect(Collectors.toList());
    }

    private static List<Range> fileRanges(List<DataFileMeta> dataFiles) {
        return dataFiles.stream()
                .map(DataFileMeta::nonNullRowIdRange)
                .sorted(Comparator.comparingLong(range -> range.from))
                .collect(Collectors.toList());
    }

    private static long fileWeight(List<DataFileMeta> files) {
        return estimatedFileWeight(files, 1D);
    }

    private static List<String> fileNames(List<DataFileMeta> files) {
        return files.stream().map(DataFileMeta::fileName).sorted().collect(Collectors.toList());
    }

    private static long estimatedFileWeight(List<DataFileMeta> files, double remainingRatio) {
        long weight = 0L;
        for (DataFileMeta file : files) {
            weight += Math.max((long) Math.ceil(file.fileSize() * remainingRatio), 1L);
        }
        return weight;
    }

    private static void assertFirstBlobFileRowRanges(
            FileStoreTable table, List<Range> expectedFirstRanges, int expectedCount) {
        List<Range> actual = blobFileRowRanges(table);
        assertThat(actual).hasSize(expectedCount);
        assertThat(actual.subList(0, expectedFirstRanges.size())).isEqualTo(expectedFirstRanges);
    }

    @Test
    public void testSingleBlobFileDvCompactionReclaimsStorageWithNullPlaceholders()
            throws Exception {
        String tableName = "single_blob_dv_reclaim";
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "128 MB");
        int blobPayloadSize = 64 * 1024;
        writeLargeBlobRows(table, 10, blobPayloadSize);

        List<DataFileMeta> initialNormalFiles = normalFiles(table);
        List<DataFileMeta> initialBlobFiles = blobFiles(table);
        assertThat(initialNormalFiles).hasSize(1);
        assertThat(initialBlobFiles).hasSize(1);
        long initialBlobSize = initialBlobFiles.get(0).fileSize();
        assertThat(initialBlobSize).isGreaterThan(10L * blobPayloadSize);
        assertThat(initialBlobFiles.get(0).deleteRowCount()).contains(0L);

        // Delete 4 out of 10 rows (40% >= 30%): triggers single-file blob compaction even when the
        // file already exceeds blob.target-file-size.
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 9), 1, 3, 5, 8)));

        Map<String, String> compactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");
        compactDataEvolutionTable(table.copy(compactOptions), true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        assertThat(fileNames(normalFiles(table))).isEqualTo(fileNames(initialNormalFiles));
        List<DataFileMeta> afterFirstBlobs = blobFiles(table);
        assertThat(afterFirstBlobs).hasSize(1);
        DataFileMeta firstCompactedBlob = afterFirstBlobs.get(0);
        assertThat(firstCompactedBlob.fileName()).isNotEqualTo(initialBlobFiles.get(0).fileName());
        assertThat(firstCompactedBlob.nonNullRowIdRange()).isEqualTo(new Range(0, 9));
        assertThat(firstCompactedBlob.deleteRowCount()).contains(4L);
        assertThat(firstCompactedBlob.fileSize())
                .isLessThan(initialBlobSize - 3L * blobPayloadSize);

        BlobFileMeta firstBlobMeta = readBlobFileMeta(table, firstCompactedBlob);
        for (int pos = 0; pos < 10; pos++) {
            boolean deleted = pos == 1 || pos == 3 || pos == 5 || pos == 8;
            assertThat(firstBlobMeta.isNull(pos)).isEqualTo(deleted);
            assertThat(firstBlobMeta.isPlaceHolder(pos)).isFalse();
        }
        assertLargeBlobRowsWithRowIds(table, 10, blobPayloadSize, 1, 3, 5, 8);
        assertDeletionFileRanges(planDataSplit(table, new Range(0, 9)), new Range(0, 9));

        // Second compaction plan on the same snapshot must produce zero tasks (no infinite loop).
        assertThat(planAllCompactionTasks(table, true)).isEmpty();

        // Delete 2 more rows out of 6 remaining live rows (33.3% >= 30%, even though 2/10 < 30%).
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 9), 1, 3, 5, 8, 0, 9)));
        compactDataEvolutionTable(table, true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        List<DataFileMeta> afterSecondBlobs = blobFiles(table);
        assertThat(afterSecondBlobs).hasSize(1);
        DataFileMeta secondCompactedBlob = afterSecondBlobs.get(0);
        assertThat(secondCompactedBlob.deleteRowCount()).contains(6L);
        assertThat(secondCompactedBlob.fileSize())
                .isLessThan(firstCompactedBlob.fileSize() - blobPayloadSize);
        assertLargeBlobRowsWithRowIds(table, 10, blobPayloadSize, 0, 1, 3, 5, 8, 9);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();

        // Delete all remaining 4 live rows (100% of remaining live rows).
        commitDeletionVectors(
                table,
                Collections.singletonList(
                        new DvSpec(new Range(0, 9), 0, 1, 2, 3, 4, 5, 6, 7, 8, 9)));
        compactDataEvolutionTable(table, true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        List<DataFileMeta> afterAllDeletedBlobs = blobFiles(table);
        assertThat(afterAllDeletedBlobs).hasSize(1);
        DataFileMeta allNullBlob = afterAllDeletedBlobs.get(0);
        assertThat(allNullBlob.deleteRowCount()).contains(10L);
        assertThat(allNullBlob.fileSize()).isLessThan(1024L);
        BlobFileMeta allNullMeta = readBlobFileMeta(table, allNullBlob);
        for (int pos = 0; pos < 10; pos++) {
            assertThat(allNullMeta.isNull(pos)).isTrue();
        }
        assertLargeBlobRowsWithRowIds(table, 10, blobPayloadSize, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();
    }

    @Test
    public void testMultiBlobFilesUnderOneNormalOnlyRewritesQualifyingBlobFile() throws Exception {
        String tableName = "multi_blob_selective_dv_reclaim";
        int blobPayloadSize = 64 * 1024;
        // 300 KB target rolls 10 x 64 KB rows into 2 large blob files [0, 4] and [5, 9].
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "300 KB");
        writeLargeBlobRows(table, 10, blobPayloadSize);

        assertThat(normalFiles(table)).hasSize(1);
        List<DataFileMeta> initialBlobs = blobFiles(table);
        assertThat(initialBlobs).hasSize(2);
        DataFileMeta firstBlob = initialBlobs.get(0);
        DataFileMeta secondBlob = initialBlobs.get(1);
        assertThat(firstBlob.nonNullRowIdRange()).isEqualTo(new Range(0, 4));
        assertThat(secondBlob.nonNullRowIdRange()).isEqualTo(new Range(5, 9));

        // 3/5 (60%) deleted in first blob, 1/5 (20% < 30%) deleted in second blob.
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 9), 0, 2, 4, 7)));

        // Keep blobTargetFileSize smaller than estimated post-reclaim size so firstBlob stays
        // standalone and does not merge with secondBlob.
        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");
        compactDataEvolutionTable(table.copy(dynamicOptions), true);

        table = getTable(identifier(tableName)).copy(dynamicOptions);
        List<DataFileMeta> afterBlobs = blobFiles(table);
        assertThat(afterBlobs).hasSize(2);
        assertThat(afterBlobs.get(0).fileName()).isNotEqualTo(firstBlob.fileName());
        assertThat(afterBlobs.get(0).deleteRowCount()).contains(3L);
        assertThat(afterBlobs.get(0).fileSize())
                .isLessThan(firstBlob.fileSize() - 2L * blobPayloadSize);
        // Second blob stayed below threshold and must remain untouched.
        assertThat(afterBlobs.get(1).fileName()).isEqualTo(secondBlob.fileName());
        assertThat(afterBlobs.get(1).deleteRowCount()).contains(0L);

        assertLargeBlobRowsWithRowIds(table, 10, blobPayloadSize, 0, 2, 4, 7);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();
    }

    @Test
    public void testMultiBlobMergePurgesDeletionVectorsAndSetsDeleteRowCount() throws Exception {
        String tableName = "multi_blob_merge_dv_purge";
        int blobPayloadSize = 64 * 1024;
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "1 b");
        writeLargeBlobRows(table, 5, blobPayloadSize);

        assertThat(normalFiles(table)).hasSize(1);
        assertThat(blobFiles(table)).hasSize(5);
        long totalInitialBlobSize =
                blobFiles(table).stream().mapToLong(DataFileMeta::fileSize).sum();

        // Only 1/5 (20% < 30%) deleted, but small-file merge still compacts all 5 files.
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 4), 2)));

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        compactDataEvolutionTable(table.copy(dynamicOptions), true);

        table = getTable(identifier(tableName)).copy(dynamicOptions);
        List<DataFileMeta> afterBlobs = blobFiles(table);
        assertThat(afterBlobs).hasSize(1);
        DataFileMeta mergedBlob = afterBlobs.get(0);
        assertThat(mergedBlob.deleteRowCount()).contains(1L);
        assertThat(mergedBlob.fileSize()).isLessThan(totalInitialBlobSize - blobPayloadSize / 2L);
        BlobFileMeta mergedMeta = readBlobFileMeta(table, mergedBlob);
        assertThat(mergedMeta.isNull(2)).isTrue();
        assertLargeBlobRowsWithRowIds(table, 5, blobPayloadSize, 2);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();
    }

    @Test
    public void testBlobNotNullColumnDvCompactionReadsCleanly() throws Exception {
        String tableName = "blob_not_null_dv_reclaim";
        int blobPayloadSize = 32 * 1024;
        FileStoreTable table = createLargeBlobDvTable(tableName, true, "128 MB");
        writeLargeBlobRows(table, 5, blobPayloadSize);
        assertThat(blobFiles(table)).hasSize(1);

        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 4), 1, 3)));
        Map<String, String> compactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "50 KB");
        compactDataEvolutionTable(table.copy(compactOptions), true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        List<DataFileMeta> afterBlobs = blobFiles(table);
        assertThat(afterBlobs).hasSize(1);
        assertThat(afterBlobs.get(0).deleteRowCount()).contains(2L);
        BlobFileMeta blobMeta = readBlobFileMeta(table, afterBlobs.get(0));
        assertThat(blobMeta.isNull(1)).isTrue();
        assertThat(blobMeta.isNull(3)).isTrue();
        assertLargeBlobRowsWithRowIds(table, 5, blobPayloadSize, 1, 3);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();
    }

    @Test
    public void testBlobViewDownstreamRemainsValidAfterUpstreamDvBlobCompaction() throws Exception {
        String upstreamName = "upstream_blob_dv";
        String downstreamName = "downstream_blob_view";
        int blobPayloadSize = 64 * 1024;
        FileStoreTable upstream = createLargeBlobDvTable(upstreamName, false, "128 MB");
        writeLargeBlobRows(upstream, 5, blobPayloadSize);
        assertThat(blobFiles(upstream)).hasSize(1);
        long initialBlobSize = blobFiles(upstream).get(0).fileSize();

        Schema.Builder downstreamSchema = Schema.newBuilder();
        downstreamSchema.column("id", DataTypes.INT());
        downstreamSchema.column("image", DataTypes.BLOB());
        downstreamSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        downstreamSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        downstreamSchema.option(CoreOptions.BLOB_FIELD.key(), "image");
        downstreamSchema.option(CoreOptions.BLOB_VIEW_FIELD.key(), "image");
        catalog.createTable(identifier(downstreamName), downstreamSchema.build(), false);
        FileStoreTable downstream = getTable(identifier(downstreamName));

        int upstreamBlobFieldId = upstream.rowType().getField("f2").id();
        Identifier upstreamId = identifier(upstreamName);
        BatchWriteBuilder downstreamWriteBuilder = downstream.newBatchWriteBuilder();
        try (BatchTableWrite write = downstreamWriteBuilder.newWrite();
                BatchTableCommit commit = downstreamWriteBuilder.newCommit()) {
            // Downstream references surviving upstream rows 0, 2, 4 by _ROW_ID.
            for (long rowId : new long[] {0L, 2L, 4L}) {
                write.write(
                        GenericRow.of(
                                (int) rowId,
                                Blob.fromView(
                                        new BlobViewStruct(
                                                upstreamId, upstreamBlobFieldId, rowId))));
            }
            commit.commit(write.prepareCommit());
        }

        // Delete rows 1 and 3 in upstream (40% >= 30%) and compact upstream blob file.
        commitDeletionVectors(
                upstream, Collections.singletonList(new DvSpec(new Range(0, 4), 1, 3)));
        Map<String, String> compactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");
        compactDataEvolutionTable(upstream.copy(compactOptions), true);

        upstream = getTable(upstreamId).copy(compactOptions);
        assertThat(blobFiles(upstream)).hasSize(1);
        DataFileMeta compactedBlob = blobFiles(upstream).get(0);
        assertThat(compactedBlob.deleteRowCount()).contains(2L);
        assertThat(compactedBlob.fileSize()).isLessThan(initialBlobSize - blobPayloadSize);

        // Downstream BlobView must still resolve every referenced live row without row-ID drift.
        downstream = getTable(identifier(downstreamName));
        ReadBuilder readBuilder = downstream.newReadBuilder();
        Map<Integer, byte[]> resolved = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        Blob blob = row.getBlob(1);
                        assertThat(blob).isInstanceOf(BlobView.class);
                        assertThat(((BlobView) blob).isResolved()).isTrue();
                        resolved.put(id, blob.toData());
                    });
        }
        assertThat(resolved.keySet()).containsExactlyInAnyOrder(0, 2, 4);
        for (int id : new int[] {0, 2, 4}) {
            assertThat(resolved.get(id)).isEqualTo(largeBlobPayload(id, blobPayloadSize));
        }
    }

    @Test
    public void testAdjacentShrunkLargeBlobFilesMergeInSinglePass() throws Exception {
        String tableName = "adjacent_shrunk_blobs_merge";
        int blobPayloadSize = 64 * 1024;
        // 300 KB rolls 10 x 64 KB rows into 2 large blob files: [0, 4] and [5, 9] (~320 KB each).
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "300 KB");
        writeLargeBlobRows(table, 10, blobPayloadSize);
        assertThat(blobFiles(table)).hasSize(2);

        // Delete 3/5 (60%) in each file -> estimated post-reclaim size ~128 KB each, 256 KB total.
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 9), 0, 1, 2, 5, 6, 7)));
        compactDataEvolutionTable(table, true);

        table = getTable(identifier(tableName));
        List<DataFileMeta> afterBlobs = blobFiles(table);
        assertThat(afterBlobs).hasSize(1);
        assertThat(afterBlobs.get(0).nonNullRowIdRange()).isEqualTo(new Range(0, 9));
        assertThat(afterBlobs.get(0).deleteRowCount()).contains(6L);
        assertLargeBlobRowsWithRowIds(table, 10, blobPayloadSize, 0, 1, 2, 5, 6, 7);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();
    }

    @Test
    public void testIncrementalBlobCompactionPreservesLivePlaceholdersWhileNullingDeletedRows()
            throws Exception {
        String tableName = "incremental_blob_dv_placeholders";
        int blobPayloadSize = 32 * 1024;
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "128 MB");
        writeLargeBlobRows(table, 6, blobPayloadSize);
        String baseBlobFileName = blobFiles(table).get(0).fileName();

        // Write two small partial blob updates covering [0, 5] with placeholders on untouched rows.
        writePartialBlobFile(table, 0L, 6, Collections.singletonMap(0, new byte[] {101}));
        writePartialBlobFile(table, 0L, 6, Collections.singletonMap(4, new byte[] {104}));

        // Delete row 2 (placeholder in both newer files!) and row 4 (updated in second partial).
        // Use a high delete ratio threshold to retain the base blob file in incremental mode.
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 5), 2, 4)));

        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.DATA_EVOLUTION_COMPACTION_INCREMENTAL_ENABLED.key(), "true");
        dynamicOptions.put(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.8");
        compactDataEvolutionTable(table.copy(dynamicOptions), true);

        table = getTable(identifier(tableName)).copy(dynamicOptions);
        List<DataFileMeta> blobs = blobFiles(table);
        assertThat(blobs).hasSize(2);
        DataFileMeta retainedBase =
                blobs.stream()
                        .filter(f -> f.fileName().equals(baseBlobFileName))
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        DataFileMeta compactedNewer =
                blobs.stream()
                        .filter(f -> !f.fileName().equals(baseBlobFileName))
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        assertThat(retainedBase.deleteRowCount()).contains(0L);
        assertThat(compactedNewer.deleteRowCount()).contains(2L);

        BlobFileMeta newerMeta = readBlobFileMeta(table, compactedNewer);
        // Live untouched rows 1, 3, 5 keep PLACE_HOLDER so reads fall back to retainedBase.
        assertThat(newerMeta.isPlaceHolder(1)).isTrue();
        assertThat(newerMeta.isPlaceHolder(3)).isTrue();
        assertThat(newerMeta.isPlaceHolder(5)).isTrue();
        // Deleted rows 2 and 4 become NULL_LENGTH (terminating fallback and reclaiming payload).
        assertThat(newerMeta.isNull(2)).isTrue();
        assertThat(newerMeta.isNull(4)).isTrue();
        // Live updated row 0 stays non-null.
        assertThat(newerMeta.isNull(0)).isFalse();
        assertThat(newerMeta.isPlaceHolder(0)).isFalse();

        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(SpecialFields.rowTypeWithRowId(table.rowType()));
        Map<Long, byte[]> actual = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> actual.put(row.getLong(3), row.getBlob(2).toData()));
        }
        assertThat(actual.keySet()).containsExactlyInAnyOrder(0L, 1L, 3L, 5L);
        assertThat(actual.get(0L)).isEqualTo(new byte[] {101});
        assertThat(actual.get(1L)).isEqualTo(largeBlobPayload(1, blobPayloadSize));
        assertThat(actual.get(3L)).isEqualTo(largeBlobPayload(3, blobPayloadSize));
        assertThat(actual.get(5L)).isEqualTo(largeBlobPayload(5, blobPayloadSize));
    }

    @Test
    public void testBlobCompactionKeepsDeletedPayloadsByDefault() throws Exception {
        String singleTableName = "blob_dv_reclaim_disabled_single";
        Schema.Builder singleSchema = Schema.newBuilder();
        singleSchema.column("f0", DataTypes.INT());
        singleSchema.column("f1", DataTypes.STRING());
        singleSchema.column("f2", DataTypes.BLOB());
        singleSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        singleSchema.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        singleSchema.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "5");
        singleSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        singleSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        singleSchema.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        singleSchema.option(CoreOptions.BLOB_COMPACTION_ENABLED.key(), "true");
        catalog.createTable(identifier(singleTableName), singleSchema.build(), false);

        int blobPayloadSize = 64 * 1024;
        FileStoreTable singleTable = getTable(identifier(singleTableName));
        writeLargeBlobRows(singleTable, 10, blobPayloadSize);
        long initialSize = blobFiles(singleTable).get(0).fileSize();
        commitDeletionVectors(
                singleTable, Collections.singletonList(new DvSpec(new Range(0, 9), 1, 3, 5, 8)));

        Map<String, String> compactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");
        // By default, deletions alone do not trigger a single-file rewrite.
        assertThat(planAllCompactionTasks(singleTable.copy(compactOptions), true)).isEmpty();

        // By default, merging multiple files keeps the payloads of deleted rows.
        String mergeTableName = "blob_dv_reclaim_disabled_merge";
        Schema.Builder mergeSchema = Schema.newBuilder();
        mergeSchema.column("f0", DataTypes.INT());
        mergeSchema.column("f1", DataTypes.STRING());
        mergeSchema.column("f2", DataTypes.BLOB());
        mergeSchema.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        mergeSchema.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
        mergeSchema.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "5");
        mergeSchema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        mergeSchema.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        mergeSchema.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        mergeSchema.option(CoreOptions.BLOB_COMPACTION_ENABLED.key(), "true");
        catalog.createTable(identifier(mergeTableName), mergeSchema.build(), false);

        FileStoreTable mergeTable = getTable(identifier(mergeTableName));
        writeLargeBlobRows(mergeTable, 5, blobPayloadSize);
        commitDeletionVectors(
                mergeTable, Collections.singletonList(new DvSpec(new Range(0, 4), 2)));
        Map<String, String> mergeCompactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        compactDataEvolutionTable(mergeTable.copy(mergeCompactOptions), true);
        mergeTable = getTable(identifier(mergeTableName)).copy(mergeCompactOptions);
        DataFileMeta mergedBlob = blobFiles(mergeTable).get(0);
        assertThat(mergedBlob.deleteRowCount()).contains(0L);
        assertThat(readBlobFileMeta(mergeTable, mergedBlob).isNull(2)).isFalse();

        // Enable payload removal to rewrite the single file and verify that it shrinks.
        Map<String, String> enableOptions = new HashMap<>(compactOptions);
        enableOptions.put(CoreOptions.BLOB_COMPACTION_REMOVE_DELETED_PAYLOADS.key(), "true");
        compactDataEvolutionTable(singleTable.copy(enableOptions), true);
        singleTable = getTable(identifier(singleTableName)).copy(enableOptions);
        DataFileMeta reclaimedBlob = blobFiles(singleTable).get(0);
        assertThat(reclaimedBlob.deleteRowCount()).contains(4L);
        assertThat(reclaimedBlob.fileSize()).isLessThan(initialSize - 3L * blobPayloadSize);
        assertLargeBlobRowsWithRowIds(singleTable, 10, blobPayloadSize, 1, 3, 5, 8);
    }

    @Test
    public void testIncrementalPartialBlobUpdateDoesNotRewriteAlreadyReclaimedBaseBlob()
            throws Exception {
        String tableName = "incremental_partial_update_after_dv_reclaim";
        int blobPayloadSize = 64 * 1024;
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "128 MB");
        writeLargeBlobRows(table, 10, blobPayloadSize);

        // First reclaim 4/10 (40%) deletions on the base blob file -> deleteRowCount = 4.
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 9), 1, 3, 5, 8)));
        Map<String, String> firstCompactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");
        compactDataEvolutionTable(table.copy(firstCompactOptions), true);

        table = getTable(identifier(tableName));
        assertThat(blobFiles(table)).hasSize(1);
        DataFileMeta reclaimedBase = blobFiles(table).get(0);
        assertThat(reclaimedBase.deleteRowCount()).contains(4L);

        Map<String, String> incrementalOptions = new HashMap<>();
        incrementalOptions.put(
                CoreOptions.DATA_EVOLUTION_COMPACTION_INCREMENTAL_ENABLED.key(), "true");
        incrementalOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");

        // A single tiny partial update (deleteRowCount=0) must NOT trigger a full rewrite of the
        // already-reclaimed base blob file.
        writePartialBlobFile(table, 0L, 10, Collections.singletonMap(0, new byte[] {11}));
        assertThat(planAllCompactionTasks(table.copy(incrementalOptions), true)).isEmpty();

        // A second tiny partial update compacts ONLY the two delta files, leaving reclaimedBase
        // untouched.
        writePartialBlobFile(table, 0L, 10, Collections.singletonMap(2, new byte[] {22}));
        compactDataEvolutionTable(table.copy(incrementalOptions), true);

        table = getTable(identifier(tableName)).copy(incrementalOptions);
        List<DataFileMeta> blobsAfterIncremental = blobFiles(table);
        assertThat(blobsAfterIncremental).hasSize(2);
        DataFileMeta retainedBase =
                blobsAfterIncremental.stream()
                        .filter(f -> f.fileName().equals(reclaimedBase.fileName()))
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        DataFileMeta compactedDelta =
                blobsAfterIncremental.stream()
                        .filter(f -> !f.fileName().equals(reclaimedBase.fileName()))
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        assertThat(retainedBase.deleteRowCount()).contains(4L);
        assertThat(compactedDelta.deleteRowCount()).contains(4L);
        BlobFileMeta deltaMeta = readBlobFileMeta(table, compactedDelta);
        assertThat(deltaMeta.isNull(1)).isTrue();
        assertThat(deltaMeta.isPlaceHolder(4)).isTrue();
        assertThat(deltaMeta.isNull(0)).isFalse();
        assertThat(deltaMeta.isNull(2)).isFalse();
        assertThat(planAllCompactionTasks(table, true)).isEmpty();

        // Deleting 2 more rows out of 6 remaining live rows (33.3% >= 30%) DOES reclaim the base.
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 9), 1, 3, 5, 8, 4, 6)));
        compactDataEvolutionTable(table, true);

        table = getTable(identifier(tableName)).copy(incrementalOptions);
        List<DataFileMeta> blobsAfterFull = blobFiles(table);
        assertThat(blobsAfterFull).hasSize(1);
        DataFileMeta finalBlob = blobsAfterFull.get(0);
        assertThat(finalBlob.deleteRowCount()).contains(6L);
        assertThat(finalBlob.fileSize()).isLessThan(reclaimedBase.fileSize() - blobPayloadSize);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();

        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(SpecialFields.rowTypeWithRowId(table.rowType()));
        Map<Long, byte[]> actual = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> actual.put(row.getLong(3), row.getBlob(2).toData()));
        }
        assertThat(actual.keySet()).containsExactlyInAnyOrder(0L, 2L, 7L, 9L);
        assertThat(actual.get(0L)).isEqualTo(new byte[] {11});
        assertThat(actual.get(2L)).isEqualTo(new byte[] {22});
        assertThat(actual.get(7L)).isEqualTo(largeBlobPayload(7, blobPayloadSize));
        assertThat(actual.get(9L)).isEqualTo(largeBlobPayload(9, blobPayloadSize));
    }

    @Test
    public void testArrayAndMapBlobDvCompactionReclaimsStorage() throws Exception {
        String tableName = "array_map_blob_dv_reclaim";
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("arr", DataTypes.ARRAY(DataTypes.BLOB()));
        schemaBuilder.column("mp", DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB()));
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "5");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_REMOVE_DELETED_PAYLOADS.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.3");
        catalog.createTable(identifier(tableName), schemaBuilder.build(), false);

        FileStoreTable table = getTable(identifier(tableName));
        int payloadSize = 32 * 1024;
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 5; i++) {
                GenericArray arr =
                        new GenericArray(
                                new Object[] {
                                    new BlobData(largeBlobPayload(i * 2, payloadSize)),
                                    new BlobData(largeBlobPayload(i * 2 + 1, payloadSize))
                                });
                Map<Object, Object> map = new HashMap<>();
                map.put(
                        BinaryString.fromString("k" + i),
                        new BlobData(largeBlobPayload(i + 50, payloadSize)));
                write.write(GenericRow.of(i, arr, new GenericMap(map)));
            }
            commit.commit(write.prepareCommit());
        }

        Map<String, DataFileMeta> initialByCol = new HashMap<>();
        for (DataFileMeta file : blobFiles(table)) {
            initialByCol.put(file.writeCols().get(0), file);
        }
        assertThat(initialByCol).containsOnlyKeys("arr", "mp");

        // Delete 2/5 (40% >= 30%) rows.
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 4), 1, 3)));
        Map<String, String> compactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "50 KB");
        compactDataEvolutionTable(table.copy(compactOptions), true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        Map<String, DataFileMeta> afterByCol = new HashMap<>();
        for (DataFileMeta file : blobFiles(table)) {
            afterByCol.put(file.writeCols().get(0), file);
        }
        assertThat(afterByCol).containsOnlyKeys("arr", "mp");
        for (String col : Arrays.asList("arr", "mp")) {
            DataFileMeta before = initialByCol.get(col);
            DataFileMeta after = afterByCol.get(col);
            assertThat(after.deleteRowCount()).contains(2L);
            assertThat(after.fileSize()).isLessThan(before.fileSize() - payloadSize);
            BlobFileMeta meta = readBlobFileMeta(table, after);
            assertThat(meta.isNull(1)).isTrue();
            assertThat(meta.isNull(3)).isTrue();
            assertThat(meta.isNull(0)).isFalse();
        }
        assertThat(planAllCompactionTasks(table, true)).isEmpty();

        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(SpecialFields.rowTypeWithRowId(table.rowType()));
        Map<Long, Pair<byte[][], byte[]>> actual = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        long rowId = row.getLong(3);
                        assertThat(rowId).isEqualTo(id);
                        InternalArray arr = row.getArray(1);
                        assertThat(arr.size()).isEqualTo(2);
                        InternalMap map = row.getMap(2);
                        assertThat(map.size()).isEqualTo(1);
                        assertThat(map.keyArray().getString(0).toString()).isEqualTo("k" + id);
                        actual.put(
                                rowId,
                                Pair.of(
                                        new byte[][] {
                                            arr.getBlob(0).toData(), arr.getBlob(1).toData()
                                        },
                                        map.valueArray().getBlob(0).toData()));
                    });
        }
        assertThat(actual.keySet()).containsExactlyInAnyOrder(0L, 2L, 4L);
        for (int id : new int[] {0, 2, 4}) {
            assertThat(actual.get((long) id).getLeft()[0])
                    .isEqualTo(largeBlobPayload(id * 2, payloadSize));
            assertThat(actual.get((long) id).getLeft()[1])
                    .isEqualTo(largeBlobPayload(id * 2 + 1, payloadSize));
            assertThat(actual.get((long) id).getRight())
                    .isEqualTo(largeBlobPayload(id + 50, payloadSize));
        }
    }

    @Test
    public void testVideoBlobDvCompactionReclaimsStorageAndHandlesAllDeleted() throws Exception {
        String tableName = "video_blob_dv_reclaim";
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("video", DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "5");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_REMOVE_DELETED_PAYLOADS.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.3");
        schemaBuilder.option(CoreOptions.VIDEO_FRAME_FIELD.key(), "video");
        catalog.createTable(identifier(tableName), schemaBuilder.build(), false);

        FileStoreTable table = getTable(identifier(tableName));
        int payloadSize = 32 * 1024;
        UriReader uriReader = UriReader.fromFile(LocalFileIO.create());
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 5; i++) {
                java.nio.file.Path source = tempPath.resolve("video-" + i + ".mp4");
                byte[] payload = largeBlobPayload(i, payloadSize);
                java.nio.file.Files.write(source, payload);
                write.write(
                        GenericRow.of(
                                i,
                                Blob.fromDescriptor(
                                        uriReader,
                                        new VideoFrameDescriptor(
                                                new Path(source.toUri()).toString(),
                                                0,
                                                payload.length,
                                                i + 10))));
            }
            commit.commit(write.prepareCommit());
        }

        List<DataFileMeta> initialVideos = blobFiles(table);
        assertThat(initialVideos).hasSize(1);
        long initialVideoSize = initialVideos.get(0).fileSize();

        // Delete 2/5 (40% >= 30%) rows -> reclaims 2 physical video payloads.
        commitDeletionVectors(table, Collections.singletonList(new DvSpec(new Range(0, 4), 1, 3)));
        Map<String, String> compactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "50 KB");
        compactDataEvolutionTable(table.copy(compactOptions), true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        DataFileMeta compactedVideo = blobFiles(table).get(0);
        assertThat(compactedVideo.deleteRowCount()).contains(2L);
        assertThat(compactedVideo.fileSize()).isLessThan(initialVideoSize - payloadSize);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();

        ReadBuilder readBuilder =
                table.copy(Collections.singletonMap(CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true"))
                        .newReadBuilder()
                        .withReadType(SpecialFields.rowTypeWithRowId(table.rowType()));
        Map<Long, Pair<byte[], Long>> actual = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        Blob blob = row.getBlob(1);
                        VideoFrameDescriptor descriptor =
                                (VideoFrameDescriptor) blob.toDescriptor();
                        actual.put(row.getLong(2), Pair.of(blob.toData(), descriptor.frameIndex()));
                    });
        }
        assertThat(actual.keySet()).containsExactlyInAnyOrder(0L, 2L, 4L);
        for (int id : new int[] {0, 2, 4}) {
            assertThat(actual.get((long) id).getLeft())
                    .isEqualTo(largeBlobPayload(id, payloadSize));
            assertThat(actual.get((long) id).getRight()).isEqualTo(id + 10L);
        }

        // Delete all remaining rows (100%) -> 0 physical videos stored in the compacted .video
        // file.
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 4), 0, 1, 2, 3, 4)));
        compactDataEvolutionTable(table, true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        DataFileMeta allNullVideo = blobFiles(table).get(0);
        assertThat(allNullVideo.deleteRowCount()).contains(5L);
        assertThat(allNullVideo.fileSize()).isLessThan(1024L);
        Path videoPath =
                table.store()
                        .pathFactory()
                        .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                        .toPath(allNullVideo);
        try (SeekableInputStream in = table.fileIO().newInputStream(videoPath)) {
            VideoFileMeta videoMeta = new VideoFileMeta(in, allNullVideo.fileSize(), null);
            assertThat(videoMeta.physicalVideoNumber()).isZero();
            for (int pos = 0; pos < 5; pos++) {
                assertThat(videoMeta.isNull(pos)).isTrue();
            }
        }
        assertThat(planAllCompactionTasks(table, true)).isEmpty();
    }

    @Test
    public void testPartitionedBlobDvCompactionRespectsPartitionPredicate() throws Exception {
        String tableName = "partitioned_blob_dv_reclaim";
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("pt", DataTypes.STRING());
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.partitionKeys("pt");
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "5");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_REMOVE_DELETED_PAYLOADS.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.3");
        catalog.createTable(identifier(tableName), schemaBuilder.build(), false);

        FileStoreTable table = getTable(identifier(tableName));
        int payloadSize = 64 * 1024;
        for (String pt : Arrays.asList("a", "b")) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int i = 0; i < 5; i++) {
                    write.write(
                            GenericRow.of(
                                    BinaryString.fromString(pt),
                                    i,
                                    new BlobData(largeBlobPayload(i, payloadSize))));
                }
                commit.commit(write.prepareCommit());
            }
        }

        BinaryRow partA = partition(table, "a");
        BinaryRow partB = partition(table, "b");
        DataFileMeta initialBlobA = partitionBlobFiles(table, partA).get(0);
        DataFileMeta initialBlobB = partitionBlobFiles(table, partB).get(0);
        commitDeletionVectors(
                table,
                partA,
                Collections.singletonList(
                        new DvSpec(
                                initialBlobA.nonNullRowIdRange(),
                                initialBlobA.nonNullFirstRowId() + 1,
                                initialBlobA.nonNullFirstRowId() + 3)));
        commitDeletionVectors(
                table,
                partB,
                Collections.singletonList(
                        new DvSpec(
                                initialBlobB.nonNullRowIdRange(),
                                initialBlobB.nonNullFirstRowId() + 1,
                                initialBlobB.nonNullFirstRowId() + 3)));

        Map<String, String> compactOptions =
                Collections.singletonMap(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");
        FileStoreTable compactTable = table.copy(compactOptions);
        PartitionPredicate predicateA =
                PartitionPredicate.fromMultiple(
                        table.schema().logicalPartitionType(), Collections.singletonList(partA));
        Snapshot snapshot = compactTable.latestSnapshot().get();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        compactTable, predicateA, true, false, snapshot);
        List<CommitMessage> messages = new ArrayList<>();
        try {
            while (true) {
                for (DataEvolutionCompactTask task : coordinator.plan()) {
                    messages.add(task.doCompact(compactTable, "test-compact"));
                }
            }
        } catch (EndOfScanException ignored) {
        }
        assertThat(messages).hasSize(1);
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(compactTable, snapshot)
                        .prepare(messages));
        commit(compactTable, messages);

        table = getTable(identifier(tableName)).copy(compactOptions);
        DataFileMeta afterBlobA = partitionBlobFiles(table, partA).get(0);
        DataFileMeta afterBlobB = partitionBlobFiles(table, partB).get(0);
        assertThat(afterBlobA.fileName()).isNotEqualTo(initialBlobA.fileName());
        assertThat(afterBlobA.deleteRowCount()).contains(2L);
        assertThat(afterBlobA.fileSize()).isLessThan(initialBlobA.fileSize() - payloadSize);
        // Partition "b" must be completely untouched.
        assertThat(afterBlobB.fileName()).isEqualTo(initialBlobB.fileName());
        assertThat(afterBlobB.deleteRowCount()).contains(0L);
    }

    @Test
    public void testSkewedMultiBlobGroupSkipsHealthyLargeBlobsOnWorkerAndConverges()
            throws Exception {
        String tableName = "skewed_multi_blob_worker_skip";
        int blobPayloadSize = 64 * 1024;
        // 300 KB rolls 20 x 64 KB rows into 4 large blob files: [0..4], [5..9], [10..14], [15..19].
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "300 KB");
        writeLargeBlobRows(table, 20, blobPayloadSize);

        assertThat(normalFiles(table)).hasSize(1);
        List<DataFileMeta> initialBlobs = blobFiles(table);
        assertThat(initialBlobs).hasSize(4);

        // Delete 100% of blob 0 (rows 0..4) and 0% of blobs 1, 2, 3 -> 5/20 = 25% group deletions.
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 19), 0, 1, 2, 3, 4)));

        // Threshold 20% <= 25% group ratio. Keep blobTargetFileSize = 300 KB so group remaining
        // fraction (75% -> ~240 KB < 300 KB) pairs [b0, b1] and [b2, b3]. Worker must refine both
        // tasks with exact per-file DV counts: rewrite ONLY b0 (100% deleted) and leave ALL THREE
        // healthy >= 300 KB files (b1, b2, b3) untouched!
        Map<String, String> compactOptions = new HashMap<>();
        compactOptions.put(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.2");
        compactOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "300 KB");
        compactDataEvolutionTable(table.copy(compactOptions), true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        List<DataFileMeta> afterBlobs = blobFiles(table);
        assertThat(afterBlobs).hasSize(4);
        // b0 reclaimed standalone into a tiny all-NULL [0..4] file with 5 deleted rows purged.
        assertThat(afterBlobs.get(0).nonNullRowIdRange()).isEqualTo(new Range(0, 4));
        assertThat(afterBlobs.get(0).deleteRowCount()).contains(5L);
        assertThat(afterBlobs.get(0).fileSize()).isLessThan(1024L);
        // ALL healthy large files (b1, b2, b3) left completely untouched -> zero write
        // amplification!
        assertThat(afterBlobs.get(1).fileName()).isEqualTo(initialBlobs.get(1).fileName());
        assertThat(afterBlobs.get(2).fileName()).isEqualTo(initialBlobs.get(2).fileName());
        assertThat(afterBlobs.get(3).fileName()).isEqualTo(initialBlobs.get(3).fileName());

        assertLargeBlobRowsWithRowIds(table, 20, blobPayloadSize, 0, 1, 2, 3, 4);
        assertThat(planAllCompactionTasks(table, true)).isEmpty();
    }

    @Test
    public void testSkewedTwentyBlobFilesDoNotRewriteHealthyPrefixOrOversizeOutput()
            throws Exception {
        String tableName = "skewed_twenty_blobs_no_healthy_rewrite";
        int blobPayloadSize = 64 * 1024;
        // 300 KB target rolls 100 x 64 KB rows into 20 large (~320 KB) blob files under 1 normal
        // file.
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "300 KB");
        writeLargeBlobRows(table, 100, blobPayloadSize);

        assertThat(normalFiles(table)).hasSize(1);
        List<DataFileMeta> initialBlobs = blobFiles(table);
        assertThat(initialBlobs).hasSize(20);

        // Keep first 3 blobs (rows 0..14) completely healthy; delete 100% of the remaining 17 blobs
        // (rows 15..99 -> 85% group deletion ratio). Coordinator packs [b0, b1, b2, b3] into the
        // first task based on the 15% group remaining fraction.
        long[] deleted = new long[85];
        for (int i = 0; i < 85; i++) {
            deleted[i] = 15L + i;
        }
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 99), deleted)));

        Map<String, String> compactOptions = new HashMap<>();
        compactOptions.put(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.3");
        compactOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "300 KB");
        compactDataEvolutionTable(table.copy(compactOptions), true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        List<DataFileMeta> afterBlobs = blobFiles(table);
        // First 3 healthy 320 KB blobs must keep exact original file names (zero healthy rewrites,
        // and no ~960 KB oversized merged blob file!).
        assertThat(afterBlobs.get(0).fileName()).isEqualTo(initialBlobs.get(0).fileName());
        assertThat(afterBlobs.get(1).fileName()).isEqualTo(initialBlobs.get(1).fileName());
        assertThat(afterBlobs.get(2).fileName()).isEqualTo(initialBlobs.get(2).fileName());
        for (DataFileMeta blob : afterBlobs) {
            assertThat(blob.fileSize()).isLessThanOrEqualTo(350L * 1024L);
        }
        // All 85 deleted rows in b3..b19 are purged into tiny all-NULL files.
        long totalPurged = afterBlobs.stream().mapToLong(f -> f.deleteRowCount().orElse(0L)).sum();
        assertThat(totalPurged).isEqualTo(85L);
        for (int i = 3; i < afterBlobs.size(); i++) {
            assertThat(afterBlobs.get(i).fileSize()).isLessThan(4096L);
        }

        assertLargeBlobRowsWithRowIds(table, 100, blobPayloadSize, deleted);
    }

    @Test
    public void testSkewedOverlappingPartialUpdateBlobGroupDoesNotRewriteHealthyNeighbors()
            throws Exception {
        String tableName = "skewed_overlapping_partial_update_no_healthy_rewrite";
        int blobPayloadSize = 64 * 1024;
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "300 KB");
        writeLargeBlobRows(table, 100, blobPayloadSize);

        assertThat(normalFiles(table)).hasSize(1);
        List<DataFileMeta> initialBlobs = blobFiles(table);
        assertThat(initialBlobs).hasSize(20);
        DataFileMeta healthyB1 = initialBlobs.get(1);
        DataFileMeta healthyB2 = initialBlobs.get(2);

        // Add a small overlapping partial-update blob file on B0 (rows 0..4).
        writePartialBlobFile(table, 0L, 5, Collections.singletonMap(0, new byte[] {42}));
        assertThat(blobFiles(table)).hasSize(21);

        // Delete 100% of B0 (rows 0..4) and B3..B19 (rows 15..99) -> 90% group deletion ratio,
        // leaving B1 (rows 5..9) and B2 (rows 10..14) completely healthy (0% deleted).
        long[] deleted = new long[90];
        for (int i = 0; i < 5; i++) {
            deleted[i] = i;
        }
        for (int i = 0; i < 85; i++) {
            deleted[5 + i] = 15L + i;
        }
        commitDeletionVectors(
                table, Collections.singletonList(new DvSpec(new Range(0, 99), deleted)));

        Map<String, String> compactOptions = new HashMap<>();
        compactOptions.put(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.3");
        compactOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "300 KB");
        FileStoreTable compactTable = getTable(identifier(tableName)).copy(compactOptions);

        // Confirm the coordinator packs [B0, B0_update, B1, B2] into the first task so worker-side
        // overlapping refinement is actually exercised.
        List<DataEvolutionCompactTask> plannedTasks = planAllCompactionTasks(compactTable, true);
        assertThat(plannedTasks).isNotEmpty();
        assertThat(plannedTasks.get(0).compactBefore()).hasSize(4);
        assertThat(plannedTasks.get(0).compactBefore())
                .extracting(DataFileMeta::fileName)
                .contains(healthyB1.fileName(), healthyB2.fileName());

        compactDataEvolutionTable(compactTable, true);

        table = getTable(identifier(tableName)).copy(compactOptions);
        List<DataFileMeta> afterBlobs = blobFiles(table);
        // B0 + B0_update compacted into one tiny all-NULL [0..4] file.
        assertThat(afterBlobs.get(0).nonNullRowIdRange()).isEqualTo(new Range(0, 4));
        assertThat(afterBlobs.get(0).deleteRowCount()).contains(5L);
        assertThat(afterBlobs.get(0).fileSize()).isLessThan(4096L);
        // Healthy B1 and B2 keep their exact original file names (zero healthy rewrites, and no
        // ~640 KB oversized merged blob file).
        assertThat(afterBlobs.get(1).fileName()).isEqualTo(healthyB1.fileName());
        assertThat(afterBlobs.get(2).fileName()).isEqualTo(healthyB2.fileName());
        for (DataFileMeta blob : afterBlobs) {
            assertThat(blob.fileSize()).isLessThanOrEqualTo(350L * 1024L);
        }
        long totalPurged = afterBlobs.stream().mapToLong(f -> f.deleteRowCount().orElse(0L)).sum();
        assertThat(totalPurged).isEqualTo(90L);
        for (int i = 3; i < afterBlobs.size(); i++) {
            assertThat(afterBlobs.get(i).fileSize()).isLessThan(4096L);
        }

        assertLargeBlobRowsWithRowIds(table, 100, blobPayloadSize, deleted);
    }

    @Test
    public void testCoordinatorWithMaxPlannedSizeEndsEarlyAndResumesAcrossSnapshots()
            throws Exception {
        String tableName = "coordinator_budget_early_stop";
        int blobPayloadSize = 64 * 1024;
        FileStoreTable table = createLargeBlobDvTable(tableName, false, "128 MB");
        // Write 3 separate normal + blob file groups ([0..4], [5..9], [10..14]).
        for (int g = 0; g < 3; g++) {
            writeLargeBlobRows(table, 5, blobPayloadSize);
        }
        assertThat(normalFiles(table)).hasSize(3);
        assertThat(blobFiles(table)).hasSize(3);

        // Delete 2/5 (40% >= 30%) rows in each of the 3 groups.
        commitDeletionVectors(
                table,
                Arrays.asList(
                        new DvSpec(new Range(0, 4), 1, 3),
                        new DvSpec(new Range(5, 9), 6, 8),
                        new DvSpec(new Range(10, 14), 11, 13)));

        Map<String, String> compactOptions = new HashMap<>();
        compactOptions.put(CoreOptions.TARGET_FILE_SIZE.key(), "1 b");
        compactOptions.put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "100 KB");
        FileStoreTable compactTable = getTable(identifier(tableName)).copy(compactOptions);
        Snapshot snapshot = compactTable.latestSnapshot().get();

        // Budget smaller than 2 blob files (~320 KB each) -> stops after first group only!
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(compactTable, true, false, snapshot)
                        .withMaxPlannedSize(200L * 1024L);
        List<DataEvolutionCompactTask> round1Tasks = coordinator.plan();
        assertThat(round1Tasks).hasSize(1);
        assertThat(coordinator.isBudgetReached()).isTrue();
        assertThat(coordinator.isScanFinished()).isFalse();
        assertThatThrownBy(coordinator::plan)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("maxPlannedSize");
    }

    private static List<DataFileMeta> partitionBlobFiles(
            FileStoreTable table, BinaryRow partition) {
        return table.store().newScan().plan().files().stream()
                .filter(entry -> entry.partition().equals(partition))
                .map(ManifestEntry::file)
                .filter(file -> BlobFileFormat.isBlobFile(file.fileName()))
                .sorted(Comparator.comparingLong(DataFileMeta::nonNullFirstRowId))
                .collect(Collectors.toList());
    }

    private void writePartialBlobFile(
            FileStoreTable table, long firstRowId, int rowCount, Map<Integer, byte[]> updates)
            throws Exception {
        RowType blobType = table.rowType().project(Collections.singletonList("f2"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(blobType);
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < rowCount; i++) {
                byte[] updated = updates.get(i);
                write.write(
                        GenericRow.of(
                                updated == null
                                        ? BlobPlaceholder.INSTANCE
                                        : new BlobData(updated)));
            }
            List<CommitMessage> messages = write.prepareCommit();
            setFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private FileStoreTable createLargeBlobDvTable(
            String tableName, boolean notNullBlob, String blobTargetFileSize) throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", notNullBlob ? DataTypes.BLOB().notNull() : DataTypes.BLOB());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "128 MB");
        schemaBuilder.option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), blobTargetFileSize);
        schemaBuilder.option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "5");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_REMOVE_DELETED_PAYLOADS.key(), "true");
        schemaBuilder.option(CoreOptions.BLOB_COMPACTION_DELETE_RATIO_THRESHOLD.key(), "0.3");
        catalog.createTable(identifier(tableName), schemaBuilder.build(), false);
        return getTable(identifier(tableName));
    }

    private void writeLargeBlobRows(FileStoreTable table, int count, int payloadSize)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int rowId = 0; rowId < count; rowId++) {
                write.write(
                        GenericRow.of(
                                rowId,
                                BinaryString.fromString("name-" + rowId),
                                new BlobData(largeBlobPayload(rowId, payloadSize))));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static byte[] largeBlobPayload(int rowId, int payloadSize) {
        byte[] data = new byte[payloadSize];
        Arrays.fill(data, (byte) (rowId + 1));
        return data;
    }

    private static List<DataFileMeta> normalFiles(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(ManifestEntry::file)
                .filter(DataEvolutionDeletionVectorTest::isNormalFile)
                .sorted(Comparator.comparingLong(DataFileMeta::nonNullFirstRowId))
                .collect(Collectors.toList());
    }

    private static List<DataFileMeta> blobFiles(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(ManifestEntry::file)
                .filter(file -> BlobFileFormat.isBlobFile(file.fileName()))
                .sorted(Comparator.comparingLong(DataFileMeta::nonNullFirstRowId))
                .collect(Collectors.toList());
    }

    private static BlobFileMeta readBlobFileMeta(FileStoreTable table, DataFileMeta blobFile)
            throws IOException {
        Path path =
                table.store()
                        .pathFactory()
                        .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                        .toPath(blobFile);
        try (SeekableInputStream in = table.fileIO().newInputStream(path)) {
            return new BlobFileMeta(in, blobFile.fileSize(), null);
        }
    }

    private static List<DataEvolutionCompactTask> planAllCompactionTasks(
            FileStoreTable table, boolean compactBlob) {
        Snapshot snapshot = table.latestSnapshot().get();
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(table, compactBlob, false, snapshot);
        List<DataEvolutionCompactTask> tasks = new ArrayList<>();
        try {
            while (true) {
                tasks.addAll(coordinator.plan());
            }
        } catch (EndOfScanException ignored) {
        }
        return tasks;
    }

    private static void assertLargeBlobRowsWithRowIds(
            FileStoreTable table, int totalRows, int payloadSize, long... deletedRowIds)
            throws IOException {
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withReadType(SpecialFields.rowTypeWithRowId(table.rowType()));
        Map<Long, byte[]> actual = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        long rowId = row.getLong(3);
                        assertThat(rowId).isEqualTo((long) id);
                        assertThat(row.getString(1).toString()).isEqualTo("name-" + id);
                        assertThat(row.isNullAt(2)).isFalse();
                        actual.put(rowId, row.getBlob(2).toData());
                    });
        }
        List<Long> expectedRowIds = new ArrayList<>();
        for (int rowId = 0; rowId < totalRows; rowId++) {
            if (!isDeleted(rowId, deletedRowIds)) {
                expectedRowIds.add((long) rowId);
            }
        }
        assertThat(actual.keySet()).containsExactlyInAnyOrderElementsOf(expectedRowIds);
        for (long rowId : expectedRowIds) {
            assertThat(actual.get(rowId)).isEqualTo(largeBlobPayload((int) rowId, payloadSize));
        }
    }

    private static void assertBlobFileRowRanges(FileStoreTable table, List<Range> expected) {
        assertThat(blobFileRowRanges(table)).isEqualTo(expected);
    }

    private static List<Range> blobFileRowRanges(FileStoreTable table) {
        List<Range> actual =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .filter(file -> BlobFileFormat.isBlobFile(file.fileName()))
                        .map(DataFileMeta::nonNullRowIdRange)
                        .sorted(Comparator.comparingLong(range -> range.from))
                        .collect(Collectors.toList());
        return actual;
    }

    private static Range splitRowRange(DataSplit split) {
        return split.dataFiles().stream()
                .filter(DataEvolutionDeletionVectorTest::isNormalFile)
                .map(DataFileMeta::nonNullRowIdRange)
                .min(Comparator.comparingLong(range -> range.from))
                .get();
    }

    private static boolean isNormalFile(DataFileMeta file) {
        return !BlobFileFormat.isBlobFile(file.fileName()) && !isVectorStoreFile(file.fileName());
    }

    private static class DvSpec {

        private final Range range;
        private final long[] deletedRowIds;

        private DvSpec(Range range, long... deletedRowIds) {
            this.range = range;
            this.deletedRowIds = deletedRowIds;
        }
    }
}
