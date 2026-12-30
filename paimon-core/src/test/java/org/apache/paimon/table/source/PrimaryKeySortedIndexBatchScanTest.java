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

package org.apache.paimon.table.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.bucket.BucketFunction;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceFile;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests automatic source-backed BTree/Bitmap evaluation in ordinary batch planning. */
class PrimaryKeySortedIndexBatchScanTest {

    @Test
    void testOrdinaryBatchScanUsesSnapshotScopedSortedIndex() {
        ScanFixture fixture = fixture(reader(2));

        SnapshotReader.Plan result = (SnapshotReader.Plan) fixture.scan.plan();

        assertThat(result.watermark()).isEqualTo(123L);
        assertThat(result.snapshotId()).isEqualTo(11L);
        assertThat(result.snapshot()).isSameAs(fixture.snapshot);
        assertThat(result.splits()).singleElement().isInstanceOf(IndexedSplit.class);
        IndexedSplit indexedSplit = (IndexedSplit) result.splits().get(0);
        assertThat(indexedSplit.dataSplit().dataFiles()).containsExactly(fixture.dataFile);
        assertThat(indexedSplit.rowRanges()).containsExactly(new Range(2, 2));
        verify(fixture.scan.snapshotReader.snapshotManager(), never()).snapshot(anyLong());
    }

    @Test
    void testPostponeBucketBatchScanUsesSnapshotScopedSortedIndex() {
        ScanFixture fixture = fixture(reader(2), true, BucketMode.POSTPONE_BUCKET);

        TableScan.Plan result = fixture.scan.plan();

        assertThat(result.splits()).singleElement().isInstanceOf(IndexedSplit.class);
    }

    @Test
    void testOrdinaryBatchScanFailsWhenApplyingSortedIndexFails() {
        ScanFixture fixture = fixture(reader(2));
        when(fixture.scan
                        .snapshotReader
                        .indexFileHandler()
                        .scanBucketEntries(any(Snapshot.class), anySet(), any()))
                .thenThrow(new RuntimeException("corrupt index"));

        assertThatThrownBy(fixture.scan::plan)
                .isInstanceOf(RuntimeException.class)
                .hasMessage("corrupt index");
    }

    @Test
    void testDisabledGlobalIndexUsesOrdinaryDataPlan() {
        ScanFixture fixture = fixture(reader(2), false);

        TableScan.Plan result = fixture.scan.plan();

        assertThat(result.splits()).singleElement().isInstanceOf(DataSplit.class);
    }

    @Test
    void testRejectsNonSplitGlobalIndexResult() {
        ScanFixture fixture = fixture(reader(2));

        assertThatThrownBy(
                        () -> fixture.scan.withGlobalIndexResult(GlobalIndexResult.createEmpty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(GlobalIndexSplitResult.class.getSimpleName());
    }

    @Test
    void testPostProcessPlanSkipsIndexWhenGlobalIndexResultExists() {
        ScanFixture fixture = fixture(reader(2));
        fixture.scan.withGlobalIndexResult(mock(GlobalIndexSplitResult.class));
        TableScan.Plan dataPlan =
                new PlanImpl(
                        null,
                        11L,
                        null,
                        Collections.<Split>singletonList(dataSplit(11, fixture.dataFile)));

        TableScan.Plan result = fixture.scan.postProcessPlan(dataPlan);

        assertThat(result).isSameAs(dataPlan);
    }

    @Test
    void testPostProcessPlanSkipsIndexWhenSnapshotIsMissing() {
        ScanFixture fixture = fixture(reader(2));
        TableScan.Plan dataPlan =
                new PlanImpl(
                        123L,
                        11L,
                        null,
                        Collections.singletonList(dataSplit(11, fixture.dataFile)));

        TableScan.Plan result = fixture.scan.postProcessPlan(dataPlan);

        assertThat(result).isSameAs(dataPlan);
        verify(fixture.scan.snapshotReader.snapshotManager(), never()).snapshot(anyLong());
        verify(fixture.scan.snapshotReader, never()).indexFileHandler();
    }

    @Test
    void testUnindexedFilterSkipsSortedIndexPlanning() {
        ScanFixture fixture = fixture(reader(2));
        Predicate idFilter =
                new PredicateBuilder(tableSchema(true, 2).logicalRowType()).equal(0, 42);
        fixture.scan.withFilter(idFilter);

        TableScan.Plan result = fixture.scan.plan();

        assertThat(result.splits()).singleElement().isInstanceOf(DataSplit.class);
        verify(fixture.scan.snapshotReader, never()).indexFileHandler();
    }

    @Test
    void testRoutesUnindexedBucketKeyBeforeIndexProjection() {
        TableSchema schema = tableSchema(true, 2);
        CoreOptions options = new CoreOptions(schema.options());
        RowType rowType = schema.logicalRowType();
        RowType bucketKeyType = schema.logicalBucketKeyType();
        BucketFunction bucketFunction = BucketFunction.create(options, bucketKeyType);
        InternalRowSerializer serializer = new InternalRowSerializer(bucketKeyType);
        int key0 = -1;
        int key1 = -1;
        for (int key = 0; key0 < 0 || key1 < 0; key++) {
            int bucket = bucketFunction.bucket(serializer.toBinaryRow(GenericRow.of(key)), 2);
            if (bucket == 0 && key0 < 0) {
                key0 = key;
            } else if (bucket == 1 && key1 < 0) {
                key1 = key;
            }
        }

        DataFileMeta data0 = dataFile("data-0", 4);
        DataFileMeta data1 = dataFile("data-1", 4);
        DataSplit split0 = dataSplit(11, 0, data0);
        DataSplit split1 = dataSplit(11, 1, data1);
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.id()).thenReturn(11L);
        when(snapshot.schemaId()).thenReturn(schema.id());
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        when(snapshotManager.latestSnapshot()).thenReturn(snapshot);
        when(snapshotManager.snapshot(11)).thenReturn(snapshot);
        SnapshotReader snapshotReader = mock(SnapshotReader.class, RETURNS_SELF);
        when(snapshotReader.snapshotManager()).thenReturn(snapshotManager);
        when(snapshotReader.hasNonPartitionFilter()).thenReturn(true);
        when(snapshotReader.read())
                .thenReturn(new PlanImpl(null, 11L, snapshot, Arrays.asList(split0, split1)));
        IndexFileHandler indexFileHandler = mock(IndexFileHandler.class);
        when(snapshotReader.indexFileHandler()).thenReturn(indexFileHandler);
        when(indexFileHandler.scanBucketEntries(eq(snapshot), anySet(), any()))
                .thenReturn(
                        Arrays.asList(
                                new IndexManifestEntry(
                                        FileKind.ADD,
                                        BinaryRow.EMPTY_ROW,
                                        0,
                                        payload("btree-0", "data-0", 4)),
                                new IndexManifestEntry(
                                        FileKind.ADD,
                                        BinaryRow.EMPTY_ROW,
                                        1,
                                        payload("btree-1", "data-1", 4))));
        SchemaManager schemaManager = mock(SchemaManager.class);
        when(schemaManager.schema(schema.id())).thenReturn(schema);
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.schema()).thenReturn(schema);
        when(table.schemaManager()).thenReturn(schemaManager);
        when(table.coreOptions()).thenReturn(options);
        when(table.bucketMode()).thenReturn(BucketMode.HASH_FIXED);

        // Case 1: (id = key0 AND f7 = 10) OR (id = key1 AND f7 = 20)
        GlobalIndexReader reader0 = reader(1, 10, 20);
        GlobalIndexReader reader1 = reader(2, 10, 20);
        PrimaryKeyBatchScan scan =
                new PrimaryKeyBatchScan(
                        table,
                        snapshotReader,
                        mock(TableQueryAuth.class),
                        (file, ignoredDefinition, ignoredPayloads, ignoredTotalRowCount) ->
                                file.sourceSplit().bucket() == 0 ? reader0 : reader1);
        PredicateBuilder builder = new PredicateBuilder(rowType);
        scan.withFilter(
                PredicateBuilder.or(
                        PredicateBuilder.and(builder.equal(0, key0), builder.equal(1, 10)),
                        PredicateBuilder.and(builder.equal(0, key1), builder.equal(1, 20))));

        TableScan.Plan compoundPlan = scan.plan();

        assertThat(compoundPlan.splits()).hasSize(2).allMatch(IndexedSplit.class::isInstance);
        verify(reader0).visitEqual(any(), eq(10));
        verify(reader0, never()).visitEqual(any(), eq(20));
        verify(reader1).visitEqual(any(), eq(20));
        verify(reader1, never()).visitEqual(any(), eq(10));

        // Case 2: id = key0 OR f7 = 42
        // bucket 0 falls back to a plain DataSplit without probing f7; bucket 1 probes f7 = 42
        GlobalIndexReader orReader1 = reader(3, 42);
        AtomicInteger reader0Created = new AtomicInteger();
        PrimaryKeyBatchScan orScan =
                new PrimaryKeyBatchScan(
                        table,
                        snapshotReader,
                        mock(TableQueryAuth.class),
                        (file, ignoredDefinition, ignoredPayloads, ignoredTotalRowCount) -> {
                            if (file.sourceSplit().bucket() == 0) {
                                reader0Created.incrementAndGet();
                                return mock(GlobalIndexReader.class);
                            }
                            return orReader1;
                        });
        orScan.withFilter(PredicateBuilder.or(builder.equal(0, key0), builder.equal(1, 42)));

        TableScan.Plan mixedOrPlan = orScan.plan();

        List<Split> mixedOrSplits = mixedOrPlan.splits();
        assertThat(mixedOrSplits).hasSize(2);
        // the bucket no index can serve keeps its planned split unchanged
        assertThat(mixedOrSplits.get(0)).isSameAs(split0);
        assertThat(mixedOrSplits.get(1)).isInstanceOf(IndexedSplit.class);
        assertThat(reader0Created).hasValue(0);
        verify(indexFileHandler)
                .scanBucketEntries(
                        eq(snapshot),
                        eq(Collections.singleton(Pair.of(BinaryRow.EMPTY_ROW, 1))),
                        any());
        verify(orReader1).visitEqual(any(), eq(42));
    }

    private static TableSchema tableSchema(boolean globalIndexEnabled, int bucket) {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), Integer.toString(bucket));
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put(CoreOptions.DELETION_VECTORS_MERGE_ON_READ.key(), "false");
        options.put(CoreOptions.GLOBAL_INDEX_ENABLED.key(), Boolean.toString(globalIndexEnabled));
        options.put(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "f7");
        return new TableSchema(
                5,
                Arrays.asList(
                        new DataField(1, "id", DataTypes.INT().notNull()),
                        new DataField(7, "f7", DataTypes.INT())),
                7,
                Collections.emptyList(),
                Collections.singletonList("id"),
                options,
                null);
    }

    private static ScanFixture fixture(GlobalIndexReader reader) {
        return fixture(reader, true);
    }

    private static ScanFixture fixture(GlobalIndexReader reader, boolean globalIndexEnabled) {
        return fixture(reader, globalIndexEnabled, 2);
    }

    private static ScanFixture fixture(
            GlobalIndexReader reader, boolean globalIndexEnabled, int bucket) {
        TableSchema schema = tableSchema(globalIndexEnabled, bucket);
        CoreOptions options = new CoreOptions(schema.options());
        DataFileMeta dataFile = dataFile("data-1", 4);
        DataSplit dataSplit = dataSplit(11, dataFile);
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.id()).thenReturn(11L);
        when(snapshot.schemaId()).thenReturn(schema.id());
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        when(snapshotManager.latestSnapshot()).thenReturn(snapshot);
        SnapshotReader snapshotReader = mock(SnapshotReader.class, RETURNS_SELF);
        when(snapshotReader.snapshotManager()).thenReturn(snapshotManager);
        when(snapshotReader.hasNonPartitionFilter()).thenReturn(true);
        when(snapshotReader.read())
                .thenReturn(
                        new PlanImpl(
                                123L, 11L, snapshot, Collections.<Split>singletonList(dataSplit)));
        IndexFileHandler indexFileHandler = mock(IndexFileHandler.class);
        when(snapshotReader.indexFileHandler()).thenReturn(indexFileHandler);
        when(indexFileHandler.scanBucketEntries(
                        eq(snapshot),
                        eq(Collections.singleton(Pair.of(BinaryRow.EMPTY_ROW, 0))),
                        any()))
                .thenReturn(
                        Collections.singletonList(
                                new IndexManifestEntry(
                                        FileKind.ADD,
                                        BinaryRow.EMPTY_ROW,
                                        0,
                                        payload("btree-0", "data-1", 4))));
        SchemaManager schemaManager = mock(SchemaManager.class);
        when(schemaManager.schema(schema.id())).thenReturn(schema);
        Predicate predicate = new PredicateBuilder(schema.logicalRowType()).equal(1, 42);
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.schema()).thenReturn(schema);
        when(table.schemaManager()).thenReturn(schemaManager);
        when(table.coreOptions()).thenReturn(options);
        PrimaryKeyBatchScan scan =
                new PrimaryKeyBatchScan(
                        table,
                        snapshotReader,
                        mock(TableQueryAuth.class),
                        (ignoredFile, ignoredDefinition, ignoredPayloads, ignoredTotalRowCount) ->
                                reader);
        scan.withFilter(predicate);
        return new ScanFixture(dataFile, scan, snapshot);
    }

    private static GlobalIndexReader reader(long rowPosition, int... matchingLiterals) {
        RoaringNavigableMap64 positions = new RoaringNavigableMap64();
        positions.add(rowPosition);
        GlobalIndexReader reader = mock(GlobalIndexReader.class);
        if (matchingLiterals.length == 0) {
            when(reader.visitEqual(any(), eq(42)))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.create(positions))));
        } else {
            for (int literal : matchingLiterals) {
                when(reader.visitEqual(any(), eq(literal)))
                        .thenReturn(
                                CompletableFuture.completedFuture(
                                        Optional.of(GlobalIndexResult.create(positions))));
            }
        }
        return reader;
    }

    private static DataSplit dataSplit(long snapshotId, DataFileMeta dataFile) {
        return dataSplit(snapshotId, 0, dataFile);
    }

    private static DataSplit dataSplit(long snapshotId, int bucket, DataFileMeta dataFile) {
        return DataSplit.builder()
                .withSnapshot(snapshotId)
                .withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(bucket)
                .withBucketPath("bucket-" + bucket)
                .withTotalBuckets(2)
                .withDataFiles(Collections.singletonList(dataFile))
                .withDataDeletionFiles(Collections.singletonList(null))
                .isStreaming(false)
                .rawConvertible(true)
                .build();
    }

    private static DataFileMeta dataFile(String fileName, long rowCount) {
        return DataFileMeta.forAppend(
                        fileName,
                        100,
                        rowCount,
                        SimpleStats.EMPTY_STATS,
                        0,
                        0,
                        1,
                        Collections.emptyList(),
                        null,
                        FileSource.COMPACT,
                        null,
                        null,
                        null,
                        null)
                .upgrade(1);
    }

    private static IndexFileMeta payload(String fileName, String sourceName, long sourceRowCount) {
        byte[] sourceMeta =
                new PrimaryKeyIndexSourceMeta(
                                1, new PrimaryKeyIndexSourceFile(sourceName, sourceRowCount))
                        .serialize();
        return new IndexFileMeta(
                BTreeGlobalIndexerFactory.IDENTIFIER,
                fileName,
                100,
                sourceRowCount,
                new GlobalIndexMeta(0, sourceRowCount - 1, 7, null, new byte[] {1}, sourceMeta),
                null);
    }

    private static class ScanFixture {

        private final DataFileMeta dataFile;
        private final PrimaryKeyBatchScan scan;
        private final Snapshot snapshot;

        private ScanFixture(DataFileMeta dataFile, PrimaryKeyBatchScan scan, Snapshot snapshot) {
            this.dataFile = dataFile;
            this.scan = scan;
            this.snapshot = snapshot;
        }
    }
}
