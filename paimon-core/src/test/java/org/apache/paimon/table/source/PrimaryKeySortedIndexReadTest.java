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
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceFile;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceMeta;
import org.apache.paimon.operation.FileStoreWrite;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DVMetaCache;
import org.apache.paimon.utils.SegmentsCache;

import org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end reads for source-backed sorted indexes, residual filters, and deletion vectors. */
class PrimaryKeySortedIndexReadTest extends TableTestBase {

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("score", DataTypes.INT())
                .column("tag", DataTypes.STRING())
                .primaryKey("id")
                .option(CoreOptions.BUCKET.key(), "1")
                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                .option(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "score")
                .build();
    }

    @Test
    void testDeletionVectorAndResidualPredicateRemainActive() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        BinaryString keep = BinaryString.fromString("keep");
        BinaryString drop = BinaryString.fromString("drop");
        write(table, ioManager, GenericRow.of(1, 10, keep), GenericRow.of(2, 10, drop));
        write(table, ioManager, GenericRow.of(3, 10, keep), GenericRow.of(4, 20, keep));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);

        Snapshot compactedSnapshot = table.store().snapshotManager().latestSnapshot();
        assertThat(
                        table.store()
                                .newIndexFileHandler()
                                .scanSourceIndexes(compactedSnapshot, BinaryRow.EMPTY_ROW, 0))
                .isNotEmpty();
        write(
                table,
                ioManager,
                GenericRow.ofKind(org.apache.paimon.types.RowKind.DELETE, 3, 10, keep));

        Snapshot snapshot = table.store().snapshotManager().latestSnapshot();
        List<IndexFileMeta> payloads =
                table.store()
                        .newIndexFileHandler()
                        .scanSourceIndexes(snapshot, BinaryRow.EMPTY_ROW, 0);
        assertThat(payloads).isNotEmpty();

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate predicate = PredicateBuilder.and(builder.equal(1, 10), builder.equal(2, keep));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();

        assertThat(plan.splits())
                .extracting(
                        split ->
                                ((split instanceof IndexedSplit)
                                                ? ((IndexedSplit) split).dataSplit()
                                                : (DataSplit) split)
                                        .dataFiles()
                                        .get(0)
                                        .fileName())
                .allMatch(
                        source ->
                                payloads.stream()
                                        .map(PrimaryKeyIndexSourceMeta::fromIndexFile)
                                        .anyMatch(
                                                meta ->
                                                        meta.sourceFile()
                                                                .fileName()
                                                                .equals(source)));

        assertThat(plan.splits()).anyMatch(IndexedSplit.class::isInstance);
        assertThat(plan.splits())
                .filteredOn(IndexedSplit.class::isInstance)
                .map(IndexedSplit.class::cast)
                .anyMatch(
                        split ->
                                split.dataSplit().deletionFiles().isPresent()
                                        && split.dataSplit().deletionFiles().get().get(0) != null);

        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).containsExactly(1);

        FileStoreTable historicTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.SCAN_SNAPSHOT_ID.key(),
                                Long.toString(compactedSnapshot.id())));
        ReadBuilder historicReadBuilder = historicTable.newReadBuilder().withFilter(predicate);
        TableScan.Plan historicPlan = historicReadBuilder.newScan().plan();
        assertThat(historicPlan.splits()).anyMatch(IndexedSplit.class::isInstance);
        List<Integer> historicIds = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                historicReadBuilder.newRead().executeFilter().createReader(historicPlan)) {
            reader.forEachRemaining(row -> historicIds.add(row.getInt(0)));
        }
        assertThat(historicIds).containsExactlyInAnyOrder(1, 3);
    }

    @Test
    void testTaggedSortedIndexReadAfterSnapshotExpiration() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        BinaryString data = BinaryString.fromString("data");
        write(table, ioManager, GenericRow.of(1, 10, data));
        write(table, ioManager, GenericRow.of(2, 20, data));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);

        Snapshot original = table.snapshotManager().latestSnapshot();
        assertThat(original.indexManifest()).isNotNull();
        table.createTag("indexed", original.id());

        write(table, ioManager, GenericRow.of(3, 10, BinaryString.fromString("later")));
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(original.id())).isFalse();

        FileStoreTable taggedTable =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "indexed"));
        Predicate predicate = new PredicateBuilder(taggedTable.rowType()).equal(1, 10);
        ReadBuilder readBuilder = taggedTable.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();

        assertThat(((SnapshotReader.Plan) plan).snapshot()).isEqualTo(original);
        assertThat(plan.splits()).anyMatch(IndexedSplit.class::isInstance);
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactly(1);
    }

    @Test
    void testSortedIndexPostProcessingAfterSnapshotIdReuse() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        BinaryString data = BinaryString.fromString("data");
        write(table, ioManager, GenericRow.of(1, 10, data));
        write(table, ioManager, GenericRow.of(2, 20, data));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);

        Snapshot original = table.snapshotManager().latestSnapshot();
        assertThat(original.indexManifest()).isNotNull();
        SnapshotReader.Plan originalPlan =
                table.newSnapshotReader().withMode(ScanMode.ALL).withSnapshot(original).read();
        assertThat(originalPlan.snapshot()).isEqualTo(original);

        Predicate predicate = new PredicateBuilder(table.rowType()).equal(1, 10);
        PrimaryKeyBatchScan scan = (PrimaryKeyBatchScan) table.newScan();
        scan.withFilter(predicate);
        TableScan.Plan indexedPlan = scan.postProcessPlan(originalPlan);
        assertThat(indexedPlan.splits()).anyMatch(IndexedSplit.class::isInstance);

        table.rollbackTo(original.id() - 1);
        FileStoreTable writeOnlyTable =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));
        write(writeOnlyTable, ioManager, GenericRow.of(3, 10, BinaryString.fromString("later")));
        Snapshot replacement = table.snapshotManager().latestSnapshot();
        assertThat(replacement.id()).isEqualTo(original.id());
        assertThat(replacement.indexManifest()).isNotEqualTo(original.indexManifest());

        SnapshotReader.Plan processed = (SnapshotReader.Plan) scan.postProcessPlan(originalPlan);

        assertThat(processed.snapshot()).isSameAs(originalPlan.snapshot());
        assertThat(processed.snapshotId()).isEqualTo(original.id());
        assertThat(processed.splits()).containsExactlyElementsOf(indexedPlan.splits());
        List<Integer> ids = new ArrayList<>();
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(processed)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactly(1);
    }

    @Test
    void testReadAfterIndexCompaction() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("score", DataTypes.INT())
                        .column("tag", DataTypes.STRING())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.TARGET_FILE_SIZE.key(), "1 b")
                        .option(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "score")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        BinaryString tag = BinaryString.fromString("tag");
        List<InternalRow> firstBatch = new ArrayList<>();
        List<InternalRow> secondBatch = new ArrayList<>();
        List<Integer> expectedIds = new ArrayList<>();
        for (int id = 1; id <= 2_000; id++) {
            int score = id % 5;
            (id % 2 == 0 ? secondBatch : firstBatch).add(GenericRow.of(id, score, tag));
            if (score == 0) {
                expectedIds.add(id);
            }
        }
        write(table, ioManager, firstBatch.toArray(new InternalRow[0]));
        write(table, ioManager, secondBatch.toArray(new InternalRow[0]));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);

        Snapshot snapshot = table.store().snapshotManager().latestSnapshot();
        List<IndexFileMeta> payloads =
                table.store()
                        .newIndexFileHandler()
                        .scanSourceIndexes(snapshot, BinaryRow.EMPTY_ROW, 0);
        assertThat(payloads)
                .singleElement()
                .satisfies(
                        payload ->
                                assertThat(
                                                PrimaryKeyIndexSourceMeta.fromIndexFile(payload)
                                                        .sourceFiles())
                                        .hasSize(2));

        Predicate predicate = new PredicateBuilder(table.rowType()).equal(1, 0);
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();
        assertThat(plan.splits()).hasSize(2).allMatch(IndexedSplit.class::isInstance);

        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    @Test
    void testBucketKeyPredicatesAcrossBuckets() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("score", DataTypes.INT())
                        .column("tag", DataTypes.STRING())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "4")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "id")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        BinaryString tag = BinaryString.fromString("tag");
        List<InternalRow> firstBatch = new ArrayList<>();
        List<InternalRow> secondBatch = new ArrayList<>();
        for (int id = 0; id < 200; id++) {
            (id % 2 == 0 ? secondBatch : firstBatch).add(GenericRow.of(id, id % 7, tag));
        }
        write(table, ioManager, firstBatch.toArray(new InternalRow[0]));
        write(table, ioManager, secondBatch.toArray(new InternalRow[0]));
        for (int bucket = 0; bucket < 4; bucket++) {
            compact(table, BinaryRow.EMPTY_ROW, bucket, ioManager, true);
        }
        PredicateBuilder builder = new PredicateBuilder(table.rowType());

        table.setManifestCache(
                new SegmentsCache<>(4096, MemorySize.ofMebiBytes(8), Long.MAX_VALUE));
        table.setDVMetaCache(new DVMetaCache(100));
        assertThat(readIds(table, builder.equal(0, 5))).containsExactly(5);
        assertThat(readIds(table, builder.equal(0, 199))).containsExactly(199);

        // more than 20 literals stay a single IN predicate; 200..240 do not exist
        List<Object> keys = new ArrayList<>();
        List<Integer> expected = new ArrayList<>();
        for (int id = 0; id < 250; id += 10) {
            keys.add(id);
            if (id < 200) {
                expected.add(id);
            }
        }
        Predicate in = builder.in(0, keys);
        assertThat(table.newReadBuilder().withFilter(in).newScan().plan().splits())
                .isNotEmpty()
                .allMatch(IndexedSplit.class::isInstance);
        assertThat(readIds(table, in)).containsExactlyInAnyOrderElementsOf(expected);

        // short IN lists become OR of EQUAL
        assertThat(
                        readIds(
                                table,
                                PredicateBuilder.and(
                                        builder.in(0, Arrays.asList(3, 77, 150, 199)),
                                        builder.equal(2, tag))))
                .containsExactlyInAnyOrder(3, 77, 150, 199);

        // an OR with another indexed branch on the bucket key reaches the router
        Predicate or = PredicateBuilder.or(builder.equal(0, 5), builder.greaterThan(0, 190));
        assertThat(table.newReadBuilder().withFilter(or).newScan().plan().splits())
                .isNotEmpty()
                .allMatch(IndexedSplit.class::isInstance);
        List<Integer> orExpected = new ArrayList<>();
        for (int id = 0; id < 200; id++) {
            if (id == 5 || id > 190) {
                orExpected.add(id);
            }
        }
        assertThat(readIds(table, or)).containsExactlyInAnyOrderElementsOf(orExpected);
    }

    @Test
    void testSecondaryIndexBucketRouting() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("score", DataTypes.INT())
                        .column("tag", DataTypes.STRING())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "4")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "score")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        BinaryString tag = BinaryString.fromString("tag");
        List<InternalRow> firstBatch = new ArrayList<>();
        List<InternalRow> secondBatch = new ArrayList<>();
        for (int id = 0; id < 200; id++) {
            (id % 2 == 0 ? secondBatch : firstBatch).add(GenericRow.of(id, id % 7, tag));
        }
        write(table, ioManager, firstBatch.toArray(new InternalRow[0]));
        write(table, ioManager, secondBatch.toArray(new InternalRow[0]));
        for (int bucket = 0; bucket < 4; bucket++) {
            compact(table, BinaryRow.EMPTY_ROW, bucket, ioManager, true);
        }
        PredicateBuilder builder = new PredicateBuilder(table.rowType());

        // id = 5 OR score = 3: non-matching buckets fold to score = 3 and use the score index,
        // while bucket(5) keeps id = 5 OR score = 3 and falls back to a plain DataSplit
        Predicate mixedOr = PredicateBuilder.or(builder.equal(0, 5), builder.equal(1, 3));
        List<Split> mixedOrSplits =
                table.newReadBuilder().withFilter(mixedOr).newScan().plan().splits();
        assertThat(mixedOrSplits).hasSize(4);
        assertThat(mixedOrSplits.stream().filter(IndexedSplit.class::isInstance).count())
                .isEqualTo(3);
        // bucket(5) cannot use the score index; it keeps its raw split instead of
        // single-file merge-read splits
        assertThat(mixedOrSplits.stream().filter(split -> !(split instanceof IndexedSplit)))
                .singleElement()
                .isInstanceOfSatisfying(
                        DataSplit.class, split -> assertThat(split.rawConvertible()).isTrue());
        List<Integer> mixedOrExpected = new ArrayList<>();
        for (int id = 0; id < 200; id++) {
            if (id == 5 || id % 7 == 3) {
                mixedOrExpected.add(id);
            }
        }
        assertThat(readIds(table, mixedOr)).containsExactlyInAnyOrderElementsOf(mixedOrExpected);

        // (id = id0 AND score = s0) OR (id = id1 AND score = s1) prunes the other 2 buckets
        RowType bucketKeyType = table.schema().logicalBucketKeyType();
        BucketFunction bucketFunction = BucketFunction.create(table.coreOptions(), bucketKeyType);
        InternalRowSerializer bucketKeySerializer = new InternalRowSerializer(bucketKeyType);
        int id0 = -1;
        int id1 = -1;
        List<Object> bucket0Keys = new ArrayList<>();
        List<Integer> largeInExpected = new ArrayList<>();
        for (int id = 0; bucket0Keys.size() < 1001 || id0 < 0 || id1 < 0; id++) {
            int bucket =
                    bucketFunction.bucket(bucketKeySerializer.toBinaryRow(GenericRow.of(id)), 4);
            if (bucket == 0) {
                if (id0 < 0 && id < 200) {
                    id0 = id;
                }
                if (bucket0Keys.size() < 1001) {
                    bucket0Keys.add(id);
                    if (id < 200 && id % 7 == 3) {
                        largeInExpected.add(id);
                    }
                }
            } else if (bucket == 1 && id1 < 0 && id < 200) {
                id1 = id;
            }
        }
        Predicate compoundOr =
                PredicateBuilder.or(
                        PredicateBuilder.and(builder.equal(0, id0), builder.equal(1, id0 % 7)),
                        PredicateBuilder.and(builder.equal(0, id1), builder.equal(1, id1 % 7)));
        List<Split> compoundOrSplits =
                table.newReadBuilder().withFilter(compoundOr).newScan().plan().splits();
        assertThat(compoundOrSplits).hasSize(2).allMatch(IndexedSplit.class::isInstance);
        assertThat(readIds(table, compoundOr)).containsExactlyInAnyOrder(id0, id1);

        // >1000 literals bypass BucketSelector; routing still prunes buckets 1..3 to AlwaysFalse
        Predicate largeInAndScore =
                PredicateBuilder.and(builder.in(0, bucket0Keys), builder.equal(1, 3));
        List<Split> largeInSplits =
                table.newReadBuilder().withFilter(largeInAndScore).newScan().plan().splits();
        assertThat(largeInSplits)
                .singleElement()
                .isInstanceOfSatisfying(
                        IndexedSplit.class,
                        split -> assertThat(split.dataSplit().bucket()).isZero());
        assertThat(readIds(table, largeInAndScore))
                .containsExactlyInAnyOrderElementsOf(largeInExpected);
    }

    private static List<Integer> readIds(FileStoreTable table, Predicate predicate)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    @Test
    void testPlanningKeepsBlocksInTableGlobalIndexCache() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        BinaryString tag = BinaryString.fromString("tag");
        write(table, ioManager, GenericRow.of(1, 10, tag), GenericRow.of(2, 20, tag));
        write(table, ioManager, GenericRow.of(3, 10, tag));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        GlobalIndexCache cache = new GlobalIndexCache(1 << 20, 8 << 20);
        table.setGlobalIndexCache(cache);

        Predicate predicate = new PredicateBuilder(table.rowType()).equal(1, 10);
        assertThat(table.newReadBuilder().withFilter(predicate).newScan().plan().splits())
                .isNotEmpty()
                .allMatch(IndexedSplit.class::isInstance);
        // the readers are closed after planning; their blocks stay for the next scan
        assertThat(cache.metadata().retainedBytes()).isPositive();
        assertThat(cache.content().retainedBytes()).isPositive();
    }

    @ParameterizedTest(name = "compaction committed before checkpoint: {0}")
    @ValueSource(booleans = {true, false})
    @SuppressWarnings({"rawtypes", "unchecked"})
    void testIndexAcceptedAtCheckpointSurvivesWriterRestore(boolean compactionCommitted)
            throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        BinaryString tag = BinaryString.fromString("tag");
        write(table, ioManager, GenericRow.of(1, 10, tag), GenericRow.of(2, 20, tag));
        write(table, ioManager, GenericRow.of(3, 10, tag));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        List<String> replacedPayloads =
                sourcePayloads(table).stream()
                        .map(IndexFileMeta::fileName)
                        .collect(Collectors.toList());
        assertThat(replacedPayloads).isNotEmpty();

        // the compaction rewrites the indexed file, so the next index build replaces its payload
        ExecutorService compactExecutor = MoreExecutors.newDirectExecutorService();
        TableWriteImpl<?> write =
                table.newWrite(commitUser)
                        .withIOManager(ioManager)
                        .withCompactExecutor(compactExecutor);
        write.write(GenericRow.of(4, 10, tag));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        if (compactionCommitted) {
            // the build is not waited for here, so the checkpoint below accepts it
            try (TableCommitImpl commit = table.newCommit(commitUser)) {
                commit.commit(1, write.prepareCommit(false, 1));
            }
        }

        // a CDC writer refreshing its schema runs checkpoint, close and restore in process, as
        // StoreSinkWriteImpl#replace does
        List<? extends FileStoreWrite.State<?>> states = write.checkpoint();
        write.close();
        compactExecutor.shutdown();
        catalog.alterTable(identifier(), SchemaChange.addColumn("extra", DataTypes.INT()), false);
        FileStoreTable newTable = getTableDefault();
        TableWriteImpl<?> restored = newTable.newWrite(commitUser).withIOManager(ioManager);
        restored.restore((List) states);
        try (TableCommitImpl commit = newTable.newCommit(commitUser)) {
            commit.commit(2, restored.prepareCommit(false, 2));
        }
        assertThat(restored.prepareCommit(false, 3))
                .flatExtracting(PrimaryKeySortedIndexReadTest::indexChanges)
                .isEmpty();
        restored.close();

        List<IndexFileMeta> payloads = sourcePayloads(newTable);
        assertThat(payloads)
                .extracting(IndexFileMeta::fileName)
                .doesNotContainAnyElementsOf(replacedPayloads);
        assertThat(
                        payloads.stream()
                                .flatMap(
                                        payload ->
                                                PrimaryKeyIndexSourceMeta.fromIndexFile(payload)
                                                        .sourceFiles().stream())
                                .map(PrimaryKeyIndexSourceFile::fileName))
                .containsExactlyInAnyOrderElementsOf(
                        newTable.store().newScan().plan().files().stream()
                                .map(entry -> entry.file().fileName())
                                .collect(Collectors.toList()));

        ReadBuilder readBuilder =
                newTable.newReadBuilder()
                        .withFilter(new PredicateBuilder(newTable.rowType()).equal(1, 10));
        TableScan.Plan plan = readBuilder.newScan().plan();
        assertThat(plan.splits()).isNotEmpty().allMatch(IndexedSplit.class::isInstance);
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactlyInAnyOrder(1, 3, 4);
    }

    private static List<IndexFileMeta> sourcePayloads(FileStoreTable table) {
        return table.store()
                .newIndexFileHandler()
                .scanSourceIndexes(
                        table.snapshotManager().latestSnapshot(), BinaryRow.EMPTY_ROW, 0);
    }

    private static List<IndexFileMeta> indexChanges(CommitMessage message) {
        CommitMessageImpl impl = (CommitMessageImpl) message;
        List<IndexFileMeta> changes = new ArrayList<>();
        changes.addAll(impl.newFilesIncrement().newIndexFiles());
        changes.addAll(impl.newFilesIncrement().deletedIndexFiles());
        changes.addAll(impl.compactIncrement().newIndexFiles());
        changes.addAll(impl.compactIncrement().deletedIndexFiles());
        return changes;
    }

    @Test
    void testReadWithMultiValueIndex() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("tags", DataTypes.ARRAY(DataTypes.STRING()))
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_MULTIVALUE_INDEX_COLUMNS.key(), "tags")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        BinaryString red = BinaryString.fromString("red");
        BinaryString blue = BinaryString.fromString("blue");
        write(
                table,
                ioManager,
                GenericRow.of(1, new GenericArray(new BinaryString[] {red, blue})),
                GenericRow.of(2, new GenericArray(new BinaryString[] {blue})),
                GenericRow.of(3, null));
        write(
                table,
                ioManager,
                GenericRow.of(4, new GenericArray(new BinaryString[0])),
                GenericRow.of(5, new GenericArray(new BinaryString[] {null, red})));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);

        Snapshot snapshot = table.store().snapshotManager().latestSnapshot();
        assertThat(
                        table.store()
                                .newIndexFileHandler()
                                .scanSourceIndexes(snapshot, BinaryRow.EMPTY_ROW, 0))
                .singleElement()
                .extracting(IndexFileMeta::indexType)
                .isEqualTo("multivalue");

        Predicate predicate = new PredicateBuilder(table.rowType()).arrayContains(1, red);
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();
        assertThat(plan.splits()).isNotEmpty().allMatch(IndexedSplit.class::isInstance);

        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactlyInAnyOrder(1, 5);
    }
}
