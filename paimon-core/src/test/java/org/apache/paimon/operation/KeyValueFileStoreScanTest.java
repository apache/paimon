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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.Snapshot;
import org.apache.paimon.TestFileStore;
import org.apache.paimon.TestKeyValueGenerator;
import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.mergetree.compact.DeduplicateMergeFunction;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.stats.SimpleStatsEvolution;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import static org.apache.paimon.stats.SimpleStats.EMPTY_STATS;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link KeyValueFileStoreScan}. */
public class KeyValueFileStoreScanTest {

    private static final int NUM_BUCKETS = 10;

    private TestKeyValueGenerator gen;
    @TempDir java.nio.file.Path tempDir;
    private TestFileStore store;

    @BeforeEach
    public void beforeEach() throws Exception {
        gen = new TestKeyValueGenerator();
        store =
                new TestFileStore.Builder(
                                "avro",
                                tempDir.toString(),
                                NUM_BUCKETS,
                                TestKeyValueGenerator.DEFAULT_PART_TYPE,
                                TestKeyValueGenerator.KEY_TYPE,
                                TestKeyValueGenerator.DEFAULT_ROW_TYPE,
                                TestKeyValueGenerator.TestKeyValueFieldsExtractor.EXTRACTOR,
                                DeduplicateMergeFunction.factory(),
                                null)
                        .build();

        SchemaManager schemaManager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toUri()));
        schemaManager.createTable(
                new Schema(
                        TestKeyValueGenerator.DEFAULT_ROW_TYPE.getFields(),
                        TestKeyValueGenerator.DEFAULT_PART_TYPE.getFieldNames(),
                        TestKeyValueGenerator.getPrimaryKeys(
                                TestKeyValueGenerator.GeneratorMode.MULTI_PARTITIONED),
                        Collections.emptyMap(),
                        null));
    }

    @Test
    public void testWithPartitionFilter() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<KeyValue> data = generateData(random.nextInt(1000) + 1);
        List<BinaryRow> partitions =
                data.stream()
                        .map(kv -> gen.getPartition(kv))
                        .distinct()
                        .collect(Collectors.toList());
        Snapshot snapshot = writeData(data);

        Set<BinaryRow> wantedPartitions = new HashSet<>();
        for (int i = random.nextInt(partitions.size() + 1); i > 0; i--) {
            wantedPartitions.add(partitions.get(random.nextInt(partitions.size())));
        }

        FileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        scan.withPartitionFilter(new ArrayList<>(wantedPartitions));

        Map<BinaryRow, BinaryRow> expected =
                store.toKvMap(
                        wantedPartitions.isEmpty()
                                ? data
                                : data.stream()
                                        .filter(
                                                kv ->
                                                        wantedPartitions.contains(
                                                                gen.getPartition(kv)))
                                        .collect(Collectors.toList()));
        runTestExactMatch(scan, snapshot.id(), expected);
    }

    @Test
    public void testWithKeyFilter() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<KeyValue> data = generateData(random.nextInt(1000) + 1);
        Snapshot snapshot = writeData(data);

        int wantedShopId = data.get(random.nextInt(data.size())).key().getInt(0);

        KeyValueFileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        scan.withKeyFilter(
                new PredicateBuilder(RowType.of(new IntType(false))).equal(0, wantedShopId));

        Map<BinaryRow, BinaryRow> expected =
                store.toKvMap(
                        data.stream()
                                .filter(kv -> kv.key().getInt(0) == wantedShopId)
                                .collect(Collectors.toList()));
        runTestContainsAll(scan, snapshot.id(), expected);
    }

    @Test
    public void testWithValueFilterBucket() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        // 0 <= item <= 999
        List<KeyValue> data = generateData(100, 0, (long) random.nextInt(1000));
        writeData(data, 0);
        // 1000 <= item <= 1999
        data = generateData(100, 0, (long) random.nextInt(1000) + 1000);
        writeData(data, 1);
        // 2000 <= item <= 2999
        data = generateData(100, 0, (long) random.nextInt(1000) + 2000);
        writeData(data, 2);
        // 3000 <= item <= 3999
        data = generateData(100, 0, (long) random.nextInt(1000) + 3000);
        Snapshot snapshot = writeData(data, 3);

        KeyValueFileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        List<ManifestEntry> files = scan.plan().files();

        scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        scan.withValueFilter(
                new PredicateBuilder(TestKeyValueGenerator.DEFAULT_ROW_TYPE)
                        .between(4, 1000L, 1999L));

        List<ManifestEntry> filesFiltered = scan.plan().files();

        assertThat(files.size()).isEqualTo(4);
        assertThat(filesFiltered.size()).isEqualTo(1);
    }

    @Test
    public void testWithValueFilterPartition() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<KeyValue> data = generateData(100, 0, (long) Math.abs(random.nextInt(1000)));
        writeData(data, 0);
        data = generateData(100, 1, (long) Math.abs(random.nextInt(1000)) + 1000);
        writeData(data, 0);
        data = generateData(100, 2, (long) Math.abs(random.nextInt(1000)) + 2000);
        writeData(data, 0);
        data = generateData(100, 3, (long) Math.abs(random.nextInt(1000)) + 3000);
        Snapshot snapshot = writeData(data, 0);

        KeyValueFileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        List<ManifestEntry> files = scan.plan().files();

        scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        scan.withValueFilter(
                new PredicateBuilder(TestKeyValueGenerator.DEFAULT_ROW_TYPE)
                        .between(4, 1000L, 1999L));

        List<ManifestEntry> filesFiltered = scan.plan().files();

        assertThat(files.size()).isEqualTo(4);
        assertThat(filesFiltered.size()).isEqualTo(1);
    }

    @Test
    public void testWithBucket() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<KeyValue> data = generateData(random.nextInt(1000) + 1);
        Snapshot snapshot = writeData(data);

        int wantedBucket = random.nextInt(NUM_BUCKETS);

        FileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        scan.withBucket(wantedBucket);

        Map<BinaryRow, BinaryRow> expected =
                store.toKvMap(
                        data.stream()
                                .filter(kv -> getBucket(kv) == wantedBucket)
                                .collect(Collectors.toList()));
        runTestExactMatch(scan, snapshot.id(), expected);
    }

    @Test
    public void testWithSnapshot() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int numCommits = random.nextInt(10) + 1;
        int wantedCommit = random.nextInt(numCommits);

        List<Snapshot> snapshots = new ArrayList<>();
        List<List<KeyValue>> allData = new ArrayList<>();
        for (int i = 0; i < numCommits; i++) {
            List<KeyValue> data = generateData(random.nextInt(100) + 1);
            snapshots.add(writeData(data));
            allData.add(data);
        }
        long wantedSnapshot = snapshots.get(wantedCommit).id();

        FileStoreScan scan = store.newScan();
        scan.withSnapshot(wantedSnapshot);

        Map<BinaryRow, BinaryRow> expected =
                store.toKvMap(
                        allData.subList(0, wantedCommit + 1).stream()
                                .flatMap(Collection::stream)
                                .collect(Collectors.toList()));
        runTestExactMatch(scan, wantedSnapshot, expected);
    }

    @Test
    public void testDropStatsInPlan() throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<KeyValue> data = generateData(100, 0, (long) Math.abs(random.nextInt(1000)));
        writeData(data, 0);
        data = generateData(100, 1, (long) Math.abs(random.nextInt(1000)) + 1000);
        writeData(data, 0);
        data = generateData(100, 2, (long) Math.abs(random.nextInt(1000)) + 2000);
        writeData(data, 0);
        data = generateData(100, 3, (long) Math.abs(random.nextInt(1000)) + 3000);
        Snapshot snapshot = writeData(data, 0);

        KeyValueFileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id()).dropStats();
        List<ManifestEntry> files = scan.plan().files();

        for (ManifestEntry manifestEntry : files) {
            assertThat(manifestEntry.file().valueStats()).isEqualTo(EMPTY_STATS);
        }
    }

    @Test
    public void testLimitPushdownWithoutValueFilter() throws Exception {
        // Write multiple files to test limit pushdown
        List<KeyValue> data1 = generateData(50);
        writeData(data1);
        List<KeyValue> data2 = generateData(50);
        writeData(data2);
        List<KeyValue> data3 = generateData(50);
        Snapshot snapshot = writeData(data3);

        // Without limit, should read all files
        KeyValueFileStoreScan scanWithoutLimit = store.newScan();
        scanWithoutLimit.withSnapshot(snapshot.id());
        List<ManifestEntry> filesWithoutLimit = scanWithoutLimit.plan().files();
        int totalFiles = filesWithoutLimit.size();
        assertThat(totalFiles).isGreaterThan(0);

        // With limit, should read fewer files (limit pushdown should work)
        KeyValueFileStoreScan scanWithLimit = store.newScan();
        scanWithLimit.withSnapshot(snapshot.id()).withLimit(10);
        List<ManifestEntry> filesWithLimit = scanWithLimit.plan().files();
        // Limit pushdown should reduce the number of files read
        assertThat(filesWithLimit.size()).isLessThanOrEqualTo(totalFiles);
        assertThat(filesWithLimit.size()).isGreaterThan(0);
    }

    @Test
    public void testLimitPushdownWithValueFilter() throws Exception {
        // Write data with different item values
        List<KeyValue> data1 = generateData(50, 0, 100L);
        writeData(data1);
        List<KeyValue> data2 = generateData(50, 0, 200L);
        writeData(data2);
        List<KeyValue> data3 = generateData(50, 0, 300L);
        Snapshot snapshot = writeData(data3);

        // Without valueFilter, limit pushdown should work
        KeyValueFileStoreScan scanWithoutFilter = store.newScan();
        scanWithoutFilter.withSnapshot(snapshot.id()).withLimit(10);
        List<ManifestEntry> filesWithoutFilter = scanWithoutFilter.plan().files();
        int totalFilesWithoutFilter = filesWithoutFilter.size();
        assertThat(totalFilesWithoutFilter).isGreaterThan(0);

        // With valueFilter, limit pushdown should still work.
        KeyValueFileStoreScan scanWithFilter = store.newScan();
        scanWithFilter.withSnapshot(snapshot.id());
        scanWithFilter.withValueFilter(
                new PredicateBuilder(TestKeyValueGenerator.DEFAULT_ROW_TYPE)
                        .between(4, 100L, 200L));
        scanWithFilter.withLimit(10);
        List<ManifestEntry> filesWithFilter = scanWithFilter.plan().files();

        // Limit pushdown should work with valueFilter
        // The number of files should be less than or equal to the total files after filtering
        assertThat(filesWithFilter.size()).isGreaterThan(0);
        assertThat(filesWithFilter.size()).isLessThanOrEqualTo(totalFilesWithoutFilter);
    }

    @Test
    public void testLimitPushdownWithKeyFilter() throws Exception {
        List<KeyValue> data = generateData(200);
        Snapshot snapshot = writeData(data);

        Predicate keyPredicate =
                new PredicateBuilder(RowType.of(new IntType(false)))
                        .equal(0, data.get(0).key().getInt(0));

        // baseline: keyFilter without limit
        KeyValueFileStoreScan scanFilterOnly = store.newScan();
        scanFilterOnly.withSnapshot(snapshot.id());
        scanFilterOnly.withKeyFilter(keyPredicate);
        int filteredFiles = scanFilterOnly.plan().files().size();
        assertThat(filteredFiles).isGreaterThan(0);

        // keyFilter + limit: early-stop by rowCount() is unsafe, should be disabled
        KeyValueFileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id());
        scan.withKeyFilter(keyPredicate);
        scan.withLimit(5);

        assertThat(scan.limitPushdownEnabled()).isFalse();
        assertThat(scan.plan().files().size()).isEqualTo(filteredFiles);
    }

    @Test
    public void testLimitPushdownMultipleBuckets() throws Exception {
        // Write data to multiple buckets to test limit pushdown across buckets
        List<KeyValue> data1 = generateData(30);
        writeData(data1);
        List<KeyValue> data2 = generateData(30);
        writeData(data2);
        List<KeyValue> data3 = generateData(30);
        Snapshot snapshot = writeData(data3);

        // Without limit, should read all files
        KeyValueFileStoreScan scanWithoutLimit = store.newScan();
        scanWithoutLimit.withSnapshot(snapshot.id());
        List<ManifestEntry> filesWithoutLimit = scanWithoutLimit.plan().files();
        int totalFiles = filesWithoutLimit.size();
        assertThat(totalFiles).isGreaterThan(0);

        // With limit, should read fewer files (limit pushdown should work across buckets)
        KeyValueFileStoreScan scanWithLimit = store.newScan();
        scanWithLimit.withSnapshot(snapshot.id()).withLimit(20);
        List<ManifestEntry> filesWithLimit = scanWithLimit.plan().files();
        // Limit pushdown should reduce the number of files read
        assertThat(filesWithLimit.size()).isLessThanOrEqualTo(totalFiles);
        assertThat(filesWithLimit.size()).isGreaterThan(0);
    }

    @Test
    public void testLimitPushdownWithSmallLimit() throws Exception {
        // Test limit pushdown with a very small limit
        List<KeyValue> data1 = generateData(100);
        writeData(data1);
        List<KeyValue> data2 = generateData(100);
        writeData(data2);
        Snapshot snapshot = writeData(data2);

        KeyValueFileStoreScan scan = store.newScan();
        scan.withSnapshot(snapshot.id()).withLimit(1);
        List<ManifestEntry> files = scan.plan().files();
        // Should read at least one file, but fewer than all files
        assertThat(files.size()).isGreaterThan(0);
    }

    @Test
    public void testLimitPushdownWithLargeLimit() throws Exception {
        // Test limit pushdown with a large limit (larger than total rows)
        List<KeyValue> data1 = generateData(50);
        writeData(data1);
        List<KeyValue> data2 = generateData(50);
        Snapshot snapshot = writeData(data2);

        KeyValueFileStoreScan scanWithoutLimit = store.newScan();
        scanWithoutLimit.withSnapshot(snapshot.id());
        List<ManifestEntry> filesWithoutLimit = scanWithoutLimit.plan().files();
        int totalFiles = filesWithoutLimit.size();

        KeyValueFileStoreScan scanWithLimit = store.newScan();
        scanWithLimit.withSnapshot(snapshot.id()).withLimit(10000);
        List<ManifestEntry> filesWithLimit = scanWithLimit.plan().files();
        // With a large limit, should read all files
        assertThat(filesWithLimit.size()).isEqualTo(totalFiles);
    }

    @Test
    public void testLimitPushdownWithPartialUpdateMergeEngine() throws Exception {
        // Test that limit pushdown is disabled for PARTIAL_UPDATE merge engine
        // Create a store with PARTIAL_UPDATE merge engine by setting it in schema options
        SchemaManager schemaManager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toUri()));
        Schema schema =
                new Schema(
                        TestKeyValueGenerator.DEFAULT_ROW_TYPE.getFields(),
                        TestKeyValueGenerator.DEFAULT_PART_TYPE.getFieldNames(),
                        TestKeyValueGenerator.getPrimaryKeys(
                                TestKeyValueGenerator.GeneratorMode.MULTI_PARTITIONED),
                        Collections.singletonMap(CoreOptions.MERGE_ENGINE.key(), "partial-update"),
                        null);
        TableSchema tableSchema = SchemaUtils.forceCommit(schemaManager, schema);

        TestFileStore storePartialUpdate =
                new TestFileStore.Builder(
                                "avro",
                                tempDir.toString(),
                                NUM_BUCKETS,
                                TestKeyValueGenerator.DEFAULT_PART_TYPE,
                                TestKeyValueGenerator.KEY_TYPE,
                                TestKeyValueGenerator.DEFAULT_ROW_TYPE,
                                TestKeyValueGenerator.TestKeyValueFieldsExtractor.EXTRACTOR,
                                DeduplicateMergeFunction.factory(),
                                tableSchema)
                        .build();

        List<KeyValue> data1 = generateData(50);
        writeData(data1, storePartialUpdate);
        List<KeyValue> data2 = generateData(50);
        Snapshot snapshot = writeData(data2, storePartialUpdate);

        KeyValueFileStoreScan scan = storePartialUpdate.newScan();
        scan.withSnapshot(snapshot.id()).withLimit(10);
        // supportsLimitPushManifestEntries should return false for PARTIAL_UPDATE
        assertThat(scan.limitPushdownEnabled()).isFalse();

        // Should read all files since limit pushdown is disabled
        KeyValueFileStoreScan scanWithoutLimit = storePartialUpdate.newScan();
        scanWithoutLimit.withSnapshot(snapshot.id());
        List<ManifestEntry> filesWithoutLimit = scanWithoutLimit.plan().files();
        int totalFiles = filesWithoutLimit.size();

        List<ManifestEntry> filesWithLimit = scan.plan().files();
        assertThat(filesWithLimit.size()).isEqualTo(totalFiles);
    }

    @Test
    public void testLimitPushdownWithAggregateMergeEngine() throws Exception {
        // Test that limit pushdown is disabled for AGGREGATE merge engine
        SchemaManager schemaManager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toUri()));
        Schema schema =
                new Schema(
                        TestKeyValueGenerator.DEFAULT_ROW_TYPE.getFields(),
                        TestKeyValueGenerator.DEFAULT_PART_TYPE.getFieldNames(),
                        TestKeyValueGenerator.getPrimaryKeys(
                                TestKeyValueGenerator.GeneratorMode.MULTI_PARTITIONED),
                        Collections.singletonMap(CoreOptions.MERGE_ENGINE.key(), "aggregation"),
                        null);
        TableSchema tableSchema = SchemaUtils.forceCommit(schemaManager, schema);

        TestFileStore storeAggregate =
                new TestFileStore.Builder(
                                "avro",
                                tempDir.toString(),
                                NUM_BUCKETS,
                                TestKeyValueGenerator.DEFAULT_PART_TYPE,
                                TestKeyValueGenerator.KEY_TYPE,
                                TestKeyValueGenerator.DEFAULT_ROW_TYPE,
                                TestKeyValueGenerator.TestKeyValueFieldsExtractor.EXTRACTOR,
                                DeduplicateMergeFunction.factory(),
                                tableSchema)
                        .build();

        List<KeyValue> data1 = generateData(50);
        writeData(data1, storeAggregate);
        List<KeyValue> data2 = generateData(50);
        Snapshot snapshot = writeData(data2, storeAggregate);

        KeyValueFileStoreScan scan = storeAggregate.newScan();
        scan.withSnapshot(snapshot.id()).withLimit(10);
        // supportsLimitPushManifestEntries should return false for AGGREGATE
        assertThat(scan.limitPushdownEnabled()).isFalse();

        // Should read all files since limit pushdown is disabled
        KeyValueFileStoreScan scanWithoutLimit = storeAggregate.newScan();
        scanWithoutLimit.withSnapshot(snapshot.id());
        List<ManifestEntry> filesWithoutLimit = scanWithoutLimit.plan().files();
        int totalFiles = filesWithoutLimit.size();

        List<ManifestEntry> filesWithLimit = scan.plan().files();
        assertThat(filesWithLimit.size()).isEqualTo(totalFiles);
    }

    @Test
    public void testLimitPushdownWithDeletionVectors() throws Exception {
        // Test that limit pushdown is disabled when deletion vectors are enabled
        SchemaManager schemaManager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toUri()));
        Schema schema =
                new Schema(
                        TestKeyValueGenerator.DEFAULT_ROW_TYPE.getFields(),
                        TestKeyValueGenerator.DEFAULT_PART_TYPE.getFieldNames(),
                        TestKeyValueGenerator.getPrimaryKeys(
                                TestKeyValueGenerator.GeneratorMode.MULTI_PARTITIONED),
                        Collections.singletonMap(
                                CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"),
                        null);
        TableSchema tableSchema = SchemaUtils.forceCommit(schemaManager, schema);

        TestFileStore storeWithDV =
                new TestFileStore.Builder(
                                "avro",
                                tempDir.toString(),
                                NUM_BUCKETS,
                                TestKeyValueGenerator.DEFAULT_PART_TYPE,
                                TestKeyValueGenerator.KEY_TYPE,
                                TestKeyValueGenerator.DEFAULT_ROW_TYPE,
                                TestKeyValueGenerator.TestKeyValueFieldsExtractor.EXTRACTOR,
                                DeduplicateMergeFunction.factory(),
                                tableSchema)
                        .build();

        KeyValueFileStoreScan scan = storeWithDV.newScan();
        scan.withLimit(10);
        // supportsLimitPushManifestEntries should return false when deletion vectors are enabled
        assertThat(scan.limitPushdownEnabled()).isFalse();
    }

    private void runTestExactMatch(
            FileStoreScan scan, Long expectedSnapshotId, Map<BinaryRow, BinaryRow> expected)
            throws Exception {
        Map<BinaryRow, BinaryRow> actual = getActualKvMap(scan, expectedSnapshotId);
        assertThat(actual).isEqualTo(expected);
    }

    private void runTestContainsAll(
            FileStoreScan scan, Long expectedSnapshotId, Map<BinaryRow, BinaryRow> expected)
            throws Exception {
        Map<BinaryRow, BinaryRow> actual = getActualKvMap(scan, expectedSnapshotId);
        for (Map.Entry<BinaryRow, BinaryRow> entry : expected.entrySet()) {
            assertThat(actual).containsKey(entry.getKey());
            assertThat(actual.get(entry.getKey())).isEqualTo(entry.getValue());
        }
    }

    private Map<BinaryRow, BinaryRow> getActualKvMap(FileStoreScan scan, Long expectedSnapshotId)
            throws Exception {
        FileStoreScan.Plan plan = scan.plan();
        Snapshot snapshot = plan.snapshot();
        assertThat(snapshot == null ? null : snapshot.id()).isEqualTo(expectedSnapshotId);

        List<KeyValue> actualKvs = store.readKvsFromManifestEntries(plan.files(), false);
        gen.sort(actualKvs);
        return store.toKvMap(actualKvs);
    }

    @Test
    void testLimitPushdownWithFilter() throws Exception {
        int numFiles = 10;
        int rowsPerFile = 100;

        Snapshot snapshot = null;
        for (int bucket = 0; bucket < numFiles; bucket++) {
            List<KeyValue> data = new ArrayList<>();
            for (int i = 0; i < rowsPerFile; i++) {
                data.add(gen.nextInsert("", 0, (long) i, null, null));
            }
            snapshot = writeData(data, bucket);
        }

        KeyValueFileStoreScan scanAll = store.newScan();
        scanAll.withSnapshot(snapshot.id());
        List<ManifestEntry> allFiles = scanAll.plan().files();
        assertThat(allFiles.size()).isEqualTo(numFiles);

        KeyValueFileStoreScan scanFilterOnly = store.newScan();
        scanFilterOnly.withSnapshot(snapshot.id());
        scanFilterOnly.withValueFilter(
                new PredicateBuilder(TestKeyValueGenerator.DEFAULT_ROW_TYPE).equal(4, 50L));
        List<ManifestEntry> filteredFiles = scanFilterOnly.plan().files();
        assertThat(filteredFiles.size()).isEqualTo(numFiles); // no file eliminated by stats

        KeyValueFileStoreScan scanWithLimit = store.newScan();
        scanWithLimit.withSnapshot(snapshot.id());
        scanWithLimit.withValueFilter(
                new PredicateBuilder(TestKeyValueGenerator.DEFAULT_ROW_TYPE).equal(4, 50L));
        scanWithLimit.withLimit(5);

        assertThat(scanWithLimit.limitPushdownEnabled()).isFalse();

        List<ManifestEntry> limitedFiles = scanWithLimit.plan().files();

        assertThat(limitedFiles.size())
                .as(
                        "When filter is present, limit pushdown should be disabled, returning all files")
                .isEqualTo(numFiles);
    }

    @Test
    public void testCompositePrimaryKeyTuplePruningCrossPrefixFiles() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_tuple_2col").toUri());
        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT().notNull())
                                .column("k1", DataTypes.BIGINT().notNull())
                                .column("v", DataTypes.STRING())
                                .primaryKey("k0", "k1")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .option(CoreOptions.WRITE_ONLY.key(), "true")
                                .build());

        // File 1: [(1, 100), (2, 10)] -> per-column keyStats: k0 in [1, 2], k1 in [10, 100]
        writeBatch(
                table,
                GenericRow.of(1, 100L, BinaryString.fromString("a")),
                GenericRow.of(2, 10L, BinaryString.fromString("b")));
        // File 2: [(2, 20), (2, 30), (3, 5)] -> per-column keyStats: k0 in [2, 3], k1 in [5, 30]
        // Including (3, 5) ensures column-wise keyStats alone retains BOTH files for k0 = 2 AND
        // k1 < 15 as well, proving upper-bound tuple pruning is genuinely responsible for dropping
        // File 2.
        writeBatch(
                table,
                GenericRow.of(2, 20L, BinaryString.fromString("c")),
                GenericRow.of(2, 30L, BinaryString.fromString("target")),
                GenericRow.of(3, 5L, BinaryString.fromString("d")));

        // Verify per-column keyStats alone keeps BOTH files for =, >, <, and BETWEEN.
        RowType pkType = table.schema().logicalTrimmedPrimaryKeysType();
        PredicateBuilder keyPb = new PredicateBuilder(pkType);
        Predicate eqKeyPredicate = PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 30L));
        Predicate gtKeyPredicate =
                PredicateBuilder.and(keyPb.equal(0, 2), keyPb.greaterThan(1, 15L));
        Predicate ltKeyPredicate = PredicateBuilder.and(keyPb.equal(0, 2), keyPb.lessThan(1, 15L));
        Predicate betweenKeyPredicate =
                PredicateBuilder.and(
                        keyPb.equal(0, 2), keyPb.greaterOrEqual(1, 20L), keyPb.lessOrEqual(1, 40L));
        List<ManifestEntry> allEntries =
                ((PrimaryKeyFileStoreTable) table).store().newScan().plan().files();
        assertThat(allEntries).hasSize(2);
        SimpleStatsEvolution keyStatsEvolution = new SimpleStatsEvolution(pkType, null, null);
        assertThat(countColStatsMatches(allEntries, keyStatsEvolution, eqKeyPredicate))
                .isEqualTo(2L);
        assertThat(countColStatsMatches(allEntries, keyStatsEvolution, gtKeyPredicate))
                .isEqualTo(2L);
        assertThat(countColStatsMatches(allEntries, keyStatsEvolution, ltKeyPredicate))
                .isEqualTo(2L);
        assertThat(countColStatsMatches(allEntries, keyStatsEvolution, betweenKeyPredicate))
                .isEqualTo(2L);

        // With lexicographic tuple pruning, only File 2 survives (2 files -> 1 file).
        PredicateBuilder pb = new PredicateBuilder(table.rowType());
        Predicate tableFilter = PredicateBuilder.and(pb.equal(1, 30L), pb.equal(0, 2));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(tableFilter);
        TableScan.Plan plan = readBuilder.newScan().plan();
        List<DataFileMeta> scannedFiles = collectFiles(plan);
        assertThat(scannedFiles).hasSize(1);
        assertThat(scannedFiles.get(0).minKey().getInt(0)).isEqualTo(2);
        assertThat(scannedFiles.get(0).minKey().getLong(1)).isEqualTo(20L);
        assertThat(readValues(readBuilder, plan)).containsExactly("target");

        // Trailing range bounds: k0 = 2 AND k1 > 15 prunes File 1; k0 = 2 AND k1 < 15 prunes File
        // 2.
        List<DataFileMeta> gtFiles =
                collectFiles(
                        table.newReadBuilder()
                                .withFilter(
                                        PredicateBuilder.and(
                                                pb.equal(0, 2), pb.greaterThan(1, 15L)))
                                .newScan()
                                .plan());
        assertThat(gtFiles).hasSize(1);
        assertThat(gtFiles.get(0).minKey().getLong(1)).isEqualTo(20L);

        ReadBuilder ltReadBuilder =
                table.newReadBuilder()
                        .withFilter(PredicateBuilder.and(pb.equal(0, 2), pb.lessThan(1, 15L)));
        TableScan.Plan ltPlan = ltReadBuilder.newScan().plan();
        List<DataFileMeta> ltFiles = collectFiles(ltPlan);
        assertThat(ltFiles).hasSize(1);
        assertThat(ltFiles.get(0).maxKey().getLong(1)).isEqualTo(10L);
        assertThat(readValues(ltReadBuilder, ltPlan)).containsExactly("b");

        // BETWEEN on trailing column: k0 = 2 AND k1 BETWEEN 20 AND 40 keeps File 2 only.
        List<DataFileMeta> betweenFiles =
                collectFiles(
                        table.newReadBuilder()
                                .withFilter(
                                        PredicateBuilder.and(
                                                pb.equal(0, 2),
                                                pb.greaterOrEqual(1, 20L),
                                                pb.lessOrEqual(1, 40L)))
                                .newScan()
                                .plan());
        assertThat(betweenFiles).hasSize(1);
        assertThat(betweenFiles.get(0).minKey().getLong(1)).isEqualTo(20L);
    }

    @Test
    public void testPartitionedReorderedCompositePrimaryKeyTuplePruning() throws Exception {
        // Table columns (b, dt, v, a), partition key (dt), primary key (dt, a, b),
        // trimmed primary key (a, b): exercises real table-to-trimmed-PK field remapping.
        Path tablePath = new Path(tempDir.resolve("pk_tuple_partitioned_reordered").toUri());
        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("b", DataTypes.BIGINT().notNull())
                                .column("dt", DataTypes.STRING().notNull())
                                .column("v", DataTypes.STRING())
                                .column("a", DataTypes.INT().notNull())
                                .partitionKeys("dt")
                                .primaryKey("dt", "a", "b")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .option(CoreOptions.WRITE_ONLY.key(), "true")
                                .build());

        BinaryString dt = BinaryString.fromString("2026-01-01");
        // File 1: trimmed PKs [(1, 100), (2, 10)]
        writeBatch(
                table,
                GenericRow.of(100L, dt, BinaryString.fromString("f1a"), 1),
                GenericRow.of(10L, dt, BinaryString.fromString("f1b"), 2));
        // File 2: trimmed PKs [(2, 20), (2, 30), (3, 5)]
        writeBatch(
                table,
                GenericRow.of(20L, dt, BinaryString.fromString("f2a"), 2),
                GenericRow.of(30L, dt, BinaryString.fromString("partitioned-hit"), 2),
                GenericRow.of(5L, dt, BinaryString.fromString("f2b"), 3));

        // Build predicate against table.rowType() (not logicalTrimmedPrimaryKeysType()).
        PredicateBuilder pb = new PredicateBuilder(table.rowType());
        Predicate eqFilter =
                PredicateBuilder.and(
                        pb.equal(pb.indexOf("dt"), dt),
                        pb.equal(pb.indexOf("b"), 30L),
                        pb.equal(pb.indexOf("a"), 2));
        ReadBuilder eqReadBuilder = table.newReadBuilder().withFilter(eqFilter);
        TableScan.Plan eqPlan = eqReadBuilder.newScan().plan();
        assertThat(collectFiles(eqPlan)).hasSize(1);
        assertThat(readColumn(eqReadBuilder, eqPlan, pb.indexOf("v")))
                .containsExactly("partitioned-hit");

        Predicate ltFilter =
                PredicateBuilder.and(
                        pb.equal(pb.indexOf("dt"), dt),
                        pb.equal(pb.indexOf("a"), 2),
                        pb.lessThan(pb.indexOf("b"), 15L));
        ReadBuilder ltReadBuilder = table.newReadBuilder().withFilter(ltFilter);
        TableScan.Plan ltPlan = ltReadBuilder.newScan().plan();
        assertThat(collectFiles(ltPlan)).hasSize(1);
        assertThat(readColumn(ltReadBuilder, ltPlan, pb.indexOf("v"))).containsExactly("f1b");
    }

    @Test
    public void testCompositeThreeColumnPrimaryKeyTuplePruning() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_tuple_3col").toUri());
        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT().notNull())
                                .column("k1", DataTypes.STRING().notNull())
                                .column("k2", DataTypes.BIGINT().notNull())
                                .column("v", DataTypes.STRING())
                                .primaryKey("k0", "k1", "k2")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .option(CoreOptions.WRITE_ONLY.key(), "true")
                                .build());

        // Three files spanning adjacent composite prefixes.
        writeBatch(
                table,
                GenericRow.of(
                        1, BinaryString.fromString("z"), 999L, BinaryString.fromString("f1a")),
                GenericRow.of(
                        2, BinaryString.fromString("b"), 10L, BinaryString.fromString("f1b")));
        writeBatch(
                table,
                GenericRow.of(2, BinaryString.fromString("b"), 20L, BinaryString.fromString("f2a")),
                GenericRow.of(2, BinaryString.fromString("b"), 30L, BinaryString.fromString("hit")),
                GenericRow.of(
                        2, BinaryString.fromString("b"), 40L, BinaryString.fromString("f2b")));
        writeBatch(
                table,
                GenericRow.of(2, BinaryString.fromString("b"), 50L, BinaryString.fromString("f3a")),
                GenericRow.of(3, BinaryString.fromString("a"), 1L, BinaryString.fromString("f3b")));

        PredicateBuilder pb = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        pb.equal(2, 30L),
                        pb.equal(0, 2),
                        pb.equal(1, BinaryString.fromString("b")));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(filter);
        TableScan.Plan plan = readBuilder.newScan().plan();
        assertThat(collectFiles(plan)).hasSize(1);
        assertThat(readValues(readBuilder, plan)).containsExactly("hit");
    }

    @Test
    public void testWithKeyFilterResetAndOverride() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_tuple_reset").toUri());
        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT().notNull())
                                .column("k1", DataTypes.BIGINT().notNull())
                                .column("v", DataTypes.STRING())
                                .primaryKey("k0", "k1")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .option(CoreOptions.WRITE_ONLY.key(), "true")
                                .build());

        writeBatch(
                table,
                GenericRow.of(1, 100L, BinaryString.fromString("a")),
                GenericRow.of(2, 10L, BinaryString.fromString("b")));
        writeBatch(
                table,
                GenericRow.of(2, 20L, BinaryString.fromString("c")),
                GenericRow.of(3, 50L, BinaryString.fromString("d")));

        KeyValueFileStoreScan scan = ((PrimaryKeyFileStoreTable) table).store().newScan();
        PredicateBuilder keyPb =
                new PredicateBuilder(table.schema().logicalTrimmedPrimaryKeysType());

        // 1. Targets File 2 only.
        scan.withKeyFilter(PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 30L)));
        List<ManifestEntry> files1 = scan.plan().files();
        assertThat(files1).hasSize(1);
        assertThat(files1.get(0).file().minKey().getLong(1)).isEqualTo(20L);

        // 2. Override to target File 1 only.
        scan.withKeyFilter(PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 10L)));
        List<ManifestEntry> files2 = scan.plan().files();
        assertThat(files2).hasSize(1);
        assertThat(files2.get(0).file().maxKey().getLong(1)).isEqualTo(10L);

        // 3. Override to non-tuple-prunable single-column filter -> resets tuple filter.
        scan.withKeyFilter(keyPb.equal(0, 2));
        assertThat(scan.plan().files()).hasSize(2);

        // 4. Reset to null -> returns all files.
        scan.withKeyFilter(PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 30L)));
        assertThat(scan.plan().files()).hasSize(1);
        scan.withKeyFilter(null);
        assertThat(scan.plan().files()).hasSize(2);
    }

    @Test
    public void testPkClusteringOverrideDisablesTuplePruning() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_clustering_override").toUri());
        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT().notNull())
                                .column("k1", DataTypes.INT().notNull())
                                .column("c0", DataTypes.INT())
                                .column("c1", DataTypes.INT())
                                .primaryKey("k0", "k1")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                                .option(CoreOptions.CLUSTERING_COLUMNS.key(), "c0,c1")
                                .option(CoreOptions.PK_CLUSTERING_OVERRIDE.key(), "true")
                                .build());

        KeyValueFileStoreScan scan = ((PrimaryKeyFileStoreTable) table).store().newScan();
        RowType pkType = table.schema().logicalTrimmedPrimaryKeysType();
        PredicateBuilder keyPb = new PredicateBuilder(pkType);
        scan.withKeyFilter(PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 30)));

        // Simulate a clustering file whose minKey/maxKey store clustering bounds [(1, 100), (2,
        // 10)]
        // while keyStats holds the true primary-key ranges k0 in [1, 2], k1 in [10, 100].
        InternalRowSerializer serializer = new InternalRowSerializer(pkType);
        BinaryRow clusterMin = serializer.toBinaryRow(GenericRow.of(1, 100)).copy();
        BinaryRow clusterMax = serializer.toBinaryRow(GenericRow.of(2, 10)).copy();
        SimpleStats pkKeyStats =
                new SimpleStats(
                        serializer.toBinaryRow(GenericRow.of(1, 10)).copy(),
                        serializer.toBinaryRow(GenericRow.of(2, 100)).copy(),
                        BinaryArray.fromLongArray(new Long[] {0L, 0L}));
        DataFileMeta clusteringFile =
                DataFileMeta.create(
                        "clustering-file.parquet",
                        1024L,
                        2L,
                        clusterMin,
                        clusterMax,
                        pkKeyStats,
                        EMPTY_STATS,
                        0L,
                        1L,
                        table.schema().id(),
                        1,
                        Collections.emptyList(),
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        ManifestEntry entry =
                ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, 1, clusteringFile);

        // Must NOT be pruned when pkClusteringOverride is enabled.
        assertThat(scan.filterByStats(entry)).isTrue();

        // Contrast: without pkClusteringOverride, the same entry IS pruned by KeyTupleFilter.
        Path normalPath = new Path(tempDir.resolve("pk_clustering_disabled").toUri());
        FileStoreTable normalTable =
                createPkTable(
                        normalPath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT().notNull())
                                .column("k1", DataTypes.INT().notNull())
                                .column("c0", DataTypes.INT())
                                .column("c1", DataTypes.INT())
                                .primaryKey("k0", "k1")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .build());
        KeyValueFileStoreScan normalScan =
                ((PrimaryKeyFileStoreTable) normalTable).store().newScan();
        normalScan.withKeyFilter(PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 30)));
        assertThat(normalScan.filterByStats(entry)).isFalse();
    }

    @Test
    public void testTuplePruningSkipsPostponeBucketUnsortedFiles() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_postpone_bucket").toUri());
        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT().notNull())
                                .column("k1", DataTypes.BIGINT().notNull())
                                .column("v", DataTypes.STRING())
                                .primaryKey("k0", "k1")
                                .option(
                                        CoreOptions.BUCKET.key(),
                                        String.valueOf(BucketMode.POSTPONE_BUCKET))
                                .build());

        // PostponeBucketWriter writes rows unsorted; minKey is first row (1, 100) and maxKey is
        // last row (2, 10), even though (2, 30) sits in the middle!
        writeBatch(
                table,
                GenericRow.of(1, 100L, BinaryString.fromString("first")),
                GenericRow.of(2, 30L, BinaryString.fromString("middle-target")),
                GenericRow.of(2, 10L, BinaryString.fromString("last")));

        KeyValueFileStoreScan scan = ((PrimaryKeyFileStoreTable) table).store().newScan();
        PredicateBuilder keyPb =
                new PredicateBuilder(table.schema().logicalTrimmedPrimaryKeysType());
        scan.withKeyFilter(PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 30L)));

        List<ManifestEntry> entries = scan.plan().files();
        assertThat(entries).hasSize(1);
        ManifestEntry retained = entries.get(0);
        assertThat(retained.bucket()).isEqualTo(BucketMode.POSTPONE_BUCKET);
        assertThat(retained.file().maxKey().getLong(1)).isEqualTo(10L);

        // Verify the matching row (2, 30, "middle-target") is physically present in the retained
        // unsorted postpone-bucket file.
        DataSplit split =
                DataSplit.builder()
                        .withPartition(retained.partition())
                        .withBucket(retained.bucket())
                        .withBucketPath("bucket-postpone")
                        .withTotalBuckets(retained.totalBuckets())
                        .withDataFiles(Collections.singletonList(retained.file()))
                        .rawConvertible(true)
                        .build();
        List<String> matchingValues = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                ((PrimaryKeyFileStoreTable) table)
                        .store()
                        .newBatchRawFileRead()
                        .createReader(split)) {
            reader.forEachRemaining(
                    row -> {
                        if (row.getInt(0) == 2 && row.getLong(1) == 30L) {
                            matchingValues.add(row.getString(2).toString());
                        }
                    });
        }
        assertThat(matchingValues).containsExactly("middle-target");
    }

    @Test
    public void testTuplePruningSkipsCopiedFilesWithWriteCols() throws Exception {
        // Scenario 1: Copied file from source PK (a, b) with bounds [(1, 100), (2, 1)] rebound to
        // target PK (b, a) carrying non-null writeCols.
        Path reorderedPath = new Path(tempDir.resolve("pk_copied_reordered").toUri());
        FileStoreTable reorderedTable =
                createPkTable(
                        reorderedPath,
                        Schema.newBuilder()
                                .column("a", DataTypes.INT().notNull())
                                .column("b", DataTypes.INT().notNull())
                                .primaryKey("b", "a")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .build());
        RowType reorderedPk = reorderedTable.schema().logicalTrimmedPrimaryKeysType();
        InternalRowSerializer reorderedSerializer = new InternalRowSerializer(reorderedPk);
        BinaryRow sourceBoundsMin = reorderedSerializer.toBinaryRow(GenericRow.of(1, 100)).copy();
        BinaryRow sourceBoundsMax = reorderedSerializer.toBinaryRow(GenericRow.of(2, 1)).copy();
        SimpleStats reorderedKeyStats =
                new SimpleStats(
                        reorderedSerializer.toBinaryRow(GenericRow.of(1, 1)).copy(),
                        reorderedSerializer.toBinaryRow(GenericRow.of(100, 2)).copy(),
                        BinaryArray.fromLongArray(new Long[] {0L, 0L}));
        DataFileMeta copiedReorderedFile =
                DataFileMeta.create(
                        "copied-reordered.parquet",
                        1024L,
                        2L,
                        sourceBoundsMin,
                        sourceBoundsMax,
                        reorderedKeyStats,
                        EMPTY_STATS,
                        0L,
                        1L,
                        reorderedTable.schema().id(),
                        0,
                        Collections.emptyList(),
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        Arrays.asList("a", "b"));
        ManifestEntry reorderedEntry =
                ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, 1, copiedReorderedFile);
        KeyValueFileStoreScan reorderedScan =
                ((PrimaryKeyFileStoreTable) reorderedTable).store().newScan();
        PredicateBuilder reorderedPb = new PredicateBuilder(reorderedPk);
        // Query a = 2 AND b = 1 -> target tuple (b=1, a=2) must NOT be pruned.
        reorderedScan.withKeyFilter(
                PredicateBuilder.and(reorderedPb.equal(0, 1), reorderedPb.equal(1, 2)));
        assertThat(reorderedScan.filterByStats(reorderedEntry)).isTrue();

        // Scenario 2: Copied file from clustered source (minKey/maxKey = clustering bounds
        // [(1, 100), (2, 1)]) rebound to ordinary non-clustered target PK (a, b) with writeCols.
        Path clusteredCopyPath = new Path(tempDir.resolve("pk_copied_clustered").toUri());
        FileStoreTable ordinaryTable =
                createPkTable(
                        clusteredCopyPath,
                        Schema.newBuilder()
                                .column("a", DataTypes.INT().notNull())
                                .column("b", DataTypes.INT().notNull())
                                .column("x", DataTypes.INT())
                                .column("y", DataTypes.INT())
                                .primaryKey("a", "b")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .build());
        RowType ordinaryPk = ordinaryTable.schema().logicalTrimmedPrimaryKeysType();
        InternalRowSerializer ordinarySerializer = new InternalRowSerializer(ordinaryPk);
        SimpleStats ordinaryKeyStats =
                new SimpleStats(
                        ordinarySerializer.toBinaryRow(GenericRow.of(1, 1)).copy(),
                        ordinarySerializer.toBinaryRow(GenericRow.of(10, 10)).copy(),
                        BinaryArray.fromLongArray(new Long[] {0L, 0L}));
        DataFileMeta copiedClusteredFile =
                DataFileMeta.create(
                        "copied-clustered.parquet",
                        1024L,
                        2L,
                        sourceBoundsMin,
                        sourceBoundsMax,
                        ordinaryKeyStats,
                        EMPTY_STATS,
                        0L,
                        1L,
                        ordinaryTable.schema().id(),
                        1,
                        Collections.emptyList(),
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        Arrays.asList("a", "b", "x", "y"));
        ManifestEntry clusteredEntry =
                ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, 1, copiedClusteredFile);
        KeyValueFileStoreScan ordinaryScan =
                ((PrimaryKeyFileStoreTable) ordinaryTable).store().newScan();
        PredicateBuilder ordinaryPb = new PredicateBuilder(ordinaryPk);
        // Query a = 5 AND b = 6 -> must NOT be pruned when writeCols is non-null.
        ordinaryScan.withKeyFilter(
                PredicateBuilder.and(ordinaryPb.equal(0, 5), ordinaryPb.equal(1, 6)));
        assertThat(ordinaryScan.filterByStats(clusteredEntry)).isTrue();
    }

    @Test
    public void testTuplePruningSkipsEvolvedSchemaId() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_evolved_schema").toUri());
        SchemaManager schemaManager = new FileSystemSchemaManager(LocalFileIO.create(), tablePath);
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("k0", DataTypes.INT().notNull())
                        .column("k1", DataTypes.BIGINT().notNull())
                        .column("v", DataTypes.STRING())
                        .primaryKey("k0", "k1")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .build());
        FileStoreTable v0Table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        // Write a cross-prefix boundary file under schemaId = 0.
        writeBatch(
                v0Table,
                GenericRow.of(1, 100L, BinaryString.fromString("a")),
                GenericRow.of(2, 10L, BinaryString.fromString("b")));

        // Evolve schema to schemaId = 1.
        schemaManager.commitChanges(SchemaChange.addColumn("extra", DataTypes.INT()));
        FileStoreTable v1Table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        assertThat(v1Table.schema().id()).isEqualTo(1L);
        // Write an identical boundary file under schemaId = 1.
        writeBatch(
                v1Table,
                GenericRow.of(1, 100L, BinaryString.fromString("c"), 1),
                GenericRow.of(2, 10L, BinaryString.fromString("d"), 2));

        KeyValueFileStoreScan scan = ((PrimaryKeyFileStoreTable) v1Table).store().newScan();
        PredicateBuilder keyPb =
                new PredicateBuilder(v1Table.schema().logicalTrimmedPrimaryKeysType());
        scan.withKeyFilter(PredicateBuilder.and(keyPb.equal(0, 2), keyPb.equal(1, 30L)));

        // schemaId=1 file is pruned by KeyTupleFilter, while schemaId=0 file safely bypasses
        // tuple pruning (and passes per-column keyStats).
        List<ManifestEntry> remaining = scan.plan().files();
        assertThat(remaining).hasSize(1);
        assertThat(remaining.get(0).file().schemaId()).isEqualTo(0L);
    }

    @Test
    public void testTuplePruningWithNullablePrimaryKey() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_nullable_tuple").toUri());
        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT())
                                .column("k1", DataTypes.BIGINT())
                                .column("v", DataTypes.STRING())
                                .primaryKey("k0", "k1")
                                .option(CoreOptions.BUCKET.key(), "1")
                                .option(CoreOptions.WRITE_ONLY.key(), "true")
                                .option(CoreOptions.PRIMARY_KEY_NULLABLE.key(), "true")
                                .build());

        // File 1 has NULL in minKey prefix -> safely bypasses tuple pruning without NPE.
        writeBatch(
                table,
                GenericRow.of(null, 100L, BinaryString.fromString("null-k0")),
                GenericRow.of(2, 10L, BinaryString.fromString("f1")));
        // File 2 has non-null bounds [(2, 20), (3, 50)] -> pruned for (2, 15), kept for (2, 30).
        writeBatch(
                table,
                GenericRow.of(2, 20L, BinaryString.fromString("f2a")),
                GenericRow.of(2, 30L, BinaryString.fromString("target")),
                GenericRow.of(3, 50L, BinaryString.fromString("f2b")));
        // File 3 has non-null bounds [(1, 100), (2, 10)] -> pruned for (2, 30).
        writeBatch(
                table,
                GenericRow.of(1, 100L, BinaryString.fromString("f3a")),
                GenericRow.of(2, 10L, BinaryString.fromString("f3b")));

        PredicateBuilder pb = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withFilter(PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 30L)));
        TableScan.Plan plan = readBuilder.newScan().plan();
        // File 1 (null minKey) + File 2 (matching) kept; File 3 (non-null boundary) pruned!
        assertThat(collectFiles(plan)).hasSize(2);
        assertThat(readValues(readBuilder, plan)).containsExactly("target");
    }

    @Test
    public void testParallelManifestScanWithKeyTupleFilter() throws Exception {
        Path tablePath = new Path(tempDir.resolve("pk_parallel_manifest_tuple").toUri());
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.WRITE_ONLY.key(), "true");
        options.put(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "100");
        options.put(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "4");

        FileStoreTable table =
                createPkTable(
                        tablePath,
                        Schema.newBuilder()
                                .column("k0", DataTypes.INT().notNull())
                                .column("k1", DataTypes.BIGINT().notNull())
                                .column("v", DataTypes.STRING())
                                .primaryKey("k0", "k1")
                                .options(options)
                                .build());

        // Write 16 separate commits (separate manifests scanned in parallel):
        // 15 false-positive cross-prefix neighbors + 1 true matching file.
        for (int i = 0; i < 15; i++) {
            writeBatch(
                    table,
                    GenericRow.of(1, 100L + i, BinaryString.fromString("n" + i)),
                    GenericRow.of(2, 10L, BinaryString.fromString("m" + i)));
        }
        writeBatch(
                table,
                GenericRow.of(2, 20L, BinaryString.fromString("pre")),
                GenericRow.of(2, 30L, BinaryString.fromString("parallel-hit")),
                GenericRow.of(3, 50L, BinaryString.fromString("post")));

        PredicateBuilder pb = new PredicateBuilder(table.rowType());
        Predicate filter = PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 30L));
        for (int round = 0; round < 5; round++) {
            ReadBuilder readBuilder = table.newReadBuilder().withFilter(filter);
            TableScan.Plan plan = readBuilder.newScan().plan();
            assertThat(collectFiles(plan)).hasSize(1);
            assertThat(readValues(readBuilder, plan)).containsExactly("parallel-hit");
        }
    }

    private FileStoreTable createPkTable(Path tablePath, Schema schema) throws Exception {
        SchemaManager schemaManager = new FileSystemSchemaManager(LocalFileIO.create(), tablePath);
        schemaManager.createTable(schema);
        return FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
    }

    private void writeBatch(FileStoreTable table, GenericRow... rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private List<DataFileMeta> collectFiles(TableScan.Plan plan) {
        return plan.splits().stream()
                .flatMap(split -> ((DataSplit) split).dataFiles().stream())
                .collect(Collectors.toList());
    }

    private long countColStatsMatches(
            List<ManifestEntry> entries,
            SimpleStatsEvolution keyStatsEvolution,
            Predicate keyPredicate) {
        return entries.stream()
                .filter(
                        e -> {
                            SimpleStatsEvolution.Result stats =
                                    keyStatsEvolution.evolution(
                                            e.file().keyStats(), e.file().rowCount(), null);
                            return keyPredicate.test(
                                    e.file().rowCount(),
                                    stats.minValues(),
                                    stats.maxValues(),
                                    stats.nullCounts());
                        })
                .count();
    }

    private List<String> readValues(ReadBuilder readBuilder, TableScan.Plan plan) throws Exception {
        return readColumn(readBuilder, plan, readBuilder.readType().getFieldCount() - 1);
    }

    private List<String> readColumn(ReadBuilder readBuilder, TableScan.Plan plan, int colIdx)
            throws Exception {
        List<String> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(row -> result.add(row.getString(colIdx).toString()));
        }
        return result;
    }

    private List<KeyValue> generateData(int numRecords) {
        List<KeyValue> data = new ArrayList<>();
        for (int i = 0; i < numRecords; i++) {
            data.add(gen.next());
        }
        return data;
    }

    private List<KeyValue> generateData(int numRecords, int hr, Long itemId) {
        List<KeyValue> data = new ArrayList<>();
        for (int i = 0; i < numRecords; i++) {
            data.add(gen.nextInsert("", hr, itemId, null, null));
        }
        return data;
    }

    private Snapshot writeData(List<KeyValue> kvs) throws Exception {
        return writeData(kvs, store);
    }

    private Snapshot writeData(List<KeyValue> kvs, TestFileStore testStore) throws Exception {
        List<Snapshot> snapshots = testStore.commitData(kvs, gen::getPartition, this::getBucket);
        return snapshots.get(snapshots.size() - 1);
    }

    private Snapshot writeData(List<KeyValue> kvs, int bucket) throws Exception {
        List<Snapshot> snapshots = store.commitData(kvs, gen::getPartition, b -> bucket);
        return snapshots.get(snapshots.size() - 1);
    }

    private int getBucket(KeyValue kv) {
        return (kv.key().hashCode() % NUM_BUCKETS + NUM_BUCKETS) % NUM_BUCKETS;
    }
}
