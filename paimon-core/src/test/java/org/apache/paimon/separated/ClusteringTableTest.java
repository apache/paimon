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

package org.apache.paimon.separated;

import org.apache.paimon.CoreOptions.MergeEngine;
import org.apache.paimon.KeyValue;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.DataFormatTestUtil;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.IteratorRecordReader;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.paimon.CoreOptions.BUCKET;
import static org.apache.paimon.CoreOptions.CLUSTERING_COLUMNS;
import static org.apache.paimon.CoreOptions.DELETION_VECTORS_ENABLED;
import static org.apache.paimon.CoreOptions.DELETION_VECTORS_MERGE_ON_READ;
import static org.apache.paimon.CoreOptions.FILE_FORMAT;
import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN;
import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE;
import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP;
import static org.apache.paimon.CoreOptions.LOCAL_KV_DB_BLOCK_SIZE;
import static org.apache.paimon.CoreOptions.MERGE_ENGINE;
import static org.apache.paimon.CoreOptions.MergeEngine.DEDUPLICATE;
import static org.apache.paimon.CoreOptions.PAGE_SIZE;
import static org.apache.paimon.CoreOptions.PK_CLUSTERING_OVERRIDE;
import static org.apache.paimon.CoreOptions.PRIMARY_KEY_NULLABLE;
import static org.apache.paimon.CoreOptions.SORT_SPILL_BUFFER_SIZE;
import static org.apache.paimon.CoreOptions.SORT_SPILL_THRESHOLD;
import static org.apache.paimon.CoreOptions.WRITE_BUFFER_SPILLABLE;
import static org.apache.paimon.CoreOptions.WRITE_ONLY;
import static org.apache.paimon.table.BucketMode.POSTPONE_BUCKET;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

class ClusteringTableTest {

    @TempDir public java.nio.file.Path tempPath;

    private Catalog catalog;
    private Table table;
    private IOManager ioManager;

    @BeforeEach
    public void beforeEach() throws Exception {
        Path warehouse = new Path(tempPath.toString());
        this.catalog = CatalogFactory.createCatalog(CatalogContext.create(warehouse));
        catalog.createDatabase("default", true);
        Identifier identifier = Identifier.create("default", "t");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "2")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        this.table = catalog.getTable(identifier);
        this.ioManager = IOManager.create(tempPath.toString());
    }

    @Test
    public void testLocalTableQueryNotSupported() {
        assertThatThrownBy(() -> ((PrimaryKeyFileStoreTable) table).newLocalTableQuery())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("pk-clustering-override");
    }

    @Test
    public void testPostponedDataAppearsInShardedStream() throws Exception {
        Identifier identifier = Identifier.create("default", "postpone");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(BUCKET.key(), Integer.toString(POSTPONE_BUCKET))
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(DELETION_VECTORS_MERGE_ON_READ.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        Table postponed = catalog.getTable(identifier);
        writeRows(postponed, Arrays.asList(GenericRow.of(1, 100)));

        List<Split> splits = new ArrayList<>();
        for (int shard = 0; shard < 3; shard++) {
            StreamTableScan scan = postponed.newReadBuilder().withShard(shard, 3).newStreamScan();
            scan.restore(Snapshot.FIRST_SNAPSHOT_ID);
            splits.addAll(scan.plan().splits());
        }
        assertThat(splits)
                .singleElement()
                .satisfies(
                        split ->
                                assertThat(((DataSplit) split).bucket())
                                        .isEqualTo(POSTPONE_BUCKET));
    }

    @ParameterizedTest
    @EnumSource(names = {"DEDUPLICATE", "FIRST_ROW"})
    public void testMergeOnReadWithClusteredAndLevelZeroFiles(MergeEngine mergeEngine)
            throws Exception {
        Table target = createMergeOnReadTable(mergeEngine);
        writeRows(target, Arrays.asList(GenericRow.of(1, 300), GenericRow.of(2, 200)));
        assertThat(readRowsWithFileLevels(target, 1))
                .containsExactlyInAnyOrder(GenericRow.of(1, 300), GenericRow.of(2, 200));

        Table writeOnly = target.copy(singletonMap(WRITE_ONLY.key(), "true"));
        boolean useLatest = mergeEngine == DEDUPLICATE;
        writeRows(writeOnly, Arrays.asList(GenericRow.of(1, 20), GenericRow.of(3, 400)));
        assertThat(readRowsWithFileLevels(target, 0, 1))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, useLatest ? 20 : 300),
                        GenericRow.of(2, 200),
                        GenericRow.of(3, 400));

        writeRows(writeOnly, Arrays.asList(GenericRow.of(1, 30), GenericRow.of(3, 450)));
        assertThat(readRowsWithFileLevels(target, 0, 0, 1))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, useLatest ? 30 : 300),
                        GenericRow.of(2, 200),
                        GenericRow.of(3, useLatest ? 450 : 400));

        writeRows(writeOnly, Arrays.asList(GenericRow.of(1, 40), GenericRow.of(3, 500)));
        Table spillRead = target.copy(singletonMap(SORT_SPILL_THRESHOLD.key(), "2"));
        assertThat(readRowsWithFileLevels(spillRead, 0, 0, 0, 1))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, useLatest ? 40 : 300),
                        GenericRow.of(2, 200),
                        GenericRow.of(3, useLatest ? 500 : 400));
    }

    @ParameterizedTest
    @EnumSource(names = {"DEDUPLICATE", "FIRST_ROW"})
    public void testMergeOnReadWithOnlyLevelZeroFiles(MergeEngine mergeEngine) throws Exception {
        Table target =
                createMergeOnReadTable(mergeEngine).copy(singletonMap(WRITE_ONLY.key(), "true"));
        writeRows(target, singletonList(GenericRow.of(1, 300)));
        assertThat(readRowsWithFileLevels(target, 0)).containsExactly(GenericRow.of(1, 300));

        writeRows(target, Arrays.asList(GenericRow.of(1, 20), GenericRow.of(2, 200)));
        assertThat(readRowsWithFileLevels(target, 0, 0))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, mergeEngine == DEDUPLICATE ? 20 : 300),
                        GenericRow.of(2, 200));
    }

    @Test
    public void testMergeOnReadSeparatesDisjointClusteredFiles() throws Exception {
        Table target = createMergeOnReadTable(DEDUPLICATE);
        writeRows(target, singletonList(GenericRow.of(1, 100)));
        writeRows(target, singletonList(GenericRow.of(10, 1)));

        Table writeOnly = target.copy(singletonMap(WRITE_ONLY.key(), "true"));
        writeRows(writeOnly, singletonList(GenericRow.of(1, 200)));
        writeRows(writeOnly, singletonList(GenericRow.of(1, 300)));

        ReadBuilder readBuilder = target.newReadBuilder();
        List<Split> splits = readBuilder.newScan().plan().splits();
        assertThat(splits)
                .extracting(
                        split -> ((DataSplit) split).rawConvertible(),
                        split -> ((DataSplit) split).dataFiles().size())
                .containsExactlyInAnyOrder(tuple(true, 1), tuple(false, 3));
        assertThat(readRows(readBuilder, splits))
                .containsExactlyInAnyOrder(GenericRow.of(1, 300), GenericRow.of(10, 1));
    }

    @Test
    public void testMergeOnReadSerializesKeyOnlyDelete() throws Exception {
        Identifier identifier = Identifier.create("default", "not_null_values");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("v", DataTypes.INT().notNull())
                        .primaryKey("a")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(DELETION_VECTORS_MERGE_ON_READ.key(), "true")
                        .option(FILE_FORMAT.key(), "avro")
                        .build();
        catalog.createTable(identifier, schema, false);
        Table target = catalog.getTable(identifier);
        writeRows(target, Arrays.asList(GenericRow.of(1, 1, 123), GenericRow.of(2, 2, 456)));
        writeRows(
                target.copy(singletonMap(WRITE_ONLY.key(), "true")),
                singletonList(GenericRow.ofKind(RowKind.DELETE, 1, null, null)));

        ReadBuilder readBuilder = target.newReadBuilder().withReadType(target.rowType());
        List<Integer> values = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(singleSplitWithFileLevels(readBuilder, 0, 1))
                .forEachRemaining(row -> values.add(row.getInt(2)));
        assertThat(values).containsExactly(456);
    }

    @Test
    public void testIncrementalDiff() throws Exception {
        // the clustering order is the reverse of the primary-key order
        writeRows(
                Arrays.asList(
                        GenericRow.of(1, 60),
                        GenericRow.of(2, 50),
                        GenericRow.of(3, 40),
                        GenericRow.of(4, 30),
                        GenericRow.of(5, 20),
                        GenericRow.of(6, 10)));
        long before = table.latestSnapshot().get().id();

        writeRows(
                Arrays.asList(
                        GenericRow.of(2, 5),
                        GenericRow.ofKind(RowKind.DELETE, 5, 20),
                        GenericRow.of(7, 70)));
        compact(table);

        assertThat(incrementalDiff(table, before, false))
                .containsExactlyInAnyOrder("+I[2, 5]", "+I[7, 70]");
        assertThat(incrementalDiff(new AuditLogTable((FileStoreTable) table), before))
                .containsExactlyInAnyOrder("+I[+I, 2, 5]", "+I[-D, 5, 20]", "+I[+I, 7, 70]");
    }

    @ParameterizedTest
    @EnumSource(names = {"DEDUPLICATE", "FIRST_ROW"})
    public void testIncrementalDiffWithLevelZeroFiles(MergeEngine mergeEngine) throws Exception {
        Table target = createMergeOnReadTable(mergeEngine);
        writeRows(
                target,
                Arrays.asList(GenericRow.of(1, 30), GenericRow.of(2, 20), GenericRow.of(3, 10)));
        long before = target.latestSnapshot().get().id();

        writeRows(
                target.copy(singletonMap(WRITE_ONLY.key(), "true")),
                Arrays.asList(GenericRow.of(2, 40), GenericRow.of(3, 10), GenericRow.of(4, 5)));

        if (mergeEngine == DEDUPLICATE) {
            assertThat(incrementalDiff(target, before))
                    .containsExactlyInAnyOrder("+I[2, 40]", "+I[4, 5]");
        } else {
            assertThat(incrementalDiff(target, before)).containsExactly("+I[4, 5]");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testFirstRowDiffSkipsPendingFiles(boolean deletionVectors) throws Exception {
        Table target = deletionVectors ? createFirstRowTable() : createFirstRowTableWithoutDv();
        writeRows(target, singletonList(GenericRow.of(2, 20)));
        long before = target.latestSnapshot().get().id();

        writeRows(
                target.copy(singletonMap(WRITE_ONLY.key(), "true")),
                Arrays.asList(GenericRow.of(2, 40), GenericRow.of(4, 5)));

        // Batch snapshots hide both pending rows until compaction.
        assertThat(readRows(target)).containsExactly(GenericRow.of(2, 20));
        assertThat(incrementalDiff(target, before)).isEmpty();

        long pending = target.latestSnapshot().get().id();
        compact(target);
        assertThat(incrementalDiff(target, pending)).containsExactly("+I[4, 5]");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testShardedAuditLogDiffWithValueFilter(boolean mergeOnRead) throws Exception {
        Table target =
                table.copy(
                        singletonMap(
                                DELETION_VECTORS_MERGE_ON_READ.key(), String.valueOf(mergeOnRead)));
        for (int i = 0; i < 8; i++) {
            writeRows(target, singletonList(GenericRow.of(i, 100 + i)));
        }
        long before = target.latestSnapshot().get().id();
        writeRows(target, singletonList(GenericRow.of(1, 5)));
        writeRows(target, singletonList(GenericRow.ofKind(RowKind.DELETE, 2, 102)));
        writeRows(target, singletonList(GenericRow.of(3, 200)));

        Map<String, String> options = new HashMap<>();
        options.put(INCREMENTAL_BETWEEN.key(), before + "," + target.latestSnapshot().get().id());
        options.put(INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        Table auditLog = new AuditLogTable((FileStoreTable) target.copy(options));
        // key 1 no longer matches the filter, but it is not deleted
        Predicate filter = new PredicateBuilder(auditLog.rowType()).greaterThan(2, 50);
        List<String> rows = new ArrayList<>();
        for (int shard = 0; shard < 3; shard++) {
            ReadBuilder builder = auditLog.newReadBuilder().withFilter(filter).withShard(shard, 3);
            builder.newRead()
                    .executeFilter()
                    .withIOManager(ioManager)
                    .createReader(builder.newScan().plan())
                    .forEachRemaining(
                            row ->
                                    rows.add(
                                            DataFormatTestUtil.internalRowToString(
                                                    row, auditLog.rowType())));
        }
        assertThat(rows).containsExactlyInAnyOrder("+I[-D, 2, 102]", "+I[+I, 3, 200]");
    }

    @Test
    public void testShardedDiffIgnoresPendingFilesBeforeRescale() throws Exception {
        Identifier identifier = Identifier.create("default", "first_row_no_dv_table");
        writeRows(
                createFirstRowTableWithoutDv().copy(singletonMap(WRITE_ONLY.key(), "true")),
                singletonList(GenericRow.of(1, 10)));
        long before = catalog.getTable(identifier).latestSnapshot().get().id();

        catalog.alterTable(identifier, SchemaChange.setOption(BUCKET.key(), "4"), false);
        Table rescaled = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = rescaled.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = writeBuilder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 1; i <= 8; i++) {
                write.write(GenericRow.of(i, 10 * i));
            }
            commit.commit(write.prepareCommit());
        }
        compact(rescaled);

        // The start snapshot is empty for batch reads, so its bucket number does not matter.
        List<String> expected = incrementalDiff(rescaled, before);
        assertThat(expected).hasSize(8);
        Map<String, String> options = new HashMap<>();
        options.put(INCREMENTAL_BETWEEN.key(), before + "," + rescaled.latestSnapshot().get().id());
        options.put(INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        Table diff = rescaled.copy(options);
        List<String> rows = new ArrayList<>();
        for (int shard = 0; shard < 3; shard++) {
            ReadBuilder builder = diff.newReadBuilder().withShard(shard, 3);
            builder.newRead()
                    .withIOManager(ioManager)
                    .createReader(builder.newScan().plan())
                    .forEachRemaining(
                            row ->
                                    rows.add(
                                            DataFormatTestUtil.internalRowToString(
                                                    row, diff.rowType())));
        }
        assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testFirstRowDiffFromBeforeFirstSnapshot() throws Exception {
        Table target = createFirstRowTableWithoutDv();
        writeRows(
                target.copy(singletonMap(WRITE_ONLY.key(), "true")),
                singletonList(GenericRow.of(1, 10)));

        Map<String, String> options = new HashMap<>();
        long end = target.latestSnapshot().get().timeMillis();
        options.put(INCREMENTAL_BETWEEN_TIMESTAMP.key(), "0," + end);
        options.put(INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        assertThat(readRows(target.copy(options))).isEmpty();
    }

    @Test
    public void testIncrementalDiffWithEmptyBeforeAndSmallBuffer() throws Exception {
        Table target = createMergeOnReadTable(DEDUPLICATE);
        writeRows(target, singletonList(GenericRow.of(1, 10)));
        Table writeOnly = target.copy(singletonMap(WRITE_ONLY.key(), "true"));
        writeRows(writeOnly, singletonList(GenericRow.ofKind(RowKind.DELETE, 1, 10)));
        long before = target.latestSnapshot().get().id();
        writeRows(writeOnly, singletonList(GenericRow.of(1, 20)));

        Map<String, String> options = new HashMap<>();
        options.put(SORT_SPILL_BUFFER_SIZE.key(), "128 kb");
        options.put(PAGE_SIZE.key(), "32 kb");
        assertThat(incrementalDiff(target.copy(options), before)).containsExactly("+I[1, 20]");
    }

    @Test
    public void testIncrementalDiffWithSpill() throws Exception {
        int numRows = 20_000;
        List<GenericRow> rows = new ArrayList<>();
        for (int i = 0; i < numRows; i++) {
            rows.add(GenericRow.of(i, numRows - i));
        }
        writeRows(rows);
        long before = table.latestSnapshot().get().id();
        writeRows(singletonList(GenericRow.of(100, -1)));
        compact(table);

        Map<String, String> options = new HashMap<>();
        options.put(SORT_SPILL_BUFFER_SIZE.key(), "256 kb");
        options.put(PAGE_SIZE.key(), "32 kb");
        assertThat(incrementalDiff(table.copy(options), before)).containsExactly("+I[100, -1]");
        assertThatThrownBy(() -> incrementalDiff(table.copy(options), before, false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("withIOManager");

        options.put(WRITE_BUFFER_SPILLABLE.key(), "false");
        assertThat(incrementalDiff(table.copy(options), before)).containsExactly("+I[100, -1]");
    }

    @Test
    public void testPostponedUpdateMergesWithClusteredSnapshot() throws Exception {
        writeRows(singletonList(GenericRow.of(1, 100)));
        writeRows(
                table.copy(singletonMap(WRITE_ONLY.key(), "true")),
                singletonList(GenericRow.of(1, 200)));
        PrimaryKeyFileStoreTable target =
                (PrimaryKeyFileStoreTable)
                        table.copy(singletonMap(DELETION_VECTORS_MERGE_ON_READ.key(), "true"));
        DataSplit split = singleSplitWithFileLevels(target.newReadBuilder(), 0, 1);

        KeyValue postponed =
                new KeyValue().replace(GenericRow.of(1), RowKind.INSERT, GenericRow.of(1, 300));
        RecordReader<KeyValue> reader =
                target.store()
                        .newRead()
                        .withIOManager(ioManager)
                        .createPostponeMergeReader(
                                split,
                                new IteratorRecordReader<>(singletonList(postponed).iterator()));
        List<Integer> values = new ArrayList<>();
        reader.forEachRemaining(record -> values.add(record.value().getInt(1)));
        assertThat(values).containsExactly(300);
    }

    @Test
    public void testMixedScanWithNullInCompositePrimaryKey() throws Exception {
        Identifier identifier = Identifier.create("default", "nullable_primary_key");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .primaryKey("a", "b")
                        .option(PRIMARY_KEY_NULLABLE.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "c")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(DELETION_VECTORS_MERGE_ON_READ.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        Table target = catalog.getTable(identifier);
        writeRows(target, Arrays.asList(GenericRow.of(1, null, 100), GenericRow.of(1, 100, 200)));
        writeRows(
                target.copy(singletonMap(WRITE_ONLY.key(), "true")),
                Arrays.asList(
                        GenericRow.of(0, 7, 1),
                        GenericRow.of(1, null, 300),
                        GenericRow.of(1, 50, 400)));

        ReadBuilder readBuilder = target.newReadBuilder();
        List<Integer> values = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(singleSplitWithFileLevels(readBuilder, 0, 1))
                .forEachRemaining(row -> values.add(row.getInt(2)));
        assertThat(values).containsExactlyInAnyOrder(1, 200, 300, 400);
    }

    @Test
    public void testSameKeysMultipleTimesAcrossCommits() throws Exception {
        // Write same keys multiple times across different commits
        writeRows(table, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(table, Arrays.asList(GenericRow.of(1, 11), GenericRow.of(3, 30)));
        writeRows(table, Arrays.asList(GenericRow.of(2, 22), GenericRow.of(4, 40)));
        writeRows(table, Arrays.asList(GenericRow.of(1, 12), GenericRow.of(2, 23)));
        writeRows(table, Arrays.asList(GenericRow.of(3, 33), GenericRow.of(4, 44)));

        // Should see latest values for each key (deduplicate mode)
        assertThat(readRows(table))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 12),
                        GenericRow.of(2, 23),
                        GenericRow.of(3, 33),
                        GenericRow.of(4, 44));
    }

    /** Test duplicate primary keys in one commit are merged by write order. */
    @Test
    public void testSameKeysMultipleTimesInSingleCommit() throws Exception {
        writeRows(
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(1, 30),
                        GenericRow.of(3, 15),
                        GenericRow.of(2, 25)));

        assertThat(readRows())
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 30), GenericRow.of(2, 25), GenericRow.of(3, 15));
    }

    @Test
    public void testNormal() throws Exception {
        List<GenericRow> input;

        input = Arrays.asList(GenericRow.of(1, 11), GenericRow.of(2, 22));
        writeRows(input);
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(input);

        input = Arrays.asList(GenericRow.of(1, 111), GenericRow.of(2, 222));
        writeRows(input);
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(input);

        input = Arrays.asList(GenericRow.of(1, 1111), GenericRow.of(2, 2222));
        writeRows(input);
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(input);
    }

    @Test
    public void testInvalidKeyIndexBlockSize() throws Exception {
        Identifier identifier = Identifier.create("default", "invalid_key_index_block_size");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(LOCAL_KV_DB_BLOCK_SIZE.key(), "0 bytes")
                        .build();
        catalog.createTable(identifier, schema, false);
        Table invalidTable = catalog.getTable(identifier);

        assertThatThrownBy(
                        () ->
                                writeRows(
                                        invalidTable,
                                        Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20))))
                .hasMessageContaining("local-kv-db.block-size");
    }

    /** Test overlapping clustering ranges from multiple commits should be merged correctly. */
    @Test
    public void testOverlappingClusteringRanges() throws Exception {
        // Commit 1: clustering values 10-20
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Commit 2: clustering values 15-25 (overlaps with commit 1)
        writeRows(Arrays.asList(GenericRow.of(3, 15), GenericRow.of(4, 25)));

        // Commit 3: clustering values 18-22 (overlaps with both)
        writeRows(Arrays.asList(GenericRow.of(5, 18), GenericRow.of(6, 22)));

        List<GenericRow> expected =
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 15),
                        GenericRow.of(4, 25),
                        GenericRow.of(5, 18),
                        GenericRow.of(6, 22));
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** Test non-overlapping clustering ranges should remain separate (reduce IO amplification). */
    @Test
    public void testNonOverlappingClusteringRanges() throws Exception {
        // Commit 1: clustering values 10-20
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Commit 2: clustering values 50-60 (no overlap with commit 1)
        writeRows(Arrays.asList(GenericRow.of(3, 50), GenericRow.of(4, 60)));

        // Commit 3: clustering values 100-110 (no overlap with others)
        writeRows(Arrays.asList(GenericRow.of(5, 100), GenericRow.of(6, 110)));

        List<GenericRow> expected =
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 50),
                        GenericRow.of(4, 60),
                        GenericRow.of(5, 100),
                        GenericRow.of(6, 110));
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** Test updating the same key multiple times with different clustering values. */
    @Test
    public void testMultipleUpdatesToSameKey() throws Exception {
        // Initial write
        writeRows(Arrays.asList(GenericRow.of(1, 100), GenericRow.of(2, 200)));
        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 100), GenericRow.of(2, 200));

        // Update key 1 with different clustering value
        writeRows(Arrays.asList(GenericRow.of(1, 50)));
        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 50), GenericRow.of(2, 200));

        // Update key 1 again
        writeRows(Arrays.asList(GenericRow.of(1, 150)));
        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 150), GenericRow.of(2, 200));

        // Update key 2
        writeRows(Arrays.asList(GenericRow.of(2, 75)));
        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 150), GenericRow.of(2, 75));
    }

    /** Test mixed overlapping and non-overlapping sections. */
    @Test
    public void testMixedOverlapAndNonOverlap() throws Exception {
        // Section A: 10-30
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 30)));

        // Section A extended: 20-40 (overlaps with Section A)
        writeRows(Arrays.asList(GenericRow.of(3, 20), GenericRow.of(4, 40)));

        // Section B: 100-120 (no overlap)
        writeRows(Arrays.asList(GenericRow.of(5, 100), GenericRow.of(6, 120)));

        // Section B extended: 110-130 (overlaps with Section B)
        writeRows(Arrays.asList(GenericRow.of(7, 110), GenericRow.of(8, 130)));

        List<GenericRow> expected =
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 30),
                        GenericRow.of(3, 20),
                        GenericRow.of(4, 40),
                        GenericRow.of(5, 100),
                        GenericRow.of(6, 120),
                        GenericRow.of(7, 110),
                        GenericRow.of(8, 130));
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** Test large number of writes to trigger multiple compactions. */
    @Test
    public void testManyWrites() throws Exception {
        List<GenericRow> allRows = new ArrayList<>();

        // Write 10 batches with different clustering ranges
        for (int batch = 0; batch < 10; batch++) {
            List<GenericRow> batchRows = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                int pk = batch * 5 + i;
                int clusteringValue = (batch % 3) * 100 + i * 10; // Creates some overlapping ranges
                batchRows.add(GenericRow.of(pk, clusteringValue));
            }
            writeRows(batchRows);
            allRows.addAll(batchRows);
        }

        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(allRows);
    }

    /** Test updates that change clustering column causing record to move between sections. */
    @Test
    public void testUpdateChangesClusteringSection() throws Exception {
        // Initial: key 1 in section [10-20]
        writeRows(Arrays.asList(GenericRow.of(1, 15), GenericRow.of(2, 18)));

        // Update: key 1 moves to section [100-120] (different section)
        writeRows(Arrays.asList(GenericRow.of(1, 110)));

        // Key 1 should now have clustering value 110, key 2 stays at 18
        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 110), GenericRow.of(2, 18));

        // Another update: key 1 moves back to a section near key 2
        writeRows(Arrays.asList(GenericRow.of(1, 20)));

        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 20), GenericRow.of(2, 18));
    }

    /** Test single row write and read. */
    @Test
    public void testSingleRow() throws Exception {
        writeRows(Arrays.asList(GenericRow.of(1, 100)));
        assertThat(readRows()).containsExactly(GenericRow.of(1, 100));

        // Update single row
        writeRows(Arrays.asList(GenericRow.of(1, 200)));
        assertThat(readRows()).containsExactly(GenericRow.of(1, 200));
    }

    /** Test adjacent but non-overlapping ranges (boundary case). */
    @Test
    public void testAdjacentNonOverlappingRanges() throws Exception {
        // Range [10, 20]
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Range [21, 30] - adjacent but not overlapping (21 > 20)
        writeRows(Arrays.asList(GenericRow.of(3, 21), GenericRow.of(4, 30)));

        List<GenericRow> expected =
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 21),
                        GenericRow.of(4, 30));
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** Test exact boundary overlap (max of one equals min of another). */
    @Test
    public void testExactBoundaryOverlap() throws Exception {
        // Range [10, 20]
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Range [20, 30] - overlaps exactly at boundary (20 >= 20)
        writeRows(Arrays.asList(GenericRow.of(3, 20), GenericRow.of(4, 30)));

        List<GenericRow> expected =
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 20),
                        GenericRow.of(4, 30));
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** Test same clustering value for all records. */
    @Test
    public void testSameClusteringValue() throws Exception {
        writeRows(Arrays.asList(GenericRow.of(1, 50), GenericRow.of(2, 50)));
        writeRows(Arrays.asList(GenericRow.of(3, 50), GenericRow.of(4, 50)));
        writeRows(Arrays.asList(GenericRow.of(5, 50)));

        List<GenericRow> expected =
                Arrays.asList(
                        GenericRow.of(1, 50),
                        GenericRow.of(2, 50),
                        GenericRow.of(3, 50),
                        GenericRow.of(4, 50),
                        GenericRow.of(5, 50));
        assertThat(readRows()).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** Test delete by writing a key then updating to see old value is gone. */
    @Test
    public void testDeletionVectorCorrectness() throws Exception {
        // Write initial data
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Write same keys with new values multiple times
        for (int i = 0; i < 5; i++) {
            writeRows(Arrays.asList(GenericRow.of(1, 10 + i * 10), GenericRow.of(2, 20 + i * 10)));
        }

        // Should only see the latest values
        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 50), GenericRow.of(2, 60));
    }

    /**
     * Test that bootstrap correctly rebuilds the key index via bulkLoad from existing sorted files.
     *
     * <p>Each writeRows() call creates a new writer (and thus a new ClusteringCompactManager),
     * which calls {@code keyIndex.bootstrap(restoreFiles)}. The bootstrap method reads all level >
     * 0 files, sorts them externally, and bulk-loads into the LSM KV DB — bypassing the normal
     * put-per-entry path. This test verifies that the bulkLoad-based index is correct by checking
     * deduplication across multiple commits with overlapping keys.
     */
    @Test
    public void testBootstrapBulkLoadIndex() throws Exception {
        // Commit 1: write initial data → compaction produces level > 0 sorted files
        writeRows(
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 30),
                        GenericRow.of(4, 40),
                        GenericRow.of(5, 50)));

        // Commit 2: new writer bootstraps index from level > 0 files via bulkLoad,
        // then writes overlapping keys — updateIndex must find existing entries in the
        // bulkLoaded index to generate correct deletion vectors
        writeRows(
                Arrays.asList(GenericRow.of(1, 100), GenericRow.of(3, 300), GenericRow.of(5, 500)));

        // Verify dedup: keys 1,3,5 updated; keys 2,4 unchanged
        assertThat(readRows())
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 100),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 300),
                        GenericRow.of(4, 40),
                        GenericRow.of(5, 500));

        // Commit 3: another bootstrap from the updated sorted files,
        // verifies bulkLoad works correctly after files have been rewritten
        writeRows(
                Arrays.asList(GenericRow.of(2, 200), GenericRow.of(4, 400), GenericRow.of(6, 600)));

        assertThat(readRows())
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 100),
                        GenericRow.of(2, 200),
                        GenericRow.of(3, 300),
                        GenericRow.of(4, 400),
                        GenericRow.of(5, 500),
                        GenericRow.of(6, 600));
    }

    /**
     * Test that deletion vectors for merged-away files are cleaned up during Phase 2 compaction.
     */
    @Test
    public void testDeletionVectorCleanupAfterMerge() throws Exception {
        // Write many rounds of overlapping keys to trigger both Phase 1 (DV creation)
        // and Phase 2 (merge of sorted files, DV cleanup)
        for (int round = 0; round < 10; round++) {
            writeRows(
                    Arrays.asList(
                            GenericRow.of(1, round * 10),
                            GenericRow.of(2, round * 10 + 1),
                            GenericRow.of(3, round * 10 + 2)));
        }

        // After many rounds of compaction with merges, only the latest values should remain
        assertThat(readRows())
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 90), GenericRow.of(2, 91), GenericRow.of(3, 92));

        // Assert DV files are aligned with data files:
        // every file referenced in deletion vectors must exist as an active data file
        Snapshot snapshot = table.latestSnapshot().orElse(null);

        // Collect all active data file names from manifests
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Set<String> activeDataFiles = new HashSet<>();
        for (Split split : splits) {
            Optional<List<RawFile>> rawFiles = split.convertToRawFiles();
            assertThat(rawFiles.isPresent()).isTrue();
            rawFiles.get().stream()
                    .map(RawFile::path)
                    .map(path -> new Path(path).getName())
                    .forEach(activeDataFiles::add);
        }

        // Collect all file names referenced in DV index entries
        Set<String> dvReferencedFiles = new HashSet<>();
        for (IndexManifestEntry indexEntry :
                table.indexManifestFileReader().read(snapshot.indexManifest())) {
            dvReferencedFiles.addAll(indexEntry.indexFile().dvRanges().keySet());
        }

        // Every DV-referenced file must be an active data file
        assertThat(activeDataFiles)
                .as("DV references should be a subset of active data files")
                .containsAll(dvReferencedFiles);
    }

    // ==================== Clustering Column Filter Tests ====================

    /** Test that equality filter on clustering column skips irrelevant files in the scan plan. */
    @Test
    public void testClusteringColumnEqualityFilterSkipsFiles() throws Exception {
        // Write 3 commits with widely separated, non-overlapping b ranges
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(Arrays.asList(GenericRow.of(3, 100), GenericRow.of(4, 110)));
        writeRows(Arrays.asList(GenericRow.of(5, 1000), GenericRow.of(6, 1010)));

        // After compaction, expect at least 2 files with non-overlapping b ranges
        int totalFiles = countFiles(table, null);
        assertThat(totalFiles).isGreaterThanOrEqualTo(2);

        PredicateBuilder pb = new PredicateBuilder(table.rowType());

        // b = 1005 → only file(s) covering [1000, 1010] match, skip file(s) with smaller b
        assertThat(countFiles(table, pb.equal(1, 1005))).isLessThan(totalFiles);

        // b = 15 → only file(s) covering [10, 20] match, skip file(s) with larger b
        assertThat(countFiles(table, pb.equal(1, 15))).isLessThan(totalFiles);

        // b = 5000 → no file covers this value, should return 0 files
        assertThat(countFiles(table, pb.equal(1, 5000))).isEqualTo(0);
    }

    /** Test that range filter on clustering column skips irrelevant files in the scan plan. */
    @Test
    public void testClusteringColumnRangeFilterSkipsFiles() throws Exception {
        // Write 3 commits with widely separated, non-overlapping b ranges
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(Arrays.asList(GenericRow.of(3, 100), GenericRow.of(4, 110)));
        writeRows(Arrays.asList(GenericRow.of(5, 1000), GenericRow.of(6, 1010)));

        // After compaction, expect at least 2 files with non-overlapping b ranges
        int totalFiles = countFiles(table, null);
        assertThat(totalFiles).isGreaterThanOrEqualTo(2);

        PredicateBuilder pb = new PredicateBuilder(table.rowType());

        // b > 500 → only file(s) covering [1000, 1010] match
        assertThat(countFiles(table, pb.greaterThan(1, 500))).isLessThan(totalFiles);

        // b < 50 → only file(s) covering [10, 20] match
        assertThat(countFiles(table, pb.lessThan(1, 50))).isLessThan(totalFiles);

        // 50 <= b <= 150 → only file(s) covering [100, 110] match
        Predicate rangeFilter =
                PredicateBuilder.and(pb.greaterOrEqual(1, 50), pb.lessOrEqual(1, 150));
        assertThat(countFiles(table, rangeFilter)).isLessThan(totalFiles);

        // b > 5 → all files match (all b values are > 5)
        assertThat(countFiles(table, pb.greaterThan(1, 5))).isEqualTo(totalFiles);
    }

    /** Test primary key filters do not skip files ranged by clustering columns. */
    @Test
    public void testPrimaryKeyFilterDoesNotSkipClusteringRanges() throws Exception {
        writeRows(Arrays.asList(GenericRow.of(1, 1000), GenericRow.of(2, 10)));
        writeRows(Arrays.asList(GenericRow.of(3, 500), GenericRow.of(4, 20)));

        PredicateBuilder pb = new PredicateBuilder(table.rowType());

        assertThat(readRows(table, pb.equal(0, 2))).contains(GenericRow.of(2, 10));
        assertThat(readRows(table, pb.equal(0, 4))).contains(GenericRow.of(4, 20));
    }

    /** Test an update moving a key to a different clustering range does not leak the old value. */
    @Test
    public void testUpdateAcrossClusteringRangesWithFilter() throws Exception {
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(Arrays.asList(GenericRow.of(1, 1000)));

        PredicateBuilder pb = new PredicateBuilder(table.rowType());

        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 1000), GenericRow.of(2, 20));
        assertThat(readRows(table, pb.equal(1, 10))).doesNotContain(GenericRow.of(1, 10));
        assertThat(readRows(table, pb.lessThan(1, 50))).contains(GenericRow.of(2, 20));
        assertThat(readRows(table, pb.greaterThan(1, 500))).containsExactly(GenericRow.of(1, 1000));
    }

    /** Test delete and reinsert when the new value belongs to a different clustering range. */
    @Test
    public void testDeleteAndReinsertAcrossClusteringRanges() throws Exception {
        writeRows(Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(Arrays.asList(GenericRow.ofKind(RowKind.DELETE, 1, 10)));

        assertThat(readRows()).containsExactly(GenericRow.of(2, 20));

        writeRows(Arrays.asList(GenericRow.of(1, 1000)));

        PredicateBuilder pb = new PredicateBuilder(table.rowType());

        assertThat(readRows())
                .containsExactlyInAnyOrder(GenericRow.of(1, 1000), GenericRow.of(2, 20));
        assertThat(readRows(table, pb.equal(1, 10))).isEmpty();
        assertThat(readRows(table, pb.equal(1, 1000))).containsExactly(GenericRow.of(1, 1000));
    }

    /** Test composite primary key clustering table keeps latest values in deduplicate mode. */
    @Test
    public void testCompositePkDeduplicateKeepsLatestValues() throws Exception {
        Table compositePkTable = createTableCompositePk();

        writeRows(
                compositePkTable,
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("same"), 1, 10),
                        GenericRow.of(BinaryString.fromString("same"), 2, 20),
                        GenericRow.of(BinaryString.fromString("other"), 1, 30)));
        writeRows(
                compositePkTable,
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("same"), 1, 100),
                        GenericRow.of(BinaryString.fromString("same"), 2, 200),
                        GenericRow.of(BinaryString.fromString("other"), 1, 300)));

        assertThat(readRowsCompositePk(compositePkTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("same"), 1, 100),
                        GenericRow.of(BinaryString.fromString("same"), 2, 200),
                        GenericRow.of(BinaryString.fromString("other"), 1, 300));
    }

    // ==================== First-Row Mode Tests ====================

    /** Test first-row mode keeps the first record when same key is written multiple times. */
    @Test
    public void testFirstRowBasic() throws Exception {
        Table firstRowTable = createFirstRowTable();

        // Write initial data
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 100), GenericRow.of(2, 200)));

        // Write same keys with different values - should be ignored (first-row keeps first)
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 999), GenericRow.of(2, 888)));

        // Should still see the first values
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(GenericRow.of(1, 100), GenericRow.of(2, 200));
    }

    /** Test first-row mode without explicit deletion-vectors enabled. */
    @Test
    public void testFirstRowWithoutDeletionVectors() throws Exception {
        Table firstRowTable = createFirstRowTableWithoutDv();

        // Write initial data
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 100), GenericRow.of(2, 200)));

        // Write same keys with different values - should be ignored (first-row keeps first)
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 999), GenericRow.of(2, 888)));

        // Should still see the first values
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(GenericRow.of(1, 100), GenericRow.of(2, 200));
    }

    /** Test first-row mode keeps the first record for duplicate keys in one commit. */
    @Test
    public void testFirstRowSameKeysMultipleTimesInSingleCommit() throws Exception {
        Table firstRowTable = createFirstRowTable();

        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(1, 30),
                        GenericRow.of(3, 15),
                        GenericRow.of(2, 25)));

        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 10), GenericRow.of(2, 20), GenericRow.of(3, 15));
    }

    /** Test first-row mode with multiple commits. */
    @Test
    public void testFirstRowMultipleCommits() throws Exception {
        Table firstRowTable = createFirstRowTable();

        // Commit 1: initial records
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Commit 2: new keys + duplicate keys
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 99), GenericRow.of(3, 30)));

        // Commit 3: more duplicates + new key
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(2, 88), GenericRow.of(4, 40)));

        // Key 1,2 should keep first values; key 3,4 are new
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 30),
                        GenericRow.of(4, 40));
    }

    /** Test first-row mode with overlapping clustering ranges. */
    @Test
    public void testFirstRowOverlappingRanges() throws Exception {
        Table firstRowTable = createFirstRowTable();

        // Commit 1: clustering values 10-20
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Commit 2: overlapping range with duplicate key 1
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 15), GenericRow.of(3, 25)));

        // Key 1 should keep first value (10), key 2,3 are unique
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 10), GenericRow.of(2, 20), GenericRow.of(3, 25));
    }

    /** Test first-row mode behavior differs from deduplicate mode. */
    @Test
    public void testFirstRowVsDeduplicate() throws Exception {
        // Deduplicate mode table (default)
        writeRows(Arrays.asList(GenericRow.of(1, 100)));
        writeRows(Arrays.asList(GenericRow.of(1, 200)));
        // Deduplicate keeps last value
        assertThat(readRows()).containsExactly(GenericRow.of(1, 200));

        // First-row mode table
        Table firstRowTable = createFirstRowTable();
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 100)));
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 200)));
        // First-row keeps first value
        assertThat(readRows(firstRowTable)).containsExactly(GenericRow.of(1, 100));
    }

    /** Test first-row mode: updating clustering value should still keep the first record. */
    @Test
    public void testFirstRowUpdateChangesClusteringSection() throws Exception {
        Table firstRowTable = createFirstRowTable();

        // Initial: key 1 in section [10-20]
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 15), GenericRow.of(2, 18)));

        // Update: key 1 tries to move to section [100-120] - should be ignored
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 110)));

        // Key 1 should keep first value (15), key 2 stays at 18
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(GenericRow.of(1, 15), GenericRow.of(2, 18));

        // Another attempt to update key 1 - still ignored
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 20)));
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(GenericRow.of(1, 15), GenericRow.of(2, 18));
    }

    /** Test first-row mode DV correctness: rapid repeated writes mark new records, not old. */
    @Test
    public void testFirstRowDeletionVectorCorrectness() throws Exception {
        Table firstRowTable = createFirstRowTable();

        // Write initial data
        writeRows(firstRowTable, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Write same keys with new values multiple times - all should be ignored
        for (int i = 0; i < 5; i++) {
            writeRows(
                    firstRowTable,
                    Arrays.asList(GenericRow.of(1, 10 + i * 10), GenericRow.of(2, 20 + i * 10)));
        }

        // Should still see the very first values
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(GenericRow.of(1, 10), GenericRow.of(2, 20));
    }

    /**
     * Test that FIRST_ROW inline dedup actually reduces the number of records written. Duplicate
     * keys should be dropped during sort-and-rewrite, resulting in fewer total rows across data
     * files compared to the number of rows written.
     */
    @Test
    public void testFirstRowInlineDedupReducesFileRows() throws Exception {
        Table firstRowTable = createFirstRowTable();

        // Commit 1: write 5 unique keys
        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 30),
                        GenericRow.of(4, 40),
                        GenericRow.of(5, 50)));

        // Commit 2: write 5 duplicate keys (all should be dropped inline)
        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(1, 99),
                        GenericRow.of(2, 99),
                        GenericRow.of(3, 99),
                        GenericRow.of(4, 99),
                        GenericRow.of(5, 99)));

        // Verify correctness: still see first values
        assertThat(readRows(firstRowTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 30),
                        GenericRow.of(4, 40),
                        GenericRow.of(5, 50));

        // Verify optimization: total row count across all data files should be exactly 5
        // (duplicates dropped during writing, not just DV-marked)
        List<Split> splits = firstRowTable.newReadBuilder().newScan().plan().splits();
        long totalRows =
                splits.stream()
                        .mapToLong(
                                split ->
                                        ((DataSplit) split)
                                                .dataFiles().stream()
                                                        .mapToLong(DataFileMeta::rowCount)
                                                        .sum())
                        .sum();
        assertThat(totalRows).isEqualTo(5);
    }

    /** Test first-row mode with many writes to trigger compaction. */
    @Test
    public void testFirstRowManyWrites() throws Exception {
        Table firstRowTable = createFirstRowTable();

        // First commit: establish initial values for keys 0-4
        List<GenericRow> firstBatch = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            firstBatch.add(GenericRow.of(i, i * 10));
        }
        writeRows(firstRowTable, firstBatch);

        // Subsequent commits: write same keys with different values
        for (int batch = 1; batch < 10; batch++) {
            List<GenericRow> batchRows = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                batchRows.add(GenericRow.of(i, i * 10 + batch * 100));
            }
            writeRows(firstRowTable, batchRows);
        }

        // Should only see the first values
        assertThat(readRows(firstRowTable)).containsExactlyInAnyOrderElementsOf(firstBatch);
    }

    /**
     * Test first-row mode with composite primary key (STRING, INT) and same values inserted twice.
     * Reproduces an issue where duplicate detection fails or produces wrong results.
     */
    @Test
    public void testFirstRowCompositePkSameValues() throws Exception {
        Table firstRowTable = createFirstRowTableCompositePk();

        // Commit 1: initial records
        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("hi"), 1, 10),
                        GenericRow.of(BinaryString.fromString("hi"), 2, 20)));

        // Verify first commit
        assertThat(readRowsCompositePk(firstRowTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("hi"), 1, 10),
                        GenericRow.of(BinaryString.fromString("hi"), 2, 20));

        // Commit 2: same keys with same values again — all should be ignored in first-row mode
        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("hi"), 1, 10),
                        GenericRow.of(BinaryString.fromString("hi"), 2, 20)));

        // Should still see the first values
        assertThat(readRowsCompositePk(firstRowTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("hi"), 1, 10),
                        GenericRow.of(BinaryString.fromString("hi"), 2, 20));
    }

    /** Test bootstrap sorting with out-of-order composite primary keys in first-row mode. */
    @Test
    public void testFirstRowCompositePkOutOfOrderKeysAcrossBootstrap() throws Exception {
        Table firstRowTable = createFirstRowTableCompositePkWithLowSpillThreshold();

        List<GenericRow> originalRows =
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("z"), 2, 20),
                        GenericRow.of(BinaryString.fromString("a"), 3, 30),
                        GenericRow.of(BinaryString.fromString("a"), 1, 10),
                        GenericRow.of(BinaryString.fromString("z"), 1, 15));
        writeRows(firstRowTable, originalRows);

        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("z"), 1, 150),
                        GenericRow.of(BinaryString.fromString("a"), 1, 100),
                        GenericRow.of(BinaryString.fromString("a"), 3, 300),
                        GenericRow.of(BinaryString.fromString("b"), 1, 40),
                        GenericRow.of(BinaryString.fromString("z"), 2, 200)));

        List<GenericRow> expected = new ArrayList<>(originalRows);
        expected.add(GenericRow.of(BinaryString.fromString("b"), 1, 40));
        assertThat(readRowsCompositePk(firstRowTable))
                .containsExactlyInAnyOrderElementsOf(expected);
        assertThat(dataFiles(firstRowTable).stream().mapToLong(DataFileMeta::rowCount).sum())
                .isEqualTo(expected.size());
    }

    /** Test first-row mode keeps original values after bootstrapping composite key index. */
    @Test
    public void testFirstRowCompositePkKeepsOriginalValuesAcrossBootstrap() throws Exception {
        Table firstRowTable = createFirstRowTableCompositePk();

        List<GenericRow> originalRows =
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("same"), 1, 10),
                        GenericRow.of(BinaryString.fromString("same"), 2, 20),
                        GenericRow.of(BinaryString.fromString("same"), 3, 30));
        writeRows(firstRowTable, originalRows);

        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(BinaryString.fromString("same"), 1, 100),
                        GenericRow.of(BinaryString.fromString("same"), 2, 200),
                        GenericRow.of(BinaryString.fromString("same"), 3, 300)));

        assertThat(readRowsCompositePk(firstRowTable))
                .containsExactlyInAnyOrderElementsOf(originalRows);
        assertThat(dataFiles(firstRowTable).stream().mapToLong(DataFileMeta::rowCount).sum())
                .isEqualTo(originalRows.size());
    }

    /** Test sort-and-rewrite writes clustering ranges in ascending order. */
    @Test
    public void testFirstRowSortAndRewriteFileKeepsAscendingClusteringRange() throws Exception {
        Table firstRowTable = createFirstRowTableWithCompositeClusteringColumns();

        writeRows(
                firstRowTable,
                Arrays.asList(
                        GenericRow.of(1, BinaryString.fromString("same"), 2),
                        GenericRow.of(2, BinaryString.fromString("same"), 1)));

        List<DataFileMeta> dataFiles = dataFiles(firstRowTable);
        assertThat(dataFiles).hasSize(1);
        DataFileMeta dataFile = dataFiles.get(0);
        assertThat(dataFile.minKey().getInt(1)).isEqualTo(1);
        assertThat(dataFile.maxKey().getInt(1)).isEqualTo(2);
    }

    /** Test sort-and-rewrite writes composite clustering ranges by leading string column. */
    @Test
    public void testCompositeClusteringLeadingStringRangeOrder() throws Exception {
        Table compositeClusteringTable = createTableWithCompositeClusteringColumns();

        writeRows(
                compositeClusteringTable,
                Arrays.asList(
                        GenericRow.of(1, BinaryString.fromString("z"), 1),
                        GenericRow.of(2, BinaryString.fromString("a"), 2),
                        GenericRow.of(3, BinaryString.fromString("a"), 1),
                        GenericRow.of(4, BinaryString.fromString("m"), 9)));

        List<DataFileMeta> dataFiles = dataFiles(compositeClusteringTable);
        assertThat(dataFiles).hasSize(1);
        DataFileMeta dataFile = dataFiles.get(0);
        assertThat(dataFile.minKey().getString(0)).isEqualTo(BinaryString.fromString("a"));
        assertThat(dataFile.minKey().getInt(1)).isEqualTo(1);
        assertThat(dataFile.maxKey().getString(0)).isEqualTo(BinaryString.fromString("z"));
        assertThat(dataFile.maxKey().getInt(1)).isEqualTo(1);
    }

    /** Test deduplicate mode with composite clustering columns and cross-range updates. */
    @Test
    public void testCompositeClusteringColumnsDeduplicateMode() throws Exception {
        Table compositeClusteringTable = createTableWithCompositeClusteringColumns();

        writeRows(
                compositeClusteringTable,
                Arrays.asList(
                        GenericRow.of(1, BinaryString.fromString("z"), 20),
                        GenericRow.of(2, BinaryString.fromString("a"), 10)));
        writeRows(
                compositeClusteringTable,
                Arrays.asList(
                        GenericRow.of(1, BinaryString.fromString("a"), 5),
                        GenericRow.of(2, BinaryString.fromString("z"), 30),
                        GenericRow.of(3, BinaryString.fromString("m"), 15)));

        assertThat(readRowsWithStringClustering(compositeClusteringTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, BinaryString.fromString("a"), 5),
                        GenericRow.of(2, BinaryString.fromString("z"), 30),
                        GenericRow.of(3, BinaryString.fromString("m"), 15));

        PredicateBuilder pb = new PredicateBuilder(compositeClusteringTable.rowType());

        assertThat(readRowsWithStringClustering(compositeClusteringTable, pb.lessOrEqual(2, 15)))
                .contains(GenericRow.of(1, BinaryString.fromString("a"), 5));
        assertThat(readRowsWithStringClustering(compositeClusteringTable, pb.greaterThan(2, 20)))
                .contains(GenericRow.of(2, BinaryString.fromString("z"), 30));
    }

    // ==================== Spill Tests ====================

    /** Test first-row mode with spill: keeps first values despite many duplicate commits. */
    @Test
    public void testFirstRowSpillBasic() throws Exception {
        Table spillFirstRowTable = createFirstRowTableWithLowSpillThreshold();

        // Commit 1: initial records
        writeRows(spillFirstRowTable, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));

        // Commits 2-5: same keys with different values - all should be ignored
        writeRows(spillFirstRowTable, Arrays.asList(GenericRow.of(1, 99), GenericRow.of(3, 30)));
        writeRows(spillFirstRowTable, Arrays.asList(GenericRow.of(2, 88), GenericRow.of(4, 40)));
        writeRows(spillFirstRowTable, Arrays.asList(GenericRow.of(1, 77), GenericRow.of(2, 66)));
        writeRows(spillFirstRowTable, Arrays.asList(GenericRow.of(3, 55), GenericRow.of(4, 44)));

        // Key 1,2 should keep first values; key 3,4 keep their first appearance
        assertThat(readRows(spillFirstRowTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 30),
                        GenericRow.of(4, 40));
    }

    /** Test first-row mode with spill and many writes to stress test. */
    @Test
    public void testFirstRowSpillManyWrites() throws Exception {
        Table spillFirstRowTable = createFirstRowTableWithLowSpillThreshold();

        // First commit: establish initial values for keys 0-4
        List<GenericRow> firstBatch = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            firstBatch.add(GenericRow.of(i, i * 10));
        }
        writeRows(spillFirstRowTable, firstBatch);

        // Subsequent commits: write same keys with different values
        for (int batch = 1; batch < 10; batch++) {
            List<GenericRow> batchRows = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                batchRows.add(GenericRow.of(i, i * 10 + batch * 100));
            }
            writeRows(spillFirstRowTable, batchRows);
        }

        // Should only see the first values
        assertThat(readRows(spillFirstRowTable)).containsExactlyInAnyOrderElementsOf(firstBatch);
    }

    @Test
    public void testSameKeysMultipleTimesAcrossCommitsInSpill() throws Exception {
        Table spillTable = createTableWithLowSpillThreshold();
        // Write same keys multiple times across different commits
        writeRows(spillTable, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(1, 11), GenericRow.of(3, 30)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(2, 22), GenericRow.of(4, 40)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(1, 12), GenericRow.of(2, 23)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(3, 33), GenericRow.of(4, 44)));

        // Should see latest values for each key (deduplicate mode)
        assertThat(readRows(spillTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 12),
                        GenericRow.of(2, 23),
                        GenericRow.of(3, 33),
                        GenericRow.of(4, 44));
    }

    /**
     * Test row-based spill when merging many files. Uses a low spillThreshold to trigger spill
     * logic with fewer files.
     */
    @Test
    public void testSpillWithManyFiles() throws Exception {
        Table spillTable = createTableWithLowSpillThreshold();

        // Write many separate commits to create many files
        // Each commit creates a new file, and we want to exceed spillThreshold (set to 2)
        List<GenericRow> allRows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            List<GenericRow> batch =
                    Arrays.asList(
                            GenericRow.of(i * 2, i * 10), GenericRow.of(i * 2 + 1, i * 10 + 5));
            writeRows(spillTable, batch);
            allRows.addAll(batch);
        }

        // All rows should be readable after compaction with spill
        assertThat(readRows(spillTable)).containsExactlyInAnyOrderElementsOf(allRows);
    }

    /** Test spill with overlapping clustering ranges. */
    @Test
    public void testSpillWithOverlappingRanges() throws Exception {
        Table spillTable = createTableWithLowSpillThreshold();

        // Create files with overlapping clustering ranges to trigger merge
        writeRows(spillTable, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(3, 15), GenericRow.of(4, 25)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(5, 12), GenericRow.of(6, 22)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(7, 18), GenericRow.of(8, 28)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(9, 14), GenericRow.of(10, 24)));

        List<GenericRow> expected =
                Arrays.asList(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 15),
                        GenericRow.of(4, 25),
                        GenericRow.of(5, 12),
                        GenericRow.of(6, 22),
                        GenericRow.of(7, 18),
                        GenericRow.of(8, 28),
                        GenericRow.of(9, 14),
                        GenericRow.of(10, 24));
        assertThat(readRows(spillTable)).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** Test spill with deduplication across separate compaction rounds. */
    @Test
    public void testSpillWithDeduplication() throws Exception {
        Table spillTable = createTableWithLowSpillThreshold();

        // First round: write initial data
        writeRows(spillTable, Arrays.asList(GenericRow.of(1, 10), GenericRow.of(2, 20)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(3, 30), GenericRow.of(4, 40)));

        // Verify initial data
        assertThat(readRows(spillTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 10),
                        GenericRow.of(2, 20),
                        GenericRow.of(3, 30),
                        GenericRow.of(4, 40));

        // Second round: update keys with new values
        writeRows(spillTable, Arrays.asList(GenericRow.of(1, 11), GenericRow.of(2, 22)));
        writeRows(spillTable, Arrays.asList(GenericRow.of(3, 33), GenericRow.of(4, 44)));

        // Should see latest values for each key
        assertThat(readRows(spillTable))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 11),
                        GenericRow.of(2, 22),
                        GenericRow.of(3, 33),
                        GenericRow.of(4, 44));
    }

    // ==================== Stream Write with Frequent Compact Tests ====================

    /**
     * Test that frequent compact triggers during streaming writes don't corrupt data. This
     * exercises the {@code if (taskFuture != null) return} guard in {@code
     * ClusteringCompactManager.triggerCompaction}.
     */
    @Test
    public void testStreamWriteFrequentCompact() throws Exception {
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        try (StreamTableWrite write =
                        (StreamTableWrite) writeBuilder.newWrite().withIOManager(ioManager);
                StreamTableCommit commit = writeBuilder.newCommit()) {
            long commitId = 0;
            for (int round = 0; round < 20; round++) {
                write.write(GenericRow.of(round, round * 10));
                // Trigger compact on every round for both buckets
                write.compact(BinaryRow.EMPTY_ROW, 0, false);
                write.compact(BinaryRow.EMPTY_ROW, 1, false);
                commit.commit(commitId, write.prepareCommit(false, commitId));
                commitId++;
            }

            // Final commit with waitCompaction to ensure all compactions finish
            commit.commit(commitId, write.prepareCommit(true, commitId));

            // All 20 distinct keys should be present
            List<GenericRow> expected = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                expected.add(GenericRow.of(i, i * 10));
            }
            assertThat(readRows()).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    /**
     * Test streaming writes with overlapping keys and frequent compaction. The {@code taskFuture !=
     * null} guard should safely skip redundant compaction triggers while still producing correct
     * deduplicated results.
     */
    @Test
    public void testStreamWriteFrequentCompactWithOverlappingKeys() throws Exception {
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        try (StreamTableWrite write =
                        (StreamTableWrite) writeBuilder.newWrite().withIOManager(ioManager);
                StreamTableCommit commit = writeBuilder.newCommit()) {
            long commitId = 0;
            for (int round = 0; round < 20; round++) {
                // Write overlapping keys: keys 0-4 are updated every round
                for (int i = 0; i < 5; i++) {
                    write.write(GenericRow.of(i, round * 100 + i));
                }
                write.compact(BinaryRow.EMPTY_ROW, 0, false);
                write.compact(BinaryRow.EMPTY_ROW, 1, false);
                commit.commit(commitId, write.prepareCommit(true, commitId));
                commitId++;
            }

            // Final wait for compaction
            commit.commit(commitId, write.prepareCommit(true, commitId));

            // Should see only the latest values from round 19
            assertThat(readRows())
                    .containsExactlyInAnyOrder(
                            GenericRow.of(0, 1900),
                            GenericRow.of(1, 1901),
                            GenericRow.of(2, 1902),
                            GenericRow.of(3, 1903),
                            GenericRow.of(4, 1904));
        }
    }

    @Test
    public void testNoUpgradeForPkClusteringOverride() throws Exception {
        Identifier identifier = Identifier.create("default", "no_upgrade_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option("write-only", "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        Table writeOnlyTable = catalog.getTable(identifier);

        // normal append commit to create initial data
        BatchWriteBuilder appendBuilder = writeOnlyTable.newBatchWriteBuilder();
        try (BatchTableWrite write = appendBuilder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = appendBuilder.newCommit()) {
            write.write(GenericRow.of(1, 10));
            write.write(GenericRow.of(2, 20));
            commit.commit(write.prepareCommit());
        }

        // overwrite commit — files should NOT be upgraded because pkClusteringOverride is true
        BatchWriteBuilder overwriteBuilder = writeOnlyTable.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = overwriteBuilder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = overwriteBuilder.newCommit()) {
            write.write(GenericRow.of(3, 30));
            write.write(GenericRow.of(4, 40));
            commit.commit(write.prepareCommit());
        }

        List<Split> splits = writeOnlyTable.newReadBuilder().newScan().plan().splits();
        for (Split split : splits) {
            for (DataFileMeta file : ((DataSplit) split).dataFiles()) {
                assertThat(file.level()).isEqualTo(0);
            }
        }
    }

    private Table createMergeOnReadTable(MergeEngine mergeEngine) throws Exception {
        Identifier identifier = Identifier.create("default", "merge_on_read");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(DELETION_VECTORS_MERGE_ON_READ.key(), "true")
                        .option(MERGE_ENGINE.key(), mergeEngine.toString())
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createFirstRowTableWithLowSpillThreshold() throws Exception {
        Identifier identifier = Identifier.create("default", "first_row_spill_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(MERGE_ENGINE.key(), "first-row")
                        .option(SORT_SPILL_THRESHOLD.key(), "2")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createTableWithLowSpillThreshold() throws Exception {
        Identifier identifier = Identifier.create("default", "spill_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(SORT_SPILL_THRESHOLD.key(), "2") // Low threshold to trigger spill
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createFirstRowTable() throws Exception {
        Identifier identifier = Identifier.create("default", "first_row_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(MERGE_ENGINE.key(), "first-row")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createFirstRowTableWithoutDv() throws Exception {
        Identifier identifier = Identifier.create("default", "first_row_no_dv_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(MERGE_ENGINE.key(), "first-row")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createTableCompositePk() throws Exception {
        Identifier identifier = Identifier.create("default", "composite_pk_table");
        Schema schema =
                Schema.newBuilder()
                        .column("k1", DataTypes.STRING())
                        .column("k2", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("k1", "k2")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "v")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createFirstRowTableCompositePkWithLowSpillThreshold() throws Exception {
        Identifier identifier = Identifier.create("default", "first_row_composite_pk_spill_table");
        Schema schema =
                Schema.newBuilder()
                        .column("k1", DataTypes.STRING())
                        .column("k2", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("k1", "k2")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "v")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(MERGE_ENGINE.key(), "first-row")
                        .option(SORT_SPILL_THRESHOLD.key(), "2")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createFirstRowTableCompositePk() throws Exception {
        Identifier identifier = Identifier.create("default", "first_row_composite_pk_table");
        Schema schema =
                Schema.newBuilder()
                        .column("k1", DataTypes.STRING())
                        .column("k2", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("k1", "k2")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "v")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(MERGE_ENGINE.key(), "first-row")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createFirstRowTableWithCompositeClusteringColumns() throws Exception {
        Identifier identifier =
                Identifier.create("default", "first_row_composite_clustering_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "c,b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .option(MERGE_ENGINE.key(), "first-row")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private Table createTableWithCompositeClusteringColumns() throws Exception {
        Identifier identifier = Identifier.create("default", "composite_clustering_table");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(BUCKET.key(), "1")
                        .option(CLUSTERING_COLUMNS.key(), "c,b")
                        .option(PK_CLUSTERING_OVERRIDE.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private List<GenericRow> readRowsCompositePk(Table targetTable) throws Exception {
        ReadBuilder readBuilder = targetTable.newReadBuilder();
        @SuppressWarnings("resource")
        CloseableIterator<InternalRow> iterator =
                readBuilder
                        .newRead()
                        .createReader(readBuilder.newScan().plan())
                        .toCloseableIterator();
        List<GenericRow> result = new ArrayList<>();
        while (iterator.hasNext()) {
            InternalRow row = iterator.next();
            result.add(GenericRow.of(row.getString(0), row.getInt(1), row.getInt(2)));
        }
        return result;
    }

    private void writeRows(List<GenericRow> rows) throws Exception {
        writeRows(table, rows);
    }

    private void writeRows(Table targetTable, List<GenericRow> rows) throws Exception {
        BatchWriteBuilder writeBuilder = targetTable.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void compact(Table targetTable) throws Exception {
        int buckets = ((FileStoreTable) targetTable).coreOptions().bucket();
        BatchWriteBuilder writeBuilder = targetTable.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int bucket = 0; bucket < buckets; bucket++) {
                write.compact(BinaryRow.EMPTY_ROW, bucket, true);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private List<String> incrementalDiff(Table targetTable, long startSnapshot) throws Exception {
        return incrementalDiff(targetTable, startSnapshot, true);
    }

    private List<String> incrementalDiff(
            Table targetTable, long startSnapshot, boolean withIOManager) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(
                INCREMENTAL_BETWEEN.key(),
                startSnapshot + "," + targetTable.latestSnapshot().get().id());
        options.put(INCREMENTAL_BETWEEN_SCAN_MODE.key(), "diff");
        ReadBuilder readBuilder = targetTable.copy(options).newReadBuilder();
        List<String> rows = new ArrayList<>();
        TableRead read = readBuilder.newRead();
        if (withIOManager) {
            read.withIOManager(ioManager);
        }
        read.createReader(readBuilder.newScan().plan())
                .forEachRemaining(
                        row ->
                                rows.add(
                                        DataFormatTestUtil.internalRowToString(
                                                row, targetTable.rowType())));
        return rows;
    }

    private List<GenericRow> readRows() throws Exception {
        return readRows(table);
    }

    private List<GenericRow> readRowsWithFileLevels(Table targetTable, Integer... levels)
            throws Exception {
        ReadBuilder readBuilder = targetTable.newReadBuilder();
        return readRows(readBuilder, singletonList(singleSplitWithFileLevels(readBuilder, levels)));
    }

    private List<GenericRow> readRows(ReadBuilder readBuilder, List<Split> splits)
            throws Exception {
        List<GenericRow> rows = new ArrayList<>();
        readBuilder
                .newRead()
                .withIOManager(ioManager)
                .createReader(splits)
                .forEachRemaining(row -> rows.add(GenericRow.of(row.getInt(0), row.getInt(1))));
        return rows;
    }

    private DataSplit singleSplitWithFileLevels(ReadBuilder readBuilder, Integer... levels) {
        List<Split> splits = readBuilder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataSplit split = (DataSplit) splits.get(0);
        assertThat(split.dataFiles())
                .extracting(DataFileMeta::level)
                .containsExactlyInAnyOrder(levels);
        return split;
    }

    private List<GenericRow> readRows(Table targetTable) throws Exception {
        return readRows(targetTable, null);
    }

    private List<GenericRow> readRows(Table targetTable, Predicate filter) throws Exception {
        ReadBuilder readBuilder = targetTable.newReadBuilder();
        if (filter != null) {
            readBuilder.withFilter(filter);
        }
        @SuppressWarnings("resource")
        CloseableIterator<InternalRow> iterator =
                readBuilder
                        .newRead()
                        .createReader(readBuilder.newScan().plan())
                        .toCloseableIterator();
        List<GenericRow> result = new ArrayList<>();
        while (iterator.hasNext()) {
            InternalRow row = iterator.next();
            result.add(GenericRow.of(row.getInt(0), row.getInt(1)));
        }
        return result;
    }

    private List<GenericRow> readRowsWithStringClustering(Table targetTable) throws Exception {
        return readRowsWithStringClustering(targetTable, null);
    }

    private List<GenericRow> readRowsWithStringClustering(Table targetTable, Predicate filter)
            throws Exception {
        ReadBuilder readBuilder = targetTable.newReadBuilder();
        if (filter != null) {
            readBuilder.withFilter(filter);
        }
        @SuppressWarnings("resource")
        CloseableIterator<InternalRow> iterator =
                readBuilder
                        .newRead()
                        .createReader(readBuilder.newScan().plan())
                        .toCloseableIterator();
        List<GenericRow> result = new ArrayList<>();
        while (iterator.hasNext()) {
            InternalRow row = iterator.next();
            result.add(GenericRow.of(row.getInt(0), row.getString(1), row.getInt(2)));
        }
        return result;
    }

    private List<DataFileMeta> dataFiles(Table targetTable) {
        List<DataFileMeta> result = new ArrayList<>();
        for (Split split : targetTable.newReadBuilder().newScan().plan().splits()) {
            result.addAll(((DataSplit) split).dataFiles());
        }
        return result;
    }

    private int countFiles(Table targetTable, Predicate filter) {
        ReadBuilder readBuilder = targetTable.newReadBuilder();
        if (filter != null) {
            readBuilder.withFilter(filter);
        }
        return readBuilder.newScan().plan().splits().stream()
                .mapToInt(split -> ((DataSplit) split).dataFiles().size())
                .sum();
    }
}
