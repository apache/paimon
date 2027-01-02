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

package org.apache.paimon.flink.lookup;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.FlinkConnectorOptions.LookupCacheMode;
import org.apache.paimon.flink.lookup.PrimaryKeyPartialLookupTable.LocalQueryExecutor;
import org.apache.paimon.flink.lookup.PrimaryKeyPartialLookupTable.QueryExecutor;
import org.apache.paimon.flink.lookup.PrimaryKeyPartialLookupTable.RemoteQueryExecutor;
import org.apache.paimon.flink.lookup.partitioner.BucketIdExtractor;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.service.ServiceManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.HintFileUtils;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.ProcedureUtils;
import org.apache.paimon.utils.TraceableFileIO;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.flink.FlinkConnectorOptions.LOOKUP_CACHE_MODE;
import static org.apache.paimon.flink.FlinkConnectorOptions.LOOKUP_REFRESH_TIME_PERIODS_BLACKLIST;
import static org.apache.paimon.flink.FlinkConnectorOptions.LookupCacheMode.FULL;
import static org.apache.paimon.flink.lookup.LookupFileStoreTable.LookupStreamScanMode.CHANGELOG;
import static org.apache.paimon.operation.FileStoreCommit.LOOKUP_COMPACT_FROM_OVERWRITE;
import static org.apache.paimon.service.ServiceManager.PRIMARY_KEY_LOOKUP;
import static org.apache.paimon.testutils.assertj.PaimonAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;

/** Tests for {@link FileStoreLookupFunction}. */
public class FileStoreLookupFunctionTest {

    private static final Random RANDOM = new Random();

    @TempDir private Path tempDir;

    private final String commitUser = UUID.randomUUID().toString();
    private final TraceableFileIO fileIO = new TraceableFileIO();

    private org.apache.paimon.fs.Path tablePath;
    private FileStoreLookupFunction lookupFunction;
    private FileStoreTable table;

    @BeforeEach
    public void before() throws Exception {
        tablePath = new org.apache.paimon.fs.Path(tempDir.toString());
    }

    private void createLookupFunction(boolean refreshAsync) throws Exception {
        createLookupFunction(true, false, false, refreshAsync, null);
    }

    private void createLookupFunction(
            boolean isPartition,
            boolean joinEqualPk,
            boolean dynamicPartition,
            boolean refreshAsync,
            Integer fullLoadThreshold)
            throws Exception {
        table =
                createFileStoreTable(
                        isPartition, dynamicPartition, refreshAsync, fullLoadThreshold);
        lookupFunction = createLookupFunction(table, joinEqualPk);
        lookupFunction.open(tempDir.toString());
    }

    private FileStoreLookupFunction createLookupFunction(
            FileStoreTable table, boolean joinEqualPk) {
        return new FileStoreLookupFunction(
                table,
                new int[] {0, 1},
                joinEqualPk ? new int[] {0, 1} : new int[] {1},
                null,
                null);
    }

    private FileStoreTable createFileStoreTable(
            boolean isPartition,
            boolean dynamicPartition,
            boolean refreshAsync,
            Integer fullLoadThreshold)
            throws Exception {
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        Options conf = new Options();
        conf.set(FlinkConnectorOptions.LOOKUP_REFRESH_ASYNC, refreshAsync);
        conf.set(CoreOptions.BUCKET, 2);
        conf.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, 3);
        conf.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN, 2);
        conf.set(CoreOptions.LOOKUP_CONTINUOUS_DISCOVERY_INTERVAL, Duration.ofSeconds(1));
        if (dynamicPartition) {
            conf.set(FlinkConnectorOptions.SCAN_PARTITIONS, "max_pt()");
        }

        if (fullLoadThreshold != null) {
            conf.set(FlinkConnectorOptions.LOOKUP_REFRESH_FULL_LOAD_THRESHOLD, fullLoadThreshold);
        }

        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()},
                        new String[] {"pt", "k", "v"});
        Schema schema =
                new Schema(
                        rowType.getFields(),
                        isPartition ? Collections.singletonList("pt") : Collections.emptyList(),
                        Arrays.asList("pt", "k"),
                        conf.toMap(),
                        "");
        TableSchema tableSchema = schemaManager.createTable(schema);
        return FileStoreTableFactory.create(
                fileIO, new org.apache.paimon.fs.Path(tempDir.toString()), tableSchema);
    }

    @AfterEach
    public void close() throws Exception {
        if (lookupFunction != null) {
            lookupFunction.close();
        }
    }

    @Test
    public void testCompatibilityForOldVersion() throws Exception {
        createLookupFunction(false, true, false, false, null);
        commit(writeCommit(1));
        PrimaryKeyPartialLookupTable lookupTable =
                (PrimaryKeyPartialLookupTable) lookupFunction.lookupTable();
        LocalQueryExecutor queryExecutor = (LocalQueryExecutor) lookupTable.queryExecutor();

        // set totalBuckets to null, for testing old version
        DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Field field = DataSplit.class.getDeclaredField("totalBuckets");
        field.setAccessible(true);
        field.set(split, null);
        assertThat(split.totalBuckets()).isNull();

        // assert num buckets should be 2
        queryExecutor.refreshSplit(split);
        assertThat(queryExecutor.numBuckets(EMPTY_ROW)).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDefaultLocalPartial(boolean refreshAsync) throws Exception {
        createLookupFunction(false, true, false, refreshAsync, null);
        assertThat(lookupFunction.lookupTable()).isInstanceOf(PrimaryKeyPartialLookupTable.class);
        QueryExecutor queryExecutor =
                ((PrimaryKeyPartialLookupTable) lookupFunction.lookupTable()).queryExecutor();
        assertThat(queryExecutor).isInstanceOf(LocalQueryExecutor.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDefaultRemotePartial(boolean refreshAsync) throws Exception {
        createLookupFunction(false, true, false, refreshAsync, null);
        ServiceManager serviceManager = new ServiceManager(fileIO, tablePath);
        serviceManager.resetService(
                PRIMARY_KEY_LOOKUP, new InetSocketAddress[] {new InetSocketAddress(1)});
        lookupFunction.open(tempDir.toString());
        assertThat(lookupFunction.lookupTable()).isInstanceOf(PrimaryKeyPartialLookupTable.class);
        QueryExecutor queryExecutor =
                ((PrimaryKeyPartialLookupTable) lookupFunction.lookupTable()).queryExecutor();
        assertThat(queryExecutor).isInstanceOf(RemoteQueryExecutor.class);
    }

    @Test
    public void testFallbackUpdatesCacheModeToFull() throws Exception {
        table =
                createFileStoreTable(false, false, false, null)
                        .copy(Collections.singletonMap(CoreOptions.SEQUENCE_FIELD.key(), "v"));
        lookupFunction = createLookupFunction(table, true);
        lookupFunction.open(tempDir.toString());

        assertThat(lookupFunction.lookupTable()).isInstanceOf(FullCacheLookupTable.class);
        FullCacheLookupTable fullCacheLookupTable =
                (FullCacheLookupTable) lookupFunction.lookupTable();
        assertThat(
                        Options.fromMap(fullCacheLookupTable.context.table.options())
                                .get(LOOKUP_CACHE_MODE))
                .isEqualTo(FULL);
        assertThat(
                        fullCacheLookupTable.context.table.lookupStreamScanMode(
                                fullCacheLookupTable.context.table.wrapped(),
                                fullCacheLookupTable.context.joinKey))
                .isEqualTo(CHANGELOG);
    }

    @Test
    public void testLookupScanLeak() throws Exception {
        createLookupFunction(false);
        commit(writeCommit(1));
        lookupFunction.lookup(GenericRowData.of(1, 1, 10L));
        assertThat(
                        TraceableFileIO.openInputStreams(
                                        s -> s.toString().contains(tempDir.toString()))
                                .size())
                .isEqualTo(0);

        commit(writeCommit(10));
        lookupFunction.lookup(GenericRowData.of(1, 1, 10L));
        assertThat(
                        TraceableFileIO.openInputStreams(
                                        s -> s.toString().contains(tempDir.toString()))
                                .size())
                .isEqualTo(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLookupExpiredSnapshot(boolean refreshAsync) throws Exception {
        createLookupFunction(refreshAsync);
        commit(writeCommit(1));
        lookupFunction.lookup(GenericRowData.of(1, 1, 10L));

        commit(writeCommit(2));
        commit(writeCommit(3));
        commit(writeCommit(4));
        commit(writeCommit(5));
        lookupFunction.lookup(GenericRowData.of(1, 1, 10L));
    }

    @Test
    public void testLookupDynamicPartition() throws Exception {
        createLookupFunction(true, false, true, false, null);
        commit(writeCommit(1));
        lookupFunction.lookup(GenericRowData.of(1, 1, 10L));
        assertThat(
                        TraceableFileIO.openInputStreams(
                                        s -> s.toString().contains(tempDir.toString()))
                                .size())
                .isEqualTo(0);

        commit(writeCommit(10));
        lookupFunction.lookup(GenericRowData.of(1, 1, 10L));
        assertThat(
                        TraceableFileIO.openInputStreams(
                                        s -> s.toString().contains(tempDir.toString()))
                                .size())
                .isEqualTo(0);
    }

    @Test
    public void testParseWrongTimePeriodsBlacklist() throws Exception {
        FileStoreTable table = createFileStoreTable(false, false, false, null);

        FileStoreTable table1 =
                table.copy(
                        Collections.singletonMap(
                                LOOKUP_REFRESH_TIME_PERIODS_BLACKLIST.key(),
                                "2024-10-31 12:00,2024-10-31 16:00"));
        assertThatThrownBy(() -> createLookupFunction(table1, true))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class,
                                "Incorrect time periods format: [2024-10-31 12:00,2024-10-31 16:00]."));

        FileStoreTable table2 =
                table.copy(
                        Collections.singletonMap(
                                LOOKUP_REFRESH_TIME_PERIODS_BLACKLIST.key(),
                                "20241031 12:00->20241031 16:00"));
        assertThatThrownBy(() -> createLookupFunction(table2, true))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class,
                                "Date time format error: [20241031 12:00]"));

        FileStoreTable table3 =
                table.copy(
                        Collections.singletonMap(
                                LOOKUP_REFRESH_TIME_PERIODS_BLACKLIST.key(),
                                "2024-10-31 12:00->2024-10-31 16:00,2024-10-31 20:00->2024-10-31 18:00"));
        assertThatThrownBy(() -> createLookupFunction(table3, true))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class,
                                "Incorrect time period: [2024-10-31 20:00->2024-10-31 18:00]"));
    }

    @Test
    public void testCheckRefreshInBlacklist() throws Exception {
        Instant now = Instant.now();
        Instant start = Instant.ofEpochSecond(now.getEpochSecond() / 60 * 60);
        Instant end = start.plusSeconds(30 * 60);

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
        String left = start.atZone(ZoneId.systemDefault()).format(formatter);
        String right = end.atZone(ZoneId.systemDefault()).format(formatter);

        FileStoreTable table =
                createFileStoreTable(false, false, false, null)
                        .copy(
                                Collections.singletonMap(
                                        LOOKUP_REFRESH_TIME_PERIODS_BLACKLIST.key(),
                                        left + "->" + right));

        FileStoreLookupFunction lookupFunction = createLookupFunction(table, true);

        lookupFunction.tryRefresh();

        assertThat(lookupFunction.nextBlacklistCheckTime()).isEqualTo(end.toEpochMilli() + 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLookupTableWithFullLoad(boolean joinEqualPk) throws Exception {
        createLookupFunction(false, joinEqualPk, false, false, 3);

        if (joinEqualPk) {
            assertThat(lookupFunction.lookupTable())
                    .isInstanceOf(PrimaryKeyPartialLookupTable.class);
        } else {
            assertThat(lookupFunction.lookupTable()).isInstanceOf(FullCacheLookupTable.class);
        }

        GenericRow expectedRow = GenericRow.of(1, 1, 1L);
        StreamTableWrite writer = table.newStreamWriteBuilder().newWrite();
        writer.write(expectedRow);
        commit(writer.prepareCommit(true, 1));

        List<RowData> result = new ArrayList<>(lookupFunction.lookup(GenericRowData.of(1, 1, 1L)));
        assertThat(result).size().isEqualTo(1);
        RowData resultRow = result.get(0);
        assertThat(resultRow.getInt(0)).isEqualTo(expectedRow.getInt(0));
        assertThat(resultRow.getInt(1)).isEqualTo(expectedRow.getInt(1));

        // Create more commits to exceed threshold (3 more to have gap > 3)
        for (int i = 2; i < 6; i++) {
            writer.write(GenericRow.of(i, i, (long) i));
            commit(writer.prepareCommit(true, i));
        }
        writer.close();

        // wait refresh
        Thread.sleep(2000);

        expectedRow = GenericRow.of(5, 5, 5L);
        assertThat(lookupFunction.shouldDoFullLoad()).isTrue();
        lookupFunction.tryRefresh();
        result = new ArrayList<>(lookupFunction.lookup(GenericRowData.of(5, 5, 5L)));
        assertThat(result).size().isEqualTo(1);
        resultRow = result.get(0);
        assertThat(resultRow.getInt(0)).isEqualTo(expectedRow.getInt(0));
        assertThat(resultRow.getInt(1)).isEqualTo(expectedRow.getInt(1));
    }

    @ParameterizedTest(name = "refreshBeforeCompact = {0}")
    @ValueSource(booleans = {false, true})
    public void testFullLookupDuringPartitionOverwrite(boolean refreshBeforeCompact)
            throws Exception {
        table = createLookupChangelogTable(FULL);
        GenericRow unchanged = GenericRow.of(2, 1, 20L);
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 1, 10L), unchanged);
        openLookup();
        assertLookupValue(1, 1, 10L);

        GenericRow replacement = GenericRow.of(1, 2, 30L);
        overwritePartition(
                replacement,
                () -> {
                    if (refreshBeforeCompact) {
                        // Refresh without assuming what the overwritten partition returns yet.
                        assertLookupValue(2, 1, 20L);
                    }
                });

        List<GenericRow> actual = new ArrayList<>();
        table.newRead()
                .createReader(table.newScan().plan())
                .transform(row -> GenericRow.of(row.getInt(0), row.getInt(1), row.getLong(2)))
                .forEachRemaining(actual::add);
        assertThat(actual).containsExactlyInAnyOrder(replacement, unchanged);

        // Each lookup can refresh the cache. Check the new key on the first lookup after COMPACT.
        assertLookupValue(1, 2, 30L);
        assertThat(lookupFunction.lookup(GenericRowData.of(1, 1))).isEmpty();
        assertLookupValue(2, 1, 20L);

        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 2, 40L));
        assertLookupValue(1, 2, 40L);
    }

    @ParameterizedTest
    @CsvSource({"FULL,false", "MEMORY,false", "FULL,true"})
    public void testLookupBootstrapDuringOverwrite(LookupCacheMode cacheMode, boolean legacy)
            throws Exception {
        table = createLookupChangelogTable(cacheMode);
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 1, 10L));
        FileStoreTable writeOnly =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));

        overwritePartition(
                GenericRow.of(1, 2, 30L),
                () -> {
                    // Another writer can commit before the overwrite's compaction. Its level-0
                    // data must stay invisible until its own changelog arrives.
                    writeBatch(writeOnly.newBatchWriteBuilder(), GenericRow.of(1, 3, 20L));
                    assertThat(table.snapshotManager().latestSnapshot().commitKind())
                            .isEqualTo(Snapshot.CommitKind.APPEND);
                    openLookup();
                    assertThat(lookupFunction.lookup(GenericRowData.of(1, 3))).isEmpty();
                });

        if (legacy) {
            removeCompactionMetadata(table.snapshotManager().latestSnapshot());
        }
        LookupTable cache = lookupFunction.lookupTable();
        assertLookupValue(1, 2, 30L);
        assertThat(lookupFunction.lookupTable()).isSameAs(cache);
        assertThat(lookupFunction.lookup(GenericRowData.of(1, 3))).isEmpty();
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 3, 21L));
        assertLookupValue(1, 3, 21L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLegacyOverwriteAcrossBuckets(boolean manifestFilter) throws Exception {
        table = createLookupChangelogTable(FULL);
        writeBatch(
                table.newBatchWriteBuilder(),
                GenericRow.of(2, 1, 10L),
                GenericRow.of(2, 2, 20L),
                GenericRow.of(2, 3, 30L),
                GenericRow.of(2, 4, 40L));
        List<LookupDataTableScan> scans = new ArrayList<>();
        for (int bucket : Arrays.asList(0, 1)) {
            LookupDataTableScan scan =
                    new LookupDataTableScan(table, table.newSnapshotReader(), CHANGELOG);
            if (manifestFilter) {
                scan.snapshotReader().withManifestEntryFilter(entry -> entry.bucket() == bucket);
            } else {
                scan.withBucketFilter(id -> id == bucket);
            }
            scans.add(scan);
        }
        List<TableScan.Plan> bootstrap = new ArrayList<>();
        overwritePartition(
                () -> scans.forEach(scan -> bootstrap.add(scan.plan())),
                null,
                GenericRow.of(1, 1, 10L),
                GenericRow.of(1, 2, 20L),
                GenericRow.of(1, 3, 30L),
                GenericRow.of(1, 4, 40L));
        removeCompactionMetadata(table.snapshotManager().latestSnapshot());
        assertThat(bootstrap).hasSize(2);
        for (int bucket : Arrays.asList(0, 1)) {
            assertThat(bootstrap.get(bucket).splits())
                    .extracting(split -> ((DataSplit) split).bucket())
                    .containsExactly(bucket);
            assertThat(scans.get(bucket).plan().splits())
                    .extracting(split -> ((IncrementalSplit) split).bucket())
                    .containsExactly(bucket);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLookupBootstrapWithPendingCompaction(boolean filter) throws Exception {
        table = createLookupChangelogTable(FULL);
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 1, 10L));
        FileStoreTable writeOnly =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));
        writeBatch(writeOnly.newBatchWriteBuilder(), GenericRow.of(1, 1, 11L));

        LookupDataTableScan scan =
                new LookupDataTableScan(table, table.newSnapshotReader(), CHANGELOG);
        if (filter) {
            // Only the pending file matches. It must not disable pruning of the visible file.
            scan.withFilter(new PredicateBuilder(table.rowType()).equal(2, 11L));
            assertThat(scan.plan().splits()).isEmpty();
        } else {
            // An overlapping level-0 file must not force a merge of the visible files.
            List<DataSplit> expected =
                    table.newSnapshotReader()
                            .dropStats()
                            .withLevelFilter(level -> level > 0)
                            .read()
                            .dataSplits();
            assertThat(expected).hasSize(1).allMatch(DataSplit::rawConvertible);
            assertThat(scan.plan().splits()).containsExactlyElementsOf(expected);
        }
    }

    @Test
    public void testLegacyOverwriteAfterRestore() throws Exception {
        table = createLookupChangelogTable(FULL);
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 1, 10L));
        overwritePartition(GenericRow.of(1, 2, 30L), () -> {});
        Snapshot compact = table.snapshotManager().latestSnapshot();
        removeCompactionMetadata(compact);

        // A later bootstrap observed no pending files. Restoring to an earlier snapshot
        // must discard that observation.
        LookupDataTableScan restored =
                new LookupDataTableScan(table, table.newSnapshotReader(), CHANGELOG);
        restored.plan();
        restored.restore(compact.id());
        assertThat(restored.plan().splits()).isNotEmpty();
    }

    @Test
    public void testLookupOverwriteWithExplicitWriteOperation() throws Exception {
        table = createLookupChangelogTable(FULL);
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 1, 10L));
        overwritePartition(this::openLookup, Snapshot.Operation.WRITE, GenericRow.of(1, 2, 30L));
        assertLookupValue(1, 2, 30L);
        assertThat(lookupFunction.lookup(GenericRowData.of(1, 1))).isEmpty();
    }

    @Test
    public void testLookupSkipsOverwriteOfUnselectedPartition() throws Exception {
        table = createLookupChangelogTable(FULL);
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(2, 1, 20L));
        LookupDataTableScan scan =
                new LookupDataTableScan(table, table.newSnapshotReader(), CHANGELOG);
        scan.setScanPartitions(Collections.singletonList(BinaryRow.singleColumn(2)));
        scan.plan();

        overwritePartition(
                GenericRow.of(1, 2, 30L), () -> assertThat(scan.plan().splits()).isEmpty());
        assertThat(scan.plan().splits()).isEmpty();
        assertThat(scan.checkpoint()).isEqualTo(table.snapshotManager().latestSnapshotId() + 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLookupAfterOverwriteSnapshotExpires(boolean legacy) throws Exception {
        table = createLookupChangelogTable(FULL);
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 1, 10L));
        overwritePartition(GenericRow.of(1, 2, 30L), this::openLookup);
        if (legacy) {
            removeCompactionMetadata(table.snapshotManager().latestSnapshot());
        }
        expirePreviousSnapshots();
        assertLookupValue(1, 2, 30L);
        assertThat(lookupFunction.lookup(GenericRowData.of(1, 1))).isEmpty();
    }

    private void expirePreviousSnapshots() {
        table.newExpireSnapshots()
                .config(
                        ProcedureUtils.fillInSnapshotOptions(table.coreOptions(), 1, 1, null, null)
                                .build())
                .expire();
        assertThat(table.snapshotManager().earliestSnapshotId())
                .isEqualTo(table.snapshotManager().latestSnapshotId());
    }

    @ParameterizedTest
    @CsvSource({"false,,false", "true,,false", "true,OVERWRITE,false", "true,,true"})
    public void testLookupSkipsDeduplicatedChanges(
            boolean standaloneCompaction, Snapshot.Operation operation, boolean legacy)
            throws Exception {
        Options options = new Options();
        options.set(CoreOptions.CHANGELOG_PRODUCER_ROW_DEDUPLICATE, true);
        options.set(CoreOptions.CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS, "v");
        table = createLookupChangelogTable(FULL).copy(options.toMap());
        writeBatch(table.newBatchWriteBuilder(), GenericRow.of(1, 1, 10L));
        if (legacy) {
            // Another partition still has pending level-0 data at bootstrap.
            FileStoreTable other =
                    table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));
            writeBatch(other.newBatchWriteBuilder(), GenericRow.of(2, 1, 20L));
        }
        openLookup();
        LookupTable cache = lookupFunction.lookupTable();

        GenericRow row = GenericRow.of(1, 1, 11L);
        if (standaloneCompaction) {
            FileStoreTable writeOnly =
                    table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));
            writeBatch(writeOnly.newBatchWriteBuilder(), row);
            // The reader has consumed the APPEND before its snapshot can expire.
            assertLookupValue(1, 1, 10L);
            assertThat(cache.nextSnapshotId())
                    .isEqualTo(table.snapshotManager().latestSnapshotId() + 1);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (IOManager io = IOManager.create(tempDir.toString());
                    BatchTableWrite write = builder.newWrite().withIOManager(io);
                    BatchTableCommit commit = builder.newCommit()) {
                write.compact(write.getPartition(row), write.getBucket(row), true);
                if (operation != null) {
                    commit.withOperation(operation);
                }
                commit.commit(write.prepareCommit());
            }
        } else {
            writeBatch(table.newBatchWriteBuilder(), row);
        }

        Snapshot compact = table.snapshotManager().latestSnapshot();
        assertThat(compact.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(compact.changelogManifestList()).isNull();
        if (legacy) {
            removeCompactionMetadata(compact);
            expirePreviousSnapshots();
        }
        // Replaying the file changes or reopening the cache would expose the ignored update.
        assertLookupValue(1, 1, 10L);
        assertThat(lookupFunction.lookupTable()).isSameAs(cache);
        if (!legacy) {
            assertThat(compact.properties()).containsEntry(LOOKUP_COMPACT_FROM_OVERWRITE, "false");
        }
    }

    private void removeCompactionMetadata(Snapshot snapshot) throws IOException {
        // Reproduce a compact snapshot written before compaction provenance was recorded.
        ObjectNode json = JsonSerdeUtil.fromJson(snapshot.toJson(), ObjectNode.class);
        json.remove("operation");
        json.remove("properties");
        fileIO.overwriteFileUtf8(
                table.snapshotManager().snapshotPath(snapshot.id()), json.toString());
        table.snapshotManager().invalidateCache();
    }

    private FileStoreTable createLookupChangelogTable(LookupCacheMode cacheMode) throws Exception {
        Options options = new Options();
        options.set(LOOKUP_CACHE_MODE, cacheMode);
        options.set(CoreOptions.CHANGELOG_PRODUCER, CoreOptions.ChangelogProducer.LOOKUP);
        options.set(CoreOptions.LOOKUP_CONTINUOUS_DISCOVERY_INTERVAL, Duration.ZERO);
        return createFileStoreTable(true, false, false, null).copy(options.toMap());
    }

    private void openLookup() throws Exception {
        lookupFunction =
                new FileStoreLookupFunction(
                        table, new int[] {0, 1, 2}, new int[] {0, 1}, null, null);
        lookupFunction.open(tempDir.toString());
    }

    private void assertLookupValue(int pt, int key, long expected) {
        assertThat(lookupFunction.lookup(GenericRowData.of(pt, key)))
                .extracting(row -> row.getLong(2))
                .as("lookup for (pt=%s, k=%s)", pt, key)
                .containsExactly(expected);
    }

    private void overwritePartition(GenericRow replacement, ThrowingCallable beforeCompact)
            throws Exception {
        overwritePartition(beforeCompact, null, replacement);
    }

    private void overwritePartition(
            ThrowingCallable beforeCompact,
            Snapshot.Operation operation,
            GenericRow... replacements)
            throws Exception {
        List<Snapshot> overwrites = new ArrayList<>();
        TraceableFileIO writerIO =
                new TraceableFileIO() {
                    @Override
                    public void overwriteHintFile(org.apache.paimon.fs.Path path, String content)
                            throws IOException {
                        super.overwriteHintFile(path, content);
                        if (path.getName().equals(HintFileUtils.LATEST)) {
                            Snapshot snapshot = table.snapshotManager().latestSnapshot();
                            if (snapshot.commitKind() == Snapshot.CommitKind.OVERWRITE) {
                                overwrites.add(snapshot);
                                assertThatCode(beforeCompact).doesNotThrowAnyException();
                            }
                        }
                    }
                };
        FileStoreTable writer = FileStoreTableFactory.create(writerIO, tablePath, table.schema());
        String partition = String.valueOf(replacements[0].getInt(0));
        writeBatch(
                writer.newBatchWriteBuilder()
                        .withOverwrite(Collections.singletonMap("pt", partition)),
                operation,
                replacements);

        Snapshot compact = table.snapshotManager().latestSnapshot();
        assertThat(compact.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(compact.changelogManifestList()).isNull();
        assertThat(overwrites)
                .extracting(Snapshot::commitUser)
                .containsExactly(compact.commitUser());
    }

    private void writeBatch(BatchWriteBuilder builder, GenericRow... rows) throws Exception {
        writeBatch(builder, null, rows);
    }

    private void writeBatch(
            BatchWriteBuilder builder, Snapshot.Operation operation, GenericRow... rows)
            throws Exception {
        try (IOManager io = IOManager.create(tempDir.toString());
                BatchTableWrite write = builder.newWrite().withIOManager(io);
                BatchTableCommit commit = builder.newCommit()) {
            if (operation != null) {
                commit.withOperation(operation);
            }
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    @Test
    public void testWideDecimalLookupKey() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.DECIMAL(39, 2))
                        .primaryKey("amount")
                        .option("bucket", "2")
                        .option("lookup.cache", "full")
                        .build();
        TableSchema stored = new FileSystemSchemaManager(fileIO, tablePath).createTable(schema);
        table = FileStoreTableFactory.create(fileIO, tablePath, stored);
        try (StreamTableWrite writer = table.newStreamWriteBuilder().newWrite()) {
            writer.write(GenericRow.of(1, Decimal.fromBigDecimal(BigDecimal.ONE, 39, 2)));
            commit(writer.prepareCommit(true, 1));
        }
        lookupFunction =
                new FileStoreLookupFunction(table, new int[] {1, 0}, new int[] {0}, null, null);
        lookupFunction.open(tempDir.toString());
        BucketIdExtractor extractor =
                new BucketIdExtractor(2, stored, stored.primaryKeys(), stored.bucketKeys());
        RowData exact = GenericRowData.of(StringData.fromString("1.00"));
        assertThat(lookupFunction.lookup(exact)).hasSize(1);
        int bucket = extractor.extractBucketId(exact);
        for (String value : Arrays.asList("1", "1.0", "0.999", "1.004")) {
            RowData key = GenericRowData.of(StringData.fromString(value));
            assertThat(extractor.extractBucketId(key)).isEqualTo(bucket);
            assertThat(lookupFunction.lookup(key)).hasSize(1);
        }
        assertThat(lookupFunction.lookup(GenericRowData.of(StringData.fromString("1.005"))))
                .isEmpty();
    }

    @Test
    public void testLookupProjectionWithAppendedPrimaryKey() throws Exception {
        table = createStringFileStoreTable();
        lookupFunction =
                new FileStoreLookupFunction(table, new int[] {2, 1}, new int[] {1}, null, null);
        lookupFunction.open(tempDir.toString());

        StreamTableWrite writer = table.newStreamWriteBuilder().newWrite();
        writer.write(
                GenericRow.of(
                        -1, BinaryString.fromString("key-1"), BinaryString.fromString("value-1")));
        commit(writer.prepareCommit(true, 1));
        writer.close();

        Appender appender = addLookupFunctionAppender(Level.INFO);
        try {
            List<RowData> rows =
                    new ArrayList<>(
                            lookupFunction.lookup(
                                    GenericRowData.of(StringData.fromString("key-1"))));
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getArity()).isEqualTo(2);
            assertThat(rows.get(0).getString(0).toString()).isEqualTo("value-1");
            assertThat(rows.get(0).getString(1).toString()).isEqualTo("key-1");
            assertThat(((CollectingAppender) appender).messages)
                    .noneMatch(message -> message.contains("matched rows in lookup table"));
        } finally {
            removeLookupFunctionAppender(appender);
        }

        appender = addLookupFunctionAppender(Level.DEBUG);
        try {
            lookupFunction.lookup(GenericRowData.of(StringData.fromString("key-1")));
            assertThat(((CollectingAppender) appender).messages)
                    .anyMatch(
                            message ->
                                    message.contains("matched rows in lookup table")
                                            && message.contains("[value-1, key-1, -1]"));
        } finally {
            removeLookupFunctionAppender(appender);
        }
    }

    private void commit(List<CommitMessage> messages) throws Exception {
        TableCommitImpl commit = table.newCommit(commitUser);
        commit.commit(messages);
        commit.close();
    }

    private List<CommitMessage> writeCommit(int number) throws Exception {
        List<CommitMessage> messages = new ArrayList<>();
        StreamTableWrite writer = table.newStreamWriteBuilder().newWrite();
        for (int i = 0; i < number; i++) {
            writer.write(randomRow());
            messages.addAll(writer.prepareCommit(true, i));
        }
        return messages;
    }

    private InternalRow randomRow() {
        return GenericRow.of(RANDOM.nextInt(100), RANDOM.nextInt(100), RANDOM.nextLong());
    }

    private FileStoreTable createStringFileStoreTable() throws Exception {
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        Options conf = new Options();
        conf.set(CoreOptions.BUCKET, 2);
        conf.set(CoreOptions.LOOKUP_CONTINUOUS_DISCOVERY_INTERVAL, Duration.ofSeconds(1));

        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING(), DataTypes.STRING()},
                        new String[] {"pt", "k", "v"});
        Schema schema =
                new Schema(
                        rowType.getFields(),
                        Collections.emptyList(),
                        Arrays.asList("pt", "k"),
                        conf.toMap(),
                        "");
        TableSchema tableSchema = schemaManager.createTable(schema);
        return FileStoreTableFactory.create(fileIO, tablePath, tableSchema);
    }

    private Appender addLookupFunctionAppender(Level level) {
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = context.getConfiguration();
        CollectingAppender appender = new CollectingAppender("lookup-function-test-appender");
        appender.start();

        LoggerConfig loggerConfig =
                new LoggerConfig(FileStoreLookupFunction.class.getName(), level, false);
        loggerConfig.addAppender(appender, Level.DEBUG, null);
        configuration.addLogger(FileStoreLookupFunction.class.getName(), loggerConfig);
        context.updateLoggers();
        return appender;
    }

    private void removeLookupFunctionAppender(Appender appender) {
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = context.getConfiguration();
        configuration.removeLogger(FileStoreLookupFunction.class.getName());
        appender.stop();
        context.updateLoggers();
    }

    private static class CollectingAppender extends AbstractAppender {

        private final List<String> messages = new CopyOnWriteArrayList<>();

        private CollectingAppender(String name) {
            super(name, null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
        }
    }
}
