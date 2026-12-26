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

package org.apache.paimon.flink;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.globalindex.SortedIndexTopoBuilder;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.bitmap.MultiValueIndexFileMeta;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter;
import org.apache.paimon.globalindex.sorted.SortedIndexOptions;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Range;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** Test case for sorted global indexes. */
public class SortedGlobalIndexITCase extends CatalogITCaseBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBTreeNullBitmapShuffleSqlOnOff(boolean enabled) throws Exception {
        checkNullBitmapShuffleSqlOnOff("btree", enabled);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBitmapNullBitmapShuffleSqlOnOff(boolean enabled) throws Exception {
        checkNullBitmapShuffleSqlOnOff("bitmap", enabled);
    }

    private void checkNullBitmapShuffleSqlOnOff(String indexType, boolean enabled)
            throws Exception {
        sql(
                "CREATE TABLE T_NULL_SHUFFLE (id INT, idx INT) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', 'global-index.enabled' = 'true', "
                        + "'scalar-index.search-mode' = 'fast', "
                        + "'sorted-index.null-bitmap-shuffle.enabled' = '"
                        + !enabled
                        + "')");
        FileStoreTable table = paimonTable("T_NULL_SHUFFLE");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 1024; i++) {
                write.write(GenericRow.of(i, i % 10 == 0 ? i : null));
            }
            commit.commit(write.prepareCommit());
        }
        // Procedure options must override the opposite value in the table configuration.
        sql(
                "CALL sys.create_global_index(`table` => 'default.T_NULL_SHUFFLE', "
                        + "index_column => 'idx', index_type => '"
                        + indexType
                        + "', options => 'sorted-index.null-bitmap-shuffle.enabled="
                        + enabled
                        + ";sorted-index.build.max-parallelism=2;sorted-index.records-per-file=20000')");
        List<IndexManifestEntry> entries = indexEntries(table, indexType);
        assertThat(entries).hasSize(1);
        assertThat(entries.get(0).indexFile().rowCount()).isEqualTo(1024);
        assertThat(entries.get(0).indexFile().globalIndexMeta().getIndexedFieldIds())
                .containsExactly(1);
        assertThat(sql("SELECT id FROM T_NULL_SHUFFLE WHERE idx = 400"))
                .containsExactly(Row.of(400));
        assertThat(sql("SELECT id FROM T_NULL_SHUFFLE WHERE idx >= 1000"))
                .containsExactlyInAnyOrder(Row.of(1000), Row.of(1010), Row.of(1020));
        assertThat(sql("SELECT id FROM T_NULL_SHUFFLE WHERE idx IS NULL"))
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, 1024)
                                .filter(i -> i % 10 != 0)
                                .mapToObj(Row::of)
                                .collect(Collectors.toList()));
        assertThat(sql("SELECT id FROM T_NULL_SHUFFLE WHERE idx IS NOT NULL"))
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, 1024)
                                .filter(i -> i % 10 == 0)
                                .mapToObj(Row::of)
                                .collect(Collectors.toList()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "bitmap"})
    public void testSortedIndexRespectsDeletionVectorsAcrossRowIdGaps(String indexType)
            throws Exception {
        sql(
                "CREATE TABLE T_DV_INDEX (id INT, idx INT, p INT) PARTITIONED BY (p) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true', "
                        + "'global-index.enabled' = 'true', 'scalar-index.search-mode' = 'fast')");
        sql("INSERT INTO T_DV_INDEX VALUES (1, 1, 0), (2, CAST(NULL AS INT), 0)");
        sql("INSERT INTO T_DV_INDEX VALUES (3, 3, 1)");
        sql("INSERT INTO T_DV_INDEX VALUES (4, 4, 0), (5, CAST(NULL AS INT), 0)");
        sql("DELETE FROM T_DV_INDEX WHERE p = 0 AND id IN (1, 5)");

        sql(
                "CALL sys.create_global_index(`table` => 'default.T_DV_INDEX', index_column => 'idx', "
                        + "index_type => '"
                        + indexType
                        + "', partitions => 'p=0')");
        FileStoreTable table = paimonTable("T_DV_INDEX");
        assertThat(indexEntries(table, indexType))
                .extracting(entry -> entry.indexFile().rowCount())
                .containsExactlyInAnyOrder(1L, 1L);
        assertThat(sql("SELECT id FROM T_DV_INDEX WHERE p = 0 AND idx IS NULL"))
                .containsExactly(Row.of(2));
        assertThat(sql("SELECT id FROM T_DV_INDEX WHERE p = 0 AND idx >= 1"))
                .containsExactly(Row.of(4));
    }

    @Test
    public void testCompressedScalarNullBitmapShuffleAndQueries() throws Exception {
        checkCompressedScalarNullBitmap(20000, "btree", false);
    }

    @Test
    public void testCompressedScalarNullBitmapParallelShuffleAndRotation() throws Exception {
        checkCompressedScalarNullBitmap(4000, "btree", false);
    }

    @Test
    public void testCompressedBitmapNullShuffleAndQueries() throws Exception {
        checkCompressedScalarNullBitmap(4000, "bitmap", false);
    }

    @Test
    public void testCompressedBTreeAllNullBatchesShareOneFile() throws Exception {
        checkCompressedScalarNullBitmap(20000, "btree", true);
    }

    @Test
    public void testCompressedBitmapAllNullBatchesShareOneFile() throws Exception {
        checkCompressedScalarNullBitmap(20000, "bitmap", true);
    }

    @Test
    public void testCompressedBTreeHotKeyShuffleAndQueries() throws Exception {
        checkCompressedScalarNullBitmap(4000, "btree", false, true);
    }

    @Test
    public void testCompressedBitmapHotKeyShuffleAndQueries() throws Exception {
        checkCompressedScalarNullBitmap(4000, "bitmap", false, true);
    }

    @Test
    public void testCompressedBTreeSingleWriterRotation() throws Exception {
        checkCompressedScalarNullBitmap(4000, "btree", false, false, 1);
    }

    @Test
    public void testCompressedBitmapSingleWriterRotation() throws Exception {
        checkCompressedScalarNullBitmap(4000, "bitmap", false, false, 1);
    }

    private void checkCompressedScalarNullBitmap(
            int recordsPerFile, String indexType, boolean allNull) throws Exception {
        checkCompressedScalarNullBitmap(recordsPerFile, indexType, allNull, false);
    }

    private void checkCompressedScalarNullBitmap(
            int recordsPerFile, String indexType, boolean allNull, boolean hotKey)
            throws Exception {
        checkCompressedScalarNullBitmap(recordsPerFile, indexType, allNull, hotKey, 2);
    }

    private void checkCompressedScalarNullBitmap(
            int recordsPerFile,
            String indexType,
            boolean allNull,
            boolean hotKey,
            int maxParallelism)
            throws Exception {
        sql(
                "CREATE TABLE T_NULL_BITMAP (id INT, idx INT) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', "
                        + "'sorted-index.records-per-file' = '"
                        + recordsPerFile
                        + "', "
                        + "'scalar-index.search-mode' = 'fast')");
        FileStoreTable table = paimonTable("T_NULL_BITMAP");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 9000; i++) {
                Integer value = null;
                if (!allNull && (hotKey ? i % 2 == 0 : i % 1000 == 0)) {
                    value = hotKey ? 7 : i;
                }
                write.write(GenericRow.of(i, value));
            }
            commit.commit(write.prepareCommit());
        }
        Options options = new Options(table.options());
        options.set(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM, maxParallelism);
        options.set(SortedIndexOptions.SORTED_INDEX_NULL_BITMAP_SHUFFLE_ENABLED, true);
        SortedIndexTopoBuilder.buildIndexAndExecute(
                streamExecutionEnvironmentBuilder().batchMode().parallelism(2).build(),
                table,
                Collections.singletonList(Collections.singletonList("idx")),
                indexType,
                null,
                options);
        List<IndexManifestEntry> entries = indexEntries(table, indexType);
        if (recordsPerFile == 20000) {
            assertThat(entries).hasSize(1);
        } else {
            // Use the actual rotation threshold, including the writer's floating allowance.
            long threshold =
                    new SortedGlobalIndexWriter(table, indexType, options).recordsPerRange();
            int minimumFiles = (int) ((9000L + threshold - 1) / threshold);
            assertThat(entries.size()).isBetween(minimumFiles, minimumFiles + maxParallelism - 1);
        }
        assertThat(entries.stream().mapToLong(entry -> entry.indexFile().rowCount()).sum())
                .isEqualTo(9000L);
        assertThat(sql("SELECT COUNT(*) FROM T_NULL_BITMAP WHERE idx IS NULL"))
                .containsExactly(Row.of(allNull ? 9000L : hotKey ? 4500L : 8991L));
        assertThat(sql("SELECT COUNT(*) FROM T_NULL_BITMAP WHERE idx IS NOT NULL"))
                .containsExactly(Row.of(allNull ? 0L : hotKey ? 4500L : 9L));
        if (hotKey) {
            assertThat(sql("SELECT COUNT(*) FROM T_NULL_BITMAP WHERE idx = 7"))
                    .containsExactly(Row.of(4500L));
            assertThat(sql("SELECT COUNT(*) FROM T_NULL_BITMAP WHERE idx >= 7"))
                    .containsExactly(Row.of(4500L));
            assertThat(sql("SELECT id FROM T_NULL_BITMAP WHERE idx = 4000")).isEmpty();
        } else if (allNull) {
            assertThat(sql("SELECT id FROM T_NULL_BITMAP WHERE idx = 4000")).isEmpty();
            assertThat(sql("SELECT id FROM T_NULL_BITMAP WHERE idx >= 7000")).isEmpty();
        } else {
            assertThat(sql("SELECT id FROM T_NULL_BITMAP WHERE idx = 4000"))
                    .containsExactly(Row.of(4000));
            assertThat(sql("SELECT id FROM T_NULL_BITMAP WHERE idx >= 7000"))
                    .containsExactlyInAnyOrder(Row.of(7000), Row.of(8000));
        }
    }

    @Test
    public void testBTreeIndex() throws Catalog.TableNotExistException {
        sql(
                "CREATE TABLE T (id INT, name STRING) WITH ("
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true'"
                        + ")");
        String values =
                IntStream.range(0, 1_000)
                        .mapToObj(i -> String.format("(%s, %s)", i, "'name_" + i + "'"))
                        .collect(Collectors.joining(","));
        sql("INSERT INTO T VALUES " + values);
        sql(
                "CALL sys.create_global_index(`table` => 'default.T', index_column => 'id', index_type => 'btree')");

        // assert has btree index
        FileStoreTable table = paimonTable("T");
        List<IndexFileMeta> btreeEntries =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(f -> "btree".equals(f.indexType()))
                        .collect(Collectors.toList());

        long totalRowCount = btreeEntries.stream().mapToLong(IndexFileMeta::rowCount).sum();
        assertThat(btreeEntries).hasSize(1);
        assertThat(totalRowCount).isEqualTo(1000L);

        // assert select with filter
        assertThat(sql("SELECT * FROM T WHERE id = 100")).containsOnly(Row.of(100, "name_100"));
    }

    @Test
    public void testGroupedBTreeIndexes() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_GROUPED (a INT, b INT, c INT, d INT, e INT) WITH ("
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', "
                        + "'sorted-index.records-per-file' = '3', 'sorted-index.build.max-parallelism' = '2')");
        sql(
                "INSERT INTO T_GROUPED VALUES "
                        + IntStream.range(0, 12)
                                .mapToObj(
                                        i ->
                                                String.format(
                                                        "(%d, %d, %d, %d, %s)",
                                                        i,
                                                        i % 4,
                                                        i % 3,
                                                        i % 5,
                                                        i == 7 ? "CAST(NULL AS INT)" : i))
                                .collect(Collectors.joining(",")));
        // Preserve composite key order and distinguish definitions sharing their first column.
        List<List<String>> definitions =
                Arrays.asList(
                        Collections.singletonList("a"),
                        Arrays.asList("d", "b", "c"),
                        Collections.singletonList("e"),
                        Collections.singletonList("d"));
        FileStoreTable table = paimonTable("T_GROUPED");
        Options userOptions = new Options(table.options());
        long snapshot = table.snapshotManager().latestSnapshot().id();
        SortedIndexTopoBuilder.buildIndexAndExecute(
                streamExecutionEnvironmentBuilder().batchMode().parallelism(2).build(),
                table,
                definitions,
                "btree",
                null,
                userOptions);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(snapshot + 1);
        Map<List<Integer>, Long> rowCountsByFields =
                indexEntries(table, "btree").stream()
                        .collect(
                                Collectors.groupingBy(
                                        index ->
                                                index.indexFile()
                                                        .globalIndexMeta()
                                                        .getIndexedFieldIds(),
                                        Collectors.summingLong(
                                                index -> index.indexFile().rowCount())));
        assertThat(rowCountsByFields)
                .containsOnly(
                        entry(Collections.singletonList(0), 12L),
                        entry(Arrays.asList(3, 1, 2), 12L),
                        entry(Collections.singletonList(4), 12L),
                        entry(Collections.singletonList(3), 12L));
        assertThat(sql("SELECT a FROM T_GROUPED WHERE a = 7")).containsExactly(Row.of(7));
        assertThat(sql("SELECT a FROM T_GROUPED WHERE d = 2 AND b = 3 AND c = 1"))
                .containsExactly(Row.of(7));
        assertThat(sql("SELECT a FROM T_GROUPED WHERE e IS NULL")).containsExactly(Row.of(7));

        Set<String> indexedFiles = fileNames(indexEntries(table, "btree"));
        SortedIndexTopoBuilder.buildIndexAndExecute(
                streamExecutionEnvironmentBuilder().batchMode().parallelism(2).build(),
                table,
                definitions,
                "btree",
                null,
                userOptions);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(snapshot + 1);
        assertThat(fileNames(indexEntries(table, "btree"))).isEqualTo(indexedFiles);
    }

    @Test
    public void testCompositeBTreeIndex() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_COMPOSITE (id INT, category STRING, item_number INT) WITH ("
                        + "'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', "
                        + "'global-index.column-update-action' = 'IGNORE', "
                        + "'sorted-index.records-per-file' = '13', 'sorted-index.build.max-parallelism' = '4', "
                        + "'btree-index.bloom-filter.enabled' = 'true')");
        insertCompositeRows(0, 40);
        sql(
                "INSERT INTO T_COMPOSITE VALUES "
                        + "(100, CAST(NULL AS STRING), 7), (101, 'category-a', CAST(NULL AS INT))");
        buildBTreeIndexForTable("T_COMPOSITE", "category");
        // Reverse the schema order to verify the index preserves the requested key order.
        buildBTreeIndexForTable("T_COMPOSITE", "item_number, category");
        List<IndexManifestEntry> compositeEntries =
                paimonTable("T_COMPOSITE").store().newIndexFileHandler().scanEntries().stream()
                        .filter(
                                entry ->
                                        entry.indexFile()
                                                        .globalIndexMeta()
                                                        .getIndexedFieldIds()
                                                        .size()
                                                == 2)
                        .collect(Collectors.toList());
        assertThat(compositeEntries)
                .hasSizeGreaterThan(1)
                .allSatisfy(
                        entry -> {
                            assertThat(entry.indexFile().globalIndexMeta().getIndexedFieldIds())
                                    .containsExactly(2, 1);
                            assertThat(entry.indexFile().globalIndexMeta().rowRange())
                                    .isEqualTo(new Range(0, 41));
                        });
        assertThat(compositeEntries.stream().mapToLong(entry -> entry.indexFile().rowCount()).sum())
                .isEqualTo(42);
        // Keep the trailing scalar definition, but make its postings unavailable.
        try (Closeable ignored =
                SortedGlobalIndexTestUtils.deleteIndexFiles(paimonTable("T_COMPOSITE"), 1)) {
            for (boolean inReader : Arrays.asList(false, true)) {
                sql(
                        "ALTER TABLE T_COMPOSITE SET ('global-index.query-in-reader.enabled' = '"
                                + inReader
                                + "', 'scalar-index.search-mode' = 'fast')");
                assertCompositeBTreeQuery(
                        "item_number = 7 AND category = 'category-a'", Row.of(7), Row.of(27));
                assertCompositeBTreeQuery(
                        "category = 'category-a' AND item_number = 7", Row.of(7), Row.of(27));
                assertCompositeBTreeQuery("category = 'absent' AND item_number = 7");
                assertCompositeBTreeQuery(
                        "item_number = 7",
                        Row.of(7),
                        Row.of(17),
                        Row.of(27),
                        Row.of(37),
                        Row.of(100));
                assertCompositeBTreeQuery(
                        "item_number = 7 AND category > 'category-a'", Row.of(17), Row.of(37));
                assertCompositeBTreeQuery(
                        "item_number = 7 AND category BETWEEN 'category-a' AND 'category-b'",
                        Row.of(7),
                        Row.of(17),
                        Row.of(27),
                        Row.of(37));
                assertCompositeBTreeQuery(
                        "item_number IN (7, 8) AND category IN ('category-a', 'category-b')",
                        Row.of(7),
                        Row.of(8),
                        Row.of(17),
                        Row.of(18),
                        Row.of(27),
                        Row.of(28),
                        Row.of(37),
                        Row.of(38));
                assertCompositeBTreeQuery(
                        "item_number IN (7, 8) AND category > 'category-a'",
                        Row.of(17),
                        Row.of(18),
                        Row.of(37),
                        Row.of(38));
                assertCompositeBTreeQuery(
                        "item_number IS NULL AND category = 'category-a'", Row.of(101));
                assertCompositeBTreeQuery("item_number = 7 AND category IS NULL", Row.of(100));
                assertCompositeBTreeQuery(
                        "item_number IS NOT NULL AND category IS NULL", Row.of(100));
            }
        }
        buildBTreeIndexForTable("T_COMPOSITE", "item_number");
        insertCompositeRows(40, 60);
        buildBTreeIndexForTable("T_COMPOSITE", "item_number,category");
        assertThat(
                        sql(
                                "SELECT id FROM T_COMPOSITE WHERE category = 'category-a' AND item_number = 7"))
                .containsExactlyInAnyOrder(Row.of(7), Row.of(27), Row.of(47));
        updateCompositeColumn(7, "item_number", 107);
        buildBTreeIndexForTable("T_COMPOSITE", "item_number,category");
        assertThat(
                        sql(
                                "SELECT id FROM T_COMPOSITE WHERE category = 'category-a' AND item_number = 107"))
                .containsExactly(Row.of(7));
        updateCompositeColumn(27, "category", BinaryString.fromString("category-c"));
        buildBTreeIndexForTable("T_COMPOSITE", "item_number,category");
        assertThat(
                        sql(
                                "SELECT id FROM T_COMPOSITE WHERE category = 'category-a' AND item_number = 7"))
                .containsExactly(Row.of(47));
        assertThat(
                        sql(
                                "SELECT id FROM T_COMPOSITE WHERE category = 'category-c' AND item_number = 7"))
                .containsExactly(Row.of(27));
        long snapshot = paimonTable("T_COMPOSITE").snapshotManager().latestSnapshot().id();
        buildBTreeIndexForTable("T_COMPOSITE", "item_number,category");
        assertThat(paimonTable("T_COMPOSITE").snapshotManager().latestSnapshot().id())
                .isEqualTo(snapshot);
        sql(
                "CALL sys.drop_global_index(`table` => 'default.T_COMPOSITE', index_column => 'item_number,category', index_type => 'btree')");
        List<IndexManifestEntry> remaining =
                paimonTable("T_COMPOSITE").store().newIndexFileHandler().scanEntries();
        assertThat(remaining)
                .isNotEmpty()
                .allSatisfy(
                        entry ->
                                assertThat(entry.indexFile().globalIndexMeta().getIndexedFieldIds())
                                        .hasSize(1));
        assertThat(
                        remaining.stream()
                                .map(entry -> entry.indexFile().globalIndexMeta().indexFieldId())
                                .distinct()
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder(1, 2);
    }

    private void assertCompositeBTreeQuery(String predicate, Row... expected) throws Exception {
        String query = "SELECT id FROM T_COMPOSITE WHERE " + predicate;
        assertThat(sql(query)).containsExactlyInAnyOrder(expected);
        if (expected.length == 0) {
            return;
        }
        FileStoreTable table = paimonTable("T_COMPOSITE");
        List<String> compositeFiles =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(file -> file.globalIndexMeta().getIndexedFieldIds().size() == 2)
                        .map(IndexFileMeta::fileName)
                        .collect(Collectors.toList());
        try (Closeable ignored = SortedGlobalIndexTestUtils.deleteIndexFiles(table, 2)) {
            assertThatThrownBy(() -> sql(query))
                    .satisfies(
                            failure -> {
                                FileNotFoundException missing =
                                        ExceptionUtils.findThrowable(
                                                        failure, FileNotFoundException.class)
                                                .orElseThrow(() -> new AssertionError(failure));
                                assertThat(
                                                compositeFiles.stream()
                                                        .anyMatch(missing.getMessage()::contains))
                                        .isTrue();
                            });
        }
    }

    private void insertCompositeRows(int from, int to) {
        String values =
                IntStream.range(from, to)
                        .mapToObj(
                                i ->
                                        String.format(
                                                "(%d, '%s', %d)",
                                                i,
                                                (i / 10) % 2 == 0 ? "category-a" : "category-b",
                                                i % 10))
                        .collect(Collectors.joining(","));
        sql("INSERT INTO T_COMPOSITE VALUES " + values);
    }

    private void updateCompositeColumn(int id, String column, Object value) throws Exception {
        FileStoreTable table = paimonTable("T_COMPOSITE");
        RowType readType =
                RowType.of(
                        table.rowType().getField("id"),
                        table.rowType().getField(column),
                        SpecialFields.ROW_ID);
        ReadBuilder readBuilder = table.newReadBuilder().withReadType(readType);
        List<InternalRow> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> rows.add((InternalRow) InternalRowUtils.copy(row, readType)));
        }
        List<Long> rowIds =
                rows.stream()
                        .filter(row -> row.getInt(0) == id)
                        .map(row -> row.getLong(2))
                        .collect(Collectors.toList());
        assertThat(rowIds).hasSize(1);
        long rowId = rowIds.get(0);
        List<Range> ranges =
                table.store().newScan().plan().files().stream()
                        .map(entry -> entry.file().nonNullRowIdRange())
                        .filter(range -> range.from <= rowId && rowId <= range.to)
                        .distinct()
                        .collect(Collectors.toList());
        assertThat(ranges).hasSize(1);
        Range range = ranges.get(0);
        List<InternalRow> updatedRows =
                rows.stream()
                        .filter(row -> range.from <= row.getLong(2) && row.getLong(2) <= range.to)
                        .sorted(Comparator.comparingLong(row -> row.getLong(2)))
                        .collect(Collectors.toList());
        assertThat(updatedRows).hasSize((int) range.count());
        InternalRow.FieldGetter getter = InternalRow.createFieldGetter(readType.getTypeAt(1), 1);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(
                                        table.rowType()
                                                .project(Collections.singletonList(column)));
                BatchTableCommit commit = builder.newCommit()) {
            // Data Evolution partial-column writes preserve the original data file's row range.
            for (InternalRow row : updatedRows) {
                write.write(
                        GenericRow.of(row.getInt(0) == id ? value : getter.getFieldOrNull(row)));
            }
            List<CommitMessage> messages = write.prepareCommit();
            List<DataFileMeta> files =
                    messages.stream()
                            .flatMap(
                                    message ->
                                            ((CommitMessageImpl) message)
                                                    .newFilesIncrement().newFiles().stream())
                            .collect(Collectors.toList());
            assertThat(files).hasSize(1);
            assertThat(files.get(0).rowCount()).isEqualTo(range.count());
            for (CommitMessage message : messages) {
                List<DataFileMeta> newFiles =
                        ((CommitMessageImpl) message).newFilesIncrement().newFiles();
                if (!newFiles.isEmpty()) {
                    newFiles.set(0, newFiles.get(0).assignFirstRowId(range.from));
                }
            }
            commit.commit(messages);
        }
    }

    @Test
    public void testBitmapIndex() throws Catalog.TableNotExistException {
        sql(
                "CREATE TABLE T_BITMAP (id INT, name STRING) WITH ("
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true'"
                        + ")");
        String values =
                IntStream.range(0, 1_000)
                        .mapToObj(i -> String.format("(%s, %s)", i, "'name_" + i + "'"))
                        .collect(Collectors.joining(","));
        sql("INSERT INTO T_BITMAP VALUES " + values);
        sql(
                "CALL sys.create_global_index(`table` => 'default.T_BITMAP', "
                        + "index_column => 'id', index_type => 'bitmap', "
                        + "options => 'sorted-index.records-per-range=200')");

        FileStoreTable table = paimonTable("T_BITMAP");
        List<IndexFileMeta> bitmapEntries =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(f -> "bitmap".equals(f.indexType()))
                        .collect(Collectors.toList());

        long totalRowCount = bitmapEntries.stream().mapToLong(IndexFileMeta::rowCount).sum();
        assertThat(bitmapEntries).hasSizeGreaterThan(1);
        assertThat(totalRowCount).isEqualTo(1000L);

        assertThat(sql("SELECT * FROM T_BITMAP WHERE id = 100"))
                .containsOnly(Row.of(100, "name_100"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMultiValueIndexRefreshSkipsFullyDeletedShard(boolean bitmap64)
            throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_DV_SHARD (id INT, tags ARRAY<STRING>) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true', "
                        + "'sorted-index.records-per-file' = '2', 'write-only' = 'true', "
                        + "'deletion-vectors.bitmap64' = '"
                        + bitmap64
                        + "')");
        sql("INSERT INTO T_DV_SHARD VALUES (0, ARRAY['tag'])");
        FileStoreTable table = paimonTable("T_DV_SHARD");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        GenericArray tags = new GenericArray(new Object[] {BinaryString.fromString("tag")});
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int id = 1; id <= 4; id++) {
                write.write(GenericRow.of(id, tags));
            }
            commit.commit(write.prepareCommit());
        }
        sql("DELETE FROM T_DV_SHARD WHERE id BETWEEN 2 AND 3");
        assertThat(table.newSnapshotReader().read().dataSplits())
                .flatExtracting(split -> split.dataFiles())
                .extracting(DataFileMeta::nonNullRowIdRange)
                .containsExactlyInAnyOrder(new Range(0, 0), new Range(1, 4));

        sql(
                "CALL sys.create_global_index(`table` => 'default.T_DV_SHARD', "
                        + "index_column => 'tags', index_type => 'multivalue')");
        assertThat(indexEntries(table, "multivalue"))
                .extracting(entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactlyInAnyOrder(new Range(0, 1), new Range(4, 4));

        StreamExecutionEnvironment env =
                spy(streamExecutionEnvironmentBuilder().batchMode().parallelism(2).build());
        SortedIndexTopoBuilder.buildIndexAndExecute(
                env,
                table,
                Collections.singletonList(Collections.singletonList("tags")),
                "multivalue",
                null,
                new Options(table.options()));
        verify(env, never()).execute(anyString());
    }

    @Test
    public void testClipTagRowMultiValueIndexBuild() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        String tagsType =
                "ARRAY<ROW<tag_id BIGINT, tag_key STRING, tag_value STRING, ignored ARRAY<INT>>>";
        sql(
                "CREATE TABLE T_CLIP_TAGS (clip_id STRING, data_revision BIGINT, tags "
                        + tagsType
                        + ") WITH ('bucket'='-1', 'global-index.enabled'='true', "
                        + "'row-tracking.enabled'='true', 'data-evolution.enabled'='true', "
                        + "'fields.tags.index-options'='{\"fields\":\"tag_id,tag_key,tag_value\"}')");
        sql(
                "INSERT INTO T_CLIP_TAGS VALUES "
                        + "('clip-a', 1, ARRAY[ROW(CAST(10 AS BIGINT), 'scene', 'kitchen', ARRAY[1]), "
                        + "ROW(CAST(20 AS BIGINT), 'scene', 'office', ARRAY[2])]), "
                        + "('clip-b', 1, ARRAY[ROW(CAST(20 AS BIGINT), 'room', 'kitchen', ARRAY[3])]), "
                        + "('clip-b', 2, CAST(NULL AS "
                        + tagsType
                        + ")), ('clip-c', 1, ARRAY[CAST(NULL AS "
                        + "ROW<tag_id BIGINT, tag_key STRING, tag_value STRING, ignored ARRAY<INT>>)])");
        sql(
                "CALL sys.create_global_index(`table` => 'default.T_CLIP_TAGS', "
                        + "index_column => 'tags', index_type => 'multivalue', "
                        + "options => 'sorted-index.records-per-file=2')");

        FileStoreTable table = paimonTable("T_CLIP_TAGS");
        RowType children =
                (RowType) ((ArrayType) table.rowType().getField("tags").type()).getElementType();
        List<IndexFileMeta> files =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(file -> "multivalue".equals(file.indexType()))
                        .collect(Collectors.toList());
        assertThat(files).hasSize(2);
        assertThat(files.stream().mapToLong(IndexFileMeta::rowCount).sum()).isEqualTo(4);
        assertThat(files)
                .allSatisfy(
                        file ->
                                assertThat(
                                                MultiValueIndexFileMeta.deserialize(
                                                                file.globalIndexMeta().indexMeta())
                                                        .indexedChildFieldIds())
                                        .containsExactly(
                                                children.getField("tag_id").id(),
                                                children.getField("tag_key").id(),
                                                children.getField("tag_value").id()));
        // Building the index must preserve the existing row-filtering semantics.
        ReadBuilder read =
                table.newReadBuilder()
                        .withFilter(
                                new PredicateBuilder(table.rowType())
                                        .arrayContains("tags.tag_id", 10L));
        List<String> clips = new java.util.ArrayList<>();
        read.newRead()
                .executeFilter()
                .createReader(read.newScan().plan())
                .forEachRemaining(row -> clips.add(row.getString(0).toString()));
        assertThat(clips).containsExactly("clip-a");

        sql("ALTER TABLE T_CLIP_TAGS RESET ('fields.tags.index-options')");
        assertThat(sql("SELECT clip_id, data_revision FROM T_CLIP_TAGS WHERE tags IS NULL"))
                .containsExactly(Row.of("clip-b", 2L));
    }

    @Test
    public void testMultiValueIndex() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_MULTIVALUE (id INT, tags ARRAY<STRING>) WITH ("
                        + "'bucket' = '-1', "
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', "
                        + "'global-index.column-update-action' = 'IGNORE'"
                        + ")");
        sql(
                "INSERT INTO T_MULTIVALUE VALUES "
                        + "(1, ARRAY['red', 'blue']), "
                        + "(2, ARRAY['blue']), "
                        + "(3, ARRAY['green']), "
                        + "(4, ARRAY['red', 'red']), "
                        + "(5, CAST(NULL AS ARRAY<STRING>)), "
                        + "(6, ARRAY[CAST(NULL AS STRING)]), "
                        + "(7, ARRAY[CAST(NULL AS STRING)]), "
                        + "(8, ARRAY['red', CAST(NULL AS STRING)])");
        sql(
                "CALL sys.create_global_index(`table` => 'default.T_MULTIVALUE', "
                        + "index_column => 'tags', index_type => 'multivalue', "
                        + "options => 'sorted-index.records-per-range=2')");

        FileStoreTable table = paimonTable("T_MULTIVALUE");
        List<IndexFileMeta> entries =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(file -> "multivalue".equals(file.indexType()))
                        .collect(Collectors.toList());
        assertThat(entries).hasSizeGreaterThan(1);
        assertThat(entries).allSatisfy(entry -> assertThat(entry.globalIndexMeta()).isNotNull());
        assertThat(entries.stream().mapToLong(IndexFileMeta::rowCount).sum()).isEqualTo(8L);
        Set<String> initialFiles =
                entries.stream().map(IndexFileMeta::fileName).collect(Collectors.toSet());

        Predicate predicate =
                new PredicateBuilder(table.rowType())
                        .arrayContains(1, BinaryString.fromString("red"));
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();
        assertThat(plan.splits()).allMatch(IndexedSplit.class::isInstance);
        List<Integer> ids = new java.util.ArrayList<>();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(plan)
                .forEachRemaining(row -> ids.add(row.getInt(0)));
        assertThat(ids).containsExactlyInAnyOrder(1, 4, 8);

        sql("CREATE TABLE S_MULTIVALUE (id INT, tags ARRAY<STRING>)");
        sql("INSERT INTO S_MULTIVALUE VALUES (2, ARRAY['red'])");
        sql(
                "CALL sys.data_evolution_merge_into("
                        + "'default.T_MULTIVALUE', '', '', 'S_MULTIVALUE', "
                        + "'T_MULTIVALUE.id=S_MULTIVALUE.id', 'tags=S_MULTIVALUE.tags', 2)");
        long updateSnapshotId = paimonTable("T_MULTIVALUE").snapshotManager().latestSnapshot().id();

        sql(
                "CALL sys.create_global_index(`table` => 'default.T_MULTIVALUE', "
                        + "index_column => 'tags', index_type => 'multivalue', "
                        + "options => 'sorted-index.records-per-range=2')");
        table = paimonTable("T_MULTIVALUE");
        List<IndexFileMeta> refreshed =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(file -> "multivalue".equals(file.indexType()))
                        .collect(Collectors.toList());
        assertThat(refreshed.stream().map(IndexFileMeta::fileName).collect(Collectors.toSet()))
                .doesNotContainAnyElementsOf(initialFiles);
        assertThat(refreshed)
                .allSatisfy(
                        entry ->
                                assertThat(
                                                DataEvolutionIndexSourceMeta.fromIndexFile(entry)
                                                        .scanSnapshotId())
                                        .isEqualTo(updateSnapshotId));

        predicate =
                new PredicateBuilder(table.rowType())
                        .arrayContains(1, BinaryString.fromString("red"));
        readBuilder = table.newReadBuilder().withFilter(predicate);
        plan = readBuilder.newScan().plan();
        ids.clear();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(plan)
                .forEachRemaining(row -> ids.add(row.getInt(0)));
        assertThat(ids).containsExactlyInAnyOrder(1, 2, 4, 8);
    }

    @Test
    public void testBitmapRefreshesUpdatedDataEvolutionRange() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_BITMAP_REFRESH (id INT, idx INT) WITH ("
                        + "'bucket' = '-1', "
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', "
                        + "'global-index.column-update-action' = 'IGNORE'"
                        + ")");
        sql(
                "INSERT INTO T_BITMAP_REFRESH VALUES "
                        + IntStream.range(0, 10)
                                .mapToObj(i -> String.format("(%d, %d)", i, i))
                                .collect(Collectors.joining(",")));
        buildBitmapIndexForTable("T_BITMAP_REFRESH", "idx");

        FileStoreTable table = paimonTable("T_BITMAP_REFRESH");
        List<IndexManifestEntry> initial = indexEntries(table, "bitmap");
        assertThat(initial).isNotEmpty();
        Set<String> initialFiles = fileNames(initial);

        sql("CREATE TABLE S_BITMAP_REFRESH (id INT, idx INT)");
        sql("INSERT INTO S_BITMAP_REFRESH VALUES (1, 1001)");
        sql(
                "CALL sys.data_evolution_merge_into("
                        + "'default.T_BITMAP_REFRESH', '', '', 'S_BITMAP_REFRESH', "
                        + "'T_BITMAP_REFRESH.id=S_BITMAP_REFRESH.id', "
                        + "'idx=S_BITMAP_REFRESH.idx', 2)");
        table = paimonTable("T_BITMAP_REFRESH");
        long updateSnapshotId = table.snapshotManager().latestSnapshot().id();
        assertThat(fileNames(indexEntries(table, "bitmap"))).isEqualTo(initialFiles);

        buildBitmapIndexForTable("T_BITMAP_REFRESH", "idx");
        table = paimonTable("T_BITMAP_REFRESH");
        List<IndexManifestEntry> refreshed = indexEntries(table, "bitmap");
        assertThat(fileNames(refreshed)).doesNotContainAnyElementsOf(initialFiles);
        assertThat(refreshed)
                .allSatisfy(
                        entry ->
                                assertThat(
                                                DataEvolutionIndexSourceMeta.fromIndexFile(
                                                                entry.indexFile())
                                                        .scanSnapshotId())
                                        .isEqualTo(updateSnapshotId));
        assertThat(sql("SELECT id FROM T_BITMAP_REFRESH WHERE idx = 1001")).containsOnly(Row.of(1));
    }

    @Test
    public void testBTreeBuildRejectsConcurrentOverwrite() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_INDEX_OVERWRITE (idx INT) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true')");
        sql("INSERT INTO T_INDEX_OVERWRITE VALUES (1), (2)");
        FileStoreTable table = paimonTable("T_INDEX_OVERWRITE");
        StreamExecutionEnvironment env =
                spy(streamExecutionEnvironmentBuilder().batchMode().parallelism(2).build());
        doAnswer(
                        invocation -> {
                            sql("INSERT OVERWRITE T_INDEX_OVERWRITE VALUES (3)");
                            return invocation.callRealMethod();
                        })
                .when(env)
                .execute(anyString());

        assertThatThrownBy(
                        () ->
                                SortedIndexTopoBuilder.buildIndexAndExecute(
                                        env,
                                        table,
                                        Collections.singletonList(Collections.singletonList("idx")),
                                        "btree",
                                        null,
                                        new Options(table.options())))
                .hasStackTraceContaining("which modified the same partition");
        assertThat(indexEntries(table, "btree")).isEmpty();
    }

    @Test
    public void testCompactBTreeIndexWithoutNewRows() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_COMPACT (id INT, idx INT) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', 'global-index.enabled' = 'true', "
                        + "'scalar-index.search-mode' = 'fast', 'sorted-index.records-per-file' = '4')");
        sql("INSERT INTO T_COMPACT VALUES (0, 1), (1, 2)");
        buildBTreeIndexForTable("T_COMPACT", "idx");
        sql("INSERT INTO T_COMPACT VALUES (2, 2), (3, 1)");
        buildBTreeIndexForTable("T_COMPACT", "idx");

        FileStoreTable table = paimonTable("T_COMPACT");
        assertThat(btreeEntriesByRange(table).keySet()).containsExactlyInAnyOrder("0:1", "2:3");
        long snapshot = table.snapshotManager().latestSnapshot().id();
        sql(
                "CALL sys.create_global_index(`table` => 'default.T_COMPACT', index_column => 'idx', "
                        + "index_type => 'btree', options => 'global-index.compaction.enabled=true')");

        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(snapshot + 1);
        assertThat(indexEntries(table, "btree"))
                .extracting(entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactly(new Range(0, 3));
        assertThat(sql("SELECT id FROM T_COMPACT WHERE idx = 1"))
                .containsExactlyInAnyOrder(Row.of(0), Row.of(3));
    }

    @Test
    public void testBTreeRefreshesUpdatedDataEvolutionRangeAtomically() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_REFRESH (id INT, idx INT, payload STRING) WITH ("
                        + "'bucket' = '-1', "
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', "
                        + "'global-index.column-update-action' = 'IGNORE', "
                        + "'btree-index.records-per-range' = '2'"
                        + ")");
        sql(
                "INSERT INTO T_REFRESH VALUES "
                        + IntStream.range(0, 10)
                                .mapToObj(i -> String.format("(%d, %d, 'p%d')", i, i, i))
                                .collect(Collectors.joining(",")));
        buildBTreeIndexForTable("T_REFRESH", "idx");

        sql(
                "INSERT INTO T_REFRESH VALUES "
                        + IntStream.range(10, 20)
                                .mapToObj(i -> String.format("(%d, %d, 'p%d')", i, i, i))
                                .collect(Collectors.joining(",")));
        buildBTreeIndexForTable("T_REFRESH", "idx");

        FileStoreTable table = paimonTable("T_REFRESH");
        Map<String, List<IndexManifestEntry>> initial = btreeEntriesByRange(table);
        assertThat(initial.keySet()).containsExactlyInAnyOrder("0:9", "10:19");
        assertThat(initial.get("0:9")).hasSizeGreaterThan(1);
        assertThat(initial.get("10:19")).hasSizeGreaterThan(1);
        assertThat(flatten(initial)).allSatisfy(entry -> assertThat(entry.bucket()).isZero());
        assertThat(table.store().newScan().plan().files())
                .allSatisfy(entry -> assertThat(entry.bucket()).isZero());
        Set<String> initialFirstFiles = fileNames(initial.get("0:9"));
        Set<String> initialSecondFiles = fileNames(initial.get("10:19"));
        Set<String> initialFiles = fileNames(flatten(initial));
        long beforeUpdateSnapshotId = table.snapshotManager().latestSnapshot().id();

        sql("CREATE TABLE S_REFRESH (id INT, idx INT)");
        sql("INSERT INTO S_REFRESH VALUES (1, 1001)");
        sql(
                "CALL sys.data_evolution_merge_into("
                        + "'default.T_REFRESH', '', '', 'S_REFRESH', "
                        + "'T_REFRESH.id=S_REFRESH.id', 'idx=S_REFRESH.idx', 2)");
        table = paimonTable("T_REFRESH");
        long updateSnapshotId = table.snapshotManager().latestSnapshot().id();
        assertThat(updateSnapshotId).isGreaterThan(beforeUpdateSnapshotId);
        assertThat(fileNames(flatten(btreeEntriesByRange(table)))).isEqualTo(initialFiles);
        assertThat(sql("SELECT id FROM T_REFRESH WHERE idx = 1")).isEmpty();
        assertThat(sql("SELECT id FROM T_REFRESH WHERE idx = 1001")).isEmpty();
        assertThat(sql("SELECT idx FROM T_REFRESH WHERE id = 1")).containsOnly(Row.of(1001));
        assertThat(sql("SELECT id FROM T_REFRESH WHERE idx = 2")).containsOnly(Row.of(2));

        buildBTreeIndexForTable("T_REFRESH", "idx");
        table = paimonTable("T_REFRESH");
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(updateSnapshotId + 1);

        Map<String, List<IndexManifestEntry>> refreshed = btreeEntriesByRange(table);
        assertThat(refreshed.keySet()).containsExactlyInAnyOrder("0:9", "10:19");
        assertThat(fileNames(refreshed.get("0:9"))).doesNotContainAnyElementsOf(initialFirstFiles);
        assertThat(fileNames(refreshed.get("10:19"))).isEqualTo(initialSecondFiles);
        assertThat(refreshed.get("0:9"))
                .allSatisfy(
                        entry ->
                                assertThat(
                                                DataEvolutionIndexSourceMeta.fromIndexFile(
                                                                entry.indexFile())
                                                        .scanSnapshotId())
                                        .isEqualTo(updateSnapshotId));
        assertThat(sql("SELECT id FROM T_REFRESH WHERE idx = 1")).isEmpty();
        assertThat(sql("SELECT id FROM T_REFRESH WHERE idx = 1001")).containsOnly(Row.of(1));

        long refreshedSnapshotId = table.snapshotManager().latestSnapshot().id();
        Set<String> refreshedFiles = fileNames(flatten(refreshed));
        buildBTreeIndexForTable("T_REFRESH", "idx");
        table = paimonTable("T_REFRESH");
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(refreshedSnapshotId);
        assertThat(fileNames(flatten(btreeEntriesByRange(table)))).isEqualTo(refreshedFiles);

        sql("CREATE TABLE S_PAYLOAD (id INT, payload STRING)");
        sql("INSERT INTO S_PAYLOAD VALUES (1, 'new-payload')");
        sql(
                "CALL sys.data_evolution_merge_into("
                        + "'default.T_REFRESH', '', '', 'S_PAYLOAD', "
                        + "'T_REFRESH.id=S_PAYLOAD.id', 'payload=S_PAYLOAD.payload', 1)");
        table = paimonTable("T_REFRESH");
        long payloadUpdateSnapshotId = table.snapshotManager().latestSnapshot().id();
        assertThat(payloadUpdateSnapshotId).isGreaterThan(refreshedSnapshotId);
        assertThat(sql("SELECT payload FROM T_REFRESH WHERE id = 1"))
                .containsOnly(Row.of("new-payload"));
        buildBTreeIndexForTable("T_REFRESH", "idx");
        table = paimonTable("T_REFRESH");
        assertThat(table.snapshotManager().latestSnapshot().id())
                .isEqualTo(payloadUpdateSnapshotId);
        assertThat(fileNames(flatten(btreeEntriesByRange(table)))).isEqualTo(refreshedFiles);
    }

    @Test
    public void testBTreeRefreshesOnlyUpdatedPartition() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T_PARTITION_REFRESH (pt INT, id INT, idx INT) "
                        + "PARTITIONED BY (pt) WITH ("
                        + "'bucket' = '-1', "
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', "
                        + "'global-index.column-update-action' = 'IGNORE', "
                        + "'btree-index.records-per-range' = '2'"
                        + ")");
        sql(
                "INSERT INTO T_PARTITION_REFRESH VALUES "
                        + IntStream.range(0, 10)
                                .mapToObj(i -> String.format("(0, %d, %d)", i, i))
                                .collect(Collectors.joining(",")));
        sql(
                "INSERT INTO T_PARTITION_REFRESH VALUES "
                        + IntStream.range(10, 20)
                                .mapToObj(i -> String.format("(1, %d, %d)", i, i))
                                .collect(Collectors.joining(",")));
        buildBTreeIndexForTable("T_PARTITION_REFRESH", "idx");

        FileStoreTable table = paimonTable("T_PARTITION_REFRESH");
        Map<String, List<IndexManifestEntry>> initial = btreeEntriesByRange(table);
        assertThat(initial.keySet()).containsExactlyInAnyOrder("0:9", "10:19");
        Set<String> firstPartitionFiles = fileNames(initial.get("0:9"));
        Set<String> secondPartitionFiles = fileNames(initial.get("10:19"));
        assertThat(initial.get("0:9"))
                .allSatisfy(entry -> assertThat(entry.partition().getInt(0)).isZero());
        assertThat(initial.get("10:19"))
                .allSatisfy(entry -> assertThat(entry.partition().getInt(0)).isEqualTo(1));

        sql("CREATE TABLE S_PARTITION_REFRESH (id INT, idx INT)");
        sql("INSERT INTO S_PARTITION_REFRESH VALUES (11, 1011)");
        sql(
                "CALL sys.data_evolution_merge_into("
                        + "'default.T_PARTITION_REFRESH', '', '', 'S_PARTITION_REFRESH', "
                        + "'T_PARTITION_REFRESH.id=S_PARTITION_REFRESH.id', "
                        + "'idx=S_PARTITION_REFRESH.idx', 2)");
        long updateSnapshotId =
                paimonTable("T_PARTITION_REFRESH").snapshotManager().latestSnapshot().id();

        buildBTreeIndexForTable("T_PARTITION_REFRESH", "idx");
        table = paimonTable("T_PARTITION_REFRESH");
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(updateSnapshotId + 1);
        Map<String, List<IndexManifestEntry>> refreshed = btreeEntriesByRange(table);
        assertThat(fileNames(refreshed.get("0:9"))).isEqualTo(firstPartitionFiles);
        assertThat(fileNames(refreshed.get("10:19")))
                .doesNotContainAnyElementsOf(secondPartitionFiles);
        assertThat(sql("SELECT pt, id FROM T_PARTITION_REFRESH WHERE idx = 1011"))
                .containsOnly(Row.of(1, 11));
    }

    @Test
    public void testBTreeIndexWithMultiPartition() throws Catalog.TableNotExistException {
        sql(
                "CREATE TABLE T_MP (pt INT, id INT, name STRING) PARTITIONED BY (pt) WITH ("
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true'"
                        + ")");

        // write partition 0: 100k rows
        insertPartitionRows("T_MP", 0, 0, 500, "p0_a_");
        insertPartitionRows("T_MP", 0, 500, 500, "p0_a_");
        // write partition 1: 100k rows
        insertPartitionRows("T_MP", 1, 1_000, 1_000, "p1_");
        // write partition 0 again: 100k rows
        insertPartitionRows("T_MP", 0, 2_000, 1_000, "p0_b_");

        buildBTreeIndexForTable("T_MP", "id");

        FileStoreTable table = paimonTable("T_MP");
        List<IndexManifestEntry> btreeEntries =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .filter(e -> "btree".equals(e.indexFile().indexType()))
                        .collect(Collectors.toList());

        long totalRowCount =
                btreeEntries.stream()
                        .map(IndexManifestEntry::indexFile)
                        .mapToLong(IndexFileMeta::rowCount)
                        .sum();
        Map<Object, Long> partitionRowCounts =
                btreeEntries.stream()
                        .collect(
                                Collectors.groupingBy(
                                        IndexManifestEntry::partition,
                                        Collectors.summingLong(e -> e.indexFile().rowCount())));

        assertThat(partitionRowCounts).hasSize(2);
        assertThat(partitionRowCounts.values()).containsExactlyInAnyOrder(1_000L, 2_000L);
        assertThat(totalRowCount).isEqualTo(3_000L);

        assertThat(sql("SELECT * FROM T_MP WHERE id = 999"))
                .containsOnly(Row.of(0, 999, "p0_a_999"));
        assertThat(sql("SELECT * FROM T_MP WHERE id = 1500"))
                .containsOnly(Row.of(1, 1500, "p1_1500"));
        assertThat(sql("SELECT * FROM T_MP WHERE id = 2500"))
                .containsOnly(Row.of(0, 2500, "p0_b_2500"));
    }

    private void insertPartitionRows(
            String tableName, int partition, int startId, int count, String namePrefix) {
        final int batchSize = 5_000;
        for (int offset = 0; offset < count; offset += batchSize) {
            int batchStart = startId + offset;
            int batchEnd = Math.min(startId + count, batchStart + batchSize);
            String values =
                    IntStream.range(batchStart, batchEnd)
                            .mapToObj(
                                    i ->
                                            String.format(
                                                    "(%d, %d, '%s%d')",
                                                    partition, i, namePrefix, i))
                            .collect(Collectors.joining(","));
            sql("INSERT INTO %s VALUES %s", tableName, values);
        }
    }

    private void buildBTreeIndexForTable(String tableName, String indexColumn) {
        sql(
                "CALL sys.create_global_index(`table` => 'default.%s', index_column => '%s', index_type => 'btree')",
                tableName, indexColumn);
    }

    private void buildBitmapIndexForTable(String tableName, String indexColumn) {
        sql(
                "CALL sys.create_global_index(`table` => 'default.%s', "
                        + "index_column => '%s', index_type => 'bitmap', "
                        + "options => 'sorted-index.records-per-range=20')",
                tableName, indexColumn);
    }

    private List<IndexManifestEntry> indexEntries(FileStoreTable table, String indexType) {
        return table.store().newIndexFileHandler().scanEntries().stream()
                .filter(entry -> indexType.equals(entry.indexFile().indexType()))
                .collect(Collectors.toList());
    }

    private Map<String, List<IndexManifestEntry>> btreeEntriesByRange(FileStoreTable table) {
        return table.store().newIndexFileHandler().scanEntries().stream()
                .filter(entry -> "btree".equals(entry.indexFile().indexType()))
                .collect(
                        Collectors.groupingBy(
                                entry ->
                                        entry.indexFile().globalIndexMeta().rowRangeStart()
                                                + ":"
                                                + entry.indexFile()
                                                        .globalIndexMeta()
                                                        .rowRangeEnd()));
    }

    private List<IndexManifestEntry> flatten(Map<String, List<IndexManifestEntry>> entriesByRange) {
        return entriesByRange.values().stream().flatMap(List::stream).collect(Collectors.toList());
    }

    private Set<String> fileNames(List<IndexManifestEntry> entries) {
        return entries.stream()
                .map(entry -> entry.indexFile().fileName())
                .collect(Collectors.toSet());
    }

    @Test
    void testBTreeIndexWithSingleRangeAndParallelWriters() throws Catalog.TableNotExistException {
        sql(
                "CREATE TABLE T_SINGLE_RANGE_PARALLEL (id INT, name STRING) WITH ("
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true'"
                        + ")");
        String values =
                IntStream.range(0, 2_000)
                        .mapToObj(i -> String.format("(%s, %s)", i, "'name_" + i + "'"))
                        .collect(Collectors.joining(","));
        sql("INSERT INTO T_SINGLE_RANGE_PARALLEL VALUES " + values);
        sql(
                "CALL sys.create_global_index(`table` => 'default.T_SINGLE_RANGE_PARALLEL', "
                        + "index_column => 'id', index_type => 'btree', "
                        + "options => 'btree-index.records-per-range=100;"
                        + "btree-index.build.max-parallelism=4')");

        FileStoreTable table = paimonTable("T_SINGLE_RANGE_PARALLEL");
        List<IndexFileMeta> btreeEntries =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .filter(f -> "btree".equals(f.indexType()))
                        .collect(Collectors.toList());

        long totalRowCount = btreeEntries.stream().mapToLong(IndexFileMeta::rowCount).sum();
        assertThat(btreeEntries).hasSizeGreaterThan(1);
        assertThat(totalRowCount).isEqualTo(2_000L);

        assertThat(sql("SELECT * FROM T_SINGLE_RANGE_PARALLEL WHERE id = 1500"))
                .containsOnly(Row.of(1500, "name_1500"));
    }

    @Test
    void testBTreeIndexWithManyPartitions() throws Catalog.TableNotExistException {
        int numPartitions = 50;
        sql(
                "CREATE TABLE T_MANY_PT (pt INT, id INT, name STRING) PARTITIONED BY (pt) WITH ("
                        + "'global-index.enabled' = 'true', "
                        + "'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true'"
                        + ")");

        for (int p = 0; p < numPartitions; p++) {
            insertPartitionRows("T_MANY_PT", p, p * 2, 2, "r_");
        }

        buildBTreeIndexForTable("T_MANY_PT", "id");

        FileStoreTable table = paimonTable("T_MANY_PT");
        long totalRowCount =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .filter(e -> "btree".equals(e.indexFile().indexType()))
                        .map(IndexManifestEntry::indexFile)
                        .mapToLong(IndexFileMeta::rowCount)
                        .sum();
        assertThat(totalRowCount).isEqualTo((long) numPartitions * 2);
    }

    @Test
    void testUnionDoesNotStackOverflow() throws InterruptedException {
        int totalUnions = 1000;
        long stackSize = 512 * 1024; // Flink JM default

        // Chained union: result = result.union(new) — causes StackOverflowError
        AtomicReference<Throwable> chainedError = new AtomicReference<>();
        Thread chainedThread =
                new Thread(
                        null,
                        () -> {
                            try {
                                StreamExecutionEnvironment env =
                                        StreamExecutionEnvironment.getExecutionEnvironment();
                                DataStream<String> all = null;
                                for (int i = 0; i < totalUnions; i++) {
                                    DataStream<String> s = env.fromElements("item-" + i);
                                    all = all == null ? s : all.union(s);
                                }
                                all.print();
                                env.getExecutionPlan();
                            } catch (Throwable t) {
                                chainedError.set(t);
                            }
                        },
                        "chained-union-test",
                        stackSize);
        chainedThread.start();
        chainedThread.join();
        assertThat(chainedError.get()).isInstanceOf(StackOverflowError.class);

        // Flat union: first.union(rest...) — no overflow at same stack size
        AtomicReference<Throwable> flatError = new AtomicReference<>();
        Thread flatThread =
                new Thread(
                        null,
                        () -> {
                            try {
                                StreamExecutionEnvironment env =
                                        StreamExecutionEnvironment.getExecutionEnvironment();
                                @SuppressWarnings("unchecked")
                                DataStream<String>[] streams = new DataStream[totalUnions];
                                for (int i = 0; i < totalUnions; i++) {
                                    streams[i] = env.fromElements("item-" + i);
                                }
                                @SuppressWarnings("unchecked")
                                DataStream<String>[] rest = new DataStream[totalUnions - 1];
                                System.arraycopy(streams, 1, rest, 0, totalUnions - 1);
                                streams[0].union(rest).print();
                                env.getExecutionPlan();
                            } catch (Throwable t) {
                                flatError.set(t);
                            }
                        },
                        "flat-union-test",
                        stackSize);
        flatThread.start();
        flatThread.join();
        assertThat(flatError.get()).isNull();
    }
}
