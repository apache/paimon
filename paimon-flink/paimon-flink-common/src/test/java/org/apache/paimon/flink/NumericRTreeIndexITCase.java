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

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexer;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.Range;

import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises spatial ordering and manifest-level pruning for a scalar column pair. */
public class NumericRTreeIndexITCase extends CatalogITCaseBase {

    @Test
    public void testHonorsSelectionRangeLimit() throws Exception {
        sql(
                "CREATE TABLE scattered_points (id INT, a INT, b INT) WITH ("
                        + "'bucket'='-1','row-tracking.enabled'='true','data-evolution.enabled'='true',"
                        + "'global-index.enabled'='true','scalar-index.search-mode'='full',"
                        + "'global-index.query-in-reader.enabled'='true',"
                        + "'data-evolution.scalar-index.max-selection-ranges'='1')");
        FileStoreTable table = paimonTable("scattered_points");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < 24; i++) {
                write.write(GenericRow.of(i, i % 2 == 0 ? 50 : 5, 1));
            }
            commit.commit(write.prepareCommit());
        }
        sql(
                "CALL sys.create_global_index(`table` => 'default.scattered_points', "
                        + "index_column => 'a,b', index_type => 'rtree')");
        PredicateBuilder predicate = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(predicate.greaterThan(1, 10), predicate.lessThan(2, 20));
        assertThat(table.newReadBuilder().withFilter(filter).newScan().plan().splits())
                .isNotEmpty()
                .noneMatch(IndexedSplit.class::isInstance);
        assertThat(sql("SELECT id FROM scattered_points WHERE a > 10 AND b < 20"))
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, 12)
                                .mapToObj(i -> Row.of(i * 2))
                                .collect(Collectors.toList()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPartitionedBuildWithInterleavedRowIds(boolean queryInReader) throws Exception {
        sql(
                "CREATE TABLE partitioned_points (id INT, a INT, b INT, pt STRING) PARTITIONED BY (pt) WITH ("
                        + "'bucket'='-1','row-tracking.enabled'='true','data-evolution.enabled'='true',"
                        + "'global-index.enabled'='true','scalar-index.search-mode'='full',"
                        + "'global-index.query-in-reader.enabled'='"
                        + queryInReader
                        + "')");
        FileStoreTable table = paimonTable("partitioned_points");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        for (int id = 0; id < 3; id++) {
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                write.write(
                        GenericRow.of(id, 50, 1, BinaryString.fromString(id == 1 ? "p2" : "p1")));
                commit.commit(write.prepareCommit());
            }
        }

        sql(
                "CALL sys.create_global_index(`table` => 'default.partitioned_points', "
                        + "index_column => 'a,b', index_type => 'rtree', "
                        + "options => 'rtree-index.partition-row-count=1;global-index.build.max-parallelism=2')");
        String query = "SELECT id FROM partitioned_points WHERE a > 10 AND b < 20";
        assertThat(sql(query)).containsExactlyInAnyOrder(Row.of(0), Row.of(1), Row.of(2));

        // The remaining index spans over Row ID 1 but must not claim to cover it.
        sql(
                "CALL sys.drop_global_index(`table` => 'default.partitioned_points', "
                        + "index_column => 'a,b', index_type => 'rtree', partitions => 'pt=p2')");
        List<IndexManifestEntry> remaining =
                table.store()
                        .newIndexFileHandler()
                        .scan(table.snapshotManager().latestSnapshot(), "rtree");
        assertThat(remaining)
                .hasSize(2)
                .allSatisfy(
                        entry ->
                                assertThat(entry.indexFile().globalIndexMeta().rowRange())
                                        .isEqualTo(new Range(0, 2)));
        assertThat(remaining)
                .flatExtracting(entry -> entry.indexFile().globalIndexMeta().coveredRowRanges())
                .containsExactly(new Range(0, 0), new Range(2, 2));
        assertThat(sql(query)).containsExactlyInAnyOrder(Row.of(0), Row.of(1), Row.of(2));

        sql(
                "CALL sys.create_global_index(`table` => 'default.partitioned_points', "
                        + "index_column => 'a,b', index_type => 'rtree', partitions => 'pt=p2')");
        assertThat(
                        table.store()
                                .newIndexFileHandler()
                                .scan(table.snapshotManager().latestSnapshot(), "rtree"))
                .hasSize(3)
                .containsAll(remaining);
        assertThat(sql(query)).containsExactlyInAnyOrder(Row.of(0), Row.of(1), Row.of(2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSqlConjunctionPrunesMostIndexFiles(boolean queryInReader) throws Exception {
        sql(
                "CREATE TABLE spatial_numbers (id INT, a INT, b INT) WITH ("
                        + "'bucket'='-1','row-tracking.enabled'='true','data-evolution.enabled'='true',"
                        + "'global-index.enabled'='true','scalar-index.search-mode'='full',"
                        + "'global-index.query-in-reader.enabled'='"
                        + queryInReader
                        + "',"
                        + "'source.split.target-size'='1 b')");
        FileStoreTable table = paimonTable("spatial_numbers");
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        for (int chunk = 0; chunk < 4; chunk++) {
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int i = chunk * 256; i < (chunk + 1) * 256; i++) {
                    int a = (i % 4 & 1) == 0 ? 10 : 50;
                    int b = (i % 4 & 2) == 0 ? 0 : 20;
                    write.write(GenericRow.of(i, a, b));
                }
                if (chunk == 0) {
                    write.write(GenericRow.of(1024, null, 0));
                    write.write(GenericRow.of(1025, 50, null));
                }
                commit.commit(write.prepareCommit());
            }
        }

        sql(
                "CALL sys.create_global_index(`table` => 'default.spatial_numbers', "
                        + "index_column => 'a,b', index_type => 'rtree', "
                        + "options => 'rtree-index.partition-row-count=64;global-index.build.max-parallelism=2')");

        List<Row> expected =
                IntStream.range(0, 1024)
                        .filter(i -> i % 4 == 1)
                        .mapToObj(Row::of)
                        .collect(Collectors.toList());
        assertThat(sql("SELECT id FROM spatial_numbers WHERE a > 10 AND b < 20"))
                .containsExactlyInAnyOrderElementsOf(expected);

        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        List<IndexManifestEntry> entries =
                table.store().newIndexFileHandler().scan(snapshot, "rtree");
        assertThat(entries)
                .hasSizeGreaterThan(10)
                .allSatisfy(
                        entry ->
                                assertThat(entry.indexFile().globalIndexMeta().getIndexedFieldIds())
                                        .containsExactly(1, 2));
        List<DataField> fields =
                Arrays.asList(table.rowType().getField("a"), table.rowType().getField("b"));
        List<GlobalIndexIOMeta> files = new ArrayList<>();
        for (IndexManifestEntry entry : entries) {
            IndexFileMeta file = entry.indexFile();
            files.add(
                    new GlobalIndexIOMeta(
                            table.store().pathFactory().globalIndexFileFactory().toPath(file),
                            file.fileSize(),
                            file.rowCount(),
                            file.globalIndexMeta().indexMeta()));
        }
        PredicateBuilder predicate = new PredicateBuilder(table.rowType());
        Predicate query =
                PredicateBuilder.and(predicate.greaterThan(1, 10), predicate.lessThan(2, 20));
        assertThat(table.newReadBuilder().withFilter(query).newScan().plan().splits())
                .isNotEmpty()
                .allSatisfy(split -> assertThat(split).isInstanceOf(IndexedSplit.class));
        List<GlobalIndexIOMeta> selected =
                GlobalIndexerFactoryUtils.selectFiles("rtree", fields, query, files);
        assertThat(selected).isNotEmpty().hasSizeLessThan(files.size() / 2);
        AtomicInteger opened = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader reader =
                new RTreeGlobalIndexer(fields, new Options())
                        .createReader(
                                file -> {
                                    opened.incrementAndGet();
                                    return table.fileIO().newInputStream(file.filePath());
                                },
                                selected,
                                snapshot.nextRowId(),
                                null,
                                executor)) {
            assertThat(reader.visitComposite(query).join().get().results().getLongCardinality())
                    .isEqualTo(expected.size());
            assertThat(opened).hasValue(selected.size());
        } finally {
            executor.shutdownNow();
        }

        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(1026, 100, 1));
            commit.commit(write.prepareCommit());
        }
        expected.add(Row.of(1026));
        assertThat(sql("SELECT id FROM spatial_numbers WHERE a > 10 AND b < 20"))
                .containsExactlyInAnyOrderElementsOf(expected);
    }
}
