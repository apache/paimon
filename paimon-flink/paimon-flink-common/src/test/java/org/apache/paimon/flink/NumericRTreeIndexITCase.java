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

import org.apache.flink.types.Row;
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
