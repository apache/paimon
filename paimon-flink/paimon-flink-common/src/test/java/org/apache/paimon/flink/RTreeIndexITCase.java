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
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexer;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** Exercises Flink's range sort and metadata pruning on a GEOMETRY column. */
public class RTreeIndexITCase extends CatalogITCaseBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPartitionedBuildAndRefresh(boolean queryInReader) throws Exception {
        String name = "partitioned_shapes";
        FileStoreTable table = createGeometryTable(name, queryInReader, true);
        append(table, GenericRow.of(0, point(1, 1), BinaryString.fromString("p1")));
        append(table, GenericRow.of(1, point(5, 5), BinaryString.fromString("p2")));
        append(table, GenericRow.of(2, point(1, 1), BinaryString.fromString("p1")));

        buildIndex(name, null, 64);
        sql(
                "CALL sys.create_global_index(`table` => 'default.partitioned_shapes', "
                        + "index_column => 'id', index_type => 'btree')");
        assertThat(indexEntries(table))
                .extracting(
                        IndexManifestEntry::partition,
                        entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactlyInAnyOrderElementsOf(
                        table.store().newIndexFileHandler()
                                .scan(table.snapshotManager().latestSnapshot(), "btree").stream()
                                .map(
                                        entry ->
                                                tuple(
                                                        entry.partition(),
                                                        entry.indexFile()
                                                                .globalIndexMeta()
                                                                .rowRange()))
                                .collect(Collectors.toList()));
        Predicate all = new PredicateBuilder(table.rowType()).bboxIntersects(1, 0, 0, 10, 10);
        assertThat(query(table, all)).containsExactlyInAnyOrder(0, 1, 2);

        sql(
                "CALL sys.drop_global_index(`table` => 'default.partitioned_shapes', "
                        + "index_column => 'geom', index_type => 'rtree', partitions => 'pt=p2')");
        List<IndexManifestEntry> retained = indexEntries(table);
        assertThat(retained)
                .extracting(entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactlyInAnyOrder(new Range(0, 0), new Range(2, 2));
        assertThat(query(table, all)).containsExactlyInAnyOrder(0, 1, 2);
        Predicate otherPartition =
                new PredicateBuilder(table.rowType()).bboxIntersects(1, 4, 4, 6, 6);
        assertThat(query(table, otherPartition)).containsExactly(1);

        buildIndex(name, "pt=p2", 64);
        List<IndexManifestEntry> previous = indexEntries(table);
        assertThat(previous).hasSize(3).containsAll(retained);

        append(table, GenericRow.of(3, point(7, 7), BinaryString.fromString("p2")));
        buildIndex(name, null, 64);
        assertThat(indexEntries(table)).hasSize(4).containsAll(previous);
        assertThat(query(table, all)).containsExactlyInAnyOrder(0, 1, 2, 3);
        long snapshotId = table.snapshotManager().latestSnapshot().id();
        buildIndex(name, null, 64);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(snapshotId);
    }

    @Test
    public void testGlobalHilbertOrderPrunesFiles() throws Exception {
        String name = "scattered_shapes";
        FileStoreTable table = createGeometryTable(name, true, false);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        for (int chunk = 0; chunk < 4; chunk++) {
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int i = chunk * 256; i < (chunk + 1) * 256; i++) {
                    double x = (i & 1) == 0 ? -10 : 50;
                    double y = (i & 2) == 0 ? -20 : 20;
                    write.write(GenericRow.of(i, point(x, y)));
                }
                if (chunk == 0) {
                    write.write(GenericRow.of(1024, null));
                    write.write(GenericRow.of(1025, point(Double.NaN, Double.NaN)));
                }
                commit.commit(write.prepareCommit());
            }
        }
        buildIndex(name, null, 64);

        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate box = predicates.bboxIntersects(1, 40, -25, 55, -15);
        Set<String> indexFiles =
                indexEntries(table).stream()
                        .map(entry -> entry.indexFile().fileName())
                        .collect(Collectors.toSet());
        AtomicInteger indexOpens = new AtomicInteger();
        FileStoreTable countedTable =
                FileStoreTableFactory.create(
                        new LocalFileIO() {
                            @Override
                            public SeekableInputStream newInputStream(Path path)
                                    throws IOException {
                                if (indexFiles.contains(path.getName())) {
                                    indexOpens.incrementAndGet();
                                }
                                return super.newInputStream(path);
                            }
                        },
                        table.location(),
                        table.schema());
        ReadBuilder read = countedTable.newReadBuilder().withFilter(box);
        TableScan.Plan plan = read.newScan().plan();
        assertThat(indexOpens).hasValue(0);
        assertThat(plan.splits()).isNotEmpty().allMatch(IndexQuerySplit.class::isInstance);
        assertThat(query(read, plan))
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, 1024)
                                .filter(i -> i % 4 == 1)
                                .boxed()
                                .collect(Collectors.toList()));
        assertThat(indexOpens.get()).isPositive();
        assertThat(query(table, predicates.isNull(1))).containsExactly(1024);
        assertThat(query(table, predicates.isNotNull(1))).contains(1025).doesNotContain(1024);

        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        DataField field = table.rowType().getField("geom");
        List<DataField> fields = Collections.singletonList(field);
        List<GlobalIndexIOMeta> files = new ArrayList<>();
        for (IndexManifestEntry entry : indexEntries(table)) {
            IndexFileMeta file = entry.indexFile();
            files.add(
                    new GlobalIndexIOMeta(
                            table.store().pathFactory().globalIndexFileFactory().toPath(file),
                            file.fileSize(),
                            file.rowCount(),
                            file.globalIndexMeta().indexMeta()));
        }
        assertThat(files).hasSizeGreaterThan(10);
        List<GlobalIndexIOMeta> selected =
                GlobalIndexerFactoryUtils.selectFiles("rtree", fields, box, files);
        assertThat(selected).isNotEmpty().hasSizeLessThan(files.size() / 2);

        AtomicInteger opened = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (GlobalIndexReader reader =
                new RTreeGlobalIndexer(field, new Options())
                        .createReader(
                                file -> {
                                    opened.incrementAndGet();
                                    return table.fileIO().newInputStream(file.filePath());
                                },
                                files,
                                snapshot.nextRowId(),
                                null,
                                executor)) {
            assertThat(
                            reader.visitBBoxIntersects(
                                            new FieldRef(1, field.name(), field.type()),
                                            40,
                                            -25,
                                            55,
                                            -15)
                                    .join()
                                    .get()
                                    .results()
                                    .getLongCardinality())
                    .isEqualTo(256);
            assertThat(opened).hasValue(selected.size());
        } finally {
            executor.shutdownNow();
        }
    }

    private FileStoreTable createGeometryTable(
            String name, boolean queryInReader, boolean partitioned) throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("geom", DataTypes.GEOMETRY("EPSG:3857"))
                        .option("bucket", "-1")
                        .option("row-tracking.enabled", "true")
                        .option("data-evolution.enabled", "true")
                        .option("global-index.enabled", "true")
                        .option("scalar-index.search-mode", "full")
                        .option(
                                "global-index.query-in-reader.enabled",
                                Boolean.toString(queryInReader));
        if (partitioned) {
            schema.column("pt", DataTypes.STRING()).partitionKeys("pt");
        }
        flinkCatalog()
                .catalog()
                .createTable(
                        Identifier.create(tEnv.getCurrentDatabase(), name), schema.build(), false);
        return paimonTable(name);
    }

    private void buildIndex(String table, String partitions, int recordsPerFile) {
        String partitionArg = partitions == null ? "" : ", partitions => '" + partitions + "'";
        sql(
                "CALL sys.create_global_index(`table` => 'default.%s', "
                        + "index_column => 'geom', index_type => 'rtree'%s, "
                        + "options => 'sorted-index.records-per-file=%d;sorted-index.build.max-parallelism=2')",
                table, partitionArg, recordsPerFile);
    }

    private static void append(FileStoreTable table, InternalRow row) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    private static List<IndexManifestEntry> indexEntries(FileStoreTable table) {
        return table.store()
                .newIndexFileHandler()
                .scan(table.snapshotManager().latestSnapshot(), "rtree");
    }

    private static List<Integer> query(FileStoreTable table, Predicate filter) throws Exception {
        ReadBuilder builder = table.newReadBuilder().withFilter(filter);
        return query(builder, builder.newScan().plan());
    }

    private static List<Integer> query(ReadBuilder builder, TableScan.Plan plan) throws Exception {
        List<Integer> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().executeFilter().createReader(plan)) {
            reader.forEachRemaining(row -> rows.add(row.getInt(0)));
        }
        return rows;
    }

    private static byte[] point(double x, double y) {
        return ByteBuffer.allocate(21)
                .order(ByteOrder.LITTLE_ENDIAN)
                .put((byte) 1)
                .putInt(1)
                .putDouble(x)
                .putDouble(y)
                .array();
    }
}
