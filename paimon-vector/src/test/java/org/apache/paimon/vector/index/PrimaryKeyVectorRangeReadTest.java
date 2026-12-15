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

package org.apache.paimon.vector.index;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourcePolicy;
import org.apache.paimon.predicate.BatchVectorRangeSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.ExpireSnapshotsImpl;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.BucketVectorSearchSplit;
import org.apache.paimon.table.source.PrimaryKeyScoredResult;
import org.apache.paimon.table.source.PrimaryKeySearchPosition;
import org.apache.paimon.table.source.VectorRangeRead;
import org.apache.paimon.table.source.VectorSearchBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.paimon.predicate.VectorDistanceRange.atLeast;
import static org.apache.paimon.predicate.VectorDistanceRange.atMost;
import static org.apache.paimon.predicate.VectorDistanceRange.closed;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Range search over real primary-key files and native indexes. */
class PrimaryKeyVectorRangeReadTest extends TableTestBase {

    private static final String INDEX = "global-index.ivf-flat.index-columns";
    private static final float[][] ORIGIN = {{0, 0}};

    private Schema.Builder schema(String type, String metric, int dimension) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("embedding", DataTypes.VECTOR(dimension, DataTypes.FLOAT()))
                .primaryKey("id")
                .option(CoreOptions.BUCKET.key(), "1")
                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                .option("global-index." + type + ".index-columns", "embedding")
                .option(type + ".distance.metric", metric)
                .option(type + ".nlist", "1")
                .option("ivf-pq.pq.m", "1")
                .option("diskann.max-degree", "4")
                .option("diskann.build-search-list-size", "8");
    }

    private FileStoreTable create(Schema schema) throws Exception {
        catalog.createTable(identifier(), schema, false);
        return getTableDefault();
    }

    private static BinaryVector vector(float... values) {
        return BinaryVector.fromPrimitiveArray(values);
    }

    private static GenericRow row(int id, float... values) {
        return GenericRow.of(id, vector(values));
    }

    private static VectorSearchBuilder search(FileStoreTable table) {
        return table.newVectorSearchBuilder().withVectorColumn("embedding");
    }

    private static PrimaryKeyScoredResult matches(VectorRangeRead.TopKResult result, int query) {
        return (PrimaryKeyScoredResult) result.results().get(query);
    }

    private static PrimaryKeyScoredResult top(
            FileStoreTable table, VectorDistanceRange range, float[][] query) throws IOException {
        return matches(search(table).withLimit(10).newVectorRangeRead(range).searchTopK(query), 0);
    }

    private static List<BucketVectorSearchSplit> buckets(FileStoreTable table) {
        return search(table).newVectorScan().scan().splits().stream()
                .map(BucketVectorSearchSplit.class::cast)
                .collect(Collectors.toList());
    }

    private static RowType projection(FileStoreTable table) {
        return table.rowType().project(Collections.singletonList("id"));
    }

    private static Map<Integer, Float> rows(
            FileStoreTable table,
            VectorRangeRead read,
            VectorRangeRead.TopKResult result,
            int query)
            throws IOException {
        return rows(read.createTopKReader(result, query, projection(table)));
    }

    private static Map<Integer, Float> rows(RecordReader<InternalRow> input) throws IOException {
        Map<Integer, Float> scores = new HashMap<>();
        try (RecordReader<InternalRow> reader = input) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                try {
                    InternalRow row;
                    while ((row = batch.next()) != null) {
                        assertThat(
                                        scores.put(
                                                row.getInt(0),
                                                ((ScoreRecordIterator<InternalRow>) batch)
                                                        .returnedScore()))
                                .isNull();
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        return scores;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void sharedRangeReadersForBothTableTypes(boolean primaryKey) throws Exception {
        FileStoreTable table =
                create(
                        primaryKey
                                ? schema("ivf-flat", "l2", 2).build()
                                : Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                                        .option("bucket", "-1")
                                        .option("data-evolution.enabled", "true")
                                        .option("row-tracking.enabled", "true")
                                        .build());
        write(table, ioManager, row(0, 0, 0), row(1, 1, 0), row(2, 2, 0), row(3, 3, 0));

        float[][] queries = {{0, 0}, {3, 0}};
        VectorDistanceRange range = closed(1, 4);
        VectorRangeRead read = search(table).newVectorRangeRead(range);
        VectorRangeRead worker = InstantiationUtil.clone(read);
        List<Map<Integer, Float>> streamed = Arrays.asList(new HashMap<>(), new HashMap<>());
        for (VectorRangeRead.Task task : read.plan()) {
            worker.searchBatch(
                    task,
                    queries,
                    (query, chunk) -> {
                        RecordReader<InternalRow> reader =
                                worker.createBatchReader(task, chunk, projection(table));
                        streamed.get(query).putAll(rows(reader));
                    });
        }
        assertThat(streamed.get(0)).hasSize(2).containsEntry(1, 0.5F).containsEntry(2, 0.2F);
        assertThat(streamed.get(1)).hasSize(2).containsEntry(2, 0.5F).containsEntry(1, 0.2F);

        VectorRangeRead limited = search(table).withLimit(1).newVectorRangeRead(range);
        VectorRangeRead.TopKResult result = limited.searchTopK(queries);
        assertThat(rows(table, limited, result, 0)).containsOnlyKeys(1).containsEntry(1, 0.5F);
        assertThat(rows(table, limited, result, 1)).containsOnlyKeys(2).containsEntry(2, 0.5F);
    }

    @Test
    void preplannedTopKSearchesOnlySelectedBucketsAtThePlannedSnapshot() throws Exception {
        FileStoreTable table =
                create(
                        schema("ivf-flat", "l2", 2)
                                .column("pt", DataTypes.INT())
                                .partitionKeys("pt")
                                .primaryKey("pt", "id")
                                .build());
        write(
                table,
                ioManager,
                GenericRow.of(1, vector(1, 0), 0),
                GenericRow.of(2, vector(2, 0), 1));
        VectorRangeRead read = search(table).withLimit(2).newVectorRangeRead(closed(1, 4));
        List<VectorRangeRead.Task> tasks = read.plan();
        assertThat(tasks).hasSize(2);
        long snapshot = table.latestSnapshot().get().id();
        write(table, ioManager, GenericRow.of(1, vector(9, 0), 0));

        List<Integer> ids = new ArrayList<>();
        for (VectorRangeRead.Task task : tasks) {
            VectorRangeRead.Task copy = InstantiationUtil.clone(task);
            assertThat(copy.snapshot().id()).isEqualTo(snapshot);
            VectorRangeRead.TopKResult result =
                    read.searchTopK(Collections.singletonList(copy), ORIGIN);
            assertThat(result.snapshot().id()).isEqualTo(snapshot);
            Map<Integer, Float> selected = rows(table, read, result, 0);
            assertThat(selected).hasSize(1);
            ids.addAll(selected.keySet());
        }
        assertThat(ids).containsExactlyInAnyOrder(1, 2);
        assertThat(rows(table, read, read.searchTopK(ORIGIN), 0)).containsOnlyKeys(2);
        List<VectorRangeRead.Task> mixed = Arrays.asList(tasks.get(0), read.plan().get(0));
        assertThatThrownBy(() -> read.searchTopK(mixed, ORIGIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("same snapshot");
    }

    @Test
    void resultConsumerForwardedThroughOriginalOverload() throws Exception {
        FileStoreTable table = create(schema("ivf-flat", "l2", 2).build());
        write(table, ioManager, row(1, 1, 0));
        VectorRangeRead read = search(table).newVectorRangeRead(atMost(1));
        VectorRangeRead.Task task = read.plan().get(0);
        List<Integer> ids = new ArrayList<>();
        VectorRangeRead.ResultConsumer consumer =
                (query, chunk) -> {
                    RecordReader<InternalRow> reader =
                            read.createBatchReader(task, chunk, projection(table));
                    ids.addAll(rows(reader).keySet());
                };
        BatchVectorRangeSearch.Consumer forwarded = consumer;
        read.searchBatch(task, ORIGIN, forwarded);
        assertThat(ids).containsExactly(1);
    }

    @Test
    void rangeBeforeTopKAndReadAtSearchSnapshot() throws Exception {
        FileStoreTable table = create(schema("ivf-flat", "l2", 2).build());
        write(
                table,
                ioManager,
                row(0, 0, 0),
                row(1, 1, 0),
                row(2, 2, 0),
                row(3, 3, 0),
                GenericRow.of(4, null));
        VectorRangeRead read = search(table).withLimit(2).newVectorRangeRead(closed(1, 9));
        VectorRangeRead.TopKResult results =
                read.searchTopK(new float[][] {{0, 0}, {3, 0}, {10, 0}});
        assertThat(results.results()).hasSize(3);
        assertThat(matches(results, 0).positions())
                .extracting(PrimaryKeySearchPosition::score)
                .containsExactly(0.5F, 0.2F);
        assertThat(matches(results, 2).positions()).isEmpty();
        assertThat(rows(table, read, results, 2)).isEmpty();
        VectorDistanceRange betweenFloats =
                closed(Math.nextUp(1.0), Math.nextDown((double) Math.nextUp(1F)));
        assertThat(top(table, betweenFloats, ORIGIN).positions()).isEmpty();
        assertThat(top(table, closed(1, 1), ORIGIN).positions()).hasSize(1);
        long snapshot = matches(results, 0).snapshotId();
        write(table, ioManager, GenericRow.ofKind(RowKind.DELETE, 1, vector(1, 0)), row(2, 6, 0));
        assertThat(rows(table, read, results, 0))
                .containsOnlyKeys(1, 2)
                .containsEntry(1, 0.5F)
                .containsEntry(2, 0.2F);
        assertThat(rows(table, read, results, 1)).containsEntry(2, 0.5F).containsEntry(1, 0.2F);
        assertThat(rows(table, read, read.searchTopK(ORIGIN), 0)).containsOnlyKeys(3);
        VectorRangeRead historical =
                search(table)
                        .withOption("scan.snapshot-id", String.valueOf(snapshot))
                        .withLimit(1)
                        .newVectorRangeRead(atLeast(1));
        assertThat(rows(table, historical, historical.searchTopK(ORIGIN), 0)).containsOnlyKeys(1);
    }

    @Test
    void historicalFiltersUseTheQuerySchema() throws Exception {
        FileStoreTable original =
                create(
                        schema("ivf-flat", "l2", 2)
                                .column("category", DataTypes.INT())
                                .column("region", DataTypes.INT())
                                .build());
        write(
                original,
                ioManager,
                GenericRow.of(1, vector(1, 0), 7, 9),
                GenericRow.of(2, vector(2, 0), 7, 9));
        long snapshot = original.latestSnapshot().get().id();
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.updateColumnPosition(SchemaChange.Move.last("category")),
                        SchemaChange.addColumn("extra", DataTypes.INT())),
                false);
        FileStoreTable table = getTableDefault();
        write(table, ioManager, GenericRow.of(3, vector(1, 0), 9, 7, 1));

        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        for (Predicate filter :
                Arrays.asList(
                        predicates.equal(table.rowType().getFieldIndex("category"), 7),
                        predicates.isNull(table.rowType().getFieldIndex("extra")))) {
            VectorRangeRead read =
                    search(table)
                            .withOption("scan.snapshot-id", String.valueOf(snapshot))
                            .withFilter(filter)
                            .withLimit(3)
                            .newVectorRangeRead(atMost(4));
            VectorRangeRead.TopKResult result = read.searchTopK(ORIGIN);
            assertThat(matches(result, 0).snapshotId()).isEqualTo(snapshot);
            assertThat(rows(table, read, result, 0)).containsOnlyKeys(1, 2);
        }
    }

    @Test
    void retainedTagSurvivesSnapshotExpiration() throws Exception {
        FileStoreTable table = create(schema("ivf-flat", "l2", 2).build());
        write(table, ioManager, row(1, 1, 0), row(2, 2, 0));
        long snapshot = table.latestSnapshot().get().id();
        table.createTag("keep", snapshot);
        write(table, ioManager, row(1, 10, 0), row(3, 1, 0));
        ((ExpireSnapshotsImpl) table.newExpireSnapshots()).expireUntil(1, snapshot + 1);
        assertThat(table.snapshotManager().earliestSnapshotId()).isGreaterThan(snapshot);

        Map<String, String> tag = Collections.singletonMap("scan.tag-name", "keep");
        FileStoreTable tagged = (FileStoreTable) table.copy(tag);
        for (VectorSearchBuilder builder :
                Arrays.asList(search(table).withOptions(tag), search(tagged))) {
            VectorRangeRead read =
                    builder.withOption("vector-index.search-mode", "fast")
                            .withLimit(2)
                            .newVectorRangeRead(atMost(4));
            VectorRangeRead.TopKResult result = read.searchTopK(ORIGIN);
            assertThat(matches(result, 0).snapshotId()).isEqualTo(snapshot);
            assertThat(rows(table, read, result, 0)).containsOnlyKeys(1, 2).containsEntry(1, 0.5F);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ivf-flat", "ivf-sq", "ivf-pq", "ivf-rq", "diskann"})
    void streamsBothQueriesFromOneNativeReader(String type) throws Exception {
        FileStoreTable table = create(schema(type, "l2", 2).build());
        write(table, ioManager, row(0, 0, 0), row(1, 1, 0), row(2, 2, 0), row(3, 3, 0));
        BucketVectorSearchSplit split = buckets(table).get(0);
        assertThat(split.payloadFiles()).hasSize(1);
        String payload = split.payloadFiles().get(0).fileName();
        VectorRangeRead read =
                search(table)
                        .withOption("vector-index.search-mode", "fast")
                        .newVectorRangeRead(atMost(100));
        VectorRangeRead.Task task = InstantiationUtil.clone(read.plan().get(0));
        List<SeekableInputStream> streams = new ArrayList<>();
        int[] counts = new int[2];
        read.searchBatch(
                task,
                new float[][] {{0, 0}, {1, 0}},
                (query, hits) -> {
                    // A raw fallback cannot pass this assertion. Both queries must share the open
                    // file.
                    List<SeekableInputStream> open =
                            TraceableFileIO.openInputStreams(
                                    path -> path.getName().equals(payload));
                    assertThat(open).hasSize(1);
                    streams.add(open.get(0));
                    counts[query] +=
                            rows(read.createBatchReader(task, hits, projection(table))).size();
                });
        assertThat(counts).containsExactly(4, 4);
        assertThat(streams).containsOnly(streams.get(0));
        assertThatThrownBy(
                        () ->
                                read.searchBatch(
                                        task,
                                        ORIGIN,
                                        (q, hits) -> {
                                            throw new IOException("stop");
                                        }))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("stop");
        assertThat(TraceableFileIO.openInputStreams(path -> path.getName().equals(payload)))
                .isEmpty();
    }

    @Test
    void smallerDistanceWinsWhenScoresRoundToOne() throws Exception {
        FileStoreTable table = create(schema("ivf-flat", "l2", 2).build());
        write(table, ioManager, row(0, 0.0002F, 0), row(1, 0.0001F, 0), row(2, 0.0001F, 0));
        VectorRangeRead read = search(table).withLimit(1).newVectorRangeRead(atMost(1));
        assertThat(rows(table, read, read.searchTopK(ORIGIN), 0))
                .containsOnlyKeys(1)
                .containsEntry(1, 1F);
        assertThat(top(table, atMost(2E-8), ORIGIN).positions())
                .extracting(PrimaryKeySearchPosition::rowPosition)
                .containsExactly(1L, 2L);
    }

    @Test
    void mixedCoverageAcrossPartitionsAndBuckets() throws Exception {
        Schema schema =
                schema("ivf-flat", "l2", 2)
                        .column("pt", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pt", "id")
                        .option("bucket", "2")
                        .option("global-index.thread-num", "1")
                        .build();
        schema.options().remove(INDEX);
        FileStoreTable original = create(schema);
        write(
                original,
                ioManager,
                GenericRow.of(1, vector(1, 0), 0),
                GenericRow.of(4, vector(4, 0), 0));
        FileStoreTable rewrite =
                (FileStoreTable)
                        original.copy(
                                Collections.singletonMap(
                                        CoreOptions.COMPACTION_FORCE_REWRITE_ALL_FILES.key(),
                                        "true"));
        for (int bucket = 0; bucket < 2; bucket++) {
            compact(rewrite, BinaryRow.singleColumn(0), bucket, ioManager, true);
        }
        FileStoreTable table = enableIndex();
        write(
                table,
                ioManager,
                GenericRow.of(0, vector(0, 0), 1),
                GenericRow.of(2, vector(2, 0), 1),
                GenericRow.of(3, vector(3, 0), 1),
                GenericRow.of(5, vector(5, 0), 2));
        List<BucketVectorSearchSplit> splits = buckets(table);
        assertThat(splits).hasSizeGreaterThanOrEqualTo(4);
        assertThat(splits).extracting(split -> split.dataSplit().bucket()).containsOnly(0, 1);
        assertThat(splits.stream().filter(split -> !split.payloadFiles().isEmpty()).count())
                .isEqualTo(3);

        float[][] queries = {{0, 0}, {5, 0}};
        for (String mode : new String[] {"fast", "detail", "full"}) {
            VectorRangeRead read =
                    search(table)
                            .withOption("vector-index.search-mode", mode)
                            .withLimit(2)
                            .newVectorRangeRead(closed(1, 25));
            VectorRangeRead.TopKResult results = read.searchTopK(queries);
            assertThat(rows(table, read, results, 0))
                    .containsOnlyKeys("fast".equals(mode) ? 2 : 1, "fast".equals(mode) ? 3 : 2);
            assertThat(rows(table, read, results, 1))
                    .containsOnlyKeys("fast".equals(mode) ? 2 : 4, 3);
        }
        VectorRangeRead all = search(table).newVectorRangeRead(atLeast(0));
        List<Integer> ids = new ArrayList<>();
        List<VectorRangeRead.Task> tasks = all.plan();
        assertThat(tasks).hasSameSizeAs(splits);
        for (VectorRangeRead.Task task : tasks) {
            all.searchBatch(
                    task,
                    ORIGIN,
                    (q, chunk) ->
                            ids.addAll(
                                    rows(all.createBatchReader(task, chunk, projection(table)))
                                            .keySet()));
        }
        assertThat(ids).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
        // Equal distances across partitions prefer the smaller partition before file order.
        VectorRangeRead tie = search(table).withLimit(1).newVectorRangeRead(closed(0.25, 0.25));
        assertThat(rows(table, tie, tie.searchTopK(new float[][] {{1.5F, 0}}), 0))
                .containsOnlyKeys(1);
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        VectorRangeRead filtered =
                search(table)
                        .withFilter(predicates.equal(2, 1))
                        .withFilter(predicates.greaterThan(0, 0))
                        .withLimit(2)
                        .newVectorRangeRead(atLeast(0));
        assertThat(rows(table, filtered, filtered.searchTopK(ORIGIN), 0)).containsOnlyKeys(2, 3);
    }

    @Test
    void deletionAndScalarFilterPrecedeLimitOnPrunedFiles() throws Exception {
        FileStoreTable table =
                create(
                        schema("ivf-flat", "l2", 2)
                                .column("category", DataTypes.INT())
                                .option(
                                        CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(),
                                        "category")
                                .option(CoreOptions.TARGET_FILE_SIZE.key(), "1b")
                                .build());
        GenericRow[] data = new GenericRow[1005];
        for (int i = 0; i < data.length; i++) {
            data[i] = GenericRow.of(i, vector(i, 0), i > 1000 ? 1 : 0);
        }
        write(table, ioManager, data);
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        assertThat(buckets(table).get(0).dataSplit().dataFiles()).hasSizeGreaterThan(1);
        write(
                table,
                ioManager,
                GenericRow.ofKind(RowKind.DELETE, 1001, vector(1001, 0), 1),
                GenericRow.of(1002, vector(3000, 0), 1));
        assertThat(buckets(table).get(0).dataSplit().deletionFiles()).isPresent();
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        VectorRangeRead read =
                search(table)
                        .withFilter(predicates.equal(2, 1))
                        .withOption("vector-index.search-mode", "fast")
                        .withLimit(1)
                        .newVectorRangeRead(atMost(2000000));
        assertThat(rows(table, read, read.searchTopK(ORIGIN), 0)).containsOnlyKeys(1003);
    }

    @Test
    void streamingPinsSnapshotAcrossChunksAndConcurrentCommit() throws Exception {
        Schema schema = schema("ivf-flat", "l2", 2).build();
        schema.options().remove(INDEX);
        FileStoreTable original = create(schema);
        GenericRow[] data = new GenericRow[BatchVectorRangeSearch.CHUNK_SIZE + 1];
        for (int i = 0; i < data.length; i++) {
            data[i] = row(i, 1, 0);
        }
        write(original, ioManager, data);
        write(original, ioManager, row(data.length, 1, 0));
        compact(original, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        FileStoreTable table = enableIndex();
        VectorRangeRead read = search(table).newVectorRangeRead(closed(1, 1));
        List<Integer> sizes = new ArrayList<>();
        read.searchBatch(
                read.plan().get(0),
                ORIGIN,
                (q, result) -> sizes.add(((PrimaryKeyScoredResult) result).positions().size()));
        assertThat(sizes).containsExactly(BatchVectorRangeSearch.CHUNK_SIZE, 2);
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        long snapshot = table.latestSnapshot().get().id();
        AtomicInteger chunks = new AtomicInteger();
        List<Integer> ids = new ArrayList<>();
        VectorRangeRead.Task task = read.plan().get(0);
        read.searchBatch(
                task,
                ORIGIN,
                (q, chunk) -> {
                    PrimaryKeyScoredResult result = (PrimaryKeyScoredResult) chunk;
                    assertThat(result.positions())
                            .hasSizeLessThanOrEqualTo(BatchVectorRangeSearch.CHUNK_SIZE);
                    assertThat(result.snapshotId()).isEqualTo(snapshot);
                    if (chunks.getAndIncrement() == 0) {
                        CompletableFuture.runAsync(
                                        () -> {
                                            try {
                                                write(
                                                        table,
                                                        ioManager,
                                                        row(0, 4, 0),
                                                        row(data.length, 4, 0));
                                            } catch (Exception e) {
                                                throw new RuntimeException(e);
                                            }
                                        })
                                .join();
                    }
                    ids.addAll(
                            rows(read.createBatchReader(task, chunk, projection(table))).keySet());
                });
        assertThat(chunks.get()).isGreaterThan(1);
        assertThat(ids).hasSize(data.length + 1).doesNotHaveDuplicates();
        assertThat(table.latestSnapshot().get().id()).isGreaterThan(snapshot);
    }

    @Test
    void batchReadsRequirePositionsFromThePlannedSnapshot() throws Exception {
        FileStoreTable table = create(schema("ivf-flat", "l2", 2).build());
        write(table, ioManager, row(1, 1, 0));
        VectorRangeRead read = search(table).newVectorRangeRead(atMost(1));
        VectorRangeRead.Task original = read.plan().get(0);
        write(table, ioManager, row(1, 3, 0));
        VectorRangeRead.Task current = read.plan().get(0);
        List<Integer> ids = new ArrayList<>();
        read.searchBatch(
                original,
                ORIGIN,
                (q, chunk) -> {
                    assertThatThrownBy(
                                    () -> read.createBatchReader(current, chunk, projection(table)))
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("same snapshot");
                    ids.addAll(
                            rows(read.createBatchReader(original, chunk, projection(table)))
                                    .keySet());
                });
        assertThat(ids).containsExactly(1);
    }

    @Test
    void invalidQueriesAndUnsupportedOptionsFailEvenOnEmptyInput() throws Exception {
        FileStoreTable table = create(schema("ivf-flat", "l2", 2).build());
        assertThatThrownBy(() -> search(table).withLimit(0).newVectorRangeRead(atMost(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("positive");
        assertThatThrownBy(() -> search(table).withVector(ORIGIN[0]).newVectorRangeRead(atMost(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("searchBatch");
        assertThatThrownBy(
                        () ->
                                search(table)
                                        .withOption("incremental-between", "1,2")
                                        .newVectorRangeRead(atMost(1)))
                .isInstanceOf(IllegalArgumentException.class);
        VectorRangeRead read = search(table).withLimit(1).newVectorRangeRead(atMost(1));
        assertThatThrownBy(() -> read.searchTopK(new float[][] {}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> read.searchTopK(new float[][] {{0, 0}, {0}}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> read.searchTopK(new float[][] {{Float.NaN, 0}}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> search(table).newVectorRangeRead(atMost(1)).searchTopK(ORIGIN))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(
                        () ->
                                search(table)
                                        .withOption("ivf.refine_factor", "2")
                                        .withLimit(1)
                                        .newVectorRangeRead(atMost(1))
                                        .searchTopK(ORIGIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("reranking");
        VectorRangeRead.TopKResult empty = read.searchTopK(new float[][] {{0, 0}, {1, 0}});
        assertThat(empty.snapshot()).isNull();
        assertThat(empty.results()).hasSize(2);
        assertThat(matches(empty, 0).positions()).isEmpty();
        assertThat(rows(table, read, empty, 1)).isEmpty();
        VectorRangeRead uncapped = search(table).newVectorRangeRead(atMost(1));
        assertThat(uncapped.plan()).isEmpty();
        write(table, ioManager, row(1, 1, 0));
        VectorRangeRead.Task task = uncapped.plan().get(0);
        assertThatThrownBy(() -> read.searchBatch(task, ORIGIN, (q, chunk) -> {}))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> uncapped.searchBatch(task, ORIGIN, (q, ids, scores) -> {}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("global row IDs");
    }

    @Test
    void requiresConfiguredPrimaryKeyVectorColumn() throws Exception {
        Schema schema = schema("ivf-flat", "l2", 2).build();
        schema.options().remove(INDEX);
        FileStoreTable table = create(schema);
        assertThatThrownBy(() -> search(table).newVectorRangeRead(atMost(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("configured vector index");
    }

    private FileStoreTable enableIndex() throws Exception {
        catalog.alterTable(
                identifier(),
                Collections.singletonList(SchemaChange.setOption(INDEX, "embedding")),
                false);
        return getTableDefault();
    }

    private FileStoreTable createUnindexedPair(String metric, float[] first, float[] second)
            throws Exception {
        Schema schema = schema("ivf-flat", metric, first.length).build();
        schema.options().remove(INDEX);
        FileStoreTable original = create(schema);
        write(original, ioManager, row(1, first));
        write(original, ioManager, row(2, second));
        compact(original, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        FileStoreTable table = enableIndex();
        assertThat(buckets(table).get(0).payloadFiles()).isEmpty();
        return table;
    }

    @Test
    void finiteStoredCosineVectorWithOverflowingNormMatchesIvfFlat() throws Exception {
        FileStoreTable table =
                createUnindexedPair("cosine", new float[] {1E20F, 0}, new float[] {1, 0});
        assertCosineOverflow(table, "detail");
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        assertThat(buckets(table).get(0).payloadFiles()).hasSize(1);
        assertCosineOverflow(table, "fast");
    }

    private static void assertCosineOverflow(FileStoreTable table, String mode) throws IOException {
        float[][] query = {{1, 0}};
        VectorSearchBuilder builder =
                search(table).withOption("vector-index.search-mode", mode).withLimit(2);
        VectorRangeRead exact = builder.newVectorRangeRead(closed(1, 1));
        assertThat(rows(table, exact, exact.searchTopK(query), 0))
                .containsOnlyKeys(1)
                .containsEntry(1, 0F);
        VectorRangeRead below = builder.newVectorRangeRead(atMost(Math.nextDown(1.0)));
        assertThat(rows(table, below, below.searchTopK(query), 0))
                .containsOnlyKeys(2)
                .containsEntry(2, 1F);
        assertThatThrownBy(() -> exact.searchTopK(new float[][] {{1E20F, 0}}))
                .isInstanceOf(IOException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"l2", "inner_product", "cosine"})
    void rawAndIvfFlatAgreeAtFloatBoundaries(String metric) throws Exception {
        float[] query;
        float[] stored;
        double bound;
        if ("l2".equals(metric)) {
            query = new float[8];
            stored = new float[] {1, 0.0002F, 0.0002F, 0.0002F, 0.0002F, 0.0002F, 0.0002F, 0.0002F};
            bound = 1;
        } else if ("inner_product".equals(metric)) {
            query = new float[] {1, 1, 1, 1, 1, 1, 1, 1};
            stored = new float[] {1, 1E-8F, 0, 0, -1, 0, 0, 0};
            bound = -1E-8F;
        } else {
            query = new float[] {1, 0};
            stored = new float[] {1, 1};
            // Float normalization followed by a second norm gives 0.29289317.
            // Dividing the original dot product by the norms gives 0.29289323.
            bound = 0.29289317F;
        }
        FileStoreTable table = createUnindexedPair(metric, stored, query);
        assertThat(buckets(table).get(0).dataSplit().dataFiles())
                .allMatch(PrimaryKeyIndexSourcePolicy::shouldRead);
        float[][] queries = {query};
        assertThat(top(table, atLeast(-100), queries).positions()).hasSize(2);
        VectorRangeRead fast =
                search(table)
                        .withOption("vector-index.search-mode", "fast")
                        .withLimit(2)
                        .newVectorRangeRead(atLeast(-100));
        assertThat(matches(fast.searchTopK(queries), 0).positions()).isEmpty();
        if ("cosine".equals(metric)) {
            assertThat(top(table, closed(bound, bound), queries).positions()).hasSize(1);
        } else if ("inner_product".equals(metric)) {
            assertThat(top(table, closed(-8, -8), queries).positions())
                    .extracting(PrimaryKeySearchPosition::score)
                    .containsExactly(8F);
        }
        List<VectorDistanceRange> ranges = new ArrayList<>();
        for (double endpoint :
                new double[] {bound, 0, 0.2, 1, Math.nextUp(1F), Math.nextUp(Math.nextUp(1F))}) {
            ranges.add(atMost(Math.nextDown(endpoint)));
            ranges.add(closed(endpoint, endpoint));
            ranges.add(atLeast(Math.nextUp(endpoint)));
        }
        List<List<Long>> raw = positions(table, queries, ranges);
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        assertThat(buckets(table).get(0).payloadFiles()).hasSize(1);
        assertThat(positions(table, queries, ranges)).isEqualTo(raw);
    }

    private static List<List<Long>> positions(
            FileStoreTable table, float[][] queries, List<VectorDistanceRange> ranges)
            throws IOException {
        List<List<Long>> results = new ArrayList<>();
        for (VectorDistanceRange range : ranges) {
            results.add(
                    top(table, range, queries).positions().stream()
                            .map(PrimaryKeySearchPosition::rowPosition)
                            .collect(Collectors.toList()));
        }
        return results;
    }
}
