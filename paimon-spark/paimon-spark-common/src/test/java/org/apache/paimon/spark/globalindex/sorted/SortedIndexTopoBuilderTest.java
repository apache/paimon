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

package org.apache.paimon.spark.globalindex.sorted;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.bitmap.MultiValueGlobalIndexer;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.spark.globalindex.sorted.SortedIndexTopoBuilder.BuildTaskLookup;
import org.apache.paimon.spark.globalindex.sorted.SortedIndexTopoBuilder.SortedBuildTask;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.plans.logical.RepartitionByExpression;
import org.apache.spark.sql.catalyst.plans.logical.Sort;
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning;
import org.apache.spark.sql.functions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SortedIndexTopoBuilder}. */
public class SortedIndexTopoBuilderTest {

    @TempDir java.nio.file.Path tempDir;

    private static final String TASK_ID = "task_id";
    private static final String INDEX_KEY = "index_key";

    @Test
    void testExtractRowArrayMultivalueKeys() {
        RowType elementType =
                RowType.of(
                        new DataField(1, "ts", DataTypes.TIMESTAMP(9)),
                        new DataField(2, "k", DataTypes.STRING()),
                        new DataField(3, "extra", DataTypes.ARRAY(DataTypes.INT())));
        DataField items = new DataField(0, "items", DataTypes.ARRAY(elementType));
        Options options = new Options();
        options.set("fields.items.index-options", "{\"fields\":\"ts,k\"}");
        GlobalIndexKeyExtractor baseExtractor =
                new MultiValueGlobalIndexer(items, options).keyExtractor();
        AtomicInteger extractCalls = new AtomicInteger();
        GlobalIndexKeyExtractor countingExtractor =
                new GlobalIndexKeyExtractor() {
                    @Override
                    public boolean localSort() {
                        return baseExtractor.localSort();
                    }

                    @Override
                    public org.apache.paimon.types.DataType keyType() {
                        return baseExtractor.keyType();
                    }

                    @Override
                    public void extract(Object sourceValue, KeyConsumer consumer)
                            throws java.io.IOException {
                        extractCalls.incrementAndGet();
                        baseExtractor.extract(sourceValue, consumer);
                    }
                };

        RowType readType = RowType.of(items, SpecialFields.ROW_ID);
        List<InternalRow> input =
                Arrays.asList(
                        GenericRow.of(
                                new GenericArray(
                                        new Object[] {
                                            GenericRow.of(
                                                    Timestamp.fromEpochMillis(0L, 100),
                                                    BinaryString.fromString("alpha"),
                                                    new GenericArray(new int[] {1})),
                                            null,
                                            GenericRow.of(
                                                    Timestamp.fromEpochMillis(0L, 200),
                                                    BinaryString.fromString("beta"),
                                                    null)
                                        }),
                                0L),
                        GenericRow.of(null, 1L),
                        GenericRow.of(new GenericArray(new Object[0]), 2L),
                        GenericRow.of(
                                new GenericArray(new Object[] {GenericRow.of(null, null, null)}),
                                3L));

        Iterator<Row> extracted =
                SortedIndexTopoBuilder.extractInternalRowKeys(
                        input.iterator(), readType, items, 2L, countingExtractor);

        // Consuming the first element's keys must not eagerly extract later elements of the row.
        assertThat(extracted.hasNext()).isTrue();
        Row first = extracted.next();
        assertThat(extractCalls.get()).isEqualTo(1);
        Row second = extracted.next();
        assertThat(extractCalls.get()).isEqualTo(1);

        List<Row> rows = new ArrayList<>();
        rows.add(first);
        rows.add(second);
        extracted.forEachRemaining(rows::add);

        assertThat(rows).hasSize(7);
        KeySerializer tsSerializer = KeySerializer.create(DataTypes.TIMESTAMP(9));

        byte[] key0 = (byte[]) rows.get(0).get(1);
        assertThat(rows.get(0).getLong(0)).isEqualTo(0L);
        assertThat(rows.get(0).getLong(2)).isEqualTo(0L);
        assertThat(ByteBuffer.wrap(key0, 0, Integer.BYTES).getInt()).isEqualTo(1);
        assertThat(
                        tsSerializer.deserialize(
                                MemorySlice.wrap(key0)
                                        .slice(Integer.BYTES, key0.length - Integer.BYTES)))
                .isEqualTo(Timestamp.fromEpochMillis(0L, 100));

        assertThat((byte[]) rows.get(1).get(1))
                .isEqualTo(
                        ByteBuffer.allocate(Integer.BYTES + 5)
                                .putInt(2)
                                .put("alpha".getBytes(StandardCharsets.UTF_8))
                                .array());

        byte[] key2 = (byte[]) rows.get(2).get(1);
        assertThat(ByteBuffer.wrap(key2, 0, Integer.BYTES).getInt()).isEqualTo(1);
        assertThat(
                        tsSerializer.deserialize(
                                MemorySlice.wrap(key2)
                                        .slice(Integer.BYTES, key2.length - Integer.BYTES)))
                .isEqualTo(Timestamp.fromEpochMillis(0L, 200));

        assertThat((byte[]) rows.get(3).get(1))
                .isEqualTo(
                        ByteBuffer.allocate(Integer.BYTES + 4)
                                .putInt(2)
                                .put("beta".getBytes(StandardCharsets.UTF_8))
                                .array());

        // Null array, empty array, and all-null selected fields each preserve a null placeholder.
        assertThat(rows.get(4).getLong(0)).isEqualTo(0L);
        assertThat(rows.get(4).isNullAt(1)).isTrue();
        assertThat(rows.get(4).getLong(2)).isEqualTo(1L);
        assertThat(rows.get(5).getLong(0)).isEqualTo(1L);
        assertThat(rows.get(5).isNullAt(1)).isTrue();
        assertThat(rows.get(5).getLong(2)).isEqualTo(2L);
        assertThat(rows.get(6).getLong(0)).isEqualTo(1L);
        assertThat(rows.get(6).isNullAt(1)).isTrue();
        assertThat(rows.get(6).getLong(2)).isEqualTo(3L);
    }

    @Test
    void testBuildTopologyAcrossPartitions() {
        SparkSession spark =
                SparkSession.builder()
                        .master("local[1]")
                        .appName("sorted-index-topology-test")
                        .config("spark.ui.enabled", "false")
                        .getOrCreate();
        try {
            Dataset<Row> input = taskInput(spark, 0);

            Dataset<Row> topology =
                    SortedIndexTopoBuilder.sortBuildTaskInput(input, 3, TASK_ID, INDEX_KEY, false);

            assertThat(topology.queryExecution().logical()).isInstanceOf(Sort.class);
            Sort sort = (Sort) topology.queryExecution().logical();
            assertThat(sort.global()).isFalse();
            assertThat(sort.order().size()).isEqualTo(3);
            assertThat(sort.child()).isInstanceOf(RepartitionByExpression.class);

            RepartitionByExpression repartition = (RepartitionByExpression) sort.child();
            assertThat(repartition.numPartitions()).isEqualTo(3);
            assertThat(repartition.shuffle()).isTrue();
            assertThat(repartition.partitioning()).isInstanceOf(RangePartitioning.class);
            assertThat(repartition.partitionExpressions().size()).isEqualTo(3);
            assertThat(topology.queryExecution().executedPlan().toString())
                    .contains("rangepartitioning");
        } finally {
            spark.stop();
            SparkSession.clearActiveSession();
            SparkSession.clearDefaultSession();
        }
    }

    @Test
    void testBuildTaskLookupForDisjointRanges() {
        List<SortedBuildTask> tasks =
                Arrays.asList(
                        new SortedBuildTask(0, new Range(9, 10), new byte[0]),
                        new SortedBuildTask(1, new Range(0, 6), new byte[0]),
                        new SortedBuildTask(2, new Range(11, 11), new byte[0]));
        BuildTaskLookup lookup = BuildTaskLookup.create(tasks);
        assertThat(lookup).isNotNull();
        assertThat(lookup.call(0L)).isEqualTo(1L);
        assertThat(lookup.call(6L)).isEqualTo(1L);
        assertThat(lookup.call(9L)).isEqualTo(0L);
        assertThat(lookup.call(10L)).isEqualTo(0L);
        assertThat(lookup.call(11L)).isEqualTo(2L);
        assertThatThrownBy(() -> lookup.call(8L)).isInstanceOf(IllegalStateException.class);
        assertThat(
                        BuildTaskLookup.create(
                                Arrays.asList(
                                        tasks.get(1),
                                        new SortedBuildTask(3, new Range(6, 7), new byte[0]))))
                .isNull();
    }

    @Test
    void testCalculateParallelismByTotalRowsInsteadOfRangeCount() {
        List<SortedBuildTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            tasks.add(new SortedBuildTask(i, new Range(i * 10L, i * 10L + 9), new byte[0]));
        }

        assertThat(SortedIndexTopoBuilder.calculateParallelism(tasks, 1000L, 4096)).isEqualTo(1);
    }

    @Test
    void testCalculateParallelismHonorsMaxParallelism() {
        List<SortedBuildTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            tasks.add(new SortedBuildTask(i, new Range(i * 1000L, i * 1000L + 999), new byte[0]));
        }

        assertThat(SortedIndexTopoBuilder.calculateParallelism(tasks, 1000L, 16)).isEqualTo(16);
    }

    @Test
    void testCalculateParallelismKeepsSingleRangeBehavior() {
        List<SortedBuildTask> tasks = new ArrayList<>();
        tasks.add(new SortedBuildTask(0, new Range(0, 1499), new byte[0]));

        assertThat(SortedIndexTopoBuilder.calculateParallelism(tasks, 1000L, 16)).isEqualTo(1);
    }

    @Test
    void testPreserveDeletedIndexEntriesWhenRefreshHasEmptySplits() throws Exception {
        Path tablePath = new Path(tempDir.toUri());
        Options options = new Options();
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.FILE_FORMAT.key(), "avro")
                        .build();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath), schema);
        FileStoreTable table =
                FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);

        DataField field = new DataField(0, "id", DataTypes.INT());
        RowType readType = SpecialFields.rowTypeWithRowId(RowType.of(field));
        IndexFileMeta staleIndex =
                new IndexFileMeta("btree", "stale-index", 128L, 10L, (GlobalIndexMeta) null, null);
        IndexManifestEntry deletedEntry =
                new IndexManifestEntry(FileKind.DELETE, BinaryRow.EMPTY_ROW, 0, staleIndex);
        SortedGlobalIndexScanner scanner =
                new SortedGlobalIndexScanner(table, "btree", options) {
                    @Override
                    public Optional<ScanResult<DataSplit>> incrementalScan() {
                        return Optional.of(
                                new ScanResult<DataSplit>(
                                        1L,
                                        RowRangeIndex.create(
                                                Collections.singletonList(new Range(0, 9))),
                                        Collections.emptyList(),
                                        Collections.singletonList(deletedEntry)));
                    }
                };

        List<CommitMessage> messages =
                new SortedIndexTopoBuilder()
                        .buildIndex(
                                null,
                                null,
                                null,
                                table,
                                "btree",
                                readType,
                                field,
                                Collections.emptyList(),
                                options,
                                () -> scanner);

        assertThat(messages).hasSize(1);
        CommitMessageImpl commit = (CommitMessageImpl) messages.get(0);
        assertThat(commit.newFilesIncrement().deletedIndexFiles()).containsExactly(staleIndex);
    }

    private static Dataset<Row> taskInput(SparkSession spark, long taskId) {
        return spark.range(1)
                .select(
                        functions.lit(taskId).cast("long").alias(TASK_ID),
                        functions.lit(taskId).alias(INDEX_KEY),
                        functions.col("id").alias(SpecialFields.ROW_ID.name()));
    }
}
