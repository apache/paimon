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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.testvector.TestVectorGlobalIndexerFactory;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** End-to-end tests for bucket-local primary-key vector search. */
class PrimaryKeyVectorSearchTest extends TableTestBase {

    @Override
    protected Schema schemaDefault() {
        return vectorSchema("deduplicate", true);
    }

    @ParameterizedTest
    @ValueSource(strings = {"legacy", "index-column", "index-columns"})
    void testTypedConfigurationReachesWritesAndRawFallback(String declaration) throws Exception {
        Schema base = schemaDefault();
        Map<String, String> options = new HashMap<>(base.options());
        options.put("vector-index.search-mode", "full");
        String type = TestVectorGlobalIndexerFactory.IDENTIFIER;
        options.remove("global-index." + type + ".index-columns");
        options.remove("fields.embedding.index-options");
        if (declaration.equals("legacy")) {
            options.put("pk-vector.index.columns", "embedding");
            options.put("fields.embedding.pk-vector.index.type", type);
            options.put("fields.embedding.pk-vector.index.options", "{\"metric\":\"l2\"}");
        } else {
            options.put("global-index." + type + "." + declaration, "embedding");
            options.put("fields.embedding.index-options", "{\"metric\":\"l2\"}");
        }
        catalog.createTable(
                identifier(),
                new Schema(
                        base.fields(),
                        base.partitionKeys(),
                        base.primaryKeys(),
                        options,
                        base.comment()),
                false);
        FileStoreTable table = getTableDefault();
        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {3, 0})),
                GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {1, 0})),
                GenericRow.of(3, BinaryVector.fromPrimitiveArray(new float[] {2, 0})));

        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1);
        PrimaryKeyVectorScan.Plan indexed =
                (PrimaryKeyVectorScan.Plan) builder.newVectorScan().scan();
        List<Split> dataSplits = new ArrayList<>();
        for (VectorSearchSplit split : indexed.splits()) {
            BucketVectorSearchSplit bucket = (BucketVectorSearchSplit) split;
            assertThat(bucket.payloadFiles()).isNotEmpty();
            assertThat(bucket.payloadFiles()).allMatch(payload -> payload.indexType().equals(type));
            dataSplits.add(bucket.dataSplit());
        }
        assertThat(readIds(table, builder.newVectorRead().read(indexed))).containsExactly(2);

        PrimaryKeyVectorScan.Plan raw =
                PrimaryKeyVectorScan.plan(
                        indexed.snapshotId(), dataSplits, Collections.emptyList());
        GlobalIndexResult rawResult = builder.newVectorRead().read(raw);
        assertThat(readIds(table, rawResult)).containsExactly(2);
        assertThat(((PrimaryKeyVectorResult) rawResult).splits().get(0).scores())
                .containsExactly(0.5F);
        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVectors(new float[][] {{0, 0}, {4, 0}})
                        .withLimit(1)
                        .newBatchVectorRead()
                        .readBatch(raw);
        assertThat(readIds(table, batch.get(0))).containsExactly(2);
        assertThat(readIds(table, batch.get(1))).containsExactly(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFastModeSkipsUnindexedDataAndDeletionFiles(boolean filtered) throws Exception {
        createTableDefault();
        FileStoreTable table =
                getTableDefault()
                        .copy(Collections.singletonMap("vector-index.search-mode", "fast"));
        write(table, ioManager, GenericRow.of(1, vector(0, 0)), GenericRow.of(2, vector(1, 0)));
        VectorScan scan =
                table.newVectorSearchBuilder().withVectorColumn("embedding").newVectorScan();
        BucketVectorSearchSplit first = (BucketVectorSearchSplit) scan.scan().splits().get(0);
        DataFileMeta unindexed = first.dataSplit().dataFiles().get(0);

        // Updating id 1 leaves a DV on the first file. Keep only the new level's ANN segment.
        write(table, ioManager, GenericRow.of(1, vector(2, 0)), GenericRow.of(3, vector(3, 0)));
        BucketVectorSearchSplit bucket = (BucketVectorSearchSplit) scan.scan().splits().get(0);
        DataSplit data = bucket.dataSplit();
        List<IndexFileMeta> payloads = new ArrayList<>(bucket.payloadFiles());
        payloads.removeAll(first.payloadFiles());
        assertThat(payloads).hasSize(1);
        int fileIndex = data.dataFiles().indexOf(unindexed);
        DeletionFile dv = data.deletionFiles().get().get(fileIndex);
        PrimaryKeyVectorScan.Plan plan =
                new PrimaryKeyVectorScan.Plan(
                        data.snapshotId(),
                        Collections.singletonList(new BucketVectorSearchSplit(data, payloads)));

        FileIO fileIO = spy(table.fileIO());
        FileStoreTable tracked =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema());
        VectorSearchBuilder builder =
                tracked.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1);
        if (filtered) {
            builder.withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2));
        }
        // The closest live row (id 2) is unindexed. The filter also excludes indexed id 1.
        GlobalIndexResult result = builder.newVectorRead().read(plan);
        assertThat(readIds(table, result)).containsExactly(filtered ? 3 : 1);
        verify(fileIO, never()).newInputStream(new Path(data.bucketPath(), unindexed.fileName()));
        verify(fileIO, never()).newInputStream(new Path(dv.path()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testPruneFilesWithoutLiveRowsBeforeExactSearchAndResidualFiltering(String mode)
            throws Exception {
        createTableDefault();
        FileStoreTable table =
                getTableDefault().copy(Collections.singletonMap("vector-index.search-mode", mode));
        write(table, ioManager, GenericRow.of(1, vector(0, 0)), GenericRow.of(2, vector(2, 0)));
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(2);
        BucketVectorSearchSplit bucket =
                (BucketVectorSearchSplit) builder.newVectorScan().scan().splits().get(0);
        DataSplit source = bucket.dataSplit();

        // Only retainedFile, retainedDv and rangePrunedDv exist on disk. Any attempt to open
        // fullyDeletedFile, fullyDeletedDv or rangePrunedFile should fail the test.
        DataFileMeta retainedFile = source.dataFiles().get(0);
        DataFileMeta fullyDeletedFile = retainedFile.rename("fully-deleted.parquet");
        DataFileMeta rangePrunedFile = retainedFile.rename("range-pruned.parquet");

        DeletionFile retainedDv = deleteFirstRow(table, "retained.dv");
        DeletionFile fullyDeletedDv =
                new DeletionFile("fully-deleted.dv", 0, 0, fullyDeletedFile.rowCount());
        DeletionFile rangePrunedDv = deleteFirstRow(table, "range-pruned.dv");

        DataSplit data =
                DataSplit.builder()
                        .withSnapshot(source.snapshotId())
                        .withPartition(source.partition())
                        .withBucket(source.bucket())
                        .withBucketPath(source.bucketPath())
                        .withDataFiles(
                                Arrays.asList(retainedFile, fullyDeletedFile, rangePrunedFile))
                        .withDataDeletionFiles(
                                Arrays.asList(retainedDv, fullyDeletedDv, rangePrunedDv))
                        .build();
        // The range [0, 0] selects only the deleted row in rangePrunedFile.
        BucketVectorSearchSplit raw =
                new BucketVectorSearchSplit(
                        data,
                        Collections.emptyList(),
                        Collections.singletonMap(
                                rangePrunedFile.fileName(),
                                Collections.singletonList(new Range(0, 0))));
        PrimaryKeyVectorScan.Plan plan =
                new PrimaryKeyVectorScan.Plan(source.snapshotId(), Collections.singletonList(raw));

        PrimaryKeyVectorResult result =
                (PrimaryKeyVectorResult)
                        builder.withFilter(
                                        new PredicateBuilder(table.rowType()).greaterOrEqual(0, 1))
                                .newVectorRead()
                                .read(plan);
        assertThat(result.positions())
                .extracting(PrimaryKeySearchPosition::rowPosition)
                .containsExactly(1L);
        assertThat(result.splits().get(0).dataSplit().deletionFiles().get())
                .containsExactly(retainedDv);
        assertThat(result.positions().get(0).score()).isEqualTo(0.2F);

        FileIO fileIO = spy(table.fileIO());
        FileStoreTable tracked =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema());
        List<GlobalIndexResult> batch =
                tracked.newBatchVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVectors(new float[][] {{0, 0}, {2, 0}})
                        .withLimit(2)
                        .newBatchVectorRead()
                        .readBatch(plan);
        assertThat(batch).hasSize(2);
        for (GlobalIndexResult matches : batch) {
            assertThat(((PrimaryKeyVectorResult) matches).positions())
                    .extracting(PrimaryKeySearchPosition::rowPosition)
                    .containsExactly(1L);
        }
        verify(fileIO).newInputStream(new Path(rangePrunedDv.path()));
        verify(fileIO).newInputStream(new Path(retainedDv.path()));
        assertThat(data.deletionFiles().get())
                .containsExactly(retainedDv, fullyDeletedDv, rangePrunedDv);
    }

    private DeletionFile deleteFirstRow(FileStoreTable table, String fileName) throws IOException {
        BitmapDeletionVector dv = new BitmapDeletionVector();
        dv.delete(0);
        Path path = new Path(warehouse, fileName);
        try (DataOutputStream out =
                new DataOutputStream(table.fileIO().newOutputStream(path, false))) {
            return new DeletionFile(path.toString(), 0, dv.serializeTo(out), null);
        }
    }

    private Schema vectorSchema(String mergeEngine, boolean deletionVectorsEnabled) {
        return vectorSchema(mergeEngine, deletionVectorsEnabled, false);
    }

    private Schema vectorSchema(
            String mergeEngine, boolean deletionVectorsEnabled, boolean reverseScore) {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.MERGE_ENGINE.key(), mergeEngine)
                        .option(
                                CoreOptions.DELETION_VECTORS_ENABLED.key(),
                                Boolean.toString(deletionVectorsEnabled))
                        .option(
                                "global-index."
                                        + TestVectorGlobalIndexerFactory.IDENTIFIER
                                        + ".index-columns",
                                "embedding")
                        .option("fields.embedding.index-options", "{\"metric\":\"l2\"}")
                        .option("test.vector.dimension", "2")
                        .option("test.vector.metric", "l2");
        if (reverseScore) {
            builder.option("test.vector.reverse-score", "true");
        }
        return builder.build();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testIndependentVectorIndexesSurviveReopenAndCompaction(int buildParallelism)
            throws Exception {
        catalog.createTable(
                identifier(), multipleVectorSchema(2, "l2", "l2", buildParallelism), false);
        FileStoreTable table = getTableDefault();
        write(
                table,
                ioManager,
                GenericRow.of(1, vector(1, 0), vector(9, 0)),
                GenericRow.of(2, vector(2, 0), vector(8, 0)));
        write(
                table,
                ioManager,
                GenericRow.of(3, vector(8, 0), vector(2, 0)),
                GenericRow.of(4, vector(9, 0), vector(1, 0)));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        assertMultipleVectorPayloads(table);

        // Identical algorithms and dimensions must not cause one field's payload to serve another.
        FileStoreTable reopened = getTableDefault();
        assertThat(searchIds(reopened, "image_embedding", new float[] {0, 0}, 1))
                .containsExactly(1);
        assertThat(searchIds(reopened, "text_embedding", new float[] {0, 0}, 1)).containsExactly(4);

        // A new writer restores both indexes before replacing their source files.
        write(
                reopened,
                ioManager,
                GenericRow.of(1, vector(10, 0), vector(0.5f, 0)),
                GenericRow.of(2, null, vector(7, 0)),
                GenericRow.of(3, vector(8, 0), null),
                GenericRow.ofKind(RowKind.DELETE, 4, vector(9, 0), vector(1, 0)));
        compact(reopened, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        assertMultipleVectorPayloads(reopened);

        FileStoreTable restored = getTableDefault();
        assertThat(searchIds(restored, "image_embedding", new float[] {0, 0}, 1))
                .containsExactly(3);
        assertThat(searchIds(restored, "text_embedding", new float[] {0, 0}, 1)).containsExactly(1);
        assertThat(searchIds(restored, "image_embedding", new float[] {0, 0}, 10))
                .containsExactlyInAnyOrder(1, 3);
        assertThat(searchIds(restored, "text_embedding", new float[] {0, 0}, 10))
                .containsExactlyInAnyOrder(1, 2);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testIndependentVectorIndexesWithDifferentDimensionsAndMetrics(int buildParallelism)
            throws Exception {
        catalog.createTable(
                identifier(), multipleVectorSchema(3, "l2", "cosine", buildParallelism), false);
        FileStoreTable table = getTableDefault();
        write(table, ioManager, GenericRow.of(1, vector(1, 0), vector(1, 1, 0)));
        write(table, ioManager, GenericRow.of(2, vector(2, 0), vector(10, 0, 0)));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        assertMultipleVectorPayloads(table);

        FileStoreTable reopened = getTableDefault();
        assertThat(searchIds(reopened, "image_embedding", new float[] {0, 0}, 1))
                .containsExactly(1);
        // Cosine ranks id 2 first, whereas L2 would rank id 1 first for this field.
        assertThat(searchIds(reopened, "text_embedding", new float[] {1, 0, 0}, 1))
                .containsExactly(2);

        List<GlobalIndexResult> results =
                reopened.newBatchVectorSearchBuilder()
                        .withVectorColumn("text_embedding")
                        .withVectors(new float[][] {{1, 0, 0}, {0, 1, 0}})
                        .withLimit(1)
                        .executeBatchLocal();
        assertThat(results).hasSize(2);
        assertThat(readIds(reopened, results.get(0))).containsExactly(2);
        assertThat(readIds(reopened, results.get(1))).containsExactly(1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testCompactionBackfillsAddedVectorIndexWithoutNewData(int buildParallelism)
            throws Exception {
        Schema schema = multipleVectorSchema(2, "l2", "l2", buildParallelism);
        schema.options()
                .put(
                        "global-index."
                                + TestVectorGlobalIndexerFactory.IDENTIFIER
                                + ".index-columns",
                        "image_embedding");
        catalog.createTable(identifier(), schema, false);
        FileStoreTable original = getTableDefault();
        write(original, ioManager, GenericRow.of(1, vector(1, 0), vector(9, 0)));
        write(original, ioManager, GenericRow.of(2, vector(9, 0), vector(1, 0)));
        compact(original, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        List<IndexFileMeta> originalPayloads = vectorPayloads(original);
        assertThat(originalPayloads).hasSize(1);
        assertThat(originalPayloads.get(0).globalIndexMeta().indexFieldId())
                .isEqualTo(original.rowType().getField("image_embedding").id());

        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.setOption(
                                "global-index."
                                        + TestVectorGlobalIndexerFactory.IDENTIFIER
                                        + ".index-columns",
                                "image_embedding,text_embedding")),
                false);
        FileStoreTable reopened = getTableDefault();
        assertThat(searchIds(reopened, "image_embedding", new float[] {0, 0}, 1))
                .containsExactly(1);
        assertThat(searchIds(reopened, "text_embedding", new float[] {0, 0}, 1)).isEmpty();

        // A fresh compactor must discover the coverage gap even without a data-file transition.
        BatchWriteBuilder writeBuilder = reopened.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.withIOManager(ioManager);
            write.compact(BinaryRow.EMPTY_ROW, 0, true);
            List<CommitMessage> messages = write.prepareCommit();
            assertThat(messages).hasSize(1);
            CommitMessageImpl message = (CommitMessageImpl) messages.get(0);
            assertThat(message.newFilesIncrement().newFiles()).isEmpty();
            assertThat(message.compactIncrement().compactBefore()).isEmpty();
            assertThat(message.compactIncrement().compactAfter()).isEmpty();
            assertThat(message.newFilesIncrement().newIndexFiles())
                    .extracting(payload -> payload.globalIndexMeta().indexFieldId())
                    .containsExactly(reopened.rowType().getField("text_embedding").id());
            assertThat(message.newFilesIncrement().deletedIndexFiles()).isEmpty();
            assertThat(message.compactIncrement().deletedIndexFiles()).isEmpty();
            commit.commit(messages);
        }

        FileStoreTable restored = getTableDefault();
        assertMultipleVectorPayloads(restored);
        List<IndexFileMeta> completedPayloads = vectorPayloads(restored);
        assertThat(completedPayloads)
                .extracting(IndexFileMeta::fileName)
                .contains(originalPayloads.get(0).fileName());
        assertThat(searchIds(restored, "image_embedding", new float[] {0, 0}, 1))
                .containsExactly(1);
        assertThat(searchIds(restored, "text_embedding", new float[] {0, 0}, 1)).containsExactly(2);

        compact(restored, BinaryRow.EMPTY_ROW, 0, ioManager, true);
        assertThat(vectorPayloads(getTableDefault()))
                .extracting(IndexFileMeta::fileName)
                .containsExactlyInAnyOrderElementsOf(
                        completedPayloads.stream().map(IndexFileMeta::fileName).collect(toList()));
    }

    private Schema multipleVectorSchema(
            int textDimension, String imageMetric, String textMetric, int buildParallelism) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("image_embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                .column("text_embedding", DataTypes.VECTOR(textDimension, DataTypes.FLOAT()))
                .primaryKey("id")
                .option(
                        CoreOptions.PK_INDEX_BUILD_PARALLELISM.key(),
                        String.valueOf(buildParallelism))
                .option(CoreOptions.BUCKET.key(), "1")
                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                .option(
                        "global-index."
                                + TestVectorGlobalIndexerFactory.IDENTIFIER
                                + ".index-columns",
                        "image_embedding,text_embedding")
                .option("fields.image_embedding.distance.metric", imageMetric)
                .option("fields.text_embedding.distance.metric", textMetric)
                .option("fields.image_embedding.vector-index.search-mode", "fast")
                .option("fields.text_embedding.vector-index.search-mode", "fast")
                .build();
    }

    private static BinaryVector vector(float... values) {
        return BinaryVector.fromPrimitiveArray(values);
    }

    private static void assertMultipleVectorPayloads(FileStoreTable table) {
        List<IndexFileMeta> payloads = vectorPayloads(table);
        assertThat(payloads)
                .extracting(payload -> payload.globalIndexMeta().indexFieldId())
                .containsExactlyInAnyOrder(
                        table.rowType().getField("image_embedding").id(),
                        table.rowType().getField("text_embedding").id());
        assertThat(payloads)
                .extracting(IndexFileMeta::indexType)
                .containsOnly(TestVectorGlobalIndexerFactory.IDENTIFIER);
        assertThat(payloads).extracting(IndexFileMeta::fileName).doesNotHaveDuplicates();
    }

    private static List<IndexFileMeta> vectorPayloads(FileStoreTable table) {
        return table.store()
                .newIndexFileHandler()
                .scanSourceIndexes(
                        table.store().snapshotManager().latestSnapshot(), BinaryRow.EMPTY_ROW, 0);
    }

    private static List<Integer> searchIds(
            FileStoreTable table, String field, float[] query, int limit) throws Exception {
        return readIds(
                table,
                table.newVectorSearchBuilder()
                        .withVectorColumn(field)
                        .withVector(query)
                        .withLimit(limit)
                        .executeLocal());
    }

    @Test
    void testRefineFactorReranksAnnCandidates() throws Exception {
        catalog.createTable(identifier(), vectorSchema("deduplicate", true, true), false);
        FileStoreTable table = getTableDefault();
        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {1, 0})),
                GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {2, 0})),
                GenericRow.of(3, BinaryVector.fromPrimitiveArray(new float[] {3, 0})));

        GlobalIndexResult approximate =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1)
                        .executeLocal();
        assertThat(readIds(table, approximate)).containsExactly(3);

        GlobalIndexResult refined =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1)
                        .withOption("refine_factor", "3")
                        .executeLocal();
        assertThat(readIds(table, refined)).containsExactly(1);

        GlobalIndexResult factorOne =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1)
                        .withOption("refine_factor", "1")
                        .executeLocal();
        assertThat(readIds(table, factorOne)).containsExactly(3);
        assertThat(((PrimaryKeyVectorResult) factorOne).splits().get(0).scores())
                .containsExactly(0.1F);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReadsIndexTypeFromSnapshotEntries(boolean refine) throws Exception {
        catalog.createTable(identifier(), vectorSchema("deduplicate", true, true), false);
        FileStoreTable table = getTableDefault();
        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {1, 0})),
                GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {2, 0})),
                GenericRow.of(3, BinaryVector.fromPrimitiveArray(new float[] {3, 0})));

        Map<String, String> options = new HashMap<>();
        options.put(
                "global-index." + TestVectorGlobalIndexerFactory.IDENTIFIER + ".index-columns", "");
        options.put("global-index.future-vector.index-columns", "embedding");
        // Query parameters must follow the persisted algorithm, including on the batch path.
        Map<String, String> searchOptions = new HashMap<>();
        searchOptions.put("future-vector.refine_factor", "invalid");
        if (refine) {
            searchOptions.put(TestVectorGlobalIndexerFactory.IDENTIFIER + ".refine_factor", "3");
        }
        FileStoreTable readTable = table.copy(options);

        GlobalIndexResult result =
                readTable
                        .newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1)
                        .withOptions(searchOptions)
                        .executeLocal();
        assertThat(readIds(table, result)).containsExactly(refine ? 1 : 3);

        List<GlobalIndexResult> batch =
                readTable
                        .newBatchVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVectors(new float[][] {{0, 0}})
                        .withLimit(1)
                        .withOptions(searchOptions)
                        .executeBatchLocal();
        assertThat(batch).hasSize(1);
        assertThat(readIds(table, batch.get(0))).containsExactly(refine ? 1 : 3);
    }

    @Test
    void testVectorSearchMaterializesPhysicalRows() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.withIOManager(ioManager);
            write.write(GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {3, 0})));
            write.write(GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {1, 0})));
            write.write(GenericRow.of(3, BinaryVector.fromPrimitiveArray(new float[] {2, 0})));
            commit.commit(write.prepareCommit());
        }

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(2)
                        .executeLocal();
        assertThat(result).isInstanceOf(GlobalIndexSplitResult.class);

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        assertThat(plan.splits()).allMatch(IndexedSplit.class::isInstance);
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).containsExactly(2, 3);
    }

    @Test
    void testBatchVectorSearchPreservesQueryOrder() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {0, 0})),
                GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {5, 0})),
                GenericRow.of(3, BinaryVector.fromPrimitiveArray(new float[] {10, 0})));

        List<GlobalIndexResult> results =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVectors(new float[][] {{0, 0}, {10, 0}})
                        .withLimit(1)
                        .withOption("refine_factor", "2")
                        .executeBatchLocal();

        assertThat(results).hasSize(2);
        assertThat(readIds(table, results.get(0))).containsExactly(1);
        assertThat(readIds(table, results.get(1))).containsExactly(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRerankDoesNotRereadDeletionVector(boolean batch) throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                ioManager,
                GenericRow.of(1, vector(1, 0)),
                GenericRow.of(2, vector(2, 0)),
                GenericRow.of(3, vector(3, 0)),
                GenericRow.of(4, vector(4, 0)));
        write(
                table,
                ioManager,
                GenericRow.ofKind(RowKind.DELETE, 2, vector(2, 0)),
                GenericRow.ofKind(RowKind.DELETE, 4, vector(4, 0)));

        FileIO fileIO = spy(table.fileIO());
        FileStoreTable tracked =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema());
        VectorScan.Plan plan =
                tracked.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .newVectorScan()
                        .scan();
        DataSplit source = ((BucketVectorSearchSplit) plan.splits().get(0)).dataSplit();
        DeletionFile dv = source.deletionFiles().get().get(0);
        List<GlobalIndexResult> results;
        if (batch) {
            results =
                    tracked.newBatchVectorSearchBuilder()
                            .withVectorColumn("embedding")
                            .withVectors(new float[][] {{0, 0}, {5, 0}})
                            .withLimit(1)
                            .withOption("refine_factor", "2")
                            .newBatchVectorRead()
                            .readBatch(plan);
        } else {
            results =
                    Collections.singletonList(
                            tracked.newVectorSearchBuilder()
                                    .withVectorColumn("embedding")
                                    .withVector(new float[] {0, 0})
                                    .withLimit(1)
                                    .withOption("refine_factor", "2")
                                    .newVectorRead()
                                    .read(plan));
        }

        // ANN filters positions 1 and 3 once. Only the final lookup still needs the DV.
        assertThat(results).hasSize(batch ? 2 : 1);
        for (int i = 0; i < results.size(); i++) {
            PrimaryKeyVectorResult result = (PrimaryKeyVectorResult) results.get(i);
            assertThat(result.positions().get(0).rowPosition()).isEqualTo(i == 0 ? 0 : 2);
            assertThat(result.positions().get(0).score()).isEqualTo(i == 0 ? 0.5f : 0.2f);
            assertThat(result.splits().get(0).dataSplit().deletionFiles().get())
                    .containsExactly(dv);
            assertThat(readIds(table, result)).containsExactly(i == 0 ? 1 : 3);
        }
        assertThat(source.deletionFiles().get().get(0)).isEqualTo(dv);
        verify(fileIO).newInputStream(new Path(dv.path()));
    }

    @Test
    void testEmptyVectorSearch() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1)
                        .executeLocal();

        assertThat(((GlobalIndexSplitResult) result).splits()).isEmpty();
    }

    @Test
    void testBatchBuilderSelectsPrimaryKeyVectorScan() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        VectorScan scan =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVectors(new float[][] {{0, 0}})
                        .withLimit(1)
                        .newVectorScan();

        assertThat(scan).isInstanceOf(PrimaryKeyVectorScan.class);
    }

    @Test
    void testVectorSearchUsesSortedIndexPreFilter() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("score", DataTypes.INT())
                        .column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "score")
                        .option(
                                "global-index."
                                        + TestVectorGlobalIndexerFactory.IDENTIFIER
                                        + ".index-columns",
                                "embedding")
                        .option("fields.embedding.index-options", "{\"metric\":\"l2\"}")
                        .option("test.vector.dimension", "2")
                        .option("test.vector.metric", "l2")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(
                table,
                ioManager,
                GenericRow.of(1, 0, BinaryVector.fromPrimitiveArray(new float[] {0, 0})),
                GenericRow.of(2, 1, BinaryVector.fromPrimitiveArray(new float[] {10, 0})),
                GenericRow.of(3, 1, BinaryVector.fromPrimitiveArray(new float[] {20, 0})));
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withFilter(new PredicateBuilder(table.rowType()).equal(1, 1))
                        .withLimit(1)
                        .executeLocal();

        assertThat(readIds(table, result)).containsExactly(2);

        GlobalIndexResult residualResult =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withFilter(new PredicateBuilder(table.rowType()).equal(0, 2))
                        .withLimit(1)
                        .executeLocal();

        assertThat(readIds(table, residualResult)).containsExactly(2);

        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        GlobalIndexResult indexedResidualResult =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withFilter(
                                PredicateBuilder.and(
                                        predicateBuilder.equal(1, 1), predicateBuilder.equal(0, 3)))
                        .withLimit(1)
                        .executeLocal();

        assertThat(readIds(table, indexedResidualResult)).containsExactly(3);
    }

    @Test
    void testFilteredVectorSearchWhenMultiFileLevelIsPruned() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("category", DataTypes.INT())
                        .column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.TARGET_FILE_SIZE.key(), "1b")
                        .option(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "category")
                        .option(
                                "global-index."
                                        + TestVectorGlobalIndexerFactory.IDENTIFIER
                                        + ".index-columns",
                                "embedding")
                        .option("fields.embedding.index-options", "{\"metric\":\"l2\"}")
                        .option("test.vector.dimension", "2")
                        .option("test.vector.metric", "l2")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        // Exceed the 1000-row rolling check so compaction rolls >= 2 data files in the same max
        // LSM level, covered by a single level ANN segment.
        int rowCount = 1005;
        GenericRow[] rows = new GenericRow[rowCount];
        for (int i = 1; i <= rowCount; i++) {
            int category = i >= rowCount - 1 ? 1 : 0;
            rows[i - 1] =
                    GenericRow.of(
                            i,
                            category,
                            BinaryVector.fromPrimitiveArray(new float[] {(float) i, 0}));
        }
        write(table, ioManager, rows);
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);

        // Verify precondition: one LSM level contains >= 2 data files covered by 1 ANN segment.
        PrimaryKeyVectorScan.Plan fullPlan =
                (PrimaryKeyVectorScan.Plan)
                        table.newVectorSearchBuilder()
                                .withVectorColumn("embedding")
                                .withVector(new float[] {0, 0})
                                .withLimit(1)
                                .newVectorScan()
                                .scan();
        BucketVectorSearchSplit fullBucket = (BucketVectorSearchSplit) fullPlan.splits().get(0);
        assertThat(fullBucket.dataSplit().dataFiles()).hasSizeGreaterThanOrEqualTo(2);
        assertThat(fullBucket.payloadFiles()).hasSize(1);

        // 1) Primary-key stats pruning keeps only the last file in the level (default FAST mode).
        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        PrimaryKeyVectorScan.Plan pkFilteredPlan =
                (PrimaryKeyVectorScan.Plan)
                        table.newVectorSearchBuilder()
                                .withVectorColumn("embedding")
                                .withVector(new float[] {0, 0})
                                .withFilter(predicateBuilder.equal(0, rowCount))
                                .withLimit(1)
                                .newVectorScan()
                                .scan();
        BucketVectorSearchSplit pkFilteredBucket =
                (BucketVectorSearchSplit) pkFilteredPlan.splits().get(0);
        assertThat(pkFilteredBucket.dataSplit().dataFiles().size())
                .isLessThan(fullBucket.dataSplit().dataFiles().size());
        GlobalIndexResult pkFiltered =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withFilter(predicateBuilder.equal(0, rowCount))
                        .withLimit(1)
                        .executeLocal();
        assertThat(readIds(table, pkFiltered)).containsExactly(rowCount);

        // 2) BTree scalar-index pruning drops earlier files and matches rows in the kept file.
        GlobalIndexResult btreeFiltered =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withFilter(predicateBuilder.equal(1, 1))
                        .withLimit(2)
                        .executeLocal();
        assertThat(readIds(table, btreeFiltered)).containsExactly(rowCount - 1, rowCount);

        // 3) Batch vector search also works on pruned multi-file levels.
        List<GlobalIndexResult> batchFiltered =
                table.newBatchVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVectors(new float[][] {{0, 0}, {2000, 0}})
                        .withFilter(predicateBuilder.equal(1, 1))
                        .withLimit(1)
                        .executeBatchLocal();
        assertThat(readIds(table, batchFiltered.get(0))).containsExactly(rowCount - 1);
        assertThat(readIds(table, batchFiltered.get(1))).containsExactly(rowCount);

        // 4) Deletion vector on the kept file still excludes deleted rows when earlier files are
        // pruned.
        write(
                table,
                ioManager,
                GenericRow.ofKind(
                        RowKind.DELETE,
                        rowCount - 1,
                        1,
                        BinaryVector.fromPrimitiveArray(new float[] {(float) (rowCount - 1), 0})));
        GlobalIndexResult afterDelete =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withFilter(predicateBuilder.equal(1, 1))
                        .withLimit(2)
                        .executeLocal();
        assertThat(readIds(table, afterDelete)).containsExactly(rowCount);
    }

    @Test
    void testFirstRowVectorSearch() throws Exception {
        catalog.createTable(identifier(), vectorSchema("first-row", false), false);
        FileStoreTable table = getTableDefault();

        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {3, 0})),
                GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {1, 0})));
        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {0.5f, 0})));

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1)
                        .executeLocal();
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).containsExactly(2);
    }

    @Test
    void testAggregationVectorSearch() throws Exception {
        catalog.createTable(identifier(), vectorSchema("aggregation", true), false);
        FileStoreTable table = getTableDefault();

        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {3, 0})),
                GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {1, 0})));
        write(
                table,
                ioManager,
                GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {0.5f, 0})));

        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVectorColumn("embedding")
                        .withVector(new float[] {0, 0})
                        .withLimit(1)
                        .executeLocal();
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).containsExactly(1);
    }

    private static List<Integer> readIds(FileStoreTable table, GlobalIndexResult result)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }
}
