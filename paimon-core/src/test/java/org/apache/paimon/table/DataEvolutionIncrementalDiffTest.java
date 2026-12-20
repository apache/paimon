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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.DataEvolutionNormalCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionRowIdReassigner;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.AudioFrameDescriptor;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.BlobViewStruct;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.VideoFrameDescriptor;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.metrics.Gauge;
import org.apache.paimon.metrics.MetricGroupImpl;
import org.apache.paimon.operation.FileStoreCommit;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.predicate.CastTransform;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FieldTransform;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.ScoreRecordIterator;
import org.apache.paimon.reader.ScoreRecordReader;
import org.apache.paimon.rest.TestHttpWebServer;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.SplitSerializer;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.tag.BatchReadTagCreator;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.UriReader;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual snapshot differences must preserve end-snapshot column and deletion dependencies. */
class DataEvolutionIncrementalDiffTest extends DataEvolutionTestBase {

    @Override
    @BeforeEach
    public void beforeEach() throws Catalog.DatabaseAlreadyExistException {
        database = "default";
        warehouse = new Path(tempPath.toUri());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(warehouse));
        catalog.createDatabase(database, true);
    }

    @Override
    protected Schema schemaDefault() {
        return schemaDefault(true);
    }

    private Schema schemaDefault(boolean deletionVectors) {
        return Schema.newBuilder()
                .column("f0", DataTypes.INT())
                .column("f1", DataTypes.STRING())
                .column("f2", DataTypes.STRING())
                .column("f3", DataTypes.BLOB())
                .option(CoreOptions.BUCKET.key(), "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(
                        CoreOptions.DELETION_VECTORS_ENABLED.key(),
                        Boolean.toString(deletionVectors))
                .option(CoreOptions.WRITE_ONLY.key(), "true")
                .option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b")
                .build();
    }

    @Test
    void testSnapshotAndImplicitTagDiffKeepDuplicatesAndNulls() throws Exception {
        FileStoreTable table = create();
        write(table, row(1, "old", null));
        table.createTag("before", 1);
        write(table, row(2, null, "new"), row(2, null, "new"));
        table.createTag("after", 2);
        assertThat(collect(diff(table, "1,2")))
                .containsExactly(row(2, null, "new"), row(2, null, "new"));
        Map<String, String> tags = Collections.singletonMap("incremental-between", "before,after");
        assertThat(collect(table.copy(tags).newReadBuilder()))
                .containsExactly(row(2, null, "new"), row(2, null, "new"));
        assertThat(collect(table.newReadBuilder())).hasSize(3);

        ReadBuilder builder =
                diff(table, "1,2")
                        .withReadType(
                                SpecialFields.rowTypeWithRowId(table.rowType())
                                        .project(Arrays.asList("f0", SpecialFields.ROW_ID.name())));
        IndexedSplit split = (IndexedSplit) builder.newScan().plan().splits().get(0);
        DataSplit data = split.dataSplit();
        Path expectedPath = new Path(data.bucketPath(), data.dataFiles().get(0).fileName());
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(split)) {
            assertThat(reader).isInstanceOf(ScoreRecordReader.class);
            int rowId = builder.readType().getFieldIndex(SpecialFields.ROW_ID.name());
            RecordReader.RecordIterator<Integer> selected =
                    reader.readBatch()
                            .filter(row -> row.getLong(rowId) == 2)
                            .transform(row -> row.getInt(0));
            try {
                assertThat(selected)
                        .isInstanceOf(FileRecordIterator.class)
                        .isInstanceOf(ScoreRecordIterator.class);
                FileRecordIterator<Integer> file = (FileRecordIterator<Integer>) selected;
                ScoreRecordIterator<Integer> score = (ScoreRecordIterator<Integer>) selected;
                assertThat(selected.next()).isEqualTo(2);
                assertThat(file.filePath()).isEqualTo(expectedPath);
                assertThat(file.returnedPosition()).isEqualTo(1L);
                assertThat(score.returnedRowId()).isEqualTo(2L);
                assertThat(score.returnedScore()).isNaN();
                assertThat(selected.next()).isNull();
            } finally {
                selected.releaseBatch();
            }
        }
    }

    @Test
    void testPartialUpdatesReconstructUntouchedColumns() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "old-0", "base-0"), row(1, "old-1", "base-1"));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new-0")),
                GenericRow.of((Object) null));
        update(
                table,
                new String[] {"f1"},
                0,
                GenericRow.of(text("name-0")),
                GenericRow.of(text("name-1")));
        assertThat(collect(diff(table, "1,3")))
                .containsExactly(row(0, "name-0", "new-0"), row(1, "name-1", null));
        assertThat(collect(diff(table, "2,3")))
                .containsExactly(row(0, "name-0", "new-0"), row(1, "name-1", null));
        assertThat(collect(diff(table, "1,3").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(0), GenericRow.of(1));

        RowType tracking = SpecialFields.rowTypeWithRowTracking(table.rowType());
        List<InternalRow> projected =
                collect(
                        diff(table, "2,3")
                                .withReadType(
                                        tracking.project(
                                                Arrays.asList(
                                                        "f0",
                                                        SpecialFields.SEQUENCE_NUMBER.name()))));
        assertThat(projected).containsExactly(GenericRow.of(0, 3L), GenericRow.of(1, 3L));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPhysicalSelectorAppliesToChangesOnly(boolean manifestSelector) throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a0", "old"), row(1, "a1", "old"), row(2, "a2", "old"));
        Snapshot start = table.latestSnapshot().get();
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("b0")),
                GenericRow.of(text("b1")),
                GenericRow.of(text("b2")));
        String changedFile =
                table.store().newScan().withKind(ScanMode.DELTA).plan().files().get(0).fileName();
        write(table, row(3, "a3", "b3"));
        deleteRows(table, 1);
        Snapshot end = table.latestSnapshot().get();

        SnapshotReader reader = table.newSnapshotReader();
        if (manifestSelector) {
            reader.withManifestEntryFilter(entry -> changedFile.equals(entry.fileName()));
        } else {
            reader.withDataFileNameFilter(changedFile::equals);
        }
        assertThat(
                        collect(
                                table.newReadBuilder(),
                                reader.withSnapshot(end).readIncrementalDiff(start).splits()))
                .containsExactly(row(0, "a0", "b0"), row(2, "a2", "b2"));
        assertThat(reader.withSnapshot(end).read().dataSplits())
                .flatExtracting(DataSplit::dataFiles)
                .extracting(DataFileMeta::fileName)
                .containsExactly(changedFile);
    }

    @Test
    void testSharedAnchorUsesEndSnapshotDeletionVector() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"), row(2, "c", "old"));
        deleteRows(table, 1);
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("new")),
                GenericRow.of(text("new")));
        deleteRows(table, 2);
        assertThat(collect(diff(table, "1,4"))).containsExactly(row(0, "a", "new"));
        assertThat(collect(diff(table, "1,4").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(0));
    }

    @Test
    void testDedicatedBlobSubrangeRetainsAnchorAndSurvivesSerialization() throws Exception {
        FileStoreTable table = create();
        List<InternalRow> initial = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            initial.add(
                    GenericRow.of(
                            i,
                            text("name-" + i),
                            text("base-" + i),
                            new BlobData(new byte[] {(byte) i})));
        }
        write(table, initial.toArray(new InternalRow[0]));
        deleteRows(table, 2, 4);
        FileStoreTable blobWriter =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 mb"));
        update(
                blobWriter,
                new String[] {"f3"},
                2,
                GenericRow.of(new BlobData(new byte[] {102})),
                GenericRow.of(new BlobData(new byte[] {103})));
        List<InternalRow> rows = collect(diff(table, "1,3"));
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(3);
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("name-3");
        assertThat(rows.get(0).getString(2).toString()).isEqualTo("base-3");
        assertThat(rows.get(0).getBlob(3).toData()).containsExactly((byte) 103);
        assertThat(collect(diff(table, "1,3").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(3));
        assertThat(
                        collect(
                                diff(table, "1,3")
                                        .withRowRanges(Collections.singletonList(new Range(2, 2)))))
                .isEmpty();
    }

    @Test
    void testRequestedRowRangeRestrictsAppendsAndPartialUpdates() throws Exception {
        FileStoreTable table = create();
        write(table, row(100, "a", "old"));
        write(table, row(200, "b", "old"), row(300, "c", "old"));
        List<Range> requested = Collections.singletonList(new Range(2, 2));
        assertThat(collect(table.newReadBuilder().withRowRanges(requested)))
                .containsExactly(row(300, "c", "old"));
        ReadBuilder appendDiff = diff(table, "1,2").withRowRanges(requested);
        assertThat(((IndexedSplit) appendDiff.newScan().plan().splits().get(0)).rowRanges())
                .isEqualTo(requested);
        assertThat(collect(appendDiff)).containsExactly(row(300, "c", "old"));
        update(
                table,
                new String[] {"f2"},
                1,
                GenericRow.of(text("new-200")),
                GenericRow.of(text("new-300")));
        assertThat(collect(diff(table, "2,3").withRowRanges(requested)))
                .containsExactly(row(300, "c", "new-300"));
        assertThat(
                        collect(
                                diff(table, "2,3")
                                        .withRowRanges(Collections.singletonList(new Range(0, 0)))))
                .isEmpty();
    }

    @Test
    void testDisjointUpdatesKeepExactRangesAcrossPackedGroups() throws Exception {
        FileStoreTable table = create();
        for (int start = 0; start < 9; start += 3) {
            write(
                    table,
                    row(start, "untouched", "old"),
                    row(start + 1, "untouched", "old"),
                    row(start + 2, "untouched", "old"));
        }
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("new")),
                GenericRow.of(text("new")));
        update(
                table,
                new String[] {"f2"},
                6,
                GenericRow.of(text("new")),
                GenericRow.of(text("new")),
                GenericRow.of(text("new")));
        List<Split> splits = diff(table, "3,5").newScan().plan().splits();
        assertThat(splits).hasSize(1);
        assertThat(((IndexedSplit) splits.get(0)).rowRanges())
                .containsExactly(new Range(0, 2), new Range(6, 8));
        assertThat(collect(diff(table, "3,5")))
                .containsExactlyInAnyOrder(
                        row(0, "untouched", "new"),
                        row(1, "untouched", "new"),
                        row(2, "untouched", "new"),
                        row(6, "untouched", "new"),
                        row(7, "untouched", "new"),
                        row(8, "untouched", "new"));
        assertThat(
                        collect(
                                diff(table, "3,5")
                                        .withRowRanges(Collections.singletonList(new Range(1, 7)))))
                .containsExactlyInAnyOrder(
                        row(1, "untouched", "new"),
                        row(2, "untouched", "new"),
                        row(6, "untouched", "new"),
                        row(7, "untouched", "new"));
        assertThat(
                        collect(
                                diff(table, "3,5")
                                        .withRowRanges(
                                                Arrays.asList(new Range(1, 1), new Range(7, 7)))))
                .containsExactlyInAnyOrder(row(1, "untouched", "new"), row(7, "untouched", "new"));
    }

    @Test
    void testDeletedRequestedRowDoesNotReturnAnUnrequestedLiveRow() throws Exception {
        FileStoreTable table = create();
        write(table, row(100, "a", "old"), row(200, "b", "old"));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("new")));
        deleteRows(table, 0);
        assertThat(
                        collect(
                                diff(table, "1,3")
                                        .withRowRanges(Collections.singletonList(new Range(0, 0)))))
                .isEmpty();
    }

    @Test
    void testSnapshotReaderRangeSettersShareAndClearState() throws Exception {
        FileStoreTable table = create();
        write(table, row(100, "a", "old"));
        Snapshot start = table.latestSnapshot().get();
        write(table, row(200, "b", "new"), row(300, "c", "new"));
        Snapshot end = table.latestSnapshot().get();
        SnapshotReader reader = table.newSnapshotReader();
        List<Range> requested = Collections.singletonList(new Range(2, 2));
        assertThat(
                        collect(
                                table.newReadBuilder(),
                                reader.withSnapshot(end)
                                        .withRowRanges(requested)
                                        .readIncrementalDiff(start)
                                        .splits()))
                .containsExactly(row(300, "c", "new"));
        reader.withRowRangeIndex(RowRangeIndex.create(Collections.singletonList(new Range(1, 1))));
        assertThat(
                        collect(
                                table.newReadBuilder(),
                                reader.withSnapshot(end)
                                        .withRowRanges(requested)
                                        .readIncrementalDiff(start)
                                        .splits()))
                .containsExactly(row(300, "c", "new"));
        assertThat(
                        collect(
                                table.newReadBuilder(),
                                reader.withSnapshot(end)
                                        .withRowRanges(Collections.emptyList())
                                        .readIncrementalDiff(start)
                                        .splits()))
                .isEmpty();
        assertThat(
                        collect(
                                table.newReadBuilder(),
                                reader.withSnapshot(end)
                                        .withRowRanges(null)
                                        .readIncrementalDiff(start)
                                        .splits()))
                .containsExactly(row(200, "b", "new"), row(300, "c", "new"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testHistoricalDiffDoesNotUseALaterGlobalIndex(boolean indexInReader) throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(100, 10));
        table.createTag("before", 1);
        write(table, GenericRow.of(200, 20));
        table.createTag("end", 2);
        update(table, new String[] {"v"}, 1, GenericRow.of(30));
        ScanResult<DataSplit> scan =
                new SortedGlobalIndexScanner(table, "btree")
                        .withIndexFields(Collections.singletonList("v"))
                        .scan()
                        .get();
        List<CommitMessage> indexes = new ArrayList<>();
        for (DataSplit split : scan.entries()) {
            indexes.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "btree", "v", split, scan.scanSnapshotId()));
        }
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(indexes);
        }
        table =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                                Boolean.toString(indexInReader)));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        assertThat(collect(diff(withoutIndex, "1,2").withFilter(predicates.equal(1, 20))))
                .containsExactly(GenericRow.of(200, 20));
        for (String range : Arrays.asList("1,2", "before,end")) {
            assertThat(collect(diff(table, range).withFilter(predicates.equal(1, 20))))
                    .containsExactly(GenericRow.of(200, 20));
        }
        ReadBuilder latest = table.newReadBuilder().withFilter(predicates.equal(1, 30));
        assertThat(latest.newScan().plan().splits().get(0))
                .isInstanceOf(indexInReader ? IndexQuerySplit.class : IndexedSplit.class);
        assertThat(collect(latest)).containsExactly(GenericRow.of(200, 30));
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "auto"})
    void testDeltaPreservesSuppliedScores(String mode) throws Exception {
        FileStoreTable table = create();
        write(table, row(100, "a", "old"));
        write(table, row(200, "b", "new"), row(300, "c", "new"));
        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "1,2");
        options.put("incremental-between-scan-mode", mode);
        ReadBuilder builder = table.copy(options).newReadBuilder();
        ScoredGlobalIndexResult result =
                ScoredGlobalIndexResult.create(
                        GlobalIndexResult.fromRange(new Range(2, 2)).results(), id -> 0.42f);
        List<Split> splits = builder.newScan().withGlobalIndexResult(result).plan().splits();
        assertThat(splits).hasSize(1);
        assertThat(((IndexedSplit) splits.get(0)).scores()).containsExactly(0.42f);
        assertThat(collect(builder, splits)).containsExactly(row(300, "c", "new"));
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(splits.get(0))) {
            ScoreRecordIterator<InternalRow> batch =
                    (ScoreRecordIterator<InternalRow>) reader.readBatch();
            try {
                assertThat(batch.next().getInt(0)).isEqualTo(300);
                assertThat(batch.returnedRowId()).isEqualTo(2L);
                assertThat(batch.returnedScore()).isEqualTo(0.42f);
            } finally {
                batch.releaseBatch();
            }
        }
    }

    @Test
    void testIncrementalRejectsUnboundExternalIndexResults() throws Exception {
        FileStoreTable table = create();
        write(table, row(100, "a", "old"));
        write(table, row(200, "b", "new"));
        table.createTag("before", 1);
        table.createTag("end", 2);
        ReadBuilder tagDiff =
                table.copy(Collections.singletonMap("incremental-between", "before,end"))
                        .newReadBuilder();
        for (ReadBuilder builder : Arrays.asList(diff(table, "1,2"), tagDiff)) {
            assertThatThrownBy(
                            () ->
                                    builder.newScan()
                                            .withGlobalIndexResult(GlobalIndexResult.createEmpty())
                                            .plan())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("incremental DIFF")
                    .hasMessageContaining("withRowRanges");
        }
        DataEvolutionBatchScan diffScan = (DataEvolutionBatchScan) diff(table, "1,2").newScan();
        assertThatThrownBy(
                        () ->
                                diffScan.withGlobalIndexResult(
                                        GlobalIndexResult.createEmpty(),
                                        table.snapshotManager().snapshot(2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot replace an incremental scan");
        assertThatThrownBy(
                        () -> diffScan.withGlobalIndexResult(GlobalIndexResult.createEmpty(), null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot replace an incremental scan");
        ReadBuilder latest = table.newReadBuilder();
        List<Split> selected =
                latest.newScan()
                        .withGlobalIndexResult(GlobalIndexResult.fromRange(new Range(1, 1)))
                        .plan()
                        .splits();
        assertThat(collect(latest, selected)).containsExactly(row(200, "b", "new"));
    }

    @Test
    void testInitialTimestampDiffRejectsUnboundExternalIndexResults() throws Exception {
        FileStoreTable table = create();
        write(table, row(100, "a", "old"));
        long firstCommit = table.snapshotManager().snapshot(1).timeMillis();
        write(table, row(200, "b", "new"));

        Map<String, String> options = new HashMap<>();
        options.put("incremental-between-timestamp", (firstCommit - 1) + "," + firstCommit);
        options.put("incremental-between-scan-mode", "diff");
        FileStoreTable historical = table.copy(options);
        assertThat(collect(historical.newReadBuilder())).containsExactly(row(100, "a", "old"));
        assertThat(
                        collect(
                                historical
                                        .newReadBuilder()
                                        .withRowRanges(Collections.singletonList(new Range(0, 0)))))
                .containsExactly(row(100, "a", "old"));
        assertThatThrownBy(
                        () ->
                                historical
                                        .newReadBuilder()
                                        .newScan()
                                        .withGlobalIndexResult(
                                                GlobalIndexResult.fromRange(new Range(1, 1)))
                                        .plan())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("incremental DIFF");
    }

    @Test
    void testPureDeletionAndEmptyDiffDoNotReturnOldRows() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        deleteRows(table, 0);
        assertThat(collect(diff(table, "1,2"))).isEmpty();
        TableScan empty = diff(table, "2,2").newScan();
        assertThat(empty.plan().splits()).isEmpty();
        assertThatThrownBy(empty::plan).isInstanceOf(EndOfScanException.class);
    }

    private FileStoreTable createPartitionedTable() throws Exception {
        catalog.createTable(
                identifier("partitioned_stats"),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("p", DataTypes.INT())
                        .partitionKeys("p")
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.WRITE_ONLY.key(), "true")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(CoreOptions.METADATA_STATS_MODE.key(), "full")
                        .build(),
                false);
        return (FileStoreTable) catalog.getTable(identifier("partitioned_stats"));
    }

    @Test
    void testDiffRejectsRowIdReassignment() throws Exception {
        FileStoreTable table = createPartitionedTable();
        write(table, GenericRow.of(10, 7));
        write(table, GenericRow.of(20, 9));
        write(table, GenericRow.of(11, 7));
        assertThat(new DataEvolutionRowIdReassigner(table).reassign().reassigned).isTrue();
        long reassigned = table.latestSnapshot().get().id();
        write(table, GenericRow.of(21, 9));
        ReadBuilder builder = diff(table, "3," + table.latestSnapshot().get().id());
        assertThatThrownBy(() -> builder.newScan().plan())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("row ID reassignment");
        table.snapshotManager().deleteSnapshot(reassigned);
        assertThatThrownBy(() -> builder.newScan().plan())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("row ID reassignment");
    }

    @Test
    void testDiffPrunesPartitionedFilesWithFullStatistics() throws Exception {
        FileStoreTable table = createPartitionedTable();
        write(table, GenericRow.of(1, 1), GenericRow.of(2, 2));
        write(table, GenericRow.of(3, 1), GenericRow.of(4, 2));

        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        assertThat(
                        diff(table, "1,2")
                                .withFilter(predicates.equal(0, 999))
                                .dropStats()
                                .newScan()
                                .plan()
                                .splits())
                .isEmpty();
        ReadBuilder matching = diff(table, "1,2").withFilter(predicates.equal(0, 3)).dropStats();
        List<Split> splits = matching.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        assertThat(((IndexedSplit) splits.get(0)).dataSplit().dataFiles().get(0).valueStatsCols())
                .isEmpty();
        assertThat(collect(matching, splits)).containsExactly(GenericRow.of(3, 1));
    }

    @Test
    void testDiffStatisticsUseLatestAndSharedColumnsWithDeletionVectors() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "shared", "old"), row(1, "shared", "old"));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of((Object) null),
                GenericRow.of((Object) null));
        deleteRows(table, 0);

        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        assertThat(
                        diff(table, "1,3")
                                .withFilter(predicates.isNotNull(2))
                                .dropStats()
                                .newScan()
                                .plan()
                                .splits())
                .isEmpty();
        ReadBuilder matching =
                diff(table, "1,3")
                        .withFilter(
                                PredicateBuilder.and(
                                        predicates.isNull(2), predicates.equal(1, text("shared"))))
                        .withProjection(new int[] {0})
                        .dropStats();
        assertThat(collect(matching)).containsExactly(GenericRow.of(1));

        MetricGroupImpl metrics = new MetricGroupImpl(ScanMetrics.GROUP_NAME);
        List<Split> projectedSplits =
                diff(table, "1,3")
                        .withProjection(new int[] {0})
                        .newScan()
                        .withMetricRegistry((name, variables) -> metrics)
                        .plan()
                        .splits();
        assertThat(projectedSplits).hasSize(1);
        Split restored =
                SplitSerializer.deserialize(SplitSerializer.serialize(projectedSplits.get(0)));
        assertThat(((IndexedSplit) restored).dataSplit().dataFiles()).hasSize(2);
        try (RecordReader<InternalRow> reader =
                diff(table, "1,3").withProjection(new int[] {0}).newRead().createReader(restored)) {
            RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
            try {
                assertThat(batch).isInstanceOf(FileRecordIterator.class);
                assertThat(batch.next().getInt(0)).isEqualTo(1);
                assertThat(((FileRecordIterator<?>) batch).returnedPosition()).isEqualTo(1L);
                assertThat(batch.next()).isNull();
            } finally {
                batch.releaseBatch();
            }
        }
        assertThat(
                        ((Gauge<?>)
                                        metrics.getMetrics()
                                                .get(ScanMetrics.LAST_SCAN_SKIPPED_TABLE_FILES))
                                .getValue())
                .isEqualTo(0L);
    }

    @Test
    void testProjectionAndFilterDoNotChangeEventDiscovery() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"));
        write(table, row(2, "untouched", "match"));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("match")),
                GenericRow.of(text("other")));
        ReadBuilder builder = diff(table, "2,3");
        builder.withFilter(new PredicateBuilder(table.rowType()).equal(2, text("match")));
        builder.withProjection(new int[] {0, 1});
        assertThat(collect(builder)).containsExactly(GenericRow.of(0, text("a")));
    }

    @Test
    void testLimitReadsPastAnEntirelyDeletedSplit() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        write(table, row(1, "b", "old"));
        update(table, new String[] {"f2"}, 0, GenericRow.of(text("new")));
        update(table, new String[] {"f2"}, 1, GenericRow.of(text("new")));
        deleteRows(table, 0);
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b");
        options.put(CoreOptions.SOURCE_SPLIT_OPEN_FILE_COST.key(), "1 b");
        table = table.copy(options);
        List<Split> splits = diff(table, "2,5").newScan().plan().splits();
        assertThat(splits).hasSize(2);
        assertThat(splits).allSatisfy(split -> assertThat(split.mergedRowCount()).isEmpty());
        assertThat(collect(diff(table, "2,5").withLimit(1))).containsExactly(row(1, "b", "new"));
    }

    @Test
    void testOrdinaryAppendAndPrimaryKeyDiffStillWork() throws Exception {
        for (boolean primaryKey : new boolean[] {false, true}) {
            Schema.Builder schema =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("v", DataTypes.STRING());
            if (primaryKey) {
                schema.primaryKey("id").option(CoreOptions.BUCKET.key(), "1");
            }
            catalog.createTable(identifier("control" + primaryKey), schema.build(), false);
            FileStoreTable table =
                    (FileStoreTable) catalog.getTable(identifier("control" + primaryKey));
            write(table, GenericRow.of(1, text("old")));
            write(table, GenericRow.of(primaryKey ? 1 : 2, text("new")));
            List<InternalRow> rows = collect(diff(table, "1,2"));
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getString(1).toString()).isEqualTo("new");
        }
    }

    @Test
    void testDiffProtectsBothSnapshotsUntilRead() throws Exception {
        FileStoreTable table =
                create().copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_PLAN_AUTO_TAG_FOR_READ_TIME_RETAINED.key(),
                                        "1 h"));
        write(table, row(0, "a", "old"), row(1, "b", "old"), row(2, "c", "old"));
        deleteRows(table, 1);
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("old")),
                GenericRow.of(text("old")));
        deleteRows(table, 1, 2);

        ReadBuilder builder = diff(table, "2,4");
        DataEvolutionBatchScan scan = (DataEvolutionBatchScan) builder.newScan();
        List<Split> splits = scan.plan().splits();
        assertThatThrownBy(scan::plan).isInstanceOf(EndOfScanException.class);
        assertThat(collect(builder, splits)).containsExactly(row(0, "a", "new"));
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(2)).isFalse();
        assertThat(collect(builder, splits)).containsExactly(row(0, "a", "new"));

        List<String> tags = scan.readProtectionTagNames();
        assertThat(tags)
                .extracting(name -> table.tagManager().getOrThrow(name).id())
                .containsExactlyInAnyOrder(2L, 4L);
        BatchReadTagCreator creator =
                new BatchReadTagCreator(
                        table.tagManager(),
                        table.snapshotManager(),
                        table.coreOptions().scanPlanAutoTagTimeRetained());
        tags.forEach(creator::deleteReadTag);
        assertThat(table.tagManager().tagCount()).isZero();
    }

    @Test
    void testDiffUsesRetainedTagsAfterSnapshotExpiry() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "base"));
        table.createTag("base", 1);
        write(table, row(1, "b", "before"));
        table.createTag("start", 2);
        write(table, row(2, "c", "new"));
        table.createTag("end", 3);
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(2)).isFalse();
        assertThat(collect(diff(table, "start,end"))).containsExactly(row(2, "c", "new"));

        deleteRows(table, 0);
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(3)).isFalse();
        assertThat(collect(diff(table, "start,end"))).containsExactly(row(2, "c", "new"));

        assertThat(collect(diff(table, "base,end")))
                .containsExactlyInAnyOrder(row(1, "b", "before"), row(2, "c", "new"));
    }

    @Test
    void testDiffWithoutIntermediateSnapshot() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"));
        table.createTag("start", 1);
        long start = table.snapshotManager().snapshot(1).timeMillis();
        while (System.currentTimeMillis() <= start) {
            Thread.sleep(1);
        }
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("old")));
        write(table, row(2, "c", "new"));
        table.createTag("end", 3);
        Map<String, String> options = new HashMap<>();
        options.put(
                "incremental-between-timestamp",
                start + "," + table.snapshotManager().snapshot(3).timeMillis());
        options.put("incremental-between-scan-mode", "diff");
        assertThat(collect(table.copy(options).newReadBuilder()))
                .containsExactlyInAnyOrder(row(0, "a", "new"), row(2, "c", "new"));
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(2)).isFalse();
        assertThat(collect(diff(table, "start,end")))
                .containsExactlyInAnyOrder(row(0, "a", "new"), row(2, "c", "new"));
    }

    @Test
    void testDiffRejectsConflictingTags() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "base"));
        write(table, row(1, "b", "old"));
        Snapshot old = table.snapshotManager().snapshot(2);
        table.rollbackTo(1);
        write(table, row(1, "c", "new"));
        table.tagManager().createTag(old, "old", null, Collections.emptyList(), false);
        table.createTag("current", 2);
        assertThatThrownBy(() -> diff(table, "old,current").newScan().plan())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testDiffSkipsCopiedRowsInPartialUpdate() throws Exception {
        FileStoreTable table = create();
        InternalRow[] original = new InternalRow[1000];
        InternalRow[] updates = new InternalRow[1000];
        for (int i = 0; i < original.length; i++) {
            original[i] = row(i, "same", "old");
            updates[i] = GenericRow.of(text(i % 100 == 0 ? "new" : "old"));
        }
        write(table, original);
        update(table, new String[] {"f2"}, 0, updates);
        ReadBuilder builder = diff(table, "1,2").withProjection(new int[] {0});
        List<Split> splits = new ArrayList<>();
        for (Split split : builder.newScan().plan().splits()) {
            Split restored = SplitSerializer.deserialize(SplitSerializer.serialize(split));
            assertThat(restored).isEqualTo(split).hasSameHashCodeAs(split);
            splits.add(restored);
        }
        assertThat(collect(builder, splits))
                .extracting(r -> r.getInt(0))
                .containsExactly(0, 100, 200, 300, 400, 500, 600, 700, 800, 900);
        assertThat(collect(diff(table, "1,2").withProjection(new int[0]))).hasSize(10);

        List<Range> ranges =
                Arrays.asList(new Range(0, 1), new Range(300, 301), new Range(900, 901));
        ReadBuilder sparse = diff(table, "1,2").withProjection(new int[] {0}).withRowRanges(ranges);
        List<Split> selected = sparse.newScan().plan().splits();
        assertThat(selected).hasSize(1);
        // Each extra range adds only its bounds in the start and end splits.
        assertThat(SplitSerializer.serialize(selected.get(0)))
                .hasSize(
                        SplitSerializer.serialize(splits.get(0)).length
                                + (ranges.size() - 1) * 4 * Long.BYTES);
        assertThat(collect(sparse, selected))
                .extracting(r -> r.getInt(0))
                .containsExactly(0, 300, 900);
    }

    @ParameterizedTest
    @ValueSource(strings = {"drop", "recreate", "index", "blob"})
    void testDiffUsesEndSchemaAfterLaterChanges(String change) throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("old")));
        if (change.equals("index")) {
            table.schemaManager().commitChanges(SchemaChange.addColumn("extra", DataTypes.INT()));
            table.schemaManager()
                    .commitChanges(
                            SchemaChange.setOption("fields.extra.stats-mode", "full"),
                            SchemaChange.setOption("file-index.bitmap.columns", "extra"),
                            SchemaChange.setOption("file-index.bitmap.extra.test", "true"));
        } else if (change.equals("blob")) {
            table.schemaManager()
                    .commitChanges(
                            SchemaChange.addColumn("extra", DataTypes.BYTES(), "__BLOB_FIELD"));
        } else {
            table.schemaManager().commitChanges(SchemaChange.dropColumn("f2"));
            if (change.equals("recreate")) {
                table.schemaManager().commitChanges(SchemaChange.addColumn("f2", DataTypes.INT()));
            }
        }
        assertThat(collect(diff(table.copyWithLatestSchema(), "1,2").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(0));
    }

    @Test
    void testDiffComparesEndpoints() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", null), row(2, "c", "same"));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("new")),
                GenericRow.of(text("same")));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("old")),
                GenericRow.of(text("new")),
                GenericRow.of(text("same")));
        assertThat(collect(diff(table, "1,3"))).containsExactly(row(1, "b", "new"));
        assertThat(collect(diff(table, "2,3"))).containsExactly(row(0, "a", "old"));
    }

    @Test
    void testDiffAcrossFilesAndDeletes() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"));
        write(table, row(2, "c", "old"), row(3, "d", "old"));
        deleteRows(table, 1);
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("old")),
                GenericRow.of(text("new")));
        update(
                table,
                new String[] {"f1"},
                2,
                GenericRow.of(text("changed")),
                GenericRow.of(text("d")));
        write(table, row(4, "added", "new"));
        assertThat(collect(diff(table, "2,6").withProjection(new int[] {0})))
                .containsExactlyInAnyOrder(GenericRow.of(2), GenericRow.of(4));
        assertThat(
                        collect(
                                diff(table, "2,6")
                                        .withRowRanges(
                                                Arrays.asList(new Range(0, 0), new Range(3, 3)))))
                .isEmpty();
    }

    private static Schema.Builder payloadSchema(DataType type) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("payload", type)
                .option(CoreOptions.BUCKET.key(), "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.WRITE_ONLY.key(), "true");
    }

    private FileStoreTable checkPayloadDiff(Schema.Builder schema, Object original, Object changed)
            throws Exception {
        catalog.createTable(identifier(), schema.build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(0, original), GenericRow.of(1, original));
        update(table, new String[] {"payload"}, 0, GenericRow.of(original), GenericRow.of(changed));
        assertThat(collect(diff(table, "1,2").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(1));
        return table;
    }

    @Test
    void testDiffComparesUnprojectedMultisetCounts() throws Exception {
        checkPayloadDiff(
                payloadSchema(DataTypes.MULTISET(DataTypes.STRING())),
                new GenericMap(Collections.singletonMap(text("a"), 1)),
                new GenericMap(Collections.singletonMap(text("a"), 2)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDiffComparesVideoFramesAndUnresolvedViews(boolean video) throws Exception {
        Schema.Builder schema = payloadSchema(DataTypes.BLOB());
        if (video) {
            schema.option(CoreOptions.VIDEO_FRAME_FIELD.key(), "payload");
        } else {
            schema.option(CoreOptions.BLOB_FIELD.key(), "payload")
                    .option(CoreOptions.BLOB_VIEW_FIELD.key(), "payload")
                    .option(CoreOptions.BLOB_VIEW_RESOLVE_ENABLED.key(), "false");
        }
        catalog.createTable(identifier(), schema.build(), false);
        FileStoreTable table = getTableDefault();
        Blob first;
        Blob second;
        if (video) {
            String uri =
                    Files.write(tempPath.resolve("source.mp4"), new byte[] {1, 2, 3})
                            .toUri()
                            .toString();
            UriReader reader = UriReader.fromFile(table.fileIO());
            first = Blob.fromDescriptor(reader, new VideoFrameDescriptor(uri, 0, 3, 0));
            second = Blob.fromDescriptor(reader, new VideoFrameDescriptor(uri, 0, 3, 1));
        } else {
            first = Blob.fromView(new BlobViewStruct(identifier("upstream"), 1, 0L));
            second = Blob.fromView(new BlobViewStruct(identifier("upstream"), 1, 1L));
        }
        write(table, GenericRow.of(0, first), GenericRow.of(1, second));
        update(table, new String[] {"payload"}, 0, GenericRow.of(second), GenericRow.of(second));
        assertThat(collect(diff(table, "1,2").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(0));
    }

    @ParameterizedTest
    @CsvSource({"1,1,0", "0,2,0", "0,1,1"})
    void testAudioDiff(int start, int count, int stream) throws Exception {
        FileStoreTable table = createAudioTable();
        UriReader reader = UriReader.fromFile(table.fileIO());
        String uri = tempPath.resolve("source.wav").toUri().toString();
        Blob first = Blob.fromDescriptor(reader, new AudioFrameDescriptor(uri, 0, 3, 0));
        Blob second =
                Blob.fromDescriptor(
                        reader, new AudioFrameDescriptor(uri, 0, 3, start, count, stream));
        write(table, GenericRow.of(0, first), GenericRow.of(1, second));
        update(table, new String[] {"payload"}, 0, GenericRow.of(second), GenericRow.of(second));
        assertThat(collect(diff(table, "1,2").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(0));
    }

    @Test
    void testAudioTimeTravelAfterDrop() throws Exception {
        FileStoreTable table = createAudioTable();
        String uri = tempPath.resolve("source.wav").toUri().toString();
        Blob audio =
                Blob.fromDescriptor(
                        UriReader.fromFile(table.fileIO()), new AudioFrameDescriptor(uri, 0, 3, 0));
        write(table, GenericRow.of(0, audio));
        catalog.alterTable(identifier(), SchemaChange.dropColumn("payload"), false);
        table = getTableDefault();
        write(table, GenericRow.of(1));
        FileStoreTable historical =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        assertThat(historical.coreOptions().audioFrameFields()).containsExactly("payload");
    }

    private FileStoreTable createAudioTable() throws Exception {
        Files.write(tempPath.resolve("source.wav"), new byte[] {1, 2, 3});
        catalog.createTable(
                identifier(),
                payloadSchema(DataTypes.BLOB())
                        .option(CoreOptions.AUDIO_FRAME_FIELD.key(), "payload")
                        .build(),
                false);
        return getTableDefault();
    }

    @ParameterizedTest
    @CsvSource({"false,true", "true,false", "true,true"})
    void testDiffResolvesUnprojectedHttpDescriptors(boolean dropColumn, boolean changed)
            throws Exception {
        TestHttpWebServer server = new TestHttpWebServer("/image");
        server.start();
        try {
            server.enqueueResponse("a", 200);
            server.enqueueResponse(changed ? "b" : "a", 200);
            FileStoreTable table = create();
            table.schemaManager()
                    .commitChanges(
                            SchemaChange.setOption(CoreOptions.BLOB_FIELD.key(), "f3"),
                            SchemaChange.setOption(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "f3"));
            table = table.copyWithLatestSchema();
            String root = server.getBaseUrl();
            UriReader local = UriReader.fromFile(table.fileIO());
            Blob a = Blob.fromDescriptor(local, new BlobDescriptor(root + "/a", 0, -1));
            Blob b = Blob.fromDescriptor(local, new BlobDescriptor(root + "/b", 0, -1));
            write(table, GenericRow.of(0, text("a"), null, a));
            update(table, new String[] {"f3"}, 0, GenericRow.of(b));
            if (dropColumn) {
                table.schemaManager().commitChanges(SchemaChange.dropColumn("f3"));
                table = getTableDefault();
            }
            assertThat(collect(diff(table, "1,2").withProjection(new int[] {0})))
                    .containsExactlyElementsOf(
                            changed
                                    ? Collections.singletonList(GenericRow.of(0))
                                    : Collections.emptyList());
        } finally {
            server.stop();
        }
    }

    @Test
    void testDiffComparesBlobContents() throws Exception {
        FileStoreTable table =
                create().copy(
                                Collections.singletonMap(
                                        CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "128 mb"));
        write(
                table,
                GenericRow.of(0, text("a"), null, new BlobData(new byte[] {1})),
                GenericRow.of(1, text("b"), null, new BlobData(new byte[] {2})));
        update(
                table,
                new String[] {"f3"},
                0,
                GenericRow.of(new BlobData(new byte[] {1})),
                GenericRow.of(new BlobData(new byte[] {3})));
        assertThat(collect(diff(table, "1,2").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDiffNestedBlobContents(boolean map) throws Exception {
        DataType type =
                map
                        ? DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB())
                        : DataTypes.ARRAY(DataTypes.BLOB());
        BlobData first = new BlobData(new byte[] {1});
        BlobData second = new BlobData(new byte[] {2});
        Object original =
                map
                        ? new GenericMap(Collections.singletonMap(text("k"), first))
                        : new GenericArray(new Object[] {first, null});
        Object changed =
                map
                        ? new GenericMap(Collections.singletonMap(text("k"), second))
                        : new GenericArray(new Object[] {second, null});
        FileStoreTable table =
                checkPayloadDiff(
                        payloadSchema(type).option(CoreOptions.BLOB_FIELD.key(), "payload"),
                        original,
                        changed);
        table.schemaManager().commitChanges(SchemaChange.dropColumn("payload"));
        assertThat(collect(diff(getTableDefault(), "1,2").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(1));
    }

    @Test
    void testDiffComparesNestedValues() throws Exception {
        checkPayloadDiff(
                payloadSchema(DataTypes.MAP(DataTypes.STRING(), DataTypes.ARRAY(DataTypes.INT()))),
                new GenericMap(
                        Collections.singletonMap(text("k"), new GenericArray(new int[] {1, 2}))),
                new GenericMap(
                        Collections.singletonMap(text("k"), new GenericArray(new int[] {1, 3}))));
    }

    @Test
    void testDiffNetChanges() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "base"));
        write(table, row(1, "b", "base"));
        table.createTag("start", 2);
        update(table, new String[] {"f2"}, 0, GenericRow.of(text("first")));
        update(table, new String[] {"f2"}, 0, GenericRow.of(text("last")));
        write(table, row(2, "c", "new"), row(3, "d", "new"));
        deleteRows(table, 1, 3);
        table.createTag("end", 6);
        write(table, row(4, "e", "later"));

        assertThat(collect(diff(table, "2,6")))
                .containsExactlyInAnyOrder(row(0, "a", "last"), row(2, "c", "new"));
        assertThat(collect(diff(table, "start,end").withProjection(new int[] {0})))
                .containsExactlyInAnyOrder(GenericRow.of(0), GenericRow.of(2));
        assertThat(
                        collect(
                                diff(table, "2,6")
                                        .withRowRanges(Collections.singletonList(new Range(1, 3)))))
                .containsExactly(row(2, "c", "new"));
        assertThat(collect(diff(table, "5,6"))).isEmpty();
        assertThat(collect(diff(table, "6,6"))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDiffRestoresRowsAfterRollback(boolean deleted) throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"));
        Snapshot original = table.latestSnapshot().get();
        if (deleted) {
            deleteRows(table, 0);
        } else {
            update(
                    table,
                    new String[] {"f2"},
                    0,
                    GenericRow.of(text("new")),
                    GenericRow.of(text("old")));
        }
        try (FileStoreCommit commit = table.store().newCommit("restore", table)) {
            assertThat(commit.rollbackToAsLatest(original)).isTrue();
        }
        assertThat(collect(diff(table, "2,3").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(0));
        assertThat(collect(diff(table, "1,3"))).isEmpty();
        write(table, row(2, "c", "new"));
        assertThat(collect(diff(table, "2,4")))
                .containsExactlyInAnyOrder(row(0, "a", "old"), row(2, "c", "new"));
    }

    @Test
    void testDiffRollbackAfterReplacingBaseFile() throws Exception {
        FileStoreTable table = create();
        RowType baseType = table.rowType().project(Arrays.asList("f0", "f1"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite().withWriteType(baseType);
                BatchTableCommit commit = builder.newCommit()) {
            writer.write(GenericRow.of(0, text("a")));
            commit.commit(writer.prepareCommit());
        }
        Snapshot original = table.latestSnapshot().get();
        compactRows(table, baseType, GenericRow.of(0, text("a")));
        update(table, new String[] {"f2"}, 0, GenericRow.of(text("changed")));
        try (FileStoreCommit commit = table.store().newCommit("restore", table)) {
            assertThat(commit.rollbackToAsLatest(original)).isTrue();
        }
        assertThat(collect(diff(table, "3,4").withProjection(new int[] {0, 2})))
                .containsExactly(GenericRow.of(0, null));
    }

    private void compactRows(FileStoreTable table, RowType baseType, InternalRow... rows)
            throws Exception {
        List<DataFileMeta> old =
                table.store().newScan().plan().files(FileKind.ADD).stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite().withWriteType(baseType);
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                writer.write(row);
            }
            List<CommitMessage> messages = writer.prepareCommit();
            setFirstRowId(messages, 0);
            List<DataFileMeta> rewritten =
                    ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles();
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.emptyIncrement(),
                                    new CompactIncrement(
                                            old, rewritten, Collections.emptyList()))));
        }
    }

    @Test
    void testDiffAcrossCompaction() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        write(table, row(1, "b", "same"));
        update(table, new String[] {"f2"}, 0, GenericRow.of(text("new")));
        DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        split.partition(),
                        new ArrayList<>(split.dataFiles()),
                        Collections.emptyList(),
                        false);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(task.doCompact(table, "compact")));
        }
        assertThat(collect(diff(table, "3,4"))).isEmpty();
        assertThat(collect(diff(table, "2,4"))).containsExactly(row(0, "a", "new"));
    }

    @Test
    void testDiffOnlyNewRowsInCompactedFile() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        table.schemaManager().commitChanges(SchemaChange.addColumn("extra", DataTypes.INT()));
        FileStoreTable latest = table.copyWithLatestSchema();
        InternalRow added = GenericRow.of(1, text("b"), text("new"), null, 42);
        write(latest, added);
        compactRows(
                latest,
                latest.rowType(),
                GenericRow.of(0, text("a"), text("old"), null, null),
                added);
        assertThat(
                        collect(
                                diff(latest, "1,3")
                                        .withRowRanges(Collections.singletonList(new Range(1, 1)))))
                .containsExactly(added);
    }

    @Test
    void testDiffAcrossNullableColumnAdditions() throws Exception {
        FileStoreTable table = create();
        write(
                table,
                row(0, "a", "old"),
                row(1, "b", "old"),
                row(2, "c", "old"),
                row(3, "d", "old"),
                row(4, "e", "old"));
        RowType item = DataTypes.ROW(DataTypes.FIELD(0, "name", DataTypes.STRING()));
        table.schemaManager()
                .commitChanges(
                        SchemaChange.addColumn("items", DataTypes.ARRAY(item)),
                        SchemaChange.addColumn(
                                "attrs", DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING())),
                        SchemaChange.addColumn("item", item),
                        SchemaChange.addColumn("count", DataTypes.INT()));
        FileStoreTable latest = table.copyWithLatestSchema();
        GenericRow value = GenericRow.of(text("a"));
        update(
                latest,
                new String[] {"items", "attrs", "item", "count"},
                0,
                GenericRow.of(new GenericArray(new Object[] {value}), null, null, null),
                GenericRow.of(
                        null,
                        new GenericMap(Collections.singletonMap(text("k"), text("v"))),
                        null,
                        null),
                GenericRow.of(null, null, value, null),
                GenericRow.of(null, null, null, 0),
                GenericRow.of(null, null, null, null));
        assertThat(collect(diff(latest, "1,2").withProjection(new int[] {0})))
                .containsExactly(
                        GenericRow.of(0), GenericRow.of(1), GenericRow.of(2), GenericRow.of(3));
    }

    @Test
    void testDiffAcrossOptionChange() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"));
        table.schemaManager().commitChanges(SchemaChange.setOption("read.batch-size", "128"));
        FileStoreTable latest = table.copyWithLatestSchema();
        update(
                latest,
                new String[] {"f2"},
                0,
                GenericRow.of(text("old")),
                GenericRow.of(text("new")));
        assertThat(collect(diff(latest, "1,2").withProjection(new int[] {0})))
                .containsExactly(GenericRow.of(1));
    }

    @ParameterizedTest
    @ValueSource(strings = {"drop", "recreate", "widen"})
    void testDiffRejectsIncompatibleSchemas(String change) throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        if (change.equals("widen")) {
            table.schemaManager()
                    .commitChanges(SchemaChange.updateColumnType("f0", DataTypes.BIGINT()));
        } else {
            table.schemaManager().commitChanges(SchemaChange.dropColumn("f1"));
            if (change.equals("recreate")) {
                table.schemaManager()
                        .commitChanges(SchemaChange.addColumn("f1", DataTypes.STRING()));
            }
        }
        FileStoreTable latest = table.copyWithLatestSchema();
        update(latest, new String[] {"f2"}, 0, GenericRow.of(text("new")));
        assertThatThrownBy(() -> collect(diff(latest, "1,2")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("incompatible schemas");
    }

    @Test
    void testDiffVisibilityAcrossSchemas() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"));
        deleteRows(table, 0);
        table.schemaManager().commitChanges(SchemaChange.addColumn("extra", DataTypes.INT()));
        FileStoreTable latest = table.copyWithLatestSchema();
        deleteRows(latest, 0, 1);
        assertThat(collect(diff(latest, "2,3").withProjection(new int[] {0}))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDiffRetainsOutputAnchorWithoutDeletionVectors(boolean blob) throws Exception {
        catalog.createTable(identifier(), schemaDefault(false), false);
        FileStoreTable table = getTableDefault();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer =
                        builder.newWrite().withWriteType(table.rowType().project(new int[] {0}));
                BatchTableCommit commit = builder.newCommit()) {
            writer.write(GenericRow.of(0));
            writer.write(GenericRow.of(1));
            commit.commit(writer.prepareCommit());
        }
        if (blob) {
            update(table, new String[] {"f3"}, 0, GenericRow.of(new BlobData(new byte[] {1})));
        } else {
            update(
                    table,
                    new String[] {"f1"},
                    0,
                    GenericRow.of((Object) null),
                    GenericRow.of(text("new")));
        }
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of((Object) null),
                GenericRow.of(text("new")));
        if (!blob) {
            table.schemaManager().commitChanges(SchemaChange.addColumn("extra", DataTypes.INT()));
            table = table.copyWithLatestSchema();
        }
        ReadBuilder query =
                diff(table, blob ? "2,3" : "1,3").withProjection(new int[] {blob ? 3 : 4});
        assertThat(collect(query)).containsExactly(GenericRow.of((Object) null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"widened", "bigintFilter", "bigintMask"})
    void testDiffQueryAuthWithWidenedColumn(String rule) throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "5000000000", "old"), row(1, "1", "old"));
        update(table, new String[] {"f0"}, 0, GenericRow.of(2), GenericRow.of(1));
        table.schemaManager()
                .commitChanges(SchemaChange.updateColumnType("f0", DataTypes.BIGINT()));
        if (rule.equals("widened")) {
            table.schemaManager()
                    .commitChanges(
                            SchemaChange.addColumn(
                                    "tenant",
                                    DataTypes.STRING(),
                                    null,
                                    SchemaChange.Move.first("tenant")));
        }
        FileStoreTable latest = authorizedTable(table.copyWithLatestSchema(), rule);
        int output = latest.rowType().getFieldIndex("f1");
        List<InternalRow> rows = collect(diff(latest, "1,2").withProjection(new int[] {output}));
        if (rule.equals("bigintMask")) {
            assertThat(rows).isEmpty();
        } else {
            assertThat(rows).containsExactly(GenericRow.of(text("5000000000")));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"tenant", "widened"})
    void testHistoricalDiffPreservesUnmaskedIntegers(String rule) throws Exception {
        FileStoreTable table = create();
        write(table, row(16777216, "a", "old"));
        update(table, new String[] {"f0"}, 0, GenericRow.of(16777217));
        table.schemaManager()
                .commitChanges(
                        SchemaChange.updateColumnType("f0", DataTypes.FLOAT()),
                        SchemaChange.addColumn("tenant", DataTypes.STRING()));
        FileStoreTable latest = authorizedTable(table.copyWithLatestSchema(), rule);
        assertThat(collect(diff(latest, "1,2").withProjection(new int[] {1})))
                .containsExactly(GenericRow.of(text("a")));
    }

    @Test
    void testDiffQueryAuthDropStats() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        update(table, new String[] {"f2"}, 0, GenericRow.of(text("changed")));
        ReadBuilder builder =
                diff(authorizedTable(table, "allow"), "1,2")
                        .withFilter(new PredicateBuilder(table.rowType()).equal(0, 0))
                        .withProjection(new int[] {0})
                        .dropStats();
        List<Split> splits = builder.newScan().plan().splits();
        assertThat(((IndexedSplit) splits.get(0)).dataSplit().dataFiles())
                .allSatisfy(file -> assertThat(file.valueStatsCols()).isEmpty());
        assertThat(collect(builder, splits)).containsExactly(GenericRow.of(0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"tenant", "tenantMask"})
    void testDiffQueryAuthWithAddedColumn(String rule) throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        update(table, new String[] {"f2"}, 0, GenericRow.of(text("changed")));
        table.schemaManager().commitChanges(SchemaChange.addColumn("tenant", DataTypes.STRING()));
        FileStoreTable latest = authorizedTable(table.copyWithLatestSchema(), rule);
        List<InternalRow> result = collect(diff(latest, "1,2").withProjection(new int[] {0}));
        if (rule.equals("tenantMask")) {
            assertThat(result).isEmpty();
        } else {
            assertThat(result).containsExactly(GenericRow.of(0));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"allow", "filter", "mask", "deny", "reordered"})
    void testDiffQueryAuth(String rule) throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"), row(1, "b", "old"), row(2, "c", "old"));
        update(
                table,
                new String[] {"f2"},
                0,
                GenericRow.of(text("new")),
                GenericRow.of(text("new")),
                GenericRow.of(text("old")));
        FileStoreTable authorized = authorizedTable(table, rule);
        if (rule.equals("deny")) {
            FileStoreTable protectedTable =
                    authorized.copy(
                            Collections.singletonMap(
                                    CoreOptions.SCAN_PLAN_AUTO_TAG_FOR_READ_TIME_RETAINED.key(),
                                    "1 h"));
            assertThatThrownBy(
                            () ->
                                    collect(
                                            diff(protectedTable, "1,2")
                                                    .withProjection(new int[] {0})))
                    .hasRootCauseMessage("Denied f2");
            assertThat(table.tagManager().tagCount()).isZero();
            return;
        }
        List<InternalRow> rows = collect(diff(authorized, "1,2").withProjection(new int[] {0}));
        if (rule.equals("mask")) {
            assertThat(rows).isEmpty();
        } else if (rule.equals("filter")) {
            assertThat(rows).containsExactly(GenericRow.of(1));
        } else {
            assertThat(rows).containsExactly(GenericRow.of(0), GenericRow.of(1));
        }
    }

    @Test
    void testDiffQueryAuthAfterRollbackWithRowRanges() throws Exception {
        FileStoreTable table = create();
        write(table, row(0, "a", "old"));
        write(table, row(1, "b", "old"));
        Snapshot original = table.latestSnapshot().get();
        update(table, new String[] {"f1"}, 0, GenericRow.of(text("changed")));
        update(table, new String[] {"f2"}, 1, GenericRow.of(text("changed")));
        try (FileStoreCommit commit = table.store().newCommit("restore", table)) {
            assertThat(commit.rollbackToAsLatest(original)).isTrue();
        }

        FileStoreTable authorized = authorizedTable(table, "deny");
        ReadBuilder first = diff(authorized, "4,5").withProjection(new int[] {0});
        ReadBuilder second = diff(authorized, "4,5").withProjection(new int[] {0});
        assertThat(collect(first.withRowRanges(Collections.singletonList(new Range(0, 0)))))
                .containsExactly(GenericRow.of(0));
        assertThatThrownBy(
                        () ->
                                collect(
                                        second.withRowRanges(
                                                Collections.singletonList(new Range(1, 1)))))
                .hasRootCauseMessage("Denied f2");
    }

    private FileStoreTable authorizedTable(FileStoreTable table, String rule) throws Exception {
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<String> filters = null;
        Map<String, String> masks = null;
        if (rule.equals("widened")) {
            filters =
                    Arrays.asList(
                            JsonSerdeUtil.toFlatJson(
                                    builder.isNull(table.rowType().getFieldIndex("tenant"))),
                            JsonSerdeUtil.toFlatJson(
                                    builder.isNotNull(table.rowType().getFieldIndex("f0"))));
        } else if (rule.equals("bigintFilter")) {
            filters =
                    Collections.singletonList(
                            JsonSerdeUtil.toFlatJson(builder.greaterOrEqual(0, 0L)));
        } else if (rule.equals("bigintMask")) {
            masks =
                    Collections.singletonMap(
                            "f0",
                            JsonSerdeUtil.toFlatJson(
                                    new CastTransform(
                                            new FieldRef(
                                                    table.rowType().getField("f1").id(),
                                                    "f1",
                                                    DataTypes.STRING()),
                                            DataTypes.BIGINT())));
        } else if (rule.equals("filter") || rule.equals("tenant")) {
            filters =
                    Collections.singletonList(
                            JsonSerdeUtil.toFlatJson(
                                    rule.equals("filter")
                                            ? builder.equal(0, 1)
                                            : builder.isNull(
                                                    table.rowType().getFieldIndex("tenant"))));
        }
        if (rule.equals("mask") || rule.equals("tenantMask")) {
            String source = rule.equals("mask") ? "f1" : "tenant";
            masks =
                    Collections.singletonMap(
                            "f2",
                            JsonSerdeUtil.toFlatJson(
                                    new FieldTransform(
                                            new FieldRef(
                                                    table.rowType().getField(source).id(),
                                                    source,
                                                    DataTypes.STRING()))));
        }
        TableQueryAuthResult result = new TableQueryAuthResult(filters, masks);
        Catalog authCatalog = Mockito.mock(Catalog.class);
        Mockito.when(authCatalog.authTableQuery(Mockito.any(), Mockito.any()))
                .thenAnswer(
                        call -> {
                            List<String> selected = call.getArgument(1);
                            if (rule.equals("reordered")) {
                                String a = JsonSerdeUtil.toFlatJson(builder.isNotNull(0));
                                String b = JsonSerdeUtil.toFlatJson(builder.isNotNull(1));
                                return new TableQueryAuthResult(
                                        selected.contains("f2")
                                                ? Arrays.asList(b, a)
                                                : Arrays.asList(a, b),
                                        null);
                            }
                            if (rule.equals("deny")
                                    && (selected == null || selected.contains("f2"))) {
                                throw new IllegalArgumentException("Denied f2");
                            }
                            return rule.equals("mask")
                                            && selected != null
                                            && !selected.contains("f2")
                                    ? new TableQueryAuthResult(null, null)
                                    : result;
                        });
        Mockito.when(authCatalog.loadSnapshot(Mockito.any()))
                .thenThrow(new UnsupportedOperationException());
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        identifier(), null, () -> authCatalog, null, null, null, false, false);
        Map<String, String> options = new HashMap<>(table.options());
        options.put("query-auth.enabled", "true");
        return FileStoreTableFactory.create(
                table.fileIO(), table.location(), table.schema().copy(options), environment);
    }

    private FileStoreTable create() throws Exception {
        createTableDefault();
        return getTableDefault();
    }

    private ReadBuilder diff(FileStoreTable table, String between) {
        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", between);
        options.put("incremental-between-scan-mode", "diff");
        return table.copy(options).newReadBuilder();
    }

    private List<InternalRow> collect(ReadBuilder builder) throws Exception {
        return collect(builder, builder.newScan().plan().splits());
    }

    private List<InternalRow> collect(ReadBuilder builder, List<Split> splits) throws Exception {
        // Exercise the same split transfer used between planning and physical readers.
        splits =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(splits), getClass().getClassLoader());
        InternalRowSerializer serializer = new InternalRowSerializer(builder.readType());
        List<InternalRow> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().executeFilter().createReader(splits)) {
            reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        }
        return result;
    }

    private void update(
            FileStoreTable table, String[] columns, long firstRowId, InternalRow... rows)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        builder.newWrite()
                                .withWriteType(table.rowType().project(Arrays.asList(columns)));
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = write.prepareCommit();
            setFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private void deleteRows(FileStoreTable table, long... rowIds) throws Exception {
        List<DataFileMeta> files =
                table.store().newScan().plan().files(FileKind.ADD).stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        table.store().newIndexFileHandler(),
                        table.latestSnapshot().get(),
                        BinaryRow.EMPTY_ROW);
        for (List<DataFileMeta> group :
                new RangeHelper<>(DataFileMeta::nonNullRowIdRange).mergeOverlappingRanges(files)) {
            DataFileMeta anchor = retrieveAnchorFile(group, Function.identity());
            DeletionVector vector = new BitmapDeletionVector();
            boolean changed = false;
            for (long rowId : rowIds) {
                if (anchor.nonNullRowIdRange().from <= rowId
                        && rowId <= anchor.nonNullRowIdRange().to) {
                    vector.delete(rowId - anchor.nonNullFirstRowId());
                    changed = true;
                }
            }
            if (changed) {
                maintainer.notifyNewDeletionVector(anchor.fileName(), vector);
            }
        }
        List<IndexFileMeta> added = new ArrayList<>();
        List<IndexFileMeta> deleted = new ArrayList<>();
        for (IndexManifestEntry entry : maintainer.persist()) {
            (entry.kind() == FileKind.ADD ? added : deleted).add(entry.indexFile());
        }
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    new DataIncrement(
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            Collections.emptyList(),
                                            added,
                                            deleted),
                                    CompactIncrement.emptyIncrement())));
        }
    }

    private static BinaryString text(String value) {
        return value == null ? null : BinaryString.fromString(value);
    }

    private static InternalRow row(int id, String f1, String f2) {
        return GenericRow.of(id, text(f1), text(f2), null);
    }
}
