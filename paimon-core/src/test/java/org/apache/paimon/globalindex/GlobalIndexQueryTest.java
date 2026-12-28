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

package org.apache.paimon.globalindex;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner.IndexMetaFileGroup;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.SplitSerializer;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import javax.annotation.Nullable;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.apache.paimon.globalindex.TextMatchTestUtils.RAW;
import static org.apache.paimon.globalindex.TextMatchTestUtils.SIMPLE;
import static org.apache.paimon.globalindex.TextMatchTestUtils.mockTextIndex;
import static org.apache.paimon.globalindex.TextMatchTestUtils.textFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Tests predicate type preservation and unsupported predicates in index queries. */
class GlobalIndexQueryTest {

    @Test
    void testCompositeNonNullRangeLeavesSmallInAsDataFilter() {
        RowType rowType =
                RowType.of(
                        new DataField(0, "number", DataTypes.INT()),
                        new DataField(1, "category", DataTypes.STRING()));
        PredicateBuilder b = new PredicateBuilder(rowType);
        List<IndexFileMeta> files =
                Arrays.asList(
                        new IndexFileMeta(
                                "btree",
                                "scalar",
                                1,
                                100,
                                new GlobalIndexMeta(0, 99, 0, null, null),
                                null),
                        new IndexFileMeta(
                                "btree",
                                "composite",
                                1,
                                100,
                                new GlobalIndexMeta(0, 99, 1, new int[] {0}, null),
                                null));
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class))).thenReturn(new Path("index"));
        Predicate predicate = PredicateBuilder.and(b.isNotNull(1), b.in(0, Arrays.asList(7, 8)));
        GlobalIndexQuery query =
                GlobalIndexQuery.create(rowType, predicate, files, paths, new Options());
        assertThat(query.hasCompositeQuery()).isTrue();
        assertThat(query.hasScalarQuery()).isFalse();
        assertThat(query.contributingFieldIds(rowType)).containsExactly(1);
    }

    @Test
    void testPlanningDropsAreNotReportedAsComplete() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataField(0, "number", DataTypes.INT()),
                        new DataField(1, "category", DataTypes.STRING()),
                        new DataField(2, "other", DataTypes.INT()));
        PredicateBuilder b = new PredicateBuilder(rowType);
        List<IndexFileMeta> files =
                Collections.singletonList(indexFile("btree", "composite", 0, 99, 1, new int[] {0}));
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class))).thenReturn(new Path("index"));
        GlobalIndexReader reader = mock(GlobalIndexReader.class);
        when(reader.visitComposite(any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.fromRange(new Range(0, 99)))));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), anyLong(), anyList(), any(), any()))
                .thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any(Options.class))).thenReturn(indexer);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("btree")).thenReturn(factory);
            factories
                    .when(
                            () ->
                                    GlobalIndexerFactoryUtils.selectFiles(
                                            any(), anyList(), any(), anyList()))
                    .thenAnswer(invocation -> invocation.getArgument(3));
            for (Predicate filter :
                    Arrays.asList(
                            PredicateBuilder.and(b.isNotNull(1), b.in(0, Arrays.asList(7, 8))),
                            PredicateBuilder.and(b.isNotNull(1), b.equal(2, 7)))) {
                GlobalIndexQuery query =
                        GlobalIndexQuery.create(rowType, filter, files, paths, new Options());
                assertThat(query.hasCompositeQuery()).isTrue();
                List<Range> ranges = Collections.singletonList(new Range(0, 99));
                DataOutputSerializer out = new DataOutputSerializer(256);
                query.serialize(out);
                GlobalIndexQuery restored =
                        GlobalIndexQuery.deserialize(
                                new DataInputDeserializer(out.getCopyOfBuffer()));
                for (GlobalIndexQuery plan :
                        Arrays.asList(query, query.forRanges(ranges), restored)) {
                    GlobalIndexEvaluator.Evaluation evaluated =
                            plan.evaluateWithCoverage(mock(FileIO.class), new Options(), ranges)
                                    .get();
                    assertThat(evaluated.result().results()).isNotEmpty();
                    assertThat(evaluated.allPredicatesEvaluated()).isFalse();
                    assertThat(evaluated.evaluatedPredicates()).isNotEmpty();
                }
            }
            when(reader.visitComposite(any()))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.createEmpty())));
            GlobalIndexEvaluator.Evaluation empty =
                    GlobalIndexQuery.create(rowType, b.isNotNull(1), files, paths, new Options())
                            .evaluateWithCoverage(
                                    mock(FileIO.class),
                                    new Options(),
                                    Collections.singletonList(new Range(0, 99)))
                            .get();
            assertThat(empty.result().results()).isEmpty();
            assertThat(empty.evaluatedPredicates()).isEmpty();
            assertThat(empty.allPredicatesEvaluated()).isTrue();
            assertThat(empty.coveredRanges()).containsExactly(new Range(0, 99));
        }
    }

    @TempDir java.nio.file.Path tempDir;

    private IndexPathFactory localIndexPaths() {
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.newPathFromName(any()))
                .thenAnswer(call -> new Path(tempDir.resolve(call.<String>getArgument(0)).toUri()));
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(
                        call ->
                                paths.newPathFromName(
                                        call.<IndexFileMeta>getArgument(0).fileName()));
        return paths;
    }

    @Test
    void testTextAndBTreeOnSameField() throws Exception {
        RowType type = RowType.of(new DataField(0, "content", DataTypes.STRING()));
        IndexPathFactory paths = localIndexPaths();
        FileIO io = LocalFileIO.create();
        Options options = new Options();
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                new GlobalIndexFileReadWrite(io, paths),
                                "btree",
                                type.getFields(),
                                options);
        BinaryString lake = BinaryString.fromString("lake");
        writer.write(BinaryString.fromString("a lake"), 0);
        writer.write(lake, 1);
        writer.write(BinaryString.fromString("river"), 2);
        Range range = new Range(0, 2);
        List<IndexFileMeta> files =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        io, new CoreOptions(options), range, 0, "btree", writer.finish());
        files.add(textFile("terms", 0, 0, 2, SIMPLE));
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate term = builder.textMatch(0, "lake", false, SIMPLE);
        Predicate comparison = builder.greaterOrEqual(0, lake);
        Map<Predicate, List<Long>> expected = new LinkedHashMap<>();
        expected.put(comparison, Arrays.asList(1L, 2L));
        expected.put(builder.equal(0, lake), Collections.singletonList(1L));
        expected.put(term, Arrays.asList(0L, 1L));
        expected.put(PredicateBuilder.and(term, comparison), Collections.singletonList(1L));
        expected.put(PredicateBuilder.and(comparison, term), Collections.singletonList(1L));
        expected.put(PredicateBuilder.or(term, comparison), Arrays.asList(0L, 1L, 2L));
        RoaringNavigableMap64 eligible = GlobalIndexResult.fromRange(range).results();
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            mockTextIndex(factories, GlobalIndexResult.fromRange(new Range(0, 1)));
            for (Map.Entry<Predicate, List<Long>> entry : expected.entrySet()) {
                GlobalIndexEvaluator.Evaluation evaluation =
                        GlobalIndexQuery.create(type, entry.getKey(), files, paths, options)
                                .evaluateWithCoverage(io, options, null, eligible)
                                .get();
                assertThat(evaluation.result().results())
                        .as(entry.getKey().toString())
                        .containsExactlyElementsOf(entry.getValue());
                assertThat(evaluation.allPredicatesEvaluated()).isTrue();
            }
        }
    }

    @Test
    void testFmAndEsPredicateSupport() {
        RowType type = RowType.of(DataTypes.STRING());
        PredicateBuilder b = new PredicateBuilder(type);
        BinaryString a = BinaryString.fromString("a");
        BinaryString z = BinaryString.fromString("z");
        Predicate between = b.between(0, a, z);
        // Keep IN as a leaf instead of expanding it into an OR of equalities.
        Predicate in = b.in(0, Collections.nCopies(21, a));
        for (Predicate range :
                Arrays.asList(
                        b.greaterThan(0, a),
                        b.greaterOrEqual(0, a),
                        b.lessThan(0, z),
                        b.lessOrEqual(0, z),
                        between,
                        between.negate().get(),
                        new CompoundPredicate(
                                And.INSTANCE,
                                Arrays.asList(b.greaterOrEqual(0, a), b.lessOrEqual(0, z))))) {
            assertThat(create("es-index", type, range, a)).as("%s", range).isNull();
            assertThat(create("fm", type, range, a)).as("%s", range).isNull();
        }
        for (Predicate predicate :
                Arrays.asList(
                        b.equal(0, a),
                        b.notEqual(0, a),
                        in,
                        in.negate().get(),
                        b.startsWith(0, a))) {
            assertThat(create("fm", type, predicate, a)).as("%s", predicate).isNull();
            assertThat(create("es-index", type, predicate, a)).as("%s", predicate).isNotNull();
        }
        for (Predicate predicate : Arrays.asList(b.contains(0, a), b.isNull(0), b.isNotNull(0))) {
            assertThat(create("fm", type, predicate, a)).as("%s", predicate).isNotNull();
            assertThat(create("es-index", type, predicate, a)).as("%s", predicate).isNotNull();
        }
        RowType number = RowType.of(DataTypes.INT());
        assertThat(create("es-index", number, new PredicateBuilder(number).greaterThan(0, 1), 2))
                .isNotNull();
    }

    @Test
    void testFmDoesNotDeclineBitmapEqualityOnEligibleRows() throws Exception {
        RowType type = RowType.of(new DataField(0, "content", DataTypes.STRING()));
        IndexPathFactory paths = localIndexPaths();
        FileIO io = LocalFileIO.create();
        Options options = new Options();
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                new GlobalIndexFileReadWrite(io, paths),
                                "bitmap",
                                type.getFields(),
                                options);
        BinaryString brook = BinaryString.fromString("brook");
        BinaryString river = BinaryString.fromString("river");
        writer.write(brook, 0);
        writer.write(river, 1);
        List<IndexFileMeta> files =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        io,
                        new CoreOptions(options),
                        new Range(0, 1),
                        0,
                        "bitmap",
                        writer.finish());
        files.add(textFile("text", 0, 0, 1, SIMPLE));
        files.add(indexFile("fm", "unused", 0, 0, 0, null));
        Predicate filter = new PredicateBuilder(type).equal(0, river);
        GlobalIndexEvaluator.Evaluation evaluation =
                GlobalIndexQuery.create(type, filter, files, paths, options)
                        .evaluateWithCoverage(
                                io, options, null, RoaringNavigableMap64.bitmapOf(0L, 1L))
                        .get();
        assertThat(evaluation.result().results()).containsExactly(1L);
        assertThat(evaluation.coveredRanges()).containsExactly(new Range(0, 1));
    }

    @Test
    void testComplementaryLeadingBTreeShards() throws Exception {
        RowType type =
                RowType.of(
                        new DataField(0, "content", DataTypes.STRING()),
                        new DataField(1, "title", DataTypes.STRING()));
        IndexPathFactory paths = localIndexPaths();
        FileIO io = LocalFileIO.create();
        Options options = new Options();
        GlobalIndexFileReadWrite storage = new GlobalIndexFileReadWrite(io, paths);
        List<DataField> leading = Collections.singletonList(type.getField("content"));
        GlobalIndexSingleColumnWriter scalar =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                storage, "btree", leading, options);
        GlobalIndexSingleColumnWriter composite =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                storage, "btree", type.getFields(), options);
        BinaryString brook = BinaryString.fromString("brook");
        BinaryString lake = BinaryString.fromString("lake");
        BinaryString river = BinaryString.fromString("river");
        scalar.write(brook, 0);
        scalar.write(lake, 1);
        composite.write(GenericRow.of(brook, lake), 0);
        composite.write(GenericRow.of(river, brook), 1);
        List<IndexFileMeta> files =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        io, new CoreOptions(options), new Range(0, 1), 0, "btree", scalar.finish());
        files.addAll(
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        io,
                        new CoreOptions(options),
                        new Range(2, 3),
                        type.getFields(),
                        "btree",
                        composite.finish(),
                        null));
        files.add(textFile("text", 0, 0, 3, SIMPLE));

        PredicateBuilder b = new PredicateBuilder(type);
        Map<Predicate, List<Long>> expected = new LinkedHashMap<>();
        expected.put(b.equal(0, brook), Arrays.asList(0L, 2L));
        expected.put(
                PredicateBuilder.and(b.greaterOrEqual(0, brook), b.lessThan(0, river)),
                Arrays.asList(0L, 1L, 2L));
        expected.put(b.in(0, Arrays.asList(brook, river)), Arrays.asList(0L, 2L, 3L));
        expected.put(
                PredicateBuilder.and(b.equal(0, brook), b.lessThan(0, river)),
                Arrays.asList(0L, 2L));
        List<Range> all = Collections.singletonList(new Range(0, 3));
        for (Map.Entry<Predicate, List<Long>> entry : expected.entrySet()) {
            GlobalIndexQuery query =
                    GlobalIndexQuery.create(type, entry.getKey(), files, paths, options);
            DataOutputSerializer out = new DataOutputSerializer(256);
            query.forRanges(all).serialize(out);
            GlobalIndexQuery restored =
                    GlobalIndexQuery.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
            assertThat(restored).isEqualTo(query);
            assertThat(restored.coveredRanges()).isEqualTo(all);
            assertThat(restored.indexedRanges()).isEqualTo(all);
            assertThat(restored.isEmpty(all)).isFalse();
            assertThat(restored.evaluate(io, options, all).results())
                    .as("%s", entry.getKey())
                    .containsExactlyElementsOf(entry.getValue());
            for (long id : new long[] {0, 2}) {
                List<Range> split = Collections.singletonList(new Range(id, id));
                assertThat(restored.forRanges(split).evaluate(io, options, split).results())
                        .containsExactly(id);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"FULL,btree", "DETAIL,btree", "FULL,es-index", "DETAIL,es-index"})
    void testUnsupportedFmRangeDoesNotCreateCoverageGap(
            CoreOptions.GlobalIndexSearchMode mode, String otherIndex) {
        FileStoreTable table = mock(FileStoreTable.class, RETURNS_DEEP_STUBS);
        RowType type =
                RowType.of(
                        new DataField(0, "content", DataTypes.STRING()),
                        new DataField(1, "title", DataTypes.STRING()));
        when(table.rowType()).thenReturn(type);
        IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
        when(paths.toPath(any(IndexFileMeta.class))).thenReturn(new Path("index"));
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.nextRowId()).thenReturn(4L);
        DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
        PredicateBuilder builder = new PredicateBuilder(type);
        boolean sameField = "es-index".equals(otherIndex);
        List<IndexFileMeta> files =
                Arrays.asList(
                        indexFile("fm", "fm", 0, 3, 0, null),
                        indexFile(otherIndex, otherIndex, 0, 3, sameField ? 0 : 1, null));
        Predicate filter =
                sameField
                        ? PredicateBuilder.and(
                                builder.equal(0, BinaryString.fromString("brook")),
                                builder.lessThan(0, BinaryString.fromString("river")))
                        : PredicateBuilder.and(
                                builder.greaterThan(0, BinaryString.fromString("a")),
                                builder.contains(1, BinaryString.fromString("lake")));
        DataEvolutionGlobalIndexCoverage coverage =
                new DataEvolutionGlobalIndexCoverage(table, snapshot, null, files, mode, schema);
        List<Range> data = Collections.singletonList(new Range(0, 3));
        assertThat(
                        GlobalIndexQuery.unindexedTextRanges(
                                table, filter, files, data, coverage, schema))
                .isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTextCoverageRequiresEveryFileInGroup(boolean multiFile) throws Exception {
        FileStoreTable table = mock(FileStoreTable.class, RETURNS_DEEP_STUBS);
        RowType type = RowType.of(new DataField(0, "content", DataTypes.STRING()));
        when(table.rowType()).thenReturn(type);
        IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
        when(paths.toPath(any(IndexFileMeta.class))).thenReturn(new Path("index"));
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.nextRowId()).thenReturn(6L);
        List<IndexFileMeta> files = new ArrayList<>();
        if (multiFile) {
            files.add(textFile("simple-part", 0, 0, 2, SIMPLE));
        }
        files.add(textFile("raw", 0, 0, 2, RAW));
        files.add(textFile("simple", 0, 3, 5, SIMPLE));
        Predicate term = new PredicateBuilder(type).textMatch(0, "lake", false, SIMPLE);
        DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
        DataEvolutionGlobalIndexCoverage coverage =
                new DataEvolutionGlobalIndexCoverage(
                        table,
                        snapshot,
                        null,
                        files,
                        CoreOptions.GlobalIndexSearchMode.FULL,
                        schema);
        Range data = new Range(0, 5);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            GlobalIndexer indexer =
                    mockTextIndex(factories, GlobalIndexResult.fromRange(new Range(1, 1)));
            GlobalIndexQuery query =
                    GlobalIndexQuery.create(type, term, files, paths, new Options());
            assertThat(query.coveredRanges()).containsExactly(new Range(3, 5));
            assertThat(
                            DataEvolutionGlobalIndexScanner.hasPartialTextCoverage(
                                    table,
                                    term,
                                    files,
                                    Collections.singletonList(data),
                                    coverage,
                                    schema))
                    .isTrue();
            verifyNoInteractions(indexer);
            for (RoaringNavigableMap64 eligible :
                    Arrays.asList(null, GlobalIndexResult.fromRange(data).results())) {
                GlobalIndexEvaluator.Evaluation evaluation =
                        query.evaluateWithCoverage(
                                        mock(FileIO.class), new Options(), null, eligible)
                                .get();
                assertThat(evaluation.result().results()).containsExactly(4L);
                assertThat(evaluation.coveredRanges()).containsExactly(new Range(3, 5));
                assertThat(evaluation.allPredicatesEvaluated()).isTrue();
            }
        }
    }

    @Test
    void workerReceivesRoutedFilesAfterSplitSerialization() throws Exception {
        RowType rowType = RowType.of(DataTypes.ARRAY(DataTypes.FLOAT()));
        ResultEntry router = CentroidIndexMeta.router(new ResultEntry("router", 0, null), 2);
        ResultEntry shard =
                CentroidIndexMeta.shard(new ResultEntry("shard", 3, new byte[] {42}), 1, 0, 3);
        List<IndexFileMeta> files = new ArrayList<>();
        for (ResultEntry file : Arrays.asList(router, shard)) {
            files.add(
                    new IndexFileMeta(
                            "ivf-pq",
                            new Path(file.filePath()).getName(),
                            100,
                            file.rowCount(),
                            new GlobalIndexMeta(0, 2, 0, null, file.meta()),
                            null));
        }
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(
                        invocation ->
                                new Path(invocation.<IndexFileMeta>getArgument(0).fileName()));
        GlobalIndexQuery plan =
                GlobalIndexQuery.create(
                        rowType,
                        new PredicateBuilder(rowType).isNotNull(0),
                        files,
                        paths,
                        new Options());
        IndexQuerySplit split =
                new IndexQuerySplit(
                        dataSplit(), plan, Collections.emptyMap(), Collections.emptyList());
        IndexQuerySplit restored =
                (IndexQuerySplit) SplitSerializer.deserialize(SplitSerializer.serialize(split));
        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitIsNotNull(any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), anyLong(), anyList(), any(), any()))
                .thenAnswer(
                        invocation -> {
                            List<GlobalIndexIOMeta> selected = invocation.getArgument(1);
                            assertThat(selected).hasSize(2);
                            CentroidIndexFile model = (CentroidIndexFile) selected.get(0);
                            CentroidIndexFile local = (CentroidIndexFile) selected.get(1);
                            assertThat(model.nlist()).isEqualTo(2);
                            assertThat(local.centroid()).isEqualTo(1);
                            assertThat(local.metadata()).containsExactly(42);
                            return reader;
                        });
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any())).thenReturn(indexer);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("ivf-pq")).thenReturn(factory);
            assertThat(restored.evaluate(new LocalFileIO()).rowRanges())
                    .containsExactly(new Range(0, 0));
            verify(reader).visitIsNotNull(any());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "bitmap"})
    void testPrunesSortedFilesBeforeSplitSerialization(String indexType) throws Exception {
        RowType rowType = RowType.of(DataTypes.INT());
        KeySerializer serializer = KeySerializer.create(DataTypes.INT());
        List<IndexFileMeta> files = new ArrayList<>();
        for (int firstKey : new int[] {0, 20, 40}) {
            byte[] first = serializer.serialize(firstKey);
            byte[] last = serializer.serialize(firstKey + 9);
            files.add(
                    new IndexFileMeta(
                            indexType,
                            "file-" + firstKey,
                            100,
                            100,
                            new GlobalIndexMeta(
                                    0,
                                    99,
                                    0,
                                    null,
                                    new SortedIndexFileMeta(first, last, false).serialize()),
                            null));
        }
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(
                        invocation ->
                                new Path(
                                        "index/"
                                                + invocation
                                                        .<IndexFileMeta>getArgument(0)
                                                        .fileName()));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        for (Predicate predicate :
                Arrays.asList(
                        builder.equal(0, 25),
                        PredicateBuilder.and(
                                builder.greaterThan(0, 15), builder.lessThan(0, 35)))) {
            GlobalIndexQuery query =
                    GlobalIndexQuery.create(rowType, predicate, files, paths, new Options());
            assertThat(query).isNotNull();
            DataOutputSerializer out = new DataOutputSerializer(256);
            query.forRanges(Collections.singletonList(new Range(0, 99))).serialize(out);
            String serialized = new String(out.getCopyOfBuffer(), StandardCharsets.ISO_8859_1);
            assertThat(serialized).contains("file-20").doesNotContain("file-0", "file-40");
        }
    }

    @Test
    void testRoutesOverlappingGroupsWithoutDuplicatesOrReordering() throws Exception {
        RowType rowType = RowType.of(DataTypes.INT());
        Predicate predicate = new PredicateBuilder(rowType).equal(0, 1);
        IndexFileMeta tail = indexFile("btree", "tail", 80, 120, 0, null);
        IndexFileMeta nested = indexFile("btree", "nested", 80, 99, 0, null);
        IndexFileMeta longGroup = indexFile("btree", "long", 0, 110, 0, null);
        IndexFileMeta unrelated = indexFile("btree", "unrelated", 30, 40, 0, null);
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(
                        invocation ->
                                new Path(invocation.<IndexFileMeta>getArgument(0).fileName()));
        Options options = new Options();
        GlobalIndexQuery query =
                GlobalIndexQuery.create(
                        rowType,
                        predicate,
                        Arrays.asList(tail, nested, longGroup, unrelated),
                        paths,
                        options);
        GlobalIndexQuery selected =
                query.forRanges(
                        Arrays.asList(
                                new Range(115, 115), new Range(100, 100), new Range(110, 110)));
        GlobalIndexQuery expected =
                GlobalIndexQuery.create(
                        rowType, predicate, Arrays.asList(tail, longGroup), paths, options);
        DataOutputSerializer actualBytes = new DataOutputSerializer(256);
        DataOutputSerializer expectedBytes = new DataOutputSerializer(256);
        selected.serialize(actualBytes);
        expected.serialize(expectedBytes);
        assertThat(actualBytes.getCopyOfBuffer()).isEqualTo(expectedBytes.getCopyOfBuffer());
    }

    @ParameterizedTest
    @CsvSource({"false,false,0", "true,true,0", "false,false,100", "true,true,100"})
    void testBoundedRangeUsesSingleScan(
            boolean lowerInclusive, boolean upperInclusive, long rowOffset) throws Exception {
        RowType rowType = RowType.of(DataTypes.INT());
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate lower = lowerInclusive ? builder.greaterOrEqual(0, 5) : builder.greaterThan(0, 5);
        Predicate upper = upperInclusive ? builder.lessOrEqual(0, 9) : builder.lessThan(0, 9);
        Predicate range = new CompoundPredicate(And.INSTANCE, Arrays.asList(upper, lower));
        Range groupRange = new Range(rowOffset, rowOffset + 99);
        List<Range> scope = Collections.singletonList(new Range(rowOffset, rowOffset));
        List<IndexFileMeta> files = new ArrayList<>();
        for (int firstKey = 0; firstKey < 15; firstKey += 5) {
            files.add(indexFile("btree", "index-" + firstKey, rowOffset, rowOffset + 99, 0, null));
        }
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(
                        invocation ->
                                new Path(invocation.<IndexFileMeta>getArgument(0).fileName()));
        Options options = new Options();
        GlobalIndexQuery plan =
                GlobalIndexQuery.create(rowType, range, files, paths, new Options());
        assertThat(plan).isNotNull();
        IndexQuerySplit split =
                new IndexQuerySplit(dataSplit(), plan, options.toMap(), Collections.emptyList());
        assertThat(SplitSerializer.deserialize(SplitSerializer.serialize(split))).isEqualTo(split);

        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitRange(any(), eq(5), eq(9), eq(lowerInclusive), eq(upperInclusive)))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(
                                        GlobalIndexResult.fromRange(
                                                new Range(
                                                        lowerInclusive ? 5 : 6,
                                                        upperInclusive ? 9 : 8)))));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), eq(100L), anyList(), any(), any()))
                .thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any(Options.class))).thenReturn(indexer);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("btree")).thenReturn(factory);
            List<Range> ranges = Collections.singletonList(groupRange);
            assertThat(plan.evaluate(mock(FileIO.class), options, ranges).results().toRangeList())
                    .containsExactly(
                            new Range(
                                    rowOffset + (lowerInclusive ? 5 : 6),
                                    rowOffset + (upperInclusive ? 9 : 8)));
            verify(indexer)
                    .createReader(
                            any(),
                            argThat(selected -> selected.size() == 3),
                            eq(100L),
                            anyList(),
                            any(),
                            any());
            verify(reader).visitRange(any(), eq(5), eq(9), eq(lowerInclusive), eq(upperInclusive));

            when(reader.visitRange(any(), eq(5), eq(9), eq(lowerInclusive), eq(upperInclusive)))
                    .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
            when(reader.visitGreaterOrEqual(any(), any()))
                    .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
            when(reader.visitGreaterThan(any(), any()))
                    .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
            when(reader.visitLessOrEqual(any(), any()))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.fromRange(new Range(0, 9)))));
            when(reader.visitLessThan(any(), any()))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.fromRange(new Range(0, 8)))));
            DataOutputSerializer serialized = new DataOutputSerializer(256);
            plan.serialize(serialized);
            GlobalIndexQuery restored =
                    GlobalIndexQuery.deserialize(
                            new DataInputDeserializer(serialized.getCopyOfBuffer()));
            DataInputDeserializer rangeInput =
                    new DataInputDeserializer(serialized.getCopyOfBuffer());
            assertThat(rangeInput.readByte()).isEqualTo((byte) 1);
            assertThat(rangeInput.readInt()).isEqualTo(1);
            GlobalIndexQuery rangeLeaf = GlobalIndexQuery.deserialize(rangeInput);
            when(reader.visitLessOrEqual(any(), any()))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.fromRange(new Range(1, 9)))));
            when(reader.visitLessThan(any(), any()))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.fromRange(new Range(1, 8)))));
            GlobalIndexEvaluator.Evaluation emptyRange =
                    rangeLeaf.evaluateWithCoverage(mock(FileIO.class), options, scope).get();
            // Each evaluation should try the combined range only once, even if it is declined.
            verify(reader, times(2))
                    .visitRange(any(), eq(5), eq(9), eq(lowerInclusive), eq(upperInclusive));
            assertThat(emptyRange.result().results()).isEmpty();
            assertThat(emptyRange.coveredRanges()).containsExactly(new Range(rowOffset, rowOffset));
            assertThat(emptyRange.allPredicatesEvaluated()).isTrue();
            when(reader.visitLessOrEqual(any(), any()))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.fromRange(new Range(0, 9)))));
            when(reader.visitLessThan(any(), any()))
                    .thenReturn(
                            CompletableFuture.completedFuture(
                                    Optional.of(GlobalIndexResult.fromRange(new Range(0, 8)))));
            for (GlobalIndexQuery candidate :
                    Arrays.asList(plan, plan.forRanges(ranges), restored)) {
                GlobalIndexEvaluator.Evaluation partial =
                        candidate.evaluateWithCoverage(mock(FileIO.class), options, ranges).get();
                assertThat(partial.allPredicatesEvaluated()).isFalse();
                assertThat(partial.result().results().toRangeList())
                        .containsExactly(
                                new Range(rowOffset, rowOffset + (upperInclusive ? 9 : 8)));
                assertThat(partial.coveredRanges()).containsExactly(groupRange);
                GlobalIndexEvaluator.Evaluation unrestricted =
                        candidate
                                .evaluateWithCoverage(mock(FileIO.class), options, null, null)
                                .get();
                assertThat(unrestricted.coveredRanges()).containsExactly(groupRange);
                assertThat(unrestricted.result().results().toRangeList())
                        .isEqualTo(partial.result().results().toRangeList());
                GlobalIndexEvaluator.Evaluation scoped =
                        candidate.evaluateWithCoverage(mock(FileIO.class), options, scope).get();
                assertThat(scoped.coveredRanges()).containsExactly(new Range(rowOffset, rowOffset));
            }
            GlobalIndexEvaluator.Evaluation uncovered =
                    plan.evaluateWithCoverage(
                                    mock(FileIO.class),
                                    options,
                                    Collections.singletonList(
                                            new Range(rowOffset + 100, rowOffset + 101)))
                            .get();
            assertThat(uncovered.coveredRanges()).isEmpty();
        }

        assertThat(
                        GlobalIndexQuery.create(
                                rowType,
                                PredicateBuilder.or(lower, upper),
                                files,
                                paths,
                                new Options()))
                .isNotNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "bitmap"})
    void testNegativePredicatesRetainNullFilesAndOriginalRowCount(String indexType)
            throws Exception {
        RowType rowType = RowType.of(DataTypes.INT());
        LocalFileIO fileIO = LocalFileIO.create();
        IndexPathFactory paths =
                new IndexPathFactory() {
                    @Override
                    public Path newPathFromName(String name) {
                        return new Path(tempDir.resolve(name).toString());
                    }

                    @Override
                    public Path newPath() {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public boolean isExternalPath() {
                        return false;
                    }

                    @Override
                    public Path toPath(String fileName, @Nullable String externalPath) {
                        return externalPath == null
                                ? newPathFromName(fileName)
                                : new Path(externalPath);
                    }
                };
        GlobalIndexFileReadWrite io = new GlobalIndexFileReadWrite(fileIO, paths);
        List<IndexFileMeta> files = new ArrayList<>();
        for (boolean nulls : new boolean[] {true, false}) {
            GlobalIndexSingleColumnWriter writer =
                    (GlobalIndexSingleColumnWriter)
                            GlobalIndexer.create(
                                            indexType,
                                            Collections.singletonList(rowType.getFields().get(0)),
                                            new Options())
                                    .createWriter(io);
            if (nulls) {
                writer.write(null, 0);
            } else {
                writer.write(1, 1);
                writer.write(2, 2);
            }
            for (ResultEntry entry : writer.finish()) {
                files.add(
                        new IndexFileMeta(
                                indexType,
                                new Path(entry.filePath()).getName(),
                                io.fileSize(entry.filePath()),
                                entry.rowCount(),
                                new GlobalIndexMeta(100, 102, 0, null, entry.meta()),
                                null));
            }
        }
        assertThat(files).hasSize(2);
        PredicateBuilder b = new PredicateBuilder(rowType);
        if ("bitmap".equals(indexType)) {
            List<Object> keys = Arrays.asList(1, 2);
            List<Range> rows = Collections.singletonList(new Range(100, 102));
            for (boolean negated : new boolean[] {false, true}) {
                Predicate filter = negated ? b.notIn(0, keys) : b.in(0, keys);
                GlobalIndexQuery query =
                        GlobalIndexQuery.create(rowType, filter, files, paths, new Options());
                FileIO counting = spy(fileIO);
                assertThat(query.evaluate(counting, new Options(), rows).results().toRangeList())
                        .isEqualTo(
                                negated
                                        ? Collections.emptyList()
                                        : Collections.singletonList(new Range(101, 102)));
                // Open the value file once, plus the null-only file for NOT IN.
                verify(counting, times(negated ? 2 : 1)).newInputStream(any(Path.class));
            }
        }
        List<Predicate> predicates =
                Arrays.asList(b.isNotNull(0), b.notEqual(0, 1), b.notIn(0, Arrays.asList(1, 3)));
        for (int i = 0; i < predicates.size(); i++) {
            GlobalIndexQuery plan =
                    GlobalIndexQuery.create(
                            rowType, predicates.get(i), files, paths, new Options());
            List<Range> ranges = Collections.singletonList(new Range(100, 102));
            assertThat(plan).isNotNull();
            assertThat(plan.evaluate(fileIO, new Options(), ranges).results().toRangeList())
                    .containsExactly(new Range(i == 0 ? 101 : 102, 102));
            List<Range> tail = Collections.singletonList(new Range(102, 102));
            assertThat(
                            plan.forRanges(tail)
                                    .evaluate(fileIO, new Options(), tail)
                                    .results()
                                    .toRangeList())
                    .containsExactly(new Range(102, 102));
        }
    }

    static Stream<Arguments> literals() {
        return Stream.of("btree", "bitmap")
                .flatMap(
                        indexType ->
                                Stream.of(
                                        Arguments.of(indexType, DataTypes.DATE(), 20000),
                                        Arguments.of(indexType, DataTypes.TIME(), 12345),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.TIMESTAMP(6),
                                                Timestamp.fromEpochMillis(-12345678, 123000)),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6),
                                                Timestamp.fromEpochMillis(-12345678, 123000)),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.DECIMAL(10, 2),
                                                Decimal.fromBigDecimal(
                                                        new BigDecimal("123.45"), 10, 2)),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.DECIMAL(38, 18),
                                                Decimal.fromBigDecimal(
                                                        new BigDecimal(
                                                                "12345678901234567890.123456789012345678"),
                                                        38,
                                                        18)),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.DOUBLE(),
                                                Double.POSITIVE_INFINITY),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.DOUBLE(),
                                                Double.NEGATIVE_INFINITY),
                                        Arguments.of(indexType, DataTypes.DOUBLE(), Double.NaN),
                                        Arguments.of(indexType, DataTypes.DOUBLE(), 123.45),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.FLOAT(),
                                                Float.POSITIVE_INFINITY),
                                        Arguments.of(indexType, DataTypes.FLOAT(), Float.NaN),
                                        Arguments.of(
                                                indexType,
                                                DataTypes.STRING(),
                                                BinaryString.fromString("value"))));
    }

    @ParameterizedTest
    @MethodSource("literals")
    void testSplitPreservesPredicateLiterals(String indexType, DataType type, Object literal)
            throws Exception {
        RowType rowType = RowType.of(type);
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate equal = builder.equal(0, literal);
        for (Predicate predicate :
                Arrays.asList(
                        equal,
                        PredicateBuilder.and(equal, builder.isNotNull(0)),
                        PredicateBuilder.or(equal, builder.isNull(0)))) {
            GlobalIndexQuery plan = create(indexType, rowType, predicate, literal);
            assertThat(plan).isNotNull();
            IndexQuerySplit split =
                    new IndexQuerySplit(
                            dataSplit(), plan, Collections.emptyMap(), Collections.emptyList());
            assertThat(SplitSerializer.deserialize(SplitSerializer.serialize(split)))
                    .isEqualTo(split);
            assertThat(
                            (Object)
                                    InstantiationUtil.deserializeObject(
                                            InstantiationUtil.serializeObject(split),
                                            getClass().getClassLoader()))
                    .isEqualTo(split);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void testEmptyShardCannotHideDeclinedLiveShard(boolean reverse, boolean declined)
            throws Exception {
        RowType type = RowType.of(new DataField(0, "name", DataTypes.STRING()));
        Predicate predicate =
                new PredicateBuilder(type)
                        .contains(0, BinaryString.fromString("alpha"))
                        .negate()
                        .get();
        List<IndexFileMeta> files =
                new ArrayList<>(
                        Arrays.asList(
                                indexFile("btree", "live", 0, 9, 0, null),
                                indexFile("btree", "empty", 10, 19, 0, null)));
        if (reverse) {
            Collections.reverse(files);
        }
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(call -> new Path(call.<IndexFileMeta>getArgument(0).fileName()));
        GlobalIndexQuery query =
                GlobalIndexQuery.create(type, predicate, files, paths, new Options());
        GlobalIndexQuery orQuery =
                GlobalIndexQuery.create(
                        type,
                        PredicateBuilder.or(
                                predicate,
                                new PredicateBuilder(type)
                                        .equal(0, BinaryString.fromString("alpha"))),
                        files,
                        paths,
                        new Options());
        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitNotContains(any(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                declined
                                        ? Optional.empty()
                                        : Optional.of(GlobalIndexResult.createEmpty())));
        when(reader.visitEqual(any(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.fromRange(new Range(0, 0)))));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), anyLong(), anyList(), any(), any()))
                .thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any(Options.class))).thenReturn(indexer);
        List<Range> ranges = Collections.singletonList(new Range(0, 19));
        RoaringNavigableMap64 eligible = GlobalIndexResult.fromRange(new Range(0, 9)).results();
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("btree")).thenReturn(factory);
            Optional<GlobalIndexEvaluator.Evaluation> result =
                    query.evaluateWithCoverage(mock(FileIO.class), new Options(), ranges, eligible);
            if (declined) {
                assertThat(result).isEmpty();
                assertThat(
                                orQuery.evaluateWithCoverage(
                                        mock(FileIO.class), new Options(), ranges, eligible))
                        .isEmpty();
            } else {
                assertThat(result.get().result().results()).isEmpty();
                assertThat(result.get().allPredicatesEvaluated()).isTrue();
                assertThat(
                                orQuery.evaluateWithCoverage(
                                                mock(FileIO.class), new Options(), ranges, eligible)
                                        .get()
                                        .result()
                                        .results())
                        .containsExactly(0L);
            }
            assertThat(
                            query.evaluateWithCoverage(
                                    mock(FileIO.class),
                                    new Options(),
                                    ranges,
                                    new RoaringNavigableMap64()))
                    .isEmpty();
            List<Range> outside = Collections.singletonList(new Range(20, 29));
            assertThat(
                            query.forRanges(outside)
                                    .evaluateWithCoverage(
                                            mock(FileIO.class), new Options(), outside, eligible))
                    .isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIndexOutsideEligibleRowsIsNotAnEmptyProof(boolean pruned) throws Exception {
        RowType type = RowType.of(new DataField(0, "id", DataTypes.INT()));
        Predicate predicate = new PredicateBuilder(type).equal(0, 0);
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class))).thenReturn(new Path("index"));
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories
                    .when(
                            () ->
                                    GlobalIndexerFactoryUtils.selectFiles(
                                            any(), anyList(), any(), anyList()))
                    .thenAnswer(call -> pruned ? Collections.emptyList() : call.getArgument(3));
            GlobalIndexQuery query =
                    GlobalIndexQuery.create(
                            type,
                            predicate,
                            Collections.singletonList(indexFile("btree", "deleted", 1, 1, 0, null)),
                            paths,
                            new Options());
            List<Range> ranges = Collections.singletonList(new Range(0, 1));
            RoaringNavigableMap64 eligible = GlobalIndexResult.fromRange(new Range(0, 0)).results();
            DataOutputSerializer out = new DataOutputSerializer(256);
            query.serialize(out);
            GlobalIndexQuery restored =
                    GlobalIndexQuery.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
            for (GlobalIndexQuery plan : Arrays.asList(query, query.forRanges(ranges), restored)) {
                assertThat(
                                plan.evaluateWithCoverage(
                                        mock(FileIO.class), new Options(), ranges, eligible))
                        .isEmpty();
                if (pruned) {
                    GlobalIndexEvaluator.Evaluation empty =
                            plan.evaluateWithCoverage(
                                            mock(FileIO.class),
                                            new Options(),
                                            ranges,
                                            GlobalIndexResult.fromRange(new Range(1, 1)).results())
                                    .get();
                    assertThat(empty.result().results()).isEmpty();
                    assertThat(empty.coveredRanges()).containsExactly(new Range(1, 1));
                    assertThat(empty.allPredicatesEvaluated()).isTrue();
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "bitmap"})
    void testUnsupportedPredicateFailsAtRuntime(String indexType) {
        RowType rowType = RowType.of(DataTypes.DOUBLE());
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate isNaN = builder.isNaN(0);
        Predicate equal = builder.equal(0, 1.0);
        GlobalIndexQuery unsupported = create(indexType, rowType, isNaN, 1.0);
        assertThat(unsupported).isNotNull();
        assertThat(create(indexType, rowType, PredicateBuilder.or(isNaN, equal), 1.0)).isNotNull();
        GlobalIndexQuery and = create(indexType, rowType, PredicateBuilder.and(isNaN, equal), 1.0);
        assertThat(and).isNotNull();

        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitIsNaN(any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), anyLong(), anyList(), any(), any()))
                .thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any(Options.class))).thenReturn(indexer);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load(indexType)).thenReturn(factory);
            assertThatThrownBy(
                            () ->
                                    unsupported.evaluate(
                                            mock(FileIO.class),
                                            new Options(),
                                            Collections.singletonList(new Range(0, 0))))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("does not support predicate");
        }
    }

    private DataSplit dataSplit() {
        DataFileMeta file =
                DataFileMeta.forAppend(
                        "data",
                        1,
                        1,
                        SimpleStats.EMPTY_STATS,
                        0,
                        0,
                        0,
                        Collections.emptyList(),
                        null,
                        null,
                        null,
                        null,
                        0L,
                        null);
        return DataSplit.builder()
                .withSnapshot(1)
                .withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(0)
                .withBucketPath("bucket-0")
                .withDataFiles(Collections.singletonList(file))
                .build();
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 100, 4_294_967_296L})
    void testSparseRankingBitmapKeepsReaderHintsCoarse(long offset) throws Exception {
        long count = 2_000_000;
        Range groupRange = new Range(offset, offset + count - 1);
        RoaringNavigableMap64 eligible =
                new RoaringNavigableMap64() {
                    @Override
                    public List<Range> toRangeList() {
                        throw new AssertionError("Ranking masks must not expand into ranges");
                    }
                };
        for (long row = offset; row <= groupRange.to; row += 2) {
            eligible.add(row);
        }
        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitEqual(any(), eq(1)))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.fromRange(new Range(0, count - 1)))));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), anyLong(), anyList(), any(), any()))
                .thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any(Options.class))).thenReturn(indexer);
        RowType type = RowType.of(DataTypes.INT());
        GlobalIndexQuery query =
                create(
                        "bitmap",
                        type,
                        new PredicateBuilder(type).equal(0, 1),
                        1,
                        offset,
                        groupRange.to);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("bitmap")).thenReturn(factory);
            GlobalIndexEvaluator.Evaluation evaluation =
                    query.evaluateWithCoverage(
                                    mock(FileIO.class),
                                    new Options(),
                                    Collections.singletonList(groupRange),
                                    eligible)
                            .get();
            assertThat(evaluation.allPredicatesEvaluated()).isTrue();
            assertThat(evaluation.result().results().getLongCardinality()).isEqualTo(count / 2);
            assertThat(evaluation.result().andNot(GlobalIndexResult.create(eligible)).results())
                    .isEmpty();
            assertThat(evaluation.coveredRanges()).containsExactly(groupRange);
            assertThat(eligible.getLongCardinality()).isEqualTo(count / 2);
            verify(indexer)
                    .createReader(
                            any(),
                            anyList(),
                            eq(count),
                            eq(Collections.singletonList(new Range(0, count - 1))),
                            any(),
                            any());
        }
    }

    @Test
    void testMergesClippedBitmapShardsAcross32BitBoundary() throws Exception {
        long boundary = 1L << 32;
        RowType type = RowType.of(DataTypes.INT());
        byte[] key = KeySerializer.create(DataTypes.INT()).serialize(1);
        // IS NOT NULL matches each entire shard, including their overlapping rows.
        byte[] meta = new SortedIndexFileMeta(key, key, false).serialize();
        List<IndexFileMeta> files = new ArrayList<>();
        for (long start : new long[] {boundary - 4, boundary + 1}) {
            files.add(
                    new IndexFileMeta(
                            "bitmap",
                            "shard-" + start,
                            1,
                            7,
                            new GlobalIndexMeta(start, start + 6, 0, null, meta),
                            null));
        }
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(call -> new Path(call.<IndexFileMeta>getArgument(0).fileName()));
        Options options = new Options();
        GlobalIndexQuery plan =
                GlobalIndexQuery.create(
                        type, new PredicateBuilder(type).isNotNull(0), files, paths, options);
        List<Range> ranges =
                Arrays.asList(
                        new Range(boundary - 2, boundary + 1),
                        new Range(boundary + 3, boundary + 4));
        GlobalIndexEvaluator.Evaluation evaluation =
                plan.evaluateWithCoverage(mock(FileIO.class), options, ranges).get();
        assertThat(evaluation.result().results())
                .containsExactly(
                        boundary - 2,
                        boundary - 1,
                        boundary,
                        boundary + 1,
                        boundary + 3,
                        boundary + 4);
        assertThat(evaluation.coveredRanges()).containsExactlyElementsOf(ranges);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 100, 4_294_967_296L})
    void testClipsBillionsOfMatchesBeforeMaterializingRanges(long offset) throws Exception {
        long lastRow = 3_000_000_100L;
        RoaringNavigableMap64 rows =
                new RoaringNavigableMap64() {
                    @Override
                    public Iterator<Long> iterator() {
                        throw new AssertionError(
                                "Must clip the index result before offsetting rows");
                    }

                    @Override
                    public List<Range> toRangeList() {
                        throw new AssertionError(
                                "Must clip the index result before expanding ranges");
                    }
                };
        rows.addRange(new Range(0, lastRow));
        rows.andNot(GlobalIndexResult.fromRange(new Range(2, 2)).results());
        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitEqual(any(), eq(1)))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.create(rows))));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), anyLong(), anyList(), any(), any()))
                .thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any(Options.class))).thenReturn(indexer);

        RowType rowType = RowType.of(DataTypes.INT());
        GlobalIndexQuery plan =
                create(
                        "bitmap",
                        rowType,
                        new PredicateBuilder(rowType).equal(0, 1),
                        1,
                        offset,
                        offset + lastRow);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("bitmap")).thenReturn(factory);
            List<Range> first = Collections.singletonList(new Range(offset + 1, offset + 3));
            List<Range> second =
                    Collections.singletonList(
                            new Range(offset + 3_000_000_000L, offset + 3_000_000_004L));
            GlobalIndexResult firstResult =
                    plan.forRanges(first).evaluate(mock(FileIO.class), new Options(), first);
            GlobalIndexResult secondResult =
                    plan.forRanges(second).evaluate(mock(FileIO.class), new Options(), second);
            assertThat(firstResult.results().toRangeList())
                    .containsExactly(
                            new Range(offset + 1, offset + 1), new Range(offset + 3, offset + 3));
            assertThat(secondResult.results().toRangeList()).containsExactlyElementsOf(second);
            assertThat(firstResult.and(secondResult).results().isEmpty()).isTrue();
            List<Range> boundaries =
                    Arrays.asList(
                            new Range(Math.max(0, offset - 1), offset + 1),
                            new Range(offset + lastRow - 1, offset + lastRow + 1));
            assertThat(
                            plan.evaluate(mock(FileIO.class), new Options(), boundaries)
                                    .results()
                                    .toRangeList())
                    .containsExactly(
                            new Range(offset, offset + 1),
                            new Range(offset + lastRow - 1, offset + lastRow));
            List<Range> disjoint =
                    Collections.singletonList(
                            new Range(offset + lastRow + 1, offset + lastRow + 2));
            assertThat(
                            plan.evaluate(mock(FileIO.class), new Options(), disjoint)
                                    .results()
                                    .isEmpty())
                    .isTrue();
            assertThat(
                            plan.evaluate(
                                            mock(FileIO.class),
                                            new Options(),
                                            Collections.emptyList())
                                    .results()
                                    .isEmpty())
                    .isTrue();
            verify(indexer, times(3))
                    .createReader(any(), anyList(), eq(lastRow + 1), anyList(), any(), any());
            verify(reader, times(3)).close();
            assertThat(rows.getLongCardinality()).isEqualTo(lastRow);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "bitmap"})
    void testPushesLocalRangesToIndexer(String indexType) throws Exception {
        RowType rowType = RowType.of(DataTypes.INT());
        GlobalIndexQuery plan =
                create(indexType, rowType, new PredicateBuilder(rowType).equal(0, 1), 1, 100, 199);
        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitEqual(any(), eq(1)))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.fromRange(new Range(0, 99)))));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), anyList(), eq(100L), anyList(), any(), any()))
                .thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(anyList(), any(Options.class))).thenReturn(indexer);
        FileIO fileIO = mock(FileIO.class);
        List<Range> first = Collections.singletonList(new Range(110, 119));
        List<Range> second = Collections.singletonList(new Range(130, 139));

        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load(indexType)).thenReturn(factory);
            assertThat(
                            plan.forRanges(first)
                                    .evaluate(fileIO, new Options(), first)
                                    .results()
                                    .toRangeList())
                    .containsExactlyElementsOf(first);
            assertThat(
                            plan.forRanges(second)
                                    .evaluate(fileIO, new Options(), second)
                                    .results()
                                    .toRangeList())
                    .containsExactlyElementsOf(second);
            verify(indexer)
                    .createReader(
                            any(),
                            anyList(),
                            eq(100L),
                            eq(Collections.singletonList(new Range(10, 19))),
                            any(),
                            any());
            verify(indexer)
                    .createReader(
                            any(),
                            anyList(),
                            eq(100L),
                            eq(Collections.singletonList(new Range(30, 39))),
                            any(),
                            any());
            verify(indexer, times(2))
                    .createReader(any(), anyList(), eq(100L), anyList(), any(), any());
        }
    }

    @Test
    void testManifestFilterMatchesOnlyLeadingFields() {
        RowType rowType = RowType.of(DataTypes.INT(), DataTypes.INT());
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.rowType()).thenReturn(rowType);
        when(table.coreOptions()).thenReturn(new CoreOptions(new Options()));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        int firstId = rowType.getFields().get(0).id();
        int secondId = rowType.getFields().get(1).id();
        IndexManifestEntry composite =
                new IndexManifestEntry(
                        FileKind.ADD,
                        BinaryRow.EMPTY_ROW,
                        0,
                        indexFile("btree", "composite", 0, 99, firstId, new int[] {secondId}));
        IndexManifestEntry dedicated =
                new IndexManifestEntry(
                        FileKind.ADD,
                        BinaryRow.EMPTY_ROW,
                        0,
                        indexFile("bitmap", "dedicated", 0, 99, secondId, null));

        Predicate suffix = builder.equal(1, 7);
        assertThat(
                        DataEvolutionGlobalIndexScanner.indexFileFilter(table, null, suffix)
                                .test(composite))
                .isFalse();
        assertThat(
                        DataEvolutionGlobalIndexScanner.indexFileFilter(table, null, suffix)
                                .test(dedicated))
                .isTrue();
        Predicate prefix = PredicateBuilder.and(builder.equal(0, 1), suffix);
        assertThat(
                        DataEvolutionGlobalIndexScanner.indexFileFilter(table, null, prefix)
                                .test(composite))
                .isTrue();
    }

    @Test
    void testGroupsPreserveIndexTypesRangesAndExtraFields() {
        IndexFileMeta first = indexFile("es-index", "first", 0, 99, 10, new int[] {20});
        IndexFileMeta sameRange = indexFile("es-index", "same-range", 0, 99, 10, new int[] {20});
        IndexFileMeta tail = indexFile("es-index", "tail", 100, 199, 10, new int[] {20});
        IndexFileMeta primary = indexFile("btree", "primary", 0, 99, 20, null);
        IndexFileMeta bitmap = indexFile("bitmap", "bitmap", 0, 99, 20, null);
        Map<Integer, List<IndexMetaFileGroup>> groups =
                DataEvolutionGlobalIndexScanner.groupIndexFiles(
                        Arrays.asList(first, sameRange, tail, primary, bitmap));
        assertThat(groups).containsOnlyKeys(10, 20);
        assertThat(groups.get(10)).hasSize(1);
        assertThat(groups.get(20)).hasSize(1);
        IndexMetaFileGroup extra = groups.get(10).get(0);
        assertThat(extra.extraFields(RowType.of(new DataField(20, "extra", DataTypes.INT()))))
                .extracting(DataField::id)
                .containsExactly(20);
        assertThat(extra.metas().get("es-index"))
                .containsOnlyKeys(new Range(0, 99), new Range(100, 199));
        assertThat(extra.metas().get("es-index").get(new Range(0, 99)))
                .containsExactly(first, sameRange);
        assertThat(extra.metas().get("es-index").get(new Range(100, 199))).containsExactly(tail);
        assertThat(groups.get(20).get(0).metas()).containsOnlyKeys("btree", "bitmap");
    }

    @Test
    void testGroupsAllowSingleAndCompositeIndexesWithTheSamePrimaryField() {
        Map<Integer, List<IndexMetaFileGroup>> groups =
                DataEvolutionGlobalIndexScanner.groupIndexFiles(
                        Arrays.asList(
                                indexFile("btree", "composite", 0, 99, 10, new int[] {20}),
                                indexFile("btree", "single", 100, 199, 10, null)));
        assertThat(groups.get(10)).hasSize(2);
        assertThat(groups).doesNotContainKey(20);
    }

    @Test
    void testPlansAvailableIndexesWithoutTypeChecks() throws Exception {
        RowType rowType = RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        PredicateBuilder builder = new PredicateBuilder(rowType);
        byte[] key = KeySerializer.create(DataTypes.INT()).serialize(1);
        IndexFileMeta supported =
                new IndexFileMeta(
                        "btree",
                        "supported",
                        1,
                        100,
                        new GlobalIndexMeta(
                                0,
                                99,
                                0,
                                null,
                                new SortedIndexFileMeta(key, key, false).serialize()),
                        null);
        IndexFileMeta otherType = indexFile("custom-index", "single", 0, 99, 1, null);
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class))).thenReturn(new Path("index"));
        List<IndexFileMeta> files = Arrays.asList(supported, otherType);

        Predicate supportedLeaf = builder.equal(0, 1);
        Predicate unsupportedLeaf = builder.equal(1, 2);
        GlobalIndexQuery andPlan =
                GlobalIndexQuery.create(
                        rowType,
                        PredicateBuilder.and(supportedLeaf, unsupportedLeaf),
                        files,
                        paths,
                        new Options());
        assertThat(andPlan).isNotNull();
        assertThat(andPlan.contributingFieldIds(rowType)).containsExactlyInAnyOrder(0, 1);
        IndexQuerySplit split =
                new IndexQuerySplit(
                        dataSplit(), andPlan, Collections.emptyMap(), Collections.emptyList());
        assertThat(SplitSerializer.deserialize(SplitSerializer.serialize(split))).isEqualTo(split);
        assertThat(
                        GlobalIndexQuery.create(
                                rowType,
                                PredicateBuilder.or(supportedLeaf, unsupportedLeaf),
                                files,
                                paths,
                                new Options()))
                .isNotNull();
        assertThat(
                        GlobalIndexQuery.create(
                                rowType,
                                supportedLeaf,
                                Arrays.asList(supported, indexFile("fm", "fm", 0, 99, 0, null)),
                                paths,
                                new Options()))
                .isNotNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "custom-index"})
    void testCompositePrefixEligibilityIsSeparateFromScalarDefinitions(String indexType) {
        RowType rowType = RowType.of(DataTypes.INT(), DataTypes.INT());
        PredicateBuilder builder = new PredicateBuilder(rowType);
        IndexFileMeta multi = indexFile(indexType, "multi", 0, 99, 0, new int[] {1});
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(
                        invocation ->
                                new Path(invocation.<IndexFileMeta>getArgument(0).fileName()));
        for (int field : new int[] {0, 1}) {
            Predicate predicate = builder.equal(field, 7);
            GlobalIndexQuery prefix =
                    GlobalIndexQuery.create(
                            rowType,
                            predicate,
                            Collections.singletonList(multi),
                            paths,
                            new Options());
            if (field == 0 && "btree".equals(indexType)) {
                assertThat(prefix).isNotNull();
                assertThat(prefix.hasCompositeQuery()).isTrue();
            } else {
                assertThat(prefix).isNull();
            }
            Range dedicatedRange = new Range(20 + field * 20, 39 + field * 20);
            IndexFileMeta dedicated =
                    indexFile(
                            "btree",
                            "single-" + field,
                            dedicatedRange.from,
                            dedicatedRange.to,
                            field,
                            null);
            GlobalIndexQuery query =
                    GlobalIndexQuery.create(
                            rowType,
                            predicate,
                            Arrays.asList(multi, dedicated),
                            paths,
                            new Options());
            assertThat(query).isNotNull();
            if (field == 0 && "btree".equals(indexType)) {
                // Partial scalar coverage must not replace a fully covered composite prefix.
                assertThat(query.coveredRanges()).containsExactly(new Range(0, 99));
                assertThat(query.hasCompositeQuery()).isTrue();
            } else {
                assertThat(query.coveredRanges()).containsExactly(dedicatedRange);
                assertThat(query.hasCompositeQuery()).isFalse();
            }
        }
    }

    @Test
    void testDedicatedLeadingIndexPreferredOnlyWithCompleteCoverage() {
        RowType rowType = RowType.of(DataTypes.STRING(), DataTypes.STRING());
        Predicate predicate =
                new PredicateBuilder(rowType).equal(0, BinaryString.fromString("lake"));
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(
                        invocation ->
                                new Path(invocation.<IndexFileMeta>getArgument(0).fileName()));
        IndexFileMeta composite = indexFile("btree", "composite", 0, 99, 0, new int[] {1});
        IndexFileMeta first = indexFile("btree", "first", 0, 49, 0, null);
        IndexFileMeta second = indexFile("bitmap", "second", 50, 99, 0, null);
        GlobalIndexQuery partial =
                GlobalIndexQuery.create(
                        rowType, predicate, Arrays.asList(composite, first), paths, new Options());
        assertThat(partial.hasCompositeQuery()).isTrue();
        GlobalIndexQuery withText =
                GlobalIndexQuery.create(
                        rowType,
                        predicate,
                        Arrays.asList(
                                composite,
                                first,
                                textFile("terms", 0, 0, 99, SIMPLE),
                                indexFile("fm", "fm", 0, 99, 0, null)),
                        paths,
                        new Options());
        assertThat(withText.hasCompositeQuery()).isTrue();
        assertThat(withText.coveredRanges()).containsExactly(new Range(0, 99));
        GlobalIndexQuery complete =
                GlobalIndexQuery.create(
                        rowType,
                        predicate,
                        Arrays.asList(composite, first, second),
                        paths,
                        new Options());
        assertThat(complete.hasCompositeQuery()).isFalse();
        assertThat(complete.coveredRanges()).containsExactly(new Range(0, 99));
    }

    @ParameterizedTest
    @CsvSource({
        "index-options,1 gb,true",
        "index-options,0 bytes,false",
        "pk-btree.index.options,1 gb,true"
    })
    void testCompositePlanningUsesResolvedLeadingFieldOptions(
            String suffix, String budget, boolean eligible) {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()},
                        new String[] {"amount", "category"});
        IndexFileMeta composite =
                new IndexFileMeta(
                        "btree",
                        "composite",
                        300L * 1024 * 1024,
                        100,
                        new GlobalIndexMeta(0, 99, 0, new int[] {1}, null),
                        null);
        Options options =
                new Options(
                        Collections.singletonMap(
                                "fields.amount." + suffix,
                                "{\"fallback-scan-max-size\":\"" + budget + "\"}"));
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class))).thenReturn(new Path("index"));
        GlobalIndexQuery query =
                GlobalIndexQuery.create(
                        rowType,
                        new PredicateBuilder(rowType).equal(0, 7),
                        Collections.singletonList(composite),
                        paths,
                        options);
        if (eligible) {
            assertThat(query).isNotNull();
            assertThat(query.hasCompositeQuery()).isTrue();
        } else {
            assertThat(query).isNull();
        }
    }

    private IndexFileMeta indexFile(
            String type, String name, long start, long end, int fieldId, int[] extraFields) {
        return new IndexFileMeta(
                type,
                name,
                1,
                end - start + 1,
                new GlobalIndexMeta(start, end, fieldId, extraFields, null),
                null);
    }

    private GlobalIndexQuery create(
            String indexType, RowType rowType, Predicate predicate, Object literal) {
        return create(indexType, rowType, predicate, literal, 0, 0);
    }

    private GlobalIndexQuery create(
            String indexType,
            RowType rowType,
            Predicate predicate,
            Object literal,
            long firstRow,
            long lastRow) {
        byte[] key = KeySerializer.create(rowType.getFields().get(0).type()).serialize(literal);
        IndexFileMeta file =
                new IndexFileMeta(
                        indexType,
                        "index",
                        1,
                        lastRow - firstRow + 1,
                        new GlobalIndexMeta(
                                firstRow,
                                lastRow,
                                0,
                                null,
                                new SortedIndexFileMeta(key, key, false).serialize()),
                        null);
        IndexPathFactory paths =
                new IndexPathFactory() {
                    @Override
                    public Path newPathFromName(String name) {
                        return new Path("index/" + name);
                    }

                    @Override
                    public Path newPath() {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public boolean isExternalPath() {
                        return false;
                    }

                    @Override
                    public Path toPath(String fileName, @Nullable String externalPath) {
                        return externalPath == null
                                ? newPathFromName(fileName)
                                : new Path(externalPath);
                    }
                };
        return GlobalIndexQuery.create(
                rowType, predicate, Collections.singletonList(file), paths, new Options());
    }
}
