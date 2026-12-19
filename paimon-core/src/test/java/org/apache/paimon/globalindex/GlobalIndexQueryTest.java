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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner.IndexMetaFileGroup;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexOptions;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.MemorySize;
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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.apache.paimon.utils.SerializationUtils.deserializedBytes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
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
    void testBitmapFallbackBudgetBeforeDistributingQueryToSplits() throws IOException {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.STRING()));
        Predicate contains = builder.contains(0, BinaryString.fromString("a"));
        Options options = new Options();
        options.set(CoreOptions.SCALAR_INDEX_SEARCH_MODE, CoreOptions.GlobalIndexSearchMode.FAST);
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                MemorySize.ofBytes(256));

        // Each shard is 200 bytes. Splitting the query must not grant each shard a new budget.
        GlobalIndexQuery query = bitmapQuery(contains, options);
        assertThat(query.isEmpty(query.indexedRanges())).isFalse();
        List<Range> indexedRanges = Arrays.asList(new Range(0, 0), new Range(10, 10));
        assertThat(query.indexedRanges()).containsExactlyElementsOf(indexedRanges);
        FileIO fileIO = mock(FileIO.class);
        for (Range range : indexedRanges) {
            List<Range> splitRanges = Collections.singletonList(range);
            GlobalIndexQuery splitQuery = query.forRanges(splitRanges);
            assertThat(splitQuery.indexedRanges()).containsExactly(range);
            assertThat(splitQuery.evaluateCandidates(fileIO, options, splitRanges)).isEmpty();
        }
        List<Range> firstShard = Collections.singletonList(indexedRanges.get(0));
        IndexQuerySplit firstSplit =
                new IndexQuerySplit(
                        dataSplit(),
                        query.forRanges(firstShard),
                        options.toMap(),
                        Collections.emptyList());
        IndexQuerySplit restoredSplit =
                (IndexQuerySplit)
                        SplitSerializer.deserialize(SplitSerializer.serialize(firstSplit));
        assertThat(restoredSplit.evaluate(fileIO).rowRanges())
                .containsExactlyElementsOf(firstShard);
        verifyNoInteractions(fileIO);

        // The v1 payload itself must carry the fallback. A rollback reader would ignore
        // any new split options, then skip checkpointed records in a different candidate list.
        DataOutputSerializer out = new DataOutputSerializer(256);
        firstSplit.serialize(out);
        byte[] checkpoint = out.getCopyOfBuffer();
        DataInputDeserializer in = new DataInputDeserializer(checkpoint);
        assertThat(in.readInt()).isEqualTo(1);
        DataSplit.deserialize(in);
        int queryStart = in.getPosition();
        readLegacyQuery(in);
        in.setBuffer(checkpoint, queryStart, checkpoint.length - queryStart);
        GlobalIndexQuery restored = GlobalIndexQuery.deserialize(in);
        assertThat(restored.indexedRanges()).containsExactlyElementsOf(firstShard);
        assertThat(restored.evaluateCandidates(fileIO, new Options(), firstShard)).isEmpty();
        verifyNoInteractions(fileIO);
    }

    @Test
    void testBudgetOnlyAppliesToDictionaryScansAfterPruning() {
        PredicateBuilder builder = new PredicateBuilder(RowType.of(DataTypes.STRING()));
        Options options = new Options();
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                MemorySize.ofBytes(256));
        for (Predicate predicate :
                Arrays.asList(
                        builder.notLike(0, BinaryString.fromString("%a%")),
                        builder.equal(0, BinaryString.fromString("Alpha")),
                        builder.isNotNull(0),
                        builder.in(
                                0,
                                Arrays.asList(
                                        BinaryString.fromString("Alpha"),
                                        BinaryString.fromString("Delta"))),
                        builder.greaterOrEqual(0, BinaryString.fromString("Delta")),
                        builder.contains(0, null))) {
            assertThat(bitmapQuery(predicate, options))
                    .isEqualTo(bitmapQuery(predicate, new Options()));
        }
        Predicate contains = builder.contains(0, BinaryString.fromString("a"));
        assertThat(bitmapQuery(contains, options))
                .isNotEqualTo(bitmapQuery(contains, new Options()));
        options.set(
                BitmapGlobalIndexOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE,
                MemorySize.ofBytes(400));
        assertThat(bitmapQuery(contains, options)).isEqualTo(bitmapQuery(contains, new Options()));
    }

    private GlobalIndexQuery bitmapQuery(Predicate predicate, Options options) {
        RowType rowType = RowType.of(DataTypes.STRING());
        KeySerializer serializer = KeySerializer.create(DataTypes.STRING());
        IndexPathFactory paths = mock(IndexPathFactory.class);
        when(paths.toPath(any(IndexFileMeta.class)))
                .thenAnswer(call -> new Path(call.<IndexFileMeta>getArgument(0).fileName()));
        List<IndexFileMeta> files = new ArrayList<>();
        for (String key : Arrays.asList("Alpha", "Delta")) {
            byte[] encoded = serializer.serialize(BinaryString.fromString(key));
            long rowId = files.size() * 10L;
            files.add(
                    new IndexFileMeta(
                            "bitmap",
                            key,
                            200,
                            1,
                            new GlobalIndexMeta(
                                    rowId,
                                    rowId,
                                    0,
                                    null,
                                    new SortedIndexFileMeta(encoded, encoded, false).serialize()),
                            null));
        }
        GlobalIndexQuery query = GlobalIndexQuery.create(rowType, predicate, files, paths, options);
        return query.planForSplits(new CoreOptions(options)).forRanges(query.indexedRanges());
    }

    private static void readLegacyQuery(DataInputDeserializer in) throws IOException {
        int tag = in.readByte();
        if (tag != 0) {
            assertThat(tag).isIn(1, 2);
            int children = in.readInt();
            for (int i = 0; i < children; i++) {
                readLegacyQuery(in);
            }
            return;
        }
        deserializedBytes(in);
        int groups = in.readInt();
        for (int i = 0; i < groups; i++) {
            GlobalIndexQuery.readString(in);
            GlobalIndexQuery.readString(in);
            int extraFields = in.readInt();
            for (int j = 0; j < extraFields; j++) {
                GlobalIndexQuery.readString(in);
            }
            in.readLong();
            in.readLong();
            int files = in.readInt();
            for (int j = 0; j < files; j++) {
                GlobalIndexQuery.readString(in);
                in.readLong();
                in.readLong();
                if (in.readBoolean()) {
                    deserializedBytes(in);
                }
            }
        }
    }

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
        RowType rowType = RowType.of(DataTypes.INT(), DataTypes.INT());
        Predicate predicate = new PredicateBuilder(rowType).equal(0, 7);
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
