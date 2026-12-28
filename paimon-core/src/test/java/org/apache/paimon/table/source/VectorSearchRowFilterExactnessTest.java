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
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexCoverage;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexerFactory;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.testvector.TestVectorGlobalIndexerFactory;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.globalindex.TextMatchTestUtils.RAW;
import static org.apache.paimon.globalindex.TextMatchTestUtils.SIMPLE;
import static org.apache.paimon.globalindex.TextMatchTestUtils.mockTextIndex;
import static org.apache.paimon.globalindex.TextMatchTestUtils.textFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Vector search with a row filter must rank an exact match set: candidate-only scalar index answers
 * (BTree contains / partially indexed conjunctions) let a non-matching but closer row take a top-k
 * slot, and the engine-side filter cannot recover the matching row afterwards.
 */
public class VectorSearchRowFilterExactnessTest extends TableTestBase {

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testTextGapsBehindCompleteFieldCoverage(String mode) throws Exception {
        FileStoreTable table =
                createTable(
                        "text_gaps_" + mode,
                        schemaBuilder(false)
                                .option(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        mode));
        String[] names = {"lake", "other", "lake shore", "other"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);
        buildAndCommitIdBTreeIndex(table, names.length);
        commitIndex(table, Collections.singletonList(textFile("simple", 1, 0, 1, SIMPLE)));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate term = builder.textMatch(1, "lake", false, SIMPLE);
        Predicate id = builder.lessThan(0, 3);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            mockTextIndex(factories, GlobalIndexResult.fromRange(new Range(0, 0)));
            for (Predicate filter :
                    Arrays.asList(
                            term, PredicateBuilder.and(id, term), PredicateBuilder.or(term, id))) {
                VectorScan.Plan plan =
                        table.newVectorSearchBuilder()
                                .withVectorColumn("vec")
                                .withFilter(filter)
                                .newVectorScan()
                                .scan();
                assertThat(rawRanges(plan)).containsExactly(new Range(2, 3));
            }
            VectorSearchBuilder search =
                    table.newVectorSearchBuilder()
                            .withVectorColumn("vec")
                            .withVector(vectors[0])
                            .withLimit(2)
                            .withFilter(term);
            // A raw vector split can span both the indexed prefix and the text gap.
            IndexVectorSearchSplit indexed =
                    (IndexVectorSearchSplit) search.newVectorScan().scan().splits().get(0);
            RawVectorSearchSplit raw =
                    new RawVectorSearchSplit(
                            Collections.singletonList(new Range(0, 3)),
                            indexed.scalarIndexFiles(),
                            null);
            assertThat(
                            ((DataEvolutionVectorRead) search.newVectorRead())
                                    .rawPreFilter(Collections.singletonList(raw)))
                    .containsExactly(0L, 2L, 3L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testBTreeGapBehindCompleteTextCoverage(String mode) throws Exception {
        FileStoreTable table =
                createTable(
                        "btree_gap_" + mode,
                        schemaBuilder(false)
                                .option(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        mode));
        String[] names = {"a lake", "brook", "lake", "river"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        commitIndex(table, Collections.singletonList(textFile("terms", 1, 0, 3, SIMPLE)));
        buildAndCommitNameBTreeIndex(table, names, new Range(0, 1));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate lake = builder.textMatch(1, "lake", false, SIMPLE);
        Predicate and =
                PredicateBuilder.and(lake, builder.greaterOrEqual(1, BinaryString.fromString("a")));
        Predicate or =
                PredicateBuilder.or(
                        builder.textMatch(1, "nomatch", false, SIMPLE),
                        builder.equal(1, BinaryString.fromString("lake")));
        for (boolean complete : new boolean[] {false, true}) {
            if (complete) {
                buildAndCommitNameBTreeIndex(table, names, new Range(2, 3));
            }
            try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                    mockStatic(GlobalIndexerFactoryUtils.class)) {
                GlobalIndexer text =
                        mockTextIndex(factories, GlobalIndexResult.fromRange(new Range(0, 0)));
                VectorScan.Plan guarded =
                        table.newVectorSearchBuilder()
                                .withVectorColumn("vec")
                                .withFilter(PredicateBuilder.and(lake, builder.isNotNull(1)))
                                .newVectorScan()
                                .scan();
                assertThat(rawRanges(guarded)).isEmpty();
                verifyNoInteractions(text);
                factories.verify(never(), () -> GlobalIndexerFactoryUtils.load("btree"));
                for (Predicate filter : Arrays.asList(and, or)) {
                    VectorScan.Plan plan =
                            table.newVectorSearchBuilder()
                                    .withVectorColumn("vec")
                                    .withFilter(filter)
                                    .newVectorScan()
                                    .scan();
                    assertThat(rawRanges(plan))
                            .isEqualTo(
                                    complete
                                            ? Collections.emptyList()
                                            : Collections.singletonList(new Range(2, 3)));
                }
                if (complete) {
                    verifyNoInteractions(text);
                    factories.verify(never(), () -> GlobalIndexerFactoryUtils.load("btree"));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTextPlanningSkipsReadersForCompleteCoverage(boolean mixed) throws Exception {
        FileStoreTable table =
                createTable(
                        "text_planning",
                        schemaBuilder(false)
                                .option(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        "detail"));
        float[][] vectors = linearVectors(4);
        write(table, new String[] {"lake", "other", "lake", "other"}, vectors);
        buildAndCommitVectorIndex(table, vectors);
        commitIndex(table, Collections.singletonList(textFile("simple", 1, 0, 1, SIMPLE)));
        Predicate term = new PredicateBuilder(table.rowType()).textMatch(1, "lake", false, SIMPLE);
        VectorSearchBuilder search =
                table.newVectorSearchBuilder()
                        .withVectorColumn("vec")
                        .withVector(vectors[0])
                        .withLimit(2)
                        .withFilter(term);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            GlobalIndexer indexer =
                    mockTextIndex(factories, GlobalIndexResult.fromRange(new Range(0, 0)));
            try (MockedStatic<CentroidScalarFilter> centroid =
                    mockStatic(CentroidScalarFilter.class)) {
                IOFunction<CentroidIndexFile, RoaringNavigableMap64> shardFilter = shard -> null;
                centroid.when(() -> CentroidScalarFilter.create(any(), any(), any(), any()))
                        .thenReturn(shardFilter);
                assertThat(rawRanges(search.newVectorScan().scan())).isEmpty();
                verifyNoInteractions(indexer);
            }
            commitIndex(
                    table,
                    Collections.singletonList(textFile("tail", 1, 2, 3, mixed ? RAW : SIMPLE)));
            List<Range> gaps = rawRanges(search.newVectorScan().scan());
            if (mixed) {
                assertThat(gaps).containsExactly(new Range(2, 3));
            } else {
                assertThat(gaps).isEmpty();
                verifyNoInteractions(indexer);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false",
        "full,false",
        "detail,false",
        "fast,true",
        "full,true",
        "detail,true"
    })
    void testCompositeScanRetainsUncoveredConjunct(String mode, boolean deleted) throws Exception {
        FileStoreTable table =
                createTable(
                        "uncovered_composite_" + mode + deleted,
                        schemaBuilder(true)
                                .column("category", DataTypes.STRING())
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                                .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast")
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"));
        String[] names = {"alpha", "beta"};
        float[][] vectors = {{1, 0}, {0, 1}};
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < names.length; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString(names[i]),
                                new GenericArray(vectors[i]),
                                BinaryString.fromString("a")));
            }
            commit.commit(write.prepareCommit());
        }
        buildAndCommitVectorIndex(table, vectors, new Range(0, deleted ? 1 : 0));
        buildAndCommitNameBTreeIndex(table, names);
        buildAndCommitIdBTreeIndex(table, new Range(1, 1));
        if (deleted) {
            DeletionVectorTestUtils.commitDeletionVectors(table, 1L);
        }
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        b.equal(0, 0),
                        b.equal(1, BinaryString.fromString("alpha")),
                        b.equal(3, BinaryString.fromString("a")));
        assertThat(search(table, filter, 1)).containsExactly(0L);

        List<DataField> fields =
                Arrays.asList(
                        table.rowType().getField("name"), table.rowType().getField("category"));
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, "btree", fields, table.coreOptions().toConfiguration());
        for (int i = 0; i < names.length; i++) {
            writer.write(
                    GenericRow.of(BinaryString.fromString(names[i]), BinaryString.fromString("a")),
                    i);
        }
        commitIndex(
                table,
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(0, 1),
                        fields,
                        "btree",
                        writer.finish(),
                        null));
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, null, filter).get()) {
            GlobalIndexEvaluator.Evaluation evaluation =
                    scanner.scanWithCoverage(
                                    filter, GlobalIndexResult.fromRange(new Range(0, 0)).results())
                            .get();
            assertThat(evaluation.result().results()).containsExactly(0L);
            assertThat(evaluation.allPredicatesEvaluated()).isFalse();
            assertThat(
                            new FilteredRowIdReader(
                                            table, table.latestSnapshot().get(), null, filter)
                                    .matchingRowIds(evaluation.result().results()))
                    .containsExactly(0L);
        }
        assertThat(search(table, filter, 1)).containsExactly(0L);
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false",
        "full,false",
        "detail,false",
        "fast,true",
        "full,true",
        "detail,true"
    })
    void testDeclinedLiveShardIsNotHiddenByEmptyShard(String mode, boolean deleted)
            throws Exception {
        FileStoreTable table =
                createTable(
                        "declined_empty_" + mode + deleted,
                        schemaBuilder(false)
                                .column("category", DataTypes.STRING())
                                .column("tag", DataTypes.STRING())
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                                .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast")
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"));
        String[] names = new String[20];
        float[][] vectors = new float[20][2];
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < names.length; i++) {
                names[i] = i == 5 ? "beta" : "alpha";
                vectors[i] =
                        i == 5
                                ? new float[] {1, 0}
                                : i == 0 ? new float[] {0, 1} : new float[] {-1, 0};
                write.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString(names[i]),
                                new GenericArray(vectors[i]),
                                BinaryString.fromString(i == 0 ? "a" : "c"),
                                BinaryString.fromString("b")));
            }
            commit.commit(write.prepareCommit());
        }
        List<DataField> fields =
                Arrays.asList(
                        table.rowType().getField("category"), table.rowType().getField("tag"));
        for (int start : new int[] {0, 10}) {
            Range range = new Range(start, start + 9);
            buildAndCommitNameBTreeIndex(table, names, range);
            GlobalIndexSingleColumnWriter writer =
                    (GlobalIndexSingleColumnWriter)
                            GlobalIndexBuilderUtils.createIndexWriter(
                                    table, "btree", fields, table.coreOptions().toConfiguration());
            for (int i = start; i <= range.to; i++) {
                writer.write(
                        GenericRow.of(
                                BinaryString.fromString(i == 0 ? "a" : "c"),
                                BinaryString.fromString("b")),
                        i - start);
            }
            commitIndex(
                    table,
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            range,
                            fields,
                            "btree",
                            writer.finish(),
                            null));
            if (deleted || start == 0) {
                buildAndCommitVectorIndex(table, vectors, range);
            }
        }
        if (deleted) {
            DeletionVectorTestUtils.commitDeletionVectors(
                    table, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19);
        }
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate declined = b.contains(1, BinaryString.fromString("alpha")).negate().get();
        Predicate exact =
                PredicateBuilder.and(
                        b.equal(3, BinaryString.fromString("a")),
                        b.equal(4, BinaryString.fromString("b")));
        assertThat(search(table, declined, 1)).containsExactly(5L);
        assertThat(search(table, exact, 1)).containsExactly(0L);
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.or(declined, exact),
                        PredicateBuilder.or(exact, declined))) {
            assertThat(search(table, filter, 1)).containsExactly(5L);
            List<GlobalIndexResult> batch =
                    table.newBatchVectorSearchBuilder()
                            .withVectors(new float[][] {{1, 0}, {1, 0}})
                            .withVectorColumn("vec")
                            .withLimit(1)
                            .withFilter(filter)
                            .executeBatchLocal();
            assertThat(batch).hasSize(2);
            for (GlobalIndexResult result : batch) {
                assertThat(result.results()).containsExactly(5L);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false",
        "full,false",
        "detail,false",
        "fast,true",
        "full,true",
        "detail,true"
    })
    void testMixedIndexRangeOutsideRankingRows(String mode, boolean deleted) throws Exception {
        FileStoreTable table =
                createTable(
                        "mixed_range_" + mode + deleted,
                        schemaBuilder(false)
                                .column("category", DataTypes.STRING())
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                                .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast")
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"));
        String[] names = {"alpha", "beta", "gamma"};
        float[][] vectors = {{1, 0}, {0, 1}, {-1, 0}};
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < names.length; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString(names[i]),
                                new GenericArray(vectors[i]),
                                BinaryString.fromString("b")));
            }
            commit.commit(write.prepareCommit());
        }
        buildAndCommitVectorIndex(table, vectors, new Range(0, deleted ? 2 : 0));
        List<DataField> fields =
                Arrays.asList(
                        table.rowType().getField("name"), table.rowType().getField("category"));
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, "btree", fields, table.coreOptions().toConfiguration());
        for (int i = 0; i < names.length; i++) {
            writer.write(
                    GenericRow.of(BinaryString.fromString(names[i]), BinaryString.fromString("b")),
                    i);
        }
        commitIndex(
                table,
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(0, 2),
                        fields,
                        "btree",
                        writer.finish(),
                        null));
        long budget = buildAndCommitIdBitmapIndex(table, new int[][] {{1, 2}, {0}});
        if (deleted) {
            DeletionVectorTestUtils.commitDeletionVectors(table, 1L, 2L);
        }
        table =
                table.copy(
                        Collections.singletonMap(
                                "bitmap-index.fallback-scan-max-size", budget + " b"));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate range =
                new CompoundPredicate(
                        And.INSTANCE, Arrays.asList(b.greaterOrEqual(0, 1), b.lessOrEqual(0, 1)));
        Predicate exact =
                PredicateBuilder.and(
                        b.equal(1, BinaryString.fromString("alpha")),
                        b.equal(3, BinaryString.fromString("b")));
        assertThat(search(table, exact, 1)).containsExactly(0L);
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.or(range, exact), PredicateBuilder.or(exact, range))) {
            assertThat(search(table, filter, 1)).containsExactly(0L);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,false", "true,true", "false,false", "false,true"})
    void testLiveRowFilterReusesDeletionVector(boolean indexed, boolean batch) throws Exception {
        FileStoreTable original =
                createTable(
                        "dv_reuse_" + indexed + batch,
                        schemaBuilder(false)
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"));
        String[] names = {"alpha", "beta"};
        float[][] vectors = {{1, 0}, {0, 1}};
        write(original, names, vectors);
        buildAndCommitVectorIndex(original, vectors);
        if (indexed) {
            buildAndCommitIdBTreeIndex(original, names.length);
        }
        DeletionVectorTestUtils.commitDeletionVectors(original, 1L);
        Set<Path> deletionPaths = new HashSet<>();
        for (Split split : original.newReadBuilder().newScan().plan().splits()) {
            for (DeletionFile file : ((DataSplit) split).deletionFiles().get()) {
                if (file != null) {
                    deletionPaths.add(new Path(file.path()));
                }
            }
        }
        assertThat(deletionPaths).hasSize(1);
        AtomicInteger opens = new AtomicInteger();
        FileIO fileIO = spy(original.fileIO());
        doAnswer(
                        invocation -> {
                            if (deletionPaths.contains(invocation.<Path>getArgument(0))) {
                                opens.incrementAndGet();
                            }
                            return invocation.callRealMethod();
                        })
                .when(fileIO)
                .newInputStream(any(Path.class));
        FileStoreTable table =
                new AppendOnlyFileStoreTable(
                        fileIO,
                        original.location(),
                        original.schema(),
                        original.catalogEnvironment());
        Predicate filter = new PredicateBuilder(table.rowType()).equal(0, 0);
        if (batch) {
            List<GlobalIndexResult> results =
                    table.newBatchVectorSearchBuilder()
                            .withVectors(new float[][] {vectors[0]})
                            .withVectorColumn("vec")
                            .withLimit(1)
                            .withFilter(filter)
                            .executeBatchLocal();
            assertThat(results).hasSize(1);
            assertThat(results.get(0).results()).containsExactly(0L);
        } else {
            assertThat(search(table, filter, 1)).containsExactly(0L);
        }
        // Without a scalar index, exact candidate filtering also reads the data's DV.
        assertThat(opens).hasValue(indexed ? 1 : 2);
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false",
        "full,false",
        "detail,false",
        "fast,true",
        "full,true",
        "detail,true"
    })
    void testDeletedScalarBranchDoesNotExcludeLiveOrMatches(String mode, boolean refine)
            throws Exception {
        FileStoreTable table =
                createTable(
                        "scalar_deleted_or_" + mode + refine,
                        schemaBuilder(refine)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"));
        String[] names = {"alpha", "beta"};
        float[][] vectors = {{1, 0}, {0, 1}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, names.length);
        buildAndCommitNameBTreeIndex(table, names);
        DeletionVectorTestUtils.commitDeletionVectors(table, 1L);

        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate exact = b.equal(0, 0);
        assertThat(search(table, exact, 1)).containsExactly(0L);
        Predicate deleted =
                PredicateBuilder.and(b.equal(0, 1), b.contains(1, BinaryString.fromString("beta")));
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.or(deleted, exact), PredicateBuilder.or(exact, deleted))) {
            assertThat(search(table, filter, 1)).containsExactly(0L);
        }

        Predicate filter = PredicateBuilder.or(deleted, exact);
        VectorSearchBuilder single =
                table.newVectorSearchBuilder()
                        .withVector(vectors[0])
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter);
        BatchVectorSearchBuilder batch =
                table.newBatchVectorSearchBuilder()
                        .withVectors(vectors)
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter);
        VectorScan.Plan singlePlan = transportPlan(single.newVectorScan().scan());
        VectorScan.Plan batchPlan = transportPlan(batch.newVectorScan().scan());
        DeletionVectorTestUtils.commitDeletionVectors(table, 0L, 1L);
        VectorRead reader = single.newVectorRead();
        assertThat(reader.read(singlePlan).results()).containsExactly(0L);
        for (GlobalIndexResult result : batch.newBatchVectorRead().readBatch(batchPlan)) {
            assertThat(result.results()).containsExactly(0L);
        }
        assertThat(reader.read(single.newVectorScan().scan()).results()).isEmpty();
        assertThat(reader.read(singlePlan).results()).containsExactly(0L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testDeclinedRangeBoundIsRefinedBeforeRanking(String mode) throws Exception {
        FileStoreTable table =
                createTable(
                        "scalar_range_bound_" + mode,
                        schemaBuilder(true)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode));
        String[] names = {"alpha", "beta", "gamma"};
        float[][] vectors = {{1, 0}, {0, 1}, {-1, 0}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);
        long budget = buildAndCommitIdBitmapIndex(table);
        table =
                table.copy(
                        Collections.singletonMap(
                                "bitmap-index.fallback-scan-max-size", budget + " b"));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate range = PredicateBuilder.and(b.greaterOrEqual(0, 1), b.lessOrEqual(0, 1));
        Predicate empty =
                PredicateBuilder.and(b.equal(0, 8), b.contains(1, BinaryString.fromString("beta")));
        assertThat(search(table, PredicateBuilder.or(range, empty), 1)).containsExactly(1L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testOrBranchOutsideRankingRange(String mode) throws Exception {
        FileStoreTable table =
                createTable(
                        "scalar_or_outside_" + mode,
                        schemaBuilder(false)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                                .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast"));
        String[] names = {"alpha", "beta"};
        float[][] vectors = {{1, 0}, {0, 1}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors, new Range(0, 0));
        buildAndCommitIdBTreeIndex(table, names.length);
        buildAndCommitNameBTreeIndex(table, names);
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate outside =
                PredicateBuilder.and(b.equal(0, 1), b.contains(1, BinaryString.fromString("beta")));
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.or(outside, b.equal(0, 0)),
                        PredicateBuilder.or(b.equal(0, 0), outside))) {
            assertThat(search(table, filter, 1)).containsExactly(0L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testEmptyScalarBranchDoesNotExcludeExactOrMatches(String mode) throws Exception {
        FileStoreTable table =
                createTable(
                        "scalar_empty_or_" + mode,
                        schemaBuilder(false)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode));
        String[] names = {"alpha", "beta"};
        float[][] vectors = {{0, 0}, {1, 0}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, names.length);
        buildAndCommitNameBTreeIndex(table, names);
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate empty = b.equal(0, 8);
        Predicate exact = b.equal(0, 0);
        for (Predicate sibling :
                Arrays.asList(
                        b.equal(1, BinaryString.fromString(names[1])),
                        b.contains(1, BinaryString.fromString("beta")),
                        b.endsWith(1, BinaryString.fromString("beta")),
                        b.like(1, BinaryString.fromString("%beta")))) {
            for (Predicate dead :
                    Arrays.asList(
                            PredicateBuilder.and(empty, sibling),
                            PredicateBuilder.and(sibling, empty))) {
                for (Predicate filter :
                        Arrays.asList(
                                PredicateBuilder.or(dead, exact),
                                PredicateBuilder.or(exact, dead))) {
                    assertThat(
                                    table.newVectorSearchBuilder()
                                            .withVector(new float[] {0, 0})
                                            .withVectorColumn("vec")
                                            .withLimit(1)
                                            .withFilter(filter)
                                            .executeLocal()
                                            .results())
                            .containsExactly(0L);
                }
            }
        }
        Predicate candidate = b.contains(1, BinaryString.fromString("beta"));
        Predicate live =
                PredicateBuilder.or(PredicateBuilder.and(b.greaterOrEqual(0, 0), candidate), empty);
        FileStoreTable refined =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), "true"));
        for (Predicate needsRefinement :
                Arrays.asList(
                        live,
                        PredicateBuilder.and(
                                b.greaterOrEqual(1, BinaryString.fromString("a")),
                                b.contains(1, BinaryString.fromString("alpha")).negate().get()))) {
            assertThat(
                            table.newVectorSearchBuilder()
                                    .withVector(new float[] {0, 0})
                                    .withVectorColumn("vec")
                                    .withLimit(1)
                                    .withFilter(needsRefinement)
                                    .executeLocal()
                                    .results())
                    .isEmpty();
            assertThat(
                            refined.newVectorSearchBuilder()
                                    .withVector(new float[] {0, 0})
                                    .withVectorColumn("vec")
                                    .withLimit(1)
                                    .withFilter(needsRefinement)
                                    .executeLocal()
                                    .results())
                    .containsExactly(1L);
        }
    }

    @Test
    public void testPostFilterKeepsIndexedRangesOffRawPath() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        String[] names = new String[128];
        float[][] vectors = new float[128][2];
        for (int i = 0; i < names.length; i++) {
            names[i] = i >= 8 ? "match" : "other";
            vectors[i][0] = i;
        }
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("match"));
        VectorScan.Plan plan =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0, 0})
                        .withVectorColumn("vec")
                        .withLimit(2)
                        .withFilter(filter)
                        .newVectorScan()
                        .scan();
        DataEvolutionVectorRead read =
                new DataEvolutionVectorRead(
                        table,
                        null,
                        filter,
                        2,
                        table.rowType().getField("vec"),
                        new float[] {0, 0},
                        Collections.emptyMap()) {
                    @Override
                    protected ScoredGlobalIndexResult readRawSearch(
                            List<Range> ranges,
                            org.apache.paimon.utils.RoaringNavigableMap64 include,
                            GlobalIndexer indexer,
                            float[] query) {
                        throw new AssertionError(
                                "Indexed candidates must be filtered without raw scoring");
                    }
                };
        assertThat(read.read(plan).results()).containsExactly(8L, 9L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    public void testPostFilterFactorAllowsShortResultsWithoutRawRecovery(String scalarMode)
            throws Exception {
        FileStoreTable table =
                createTable(
                        "post_filter_" + scalarMode,
                        schemaBuilder(true)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), scalarMode)
                                .option(
                                        CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR
                                                .key(),
                                        "64"));
        String[] names = new String[128];
        float[][] vectors = new float[128][2];
        for (int i = 0; i < names.length; i++) {
            names[i] = i > 90 ? "match" : "other";
            vectors[i][0] = i;
        }
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, names.length);
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        // One indexed arm and one unindexed arm make the whole OR unevaluable.
        Predicate filter =
                PredicateBuilder.or(
                        predicates.lessThan(0, 0),
                        predicates.equal(1, BinaryString.fromString("match")));
        for (String factor : Arrays.asList("2", "64")) {
            BatchVectorSearchBuilder builder =
                    table.newBatchVectorSearchBuilder()
                            .withVectors(new float[][] {{0, 0}, {127, 0}})
                            .withVectorColumn("vec")
                            .withLimit(2)
                            .withFilter(filter)
                            .withOption(
                                    CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(),
                                    factor);
            VectorScan.Plan captured = builder.newVectorScan().scan();
            assertThat(captured.splits()).noneMatch(split -> split instanceof RawVectorSearchSplit);
            List<VectorSearchSplit> transported = new ArrayList<>();
            for (VectorSearchSplit split : captured.splits()) {
                transported.add(
                        InstantiationUtil.deserializeObject(
                                InstantiationUtil.serializeObject(split),
                                getClass().getClassLoader()));
            }
            VectorScan.Plan restored =
                    new VectorScan.Plan() {
                        @Override
                        public List<VectorSearchSplit> splits() {
                            return transported;
                        }

                        @Override
                        public Snapshot snapshot() {
                            return captured.snapshot();
                        }
                    };
            List<GlobalIndexResult> results = builder.newBatchVectorRead().readBatch(restored);
            assertThat(results.get(0).results())
                    .containsExactly(factor.equals("2") ? new Long[0] : new Long[] {91L, 92L});
            assertThat(results.get(1).results()).containsExactlyInAnyOrder(127L, 126L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    public void testUnsupportedOrWithPartialScalarCoveragePlansNoRaw(String scalarMode)
            throws Exception {
        FileStoreTable table =
                createTable(
                        "unsupported_partial_or_" + scalarMode,
                        schemaBuilder(true)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), scalarMode));
        String[] names = {"other", "other", "other", "other", "other", "other", "match", "other"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, new Range(0, 3));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.or(
                        predicates.lessThan(0, 0),
                        predicates.equal(1, BinaryString.fromString("match")));
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0, 0})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter)
                        .withOption(
                                CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(), "1");
        VectorScan.Plan plan = builder.newVectorScan().scan();
        assertThat(rawRanges(plan)).isEmpty();
        assertThat(builder.newVectorRead().read(plan).results()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    public void testPartialScalarAndUsesContributingCoverageAndQueryMode(String scalarMode)
            throws Exception {
        FileStoreTable table =
                createTable(
                        "partial_scalar_and_" + scalarMode,
                        schemaBuilder(true)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "fast"));
        String[] names = {"other", "match", "other", "other", "other", "other", "match", "other"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, new Range(0, 3));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        predicates.greaterOrEqual(0, 0),
                        predicates.equal(1, BinaryString.fromString("match")));
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {6, 0})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter)
                        .withOption(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), scalarMode);
        VectorScan.Plan plan = transportPlan(builder.newVectorScan().scan());
        if (scalarMode.equals("fast")) {
            assertThat(rawRanges(plan)).isEmpty();
            assertThat(builder.newVectorRead().read(plan).results()).containsExactly(1L);
        } else {
            assertThat(rawRanges(plan)).containsExactly(new Range(4, 7));
            assertThat(builder.newVectorRead().read(plan).results()).containsExactly(6L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    public void testEmptyScalarMatchesStillPlanUncoveredRows(String scalarMode) throws Exception {
        FileStoreTable table =
                createTable(
                        "empty_partial_scalar_" + scalarMode,
                        schemaBuilder(true)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "fast"));
        String[] names = {"other", "other", "other", "other", "other", "other", "match", "other"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, new Range(0, 3));
        Predicate filter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 6);
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {6, 0})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter)
                        .withOption(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), scalarMode);
        VectorScan.Plan plan = builder.newVectorScan().scan();
        assertThat(rawRanges(plan)).containsExactly(new Range(4, 7));
        assertThat(builder.newVectorRead().read(plan).results()).containsExactly(6L);
    }

    @Test
    public void testDeclinedPartialScalarOperatorPlansNoRaw() throws Exception {
        FileStoreTable table =
                createTable(
                        "declined_partial_scalar",
                        schemaBuilder(true)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full")
                                .option("btree-index.fallback-scan-max-size", "0"));
        String[] names = {
            "other-0", "other-1", "other-2", "other-3", "other-4", "other-5", "match", "other-7"
        };
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names, new Range(0, 3));
        Predicate filter =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("match"));
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0, 0})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter)
                        .withOption(
                                CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(), "1");
        VectorScan.Plan plan = builder.newVectorScan().scan();
        assertThat(rawRanges(plan)).isEmpty();
        assertThat(builder.newVectorRead().read(plan).results()).isEmpty();
    }

    @Test
    public void testExplicitRawSourceRetainsScoringDuringPostFilter() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        String[] names = {"other", "other", "match"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("match"));
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0, 0})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter)
                        .withOption(
                                CoreOptions.VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR.key(), "1");
        VectorScan.Plan captured = builder.newVectorScan().scan();
        List<VectorSearchSplit> splits = new ArrayList<>(captured.splits());
        splits.add(
                new RawVectorSearchSplit(
                        Collections.singletonList(new Range(2, 2)),
                        Collections.emptyList(),
                        TestVectorGlobalIndexerFactory.IDENTIFIER));
        VectorScan.Plan plan =
                new VectorScan.Plan() {
                    @Override
                    public List<VectorSearchSplit> splits() {
                        return splits;
                    }

                    @Override
                    public Snapshot snapshot() {
                        return captured.snapshot();
                    }
                };
        assertThat(builder.newVectorRead().read(transportPlan(plan)).results()).containsExactly(2L);
    }

    private VectorScan.Plan transportPlan(VectorScan.Plan captured) throws Exception {
        List<VectorSearchSplit> splits = new ArrayList<>();
        for (VectorSearchSplit split : captured.splits()) {
            splits.add(
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(split), getClass().getClassLoader()));
        }
        return new VectorScan.Plan() {
            @Override
            public List<VectorSearchSplit> splits() {
                return splits;
            }

            @Override
            public Snapshot snapshot() {
                return captured.snapshot();
            }
        };
    }

    private static float[][] linearVectors(int count) {
        float[][] vectors = new float[count][2];
        for (int i = 0; i < count; i++) {
            vectors[i][0] = i;
        }
        return vectors;
    }

    private static List<Range> rawRanges(VectorScan.Plan plan) {
        List<Range> ranges = new ArrayList<>();
        for (VectorSearchSplit split : plan.splits()) {
            if (split instanceof RawVectorSearchSplit) {
                ranges.addAll(((RawVectorSearchSplit) split).rowRanges());
            }
        }
        return Range.sortAndMergeOverlap(ranges, true);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "bad", "2147483648"})
    public void testPostFilterRejectsInvalidCandidateFactor(String value) throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        assertThatThrownBy(
                        () ->
                                table.newVectorSearchBuilder()
                                        .withVector(new float[] {0, 0})
                                        .withVectorColumn("vec")
                                        .withLimit(2)
                                        .withOption(
                                                CoreOptions
                                                        .VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR
                                                        .key(),
                                                value)
                                        .newVectorRead())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Override
    protected Schema schemaDefault() {
        return schemaBuilder(true).build();
    }

    @Test
    public void testPostFilterPinsCandidateReadsAndDeletionVectorsToPlanSnapshot()
            throws Exception {
        FileStoreTable table =
                createTable(
                        "post_filter_snapshot",
                        schemaBuilder(true)
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"));
        String[] names = {"other", "match", "match"};
        float[][] vectors = {{0, 0}, {1, 0}, {2, 0}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        Predicate filter =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("match"));
        VectorSearchBuilder builder =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {0, 0})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(filter);
        VectorScan.Plan oldPlan = builder.newVectorScan().scan();
        DeletionVectorTestUtils.commitDeletionVectors(table, 1L);
        assertThat(builder.newVectorRead().read(oldPlan).results()).containsExactly(1L);
        assertThat(builder.executeLocal().results()).containsExactly(2L);
    }

    /**
     * {@code refine} sets {@code global-index.filter.refine-from-data}, which defaults to false.
     */
    private static Schema.Builder schemaBuilder(boolean refine) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("name", DataTypes.STRING())
                .column("vec", new ArrayType(DataTypes.FLOAT()))
                .option(CoreOptions.BUCKET.key(), "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(
                        CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(),
                        Boolean.toString(refine))
                .option("test.vector.dimension", "2")
                .option("test.vector.metric", "l2");
    }

    private FileStoreTable createTable(String name, Schema.Builder schema) throws Exception {
        Identifier identifier = identifier(name);
        catalog.createTable(identifier, schema.build(), false);
        return getTable(identifier);
    }

    private static org.apache.paimon.utils.RoaringNavigableMap64 search(
            FileStoreTable table, Predicate filter, int limit) {
        return table.newVectorSearchBuilder()
                .withVector(new float[] {1.0f, 0.0f})
                .withVectorColumn("vec")
                .withLimit(limit)
                .withFilter(filter)
                .executeLocal()
                .results();
    }

    @Test
    public void testContainsOnBTreeColumnRanksOnlyMatchingRows() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        // Row 0 is the nearest neighbour of the query but does not contain "zeta".
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);

        Predicate containsZeta =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("zeta"));
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(containsZeta)
                        .executeLocal();

        assertThat(result.results()).containsExactly(1L);
    }

    @ParameterizedTest
    @CsvSource({"full,true", "detail,true", "full,false", "detail,false"})
    public void testPartialCompositeKeepsScalarFilterCoverage(String mode, boolean indexed)
            throws Exception {
        FileStoreTable table =
                createTable(
                        "vector_composite_" + mode + indexed,
                        schemaBuilder(true)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                                .option(CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "full"));
        String[] names = {"alpha", "beta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors, new Range(0, indexed ? 2 : 0));
        buildAndCommitNameBTreeIndex(table, names);
        buildAndCommitIdBTreeIndex(table, names.length);
        List<DataField> fields =
                Arrays.asList(table.rowType().getField("name"), table.rowType().getField("id"));
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, "btree", fields, table.coreOptions().toConfiguration());
        writer.write(GenericRow.of(BinaryString.fromString(names[0]), 0), 0);
        writer.write(GenericRow.of(BinaryString.fromString(names[1]), 1), 1);
        commitIndex(
                table,
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(0, 1),
                        fields,
                        "btree",
                        writer.finish(),
                        null));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate query =
                PredicateBuilder.and(
                        predicates.equal(0, 2),
                        predicates.equal(1, BinaryString.fromString("gamma")));
        assertThat(search(table, query, 1)).containsExactly(2L);
    }

    @Test
    public void testPartiallyIndexedConjunctionRanksOnlyMatchingRows() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, names.length);

        // `id` is indexed, `name` is not: the evaluator drops the second conjunct.
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate partiallyIndexed =
                PredicateBuilder.and(
                        builder.greaterOrEqual(0, 0),
                        builder.equal(1, BinaryString.fromString("beta zeta")));
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(partiallyIndexed)
                        .executeLocal();

        assertThat(result.results()).containsExactly(1L);
    }

    @Test
    public void testOtherCandidateOnlyOperatorsAndEmptyRefinement() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        assertThat(search(table, builder.endsWith(1, BinaryString.fromString("zeta")), 1))
                .containsExactly(1L);
        assertThat(search(table, builder.like(1, BinaryString.fromString("%zeta")), 1))
                .containsExactly(1L);
        // The candidate set is every non-null row; refining it leaves nothing.
        assertThat(search(table, builder.contains(1, BinaryString.fromString("omega")), 3))
                .isEmpty();
        // An OR with a branch no index can evaluate is not narrowed by the index at all.
        assertThat(
                        search(
                                table,
                                PredicateBuilder.or(
                                        builder.equal(0, 1),
                                        builder.equal(1, BinaryString.fromString("x"))),
                                1))
                .doesNotContain(0L, 2L);
    }

    @Test
    public void testCandidatesAreRefinedPerIndexRange() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        // Two vector index ranges; the matching row of each range is not its nearest neighbour.
        String[] names = {"alpha", "beta zeta", "gamma", "delta zeta", "epsilon", "eta"};
        float[][] vectors = {
            {1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}, {0.6f, -0.8f}, {1.0f, 0.1f}, {0.0f, -1.0f}
        };
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors, new Range(0, 2));
        buildAndCommitVectorIndex(table, vectors, new Range(3, 5));
        buildAndCommitNameBTreeIndex(table, names);

        Predicate containsZeta =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("zeta"));
        assertThat(search(table, containsZeta, 2)).containsExactlyInAnyOrder(1L, 3L);
        assertThat(search(table, containsZeta, 10)).containsExactlyInAnyOrder(1L, 3L);
    }

    @Test
    public void testRefinementCombinedWithDeletionVectors() throws Exception {
        Identifier identifier = identifier("vector_refine_dv");
        catalog.createTable(
                identifier,
                schemaBuilder(true)
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier);
        String[] names = {"alpha", "beta zeta", "gamma zeta"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);
        DeletionVectorTestUtils.commitDeletionVectors(table, 1L);

        Predicate containsZeta =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("zeta"));
        assertThat(search(table, containsZeta, 1)).containsExactly(2L);
    }

    @Test
    public void testBatchAndHybridVectorSearchRefineCandidates() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);
        Predicate containsZeta =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("zeta"));

        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {{1.0f, 0.0f}, {0.0f, 1.0f}})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(containsZeta)
                        .executeBatchLocal();
        assertThat(batch).hasSize(2);
        assertThat(batch.get(0).results()).containsExactly(1L);
        assertThat(batch.get(1).results()).containsExactly(1L);

        GlobalIndexResult hybrid =
                table.newHybridSearchBuilder()
                        .addVectorRoute("vec", new float[] {1.0f, 0.0f}, 1)
                        .withFilter(containsZeta)
                        .withLimit(1)
                        .executeLocal();
        assertThat(hybrid.results()).containsExactly(1L);
    }

    // ---------------------------------------------------------------------------------------
    //  global-index.filter.refine-from-data = false (the default)
    // ---------------------------------------------------------------------------------------

    @Test
    public void testRefineFromDataIsOffByDefault() throws Exception {
        FileStoreTable table =
                createTable(
                        "vector_refine_default",
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("name", DataTypes.STRING())
                                .column("vec", new ArrayType(DataTypes.FLOAT()))
                                .option(CoreOptions.BUCKET.key(), "-1")
                                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                                .option("test.vector.dimension", "2")
                                .option("test.vector.metric", "l2"));
        assertThat(table.coreOptions().globalIndexFilterRefineFromData()).isFalse();

        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);

        // Candidates are excluded: never the non-matching row 0, and no data is read.
        Predicate containsZeta =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("zeta"));
        assertThat(search(table, containsZeta, 1)).isEmpty();
    }

    @Test
    void testCompressedExactMatches() {
        int rows = 10_000_000;
        RoaringNavigableMap64 matches = new RoaringNavigableMap64();
        for (int i = 0; i < rows; i += 2) {
            matches.add(i);
        }
        RowType type = RowType.of(DataTypes.STRING());
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate term = builder.matchAny(0, "lake");
        Predicate contains = builder.contains(0, BinaryString.fromString("ake"));
        GlobalIndexEvaluator.Evaluation evaluation = mock(GlobalIndexEvaluator.Evaluation.class);
        when(evaluation.allPredicatesEvaluated()).thenReturn(true);
        when(evaluation.result()).thenReturn(GlobalIndexResult.create(matches));
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(textFile("text", 0, 0, rows - 1, SIMPLE));
        when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(term));
        assertThat(FilteredRowIdReader.isExact(type, term, evaluation, files, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, term, evaluation, files, schema))
                .isSameAs(matches);

        files.add(scalarFile("bitmap", 0, rows - 1));
        when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(contains));
        assertThat(FilteredRowIdReader.isExact(type, contains, evaluation, files, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, contains, evaluation, files, schema))
                .isSameAs(matches);

        files.add(scalarFile("btree", 0, 1000));
        assertThat(FilteredRowIdReader.isExact(type, contains, evaluation, files, schema))
                .isFalse();
        RoaringNavigableMap64 exact =
                FilteredRowIdReader.exactMatches(
                        mock(DataEvolutionGlobalIndexScanner.class),
                        type,
                        contains,
                        evaluation,
                        files,
                        matches,
                        schema);
        assertThat(matches.getLongCardinality()).isEqualTo(rows / 2);
        assertThat(exact.getLongCardinality()).isEqualTo(rows / 2 - 501);
        assertThat(exact.intersects(0, 1001)).isFalse();
        assertThat(RoaringNavigableMap64.and(exact, matches)).isEqualTo(exact);
    }

    @Test
    void testExactMatchesAtLongMax() {
        long end = Long.MAX_VALUE;
        RoaringNavigableMap64 matches = RoaringNavigableMap64.bitmapOf(end - 4, end - 2, end);
        RowType type = RowType.of(DataTypes.STRING());
        Predicate filter = new PredicateBuilder(type).contains(0, BinaryString.fromString("ake"));
        GlobalIndexEvaluator.Evaluation evaluation = mock(GlobalIndexEvaluator.Evaluation.class);
        when(evaluation.allPredicatesEvaluated()).thenReturn(true);
        when(evaluation.result()).thenReturn(GlobalIndexResult.create(matches));
        when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(filter));
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("bitmap", end - 4, end - 4));
        files.add(scalarFile("bitmap", end - 2, end));
        // The gap between the two files contains no hit.
        assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, evaluation, files, schema))
                .isSameAs(matches);
        files.add(scalarFile("btree", end - 1, end));
        assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema)).isFalse();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, evaluation, files, schema))
                .containsExactly(end - 4, end - 2);
        assertThat(matches.contains(end)).isTrue();
    }

    @Test
    void testEsStringRangesRequireRefinement() {
        RowType type = RowType.of(DataTypes.STRING(), DataTypes.INT());
        PredicateBuilder b = new PredicateBuilder(type);
        BinaryString a = BinaryString.fromString("a");
        BinaryString z = BinaryString.fromString("z");
        Predicate between = b.between(0, a, z);
        Set<IndexFileMeta> files =
                new HashSet<>(
                        Arrays.asList(
                                scalarFile("es-index", 0, 0, 3), scalarFile("es-index", 1, 0, 3)));
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);
        GlobalIndexEvaluator.Evaluation evaluation = mock(GlobalIndexEvaluator.Evaluation.class);
        when(evaluation.allPredicatesEvaluated()).thenReturn(true);
        when(evaluation.result()).thenReturn(GlobalIndexResult.fromRange(new Range(0, 3)));
        for (Predicate range :
                Arrays.asList(
                        b.greaterThan(0, a),
                        b.greaterOrEqual(0, a),
                        b.lessThan(0, z),
                        b.lessOrEqual(0, z),
                        between,
                        between.negate().get())) {
            when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(range));
            assertThat(FilteredRowIdReader.isExact(type, range, evaluation, files, schema))
                    .as("%s", range)
                    .isFalse();
            for (String index : Arrays.asList("btree", "bitmap")) {
                Set<IndexFileMeta> covered = new HashSet<>(files);
                covered.add(scalarFile(index, 0, 3));
                assertThat(FilteredRowIdReader.isExact(type, range, evaluation, covered, schema))
                        .as("%s with %s", range, index)
                        .isTrue();
            }
        }
        for (Predicate filter :
                Arrays.asList(b.equal(0, a), b.greaterThan(1, 1), b.between(1, 1, 3))) {
            when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(filter));
            assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema))
                    .as("%s", filter)
                    .isTrue();
        }
    }

    @Test
    void testEsStringRangeWithPartialBTreeCoverage() {
        RowType type = RowType.of(DataTypes.STRING());
        Predicate filter = new PredicateBuilder(type).greaterThan(0, BinaryString.fromString("a"));
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);
        GlobalIndexEvaluator.Evaluation evaluation = mock(GlobalIndexEvaluator.Evaluation.class);
        when(evaluation.allPredicatesEvaluated()).thenReturn(true);
        when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(filter));
        for (long end : new long[] {3, Long.MAX_VALUE}) {
            Set<IndexFileMeta> files = new HashSet<>();
            files.add(scalarFile("es-index", 0, end));
            files.add(scalarFile("btree", end - 1, end));
            when(evaluation.result())
                    .thenReturn(GlobalIndexResult.create(RoaringNavigableMap64.bitmapOf(end)));
            assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema))
                    .isTrue();

            when(evaluation.result())
                    .thenReturn(GlobalIndexResult.create(RoaringNavigableMap64.bitmapOf(0L, end)));
            assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema))
                    .isFalse();
            assertThat(FilteredRowIdReader.exactResultRows(type, filter, evaluation, files, schema))
                    .containsExactly(end);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "bitmap"})
    void testEsStringRangeUsesSortedIndexBeforeRanking(String index) throws Exception {
        // A string range must never open the ES file, even without a native text index.
        FileStoreTable table = mixedIndexTable("full", false, "es-index", index, 0);
        Predicate filter =
                new PredicateBuilder(table.rowType())
                        .greaterThan(1, BinaryString.fromString("lake"));
        assertThat(search(table, filter, 4)).containsExactly(3L);
    }

    @Test
    void testEsEqualityPlanningSkipsReaders() throws Exception {
        FileStoreTable table = mixedIndexTable("full", false, "es-index", "btree", 4);
        Predicate river =
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("river"));
        try (MockedStatic<GlobalIndexerFactoryUtils> factories = mockEsIndex()) {
            VectorScan.Plan plan =
                    table.newVectorSearchBuilder()
                            .withVectorColumn("vec")
                            .withFilter(river)
                            .newVectorScan()
                            .scan();
            assertThat(rawRanges(plan)).isEmpty();
            factories.verify(never(), () -> GlobalIndexerFactoryUtils.load("es-index"));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "full,btree,false", "full,bitmap,false", "detail,btree,false", "detail,bitmap,false",
        "full,btree,true", "full,bitmap,true", "detail,btree,true", "detail,bitmap,true"
    })
    void testPartialSortedIndexBehindEs(String mode, String index, boolean refine)
            throws Exception {
        FileStoreTable table = mixedIndexTable(mode, refine, "es-index", index, 2);
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        BinaryString brook = BinaryString.fromString("brook");
        BinaryString lake = BinaryString.fromString("lake");
        Predicate lower = b.greaterOrEqual(1, brook);
        Predicate upper = b.lessOrEqual(1, lake);
        Predicate between = b.between(1, brook, lake);
        try (MockedStatic<GlobalIndexerFactoryUtils> ignored = mockEsIndex()) {
            assertPartialSearch(
                    table, b.greaterThan(1, BinaryString.fromString("a")), 0L, 1L, 2L, 3L);
            assertPartialSearch(table, between, 1L, 2L);
            assertPartialSearch(table, between.negate().get(), 0L, 3L);
            assertPartialSearch(
                    table,
                    new CompoundPredicate(And.INSTANCE, Arrays.asList(lower, upper)),
                    1L,
                    2L);
            assertPartialSearch(
                    table,
                    new CompoundPredicate(And.INSTANCE, Arrays.asList(upper, lower)),
                    1L,
                    2L);
            assertPartialSearch(
                    table,
                    PredicateBuilder.and(
                            b.equal(1, brook), b.lessThan(1, BinaryString.fromString("river"))),
                    1L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testPartialBTreeBehindFm(String mode) throws Exception {
        FileStoreTable table = mixedIndexTable(mode, false, "fm", "btree", 2);
        assertPartialSearch(
                table,
                new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("brook")),
                1L);
    }

    private static void assertPartialSearch(
            FileStoreTable table, Predicate predicate, Long... expected) {
        VectorSearchBuilder search =
                table.newVectorSearchBuilder()
                        .withVectorColumn("vec")
                        .withVector(new float[] {0, 0})
                        .withFilter(predicate);
        assertThat(rawRanges(search.newVectorScan().scan()))
                .as("%s", predicate)
                .containsExactly(new Range(0, 1));
        assertThat(search.withLimit(4).executeLocal().results())
                .as("%s", predicate)
                .containsExactly(expected);
        assertThat(search.withLimit(1).executeLocal().results())
                .as("%s", predicate)
                .containsExactly(expected[0]);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2, 4})
    void testEsOrKeepsOnlySortedRangeHits(int start) throws Exception {
        FileStoreTable table = mixedIndexTable("full", false, "es-index", "btree", start);
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.or(
                        b.greaterThan(1, BinaryString.fromString("lake")),
                        b.contains(1, BinaryString.fromString("xxx")));
        try (MockedStatic<GlobalIndexerFactoryUtils> ignored = mockEsIndex()) {
            VectorScan.Plan plan =
                    table.newVectorSearchBuilder()
                            .withVectorColumn("vec")
                            .withFilter(filter)
                            .newVectorScan()
                            .scan();
            List<IndexFileMeta> files =
                    ((IndexVectorSearchSplit) plan.splits().get(0)).scalarIndexFiles();
            DataEvolutionIndexSchema schema = new DataEvolutionIndexSchema(table);
            DataEvolutionGlobalIndexCoverage coverage =
                    new DataEvolutionGlobalIndexCoverage(
                            table,
                            plan.snapshot(),
                            null,
                            files,
                            CoreOptions.GlobalIndexSearchMode.FULL,
                            schema);
            // Full-text ranking should read only the gap in a partial sorted index. ES-only
            // candidates stay subject to the refinement setting.
            assertThat(
                            DataEvolutionGlobalIndexScanner.unindexedTextRanges(
                                    table, filter, files, null, coverage, schema))
                    .isEqualTo(
                            start == 2
                                    ? Collections.singletonList(new Range(0, 1))
                                    : Collections.emptyList());
            assertThat(search(table, filter, 4))
                    .containsExactlyElementsOf(
                            start == 4 ? Collections.emptyList() : Collections.singletonList(3L));
        }
    }

    private FileStoreTable mixedIndexTable(
            String mode, boolean refine, String type, String sorted, int start) throws Exception {
        FileStoreTable table =
                createTable(
                        "mixed_indexes",
                        schemaBuilder(refine)
                                .option(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), mode));
        String[] names = {"a lake", "brook", "lake", "river"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        if ("es-index".equals(type)) {
            commitIndex(table, Collections.singletonList(scalarFile(type, 1, 0, 3)));
        } else {
            buildAndCommitNameIndex(table, names, new Range(0, 3), type);
        }
        if (start < names.length) {
            buildAndCommitNameIndex(table, names, new Range(start, 3), sorted);
        }
        return table;
    }

    // Raw splits can still open ES alone. Its string ranges conservatively return all rows.
    private static MockedStatic<GlobalIndexerFactoryUtils> mockEsIndex() {
        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        CompletableFuture<Optional<GlobalIndexResult>> all =
                CompletableFuture.completedFuture(
                        Optional.of(GlobalIndexResult.fromRange(new Range(0, 3))));
        when(reader.visitGreaterThan(any(), any())).thenReturn(all);
        when(reader.visitLessThan(any(), any())).thenReturn(all);
        when(reader.visitBetween(any(), any(), any())).thenReturn(all);
        when(reader.visitNotBetween(any(), any(), any())).thenReturn(all);
        when(reader.visitRange(any(), any(), any(), anyBoolean(), anyBoolean())).thenReturn(all);
        when(reader.visitEqual(any(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.fromRange(new Range(1, 1)))));
        when(reader.visitContains(any(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.createEmpty())));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), any(), anyLong(), any(), any(), any())).thenReturn(reader);
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        when(factory.createForRead(any(), any())).thenReturn(indexer);
        return mockStatic(
                GlobalIndexerFactoryUtils.class,
                call ->
                        "load".equals(call.getMethod().getName())
                                        && "es-index".equals(call.getArgument(0))
                                ? factory
                                : call.callRealMethod());
    }

    @Test
    void testNativeTextMatchesOnEsField() {
        RowType type = RowType.of(new DataField(0, "content", DataTypes.STRING()));
        PredicateBuilder b = new PredicateBuilder(type);
        Predicate brook = b.matchAny(0, "brook");
        Predicate contains = b.contains(0, BinaryString.fromString("iver"));
        Set<IndexFileMeta> files =
                new HashSet<>(
                        Arrays.asList(
                                textFile("text", 0, 0, 3, SIMPLE),
                                scalarFile("es-index", 0, 0, 3)));
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);
        RoaringNavigableMap64 eligible = RoaringNavigableMap64.bitmapOf(0L, 1L, 2L, 3L);
        DataEvolutionGlobalIndexScanner scanner = mock(DataEvolutionGlobalIndexScanner.class);
        GlobalIndexEvaluator.Evaluation match = mock(GlobalIndexEvaluator.Evaluation.class);
        when(match.allPredicatesEvaluated()).thenReturn(true);
        when(match.result()).thenReturn(GlobalIndexResult.fromRange(new Range(1, 1)));
        when(match.evaluatedPredicates()).thenReturn(Collections.singletonList(brook));
        when(scanner.scanWithCoverage(brook, eligible)).thenReturn(Optional.of(match));
        assertThat(
                        FilteredRowIdReader.exactOrMatches(
                                scanner,
                                type,
                                PredicateBuilder.or(brook, contains),
                                files,
                                eligible,
                                schema))
                .containsExactly(1L);
        verify(scanner, never()).scanWithCoverage(contains, eligible);
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner,
                                type,
                                PredicateBuilder.and(b.isNotNull(0), brook),
                                match,
                                files,
                                eligible,
                                schema))
                .containsExactly(1L);
    }

    @Test
    void testExactMatchesExcludesEsIndexFields() {
        RowType type = RowType.of(DataTypes.STRING(), DataTypes.STRING());
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate contains = builder.contains(0, BinaryString.fromString("iver"));
        Predicate titleRange = builder.greaterThan(1, BinaryString.fromString("zzz"));
        Predicate compound = PredicateBuilder.and(contains, titleRange);
        Predicate withTextMatch =
                PredicateBuilder.and(builder.matchAny(0, "brook river"), contains, titleRange);

        RoaringNavigableMap64 matches = RoaringNavigableMap64.bitmapOf(0L, 1L, 3L);
        RoaringNavigableMap64 eligible = RoaringNavigableMap64.bitmapOf(0L, 1L, 2L, 3L);
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);

        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("bitmap", 0, 0, 3));
        files.add(scalarFile("btree", 0, 0, 1));
        files.add(textFile("text", 0, 0, 3, SIMPLE));
        files.add(scalarFile("es-index", 1, 0, 3));

        for (Predicate filter : Arrays.asList(compound, withTextMatch)) {
            GlobalIndexEvaluator.Evaluation evaluation =
                    mock(GlobalIndexEvaluator.Evaluation.class);
            when(evaluation.allPredicatesEvaluated()).thenReturn(true);
            when(evaluation.result()).thenReturn(GlobalIndexResult.create(matches));
            when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(filter));

            assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema))
                    .isFalse();
            assertThat(
                            FilteredRowIdReader.exactMatches(
                                    mock(DataEvolutionGlobalIndexScanner.class),
                                    type,
                                    filter,
                                    evaluation,
                                    files,
                                    eligible,
                                    schema))
                    .isEmpty();
        }

        // A filter that does not touch the ES-indexed field still keeps Bitmap-proven rows.
        GlobalIndexEvaluator.Evaluation contentOnly = mock(GlobalIndexEvaluator.Evaluation.class);
        when(contentOnly.allPredicatesEvaluated()).thenReturn(true);
        when(contentOnly.result()).thenReturn(GlobalIndexResult.create(matches));
        when(contentOnly.evaluatedPredicates()).thenReturn(Collections.singletonList(contains));
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                mock(DataEvolutionGlobalIndexScanner.class),
                                type,
                                contains,
                                contentOnly,
                                files,
                                eligible,
                                schema))
                .containsExactly(3L);
    }

    @Test
    void testExactMatchesWithSparseWideGap() {
        long far = 1L << 38;
        RowType type = RowType.of(DataTypes.STRING());
        Predicate filter = new PredicateBuilder(type).contains(0, BinaryString.fromString("iver"));
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);

        // Two distant shards separated by a 274B-row empty gap.
        RoaringNavigableMap64 sparse = RoaringNavigableMap64.bitmapOf(0L, far + 1);
        GlobalIndexEvaluator.Evaluation sparseEval = mock(GlobalIndexEvaluator.Evaluation.class);
        when(sparseEval.allPredicatesEvaluated()).thenReturn(true);
        when(sparseEval.result()).thenReturn(GlobalIndexResult.create(sparse));
        when(sparseEval.evaluatedPredicates()).thenReturn(Collections.singletonList(filter));
        Set<IndexFileMeta> sparseFiles = new HashSet<>();
        sparseFiles.add(scalarFile("btree", 0, 1));
        sparseFiles.add(scalarFile("bitmap", far, far + 1));

        assertThat(FilteredRowIdReader.isExact(type, filter, sparseEval, sparseFiles, schema))
                .isFalse();
        assertThat(
                        FilteredRowIdReader.exactResultRows(
                                type, filter, sparseEval, sparseFiles, schema))
                .containsExactly(far + 1);
        assertThat(sparse.contains(0L)).isTrue();

        // Dense cluster + distant sparse hit in the same excluded span.
        int denseRows = 10_000_000;
        RoaringNavigableMap64 denseWithGap = new RoaringNavigableMap64();
        for (int i = 0; i < denseRows; i += 2) {
            denseWithGap.add(i);
        }
        denseWithGap.add(far - 2);
        denseWithGap.add(far + 1);
        GlobalIndexEvaluator.Evaluation denseEval = mock(GlobalIndexEvaluator.Evaluation.class);
        when(denseEval.allPredicatesEvaluated()).thenReturn(true);
        when(denseEval.result()).thenReturn(GlobalIndexResult.create(denseWithGap));
        when(denseEval.evaluatedPredicates()).thenReturn(Collections.singletonList(filter));
        Set<IndexFileMeta> denseFiles = new HashSet<>();
        denseFiles.add(scalarFile("btree", 0, denseRows));
        denseFiles.add(scalarFile("bitmap", far, far + 1));

        assertThat(FilteredRowIdReader.exactResultRows(type, filter, denseEval, denseFiles, schema))
                .containsExactly(far + 1);
        assertThat(denseWithGap.getLongCardinality()).isEqualTo(denseRows / 2 + 2);

        // Wide gap reaching Long.MAX_VALUE.
        long end = Long.MAX_VALUE;
        RoaringNavigableMap64 maxSpan = RoaringNavigableMap64.bitmapOf(0L, end - 2, end);
        GlobalIndexEvaluator.Evaluation maxEval = mock(GlobalIndexEvaluator.Evaluation.class);
        when(maxEval.allPredicatesEvaluated()).thenReturn(true);
        when(maxEval.result()).thenReturn(GlobalIndexResult.create(maxSpan));
        when(maxEval.evaluatedPredicates()).thenReturn(Collections.singletonList(filter));
        Set<IndexFileMeta> maxFiles = new HashSet<>();
        maxFiles.add(scalarFile("btree", 0, 1));
        maxFiles.add(scalarFile("bitmap", end - 2, end));
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, maxEval, maxFiles, schema))
                .containsExactly(end - 2, end);
        maxFiles.add(scalarFile("btree", end - 1, end));
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, maxEval, maxFiles, schema))
                .containsExactly(end - 2);
    }

    private static IndexFileMeta scalarFile(String type, long from, long to) {
        return scalarFile(type, 0, from, to);
    }

    private static IndexFileMeta scalarFile(String type, int fieldId, long from, long to) {
        return new IndexFileMeta(
                type,
                type + "_" + fieldId + "_" + from,
                1,
                to - from + 1,
                new GlobalIndexMeta(from, to, fieldId, null, null),
                null);
    }

    @Test
    void testExactBitmapHitsOutsideCandidateRanges() throws Exception {
        FileStoreTable table = createTable("bitmap_exact_ranges", schemaBuilder(false));
        String[] names = {"a lake", "brook", "lake", "river"};
        float[][] vectors = linearVectors(names.length);
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameIndex(table, names, new Range(0, 3), "bitmap");
        buildAndCommitNameBTreeIndex(table, names, new Range(0, 1));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        for (Predicate filter :
                Arrays.asList(
                        builder.contains(1, BinaryString.fromString("iver")),
                        builder.endsWith(1, BinaryString.fromString("iver")),
                        builder.like(1, BinaryString.fromString("%iver")))) {
            assertThat(search(table, filter, 4)).as("%s", filter).containsExactly(3L);
        }
        Predicate and =
                PredicateBuilder.and(
                        builder.contains(1, BinaryString.fromString("ake")),
                        builder.greaterOrEqual(1, BinaryString.fromString("a")));
        assertThat(search(table, and, 4)).containsExactly(2L);
    }

    @Test
    public void testRefineDisabledExcludesEveryCandidateOnlyAnswer() throws Exception {
        FileStoreTable table = createTable("vector_refine_off", schemaBuilder(false));
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        for (Predicate candidateOnly :
                Arrays.asList(
                        builder.contains(1, BinaryString.fromString("zeta")),
                        builder.endsWith(1, BinaryString.fromString("zeta")),
                        builder.like(1, BinaryString.fromString("%zeta")))) {
            assertThat(search(table, candidateOnly, 3)).as(candidateOnly.toString()).isEmpty();
        }

        // Exact answers on the same index are unaffected by the option.
        assertThat(search(table, builder.equal(1, BinaryString.fromString("beta zeta")), 1))
                .containsExactly(1L);
        assertThat(search(table, builder.startsWith(1, BinaryString.fromString("beta")), 1))
                .containsExactly(1L);
        assertThat(
                        search(
                                table,
                                builder.in(
                                        1,
                                        Arrays.asList(
                                                BinaryString.fromString("beta zeta"),
                                                BinaryString.fromString("gamma"))),
                                2))
                .containsExactlyInAnyOrder(1L, 2L);

        // A conjunction with a member no index can evaluate is a superset as well: excluded.
        FileStoreTable partial = createTable("vector_refine_off_partial", schemaBuilder(false));
        write(partial, names, vectors);
        buildAndCommitVectorIndex(partial, vectors);
        buildAndCommitIdBTreeIndex(partial, names.length);
        PredicateBuilder partialBuilder = new PredicateBuilder(partial.rowType());
        assertThat(
                        search(
                                partial,
                                PredicateBuilder.and(
                                        partialBuilder.greaterOrEqual(0, 0),
                                        partialBuilder.equal(
                                                1, BinaryString.fromString("beta zeta"))),
                                3))
                .isEmpty();
        assertThat(search(partial, partialBuilder.greaterOrEqual(0, 1), 1)).containsExactly(1L);
    }

    @Test
    public void testRefineDisabledAppliesToBatchAndHybridSearch() throws Exception {
        FileStoreTable table = createTable("vector_refine_off_batch", schemaBuilder(false));
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitNameBTreeIndex(table, names);
        Predicate containsZeta =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("zeta"));

        List<GlobalIndexResult> batch =
                table.newBatchVectorSearchBuilder()
                        .withVectors(new float[][] {{1.0f, 0.0f}, {0.0f, 1.0f}})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(containsZeta)
                        .executeBatchLocal();
        assertThat(batch).hasSize(2);
        assertThat(batch.get(0).results().isEmpty()).isTrue();
        assertThat(batch.get(1).results().isEmpty()).isTrue();

        GlobalIndexResult hybrid =
                table.newHybridSearchBuilder()
                        .addVectorRoute("vec", new float[] {1.0f, 0.0f}, 1)
                        .withFilter(containsZeta)
                        .withLimit(1)
                        .executeLocal();
        assertThat(hybrid.results().isEmpty()).isTrue();
    }

    @Test
    public void testRefineDisabledKeepsUnindexedColumnsOnTheDataPathInFullMode() throws Exception {
        // The option gates only candidate refinement; rows whose filter column has no index at
        // all still follow scalar-index.search-mode.
        FileStoreTable table =
                createTable(
                        "vector_refine_off_full",
                        schemaBuilder(false)
                                .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full"));
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);

        Predicate nameFilter =
                new PredicateBuilder(table.rowType())
                        .equal(1, BinaryString.fromString("beta zeta"));
        assertThat(search(table, nameFilter, 1)).containsExactly(1L);
    }

    @ParameterizedTest(name = "scalar-index.search-mode={0}")
    @ValueSource(strings = {"fast", "full"})
    public void testFilterOnUnindexedColumn(String scalarMode) throws Exception {
        // No scalar index at all: the filter cannot be answered by any index.
        Identifier identifier = identifier("vector_unindexed_" + scalarMode);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("vec", new ArrayType(DataTypes.FLOAT()))
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), scalarMode)
                        .option("test.vector.dimension", "2")
                        .option("test.vector.metric", "l2")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier);
        String[] names = {"alpha", "beta zeta", "gamma"};
        float[][] vectors = {{1.0f, 0.0f}, {0.6f, 0.8f}, {0.0f, 1.0f}};
        write(table, names, vectors);
        buildAndCommitVectorIndex(table, vectors);

        Predicate nameFilter =
                new PredicateBuilder(table.rowType())
                        .equal(1, BinaryString.fromString("beta zeta"));
        GlobalIndexResult result =
                table.newVectorSearchBuilder()
                        .withVector(new float[] {1.0f, 0.0f})
                        .withVectorColumn("vec")
                        .withLimit(1)
                        .withFilter(nameFilter)
                        .executeLocal();

        // Never a non-matching row; full mode must find the matching one from the data.
        assertThat(result.results()).doesNotContain(0L, 2L);
        if (scalarMode.equals("full")) {
            assertThat(result.results()).containsExactly(1L);
        }
    }

    private void write(FileStoreTable table, String[] names, float[][] vectors) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < names.length; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString(names[i]),
                                new GenericArray(vectors[i])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void buildAndCommitVectorIndex(FileStoreTable table, float[][] vectors)
            throws Exception {
        buildAndCommitVectorIndex(table, vectors, new Range(0, vectors.length - 1));
    }

    /** Indexes {@code vectors[rowRange]} as one index file; local ids start at 0. */
    private void buildAndCommitVectorIndex(FileStoreTable table, float[][] vectors, Range rowRange)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField vectorField = table.rowType().getField("vec");
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestVectorGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(vectorField),
                                options);
        for (long rowId = rowRange.from; rowId <= rowRange.to; rowId++) {
            writer.write(vectors[(int) rowId], rowId - rowRange.from);
        }
        commitIndex(
                table,
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        vectorField.id(),
                        TestVectorGlobalIndexerFactory.IDENTIFIER,
                        writer.finish()));
    }

    private void buildAndCommitNameBTreeIndex(FileStoreTable table, String[] names)
            throws Exception {
        buildAndCommitNameBTreeIndex(table, names, new Range(0, names.length - 1));
    }

    private void buildAndCommitNameBTreeIndex(FileStoreTable table, String[] names, Range rowRange)
            throws Exception {
        buildAndCommitNameIndex(table, names, rowRange, BTreeGlobalIndexerFactory.IDENTIFIER);
    }

    private void buildAndCommitNameIndex(
            FileStoreTable table, String[] names, Range rowRange, String type) throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField nameField = table.rowType().getField("name");
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, type, Collections.singletonList(nameField), options);
        // Both writers need sorted keys.
        Integer[] order = new Integer[(int) rowRange.count()];
        for (int i = 0; i < order.length; i++) {
            order[i] = (int) rowRange.from + i;
        }
        Arrays.sort(order, (a, b) -> names[a].compareTo(names[b]));
        for (int rowId : order) {
            writer.write(BinaryString.fromString(names[rowId]), rowId - rowRange.from);
        }
        commitIndex(
                table,
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        nameField.id(),
                        type,
                        writer.finish()));
    }

    private long buildAndCommitIdBitmapIndex(FileStoreTable table) throws Exception {
        return buildAndCommitIdBitmapIndex(table, new int[][] {{0, 1}, {2}});
    }

    private long buildAndCommitIdBitmapIndex(FileStoreTable table, int[][] parts) throws Exception {
        DataField field = table.rowType().getField("id");
        List<IndexFileMeta> files = new ArrayList<>();
        long firstFileSize = 0;
        for (int[] values : parts) {
            GlobalIndexSingleColumnWriter writer =
                    (GlobalIndexSingleColumnWriter)
                            GlobalIndexBuilderUtils.createIndexWriter(
                                    table,
                                    "bitmap",
                                    Collections.singletonList(field),
                                    table.coreOptions().toConfiguration());
            for (int value : values) {
                writer.write(value, value);
            }
            List<IndexFileMeta> part =
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            new Range(0, 2),
                            field.id(),
                            "bitmap",
                            writer.finish());
            if (files.isEmpty()) {
                firstFileSize = part.get(0).fileSize();
            }
            files.addAll(part);
        }
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.indexIncrement(files),
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
        return firstFileSize;
    }

    private void buildAndCommitIdBTreeIndex(FileStoreTable table, int rowCount) throws Exception {
        buildAndCommitIdBTreeIndex(table, new Range(0, rowCount - 1));
    }

    private void buildAndCommitIdBTreeIndex(FileStoreTable table, Range rowRange) throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField idField = table.rowType().getField("id");
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                BTreeGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(idField),
                                options);
        for (long rowId = rowRange.from; rowId <= rowRange.to; rowId++) {
            writer.write((int) rowId, rowId - rowRange.from);
        }
        commitIndex(
                table,
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        idField.id(),
                        BTreeGlobalIndexerFactory.IDENTIFIER,
                        writer.finish()));
    }

    private static void commitIndex(FileStoreTable table, List<IndexFileMeta> indexFiles)
            throws Exception {
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.indexIncrement(indexFiles),
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }
}
