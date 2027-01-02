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
import org.apache.paimon.geo.WkbTestUtils;
import org.apache.paimon.globalindex.ConstantGlobalIndexReader;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexerFactory;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.testfulltext.TestFullTextGlobalIndexerFactory;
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
import org.apache.paimon.predicate.TextMatch;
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
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Vector search with a row filter must rank an exact match set: candidate-only scalar index answers
 * (BTree contains / partially indexed conjunctions) let a non-matching but closer row take a top-k
 * slot, and the engine-side filter cannot recover the matching row afterwards.
 */
public class VectorSearchRowFilterExactnessTest extends TableTestBase {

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
    @CsvSource({
        "fast,false",
        "fast,true",
        "full,false",
        "full,true",
        "detail,false",
        "detail,true"
    })
    void testVectorMixedOrWithActiveEsRange(String mode, boolean refine) throws Exception {
        FileStoreTable table =
                createTable(
                        "mixed_or_" + mode + refine,
                        schemaBuilder(refine)
                                .column("category", DataTypes.STRING())
                                .option(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        mode));
        String[] names = {"lake", "other"};
        float[][] vectors = linearVectors(2);
        writeCategorizedRows(table, names, new String[] {"left", "right"}, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitIdBTreeIndex(table, 2);
        buildAndCommitStringIndex(table, "name", names, new Range(0, 1), "bitmap");

        // Row 1 is nearest, but only row 0 satisfies the filter.
        withMixedOrFilter(
                table, 3, filter -> assertThat(search(table, filter, 1)).containsExactly(0L));
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false",
        "fast,true",
        "full,false",
        "full,true",
        "detail,false",
        "detail,true"
    })
    void testVectorWithCandidateStringMatches(String mode, boolean refine) throws Exception {
        FileStoreTable table =
                createTable(
                        "candidate_strings",
                        schemaBuilder(refine)
                                .column("category", DataTypes.STRING())
                                .option(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        mode));
        String[] categories = {"water", "water", "water", "land"};
        float[][] vectors = linearVectors(4);
        writeCategorizedRows(
                table, new String[] {"lake", "sea", "bay", "hill"}, categories, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitStringIndex(table, "category", categories, new Range(0, 3), "bitmap");
        checkCandidateStringMatches(table, (filter, limit) -> search(table, filter, limit));
    }

    private static List<Predicate> lakePredicates(PredicateBuilder builder) {
        return Arrays.asList(
                builder.equal(1, BinaryString.fromString("lake")),
                builder.contains(1, BinaryString.fromString("ak")),
                builder.endsWith(1, BinaryString.fromString("ke")),
                builder.like(1, BinaryString.fromString("l_ke")));
    }

    static void checkCandidateStringMatches(
            FileStoreTable table, BiFunction<Predicate, Integer, RoaringNavigableMap64> search)
            throws Exception {
        commitIndex(table, Collections.singletonList(scalarFile("es-index", 1, 0, 3)));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate river = builder.equal(1, BinaryString.fromString("river"));
        Predicate land = builder.equal(3, BinaryString.fromString("land"));
        GlobalIndexReader reader =
                spy(
                        new ConstantGlobalIndexReader(
                                GlobalIndexResult.createCandidates(
                                        RoaringNavigableMap64.bitmapOf(0, 1, 2, 3))));
        GlobalIndexerFactory es = esFactory(4, ignored -> reader);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class, CALLS_REAL_METHODS)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("es-index")).thenReturn(es);
            for (Predicate lake : lakePredicates(builder)) {
                RoaringNavigableMap64 matches = search.apply(lake, 4);
                if (table.coreOptions().globalIndexFilterRefineFromData()) {
                    assertThat(matches).as("%s", lake).containsExactly(0L);
                } else {
                    assertThat(matches).as("%s", lake).isEmpty();
                }
            }
            for (int limit : new int[] {1, 4}) {
                assertThat(search.apply(PredicateBuilder.and(river, land), limit)).isEmpty();
                assertThat(search.apply(PredicateBuilder.or(river, land), limit))
                        .containsExactly(3L);
            }
            verify(reader, atLeastOnce()).visitEqual(any(), eq(BinaryString.fromString("river")));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testVectorKeepsExactEsHits(boolean mixedShards) throws Exception {
        FileStoreTable table = createTable("exact_es", schemaBuilder(false));
        float[][] vectors = linearVectors(6);
        write(table, new String[] {"lake", "sea", "bay", "hill", "river", "brook"}, vectors);
        buildAndCommitVectorIndex(table, vectors);
        checkExactEsHits(table, mixedShards, (view, filter) -> search(view, filter, 6));
    }

    static void checkExactEsHits(
            FileStoreTable table,
            boolean mixedShards,
            BiFunction<FileStoreTable, Predicate, RoaringNavigableMap64> search)
            throws Exception {
        int shardSize = mixedShards ? 3 : 6;
        IndexFileMeta first = scalarFile("es-index", 1, 0, shardSize - 1);
        commitIndex(
                table,
                mixedShards
                        ? Arrays.asList(first, scalarFile("es-index", 1, 3, 5))
                        : Collections.singletonList(first));
        GlobalIndexReader exact =
                spy(
                        new ConstantGlobalIndexReader(
                                GlobalIndexResult.create(RoaringNavigableMap64.bitmapOf(0))));
        GlobalIndexResult candidates =
                GlobalIndexResult.createCandidates(
                        GlobalIndexResult.fromRange(new Range(0, shardSize - 1)).results());
        when(exact.visitGreaterThan(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(candidates)));
        GlobalIndexerFactory es =
                esFactory(
                        shardSize,
                        name ->
                                first.fileName().equals(name)
                                        ? exact
                                        : new ConstantGlobalIndexReader(candidates));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate range = builder.greaterThan(1, BinaryString.fromString("zzz"));
        List<Predicate> filters = new ArrayList<>();
        for (Predicate lake : lakePredicates(builder)) {
            filters.add(lake);
            if (!mixedShards) {
                filters.add(PredicateBuilder.or(lake, range));
            }
        }
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class, CALLS_REAL_METHODS)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("es-index")).thenReturn(es);
            for (String mode : Arrays.asList("fast", "full", "detail")) {
                for (boolean refine : new boolean[] {false, true}) {
                    Options options = new Options();
                    options.set(CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(), mode);
                    options.set(CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, refine);
                    FileStoreTable view = table.copy(options.toMap());
                    for (Predicate filter : filters) {
                        assertThat(search.apply(view, filter))
                                .as("%s, mode=%s, refine=%s", filter, mode, refine)
                                .containsExactly(0L);
                    }
                }
            }
            verify(exact, atLeastOnce()).visitEqual(any(), any());
            verify(exact, atLeastOnce()).visitContains(any(), any());
            verify(exact, atLeastOnce()).visitEndsWith(any(), any());
            verify(exact, atLeastOnce()).visitLike(any(), any());
            if (!mixedShards) {
                verify(exact, atLeastOnce()).visitGreaterThan(any(), any());
            }
        }
    }

    private static GlobalIndexerFactory esFactory(
            long shardSize, Function<String, GlobalIndexReader> reader) {
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(indexer.createReader(any(), any(), eq(shardSize), any(), any(), any()))
                .thenAnswer(
                        call -> {
                            List<GlobalIndexIOMeta> files = call.getArgument(1);
                            return reader.apply(files.get(0).filePath().getName());
                        });
        GlobalIndexerFactory es = mock(GlobalIndexerFactory.class);
        when(es.supportsFullTextSearch()).thenReturn(true);
        when(es.createForRead(any(), any())).thenReturn(indexer);
        return es;
    }

    static void withMixedOrFilter(FileStoreTable table, int category, Consumer<Predicate> search)
            throws Exception {
        commitIndex(
                table,
                Arrays.asList(
                        scalarFile(TextMatch.INDEX_TYPE, 1, 1, 1),
                        scalarFile("es-index", category, 0, 1)));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.or(
                        PredicateBuilder.and(
                                builder.equal(0, 0),
                                builder.contains(1, BinaryString.fromString("lake"))),
                        builder.greaterThan(category, BinaryString.fromString("zzz")));

        // The ES string range returns the entire shard as candidates.
        GlobalIndexReader reader = mock(GlobalIndexReader.class);
        when(reader.visitGreaterThan(any(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(
                                        GlobalIndexResult.createCandidates(
                                                RoaringNavigableMap64.bitmapOf(0L, 1L)))));
        GlobalIndexerFactory es = esFactory(2, ignored -> reader);
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class, CALLS_REAL_METHODS)) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("es-index")).thenReturn(es);
            factories
                    .when(() -> GlobalIndexerFactoryUtils.load(TextMatch.INDEX_TYPE))
                    .thenReturn(new TestFullTextGlobalIndexerFactory());
            search.accept(filter);
            verify(reader, atLeastOnce())
                    .visitGreaterThan(any(), eq(BinaryString.fromString("zzz")));
        }
    }

    @ParameterizedTest
    @CsvSource({"bitmap,true", "btree,true", "bitmap,false"})
    void testVectorOrWithDisjointEsShard(String type, boolean deleted) throws Exception {
        FileStoreTable table =
                createTable(
                        "disjoint_es_or_" + type + deleted,
                        schemaBuilder(false)
                                .column("category", DataTypes.STRING())
                                .option(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        "fast")
                                .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true"));
        String[] names = {"lake", "brook", "other"};
        String[] categories = {"left", "right", "right"};
        float[][] vectors = linearVectors(3);
        writeCategorizedRows(table, names, categories, vectors);
        buildAndCommitVectorIndex(table, vectors);
        buildAndCommitStringIndex(table, "name", names, new Range(0, 0), type);
        buildAndCommitStringIndex(table, "category", categories, new Range(1, 1), "btree");
        commitIndex(table, Collections.singletonList(scalarFile("es-index", 3, 2, 2)));

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.or(
                        builder.contains(1, BinaryString.fromString("lake")),
                        builder.equal(3, BinaryString.fromString("right")));
        if (deleted) {
            DeletionVectorTestUtils.commitDeletionVectors(table, 2L);
            assertThat(search(table, filter, 1)).containsExactly(1L);
            assertThat(search(table, filter, 2))
                    .containsExactly("bitmap".equals(type) ? new Long[] {0L, 1L} : new Long[] {1L});
            return;
        }

        // Recover from a lossy contains arm without accepting the live ES shard's candidate.
        buildAndCommitNameBTreeIndex(table, names, new Range(1, 1));
        VectorSearchBuilder search =
                table.newVectorSearchBuilder()
                        .withVectorColumn("vec")
                        .withVector(vectors[1])
                        .withFilter(filter)
                        .withLimit(1);
        VectorScan.Plan plan = search.newVectorScan().scan();
        IndexVectorSearchSplit split = (IndexVectorSearchSplit) plan.splits().get(0);
        Set<IndexFileMeta> files = new HashSet<>(split.scalarIndexFiles());
        assertThat(files).anyMatch(file -> "es-index".equals(file.indexType()));
        RoaringNavigableMap64 eligible = RoaringNavigableMap64.bitmapOf(0L, 1L, 2L);
        RoaringNavigableMap64 proven;
        GlobalIndexerFactory es =
                esFactory(
                        1,
                        ignored ->
                                new ConstantGlobalIndexReader(
                                        GlobalIndexResult.createCandidates(
                                                RoaringNavigableMap64.bitmapOf(0L))));
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                        mockStatic(GlobalIndexerFactoryUtils.class, CALLS_REAL_METHODS);
                DataEvolutionGlobalIndexScanner scanner =
                        DataEvolutionGlobalIndexScanner.createForScalarFilters(
                                        table, plan.snapshot(), null, files)
                                .get()) {
            factories.when(() -> GlobalIndexerFactoryUtils.load("es-index")).thenReturn(es);
            proven =
                    FilteredRowIdReader.exactOrMatches(
                            scanner,
                            table.rowType(),
                            filter,
                            files,
                            eligible,
                            new DataEvolutionIndexSchema(table));
        }
        assertThat(eligible).containsExactly(0L, 1L, 2L);
        assertThat(proven).containsExactly(0L, 1L);
        DataEvolutionVectorRead read = (DataEvolutionVectorRead) search.newVectorRead();
        ScoredGlobalIndexResult top =
                read.eval(
                                read.createGlobalIndexer(Collections.singletonList(split)),
                                table.store().pathFactory().globalIndexFileFactory(),
                                split.rowRangeStart(),
                                split.rowRangeEnd(),
                                split.vectorIndexFiles(),
                                vectors[1],
                                1,
                                proven,
                                null,
                                ForkJoinPool.commonPool())
                        .join()
                        .get();
        assertThat(top.results()).containsExactly(1L);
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
                            RoaringNavigableMap64 include,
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
    void testRawPreFilterRetainsRowsOutsideEvaluatedCoverage() throws Exception {
        FileStoreTable table =
                createTable(
                        "raw_partial_term",
                        schemaBuilder(false)
                                .option(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        "full"));
        float[][] vectors = linearVectors(4);
        write(table, new String[] {"other", "other", "lake", "other"}, vectors);
        Predicate term = new PredicateBuilder(table.rowType()).matchAny(1, "lake");
        DataEvolutionVectorRead read =
                (DataEvolutionVectorRead)
                        table.newVectorSearchBuilder()
                                .withVectorColumn("vec")
                                .withVector(vectors[0])
                                .withFilter(term)
                                .withLimit(1)
                                .newVectorRead();
        RawVectorSearchSplit raw =
                new RawVectorSearchSplit(
                        Collections.singletonList(new Range(0, 3)),
                        Arrays.asList(
                                scalarFile(TextMatch.INDEX_TYPE, 1, 0, 1),
                                scalarFile("btree", 1, 0, 3)),
                        null);
        // Metadata rules out the term on [0, 1]. The BTree cannot decide the remaining rows.
        try (MockedStatic<GlobalIndexerFactoryUtils> factories =
                mockStatic(GlobalIndexerFactoryUtils.class)) {
            factories
                    .when(
                            () ->
                                    GlobalIndexerFactoryUtils.selectFiles(
                                            eq(TextMatch.INDEX_TYPE), any(), eq(term), any()))
                    .thenReturn(Collections.emptyList());
            assertThat(read.rawPreFilter(Collections.singletonList(raw))).containsExactly(2L, 3L);
        }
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

    private static RoaringNavigableMap64 search(FileStoreTable table, Predicate filter, int limit) {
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
        RoaringNavigableMap64 matches = alternatingRows(rows);
        RowType type = RowType.of(DataTypes.STRING());
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate term = builder.matchAny(0, "lake");
        DataEvolutionIndexSchema schema = compatibleSchema();
        Set<IndexFileMeta> textFiles =
                Collections.singleton(scalarFile(TextMatch.INDEX_TYPE, 0, 0, rows - 1));
        GlobalIndexEvaluator.Evaluation text = evaluation(term, matches);
        assertThat(FilteredRowIdReader.isExact(type, term, text, textFiles, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, term, text, textFiles, schema))
                .isSameAs(matches);

        Predicate contains = builder.contains(0, BinaryString.fromString("ake"));
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("bitmap", 0, 0, rows - 1));
        GlobalIndexEvaluator.Evaluation bitmap = evaluation(contains, matches);
        assertThat(FilteredRowIdReader.isExact(type, contains, bitmap, files, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, contains, bitmap, files, schema))
                .isSameAs(matches);

        files.add(scalarFile("btree", 0, 0, 1000));
        assertThat(FilteredRowIdReader.isExact(type, contains, bitmap, files, schema)).isFalse();
        RoaringNavigableMap64 exact =
                FilteredRowIdReader.exactResultRows(type, contains, bitmap, files, schema);
        assertThat(exact.getLongCardinality()).isEqualTo(rows / 2 - 501);
        assertThat(exact.intersects(0, 1001)).isFalse();
        assertThat(RoaringNavigableMap64.and(exact, matches)).isEqualTo(exact);
        assertThat(matches.getLongCardinality()).isEqualTo(rows / 2);
        assertThat(matches.contains(1000)).isTrue();
    }

    @Test
    void testProducerCandidateRangesAtLongMax() {
        RowType type = RowType.of(DataTypes.INT());
        Predicate filter = new PredicateBuilder(type).equal(0, 1);
        DataEvolutionIndexSchema schema = compatibleSchema();
        Set<IndexFileMeta> files = Collections.emptySet();
        RoaringNavigableMap64 matches = RoaringNavigableMap64.bitmapOf(0, Long.MAX_VALUE);
        GlobalIndexEvaluator.Evaluation evaluation = evaluation(filter, matches);
        when(evaluation.result())
                .thenReturn(
                        GlobalIndexResult.createWithCandidates(
                                matches,
                                Collections.singletonList(new Range(1, Long.MAX_VALUE - 1))));
        assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, evaluation, files, schema))
                .isSameAs(matches);

        when(evaluation.result())
                .thenReturn(
                        GlobalIndexResult.createWithCandidates(
                                matches, Collections.singletonList(new Range(1, Long.MAX_VALUE))));
        assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema)).isFalse();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, evaluation, files, schema))
                .containsExactly(0L);
        assertThat(matches).containsExactly(0L, Long.MAX_VALUE);
    }

    @Test
    void testExactMatchesAtLongMax() {
        long end = Long.MAX_VALUE;
        RoaringNavigableMap64 matches = RoaringNavigableMap64.bitmapOf(end - 4, end - 2, end);
        RowType type = RowType.of(DataTypes.STRING());
        Predicate filter = new PredicateBuilder(type).contains(0, BinaryString.fromString("ake"));
        GlobalIndexEvaluator.Evaluation evaluation = evaluation(filter, matches);
        DataEvolutionIndexSchema schema = compatibleSchema();
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("bitmap", 0, end - 4, end - 4));
        files.add(scalarFile("bitmap", 0, end - 2, end));
        // The gap between files contains no hit.
        assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, evaluation, files, schema))
                .isSameAs(matches);

        files.add(scalarFile("btree", 0, end - 1, end));
        assertThat(FilteredRowIdReader.isExact(type, filter, evaluation, files, schema)).isFalse();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, evaluation, files, schema))
                .containsExactly(end - 4, end - 2);
        assertThat(matches.contains(end)).isTrue();
    }

    @Test
    void testExactMatchesWithSparseWideGap() {
        long far = 1L << 38;
        RowType type = RowType.of(DataTypes.STRING());
        Predicate filter = new PredicateBuilder(type).contains(0, BinaryString.fromString("iver"));
        DataEvolutionIndexSchema schema = compatibleSchema();
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("btree", 0, 0, 1));
        files.add(scalarFile("bitmap", 0, far, far + 1));
        RoaringNavigableMap64 sparse = RoaringNavigableMap64.bitmapOf(0L, far + 1);
        GlobalIndexEvaluator.Evaluation sparseEval = evaluation(filter, sparse);
        assertThat(FilteredRowIdReader.isExact(type, filter, sparseEval, files, schema)).isFalse();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, sparseEval, files, schema))
                .containsExactly(far + 1);
        assertThat(sparse.contains(0L)).isTrue();

        // The exclusion spans both a dense cluster and a distant hit outside exact coverage.
        int rows = 10_000_000;
        RoaringNavigableMap64 dense = alternatingRows(rows);
        dense.add(far - 2);
        dense.add(far + 1);
        files.add(scalarFile("btree", 0, 2, rows - 1));
        GlobalIndexEvaluator.Evaluation denseEval = evaluation(filter, dense);
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, denseEval, files, schema))
                .containsExactly(far + 1);
        assertThat(dense.getLongCardinality()).isEqualTo(rows / 2 + 2);

        long end = Long.MAX_VALUE;
        RoaringNavigableMap64 maxSpan = RoaringNavigableMap64.bitmapOf(0L, end - 2, end);
        GlobalIndexEvaluator.Evaluation maxEval = evaluation(filter, maxSpan);
        Set<IndexFileMeta> maxFiles = new HashSet<>();
        maxFiles.add(scalarFile("btree", 0, 0, 1));
        maxFiles.add(scalarFile("bitmap", 0, end - 2, end));
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, maxEval, maxFiles, schema))
                .containsExactly(end - 2, end);
        maxFiles.add(scalarFile("btree", 0, end, end));
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, maxEval, maxFiles, schema))
                .containsExactly(end - 2);
    }

    @Test
    void testExactMatchesExcludesOnlyReportedEsCandidates() {
        RowType type =
                RowType.of(
                        new DataField(0, "content", DataTypes.STRING()),
                        new DataField(1, "title", DataTypes.STRING()));
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate contains = builder.contains(0, BinaryString.fromString("iver"));
        Predicate range = builder.greaterThan(1, BinaryString.fromString("zzz"));
        Predicate filter = PredicateBuilder.and(contains, range);
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("bitmap", 0, 0, 3));
        files.add(scalarFile("btree", 0, 0, 1));
        files.add(scalarFile("es-index", 1, 0, 3));
        files.add(scalarFile(TextMatch.INDEX_TYPE, 1, 0, 3));
        DataEvolutionIndexSchema schema = compatibleSchema();
        DataEvolutionGlobalIndexScanner scanner = mock(DataEvolutionGlobalIndexScanner.class);
        RoaringNavigableMap64 matches = RoaringNavigableMap64.bitmapOf(0L, 1L, 2L, 3L);
        RoaringNavigableMap64 eligible = RoaringNavigableMap64.bitmapOf(0L, 1L, 3L);
        GlobalIndexEvaluator.Evaluation combined = evaluation(filter, matches);
        when(combined.result()).thenReturn(GlobalIndexResult.createCandidates(matches));
        assertThat(FilteredRowIdReader.isExact(type, filter, combined, files, schema)).isFalse();
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner, type, filter, combined, files, eligible, schema))
                .isEmpty();

        Predicate equality = builder.equal(1, BinaryString.fromString("lake"));
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner,
                                type,
                                equality,
                                evaluation(equality, matches),
                                files,
                                eligible,
                                schema))
                .containsExactly(0L, 1L, 3L);

        // Without the title predicate, keep eligible rows proven by the bitmap.
        GlobalIndexEvaluator.Evaluation content = evaluation(contains, matches);
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner, type, contains, content, files, eligible, schema))
                .containsExactly(3L);

        // Native text matches imply non-nullness and do not depend on the ES reader.
        Predicate term = builder.matchAny(1, "brook");
        Predicate guarded = PredicateBuilder.and(builder.isNotNull(1), term);
        GlobalIndexEvaluator.Evaluation text = evaluation(term, RoaringNavigableMap64.bitmapOf(1L));
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner, type, guarded, text, files, eligible, schema))
                .containsExactly(1L);
        when(scanner.scanWithCoverage(eq(term), same(eligible))).thenReturn(Optional.of(text));
        GlobalIndexEvaluator.Evaluation candidates = evaluation(range, matches);
        when(candidates.result()).thenReturn(GlobalIndexResult.createCandidates(matches));
        when(scanner.scanWithCoverage(eq(range), same(eligible)))
                .thenReturn(Optional.of(candidates));
        assertThat(
                        FilteredRowIdReader.exactOrMatches(
                                scanner,
                                type,
                                PredicateBuilder.or(term, range),
                                files,
                                eligible,
                                schema))
                .containsExactly(1L);
        verify(scanner).scanWithCoverage(eq(range), same(eligible));
    }

    @Test
    void testExactMatchesOutsideEsRanges() {
        RowType type = RowType.of(DataTypes.STRING(), DataTypes.STRING());
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate contains = builder.contains(0, BinaryString.fromString("lake"));
        DataEvolutionGlobalIndexScanner scanner = mock(DataEvolutionGlobalIndexScanner.class);
        DataEvolutionIndexSchema schema = compatibleSchema();
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("bitmap", 0, 0, 1));
        files.add(scalarFile("btree", 0, 0, 0));
        files.add(scalarFile("es-index", 0, 2, 2));
        RoaringNavigableMap64 hits = RoaringNavigableMap64.bitmapOf(0L, 1L, 2L);
        GlobalIndexEvaluator.Evaluation result = evaluation(contains, hits);
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner, type, contains, result, files, hits, schema))
                .containsExactly(1L, 2L);
        when(result.result())
                .thenReturn(
                        GlobalIndexResult.createWithCandidates(
                                hits, Collections.singletonList(new Range(2, 2))));
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner, type, contains, result, files, hits, schema))
                .containsExactly(1L);

        // Overlapping ES shards on the second field must not remove hits outside their union.
        Predicate filter =
                PredicateBuilder.and(
                        contains, builder.greaterThan(1, BinaryString.fromString("z")));
        files.add(scalarFile("bitmap", 0, 3, 6));
        files.add(scalarFile("btree", 1, 0, 6));
        files.add(scalarFile("es-index", 1, 3, 4));
        files.add(scalarFile("es-index", 1, 4, 5));
        RoaringNavigableMap64 rows = RoaringNavigableMap64.bitmapOf(0L, 1L, 3L, 4L, 5L, 6L);
        GlobalIndexEvaluator.Evaluation combined = evaluation(filter, rows);
        when(combined.result())
                .thenReturn(
                        GlobalIndexResult.createWithCandidates(
                                rows, Arrays.asList(new Range(3, 4), new Range(4, 5))));
        assertThat(
                        FilteredRowIdReader.exactMatches(
                                scanner, type, filter, combined, files, rows, schema))
                .containsExactly(1L, 6L);
        assertThat(rows).containsExactly(0L, 1L, 3L, 4L, 5L, 6L);
    }

    @Test
    void testRedundantNotNullKeepsProvenOrMatches() {
        RowType type = RowType.of(new DataField(0, "name", DataTypes.STRING()));
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate river = builder.equal(0, BinaryString.fromString("river"));
        Predicate lake = builder.contains(0, BinaryString.fromString("lake"));
        Predicate guard = builder.isNotNull(0);
        Predicate filter = PredicateBuilder.and(guard, PredicateBuilder.or(river, lake));
        Set<IndexFileMeta> files = new HashSet<>();
        files.add(scalarFile("bitmap", 0, 0, 4));
        files.add(scalarFile("btree", 0, 0, 1));
        RoaringNavigableMap64 eligible = RoaringNavigableMap64.bitmapOf(0L, 1L, 2L, 3L);
        DataEvolutionGlobalIndexScanner scanner = mock(DataEvolutionGlobalIndexScanner.class);
        GlobalIndexEvaluator.Evaluation equality =
                evaluation(river, RoaringNavigableMap64.bitmapOf(1L));
        GlobalIndexEvaluator.Evaluation contains =
                evaluation(lake, RoaringNavigableMap64.bitmapOf(0L, 1L, 3L, 4L));
        when(scanner.scanWithCoverage(river, eligible)).thenReturn(Optional.of(equality));
        when(scanner.scanWithCoverage(lake, eligible)).thenReturn(Optional.of(contains));

        // Both arms reject null. Equality independently proves row 1 inside the lossy range.
        assertThat(
                        FilteredRowIdReader.exactOrMatches(
                                scanner, type, filter, files, eligible, compatibleSchema()))
                .containsExactly(1L, 3L);
        verify(scanner, never()).scanWithCoverage(guard, eligible);
    }

    @Test
    void testRTreeExcludesOnlyUnsupportedCandidateRanges() {
        RowType type = RowType.of(DataTypes.GEOMETRY("EPSG:3857"));
        PredicateBuilder builder = new PredicateBuilder(type);
        Predicate bbox = builder.bboxIntersects(0, -1, -1, 2, 2);
        Predicate filter = PredicateBuilder.and(bbox, builder.equal(0, WkbTestUtils.point(1, 1)));
        DataEvolutionIndexSchema schema = compatibleSchema();
        Set<IndexFileMeta> files = Collections.singleton(scalarFile("rtree", 0, 0, 1));
        RoaringNavigableMap64 matches = RoaringNavigableMap64.bitmapOf(0L, 2L);
        GlobalIndexEvaluator.Evaluation supported = evaluation(bbox, matches);
        assertThat(FilteredRowIdReader.isExact(type, bbox, supported, files, schema)).isTrue();
        assertThat(FilteredRowIdReader.exactResultRows(type, bbox, supported, files, schema))
                .isSameAs(matches);

        GlobalIndexEvaluator.Evaluation combined = evaluation(filter, matches);
        assertThat(FilteredRowIdReader.isExact(type, filter, combined, files, schema)).isFalse();
        assertThat(FilteredRowIdReader.exactResultRows(type, filter, combined, files, schema))
                .containsExactly(2L);
        assertThat(matches).containsExactly(0L, 2L);
    }

    private static RoaringNavigableMap64 alternatingRows(int rows) {
        RoaringNavigableMap64 matches = new RoaringNavigableMap64();
        for (int i = 0; i < rows; i += 2) {
            matches.add(i);
        }
        return matches;
    }

    private static GlobalIndexEvaluator.Evaluation evaluation(
            Predicate predicate, RoaringNavigableMap64 matches) {
        GlobalIndexEvaluator.Evaluation evaluation = mock(GlobalIndexEvaluator.Evaluation.class);
        when(evaluation.allPredicatesEvaluated()).thenReturn(true);
        when(evaluation.result()).thenReturn(GlobalIndexResult.create(matches));
        when(evaluation.evaluatedPredicates()).thenReturn(Collections.singletonList(predicate));
        return evaluation;
    }

    private static DataEvolutionIndexSchema compatibleSchema() {
        DataEvolutionIndexSchema schema = mock(DataEvolutionIndexSchema.class);
        when(schema.isCompatible(any())).thenReturn(true);
        return schema;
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
        buildAndCommitStringIndex(table, "name", names, new Range(0, 3), "bitmap");
        buildAndCommitNameBTreeIndex(table, names, new Range(0, 1));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        for (Predicate filter :
                Arrays.asList(
                        builder.contains(1, BinaryString.fromString("iver")),
                        builder.endsWith(1, BinaryString.fromString("iver")),
                        builder.like(1, BinaryString.fromString("%i_er")))) {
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

    private void writeCategorizedRows(
            FileStoreTable table, String[] names, String[] categories, float[][] vectors)
            throws Exception {
        GenericRow[] rows = new GenericRow[names.length];
        for (int i = 0; i < rows.length; i++) {
            rows[i] =
                    GenericRow.of(
                            i,
                            BinaryString.fromString(names[i]),
                            new GenericArray(vectors[i]),
                            BinaryString.fromString(categories[i]));
        }
        write(table, rows);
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
        buildAndCommitStringIndex(
                table, "name", names, rowRange, BTreeGlobalIndexerFactory.IDENTIFIER);
    }

    private void buildAndCommitStringIndex(
            FileStoreTable table, String column, String[] values, Range rowRange, String type)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField field = table.rowType().getField(column);
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, type, Collections.singletonList(field), options);
        // Both writers need sorted keys.
        Integer[] order = new Integer[(int) rowRange.count()];
        for (int i = 0; i < order.length; i++) {
            order[i] = (int) rowRange.from + i;
        }
        Arrays.sort(order, (a, b) -> values[a].compareTo(values[b]));
        for (int rowId : order) {
            writer.write(BinaryString.fromString(values[rowId]), rowId - rowRange.from);
        }
        commitIndex(
                table,
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        field.id(),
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
