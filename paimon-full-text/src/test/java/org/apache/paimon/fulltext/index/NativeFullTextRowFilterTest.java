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

package org.apache.paimon.fulltext.index;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileIOFinder;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.testvector.TestVectorGlobalIndexerFactory;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.FullTextRead;
import org.apache.paimon.table.source.FullTextScan;
import org.apache.paimon.table.source.FullTextSearchBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Supplier;

import static org.apache.paimon.CoreOptions.DATA_EVOLUTION_ENABLED;
import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_ENABLED;
import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.CoreOptions.ROW_TRACKING_ENABLED;
import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.table.source.DeletionVectorTestUtils.commitDeletionVectors;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * Row filters on full-text search against the native engine: correctness of filter-then-rank, and a
 * manual benchmark comparing the index pre-filter with the over-fetch workaround.
 */
public class NativeFullTextRowFilterTest {

    private static final String[] WORDS = {
        "paimon", "lake", "stream", "batch", "index", "vector", "search", "table", "commit",
        "snapshot", "manifest", "bucket", "partition", "schema", "column", "row", "query", "scan",
        "read", "write"
    };

    @TempDir java.nio.file.Path tempDir;

    @ParameterizedTest
    @CsvSource({"detail,true", "full,true", "fast,true", "detail,false", "full,false"})
    void testTextFilterBeforeRanking(String mode, boolean mixedTokenizers) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        List<IndexFileMeta> files = new ArrayList<>();
        files.addAll(buildIndex(table, "title", "full-text", null, 0, TITLES));
        files.addAll(
                buildIndex(
                        table,
                        "content",
                        "full-text",
                        "simple",
                        2,
                        Arrays.copyOfRange(CONTENT, 2, 4)));
        if (mixedTokenizers) {
            files.addAll(
                    buildIndex(
                            table,
                            "content",
                            "full-text",
                            "raw",
                            0,
                            Arrays.copyOfRange(CONTENT, 0, 2)));
        } else {
            files.addAll(buildIndex(table, "content", "btree", null, 0, CONTENT));
        }
        commitIndexes(table, files);
        Predicate term =
                new PredicateBuilder(table.rowType())
                        .textMatch(1, "lake", false, "{\"tokenizer\":\"simple\"}");
        String query = matchQuery("paimon");
        ScoredGlobalIndexResult all =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("title", query)
                                .withLimit(4)
                                .executeLocal();
        // A fallback over the entire corpus would mask a declined compatible shard in FULL/DETAIL.
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, null, term).get()) {
            GlobalIndexEvaluator.Evaluation evaluation =
                    scanner.scanWithCoverage(term, all.results()).get();
            assertThat(evaluation.coveredRanges()).containsExactly(new Range(2, 3));
            assertThat(evaluation.result().results()).containsExactly(2L);
        }
        ScoredGlobalIndexResult filtered =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("title", query)
                                .withLimit(2)
                                .withFilter(term)
                                .executeLocal();
        assertThat(filtered.results())
                .containsExactlyElementsOf(
                        mode.equals("fast")
                                ? Collections.singletonList(2L)
                                : Arrays.asList(0L, 2L));
        for (long row : filtered.results()) {
            assertThat(filtered.scoreGetter().score(row)).isEqualTo(all.scoreGetter().score(row));
        }
    }

    @Test
    void testTextAndBTreeVectorPrefilterWithoutRefinement() throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, "fast");
        assertThat(table.coreOptions().globalIndexFilterRefineFromData()).isFalse();
        List<IndexFileMeta> files = vectorIndex(table, VECTORS);
        files.addAll(buildIndex(table, "content", "full-text", null, 0, CONTENT));
        files.addAll(buildIndex(table, "content", "btree", null, 0, CONTENT));
        commitIndexes(table, files);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate term = builder.matchAny(1, "lake");
        Predicate bound = builder.greaterOrEqual(1, BinaryString.fromString("lake"));
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.and(term, bound), PredicateBuilder.and(bound, term))) {
            assertThat(vectorHits(table, filter, VECTORS[0], 2)).containsExactly(2L);
        }
        Predicate or = PredicateBuilder.or(builder.matchAny(1, "nomatch"), bound);
        assertThat(vectorHits(table, or, VECTORS[0], 2)).containsExactly(2L, 3L);
    }

    @ParameterizedTest
    @CsvSource({"full,6", "detail,6", "full,1", "detail,1"})
    void testVectorRankingAcrossTextGap(String mode, int vectorRows) throws Exception {
        String[] content = {"a lake", "b lake", "brook", "lake", "lake view", "river"};
        float[][] vectors = linearVectors(content.length);
        FileStoreTable table = writeSearchTable(content, vectors, mode);
        List<IndexFileMeta> files = buildIndex(table, "content", "btree", null, 0, content);
        files.addAll(buildIndex(table, "content", "full-text", null, 0, Arrays.copyOf(content, 3)));
        // The partial vector index leaves a raw split spanning both sides of the text gap.
        files.addAll(vectorIndex(table, Arrays.copyOf(vectors, vectorRows)));
        commitIndexes(table, files);
        Predicate term = new PredicateBuilder(table.rowType()).matchAny(1, "lake");
        assertThat(vectorHits(table, term, vectors[4], 1)).containsExactly(4L);
        assertThat(vectorHits(table, term, vectors[4], 3)).containsExactly(1L, 3L, 4L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testVectorRankingAcrossTokenizerChange(String mode) throws Exception {
        String[] content = new String[14];
        Arrays.fill(content, "river");
        // Both hits lie beyond the default ten post-filter candidates for top-1.
        content[11] = "a lake";
        content[13] = "lake";
        float[][] vectors = linearVectors(content.length);
        FileStoreTable table = writeSearchTable(content, vectors, mode);
        commitIndexes(
                table,
                buildIndex(table, "content", "full-text", "raw", 0, Arrays.copyOf(content, 12)));
        List<IndexFileMeta> files = vectorIndex(table, vectors);
        files.addAll(
                buildIndex(
                        table,
                        "content",
                        "full-text",
                        "simple",
                        12,
                        Arrays.copyOfRange(content, 12, 14)));
        commitIndexes(table, files);
        Predicate term =
                new PredicateBuilder(table.rowType())
                        .textMatch(1, "lake", false, "{\"tokenizer\":\"simple\"}");
        assertThat(vectorHits(table, term, vectors[0], 1))
                .containsExactly(mode.equals("fast") ? 13L : 11L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testVectorRankingAcrossBTreeGap(String mode) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        List<IndexFileMeta> files = vectorIndex(table, VECTORS);
        files.addAll(buildIndex(table, "content", "full-text", null, 0, CONTENT));
        files.addAll(buildIndex(table, "content", "btree", null, 0, Arrays.copyOf(CONTENT, 2)));
        commitIndexes(table, files);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate bound = builder.greaterOrEqual(1, BinaryString.fromString("a"));
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, null, bound).get()) {
            assertThat(scanner.scan(bound).get().results()).containsExactly(0L, 1L);
            assertThat(scanner.unindexedRows(bound).results()).containsExactly(2L, 3L);
        }
        assertThat(vectorHits(table, bound, VECTORS[2], 4)).containsExactly(0L, 1L, 2L, 3L);
        Predicate and = PredicateBuilder.and(builder.matchAny(1, "lake"), bound);
        Predicate or =
                PredicateBuilder.or(
                        builder.matchAny(1, "nomatch"),
                        builder.equal(1, BinaryString.fromString("lake")));
        FileStoreTable refined =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), "true"));
        for (FileStoreTable readTable : Arrays.asList(table, refined)) {
            assertThat(vectorHits(readTable, and, VECTORS[2], 1)).containsExactly(2L);
            assertThat(vectorHits(readTable, and, VECTORS[2], 4)).containsExactly(0L, 2L);
            assertThat(vectorHits(readTable, or, VECTORS[2], 4)).containsExactly(2L);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "false,0,false", "true,0,false",
        "false,0,true", "true,0,true",
        "false,2,false", "true,2,false"
    })
    void testLeadingBTreeCoverage(boolean queryInReader, int compositeStart, boolean withFm)
            throws Exception {
        FileStoreTable table =
                writeSearchTable(CONTENT, VECTORS, "fast")
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                                        String.valueOf(queryInReader)));
        List<IndexFileMeta> files = buildIndex(table, "content", "full-text", null, 0, CONTENT);
        if (withFm) {
            files.addAll(buildIndex(table, "content", "fm", null, 0, CONTENT));
        }
        files.addAll(buildIndex(table, "content", "btree", null, 0, Arrays.copyOf(CONTENT, 2)));
        List<DataField> fields =
                Arrays.asList(
                        table.rowType().getField("content"), table.rowType().getField("title"));
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, "btree", fields, table.coreOptions().toConfiguration());
        for (int i = compositeStart; i < CONTENT.length; i++) {
            writer.write(
                    GenericRow.of(
                            BinaryString.fromString(CONTENT[i]),
                            BinaryString.fromString(TITLES[i])),
                    i - compositeStart);
        }
        files.addAll(
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(compositeStart, 3),
                        fields,
                        "btree",
                        writer.finish(),
                        null));
        commitIndexes(table, files);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        for (int id : new int[] {1, 2}) {
            Predicate filter = builder.equal(1, BinaryString.fromString(CONTENT[id]));
            try (DataEvolutionGlobalIndexScanner scanner =
                    DataEvolutionGlobalIndexScanner.create(table, null, filter).get()) {
                assertThat(scanner.unindexedRows(filter).results()).isEmpty();
            }
            ReadBuilder read = table.newReadBuilder().withFilter(filter);
            List<String> titles = new ArrayList<>();
            try (RecordReader<InternalRow> reader =
                    read.newRead().executeFilter().createReader(read.newScan().plan())) {
                reader.forEachRemaining(row -> titles.add(row.getString(0).toString()));
            }
            assertThat(titles).containsExactly(TITLES[id]);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testPartialFmDoesNotDiscardBitmapEquality(String mode) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        assertThat(table.coreOptions().globalIndexFilterRefineFromData()).isFalse();
        List<IndexFileMeta> files = vectorIndex(table, VECTORS);
        files.addAll(buildIndex(table, "title", "full-text", null, 0, TITLES));
        files.addAll(buildIndex(table, "content", "full-text", null, 0, CONTENT));
        files.addAll(buildIndex(table, "content", "bitmap", null, 0, CONTENT));
        files.addAll(buildIndex(table, "content", "fm", null, 0, Arrays.copyOf(CONTENT, 2)));
        commitIndexes(table, files);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        builder.contains(1, BinaryString.fromString("iver")),
                        builder.equal(1, BinaryString.fromString("river")));
        assertThat(vectorHits(table, filter, VECTORS[0], 4)).containsExactly(3L);
        assertThat(titleHits(table, filter)).containsExactly(3L);
    }

    @ParameterizedTest
    @CsvSource({"fast,2", "full,2", "detail,2", "fast,4", "full,4", "detail,4"})
    void testBitmapHitsOutsideLossyBTreeRange(String mode, int btreeRows) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        assertThat(table.coreOptions().globalIndexFilterRefineFromData()).isFalse();
        List<IndexFileMeta> files = vectorIndex(table, VECTORS);
        files.addAll(buildIndex(table, "title", "full-text", null, 0, TITLES));
        files.addAll(buildIndex(table, "content", "full-text", null, 0, CONTENT));
        files.addAll(buildIndex(table, "content", "bitmap", null, 0, CONTENT));
        files.addAll(
                buildIndex(table, "content", "btree", null, 0, Arrays.copyOf(CONTENT, btreeRows)));
        commitIndexes(table, files);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate contains = builder.contains(1, BinaryString.fromString("iver"));
        Predicate or = PredicateBuilder.or(builder.matchAny(1, "brook"), contains);
        List<Long> exact = btreeRows == 2 ? Collections.singletonList(3L) : Collections.emptyList();
        List<Long> either = btreeRows == 2 ? Arrays.asList(1L, 3L) : Collections.singletonList(1L);
        assertThat(vectorHits(table, or, VECTORS[0], 4)).containsExactlyElementsOf(either);
        assertThat(titleHits(table, or)).containsExactlyElementsOf(either);
        assertThat(vectorHits(table, contains, VECTORS[0], 4)).containsExactlyElementsOf(exact);
        assertThat(titleHits(table, contains)).containsExactlyElementsOf(exact);
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testSplitOnlyReadUsesSnapshotForFilterGaps(String mode) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        List<IndexFileMeta> files = buildIndex(table, "title", "full-text", null, 0, TITLES);
        files.addAll(buildIndex(table, "content", "full-text", "simple", 0, CONTENT));
        commitIndexes(table, files);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        builder.textMatch(1, "lake", false, "{\"tokenizer\":\"simple\"}"),
                        builder.greaterOrEqual(1, BinaryString.fromString("lake")));
        FullTextSearchBuilder search =
                table.newFullTextSearchBuilder()
                        .withQuery("title", matchQuery("paimon"))
                        .withFilter(filter)
                        .withLimit(4);
        FullTextScan.Plan plan = search.newFullTextScan().scan();
        FullTextRead read = search.newFullTextRead();
        assertThat(read.read(plan).results()).containsExactly(2L);
        assertThat(read.read(plan.splits()).results()).containsExactly(2L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testMixedOrKeepsExactBTreeHits(String mode) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        assertThat(table.coreOptions().globalIndexFilterRefineFromData()).isFalse();
        List<IndexFileMeta> files = vectorIndex(table, VECTORS);
        files.addAll(buildIndex(table, "title", "full-text", null, 0, TITLES));
        files.addAll(buildIndex(table, "content", "full-text", null, 0, CONTENT));
        files.addAll(buildIndex(table, "content", "btree", null, 0, CONTENT));
        commitIndexes(table, files);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate brook = builder.matchAny(1, "brook");
        Predicate lake = builder.equal(1, BinaryString.fromString("lake"));
        Predicate absent = builder.contains(1, BinaryString.fromString("absent"));
        Predicate mixed = PredicateBuilder.or(brook, lake, absent);
        assertThat(vectorHits(table, mixed, VECTORS[2], 1)).containsExactly(2L);
        assertThat(vectorHits(table, mixed, VECTORS[2], 4)).containsExactly(1L, 2L);
        assertThat(titleHits(table, mixed)).containsExactly(1L, 2L);

        Predicate nested = PredicateBuilder.or(lake, PredicateBuilder.and(brook, absent));
        assertThat(vectorHits(table, nested, VECTORS[2], 4)).containsExactly(2L);
        assertThat(titleHits(table, nested)).containsExactly(2L);
    }

    @ParameterizedTest
    @CsvSource({
        "fast,0", "fast,2", "fast,4",
        "full,0", "full,2", "full,4",
        "detail,0", "detail,2", "detail,4"
    })
    void testRedundantNotNullKeepsTextOrHits(String mode, int btreeRows) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        assertThat(table.coreOptions().globalIndexFilterRefineFromData()).isFalse();
        List<IndexFileMeta> files = vectorIndex(table, VECTORS);
        files.addAll(buildIndex(table, "title", "full-text", null, 0, TITLES));
        files.addAll(buildIndex(table, "content", "full-text", "simple", 0, CONTENT));
        if (btreeRows > 0) {
            files.addAll(
                    buildIndex(
                            table, "content", "btree", null, 0, Arrays.copyOf(CONTENT, btreeRows)));
        }
        commitIndexes(table, files);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate or =
                PredicateBuilder.or(
                        builder.textMatch(1, "lake", false, "{\"tokenizer\":\"simple\"}"),
                        builder.contains(1, BinaryString.fromString("absent")));
        Predicate guarded = PredicateBuilder.and(builder.isNotNull(1), or);
        for (Predicate filter : Arrays.asList(or, guarded)) {
            assertThat(titleHits(table, filter)).as("%s", filter).containsExactly(0L, 2L);
            assertThat(vectorHits(table, filter, VECTORS[2], 4))
                    .as("%s", filter)
                    .containsExactly(0L, 2L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testExactBitmapWithTextOnSameColumn(String mode) throws Exception {
        String[] content = {"a lake", "brook", "lake", "snake"};
        FileStoreTable table = writeSearchTable(content, VECTORS, mode);
        List<IndexFileMeta> files = vectorIndex(table, VECTORS);
        files.addAll(buildIndex(table, "title", "full-text", null, 0, TITLES));
        files.addAll(buildIndex(table, "content", "full-text", null, 0, content));
        files.addAll(buildIndex(table, "content", "bitmap", null, 0, content));
        commitIndexes(table, files);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate contains = builder.contains(1, BinaryString.fromString("ake"));
        Predicate and = PredicateBuilder.and(builder.matchAny(1, "lake"), contains);
        Predicate or = PredicateBuilder.or(builder.matchAny(1, "nomatch"), contains);
        assertThat(vectorHits(table, and, VECTORS[3], 4)).containsExactly(0L, 2L);
        assertThat(titleHits(table, and)).containsExactly(0L, 2L);
        assertThat(vectorHits(table, or, VECTORS[3], 4)).containsExactly(0L, 2L, 3L);
        assertThat(titleHits(table, or)).containsExactly(0L, 2L, 3L);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 4})
    void testTitleRankingKeepsProvenTextOrHits(int textRows) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, "detail");
        List<IndexFileMeta> files = buildIndex(table, "title", "full-text", null, 0, TITLES);
        files.addAll(
                buildIndex(
                        table, "content", "full-text", null, 0, Arrays.copyOf(CONTENT, textRows)));
        files.addAll(buildIndex(table, "content", "btree", null, 0, CONTENT));
        commitIndexes(table, files);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.or(
                        builder.matchAny(1, "lake"),
                        builder.contains(1, BinaryString.fromString("absent")));
        assertThat(titleHits(table, filter)).containsExactly(0L, 2L);
    }

    @ParameterizedTest
    @CsvSource({
        "fast,raw",
        "full,raw",
        "detail,raw",
        "fast,simple",
        "full,simple",
        "detail,simple"
    })
    void testTitleRankingWithUnsupportedFilterLeaf(String mode, String tokenizer) throws Exception {
        FileStoreTable table = writeSearchTable(CONTENT, VECTORS, mode);
        List<IndexFileMeta> files = buildIndex(table, "title", "full-text", null, 0, TITLES);
        files.addAll(buildIndex(table, "content", "full-text", tokenizer, 0, CONTENT));
        files.addAll(buildIndex(table, "content", "btree", null, 0, CONTENT));
        commitIndexes(table, files);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        String simple = "{\"tokenizer\":\"simple\"}";
        if ("raw".equals(tokenizer)) {
            Predicate filter =
                    PredicateBuilder.or(
                            builder.textMatch(1, "nomatch", false, simple),
                            builder.equal(1, BinaryString.fromString("lake")));
            assertThat(titleHits(table, filter)).containsExactly(2L);
            if (!"fast".equals(mode)) {
                Predicate and =
                        PredicateBuilder.and(
                                builder.textMatch(1, "lake", false, simple),
                                builder.greaterOrEqual(1, BinaryString.fromString("lake")));
                assertThat(titleHits(table, and)).containsExactly(2L);
            }
        } else {
            Predicate filter =
                    PredicateBuilder.or(
                            builder.textMatch(1, "lake", false, simple),
                            builder.contains(1, BinaryString.fromString("x")).negate().get());
            assertThat(titleHits(table, filter))
                    .containsExactlyElementsOf(
                            "fast".equals(mode)
                                    ? Arrays.asList(0L, 2L)
                                    : Arrays.asList(0L, 1L, 2L, 3L));
        }
    }

    @ParameterizedTest
    @CsvSource({"full,btree", "detail,btree", "full,bitmap", "detail,bitmap"})
    void testTitleRankingAfterDeletingCompatibleTextShard(String mode, String indexType)
            throws Exception {
        String[] content = {"lake blue", "other", "lake", "blue lake", "lake green", "blue"};
        String[] titles = new String[content.length];
        Arrays.fill(titles, "paimon");
        FileStoreTable table =
                writeSearchTable(titles, content, linearVectors(content.length), mode, true);
        List<IndexFileMeta> files = buildIndex(table, "title", "full-text", null, 0, titles);
        files.addAll(
                buildIndex(table, "content", "full-text", "raw", 0, Arrays.copyOf(content, 3)));
        files.addAll(
                buildIndex(
                        table,
                        "content",
                        "full-text",
                        "simple",
                        3,
                        Arrays.copyOfRange(content, 3, 6)));
        files.addAll(buildIndex(table, "content", indexType, null, 0, content));
        commitIndexes(table, files);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        builder.textMatch(1, "lake", false, "{\"tokenizer\":\"simple\"}"),
                        builder.greaterOrEqual(1, BinaryString.fromString("lake")));
        assertThat(titleHits(table, filter)).containsExactly(0L, 2L, 4L);
        commitDeletionVectors(table, 3L, 4L, 5L);
        assertThat(titleHits(table, filter)).containsExactly(0L, 2L);
    }

    private static RoaringNavigableMap64 titleHits(FileStoreTable table, Predicate filter) {
        return table.newFullTextSearchBuilder()
                .withQuery("title", matchQuery("paimon"))
                .withFilter(filter)
                .withLimit(4)
                .executeLocal()
                .results();
    }

    private static RoaringNavigableMap64 vectorHits(
            FileStoreTable table, Predicate filter, float[] vector, int limit) {
        return table.newVectorSearchBuilder()
                .withVectorColumn("vec")
                .withVector(vector)
                .withLimit(limit)
                .withFilter(filter)
                .executeLocal()
                .results();
    }

    private static List<IndexFileMeta> vectorIndex(FileStoreTable table, float[][] vectors)
            throws Exception {
        return buildIndex(
                table, "vec", TestVectorGlobalIndexerFactory.IDENTIFIER, null, 0, vectors);
    }

    private static float[][] linearVectors(int count) {
        float[][] vectors = new float[count][2];
        for (int i = 0; i < count; i++) {
            vectors[i][0] = i;
        }
        return vectors;
    }

    private static final String[] TITLES = {
        "paimon table", "paimon paimon", "paimon lake", "paimon"
    };
    private static final String[] CONTENT = {"a lake", "brook", "lake", "river"};
    private static final float[][] VECTORS = linearVectors(CONTENT.length);

    private FileStoreTable writeSearchTable(String[] content, float[][] vectors, String mode)
            throws Exception {
        return writeSearchTable(TITLES, content, vectors, mode, false);
    }

    private FileStoreTable writeSearchTable(
            String[] titles,
            String[] content,
            float[][] vectors,
            String mode,
            boolean deletionVectors)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("test.vector.dimension", "2");
        options.put(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), mode);
        FileStoreTable table =
                createTable(
                                "search",
                                RowType.of(
                                        new DataField(0, "title", DataTypes.STRING()),
                                        new DataField(1, "content", DataTypes.STRING()),
                                        new DataField(
                                                2, "vec", DataTypes.ARRAY(DataTypes.FLOAT()))),
                                deletionVectors)
                        .copy(options);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < content.length; i++) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(titles[i % titles.length]),
                                BinaryString.fromString(content[i]),
                                new GenericArray(vectors[i])));
            }
            commit.commit(write.prepareCommit());
        }
        return table;
    }

    private static List<IndexFileMeta> buildIndex(
            FileStoreTable table,
            String column,
            String type,
            String tokenizer,
            int start,
            Object[] values)
            throws Exception {
        DataField field = table.rowType().getField(column);
        Options options = Options.fromMap(table.options());
        if (tokenizer != null) {
            options.set("full-text.tokenizer", tokenizer);
        }
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, type, Collections.singletonList(field), options);
        List<Integer> rowIds = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            rowIds.add(i);
        }
        // Both writers require sorted keys while postings must retain the original row IDs.
        if ("btree".equals(type) || "bitmap".equals(type)) {
            rowIds.sort((a, b) -> ((String) values[a]).compareTo((String) values[b]));
        }
        for (int i : rowIds) {
            Object value = values[i];
            writer.write(
                    value instanceof String ? BinaryString.fromString((String) value) : value, i);
        }
        return GlobalIndexBuilderUtils.toIndexFileMetas(
                table.fileIO(),
                table.coreOptions(),
                new Range(start, start + values.length - 1),
                field.id(),
                type,
                writer.finish());
    }

    @Test
    public void testTermFilterPrunesCoveredRowsAndReadsGaps() throws Exception {
        int rows = 500;
        int indexed = 400;
        Dataset dataset = writeDataset("term_filter", rows, 4, 13, indexed);
        FileStoreTable table = dataset.table;
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate any = builder.matchAny(3, "PAIMON lake");
        Predicate all = builder.matchAll(3, "paimon lake paimon");
        Predicate category = builder.equal(1, 2);
        List<Integer> expected = new ArrayList<>();
        List<Integer> expectedAnd = new ArrayList<>();
        List<Integer> expectedOr = new ArrayList<>();
        int hits = 0;
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, null, any).get()) {
            GlobalIndexEvaluator.Evaluation evaluation = scanner.scanWithCoverage(any).get();
            assertThat(evaluation.result()).isNotInstanceOf(ScoredGlobalIndexResult.class);
            assertThat(scanner.unindexedRowsForEvaluation(evaluation).results().toRangeList())
                    .containsExactly(new Range(indexed, rows - 1));
            GlobalIndexResult intersection = scanner.scan(all).get();
            for (int i = 0; i < rows; i++) {
                String value = dataset.contents.get(i);
                boolean hasPaimon = value.contains("paimon");
                boolean hasLake = value.contains("lake");
                boolean inCategory = dataset.categoryOf.get((long) i) == 2;
                if (i < indexed) {
                    assertThat(evaluation.result().results().contains(i))
                            .isEqualTo(hasPaimon || hasLake);
                    assertThat(intersection.results().contains(i)).isEqualTo(hasPaimon && hasLake);
                    if (hasPaimon || hasLake) {
                        hits++;
                    }
                }
                if (hasPaimon || hasLake) {
                    expected.add(i);
                }
                if ((hasPaimon || hasLake) && inCategory) {
                    expectedAnd.add(i);
                }
                if ((hasPaimon && hasLake) || inCategory) {
                    expectedOr.add(i);
                }
            }
        }
        assertThat(hits).isBetween(100, indexed - 1);
        List<Split> splits = table.newReadBuilder().withFilter(any).newScan().plan().splits();
        assertThat(splits).hasOnlyElementsOfType(IndexedSplit.class);
        assertThat(splits.stream().mapToLong(Split::rowCount).sum())
                .isEqualTo(hits + rows - indexed);
        assertThat(readIds(table, any)).isEqualTo(expected);
        assertThat(readIds(table, PredicateBuilder.and(any, category))).isEqualTo(expectedAnd);
        assertThat(readIds(table, PredicateBuilder.or(all, category))).isEqualTo(expectedOr);
    }

    private static List<Integer> readIds(FileStoreTable table, Predicate predicate)
            throws Exception {
        ReadBuilder read = table.newReadBuilder().withFilter(predicate);
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().executeFilter().createReader(read.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        Collections.sort(ids);
        return ids;
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"match\":{\"query\":\"paimon lake\"}}",
                "{\"match\":{\"column\":\"content\",\"terms\":\"paimon lake\"}}"
            })
    public void testFilterThenRankMatchesFilteredUnfilteredRanking(String query) throws Exception {
        int rowCount = 2_000;
        int categories = 8;
        Dataset dataset = writeDataset("filter_rank", rowCount, categories, 42);
        FileStoreTable table = dataset.table;
        PredicateBuilder builder = new PredicateBuilder(table.rowType());

        int limit = 20;

        // Reference: rank every row without a filter, then keep the wanted category. BM25 scores
        // do not depend on the filter, so filter-then-rank must equal rank-then-filter.
        ScoredGlobalIndexResult all =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(rowCount)
                                .executeLocal();
        for (int category = 0; category < categories; category++) {
            List<Long> expected = new ArrayList<>();
            for (long rowId : all.results()) {
                if (dataset.categoryOf.get(rowId) == category) {
                    expected.add(rowId);
                }
            }
            expected.sort(
                    (a, b) -> {
                        int byScore =
                                Float.compare(
                                        all.scoreGetter().score(b), all.scoreGetter().score(a));
                        return byScore != 0 ? byScore : Long.compare(a, b);
                    });
            List<Long> expectedTopK = expected.subList(0, Math.min(limit, expected.size()));
            float cutoff =
                    expectedTopK.isEmpty()
                            ? 0f
                            : all.scoreGetter().score(expectedTopK.get(expectedTopK.size() - 1));

            ScoredGlobalIndexResult filtered =
                    (ScoredGlobalIndexResult)
                            table.newFullTextSearchBuilder()
                                    .withQuery("content", query)
                                    .withLimit(limit)
                                    .withFilter(builder.equal(1, category))
                                    .executeLocal();

            assertThat(filtered.results().getLongCardinality()).isEqualTo(expectedTopK.size());
            for (long rowId : filtered.results()) {
                assertThat(dataset.categoryOf.get(rowId)).isEqualTo(category);
                assertThat(all.results().contains(rowId)).isTrue();
                // Every returned row scores at least as high as the k-th expected row; ties at the
                // cutoff may be broken differently by the engine.
                assertThat(filtered.scoreGetter().score(rowId)).isGreaterThanOrEqualTo(cutoff);
                assertThat(filtered.scoreGetter().score(rowId))
                        .isEqualTo(all.scoreGetter().score(rowId));
            }
        }

        // A term predicate can use the same shard as the ranked query without changing BM25.
        ScoredGlobalIndexResult both =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(rowCount)
                                .withFilter(builder.matchAll(3, "paimon lake"))
                                .executeLocal();
        assertThat(both.results().isEmpty()).isFalse();
        for (long rowId : all.results()) {
            String content = dataset.contents.get((int) rowId);
            boolean matches = content.contains("paimon") && content.contains("lake");
            assertThat(both.results().contains(rowId)).isEqualTo(matches);
            if (matches) {
                assertThat(both.scoreGetter().score(rowId))
                        .isEqualTo(all.scoreGetter().score(rowId));
            }
        }

        // A filter that matches nothing returns nothing.
        GlobalIndexResult none =
                table.newFullTextSearchBuilder()
                        .withQuery("content", query)
                        .withLimit(limit)
                        .withFilter(builder.equal(1, categories + 1))
                        .executeLocal();
        assertThat(none.results().isEmpty()).isTrue();
    }

    @Test
    public void testUnindexedFilterInFullModeKeepsOriginalRanking() throws Exception {
        // `id` has no scalar index. In scalar-index.search-mode=full the filter must be resolved
        // against the existing full-text index, not by rebuilding an index over the filtered
        // rows: a smaller corpus changes BM25 document frequencies and average length, which
        // changes which rows make the top-k, not just their reported scores.
        int rowCount = 2_000;
        Dataset dataset = writeDataset("unindexed_full_mode", rowCount, 8, 42);
        FileStoreTable table =
                (FileStoreTable)
                        dataset.table.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full"));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        String query = matchQuery("paimon lake");
        int limit = 20;
        int idFrom = 1_800;

        ScoredGlobalIndexResult all =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(rowCount)
                                .executeLocal();
        List<Long> expected = new ArrayList<>();
        for (long rowId : all.results()) {
            if (rowId >= idFrom) {
                expected.add(rowId);
            }
        }
        expected.sort(
                (a, b) -> {
                    int byScore =
                            Float.compare(all.scoreGetter().score(b), all.scoreGetter().score(a));
                    return byScore != 0 ? byScore : Long.compare(a, b);
                });
        List<Long> expectedTopK = expected.subList(0, Math.min(limit, expected.size()));
        float cutoff = all.scoreGetter().score(expectedTopK.get(expectedTopK.size() - 1));

        ScoredGlobalIndexResult filtered =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(limit)
                                .withFilter(builder.greaterOrEqual(0, idFrom))
                                .executeLocal();

        List<Long> actual = new ArrayList<>();
        filtered.results().forEach(actual::add);
        // Membership first: every returned row must reach the cutoff of the original ranking.
        for (long rowId : actual) {
            assertThat(rowId).isGreaterThanOrEqualTo(idFrom);
            assertThat(all.scoreGetter().score(rowId))
                    .as(
                            "row %s (original score %s) is below the filtered top-%s cutoff %s",
                            rowId, all.scoreGetter().score(rowId), limit, cutoff)
                    .isGreaterThanOrEqualTo(cutoff);
        }
        assertThat(actual).hasSize(expectedTopK.size());
        for (long rowId : actual) {
            assertThat(filtered.scoreGetter().score(rowId))
                    .as("row %s must keep its score from the original index", rowId)
                    .isEqualTo(all.scoreGetter().score(rowId));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"match\":{\"query\":\"paimon lake\"}}",
                "{\"match\":{\"column\":\"content\",\"terms\":\"paimon lake\"}}"
            })
    public void testRawPathAppliesFilterOverTheWholeRawCorpus(String query) throws Exception {
        // Rows 0-999 are covered by the full-text index, rows 1000-1999 are not. In full-text
        // mode full the uncovered rows are searched through a temporary index; a filter must not
        // shrink that temporary corpus, so scores of the returned raw rows equal the scores of an
        // unfiltered raw search.
        int rowCount = 2_000;
        int indexedRows = 1_000;
        Dataset dataset = writeDataset("raw_corpus", rowCount, 8, 42, indexedRows);
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        options.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full");
        FileStoreTable table = (FileStoreTable) dataset.table.copy(options);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        int limit = 20;
        int idFrom = 1_800;

        ScoredGlobalIndexResult unfiltered =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(rowCount)
                                .executeLocal();
        ScoredGlobalIndexResult filtered =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(limit)
                                .withFilter(builder.greaterOrEqual(0, idFrom))
                                .executeLocal();

        assertThat(filtered.results().getLongCardinality()).isEqualTo(limit);
        for (long rowId : filtered.results()) {
            assertThat(rowId).isGreaterThanOrEqualTo(idFrom);
            assertThat(unfiltered.results().contains(rowId)).isTrue();
            assertThat(filtered.scoreGetter().score(rowId))
                    .as("row %s must keep the score of the unfiltered raw corpus", rowId)
                    .isEqualTo(unfiltered.scoreGetter().score(rowId));
        }
    }

    @Test
    public void testRawPathSkipsUnrelatedBlobFiles() throws Exception {
        // The fixture writes and indexes the first batch. Only the second batch needs raw search.
        FileStoreTable indexedTable = writeDataset("raw_blob", 8, 2, 42).table;
        TableSchema schema =
                new FileSystemSchemaManager(indexedTable.fileIO(), indexedTable.location())
                        .commitChanges(SchemaChange.addColumn("attachment", DataTypes.BLOB()));
        FileStoreTable table = indexedTable.copy(schema);
        String[] contents = {
            "fresh", "fresh fresh fresh fresh", "fresh lake", "lake lake lake lake"
        };
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < contents.length; i++) {
                write.write(
                        GenericRow.of(
                                8 + i,
                                0,
                                0,
                                BinaryString.fromString(contents[i]),
                                Blob.fromData(new byte[1024 * 1024])));
            }
            commit.commit(write.prepareCommit());
        }
        assertThat(table.fileIO().listFiles(table.location(), true))
                .anyMatch(file -> isBlobFile(file.getPath().getName()));

        FileIO fileIO = spy(table.fileIO());
        table =
                new AppendOnlyFileStoreTable(
                        fileIO, table.location(), table.schema(), CatalogEnvironment.empty());
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        options.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full");
        table = table.copy(options);
        String query = matchQuery("fresh");
        ScoredGlobalIndexResult all =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(contents.length)
                                .executeLocal();
        assertThat(all.results()).containsExactly(8L, 9L, 10L);
        assertThat(all.topK(1).results()).containsExactly(9L);

        doThrow(new IOException("Full-text raw search must not open unrelated BLOB files"))
                .when(fileIO)
                .newInputStream(argThat(path -> isBlobFile(path.getName())));
        // `id` is outside the base projection and moves from position 0 to position 2.
        Predicate filter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 10);
        for (String mode : new String[] {"full", "detail"}) {
            FileStoreTable searchTable =
                    table.copy(
                            Collections.singletonMap(
                                    CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), mode));
            ScoredGlobalIndexResult filtered =
                    (ScoredGlobalIndexResult)
                            searchTable
                                    .newFullTextSearchBuilder()
                                    .withQuery("content", query)
                                    .withLimit(1)
                                    .withFilter(filter)
                                    .executeLocal();
            assertThat(filtered.results()).as("top result in %s mode", mode).containsExactly(10L);
            assertThat(Float.floatToRawIntBits(filtered.scoreGetter().score(10L)))
                    .isEqualTo(Float.floatToRawIntBits(all.scoreGetter().score(10L)));
        }
        verify(fileIO, never()).newInputStream(argThat(path -> isBlobFile(path.getName())));
    }

    /**
     * Run with {@code mvn -pl paimon-full-text test -Dtest=NativeFullTextRowFilterTest
     * -DextraJavaTestArgs=-Dpaimon.benchmark=true}. Prints one line per strategy.
     */
    @Test
    @EnabledIfSystemProperty(named = "paimon.benchmark", matches = "true")
    public void benchmarkRowFilterStrategies() throws Exception {
        int rowCount = 200_000;
        int categories = 100; // 1% selectivity per category
        Dataset dataset = writeDataset("benchmark", rowCount, categories, 7);
        FileStoreTable table = dataset.table;
        FileStoreTable fullModeTable =
                (FileStoreTable)
                        table.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full"));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        String query = matchQuery("paimon lake");
        int limit = 10;
        int category = 17;

        System.out.printf(
                "%nfull-text row filter benchmark: rows=%d, categories=%d, limit=%d%n",
                rowCount, categories, limit);
        long baseline =
                time(
                        "no filter (baseline)",
                        () ->
                                table.newFullTextSearchBuilder()
                                        .withQuery("content", query)
                                        .withLimit(limit)
                                        .executeLocal());
        long preFilter =
                time(
                        "withFilter via btree index (1% selective)",
                        () ->
                                table.newFullTextSearchBuilder()
                                        .withQuery("content", query)
                                        .withLimit(limit)
                                        .withFilter(builder.equal(1, category))
                                        .executeLocal());
        time(
                "withFilter via btree index (dense, ~99% selective)",
                () ->
                        table.newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(limit)
                                .withFilter(builder.notEqual(1, category))
                                .executeLocal());
        time(
                "over-fetch limit*100 then client-side filter (old workaround)",
                () -> {
                    ScoredGlobalIndexResult result =
                            (ScoredGlobalIndexResult)
                                    table.newFullTextSearchBuilder()
                                            .withQuery("content", query)
                                            .withLimit(limit * 100)
                                            .executeLocal();
                    List<Long> kept = new ArrayList<>();
                    for (long rowId : result.results()) {
                        if (dataset.categoryOf.get(rowId) == category) {
                            kept.add(rowId);
                        }
                    }
                    return kept;
                });
        Predicate unindexedFilter = builder.equal(2, 3);
        time(
                "withFilter on unindexed column, scalar mode full (raw scan)",
                () ->
                        fullModeTable
                                .newFullTextSearchBuilder()
                                .withQuery("content", query)
                                .withLimit(limit)
                                .withFilter(unindexedFilter)
                                .executeLocal());
        System.out.printf(
                "pre-filter overhead over baseline: %.1fx%n", (double) preFilter / baseline);
    }

    private static long time(String name, Supplier<Object> action) {
        for (int i = 0; i < 3; i++) {
            action.get();
        }
        int iterations = 10;
        long best = Long.MAX_VALUE;
        long total = 0;
        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            action.get();
            long elapsed = System.nanoTime() - start;
            best = Math.min(best, elapsed);
            total += elapsed;
        }
        System.out.printf(
                "  %-64s best %7.1f ms  avg %7.1f ms%n",
                name, best / 1_000_000.0, total / iterations / 1_000_000.0);
        return best;
    }

    private static final class Dataset {
        final FileStoreTable table;
        final Map<Long, Integer> categoryOf;
        final List<String> contents;

        Dataset(FileStoreTable table, Map<Long, Integer> categoryOf, List<String> contents) {
            this.table = table;
            this.categoryOf = categoryOf;
            this.contents = contents;
        }
    }

    /**
     * Table (id INT, category INT, other INT, content STRING) with a native full-text index on
     * {@code content} and a btree index on {@code category}; {@code other} stays unindexed.
     */
    private Dataset writeDataset(String tableName, int rowCount, int categories, long seed)
            throws Exception {
        return writeDataset(tableName, rowCount, categories, seed, rowCount);
    }

    private FileStoreTable createTable(String tableName, RowType rowType, boolean deletionVectors)
            throws Exception {
        Path tablePath = new Path(tempDir.resolve(tableName).toUri());
        LocalFileIO fileIO = LocalFileIO.create();
        Options options = new Options();
        options.set(PATH, tablePath.toString());
        options.set(ROW_TRACKING_ENABLED, true);
        options.set(DATA_EVOLUTION_ENABLED, true);
        options.set(GLOBAL_INDEX_ENABLED, true);
        options.set(CoreOptions.DELETION_VECTORS_ENABLED, deletionVectors);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(fileIO, tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                options.toMap(),
                                ""));
        return new AppendOnlyFileStoreTable(
                FileIOFinder.find(tablePath), tablePath, tableSchema, CatalogEnvironment.empty());
    }

    private Dataset writeDataset(
            String tableName, int rowCount, int categories, long seed, int fullTextIndexedRows)
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.STRING()
                        },
                        new String[] {"id", "category", "other", "content"});
        FileStoreTable table = createTable(tableName, rowType, false);
        Random random = new Random(seed);
        Map<Long, Integer> categoryOf = new HashMap<>();
        List<String> contents = new ArrayList<>(rowCount);
        List<Integer> categoryValues = new ArrayList<>(rowCount);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < rowCount; i++) {
                int category = random.nextInt(categories);
                StringBuilder content = new StringBuilder();
                int words = 3 + random.nextInt(8);
                for (int w = 0; w < words; w++) {
                    content.append(WORDS[random.nextInt(WORDS.length)]).append(' ');
                }
                contents.add(content.toString().trim());
                categoryValues.add(category);
                categoryOf.put((long) i, category);
                write.write(
                        GenericRow.of(
                                i,
                                category,
                                random.nextInt(10),
                                BinaryString.fromString(contents.get(i))));
            }
            commit.commit(write.prepareCommit());
        }

        Range rowRange = new Range(0, rowCount - 1);
        DataField contentField = table.rowType().getField("content");
        GlobalIndexSingleColumnWriter textWriter =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                NativeFullTextGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(contentField),
                                table.coreOptions().toConfiguration());
        for (int i = 0; i < fullTextIndexedRows; i++) {
            textWriter.write(BinaryString.fromString(contents.get(i)), i);
        }
        List<IndexFileMeta> indexFiles =
                new ArrayList<>(
                        GlobalIndexBuilderUtils.toIndexFileMetas(
                                table.fileIO(),
                                table.coreOptions(),
                                new Range(0, fullTextIndexedRows - 1),
                                contentField.id(),
                                NativeFullTextGlobalIndexerFactory.IDENTIFIER,
                                textWriter.finish()));

        DataField categoryField = table.rowType().getField("category");
        GlobalIndexSingleColumnWriter categoryWriter =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                BTreeGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(categoryField),
                                table.coreOptions().toConfiguration());
        // The btree writer is an SST writer: keys must arrive in sorted order.
        List<Integer> rowIdsByCategory = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++) {
            rowIdsByCategory.add(i);
        }
        rowIdsByCategory.sort(
                (a, b) -> {
                    int byCategory = Integer.compare(categoryValues.get(a), categoryValues.get(b));
                    return byCategory != 0 ? byCategory : Integer.compare(a, b);
                });
        for (int rowId : rowIdsByCategory) {
            categoryWriter.write(categoryValues.get(rowId), rowId);
        }
        List<ResultEntry> categoryEntries = categoryWriter.finish();
        indexFiles.addAll(
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        categoryField.id(),
                        BTreeGlobalIndexerFactory.IDENTIFIER,
                        categoryEntries));

        commitIndexes(table, indexFiles);
        return new Dataset(table, categoryOf, contents);
    }

    private static void commitIndexes(FileStoreTable table, List<IndexFileMeta> indexFiles)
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

    private static String matchQuery(String terms) {
        return "{\"match\":{\"query\":\"" + terms + "\"}}";
    }
}
