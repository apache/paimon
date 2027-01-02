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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.bitmap.CentroidScalarIndex;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FullTextSearch;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.type.TypeReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link NativeFullTextGlobalIndexWriter} and {@link NativeFullTextGlobalIndexReader}. */
public class NativeFullTextGlobalIndexTest {

    @TempDir java.nio.file.Path tempDir;

    private FileIO fileIO;
    private Path indexPath;

    @BeforeEach
    public void setup() {
        fileIO = new LocalFileIO();
        indexPath = new Path(tempDir.toString());
    }

    @AfterEach
    public void cleanup() throws IOException {
        if (fileIO != null) {
            fileIO.delete(indexPath, true);
        }
    }

    private GlobalIndexFileWriter createFileWriter(Path path) {
        return new GlobalIndexFileWriter() {
            @Override
            public String newFilePath(String prefix) {
                return new Path(path, prefix + "-" + UUID.randomUUID()).toString();
            }

            @Override
            public PositionOutputStream newOutputStream(String filePath) throws IOException {
                return fileIO.newOutputStream(new Path(filePath), false);
            }
        };
    }

    private GlobalIndexFileReader createFileReader() {
        return meta -> fileIO.newInputStream(meta.filePath());
    }

    private List<GlobalIndexIOMeta> toIOMetas(List<ResultEntry> results) throws IOException {
        assertThat(results).hasSize(1);
        ResultEntry result = results.get(0);
        Path filePath = new Path(result.filePath());
        return Collections.singletonList(
                new GlobalIndexIOMeta(filePath, fileIO.getFileSize(filePath), result.meta()));
    }

    private NativeFullTextGlobalIndexReader createReader(
            GlobalIndexFileReader fileReader, List<GlobalIndexIOMeta> metas) {
        return new NativeFullTextGlobalIndexReader(fileReader, metas, newDirectExecutorService());
    }

    private NativeFullTextIndexOptions indexOptions(Options options) {
        return new NativeFullTextIndexOptions(
                options.removePrefix(NativeFullTextIndexOptions.FULL_TEXT_PREFIX).toMap());
    }

    private Map<String, String> serializedOptions(byte[] metadata) {
        return JsonSerdeUtil.fromJson(
                new String(metadata, StandardCharsets.UTF_8),
                new TypeReference<Map<String, String>>() {});
    }

    @Test
    public void testEndToEnd() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        writer.write(BinaryString.fromString("Apache Paimon is a streaming data lake platform"), 0);
        writer.write(BinaryString.fromString("Native full-text search runs in Rust"), 1);
        writer.write(BinaryString.fromString("Paimon supports real-time data ingestion"), 2);

        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);
        assertThat(results.get(0).rowCount()).isEqualTo(3);

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            FullTextSearch search = new FullTextSearch("text", matchQuery("paimon"), 10);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();

            ScoredGlobalIndexResult scored = searchResult.get();
            RoaringNavigableMap64 rowIds = scored.results();
            // Row 0 and row 2 mention "paimon"
            assertThat(rowIds.getLongCardinality()).isEqualTo(2);
            assertThat(rowIds.contains(0L)).isTrue();
            assertThat(rowIds.contains(2L)).isTrue();

            // Scores should be positive
            float score0 = scored.scoreGetter().score(0L);
            float score2 = scored.scoreGetter().score(2L);
            assertThat(score0).isGreaterThan(0);
            assertThat(score2).isGreaterThan(0);
        }
    }

    @Test
    public void testWriterPersistsTokenizerMeta() throws IOException {
        Options options = new Options();
        options.set("full-text.tokenizer", "ngram");
        options.set("full-text.ngram.min-gram", "2");
        options.set("full-text.ngram.max-gram", "2");

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(fileWriter, indexOptions(options));

        writer.write(BinaryString.fromString("Apache Paimon supports Chinese text"), 0);
        List<ResultEntry> results = writer.finish();

        assertThat(results).hasSize(1);
        Map<String, String> indexOptions = serializedOptions(results.get(0).meta());
        assertThat(indexOptions)
                .containsEntry("tokenizer", "ngram")
                .containsEntry("ngram.min-gram", "2")
                .containsEntry("ngram.max-gram", "2");
    }

    @Test
    void testTextMatchReturnsAllMatchingSparseRowIds() throws IOException {
        Options options = new Options();
        options.set("full-text.tokenizer", "whitespace");
        options.set("full-text.lower-case", "false");
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(
                        createFileWriter(indexPath), indexOptions(options));
        long sparseId = 1L << 36;
        writer.write("orchard apple", 3L);
        writer.write("orchard lime", sparseId);
        writer.write("Orchard apple", sparseId + 1);
        writer.write(null, sparseId + 2);

        List<GlobalIndexIOMeta> files = toIOMetas(writer.finish());
        String analysis = "{\"lower-case\":\"false\",\"tokenizer\":\"whitespace\"}";
        FieldRef content = new FieldRef(0, "content", DataTypes.STRING());
        NativeFullTextGlobalIndexerFactory factory = new NativeFullTextGlobalIndexerFactory();
        assertThat(factory.supportsTextMatch(files.get(0), analysis)).isTrue();
        assertThat(factory.supportsTextMatch(files.get(0), "{}")).isFalse();
        assertThat(factory.matchesText("orchard apple", "orchard apple", true, analysis)).isTrue();
        assertThat(factory.matchesText("Orchard apple", "orchard apple", true, analysis)).isFalse();
        try (NativeFullTextGlobalIndexReader reader = createReader(createFileReader(), files)) {
            assertThat(
                            reader.visitTextMatch(content, "orchard apple", true, analysis)
                                    .join()
                                    .get()
                                    .results())
                    .containsExactly(3L);
            assertThat(
                            reader.visitTextMatch(content, "orchard apple", false, analysis)
                                    .join()
                                    .get()
                                    .results())
                    .containsExactly(3L, sparseId, sparseId + 1);
            assertThat(reader.visitTextMatch(content, "orchard apple", true, "{}").join())
                    .isEmpty();
        }

        RowType rowType = RowType.of(new DataField(0, "content", DataTypes.STRING()));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate terms =
                PredicateBuilder.and(
                        builder.textMatch(0, "apple lime", false, analysis),
                        builder.textMatch(0, "orchard apple", true, analysis));
        GlobalIndexFileReader fileReader = createFileReader();
        AtomicInteger opens = new AtomicInteger();
        GlobalIndexFileReader countingReader =
                file -> {
                    opens.incrementAndGet();
                    return fileReader.getInputStream(file);
                };
        IOFunction<Integer, RoaringNavigableMap64> filter =
                CentroidScalarIndex.filter(
                        countingReader,
                        Collections.emptyMap(),
                        rowType,
                        rowType,
                        terms,
                        sparseId,
                        2,
                        null,
                        (fieldId, executor) ->
                                new NativeFullTextGlobalIndexReader(
                                        countingReader, files, executor));
        assertThat(filter.apply(0)).containsExactly(3L);
        assertThat(filter.apply(1)).isEmpty();
        assertThat(opens).hasValue(1);
    }

    @Test
    public void testJiebaTokenizerFindsChineseWord() throws IOException {
        Options options = new Options();
        options.set("full-text.tokenizer", "jieba");

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(fileWriter, indexOptions(options));

        writer.write(BinaryString.fromString("张华在百货公司当售货员"), 0);
        writer.write(BinaryString.fromString("Apache Paimon supports full text search"), 1);

        List<ResultEntry> results = writer.finish();
        assertThat(serializedOptions(results.get(0).meta())).containsEntry("tokenizer", "jieba");

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            FullTextSearch search =
                    new FullTextSearch(
                            "content",
                            "{\"match\":{\"column\":\"content\",\"query\":\"售货员\"}}",
                            10);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();

            RoaringNavigableMap64 rowIds = searchResult.get().results();
            assertThat(rowIds.getLongCardinality()).isEqualTo(1);
            assertThat(rowIds.contains(0L)).isTrue();
        }
    }

    @Test
    public void testIcuSplitTokenizerFindsChineseWordsAndIdentifierParts() throws IOException {
        Options options = new Options();
        options.set("full-text.tokenizer", "icu/split");
        options.set("full-text.stem", "false");
        options.set("full-text.remove-stop-words", "false");

        List<ResultEntry> results;
        try (NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(
                        createFileWriter(indexPath), indexOptions(options))) {
            writer.write(
                    BinaryString.fromString(
                            "Paimon支持中文搜索和Rust开发 hello_world alpha.beta getUserName"),
                    0);
            writer.write(
                    BinaryString.fromString("Paimon支持英文搜索和Java开发 hello planet alpha gamma"), 1);
            results = writer.finish();
        }
        assertThat(serializedOptions(results.get(0).meta()))
                .containsEntry("tokenizer", "icu/split");

        try (NativeFullTextGlobalIndexReader reader =
                createReader(createFileReader(), toIOMetas(results))) {
            for (String query : new String[] {"中文", "RUST", "world", "beta", "getusername"}) {
                Optional<ScoredGlobalIndexResult> searchResult =
                        reader.visitFullTextSearch(
                                        new FullTextSearch("text", matchQuery(query), 10))
                                .join();
                assertThat(searchResult).as("query: %s", query).isPresent();
                assertThat(searchResult.get().results()).as("query: %s", query).containsExactly(0L);
            }

            // Splitting identifiers on punctuation must not split camelCase identifiers.
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(new FullTextSearch("text", matchQuery("user"), 10))
                            .join();
            assertThat(searchResult).isPresent();
            assertThat(searchResult.get().results()).isEmpty();
        }
    }

    @Test
    public void testSearchNoResults() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        writer.write(BinaryString.fromString("Hello world"), 0);
        writer.write(BinaryString.fromString("Foo bar baz"), 1);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            FullTextSearch search = new FullTextSearch("text", matchQuery("nonexistent"), 10);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();

            RoaringNavigableMap64 rowIds = searchResult.get().results();
            assertThat(rowIds.getLongCardinality()).isEqualTo(0);
        }
    }

    @Test
    public void testNullFieldSkipped() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        writer.write(BinaryString.fromString("Paimon data lake"), 0);
        writer.write(null, 1); // row 1 is null, should be skipped
        writer.write(BinaryString.fromString("Paimon streaming"), 2);

        List<ResultEntry> results = writer.finish();
        assertThat(results.get(0).rowCount()).isEqualTo(3);

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            FullTextSearch search = new FullTextSearch("text", matchQuery("paimon"), 10);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();

            ScoredGlobalIndexResult scored = searchResult.get();
            RoaringNavigableMap64 rowIds = scored.results();
            // Row 0 and row 2 match, row 1 was null
            assertThat(rowIds.getLongCardinality()).isEqualTo(2);
            assertThat(rowIds.contains(0L)).isTrue();
            assertThat(rowIds.contains(1L)).isFalse();
            assertThat(rowIds.contains(2L)).isTrue();
        }
    }

    @Test
    public void testEmptyIndex() {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        List<ResultEntry> results = writer.finish();
        assertThat(results).isEmpty();
    }

    @Test
    public void testLargeDataset() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        int numDocs = 500;
        for (int i = 0; i < numDocs; i++) {
            String text = "document number " + i + " with some searchable content";
            if (i % 10 == 0) {
                text += " special_keyword";
            }
            writer.write(BinaryString.fromString(text), i);
        }

        List<ResultEntry> results = writer.finish();
        assertThat(results.get(0).rowCount()).isEqualTo(numDocs);

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            // Search for the special keyword — should match every 10th doc
            FullTextSearch search = new FullTextSearch("text", matchQuery("special_keyword"), 1000);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();

            ScoredGlobalIndexResult scored = searchResult.get();
            RoaringNavigableMap64 rowIds = scored.results();
            assertThat(rowIds.getLongCardinality()).isEqualTo(50);
            assertThat(rowIds.contains(0L)).isTrue();
            assertThat(rowIds.contains(10L)).isTrue();
            assertThat(rowIds.contains(490L)).isTrue();
            assertThat(rowIds.contains(1L)).isFalse();
        }
    }

    @Test
    public void testLimitRespected() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        for (int i = 0; i < 20; i++) {
            writer.write(BinaryString.fromString("paimon document " + i), i);
        }

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            // Limit to 5 results
            FullTextSearch search = new FullTextSearch("text", matchQuery("paimon"), 5);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();

            RoaringNavigableMap64 rowIds = searchResult.get().results();
            assertThat(rowIds.getLongCardinality()).isEqualTo(5);
        }
    }

    @Test
    public void testIncludeRowIdsSearchesFullShardBeforeTopK() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        writer.write(BinaryString.fromString("paimon paimon paimon paimon"), 0);
        writer.write(BinaryString.fromString("paimon paimon"), 1);
        writer.write(BinaryString.fromString("paimon"), 2);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        RoaringNavigableMap64 includeRowIds = new RoaringNavigableMap64();
        includeRowIds.add(2L);
        FullTextSearch search =
                new FullTextSearch("text", matchQuery("paimon"), 1)
                        .withIncludeRowIds(includeRowIds);

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();

            RoaringNavigableMap64 rowIds = searchResult.get().results();
            assertThat(rowIds.getLongCardinality()).isEqualTo(1);
            assertThat(rowIds.contains(2L)).isTrue();
        }
    }

    @Test
    public void testRepeatedReadersReturnConsistentResults() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);
        writer.write(BinaryString.fromString("Apache Paimon streaming lake"), 0);
        writer.write(BinaryString.fromString("Native full-text search"), 1);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();
        FullTextSearch search = new FullTextSearch("text", matchQuery("paimon"), 10);

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            Optional<ScoredGlobalIndexResult> result = reader.visitFullTextSearch(search).join();
            assertThat(result).isPresent();
            assertThat(result.get().results().contains(0L)).isTrue();
        }

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            Optional<ScoredGlobalIndexResult> result = reader.visitFullTextSearch(search).join();
            assertThat(result).isPresent();
            assertThat(result.get().results().getLongCardinality()).isEqualTo(1);
            assertThat(result.get().results().contains(0L)).isTrue();
        }
    }

    @Test
    public void testViaIndexer() throws IOException {
        NativeFullTextGlobalIndexer indexer = new NativeFullTextGlobalIndexer();

        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer =
                (NativeFullTextGlobalIndexWriter) indexer.createWriter(fileWriter);

        writer.write(BinaryString.fromString("test via indexer factory"), 0);
        List<ResultEntry> results = writer.finish();
        assertThat(results).hasSize(1);

        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader =
                (NativeFullTextGlobalIndexReader)
                        indexer.createReader(
                                fileReader, metas, 1, null, newDirectExecutorService())) {
            FullTextSearch search = new FullTextSearch("text", matchQuery("indexer"), 10);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();
            assertThat(searchResult.get().results().getLongCardinality()).isEqualTo(1);
            assertThat(searchResult.get().results().contains(0L)).isTrue();
        }
    }

    @Test
    public void testStructuredBoostQueryDemotesNegativeMatches() throws IOException {
        GlobalIndexFileWriter fileWriter = createFileWriter(indexPath);
        NativeFullTextGlobalIndexWriter writer = new NativeFullTextGlobalIndexWriter(fileWriter);

        writer.write(BinaryString.fromString("paimon lake"), 0);
        writer.write(BinaryString.fromString("paimon vector"), 1);

        List<ResultEntry> results = writer.finish();
        List<GlobalIndexIOMeta> metas = toIOMetas(results);
        GlobalIndexFileReader fileReader = createFileReader();

        try (NativeFullTextGlobalIndexReader reader = createReader(fileReader, metas)) {
            FullTextSearch search =
                    new FullTextSearch("text", boostQuery("paimon", "vector", 0.5f), 10);
            Optional<ScoredGlobalIndexResult> searchResult =
                    reader.visitFullTextSearch(search).join();
            assertThat(searchResult).isPresent();
            assertThat(searchResult.get().results().contains(0L)).isTrue();
            assertThat(searchResult.get().results().contains(1L)).isTrue();
            assertThat(searchResult.get().scoreGetter().score(0L))
                    .isGreaterThan(searchResult.get().scoreGetter().score(1L));
        }
    }

    private static String matchQuery(String terms) {
        return "{\"match\":{\"query\":\"" + terms + "\"}}";
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"match\":{\"column\":\"content\",\"terms\":\"content\"}}",
                "{\"phrase\":{\"column\":\"content\",\"terms\":\"content\"}}",
                "{\"boolean\":{\"must\":[{\"match\":{\"column\":\"content\",\"terms\":\"content\"}}]}}",
                "{\"boost\":{\"positive\":{\"match\":{\"column\":\"content\",\"terms\":\"content\"}},"
                        + "\"negative\":{\"match\":{\"column\":\"content\",\"terms\":\"vector\"}},\"negative_boost\":0.5}}",
                "{\"multi_match\":{\"columns\":[\"content\"],\"terms\":\"content\"}}"
            })
    public void testSearchWithTableColumnName(String query) throws IOException {
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(createFileWriter(indexPath));
        writer.write(BinaryString.fromString("content paimon lake"), 0);
        writer.write(BinaryString.fromString("vector indexing"), 1);
        writer.write(BinaryString.fromString("content full text"), 2);
        List<GlobalIndexIOMeta> metas = toIOMetas(writer.finish());

        try (NativeFullTextGlobalIndexReader reader = createReader(createFileReader(), metas)) {
            FullTextSearch search = new FullTextSearch("content", query, 10);
            ScoredGlobalIndexResult result = reader.visitFullTextSearch(search).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(2);
            assertThat(result.results().contains(0L)).isTrue();
            assertThat(result.results().contains(2L)).isTrue();

            ScoredGlobalIndexResult baseline =
                    reader.visitFullTextSearch(
                                    new FullTextSearch("content", matchQuery("content"), 10))
                            .join()
                            .get();
            assertThat(result.scoreGetter().score(0L)).isEqualTo(baseline.scoreGetter().score(0L));
            assertThat(result.scoreGetter().score(2L)).isEqualTo(baseline.scoreGetter().score(2L));

            RoaringNavigableMap64 included = new RoaringNavigableMap64();
            included.add(2L);
            result = reader.visitFullTextSearch(search.withIncludeRowIds(included)).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(1);
            assertThat(result.results().contains(2L)).isTrue();
            assertThat(result.scoreGetter().score(2L)).isEqualTo(baseline.scoreGetter().score(2L));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "text-field",
                "text-fields",
                "columns",
                "text_fields",
                "fulltext.text-field",
                "tantivy.text-field"
            })
    public void testSearchWithCustomNativeField(String option) throws IOException {
        assertSearchWithCustomNativeField(Collections.singletonMap(option, "body"));
    }

    @Test
    public void testSearchWithNativeFieldListAndPrecedence() throws IOException {
        for (String option : new String[] {"text-fields", "columns"}) {
            for (String fields : new String[] {"body,title", " ; body ; title, body ; "}) {
                assertSearchWithCustomNativeField(Collections.singletonMap(option, fields));
                for (boolean listFirst : new boolean[] {true, false}) {
                    Map<String, String> options = new LinkedHashMap<>();
                    if (listFirst) {
                        options.put(option, fields);
                        options.put("text-field", "unused");
                    } else {
                        options.put("text-field", "unused");
                        options.put(option, fields);
                    }
                    assertSearchWithCustomNativeField(options);
                }
            }
        }
    }

    @Test
    public void testSearchWithConflictingNativeFieldAliases() throws IOException {
        String firstOrder = "{\"text-fields\":\"body\",\"columns\":\"title\"}";
        String secondOrder = "{\"columns\":\"title\",\"text-fields\":\"body\"}";
        NativeFullTextIndexOptions options =
                new NativeFullTextIndexOptions(
                        JsonSerdeUtil.parseJsonMap(firstOrder, String.class));
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(createFileWriter(indexPath), options);
        writer.write(BinaryString.fromString("apache paimon"), 0);
        GlobalIndexIOMeta archive = toIOMetas(writer.finish()).get(0);
        FullTextSearch search =
                new FullTextSearch(
                        "content", "{\"match\":{\"column\":\"content\",\"terms\":\"paimon\"}}", 10);

        // The same archive must be readable regardless of the order of the recorded options.
        for (String serializedOptions : new String[] {firstOrder, secondOrder}) {
            GlobalIndexIOMeta meta =
                    new GlobalIndexIOMeta(
                            archive.filePath(),
                            archive.fileSize(),
                            serializedOptions.getBytes(StandardCharsets.UTF_8));
            try (NativeFullTextGlobalIndexReader reader =
                    createReader(createFileReader(), Collections.singletonList(meta))) {
                assertThat(reader.visitFullTextSearch(search).join().get().results())
                        .containsExactly(0L);
            }
        }
    }

    @Test
    public void testOmittedColumnWithMultipleNativeFields() throws IOException {
        NativeFullTextIndexOptions options =
                new NativeFullTextIndexOptions(
                        Collections.singletonMap("text-fields", "body,title"));
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(createFileWriter(indexPath), options);
        writer.write(BinaryString.fromString("apache paimon"), 0);

        try (NativeFullTextGlobalIndexReader reader =
                createReader(createFileReader(), toIOMetas(writer.finish()))) {
            FullTextSearch match = new FullTextSearch("content", matchQuery("apache paimon"), 10);
            assertThat(reader.visitFullTextSearch(match).join().get().results())
                    .containsExactly(0L);

            FullTextSearch phrase =
                    new FullTextSearch("content", "{\"phrase\":{\"terms\":\"apache paimon\"}}", 10);
            assertThatThrownBy(() -> reader.visitFullTextSearch(phrase).join())
                    .hasRootCauseMessage(
                            "invalid query: full-text query column must be set for multi-field indexes");

            FullTextSearch explicitPhrase =
                    new FullTextSearch(
                            "content",
                            "{\"phrase\":{\"column\":\"content\",\"terms\":\"apache paimon\"}}",
                            10);
            assertThat(reader.visitFullTextSearch(explicitPhrase).join().get().results())
                    .containsExactly(0L);
        }
    }

    private void assertSearchWithCustomNativeField(Map<String, String> nativeOptions)
            throws IOException {
        NativeFullTextIndexOptions options = new NativeFullTextIndexOptions(nativeOptions);
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(createFileWriter(indexPath), options);
        writer.write(BinaryString.fromString("content paimon"), 0);
        List<GlobalIndexIOMeta> metas = toIOMetas(writer.finish());
        try (NativeFullTextGlobalIndexReader reader = createReader(createFileReader(), metas)) {
            for (String column : new String[] {"content", "text"}) {
                for (String query :
                        new String[] {
                            "{\"match\":{\"column\":\"" + column + "\",\"terms\":\"content\"}}",
                            "{\"multi_match\":{\"columns\":[\""
                                    + column
                                    + "\"],\"terms\":\"content\"}}",
                            "{\"match\":{\"column\":\"body\",\"terms\":\"content\"}}",
                            matchQuery("content")
                        }) {
                    ScoredGlobalIndexResult result =
                            reader.visitFullTextSearch(new FullTextSearch(column, query, 10))
                                    .join()
                                    .get();
                    assertThat(result.results().getLongCardinality()).isEqualTo(1);
                    assertThat(result.results().contains(0L)).isTrue();
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"match\":{\"query\":\"paimon\"}} {}",
                "{\"match\":{\"query\":\"spark\",\"query\":\"paimon\"}}",
                "{\"match\":{\"column\":\"content\",\"query\":\"paimon\"}} {}",
                "{\"match\":{\"column\":\"content\",\"query\":\"spark\",\"query\":\"paimon\"}}",
                "{\"match\":{\"column\":\"content\",\"query\":\"paimon\\uD800\"}}"
            })
    public void testColumnMappingPreservesNativeJsonErrors(String query) throws IOException {
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(createFileWriter(indexPath));
        writer.write(BinaryString.fromString("paimon"), 0);
        try (NativeFullTextGlobalIndexReader reader =
                createReader(createFileReader(), toIOMetas(writer.finish()))) {
            FullTextSearch search = new FullTextSearch("content", query, 10);
            assertThatThrownBy(() -> reader.visitFullTextSearch(search).join())
                    .rootCause()
                    .hasMessageStartingWith("json error:");
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"match\":{\"column\":\"other\",\"terms\":\"content\"}}",
                "{\"multi_match\":{\"columns\":[\"content\",\"other\"],\"terms\":\"content\"}}"
            })
    public void testSearchRejectsUnrelatedColumn(String query) throws IOException {
        NativeFullTextGlobalIndexWriter writer =
                new NativeFullTextGlobalIndexWriter(createFileWriter(indexPath));
        writer.write(BinaryString.fromString("content"), 0);
        List<GlobalIndexIOMeta> metas = toIOMetas(writer.finish());
        try (NativeFullTextGlobalIndexReader reader = createReader(createFileReader(), metas)) {
            assertThatThrownBy(
                            () ->
                                    reader.visitFullTextSearch(
                                                    new FullTextSearch("content", query, 10))
                                            .join())
                    .hasRootCauseMessage(
                            "invalid query: full-text query column 'other' is not configured for this index");
        }
    }

    private static String boostQuery(String positive, String negative, float negativeBoost) {
        return "{\"boost\":{\"positive\":"
                + matchQuery(positive)
                + ",\"negative\":"
                + matchQuery(negative)
                + ",\"negative_boost\":"
                + negativeBoost
                + "}}";
    }
}
