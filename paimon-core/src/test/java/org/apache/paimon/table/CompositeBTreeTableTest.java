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
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexCoverage;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Composite lookups must avoid single-column postings and retain uncovered data. */
class CompositeBTreeTableTest extends DataEvolutionTestBase {

    @Test
    void testInAndNullQueriesAvoidScalarPostingsAcrossReaderModes() throws Exception {
        createTableDefault();
        FileStoreTable table =
                table().copy(Collections.singletonMap("sorted-index.records-per-file", "13"));
        append(table, 0, 60);
        BatchWriteBuilder writes = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writes.newWrite();
                BatchTableCommit commit = writes.newCommit()) {
            write.write(
                    GenericRow.of(
                            null,
                            BinaryString.fromString("category-a"),
                            BinaryString.fromString("null-number")));
            write.write(GenericRow.of(7, null, BinaryString.fromString("null-category")));
            write.write(GenericRow.of(null, null, BinaryString.fromString("null-both")));
            commit.commit(write.prepareCommit());
        }
        build(table, "f0");
        build(table, "f1", "f0");
        deleteIndexFiles(table, 1);
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        List<Object> categories =
                new ArrayList<>(
                        Arrays.asList(
                                BinaryString.fromString("category-a"),
                                BinaryString.fromString("category-b"),
                                null));
        Predicate small = b.in(1, categories);
        for (int i = 0; i < 21; i++) {
            categories.add(BinaryString.fromString("absent-" + i));
        }
        Predicate numbers = b.in(0, Arrays.asList(7, 8, 7, null));
        Predicate joint = PredicateBuilder.and(small, numbers);
        List<Predicate> queries =
                Arrays.asList(
                        joint,
                        PredicateBuilder.and(b.in(1, categories), numbers),
                        PredicateBuilder.and(small, b.greaterThan(0, 7)),
                        PredicateBuilder.and(joint, b.greaterThan(0, 7)),
                        PredicateBuilder.and(b.isNull(1), b.greaterThan(0, 6)),
                        PredicateBuilder.and(b.isNull(1), b.isNull(0)),
                        PredicateBuilder.and(
                                b.equal(1, BinaryString.fromString("category-a")), b.isNull(0)),
                        PredicateBuilder.and(b.isNotNull(1), numbers),
                        PredicateBuilder.and(b.isNull(1), b.isNotNull(1)),
                        PredicateBuilder.and(b.equal(1, null), b.isNull(0)),
                        PredicateBuilder.or(b.isNull(1), joint));
        for (Predicate query : queries) {
            List<String> expected = read(withoutIndex, query);
            for (boolean inReader : Arrays.asList(false, true)) {
                for (String mode : Arrays.asList("fast", "full", "detail")) {
                    List<String> actual;
                    try {
                        actual = read(configured(table, mode, inReader), query);
                    } catch (Exception e) {
                        throw new AssertionError(
                                query + ", reader=" + inReader + ", mode=" + mode, e);
                    }
                    assertThat(actual)
                            .as("%s, reader=%s, mode=%s", query, inReader, mode)
                            .containsExactlyInAnyOrderElementsOf(expected);
                }
            }
        }
        List<String> indexed = read(withoutIndex, joint);
        append(table, 60, 80);
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(table, "fast", inReader), joint))
                    .containsExactlyInAnyOrderElementsOf(indexed);
            for (String mode : Arrays.asList("full", "detail")) {
                assertThat(read(configured(table, mode, inReader), joint))
                        .containsExactlyInAnyOrderElementsOf(read(withoutIndex, joint));
            }
        }
    }

    @Test
    void testPrefixAndRangeQueriesAcrossReaderModes() throws Exception {
        createTableDefault();
        FileStoreTable table =
                table().copy(Collections.singletonMap("sorted-index.records-per-file", "13"));
        append(table, 0, 60);
        BatchWriteBuilder writes = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writes.newWrite();
                BatchTableCommit commit = writes.newCommit()) {
            write.write(
                    GenericRow.of(
                            null,
                            BinaryString.fromString("category-a"),
                            BinaryString.fromString("null-number")));
            write.write(GenericRow.of(7, null, BinaryString.fromString("null-category")));
            commit.commit(write.prepareCommit());
        }
        build(table, "f1", "f0", "f2");
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate prefix = b.equal(1, BinaryString.fromString("category-a"));
        List<Predicate> queries =
                Arrays.asList(
                        prefix,
                        PredicateBuilder.and(prefix, b.equal(0, 7)),
                        PredicateBuilder.and(prefix, b.greaterThan(0, 7)),
                        PredicateBuilder.and(prefix, b.greaterOrEqual(0, 7)),
                        PredicateBuilder.and(prefix, b.lessThan(0, 7)),
                        PredicateBuilder.and(prefix, b.lessOrEqual(0, 7)),
                        PredicateBuilder.and(prefix, b.between(0, 6, 8)),
                        PredicateBuilder.and(prefix, b.greaterThan(0, 6), b.lessThan(0, 8)),
                        PredicateBuilder.and(prefix, b.greaterThan(0, 7), b.lessOrEqual(0, 7)),
                        PredicateBuilder.and(
                                prefix,
                                b.greaterThan(0, 7),
                                b.startsWith(2, BinaryString.fromString("p2"))),
                        PredicateBuilder.and(
                                b.greaterThan(1, BinaryString.fromString("category-a")),
                                b.equal(0, 7)),
                        b.equal(0, 7),
                        PredicateBuilder.or(
                                PredicateBuilder.and(prefix, b.greaterThan(0, 7)),
                                PredicateBuilder.and(
                                        b.equal(1, BinaryString.fromString("category-b")),
                                        b.lessOrEqual(0, 1))));
        for (Predicate query : queries) {
            List<String> expected = read(withoutIndex, query);
            for (boolean inReader : Arrays.asList(false, true)) {
                for (String mode : Arrays.asList("fast", "full", "detail")) {
                    assertThat(read(configured(table, mode, inReader), query))
                            .as("%s, reader=%s, mode=%s", query, inReader, mode)
                            .containsExactlyInAnyOrderElementsOf(expected);
                }
            }
        }
        append(table, 60, 80);
        Predicate query = PredicateBuilder.and(prefix, b.greaterThan(0, 7));
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(table, "fast", inReader), query)).hasSize(6);
            for (String mode : Arrays.asList("full", "detail")) {
                assertThat(read(configured(table, mode, inReader), query))
                        .containsExactlyInAnyOrderElementsOf(read(withoutIndex, query));
            }
        }
    }

    @Test
    void testAdaptiveScanKeepsSelectiveCompositeRange() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 20);
        build(table, "f1", "f0");
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate predicate =
                PredicateBuilder.and(
                        b.equal(1, BinaryString.fromString("category-a")), b.greaterThan(0, 7));

        FileStoreTable adaptive =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_SCALAR_INDEX_MAX_SELECTION_RANGES.key(),
                                "100000"));
        assertThat(adaptive.newReadBuilder().withFilter(predicate).newScan().plan().splits())
                .isNotEmpty()
                .hasOnlyElementsOfType(IndexedSplit.class);
        assertThat(read(adaptive, predicate)).containsExactlyInAnyOrder("p8", "p9");
    }

    @Test
    void testFastRangeOverflowScansUncoveredCompositeMatches() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 40);
        build(table, "f1", "f0");
        append(table, 40, 80);
        build(table, "f2");

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate predicate =
                PredicateBuilder.or(
                        query(builder, "category-a", 7),
                        builder.equal(2, BinaryString.fromString("p41")));
        FileStoreTable fast = configured(table, "fast", false);
        FileStoreTable capped =
                fast.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_SCALAR_INDEX_MAX_SELECTION_RANGES.key(),
                                "1"));
        assertThat(read(fast, predicate)).containsExactlyInAnyOrder("p7", "p27", "p41");
        assertThat(capped.newReadBuilder().withFilter(predicate).newScan().plan().splits())
                .isNotEmpty()
                .hasOnlyElementsOfType(DataSplit.class);
        assertThat(read(capped, predicate))
                .containsExactlyInAnyOrder("p7", "p27", "p41", "p47", "p67");
    }

    @Test
    void testRangesAvoidSingleColumnPostingsAndKeepResidualConditions() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 100);
        build(table, "f1");
        build(table, "f0");
        build(table, "f1", "f0");
        deleteIndexFiles(table, 1);
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate range =
                PredicateBuilder.and(
                        b.equal(1, BinaryString.fromString("category-a")), b.between(0, 6, 8));
        Predicate residual = PredicateBuilder.and(range, b.notEqual(0, 7));
        Predicate union =
                PredicateBuilder.or(
                        residual,
                        PredicateBuilder.and(
                                b.equal(1, BinaryString.fromString("category-b")),
                                b.greaterThan(0, 8)));
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        for (boolean inReader : Arrays.asList(false, true)) {
            for (Predicate query : Arrays.asList(range, residual, union)) {
                assertThat(read(configured(table, "fast", inReader), query))
                        .containsExactlyInAnyOrderElementsOf(read(withoutIndex, query));
            }
        }
    }

    @Test
    void testFastKeepsOverBudgetBitmapShardsAfterMetadataPruning() throws Exception {
        createTableDefault();
        FileStoreTable table =
                table().copy(Collections.singletonMap("source.split.target-size", "1 b"));
        for (int i = 0; i < 6; i += 2) {
            append(table, i, i + 2);
        }
        List<CommitMessage> messages = new ArrayList<>();
        for (Split split : table.newScan().plan().splits()) {
            messages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table,
                            "bitmap",
                            "f0",
                            (DataSplit) split,
                            table.latestSnapshot().get().id()));
        }
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
        List<IndexFileMeta> shards =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .collect(Collectors.toList());
        assertThat(shards).hasSize(3);
        long budget = shards.stream().mapToLong(IndexFileMeta::fileSize).max().getAsLong();
        build(table, "f1", "f0");
        append(table, 6, 8);

        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate missing = b.equal(1, BinaryString.fromString("missing"));
        // Metadata proves [0, 1] empty. Only [2, 5] needs a residual scan, not the unindexed tail.
        Predicate filter = PredicateBuilder.or(missing, b.greaterOrEqual(0, 2));
        FileStoreTable budgeted =
                table.copy(
                        Collections.singletonMap(
                                "bitmap-index.fallback-scan-max-size", budget + " b"));
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(budgeted, "fast", inReader), filter))
                    .as("inReader=%s", inReader)
                    .containsExactlyInAnyOrder("p2", "p3", "p4", "p5");
        }
    }

    @Test
    void testOneOverBudgetShardFallsBackForTheWholeDefinition() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 20);
        build(table, "f1", "f0", "f2");
        append(table, 20, 2200);
        build(table, "f1", "f0", "f2");
        List<IndexFileMeta> files =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .collect(Collectors.toList());
        long small =
                files.stream()
                        .filter(file -> file.globalIndexMeta().rowRange().to == 19)
                        .mapToLong(IndexFileMeta::fileSize)
                        .sum();
        long large =
                files.stream()
                        .filter(file -> file.globalIndexMeta().rowRange().from == 20)
                        .mapToLong(IndexFileMeta::fileSize)
                        .sum();
        assertThat(small).isPositive();
        assertThat(large).isGreaterThan(small);
        FileStoreTable budgeted =
                table.copy(
                        Collections.singletonMap(
                                "btree-index.fallback-scan-max-size", small + " b"));
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate range =
                PredicateBuilder.and(
                        b.equal(1, BinaryString.fromString("category-a")), b.between(0, 7, 8));
        Predicate conjunction =
                PredicateBuilder.and(range, b.startsWith(2, BinaryString.fromString("p")));
        Predicate union =
                PredicateBuilder.or(
                        range,
                        PredicateBuilder.and(
                                b.equal(1, BinaryString.fromString("category-b")),
                                b.greaterThan(0, 8)));
        Predicate multiRange =
                PredicateBuilder.and(
                        b.in(
                                1,
                                Arrays.asList(
                                        BinaryString.fromString("category-a"),
                                        BinaryString.fromString("category-b"))),
                        b.between(0, 7, 8));
        for (Predicate query : Arrays.asList(range, conjunction, union, multiRange)) {
            List<String> expected = read(withoutIndex, query);
            for (boolean inReader : Arrays.asList(false, true)) {
                for (String mode : Arrays.asList("fast", "full", "detail")) {
                    assertThat(read(configured(budgeted, mode, inReader), query))
                            .containsExactlyInAnyOrderElementsOf(expected);
                }
            }
        }
    }

    @Test
    void testCoexistsAndAvoidsSingleColumnPostings() throws Exception {
        createTableDefault();
        FileStoreTable table =
                table().copy(Collections.singletonMap("sorted-index.records-per-file", "13"));
        append(table, 0, 100);
        build(table, "f1");
        build(table, "f0");
        build(table, "f1", "f0");
        deleteIndexFiles(table, 1);
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate query = query(predicates, "category-a", 7);
        for (boolean inReader : Arrays.asList(false, true)) {
            FileStoreTable configured = configured(table, "full", inReader);
            assertThat(read(configured, query))
                    .containsExactlyInAnyOrder("p7", "p27", "p47", "p67", "p87");
            // Both OR branches are composite queries; predicate order differs from index order.
            Predicate union = PredicateBuilder.or(query, query(predicates, "category-b", 8));
            assertThat(read(configured, union)).hasSize(10).contains("p7", "p18", "p98");
            assertThat(read(configured, query(predicates, "missing", 7))).isEmpty();
            assertThat(read(configured, PredicateBuilder.and(query, predicates.equal(0, 8))))
                    .isEmpty();
            assertThat(
                            read(
                                    configured,
                                    PredicateBuilder.and(
                                            query,
                                            predicates.isNotNull(1),
                                            predicates.startsWith(
                                                    1, BinaryString.fromString("category-")),
                                            predicates.greaterThan(0, 5))))
                    .containsExactlyInAnyOrder("p7", "p27", "p47", "p67", "p87");
            assertThat(
                            read(
                                    configured,
                                    PredicateBuilder.and(
                                            query,
                                            predicates.startsWith(
                                                    1, BinaryString.fromString("missing")))))
                    .isEmpty();
        }
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(
                                table,
                                table.store().newIndexFileHandler().scanEntries().stream()
                                        .map(IndexManifestEntry::indexFile)
                                        .collect(Collectors.toList()))
                        .get()) {
            assertThat(scanner.scan(query).get().results().toRangeList())
                    .containsExactly(
                            new Range(7, 7),
                            new Range(27, 27),
                            new Range(47, 47),
                            new Range(67, 67),
                            new Range(87, 87));
        }
    }

    @Test
    void testPrefersLongestCompleteKey() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 100);
        build(table, "f1", "f0");
        build(table, "f1", "f0", "f2");
        // The wider posting list remains in the manifest, but reading it must fail.
        deleteIndexFiles(table, 2);
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate predicate =
                PredicateBuilder.and(
                        predicates.equal(2, BinaryString.fromString("p7")),
                        query(predicates, "category-a", 7));
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(table, "full", inReader), predicate)).containsExactly("p7");
        }
    }

    @Test
    void testUnsupportedScalarPredicatesRetainCompositeFallback() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 20);
        build(table, "f1", "f0");
        append(table, 20, 40);
        build(table, "f2");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate joint = query(predicates, "category-a", 7);
        Predicate unsupported = predicates.notLike(2, BinaryString.fromString("x%"));
        Predicate conjunction = PredicateBuilder.and(joint, unsupported);
        Predicate union =
                PredicateBuilder.or(joint, predicates.notLike(2, BinaryString.fromString("p1%")));
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(table, "fast", inReader), conjunction))
                    .containsExactlyInAnyOrderElementsOf(
                            inReader
                                    ? Arrays.asList("p7", "p27")
                                    : Collections.singletonList("p7"));
            for (String mode : Arrays.asList("full", "detail")) {
                FileStoreTable configured = configured(table, mode, inReader);
                if (inReader) {
                    assertThat(
                                    configured
                                            .newReadBuilder()
                                            .withFilter(conjunction)
                                            .newScan()
                                            .plan()
                                            .splits())
                            .isNotEmpty()
                            .allMatch(IndexQuerySplit.class::isInstance);
                    assertThat(
                                    configured
                                            .newReadBuilder()
                                            .withFilter(union)
                                            .newScan()
                                            .plan()
                                            .splits())
                            .isNotEmpty()
                            .allMatch(IndexQuerySplit.class::isInstance);
                }
                assertThat(read(configured, conjunction)).containsExactlyInAnyOrder("p7", "p27");
                assertThat(read(configured, union))
                        .containsExactlyInAnyOrderElementsOf(read(withoutIndex, union));
                FileStoreTable budgeted =
                        configured.copy(
                                Collections.singletonMap(
                                        "btree-index.fallback-scan-max-size", "0 b"));
                assertThat(
                                read(
                                        budgeted,
                                        PredicateBuilder.and(
                                                joint,
                                                predicates.contains(
                                                        2, BinaryString.fromString("7")))))
                        .containsExactlyInAnyOrder("p7", "p27");
            }
        }
    }

    @Test
    void testPartialResidualIndexCoverageAcrossSplits() throws Exception {
        createTableDefault();
        FileStoreTable table =
                table().copy(Collections.singletonMap("source.split.target-size", "1 b"));
        append(table, 0, 20);
        build(table, "f2");
        append(table, 20, 40);
        build(table, "f1", "f0");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate joint = query(predicates, "category-a", 7);
        Predicate unsupported =
                PredicateBuilder.and(joint, predicates.notLike(2, BinaryString.fromString("x%")));
        Predicate supported =
                PredicateBuilder.and(joint, predicates.startsWith(2, BinaryString.fromString("p")));
        for (boolean inReader : Arrays.asList(false, true)) {
            FileStoreTable configured = configured(table, "fast", inReader);
            assertThat(read(configured, unsupported)).containsExactlyInAnyOrder("p7", "p27");
            // The composite index covers the tail; the missing scalar group cannot rule it out.
            assertThat(read(configured, supported))
                    .containsExactlyInAnyOrderElementsOf(
                            inReader
                                    ? Arrays.asList("p7", "p27")
                                    : Collections.singletonList("p7"));
            FileStoreTable budgeted =
                    configured.copy(
                            Collections.singletonMap("btree-index.fallback-scan-max-size", "0 b"));
            assertThat(
                            read(
                                    budgeted,
                                    PredicateBuilder.and(
                                            joint,
                                            predicates.contains(2, BinaryString.fromString("p")))))
                    .containsExactlyInAnyOrder("p7", "p27");
            for (String mode : Arrays.asList("full", "detail")) {
                assertThat(read(configured(table, mode, inReader), supported))
                        .containsExactlyInAnyOrder("p7", "p27");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testReaderFallbackWithMatchingIndexCoverage(String mode) throws Exception {
        createTableDefault();
        FileStoreTable table = configured(table(), mode, true);
        append(table, 0, 40);
        build(table, "f1", "f0");
        build(table, "f2");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate joint = query(predicates, "category-a", 7);
        FileStoreTable budgeted =
                table.copy(Collections.singletonMap("btree-index.fallback-scan-max-size", "0 b"));
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        for (Predicate residual :
                Arrays.asList(
                        predicates.notLike(2, BinaryString.fromString("p1%")),
                        predicates.contains(2, BinaryString.fromString("3")))) {
            for (Predicate predicate :
                    Arrays.asList(
                            PredicateBuilder.and(joint, residual),
                            PredicateBuilder.or(joint, residual))) {
                assertThat(
                                budgeted.newReadBuilder()
                                        .withFilter(predicate)
                                        .newScan()
                                        .plan()
                                        .splits())
                        .isNotEmpty()
                        .allMatch(IndexQuerySplit.class::isInstance);
                assertThat(read(budgeted, predicate))
                        .containsExactlyInAnyOrderElementsOf(read(withoutIndex, predicate));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testReaderKeepsCandidatesOutsideResidualCoverage(String mode) throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 20);
        build(table, "f2");
        append(table, 20, 40);
        build(table, "f1", "f0");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate joint = query(predicates, "category-a", 7);
        FileStoreTable withoutIndex =
                table.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        for (String targetSize : Arrays.asList("1 b", "1 gb")) {
            FileStoreTable configured =
                    configured(table, mode, true)
                            .copy(Collections.singletonMap("source.split.target-size", targetSize));
            // The scalar metadata proves no match only in the first twenty rows.
            for (Predicate residual :
                    Arrays.asList(
                            predicates.equal(2, BinaryString.fromString("p27")),
                            predicates.notLike(2, BinaryString.fromString("p1%")))) {
                for (Predicate predicate :
                        Arrays.asList(
                                PredicateBuilder.and(joint, residual),
                                PredicateBuilder.or(joint, residual))) {
                    assertThat(
                                    configured
                                            .newReadBuilder()
                                            .withFilter(predicate)
                                            .newScan()
                                            .plan()
                                            .splits())
                            .isNotEmpty()
                            .allMatch(IndexQuerySplit.class::isInstance);
                    assertThat(read(configured, predicate))
                            .containsExactlyInAnyOrderElementsOf(read(withoutIndex, predicate));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testPublicScannerFallbackUsesActualSupportedCoverage(String mode) throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 20);
        build(table, "f2");
        append(table, 20, 40);
        build(table, "f2");
        build(table, "f1", "f0");
        List<IndexFileMeta> files = new ArrayList<>();
        for (IndexManifestEntry entry : table.store().newIndexFileHandler().scanEntries()) {
            IndexFileMeta file = entry.indexFile();
            if (file.globalIndexMeta().indexFieldId() == 2
                    && file.globalIndexMeta().rowRangeStart() == 20) {
                // Model a residual shard over the scan budget without creating a large fixture.
                file =
                        new IndexFileMeta(
                                file.indexType(),
                                file.fileName(),
                                1_000_000_000L,
                                file.rowCount(),
                                file.globalIndexMeta(),
                                null);
            }
            files.add(file);
        }
        FileStoreTable configured =
                configured(table, mode, false)
                        .copy(
                                Collections.singletonMap(
                                        "btree-index.fallback-scan-max-size", "16 kb"));
        PredicateBuilder predicates = new PredicateBuilder(configured.rowType());
        Predicate query =
                PredicateBuilder.and(
                        query(predicates, "category-a", 7),
                        predicates.contains(2, BinaryString.fromString("p")));
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(configured, files).get()) {
            assertThat(scanner.scan(query).get().results().toRangeList())
                    .containsExactly(new Range(7, 7));
            assertThat(scanner.unindexedRows(query).results().toRangeList())
                    .containsExactly(new Range(20, 39));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "test-scalar"})
    void testScalarReadersDoNotOpenMultiFieldIndexFiles(String indexType) throws Exception {
        createTableDefault();
        FileStoreTable table = configured(table(), "full", false);
        append(table, 0, 40);
        List<IndexFileMeta> files =
                Collections.singletonList(
                        new IndexFileMeta(
                                indexType,
                                "missing-multi-field-index",
                                1,
                                40,
                                new GlobalIndexMeta(0, 39, 0, new int[] {1}, null),
                                null));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, files).get()) {
            for (Predicate predicate :
                    Arrays.asList(
                            predicates.notEqual(0, 7),
                            predicates.equal(1, BinaryString.fromString("category-a")))) {
                assertThat(scanner.scan(predicate)).isEmpty();
                assertThat(scanner.unindexedRows(predicate).results().toRangeList())
                        .containsExactly(new Range(0, 39));
            }
        }
        assertThat(DataEvolutionGlobalIndexScanner.createForScalarFilters(table, null, null, files))
                .isEmpty();
    }

    @Test
    void testCompositeQueryDoesNotOpenMultiFieldResidualIndex() throws Exception {
        createTableDefault();
        FileStoreTable table = configured(table(), "full", false);
        append(table, 0, 40);
        build(table, "f1", "f0");
        List<IndexFileMeta> files =
                table.store().newIndexFileHandler().scanEntries().stream()
                        .map(IndexManifestEntry::indexFile)
                        .collect(Collectors.toList());
        files.add(
                new IndexFileMeta(
                        "test-scalar",
                        "missing-multi-field-residual",
                        1,
                        40,
                        new GlobalIndexMeta(0, 39, 2, new int[] {0}, null),
                        null));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate predicate =
                PredicateBuilder.and(
                        query(predicates, "category-a", 7),
                        predicates.equal(2, BinaryString.fromString("p7")));
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, files).get()) {
            GlobalIndexEvaluator.Evaluation evaluation = scanner.scanWithCoverage(predicate).get();
            assertThat(evaluation.result().results().toRangeList())
                    .containsExactly(new Range(7, 7), new Range(27, 27));
            assertThat(evaluation.contributingFieldIds()).containsExactlyInAnyOrder(0, 1);
            assertThat(evaluation.coveredRanges()).containsExactly(new Range(0, 39));
            assertThat(scanner.unindexedRows(predicate).results().isEmpty()).isTrue();
        }
    }

    @ParameterizedTest
    @CsvSource({"btree,full", "btree,detail", "test-scalar,full", "test-scalar,detail"})
    void testMultiFieldIndexesDoNotSupplySingleFieldCoverage(String indexType, String mode)
            throws Exception {
        createTableDefault();
        FileStoreTable table = configured(table(), mode, false);
        append(table, 0, 40);
        List<IndexFileMeta> files =
                Arrays.asList(
                        new IndexFileMeta(
                                indexType,
                                "multi",
                                1,
                                40,
                                new GlobalIndexMeta(0, 39, 0, new int[] {1}, null),
                                null),
                        new IndexFileMeta(
                                indexType,
                                "primary",
                                1,
                                10,
                                new GlobalIndexMeta(0, 9, 0, null, null),
                                null),
                        new IndexFileMeta(
                                indexType,
                                "extra",
                                1,
                                10,
                                new GlobalIndexMeta(20, 29, 1, new int[0], null),
                                null));
        DataEvolutionGlobalIndexCoverage coverage =
                new DataEvolutionGlobalIndexCoverage(
                        table,
                        table.snapshotManager().latestSnapshot(),
                        null,
                        files,
                        table.coreOptions().scalarIndexSearchMode());
        assertThat(coverage.unindexedRanges(0)).containsExactly(new Range(10, 39));
        assertThat(coverage.unindexedRanges(1))
                .containsExactly(new Range(0, 19), new Range(30, 39));
        assertThat(coverage.unindexedRanges(Arrays.asList(0, 1), null))
                .containsExactly(new Range(0, 39));
        assertThat(
                        coverage.unindexedRangesFromCoverage(
                                Collections.singletonList(new Range(0, 19)), null))
                .containsExactly(new Range(20, 39));
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testDroppedDefinitionDoesNotCoverSurvivingExtraColumn(String mode) throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 40);
        IndexFileMeta stale =
                new IndexFileMeta(
                        "test-scalar",
                        "stale",
                        1,
                        40,
                        new GlobalIndexMeta(0, 39, 0, new int[] {1}, null),
                        null);
        IndexFileMeta valid =
                new IndexFileMeta(
                        "test-scalar",
                        "valid",
                        1,
                        20,
                        new GlobalIndexMeta(0, 19, 1, null, null),
                        null);
        catalog.alterTable(identifier(), SchemaChange.dropColumn("f0"), false);
        FileStoreTable evolved = configured(table(), mode, false);
        DataEvolutionGlobalIndexCoverage coverage =
                new DataEvolutionGlobalIndexCoverage(
                        evolved,
                        evolved.snapshotManager().latestSnapshot(),
                        null,
                        Arrays.asList(stale, valid),
                        evolved.coreOptions().scalarIndexSearchMode());
        assertThat(coverage.unindexedRanges(1)).containsExactly(new Range(20, 39));
    }

    @ParameterizedTest
    @CsvSource({"f0,false", "f0,true", "f1,false", "f1,true"})
    void testDroppedCompositeComponentFallsBack(String dropped, boolean scalar) throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 40);
        build(table, "f1", "f0");
        String surviving = dropped.equals("f0") ? "f1" : "f0";
        if (scalar) {
            build(table, surviving);
        }
        catalog.alterTable(identifier(), SchemaChange.dropColumn(dropped), false);
        FileStoreTable evolved = table();
        PredicateBuilder predicates = new PredicateBuilder(evolved.rowType());
        Predicate query =
                predicates.equal(
                        evolved.rowType().getFieldIndex(surviving),
                        surviving.equals("f0") ? 7 : BinaryString.fromString("category-a"));
        FileStoreTable withoutIndex =
                evolved.copy(
                        Collections.singletonMap(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        List<String> expected = read(withoutIndex, query);
        assertThat(expected).hasSize(surviving.equals("f0") ? 4 : 20);
        for (boolean inReader : Arrays.asList(false, true)) {
            for (String mode : Arrays.asList("fast", "full", "detail")) {
                assertThat(read(configured(evolved, mode, inReader), query))
                        .containsExactlyInAnyOrderElementsOf(expected);
            }
        }
        Optional<DataEvolutionGlobalIndexScanner> scanner =
                DataEvolutionGlobalIndexScanner.create(
                        evolved,
                        evolved.store().newIndexFileHandler().scanEntries().stream()
                                .map(IndexManifestEntry::indexFile)
                                .collect(Collectors.toList()));
        assertThat(scanner.isPresent()).isEqualTo(scalar);
        if (scanner.isPresent()) {
            scanner.get().close();
        }
    }

    @Test
    void testDroppedUnrelatedScalarDoesNotBreakCompositeLookup() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 40);
        build(table, "f0");
        build(table, "f1", "f2");
        catalog.alterTable(identifier(), SchemaChange.dropColumn("f0"), false);
        FileStoreTable evolved = table();
        PredicateBuilder predicates = new PredicateBuilder(evolved.rowType());
        Predicate query =
                PredicateBuilder.and(
                        predicates.equal(0, BinaryString.fromString("category-a")),
                        predicates.equal(1, BinaryString.fromString("p7")));
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(
                                evolved,
                                evolved.store().newIndexFileHandler().scanEntries().stream()
                                        .map(IndexManifestEntry::indexFile)
                                        .collect(Collectors.toList()))
                        .get()) {
            assertThat(scanner.scan(query).get().results().toRangeList())
                    .containsExactly(new Range(7, 7));
        }
        for (boolean inReader : Arrays.asList(false, true)) {
            for (String mode : Arrays.asList("fast", "full", "detail")) {
                assertThat(read(configured(evolved, mode, inReader), query)).containsExactly("p7");
            }
        }
    }

    @Test
    void testPartialCompositeCoverageDoesNotBorrowSingleColumnCoverage() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 20);
        build(table, "f1", "f0");
        append(table, 20, 40);
        build(table, "f1");
        build(table, "f0");
        deleteIndexFiles(table, 1);
        Predicate query = query(new PredicateBuilder(table.rowType()), "category-a", 7);
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(table, "fast", inReader), query)).containsExactly("p7");
            for (String mode : Arrays.asList("full", "detail")) {
                assertThat(read(configured(table, mode, inReader), query))
                        .containsExactlyInAnyOrder("p7", "p27");
            }
        }
    }

    @Test
    void testPartialSingleCoverageDoesNotBorrowCompositeCoverage() throws Exception {
        createTableDefault();
        FileStoreTable table = table();
        append(table, 0, 20);
        build(table, "f0");
        append(table, 20, 40);
        build(table, "f1", "f0");
        Predicate scalar = new PredicateBuilder(table.rowType()).equal(0, 7);
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(table, "fast", inReader), scalar)).hasSize(2);
            for (String mode : Arrays.asList("full", "detail")) {
                assertThat(read(configured(table, mode, inReader), scalar))
                        .hasSize(4)
                        .contains("p27");
            }
        }
    }

    @Test
    void testIncrementalBuildAndRefreshOfEitherComponent() throws Exception {
        createTableDefault();
        FileStoreTable table =
                table().copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION.key(),
                                        "IGNORE"));
        append(table, 0, 20);
        build(table, "f1", "f0");
        append(table, 20, 40);
        build(table, "f1", "f0");
        assertThat(
                        new SortedGlobalIndexScanner(table, "btree")
                                .withIndexFields(Arrays.asList("f1", "f0"))
                                .incrementalScan())
                .isEmpty();
        update(table, "f0", 8);
        build(table, "f1", "f0");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        assertThat(read(configured(table, "fast", false), query(predicates, "category-a", 7)))
                .containsExactly("p27");
        assertThat(read(configured(table, "fast", true), query(predicates, "category-a", 8)))
                .containsExactlyInAnyOrder("p7", "p8", "p28");
        update(table, "f1", BinaryString.fromString("changed"));
        build(table, "f1", "f0");
        assertThat(read(configured(table, "fast", true), query(predicates, "changed", 8)))
                .containsExactly("p7");
        assertThat(read(configured(table, "fast", false), query(predicates, "category-a", 8)))
                .containsExactlyInAnyOrder("p8", "p28");
    }

    @Test
    void testThreeFieldsNullComponentsAndUnsupportedPartialPredicate() throws Exception {
        createTableDefault();
        FileStoreTable table =
                table().copy(Collections.singletonMap("btree-index.bloom-filter.enabled", "true"));
        BatchWriteBuilder writes = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writes.newWrite();
                BatchTableCommit commit = writes.newCommit()) {
            write.write(
                    GenericRow.of(
                            -1,
                            BinaryString.fromString("category-a"),
                            BinaryString.fromString("a\u0000b")));
            write.write(
                    GenericRow.of(
                            -1,
                            BinaryString.fromString("category-a"),
                            BinaryString.fromString("")));
            write.write(GenericRow.of(-1, null, BinaryString.fromString("null-category")));
            write.write(
                    GenericRow.of(
                            null,
                            BinaryString.fromString("category-a"),
                            BinaryString.fromString("null-number")));
            commit.commit(write.prepareCommit());
        }
        build(table, "f1", "f0", "f2");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        Predicate full =
                PredicateBuilder.and(
                        query(predicates, "category-a", -1),
                        predicates.equal(2, BinaryString.fromString("a\u0000b")));
        for (boolean inReader : Arrays.asList(false, true)) {
            assertThat(read(configured(table, "full", inReader), full)).containsExactly("a\u0000b");
            // A partial tuple must use the ordinary data scan, never serialize a scalar as a tuple.
            assertThat(read(configured(table, "full", inReader), predicates.equal(0, -1)))
                    .hasSize(3);
        }
    }

    private FileStoreTable table() throws Exception {
        return (FileStoreTable) catalog.getTable(identifier());
    }

    private Predicate query(PredicateBuilder builder, String category, int itemNumber) {
        return PredicateBuilder.and(
                builder.equal(0, itemNumber), builder.equal(1, BinaryString.fromString(category)));
    }

    private FileStoreTable configured(FileStoreTable table, String mode, boolean inReader) {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode);
        options.put(
                CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(), String.valueOf(inReader));
        return table.copy(options);
    }

    private List<String> read(FileStoreTable table, Predicate predicate) throws Exception {
        ReadBuilder builder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = builder.newScan().plan();
        // Exercise split checkpoint serialization as well as direct execution.
        List<Split> splits = new ArrayList<>();
        for (Split split : plan.splits()) {
            splits.add(
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(split), getClass().getClassLoader()));
        }
        List<String> values = new ArrayList<>();
        builder.newRead()
                .executeFilter()
                .createReader(splits)
                .forEachRemaining(
                        row ->
                                values.add(
                                        row.getString(table.rowType().getFieldIndex("f2"))
                                                .toString()));
        return values;
    }

    private void append(FileStoreTable table, int from, int to) throws Exception {
        BatchWriteBuilder writes = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writes.newWrite();
                BatchTableCommit commit = writes.newCommit()) {
            for (int i = from; i < to; i++) {
                write.write(
                        GenericRow.of(
                                i % 10,
                                BinaryString.fromString(
                                        (i / 10) % 2 == 0 ? "category-a" : "category-b"),
                                BinaryString.fromString("p" + i)));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void update(FileStoreTable table, String field, Object value) throws Exception {
        BatchWriteBuilder writes = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                        writes.newWrite()
                                .withWriteType(
                                        table.rowType().project(Collections.singletonList(field)));
                BatchTableCommit commit = writes.newCommit()) {
            for (int i = 0; i < 20; i++) {
                Object original =
                        field.equals("f0")
                                ? i % 10
                                : BinaryString.fromString(
                                        (i / 10) % 2 == 0 ? "category-a" : "category-b");
                write.write(GenericRow.of(i == 7 ? value : original));
            }
            List<CommitMessage> messages = write.prepareCommit();
            setFirstRowId(messages, 0L);
            commit.commit(messages);
        }
    }

    private void build(FileStoreTable table, String... fields) throws Exception {
        List<String> names = Arrays.asList(fields);
        Optional<ScanResult<DataSplit>> scan =
                new SortedGlobalIndexScanner(table, "btree")
                        .withIndexFields(names)
                        .incrementalScan();
        if (!scan.isPresent()) {
            return;
        }
        ScanResult<DataSplit> result = scan.get();
        List<CommitMessage> messages = new ArrayList<>();
        for (DataSplit split : result.entries()) {
            messages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "btree", names, split, result.scanSnapshotId()));
        }
        for (IndexManifestEntry entry : result.deletedIndexEntries()) {
            messages.add(
                    new CommitMessageImpl(
                            entry.partition(),
                            entry.bucket(),
                            null,
                            DataIncrement.deleteIndexIncrement(
                                    Collections.singletonList(entry.indexFile())),
                            CompactIncrement.emptyIncrement()));
        }
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
    }

    private void deleteIndexFiles(FileStoreTable table, int fieldCount) throws Exception {
        int deleted = 0;
        for (IndexManifestEntry entry : table.store().newIndexFileHandler().scanEntries()) {
            IndexFileMeta file = entry.indexFile();
            int[] extraFields = file.globalIndexMeta().extraFieldIds();
            if (1 + (extraFields == null ? 0 : extraFields.length) == fieldCount) {
                assertThat(
                                table.fileIO()
                                        .delete(
                                                table.store()
                                                        .pathFactory()
                                                        .globalIndexFileFactory()
                                                        .toPath(file),
                                                false))
                        .isTrue();
                deleted++;
            }
        }
        assertThat(deleted).isPositive();
    }
}
