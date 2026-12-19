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
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.predicate.NullTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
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
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/** Tests the multivalue global index on Data Evolution tables. */
public class MultiValueGlobalIndexTableTest extends DataEvolutionTestBase {

    private static final Integer RED = 1;
    private static final Integer BLUE = 2;

    @Override
    protected Schema schemaDefault() {
        return indexSchema().column("tags", DataTypes.ARRAY(DataTypes.INT())).build();
    }

    @Test
    public void testCoreScanUsesMultiValueIndexAndPreservesCoverage() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                GenericRow.of(1, array(RED, BLUE)),
                GenericRow.of(2, array(BLUE)),
                GenericRow.of(3, null),
                GenericRow.of(4, array()),
                GenericRow.of(5, array(null, RED, RED)));

        buildIndex(table);
        table = getTableDefault();

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate containsRed = builder.arrayContains(1, RED);
        assertThat(readIds(table, containsRed)).containsExactlyInAnyOrder(1, 5);
        assertThat(readIds(table, builder.arraysOverlap(1, Arrays.asList(BLUE, 9))))
                .containsExactlyInAnyOrder(1, 2);
        assertThat(readIds(table, builder.arrayContainsAll(1, Arrays.asList(RED, BLUE))))
                .containsExactly(1);
        assertThat(readIds(table, builder.arrayContainsAll(1, Arrays.asList(RED, RED))))
                .containsExactlyInAnyOrder(1, 5);
        assertThat(readIds(table, builder.arrayContainsAll(1, Arrays.asList(RED, null)))).isEmpty();
        assertThat(readIdsWithFallback(table, builder.arrayContainsAll(1, Collections.emptyList())))
                .containsExactlyInAnyOrder(1, 2, 4, 5);
        assertThat(readIdsWithFallback(table, builder.isNull(1))).containsExactly(3);

        write(table, GenericRow.of(6, array(RED)));
        table = getTableDefault();

        assertThat(readIds(table, containsRed)).containsExactlyInAnyOrder(1, 5, 6);
        FileStoreTable fastSearchTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "fast"));
        assertThat(readIds(fastSearchTable, containsRed)).containsExactlyInAnyOrder(1, 5);
    }

    private Schema.Builder indexSchema() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .option("bucket", "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true");
    }

    private FileStoreTable createArrayTable(String children) throws Exception {
        return createArrayTable(
                children,
                new DataField(10, "key", DataTypes.INT()),
                new DataField(11, "value", DataTypes.INT()));
    }

    private FileStoreTable createArrayTable(String children, DataField... fields) throws Exception {
        Schema schema =
                indexSchema()
                        .column("tags", DataTypes.ARRAY(RowType.of(fields)))
                        .option("fields.tags.index-options", "{\"fields\":\"" + children + "\"}")
                        .build();
        catalog.createTable(identifier(), schema, false);
        return getTableDefault();
    }

    @Test
    void childSelectionIsColumnScopedAcrossIncrementalBuilds() throws Exception {
        Schema schema =
                indexSchema()
                        .column(
                                "tags",
                                DataTypes.ARRAY(
                                        RowType.of(new DataField(10, "tag_id", DataTypes.INT()))))
                        .column(
                                "actors",
                                DataTypes.ARRAY(
                                        RowType.of(new DataField(20, "role", DataTypes.INT()))))
                        .option("fields.tags.index-options", "{\"fields\":\"tag_id\"}")
                        .option("fields.actors.index-options", "{\"fields\":\"role\"}")
                        .build();
        catalog.createTable(identifier(), schema, false);
        for (int round = 0; round < 2; round++) {
            FileStoreTable table = getTableDefault();
            write(
                    table,
                    GenericRow.of(
                            round,
                            array(GenericRow.of(7 + round)),
                            array(GenericRow.of(20 + round))));
            buildIndex(table);
            buildIndex(getTableDefault(), "actors");
            table = getTableDefault();
            PredicateBuilder b = new PredicateBuilder(table.rowType());
            for (int id = 0; id <= round; id++) {
                assertThat(readIds(table, b.arrayContains(b.arrayField(1, "tag_id"), 7 + id)))
                        .containsExactly(id);
                assertThat(readIds(table, b.arrayContains(b.arrayField(2, "role"), 20 + id)))
                        .containsExactly(id);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"fast,1", "full,1", "detail,1", "fast,2", "full,2", "detail,2"})
    void publicScannerFallbackUsesChildCoverage(String mode, int batches) throws Exception {
        FileStoreTable table = createPartiallyIndexedTable(mode, batches);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate predicate = builder.arrayContains("tags.value", 7);
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, null, predicate).get()) {
            GlobalIndexResult result =
                    scanner.scan(predicate)
                            .orElseGet(GlobalIndexResult::createEmpty)
                            .or(scanner.unindexedRows(predicate));
            List<Long> expected = new ArrayList<>();
            if (!mode.equals("fast")) {
                expected.add(0L);
            }
            if (batches == 2) {
                expected.add(1L);
            }
            assertThat(result.results()).containsExactlyElementsOf(expected);
        }
    }

    @Test
    void uncoveredChildSkipsReaderCreation() throws Exception {
        FileStoreTable table = createPartiallyIndexedTable("fast", 1);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate value = builder.arrayContains("tags.value", 7);
        RoaringNavigableMap64 eligible = new RoaringNavigableMap64();
        eligible.add(0);
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, null, value).get()) {
            try (MockedStatic<GlobalIndexer> factory =
                    mockStatic(GlobalIndexer.class, CALLS_REAL_METHODS)) {
                assertThat(scanner.scanWithCoverage(value)).isEmpty();
                assertThat(scanner.scanWithCoverage(PredicateBuilder.or(key, value), eligible))
                        .isEmpty();
                factory.verifyNoInteractions();
            }
            assertThat(scanner.scan(key).get().results()).containsExactly(0L);
        }
    }

    @Test
    void deferredFastUsesIndexedChildCoverage() throws Exception {
        FileStoreTable table = createPartiallyIndexedTable("fast", 2);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate otherKey = builder.arrayContains("tags.key", 99);
        Predicate value = builder.arrayContains("tags.value", 7);
        Predicate emptyAll = builder.arrayContainsAll("tags.value", Collections.emptyList());
        for (boolean deferred : new boolean[] {false, true}) {
            FileStoreTable source = withDeferredLookup(table, deferred);
            checkFastLookup(source, key, deferred, 0, 1);
            checkFastLookup(source, PredicateBuilder.or(key, otherKey), deferred, 0, 1);
            checkFastLookup(source, value, deferred, 1);
            checkFastLookup(source, PredicateBuilder.and(key, value), deferred, 1);
            checkFastLookup(source, PredicateBuilder.or(otherKey, value), deferred, 1);
            assertThat(projectedIds(source, emptyAll)).containsExactlyInAnyOrder(0, 1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deferredFastFallsBackForArrayNullCheck(boolean withChildLookup) throws Exception {
        FileStoreTable table = createPartiallyIndexedTable("fast", 1);
        write(table, GenericRow.of(1, null));
        table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "fast"));

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate isNull = builder.isNull(1);
        Predicate filter =
                withChildLookup
                        ? PredicateBuilder.or(builder.arrayContains("tags.key", 1), isNull)
                        : isNull;
        List<Integer> expected =
                withChildLookup ? Arrays.asList(0, 1) : Collections.singletonList(1);
        assertThat(projectedIds(withDeferredLookup(table, false), filter))
                .containsExactlyInAnyOrderElementsOf(expected);
        ReadBuilder reader = idProjection(withDeferredLookup(table, true), filter);
        assertThat(projectedIds(reader, serialized(reader.newScan().plan())))
                .containsExactlyInAnyOrderElementsOf(expected);
    }

    private void checkFastLookup(
            FileStoreTable table, Predicate filter, boolean deferred, Integer... expected)
            throws Exception {
        ReadBuilder read = idProjection(table, filter);
        TableScan.Plan plan = read.newScan().plan();
        if (deferred) {
            assertThat(plan.splits()).isNotEmpty().allMatch(IndexQuerySplit.class::isInstance);
        }
        assertThat(projectedIds(read, plan)).containsExactlyInAnyOrder(expected);
        assertThat(projectedIds(read, serialized(plan))).containsExactlyInAnyOrder(expected);
    }

    @Test
    void renameIndexedChildRequiresUpdatedSelector() throws Exception {
        FileStoreTable table = createArrayTable("key,value");
        write(table, GenericRow.of(0, array(GenericRow.of(1, 7))));
        buildIndex(table);
        SchemaChange rename =
                SchemaChange.renameColumn(new String[] {"tags", "element", "key"}, "code");
        assertThatThrownBy(() -> catalog.alterTable(identifier(), rename, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("key");
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        rename,
                        SchemaChange.setOption(
                                "fields.tags.index-options", "{\"fields\":\"code,value\"}")),
                false);
        table = getTableDefault();
        write(table, GenericRow.of(1, array(GenericRow.of(1, 7))));
        buildIndex(table);
        table = getTableDefault();
        assertThat(
                        readIds(
                                table,
                                new PredicateBuilder(table.rowType())
                                        .arrayContains("tags.code", 1)))
                .containsExactlyInAnyOrder(0, 1);
    }

    @Test
    void selectedFieldFunctionsAndFallback() throws Exception {
        FileStoreTable table = createArrayTable("key");
        write(
                table,
                GenericRow.of(1, array(GenericRow.of(1, 7), GenericRow.of(2, 8))),
                GenericRow.of(2, array(GenericRow.of(2, 7))),
                GenericRow.of(3, null));
        buildIndex(table);
        for (boolean deferred : new boolean[] {false, true}) {
            FileStoreTable source = withDeferredLookup(getTableDefault(), deferred);
            PredicateBuilder builder = new PredicateBuilder(source.rowType());
            Predicate[] predicates = {
                builder.arrayContains("tags.key", 1),
                builder.arraysOverlap("tags.key", Arrays.asList(1, 3)),
                builder.arrayContainsAll("tags.key", Arrays.asList(1, 2)),
                builder.arrayContains("tags.value", 8),
                PredicateBuilder.and(
                        builder.arrayContains("tags.key", 1),
                        builder.arrayContains("tags.value", 7))
            };
            for (Predicate predicate : predicates) {
                assertThat(projectedIds(source, predicate)).containsExactly(1);
            }
            Predicate disjunction =
                    PredicateBuilder.or(
                            builder.arrayContains("tags.key", 1),
                            builder.arrayContains("tags.value", 7));
            assertThat(projectedIds(source, disjunction)).containsExactlyInAnyOrder(1, 2);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void savedArrayMembershipAfterWidening(boolean deferred) throws Exception {
        FileStoreTable table = createArrayTable("key,value");
        write(table, GenericRow.of(0, array(GenericRow.of(1, 7))));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<String> saved = new ArrayList<>();
        for (Predicate filter :
                Arrays.asList(
                        builder.arrayContains("tags.key", 1),
                        builder.arraysOverlap("tags.key", Arrays.asList(1, 3)),
                        builder.arrayContainsAll("tags.key", Collections.singletonList(1)))) {
            saved.add(JsonSerdeUtil.toJson(filter));
        }
        table = widenTagKey();
        write(table, GenericRow.of(1, array(GenericRow.of(1L, 8))));
        buildIndex(table);
        FileStoreTable source = withDeferredLookup(table, deferred);
        for (String json : saved) {
            Predicate filter = JsonSerdeUtil.fromJson(json, Predicate.class);
            ReadBuilder read = idProjection(source, filter);
            TableScan.Plan plan = read.newScan().plan();
            assertThat(plan.splits())
                    .isNotEmpty()
                    .allMatch(
                            split ->
                                    deferred
                                            ? split instanceof IndexQuerySplit
                                            : split instanceof IndexedSplit);
            assertThat(projectedIds(read, plan)).containsExactlyInAnyOrder(0, 1);
        }
    }

    private FileStoreTable widenTagKey() throws Exception {
        catalog.alterTable(
                identifier(),
                SchemaChange.updateColumnType(
                        new String[] {"tags", "element", "key"}, DataTypes.BIGINT(), false),
                false);
        return getTableDefault();
    }

    @Test
    void changedIndexedChildTypeInvalidatesIndex() throws Exception {
        FileStoreTable table = createArrayTable("key,value");
        write(table, GenericRow.of(1, array(GenericRow.of(1, 7))));
        buildIndex(table);
        table = widenTagKey();
        DataEvolutionIndexSchema compatibility = new DataEvolutionIndexSchema(table);
        assertThat(table.store().newIndexFileHandler().scanEntries())
                .isNotEmpty()
                .allSatisfy(
                        entry ->
                                assertThat(compatibility.isCompatible(entry.indexFile()))
                                        .isFalse());
        assertThat(
                        readIdsWithFallback(
                                table,
                                new PredicateBuilder(table.rowType())
                                        .arrayContains("tags.key", 1L)))
                .containsExactly(1);
    }

    @Test
    void staleIndexMustRecheckUpdatedTags() throws Exception {
        FileStoreTable table = createArrayTable("key,value");
        write(table, GenericRow.of(1, array(GenericRow.of(1, 10))));
        buildIndex(table);
        catalog.alterTable(
                identifier(),
                SchemaChange.setOption("global-index.column-update-action", "IGNORE"),
                false);
        table = getTableDefault();
        BatchWriteBuilder writes = table.newBatchWriteBuilder();
        try (BatchTableWrite writer =
                        writes.newWrite().withWriteType(table.rowType().project("tags"));
                BatchTableCommit commit = writes.newCommit()) {
            writer.write(GenericRow.of(array(GenericRow.of(2, 20))));
            List<CommitMessage> messages = writer.prepareCommit();
            setFirstRowId(messages, 0);
            commit.commit(messages);
        }
        table = getTableDefault();
        Predicate oldValue = new PredicateBuilder(table.rowType()).arrayContains("tags.key", 1);

        assertThat(readIds(table, oldValue)).isEmpty();
        assertThat(projectedIds(table, oldValue)).isEmpty();
        buildIndex(table);
        table = getTableDefault();
        Predicate newValue = new PredicateBuilder(table.rowType()).arrayContains("tags.key", 2);
        assertThat(readIds(table, newValue)).containsExactly(1);
    }

    @Test
    void testArrayFieldIndexAndIncrementalCoverage() throws Exception {
        FileStoreTable table = createArrayTable("key,value");
        write(
                table,
                GenericRow.of(1, array(GenericRow.of(1, 2), GenericRow.of(2, 1))),
                GenericRow.of(2, array(GenericRow.of(1, 1))),
                GenericRow.of(3, null),
                GenericRow.of(4, array()),
                GenericRow.of(5, array(null, GenericRow.of(null, 1), GenericRow.of(null, 1))));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate keyOne = builder.arrayContains("tags.key", 1);
        Predicate valueOne = builder.arrayContains("tags.value", 1);
        assertThat(readIdsWithFallback(table, keyOne)).containsExactlyInAnyOrder(1, 2);
        buildIndex(table);
        table = getTableDefault();
        assertThat(readIds(table, keyOne)).containsExactlyInAnyOrder(1, 2);
        assertThat(readIds(table, valueOne)).containsExactlyInAnyOrder(1, 2, 5);
        assertThat(readIds(table, builder.arrayContains("tags.key", 2))).containsExactly(1);
        // Independent existential predicates may match different elements.
        assertThat(readIds(table, PredicateBuilder.and(keyOne, valueOne)))
                .containsExactlyInAnyOrder(1, 2);
        assertThat(readIdsWithFallback(table, builder.isNull(1))).containsExactly(3);
        write(
                table,
                GenericRow.of(6, array(GenericRow.of(1, 3))),
                GenericRow.of(7, array(GenericRow.of(2, 3))),
                GenericRow.of(8, null));
        table = getTableDefault();
        assertThat(readIds(table, keyOne)).containsExactlyInAnyOrder(1, 2, 6);
        FileStoreTable fast =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "fast"));
        assertThat(readIds(fast, keyOne)).containsExactlyInAnyOrder(1, 2);
        buildIndex(table);
        assertThat(readIds(getTableDefault(), keyOne)).containsExactlyInAnyOrder(1, 2, 6);
    }

    @Test
    void testIndexCandidatesAreRecheckedAfterSerializationAndProjection() throws Exception {
        FileStoreTable table = createArrayTable("key,value");
        write(
                table,
                GenericRow.of(1, array(GenericRow.of(1, 2))),
                GenericRow.of(2, array(GenericRow.of(2, 2))),
                GenericRow.of(3, array(GenericRow.of(1, 3))));
        buildIndex(table);
        table = getTableDefault();
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate keyOne = builder.arrayContains("tags.key", 1);
        ReadBuilder read = idProjection(table, keyOne);
        TableScan.Plan restored = serialized(read.newScan().plan());
        assertThat(projectedIds(read, restored)).containsExactlyInAnyOrder(1, 3);

        TableQueryAuthResult masked =
                new TableQueryAuthResult(
                        null,
                        Collections.singletonMap(
                                "tags", JsonSerdeUtil.toFlatJson(NullTransform.INSTANCE)));
        assertThat(projectedIds(read, masked.convertPlan(restored))).isEmpty();
        assertThat(projectedIds(withDeferredLookup(table, true), keyOne))
                .containsExactlyInAnyOrder(1, 3);

        Predicate residual = PredicateBuilder.and(keyOne, builder.equal(0, 3));
        assertThat(projectedIds(idProjection(table, residual), restored)).containsExactly(3);
        assertThat(projectedIds(table, residual)).containsExactly(3);

        // Publicly supplied candidates carry no proof that the filter was evaluated.
        TableScan.Plan supplied =
                read.newScan()
                        .withGlobalIndexResult(
                                GlobalIndexResult.fromRanges(
                                        Collections.singletonList(new Range(0, 2))))
                        .plan();

        assertThat(projectedIds(read, supplied)).containsExactlyInAnyOrder(1, 3);

        write(
                table,
                GenericRow.of(4, array(GenericRow.of(2, 1))),
                GenericRow.of(5, array(GenericRow.of(1, 1))));
        assertThat(projectedIds(getTableDefault(), keyOne)).containsExactlyInAnyOrder(1, 3, 5);
    }

    private TableScan.Plan serialized(TableScan.Plan plan) throws Exception {
        List<Split> splits = new ArrayList<>();
        for (Split split : plan.splits()) {
            splits.add(InstantiationUtil.clone(split));
        }
        return () -> splits;
    }

    private ReadBuilder idProjection(FileStoreTable table, Predicate filter) {
        return table.newReadBuilder().withFilter(filter).withProjection(new int[] {0});
    }

    private List<Integer> projectedIds(FileStoreTable table, Predicate filter) throws Exception {
        ReadBuilder read = idProjection(table, filter);
        return projectedIds(read, read.newScan().plan());
    }

    private List<Integer> projectedIds(ReadBuilder read, TableScan.Plan plan) throws Exception {
        List<Integer> ids = new ArrayList<>();
        read.newRead()
                .executeFilter()
                .createReader(plan)
                .forEachRemaining(row -> ids.add(row.getInt(0)));
        return ids;
    }

    @Test
    void sparseAndCommonTagsAfterResettingBuildOptions() throws Exception {
        Schema schema =
                indexSchema()
                        .column("group_id", DataTypes.BIGINT())
                        .column(
                                "tags",
                                DataTypes.ARRAY(
                                        RowType.of(
                                                new DataField(10, "id", DataTypes.BIGINT()),
                                                new DataField(11, "key", DataTypes.STRING()),
                                                new DataField(12, "value", DataTypes.STRING()))))
                        .option("fields.tags.index-options", "{\"fields\":\"id,key,value\"}")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        GenericRow[] rows = new GenericRow[10000];
        BinaryString key = BinaryString.fromString("shape.circle");
        BinaryString value = BinaryString.fromString("蓝色");
        GenericRow common =
                GenericRow.of(
                        1L, BinaryString.fromString("size"), BinaryString.fromString("large"));
        for (int i = 0; i < rows.length; i++) {
            GenericRow tag =
                    i == rows.length - 1
                            ? GenericRow.of(9999L, key, value)
                            : GenericRow.of(
                                    (long) i,
                                    BinaryString.fromString("shape.square"),
                                    BinaryString.fromString("red"));
            rows[i] = GenericRow.of(i, i % 2 + 1L, array(common, tag));
        }
        write(table, rows);
        buildIndex(table);
        catalog.alterTable(
                identifier(), SchemaChange.removeOption("fields.tags.index-options"), false);
        table = getTableDefault();
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate frequent = builder.arrayContains("tags.id", 1L);
        assertThat(readIds(table, frequent)).hasSize(rows.length);
        assertThat(readIds(table, PredicateBuilder.and(frequent, builder.equal(1, 2L))))
                .hasSize(rows.length / 2);
        for (Predicate lookup :
                Arrays.asList(
                        builder.arrayContains("tags.id", 9999L),
                        builder.arrayContains("tags.key", key),
                        builder.arraysOverlap(
                                "tags.value",
                                Arrays.asList(value, BinaryString.fromString("missing"))),
                        builder.arrayContainsAll("tags.id", Arrays.asList(9999L, 1L)))) {
            TableScan.Plan plan = table.newReadBuilder().withFilter(lookup).newScan().plan();
            assertThat(plan.splits()).hasSize(1);
            assertThat(plan.splits().get(0)).isInstanceOf(IndexedSplit.class);
            assertThat(plan.splits().get(0).rowCount()).isEqualTo(1L);
            assertThat(readIds(table, lookup)).containsExactly(9999);
        }
        assertThat(
                        readIds(
                                table,
                                builder.arrayContains(
                                        "tags.key", BinaryString.fromString("circle"))))
                .isEmpty();
    }

    @ParameterizedTest
    @MethodSource("literalEqualityCases")
    void literalEqualityBeforeAndAfterIndex(
            DataType type, Object stored, Object literal, boolean matches) throws Exception {
        FileStoreTable table = createArrayTable("value", new DataField(10, "value", type));
        write(table, GenericRow.of(1, array(GenericRow.of(stored))), GenericRow.of(2, null));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<Integer> expected = matches ? Collections.singletonList(1) : Collections.emptyList();
        List<Predicate> predicates = new ArrayList<>();
        for (Predicate predicate :
                Arrays.asList(
                        builder.arrayContains("tags.value", literal),
                        builder.arraysOverlap("tags.value", Collections.singletonList(literal)),
                        builder.arrayContainsAll(
                                "tags.value", Collections.singletonList(literal)))) {
            assertThat(readIdsWithFallback(table, predicate)).isEqualTo(expected);
            Predicate restored =
                    JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(predicate), Predicate.class);
            assertThat(restored).isEqualTo(predicate);
            predicates.add(InstantiationUtil.clone(restored));
        }
        buildIndex(table);
        for (boolean deferred : new boolean[] {false, true}) {
            FileStoreTable source = withDeferredLookup(getTableDefault(), deferred);
            for (Predicate predicate : predicates) {
                ReadBuilder read = idProjection(source, predicate);
                TableScan.Plan plan = serialized(read.newScan().plan());
                assertThat(projectedIds(read, plan)).isEqualTo(expected);
                if (type instanceof DecimalType && matches) {
                    Predicate different =
                            builder.arrayContains("tags.value", decimal("0.10", 8, 2));
                    assertThat(projectedIds(idProjection(source, different), plan)).isEmpty();
                }
            }
        }
    }

    private static Stream<Arguments> literalEqualityCases() {
        byte[] bytes = {0, (byte) 255, 127};
        Timestamp precise = Timestamp.fromEpochMillis(10, 1);
        Timestamp millis = Timestamp.fromEpochMillis(10);
        Decimal one = decimal("1.00", 8, 2);
        DataType decimalType = DataTypes.DECIMAL(8, 2);
        return Stream.of(
                Arguments.of(DataTypes.BYTES(), bytes, bytes, true),
                Arguments.of(DataTypes.BINARY(3), bytes, bytes, true),
                Arguments.of(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9), precise, precise, true),
                Arguments.of(DataTypes.TINYINT(), (byte) 1, (byte) 1, true),
                Arguments.of(DataTypes.SMALLINT(), Short.MAX_VALUE, Short.MAX_VALUE, true),
                Arguments.of(DataTypes.BIGINT(), Long.MAX_VALUE, Long.MAX_VALUE, true),
                Arguments.of(DataTypes.TIME(3), 43200123, 43200123, true),
                Arguments.of(DataTypes.DATE(), 0, 0, true),
                Arguments.of(decimalType, one, decimal("1.0", 8, 1), true),
                Arguments.of(decimalType, one, decimal("1.001", 8, 3), false),
                Arguments.of(decimalType, one, decimal("1000000000000000000", 20, 0), false),
                Arguments.of(
                        DataTypes.DECIMAL(20, 2),
                        decimal("1.00", 20, 2),
                        decimal("1.0", 20, 1),
                        true),
                Arguments.of(DataTypes.TIMESTAMP(3), millis, precise, false),
                Arguments.of(DataTypes.TIMESTAMP(3), millis, millis, true),
                Arguments.of(DataTypes.TIMESTAMP(9), precise, precise, true),
                Arguments.of(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), millis, precise, false),
                Arguments.of(DataTypes.FLOAT(), Float.NaN, Float.intBitsToFloat(0x7fc00001), true),
                Arguments.of(DataTypes.DOUBLE(), -0.0d, 0.0d, false));
    }

    private static Decimal decimal(String value, int precision, int scale) {
        return Decimal.fromBigDecimal(new BigDecimal(value), precision, scale);
    }

    private FileStoreTable withDeferredLookup(FileStoreTable table, boolean deferred) {
        return table.copy(
                Collections.singletonMap(
                        CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                        Boolean.toString(deferred)));
    }

    private FileStoreTable createPartiallyIndexedTable(String mode, int batches) throws Exception {
        FileStoreTable table = createArrayTable("key");
        GenericArray tags = array(GenericRow.of(1, 7));
        write(table, GenericRow.of(0, tags));
        buildIndex(table);
        if (batches == 2) {
            catalog.alterTable(
                    identifier(),
                    SchemaChange.setOption(
                            "fields.tags.index-options", "{\"fields\":\"key,value\"}"),
                    false);
            table = getTableDefault();
            write(table, GenericRow.of(1, tags));
            buildIndex(table);
        }
        return getTableDefault()
                .copy(Collections.singletonMap(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode));
    }

    private void buildIndex(FileStoreTable table) throws Exception {
        buildIndex(table, "tags");
    }

    private void buildIndex(FileStoreTable table, String column) throws Exception {
        SortedGlobalIndexScanner scanner =
                new SortedGlobalIndexScanner(table, "multivalue")
                        .withIndexFields(Collections.singletonList(column));
        ScanResult<DataSplit> scanResult =
                scanner.incrementalScan()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Expected data to build multivalue index."));
        List<CommitMessage> messages = new ArrayList<>();
        for (DataSplit split : scanResult.entries()) {
            messages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "multivalue", column, split, scanResult.scanSnapshotId()));
        }
        scanResult
                .deletedIndexEntries()
                .forEach(
                        entry ->
                                messages.add(
                                        new CommitMessageImpl(
                                                entry.partition(),
                                                entry.bucket(),
                                                null,
                                                DataIncrement.deleteIndexIncrement(
                                                        Collections.singletonList(
                                                                entry.indexFile())),
                                                CompactIncrement.emptyIncrement())));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
    }

    private List<Integer> readIds(FileStoreTable table, Predicate predicate) throws Exception {
        return readIds(table, predicate, true);
    }

    private List<Integer> readIdsWithFallback(FileStoreTable table, Predicate predicate)
            throws Exception {
        return readIds(table, predicate, false);
    }

    private List<Integer> readIds(
            FileStoreTable table, Predicate predicate, boolean expectIndexedSplits)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();
        if (expectIndexedSplits) {
            assertThat(plan.splits()).allMatch(IndexedSplit.class::isInstance);
        } else {
            assertThat(plan.splits()).noneMatch(IndexedSplit.class::isInstance);
        }

        return projectedIds(readBuilder, plan);
    }

    private GenericArray array(Object... elements) {
        return new GenericArray(elements);
    }
}
